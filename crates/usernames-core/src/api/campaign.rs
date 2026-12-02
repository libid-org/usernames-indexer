//! `POST /campaign/v1/activity`: each identifier's handles.link activity in
//! a period, for a campaign partner holding a key. A row reaches the wallets
//! its well-formed identifiers resolve to now, and carries their raw activity
//! and an opaque key per wallet, so the partner can tell two rows of one
//! person apart without learning the wallet.
//!
//! Served on its own router, which the binary mounts outside the CORS layer:
//! the caller is a server, never a browser. Nothing here logs the body, an
//! identifier, a node, a wallet or a secret.

mod access;
mod answer;
mod request;

use std::{
    sync::Arc,
    time::Duration,
};

use alloy::primitives::Address;
use axum::{
    body::Bytes,
    extract::{
        self,
        rejection::BytesRejection,
        DefaultBodyLimit,
        State,
    },
    http::header::RETRY_AFTER,
    middleware::{
        self,
        Next,
    },
    response::{
        IntoResponse,
        Response,
    },
    routing::post,
    Json,
    Router,
};
use tokio::{
    sync::Semaphore,
    time,
};

use self::{
    access::Refusal,
    request::{
        Refused,
        Request,
    },
};
pub use self::{
    access::{
        Access,
        AccessError,
        KeyHash,
        PersonSecret,
    },
    answer::{
        ActivityAnswer,
        ChainFigures,
        CountAmount,
        Indexed,
        PaymentFigures,
        Row,
        RowActivity,
        TokenFigures,
        Totals,
    },
    request::{
        Entry,
        MAX_BODY_BYTES,
    },
};
use super::{
    ApiError,
    AppState,
};
use crate::db::campaign::{
    Identifier,
    ListedToken,
};

/// The route's path; its version moves when a definition does.
pub const ROUTE: &str = "/campaign/v1/activity";

/// A deployment's campaign: who may call, and the coins and tokens counted.
#[derive(Debug)]
pub struct Config {
    /// The keys, their budgets and the person secret.
    pub access: Access,
    /// The coins and tokens counted, each with its minimum, fixed for a
    /// campaign so a closed period always answers the same figures.
    pub tokens: Vec<ListedToken>,
    /// Batches answered at once; the binary serves [`BATCHES`].
    pub batches: usize,
}

/// Batches one replica answers at once: well under the API pool's default
/// of ten connections, so `/v1` and the ENS gateway keep theirs while a
/// partner polls.
pub const BATCHES: usize = 2;

/// How long a batch waits for a slot before it is answered 503.
const BATCH_WAIT: Duration = Duration::from_secs(1);

/// The read API's state, who may call, the tokens counted, and the batch
/// slots.
#[derive(Clone)]
struct CampaignState {
    api: AppState,
    access: Arc<Access>,
    tokens: Arc<[ListedToken]>,
    batches: Arc<Semaphore>,
}

impl AppState {
    /// The campaign route alone: not merged into `/v1`, so the binary
    /// mounts it outside the layers every `/v1` route gets.
    pub fn campaign_router(
        self,
        Config {
            access,
            tokens,
            batches,
        }: Config,
    ) -> Router {
        let access = Arc::new(access);
        Router::new()
            .route(ROUTE, post(activity))
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
            .route_layer(middleware::from_fn_with_state(access.clone(), admit))
            .with_state(CampaignState {
                api: self,
                access,
                tokens: tokens.into(),
                batches: Arc::new(Semaphore::new(batches)),
            })
    }
}

/// The key, then its budget, checked from the headers before any extractor
/// reads the body: a caller without a key costs no body read.
async fn admit(
    State(access): State<Arc<Access>>,
    request: extract::Request,
    next: Next,
) -> Response {
    match access.admit(request.headers()) {
        Ok(()) => next.run(request).await,
        Err(refusal) => refusal.into_response(),
    }
}

/// `POST /campaign/v1/activity`, for an admitted key. Every refusal is
/// fixed text: a parser's message could quote what it read.
async fn activity(
    State(state): State<CampaignState>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ActivityAnswer>, ApiError> {
    state.answer(body).await
}

/// A refused key: 401, or 429 with the whole seconds until it may call.
impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        match self {
            Self::Unauthorized => ApiError::unauthorized().into_response(),
            Self::Limited(after) => {
                let seconds = after.as_secs() + u64::from(after.subsec_nanos() > 0);
                (
                    [(RETRY_AFTER, seconds.to_string())],
                    ApiError::rate_limited(),
                )
                    .into_response()
            }
        }
    }
}

impl CampaignState {
    /// The answer to an admitted request.
    async fn answer(
        &self,
        body: Result<Bytes, BytesRejection>,
    ) -> Result<Json<ActivityAnswer>, ApiError> {
        let body = body.map_err(ApiError::body_unreadable)?;
        let request: Request =
            serde_json::from_slice(&body).map_err(|_| ApiError::campaign_body())?;
        let (entries, period) = request.rows().map_err(|refused| match refused {
            Refused::NotOneList => ApiError::campaign_body(),
            Refused::TooMany => ApiError::too_many_identifiers(),
            Refused::EmptyPeriod => ApiError::empty_period(),
        })?;
        // Every read runs inside one of the batch slots, so a burst of
        // batches never takes the pool `/v1` and the ENS gateway read through.
        let Ok(Ok(batch)) = time::timeout(BATCH_WAIT, self.batches.acquire()).await
        else {
            return Err(ApiError::campaign_busy());
        };
        self.api.synced(None).await?;

        let asked: Vec<Vec<Identifier>> =
            entries.iter().map(Entry::identifiers).collect();
        let wallets = self.reach(&asked).await?;
        let activity = self
            .api
            .store
            .activity(&wallets, period, &self.tokens)
            .await?;
        // Read after the activity, so no chain's answer holds an event past
        // the block it reports.
        let chains = self.api.store.chain_statuses().await?;
        drop(batch);
        let rows = entries
            .into_iter()
            .zip(wallets)
            .zip(activity)
            .map(|((asked, wallets), activity)| Row {
                person_keys: self.access.person_keys(&wallets),
                activity: (!wallets.is_empty()).then(|| activity.into()),
                asked,
            })
            .collect();
        let chains = chains.into_iter().map(Indexed::from).collect();
        Ok(Json(ActivityAnswer { rows, chains }))
    }

    /// The distinct wallets each entry's identifiers reach, in one read.
    async fn reach(
        &self,
        asked: &[Vec<Identifier>],
    ) -> Result<Vec<Vec<Address>>, ApiError> {
        let flat: Vec<Identifier> = asked.iter().flatten().copied().collect();
        let mut reached = self.api.store.reach(&flat).await?.into_iter();
        Ok(asked
            .iter()
            .map(|identifiers| {
                let mut wallets: Vec<Address> =
                    reached.by_ref().take(identifiers.len()).flatten().collect();
                wallets.sort_unstable();
                wallets.dedup();
                wallets
            })
            .collect())
    }
}
