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
    middleware::{
        self,
        Next,
    },
    response::{
        IntoResponse,
        Response,
    },
    routing::post,
    Extension,
    Json,
    Router,
};
use tokio::{
    sync::Semaphore,
    time,
};
use tracing::Instrument;

use self::{
    access::Partner,
    request::{
        Refused,
        Request,
    },
};
pub use self::{
    access::{
        Access,
        AccessError,
        PartnerKey,
        PersonSecret,
    },
    answer::{
        ActivityAnswer,
        Record,
    },
    request::{
        Entry,
        MAX_BODY_BYTES,
    },
};
use super::{
    model::ChainStatus,
    ApiError,
    AppState,
};
use crate::db::{
    campaign::{
        Identifier,
        Period,
        CAMPAIGN_DEADLINE,
    },
    stats::Deadline,
};

/// The route's path; its version moves when a definition does.
pub const ROUTE: &str = "/campaign/v1/activity";

/// A deployment's campaign: who may call, and how many batches at once.
#[derive(Debug)]
pub struct Config {
    /// The partners' keys and the person secret.
    pub access: Access,
    /// Batches answered at once; the binary serves [`BATCHES`].
    pub batches: usize,
}

/// Batches one replica answers at once: well under the API pool's default
/// of ten connections, so `/v1` and the ENS gateway keep theirs while a
/// partner polls.
pub const BATCHES: usize = 2;

/// How long a batch waits for a slot before it is answered 503.
const BATCH_WAIT: Duration = Duration::from_secs(1);

/// The read API's state, who may call, and the batch slots.
#[derive(Clone)]
struct CampaignState {
    api: AppState,
    access: Arc<Access>,
    batches: Arc<Semaphore>,
}

impl AppState {
    /// The campaign route alone: not merged into `/v1`, so the binary
    /// mounts it outside the layers every `/v1` route gets.
    pub fn campaign_router(self, Config { access, batches }: Config) -> Router {
        let access = Arc::new(access);
        Router::new()
            .route(ROUTE, post(activity))
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
            .route_layer(middleware::from_fn_with_state(access.clone(), admit))
            .with_state(CampaignState {
                api: self,
                access,
                batches: Arc::new(Semaphore::new(batches)),
            })
    }
}

/// The key, checked from the headers before any extractor reads the body:
/// a caller without a key costs no body read. Every line an admitted
/// request logs names its partner, and the handler answers for it.
async fn admit(
    State(access): State<Arc<Access>>,
    mut request: extract::Request,
    next: Next,
) -> Response {
    match access.admit(request.headers()) {
        Some(partner) => {
            let span = tracing::info_span!("campaign", partner = partner.as_str());
            request.extensions_mut().insert(partner);
            next.run(request).instrument(span).await
        }
        None => ApiError::unauthorized().into_response(),
    }
}

/// `POST /campaign/v1/activity`, for an admitted key. Every refusal is
/// fixed text: a parser's message could quote what it read.
async fn activity(
    State(state): State<CampaignState>,
    Extension(partner): Extension<Partner>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ActivityAnswer>, ApiError> {
    state.answer(&partner, body).await
}

impl CampaignState {
    /// The answer to `partner`'s admitted request.
    async fn answer(
        &self,
        partner: &Partner,
        body: Result<Bytes, BytesRejection>,
    ) -> Result<Json<ActivityAnswer>, ApiError> {
        let body = body.map_err(ApiError::body_unreadable)?;
        let request: Request =
            serde_json::from_slice(&body).map_err(|_| ApiError::campaign_body())?;
        let (entries, period) = request.rows().map_err(|refused| match refused {
            Refused::NotOneList => ApiError::campaign_body(),
            Refused::TooMany => ApiError::too_many_identifiers(),
            Refused::EmptyPeriod => ApiError::empty_period(),
            Refused::PaddedTelegramId => ApiError::padded_telegram_id(),
        })?;
        // Every read runs inside one of the batch slots, so a burst of
        // batches never takes the pool `/v1` and the ENS gateway read through.
        let Ok(Ok(batch)) = time::timeout(BATCH_WAIT, self.batches.acquire()).await
        else {
            return Err(ApiError::campaign_busy());
        };
        self.api.synced(None).await?;

        let batch_rows = entries.len();
        let asked: Vec<Vec<Identifier>> =
            entries.iter().map(Entry::identifiers).collect();
        // One budget for the batch's reads, so reach and activity together
        // free the slot's connection within it.
        let deadline = Deadline::after(CAMPAIGN_DEADLINE);
        let wallets = self.reach(&asked, period, &deadline).await?;
        let activity = self.api.store.activity(&wallets, period, &deadline).await?;
        // Read after the activity, so no chain's answer holds an event past
        // the block it reports.
        let chains = self.api.store.chain_statuses().await?;
        drop(batch);
        let data = entries
            .into_iter()
            .zip(wallets)
            .zip(activity)
            .map(|((asked, wallets), activity)| match wallets.as_slice() {
                [] => Record::not_found(asked),
                reached => Record::found(
                    asked,
                    self.access.person_keys(partner, reached),
                    &activity,
                ),
            })
            .collect();
        let chains = chains.into_iter().map(ChainStatus::of).collect();
        tracing::info!(rows = batch_rows, "campaign batch answered");
        Ok(Json(ActivityAnswer { data, chains }))
    }

    /// The distinct wallets each entry's identifiers reached at the end of
    /// `period`, in one read.
    async fn reach(
        &self,
        asked: &[Vec<Identifier>],
        period: Period,
        deadline: &Deadline,
    ) -> Result<Vec<Vec<Address>>, ApiError> {
        let flat: Vec<Identifier> = asked.iter().flatten().copied().collect();
        let mut reached = self
            .api
            .store
            .reach(&flat, period, deadline)
            .await?
            .into_iter();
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
