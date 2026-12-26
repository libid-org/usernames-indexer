//! The time limits a request runs under: a request past its timeout is
//! answered in the error envelope, and the statement it left running is
//! stopped by the statement timeout, so its connection serves the next one.

use std::{
    future::Future,
    time::Duration,
};

use alloy::primitives::Address;
use axum::{
    body::Body,
    http::{
        header::{
            ACCESS_CONTROL_ALLOW_ORIGIN,
            ORIGIN,
        },
        Request,
        StatusCode,
    },
    Router,
};
use http_body_util::BodyExt;
use tokio::{
    sync::Mutex,
    time::{
        sleep_until,
        Instant,
    },
};
use tower::ServiceExt;
use url::Url;

use usernames_api::Service;
use usernames_core::{
    api::{
        model::{
            ErrorBody,
            ErrorCode,
            Status,
        },
        AppState,
    },
    db::{
        self,
        Store,
    },
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    ChainId,
    Events,
    Sessions,
    Suite,
};

const CHAIN: i64 = ChainId::LimitsChain.row();

static SUITE: Mutex<()> = Mutex::const_new(());

/// The API's sessions, by name, so the lock wait below is theirs.
const API: &str = "api under its limits";
/// The session holding the handles the search reads.
const HOLDER: &str = "holder of the handles";

/// Shorter than a deployment's, so a test passes them in well under a second.
const SHORT: Duration = Duration::from_millis(200);
const LONG: Duration = Duration::from_millis(1_000);

/// The API over one connection named [`API`], its statements and requests
/// bounded as given.
async fn api(statement: Duration, request: Duration) -> Router {
    let mut url = Url::parse(&database_url()).expect("DATABASE_URL is a URL");
    url.query_pairs_mut().append_pair("application_name", API);
    let pool = db::connect(url.as_str(), 1, statement)
        .await
        .expect("the API's pool");
    Service {
        api: AppState::new(Store::new(pool)),
        gateway: None,
        campaign: None,
        request_timeout: request,
    }
    .router()
}

/// What a browser gets back from the router.
trait Browser {
    /// One GET from a browser origin: its status, CORS origin and body.
    fn browse(
        &self,
        path: &str,
    ) -> impl Future<Output = (StatusCode, Option<String>, Vec<u8>)> + Send;
}

impl Browser for Router {
    async fn browse(&self, path: &str) -> (StatusCode, Option<String>, Vec<u8>) {
        let request = Request::get(path)
            .header(ORIGIN, "https://handles.link")
            .body(Body::empty())
            .expect("a request");
        let response = self.clone().oneshot(request).await.expect("a response");
        let status = response.status();
        let origin = response
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .map(|value| value.to_str().expect("a header").to_string());
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        (status, origin, body.to_vec())
    }
}

#[tokio::test]
async fn a_request_past_its_timeout_is_answered_and_frees_its_connection() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            10,
            NamesEvent::bind(
                Address::repeat_byte(1),
                KnownPlatform::X,
                "1",
                "alice",
                1,
                true,
            ),
        )
        .await;
    // In the opposite order to a deployment's, so the request times out
    // while its statement still waits.
    let (statement, request) = (LONG, SHORT);
    let router = api(statement, request).await;

    let holding = suite.pool.named(HOLDER).await;
    let mut holder = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/lock_handles.sql"))
        .execute(&mut *holder)
        .await
        .expect("the handles are held");

    let asked = Instant::now();
    let searching = tokio::spawn({
        let router = router.clone();
        async move {
            router
                .browse(&format!("/v1/search?q=alice&chain={CHAIN}"))
                .await
        }
    });
    suite.pool.waits_on(API, HOLDER).await;
    let (status, origin, body) = searching.await.expect("the search");
    assert!(
        asked.elapsed() < statement,
        "answered at the request timeout"
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(origin.as_deref(), Some("*"), "a browser reads the refusal");
    let refusal: ErrorBody = serde_json::from_slice(&body).expect("the error envelope");
    assert_eq!(refusal.error.code, ErrorCode::Busy);

    // The handles are still held. Postgres announces no cancelled statement,
    // so the next request waits past the statement timeout, and gets the
    // pool's one connection only because the database stopped the search.
    sleep_until(asked + statement + request).await;
    let (status, _, body) = router.browse("/v1/status").await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let served: Status = serde_json::from_slice(&body).expect("the status");
    assert!(served.chains.iter().any(|chain| chain.chain_id == CHAIN));

    holder.rollback().await.expect("the handles are released");
    suite.done();
}

/// A read the statement timeout stops is answered 503 `busy`, as a request
/// past its own timeout is: a client retries both.
#[tokio::test]
async fn a_read_past_the_statement_timeout_is_answered_busy() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            10,
            NamesEvent::bind(
                Address::repeat_byte(1),
                KnownPlatform::X,
                "1",
                "alice",
                1,
                true,
            ),
        )
        .await;
    let router = api(SHORT, LONG).await;
    let holding = suite.pool.named(HOLDER).await;
    let mut holder = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/lock_handles.sql"))
        .execute(&mut *holder)
        .await
        .expect("the handles are held");

    let (status, origin, body) = router
        .browse(&format!("/v1/search?q=alice&chain={CHAIN}"))
        .await;
    holder.rollback().await.expect("the handles are released");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(origin.as_deref(), Some("*"), "a browser reads the refusal");
    let refusal: ErrorBody = serde_json::from_slice(&body).expect("the error envelope");
    assert_eq!(refusal.error.code, ErrorCode::Busy);
    suite.done();
}
