//! The balances route's log, read back through a subscriber of the test's
//! own: a failed call is logged, and no line holds the key or the path it
//! sits in.
//!
//! This binary holds one test. tracing caches each callsite's interest per
//! process, and a callsite another test's thread registers while this test
//! installs its subscriber can keep the interest it computed without it.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.

use std::{
    io,
    sync::{
        Arc,
        Mutex as StdMutex,
    },
};

use alloy::primitives::Address;
use axum::{
    body::Body,
    http::{
        Request,
        StatusCode,
    },
    Router,
};
use tokio::{
    net::TcpListener,
    sync::Mutex,
};
use tower::ServiceExt;
use url::Url;
use usernames_core::{
    api::{
        balances::{
            alchemy::{
                Alchemy,
                NetworkPair,
                Networks,
            },
            Balances,
            Limits,
        },
        AppState,
    },
    db::Store,
};
use usernames_fixtures::{
    ChainId,
    Suite,
};

const CHAIN: i64 = ChainId::BalancesLogChain.row();
const KEY: &str = "MARKER-key_0123456789";

static SUITE: Mutex<()> = Mutex::const_new(());

/// Every line a subscriber writes, kept to read back.
#[derive(Clone, Default)]
struct Log(Arc<StdMutex<Vec<u8>>>);

impl Log {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("the log").clone()).expect("UTF-8 lines")
    }
}

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("the log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The suite's route.
trait Route {
    /// The route over the suite's database, reading the suite's chain from
    /// Alchemy at `base`.
    fn balances_at(&self, base: &str) -> Router;
}

impl Route for Suite {
    fn balances_at(&self, base: &str) -> Router {
        let base: Url = base.parse().expect("a URL");
        let alchemy =
            Alchemy::mock(KEY.parse().expect("a key"), "suite".to_string(), base)
                .expect("a client");
        let pair: NetworkPair = format!("{CHAIN}=test-mainnet").parse().expect("a pair");
        let networks = Networks::try_from(vec![pair]).expect("networks");
        let balances = Balances::new(Some(alchemy), networks, Limits::default());
        AppState::new(Store::new(self.pool.clone()))
            .balances(Arc::new(balances))
            .router()
    }
}

/// A GET on a router.
trait Asks {
    /// One GET of `address`'s balances: the status.
    async fn balances_of(self, address: Address) -> StatusCode;
}

impl Asks for Router {
    async fn balances_of(self, address: Address) -> StatusCode {
        let request = Request::builder()
            .uri(format!("/v1/balances/{address:#x}"))
            .body(Body::empty())
            .expect("a request");
        self.oneshot(request).await.expect("an answer").status()
    }
}

/// A server answering 500 and a port nobody listens on: each failure is
/// logged, without the key, the path it sits in, or the server's address.
#[tokio::test]
async fn a_failed_call_logs_no_key() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let addr = listener.local_addr().expect("its address");
    let failing = Router::new().fallback(|| async { StatusCode::INTERNAL_SERVER_ERROR });
    let server = tokio::spawn(async move {
        axum::serve(listener, failing).await.expect("serving");
    });
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();

    let logging = tracing::subscriber::set_default(subscriber);
    let answered = suite
        .balances_at(&format!("http://{addr}/"))
        .balances_of(Address::repeat_byte(1))
        .await;
    let refused = suite
        .balances_at("http://127.0.0.1:1/")
        .balances_of(Address::repeat_byte(2))
        .await;
    drop(logging);

    assert_eq!((answered, refused), (StatusCode::OK, StatusCode::OK));
    let log = log.text();
    assert_eq!(log.matches("a balances page failed").count(), 2, "{log}");
    assert!(log.contains("500"), "{log}");
    for secret in ["MARKER", "by-address", &addr.to_string(), "127.0.0.1:1"] {
        assert!(!log.contains(secret), "{secret} in {log}");
    }
    server.abort();
    suite.store().forget().await;
    suite.done();
}
