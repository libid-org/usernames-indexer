//! The campaign route's log, read back through a subscriber of the test's
//! own at every level: an answered request, refused ones and the settings
//! leave no identifier, node, wallet, key, key hash or secret in it, and the
//! answered request's line names its partner.
//!
//! This binary holds one test. tracing caches each callsite's interest per
//! process, and a callsite another test's thread registers while this test
//! installs its subscriber can keep the interest it computed without it.
//! Runs against the Postgres at `DATABASE_URL`.

use std::{
    io,
    sync::{
        Arc,
        Mutex,
    },
};

use alloy::primitives::Address;
use axum::{
    body::Body,
    http::{
        header::{
            AUTHORIZATION,
            CONTENT_TYPE,
        },
        Request,
        StatusCode,
    },
    Router,
};
use clap::Parser;
use http_body_util::BodyExt;
use serde::Serialize;
use tokio::sync;
use tower::ServiceExt;

use usernames_api::{
    Config,
    Service,
};
use usernames_core::{
    api::{
        campaign::{
            ActivityAnswer,
            Entry,
            ROUTE,
        },
        AppState,
        REQUEST_TIMEOUT,
    },
    db::Store,
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Events,
    IdNode,
    Suite,
};

const CHAIN: i64 = 31702;

static SUITE: sync::Mutex<()> = sync::Mutex::const_new(());

const KEY: &str = "campaign-log-key";
const PARTNER: &str = "campaign-logged-partner";
const KEY_SHA256: &str =
    "46a0f0755ec14a43e9388d463bd7c750932bee355132d8077ee36c8d9dbba26b";
const SECRET: &str = "campaign-log-person-secret-0123456789";

/// A wallet on no other suite's chains, and what it is known by.
const HOLDER: Address = Address::repeat_byte(0x3D);
const X_ID: &str = "7700000011";
const HANDLE: &str = "campaign_logged";
const SUB: &str = "7700000012";
const EMAIL: &str = "campaign.logged@example.com";
const TELEGRAM_ID: &str = "7700000013";
const TELEGRAM_HANDLE: &str = "campaign_logged_tg";

/// Every line a subscriber writes, kept to read back.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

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

/// A request body as a caller sends it.
#[derive(Serialize)]
struct Ask {
    entries: Vec<Entry>,
    from: &'static str,
    to: &'static str,
}

/// The binary's router, called the way a campaign partner calls it.
struct Partner(Router);

impl Partner {
    /// One POST to the route with `key`; its status and body.
    async fn post(&self, key: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
        let request = Request::post(ROUTE)
            .header(CONTENT_TYPE, "application/json")
            .header(AUTHORIZATION, format!("Bearer {key}"))
            .body(Body::from(body))
            .expect("a request");
        let response = self.0.clone().oneshot(request).await.expect("request");
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, body.to_vec())
    }
}

#[tokio::test]
async fn the_campaign_log_holds_no_identifier_node_wallet_or_secret() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mut tx = NamesEvent::bind(HOLDER, KnownPlatform::X, X_ID, HANDLE, 1, true);
    tx.extend(NamesEvent::bind(
        HOLDER,
        KnownPlatform::Google,
        SUB,
        EMAIL,
        1,
        false,
    ));
    tx.extend(NamesEvent::bind(
        HOLDER,
        KnownPlatform::Telegram,
        TELEGRAM_ID,
        TELEGRAM_HANDLE,
        1,
        false,
    ));
    suite.apply_tx(10, tx).await;

    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    let logging = tracing::subscriber::set_default(subscriber);

    let partner_key = format!("{PARTNER}:{KEY_SHA256}");
    let config = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
        "--campaign-key-sha256",
        partner_key.as_str(),
        "--campaign-person-secret",
        SECRET,
    ])
    .expect("parse");
    let campaign = config.campaign().expect("both set").expect("the route on");
    tracing::info!(?config, ?campaign, "the settings as a log would show them");
    let partner = Partner(
        Service {
            api: AppState::new(Store::new(suite.pool.clone())),
            gateway: None,
            campaign: Some(campaign),
            request_timeout: REQUEST_TIMEOUT,
        }
        .router(),
    );
    let ask = Ask {
        entries: vec![Entry {
            wallet: Some(HOLDER.to_string()),
            x_id: Some(X_ID.into()),
            x_username: Some(HANDLE.into()),
            email: Some(EMAIL.into()),
            telegram_id: Some(TELEGRAM_ID.into()),
        }],
        from: "2023-11-14T00:00:00Z",
        to: "2023-11-16T00:00:00Z",
    };
    let body = serde_json::to_vec(&ask).expect("a body");

    let (status, answered) = partner.post(KEY, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let answer: ActivityAnswer = serde_json::from_slice(&answered).expect("the answer");
    let (status, _) = partner.post(SECRET, body.clone()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let mut cut = body;
    cut.truncate(cut.len() - 2);
    let (status, _) = partner.post(KEY, cut).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    drop(logging);

    let log = log.text().to_lowercase();
    assert!(
        log.contains("the settings"),
        "the subscriber caught nothing"
    );
    let batch_line = log
        .lines()
        .find(|line| line.contains("campaign batch answered"))
        .expect("the answered batch's line");
    assert!(batch_line.contains(PARTNER), "{batch_line}");
    let hex = |bytes: &[u8]| alloy::hex::encode(bytes);
    let x = KnownPlatform::X;
    let google = KnownPlatform::Google;
    let needles = [
        X_ID.to_owned(),
        HANDLE.to_owned(),
        EMAIL.to_owned(),
        TELEGRAM_ID.to_owned(),
        SECRET.to_owned(),
        KEY.to_owned(),
        KEY_SHA256.to_owned(),
        hex(HOLDER.as_slice()),
        hex(x.id_node(X_ID).as_slice()),
        hex(x.handle_node(HANDLE).expect("a handle").as_slice()),
        hex(google.handle_node(EMAIL).expect("an email").as_slice()),
        hex(KnownPlatform::Telegram.id_node(TELEGRAM_ID).as_slice()),
        hex(answer.data[0].person_keys[0].as_slice()),
    ];
    for needle in needles {
        assert!(!log.contains(&needle.to_lowercase()), "{needle} in the log");
    }
    suite.done();
}
