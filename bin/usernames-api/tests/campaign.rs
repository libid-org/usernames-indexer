//! `POST /campaign/v1/activity` as the binary serves it: outside the CORS
//! layer, behind a key and its budget, refusing a body it will not read in
//! fixed words, and answering each row from a journey written through the
//! indexer's own window.
//!
//! The refusals run over a pool that never dials: each is decided before
//! the route reads the database. The answers run against the Postgres at
//! `DATABASE_URL`.

use alloy::primitives::{
    b256,
    Address,
    B256,
    U256,
};
use axum::{
    body::{
        Body,
        Bytes,
    },
    http::{
        header::{
            ACCESS_CONTROL_ALLOW_ORIGIN,
            ACCESS_CONTROL_REQUEST_METHOD,
            AUTHORIZATION,
            CONTENT_TYPE,
            ORIGIN,
            RETRY_AFTER,
        },
        HeaderMap,
        Method,
        Request,
        StatusCode,
    },
    Router,
};
use clap::Parser;
use futures_util::stream;
use http_body_util::BodyExt;
use serde::Serialize;
use sqlx::{
    postgres::PgPoolOptions,
    PgPool,
};
use std::{
    io,
    time::Duration,
};

use tokio::{
    sync::Mutex,
    time,
};
use tower::ServiceExt;
use usernames_api::{
    Config,
    Service,
};
use usernames_core::{
    api::{
        campaign::{
            self,
            Access,
            ActivityAnswer,
            ChainFigures,
            CountAmount,
            Entry,
            PaymentFigures,
            Row,
            RowActivity,
            TokenFigures,
            Totals,
            BATCHES,
            MAX_BODY_BYTES,
            ROUTE,
        },
        model::{
            ErrorBody,
            ErrorCode,
        },
        AppState,
    },
    chain::NATIVE_COIN,
    db::{
        campaign::ListedToken,
        Store,
    },
    events::{
        EscrowEvent,
        NamesEvent,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Events,
    Sessions,
    Suite,
};

const CHAIN: i64 = 31701;
/// A second chain, for what counts once across chains.
const OTHER_CHAIN: i64 = 31703;

static SUITE: Mutex<()> = Mutex::const_new(());
static OTHER_SUITE: Mutex<()> = Mutex::const_new(());

/// The key the suite calls with, and its SHA-256 as configured.
const KEY: &str = "campaign-suite-key";
const KEY_SHA256: &str =
    "975e2e31703f4404cfe3c6a458d8231ad8e0d9cb7810d15e4cd402510ddf5eb8";
const SECRET: &str = "campaign-suite-person-secret-0123456789";

const X: KnownPlatform = KnownPlatform::X;
const GOOGLE: KnownPlatform = KnownPlatform::Google;
/// A token `CAMPAIGN_TOKENS` lists on the suite's chain, and one it does
/// not: a payment in it counts nowhere.
const LISTED: Address = Address::repeat_byte(0x3E);
const UNLISTED: Address = Address::repeat_byte(0x3F);

/// Wallets on no other suite's chains: the route reads every chain.
const ALICE: Address = Address::repeat_byte(0x3A);
const SENDER: Address = Address::repeat_byte(0x3B);
const NOBODY: Address = Address::repeat_byte(0x3C);
const ALICE_X_ID: &str = "7700000001";
const ALICE_HANDLE: &str = "campaign_alice";
const ALICE_SUB: &str = "7700000002";
const ALICE_EMAIL: &str = "campaign.alice@example.com";
/// The X account one wallet binds on both chains.
const ACROSS_X_ID: &str = "7700000021";
const ACROSS_HANDLE: &str = "campaign_across";

/// `HMAC-SHA256(SECRET, wallet)`, pinned.
const ALICE_KEY: B256 =
    b256!("b5add11dc30081e7095c8478e49708183d52378d08bc9c9111e188848eb01266");
const SENDER_KEY: B256 =
    b256!("03c02a2e9593539e451da3c6cc6e7c265ec488a13541de9519098264b9c8d8b6");

/// Block `n` is written at unix second `1_700_000_000 + n`: `IN` falls on
/// 2023-11-14 UTC, inside the period asked, `AFTER` on 2023-11-17, past it.
const IN: u64 = 10;
const AFTER: u64 = 200_000;
const FROM: &str = "2023-11-14T00:00:00Z";
const TO: &str = "2023-11-16T00:00:00Z";

/// A request body as a caller sends it.
#[derive(Debug, Default, Serialize)]
struct Ask {
    #[serde(skip_serializing_if = "Option::is_none")]
    entries: Option<Vec<Entry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wallets: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    x_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    emails: Option<Vec<String>>,
    from: String,
    to: String,
}

impl Ask {
    /// `entries` over the suite's period.
    fn entries(entries: Vec<Entry>) -> Self {
        Self {
            entries: Some(entries),
            ..Self::period()
        }
    }

    /// No list yet, over the suite's period.
    fn period() -> Self {
        Self {
            from: FROM.into(),
            to: TO.into(),
            ..Self::default()
        }
    }

    /// The same lists over the suite's period.
    fn clone_lists(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            wallets: self.wallets.clone(),
            x_ids: self.x_ids.clone(),
            emails: self.emails.clone(),
            ..Self::period()
        }
    }

    fn bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a body")
    }
}

/// What one call came back with.
struct Served {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Served {
    /// The answer; a refusal here fails the test.
    fn answer(self) -> ActivityAnswer {
        assert_eq!(
            self.status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&self.body)
        );
        serde_json::from_slice(&self.body).expect("the answer's shape")
    }

    /// The status and the refusal in the API's envelope.
    fn refusal(self) -> (StatusCode, ErrorBody) {
        let refused = serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "{}: not the error shape ({e}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        });
        (self.status, refused)
    }
}

/// The binary's whole router, campaign route on.
#[derive(Clone)]
struct Campaign {
    router: Router,
}

impl Campaign {
    /// Over a pool that never dials.
    fn offline() -> Self {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .expect("lazy pool");
        Self::over(pool)
    }

    /// Over `pool`, counting the coin and the listed token from one unit,
    /// with the binary's batch slots.
    fn over(pool: PgPool) -> Self {
        Self::serving(pool, settings(1, BATCHES))
    }

    /// Over `pool`, serving `campaign`.
    fn serving(pool: PgPool, campaign: campaign::Config) -> Self {
        let router = Service {
            api: AppState::new(Store::new(pool)),
            gateway: None,
            campaign: Some(campaign),
        }
        .router();
        Self { router }
    }

    /// One request as the router serves it.
    async fn send(&self, request: Request<Body>) -> Served {
        let response = self.router.clone().oneshot(request).await.expect("request");
        let status = response.status();
        let headers = response.headers().clone();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes()
            .to_vec();
        Served {
            status,
            headers,
            body,
        }
    }

    /// A POST with `key`, when any, carrying `body`.
    async fn post(&self, key: Option<&str>, body: Vec<u8>) -> Served {
        let mut request = Request::post(ROUTE).header(CONTENT_TYPE, "application/json");
        if let Some(key) = key {
            request = request.header(AUTHORIZATION, format!("Bearer {key}"));
        }
        self.send(request.body(Body::from(body)).expect("a request"))
            .await
    }

    /// A POST with the suite's key.
    async fn ask(&self, ask: &Ask) -> Served {
        self.post(Some(KEY), ask.bytes()).await
    }

    /// A browser's preflight of a cross-origin POST to `path`.
    async fn preflight(&self, path: &str) -> Served {
        let request = Request::builder()
            .method(Method::OPTIONS)
            .uri(path)
            .header(ORIGIN, "https://site.example")
            .header(ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .body(Body::empty())
            .expect("a request");
        self.send(request).await
    }
}

/// The suite's chain with the journey written: alice links an X account
/// and publishes its handle, links a Google account, and is paid by the
/// sender inside the period in the coin, a listed and an unlisted token,
/// and again after it.
async fn journey() -> Suite {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mut tx = NamesEvent::bind(ALICE, X, ALICE_X_ID, ALICE_HANDLE, 1, true);
    tx.extend(NamesEvent::bind(
        ALICE,
        GOOGLE,
        ALICE_SUB,
        ALICE_EMAIL,
        1,
        false,
    ));
    suite.apply_tx(IN, tx).await;
    suite.apply(IN + 1, forward(NATIVE_COIN, 5)).await;
    suite.apply(IN + 2, forward(LISTED, 9)).await;
    suite.apply(IN + 3, forward(UNLISTED, 11)).await;
    suite.apply(AFTER, forward(NATIVE_COIN, 7)).await;
    suite
}

/// The sender pays alice's handle in `token`, forwarded to her at once.
fn forward(token: Address, amount: u64) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Forwarded {
        handle_node: X.handle_node(ALICE_HANDLE).expect("an X handle"),
        token,
        sender: SENDER,
        holder: ALICE,
        amount: U256::from(amount),
        received: U256::from(amount),
    })
}

/// The period's payments between alice and the sender, one way: 9 of the
/// listed token and 5 of the chain's coin.
fn paid() -> PaymentFigures {
    PaymentFigures {
        tokens: vec![
            TokenFigures {
                token: LISTED,
                count: 1,
                amount: "9".into(),
            },
            TokenFigures {
                token: NATIVE_COIN,
                count: 1,
                amount: "5".into(),
            },
        ],
        counterparties: 1,
    }
}

fn no_payments() -> PaymentFigures {
    PaymentFigures {
        tokens: vec![],
        counterparties: 0,
    }
}

fn nothing() -> CountAmount {
    CountAmount {
        count: 0,
        amount: "0".into(),
    }
}

/// Alice's row on the suite's chain: two links, her name, two payments in.
fn alice_activity() -> RowActivity {
    RowActivity {
        totals: Totals {
            sent: 0,
            received: 2,
            links: 2,
            referrals: 0,
            published: 1,
        },
        chains: vec![ChainFigures {
            chain_id: CHAIN,
            sent: no_payments(),
            received: paid(),
            links: 2,
            referrals: nothing(),
            refunds: vec![],
            bind_fees: nothing(),
            published: 1,
        }],
    }
}

fn sender_activity() -> RowActivity {
    RowActivity {
        totals: Totals {
            sent: 2,
            ..Totals::default()
        },
        chains: vec![ChainFigures {
            chain_id: CHAIN,
            sent: paid(),
            received: no_payments(),
            links: 0,
            referrals: nothing(),
            refunds: vec![],
            bind_fees: nothing(),
            published: 0,
        }],
    }
}

#[tokio::test]
async fn each_row_answers_from_its_well_formed_identifiers() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let alice_by_email_and_id = Entry {
        email: Some(ALICE_EMAIL.into()),
        x_id: Some(ALICE_X_ID.into()),
        ..Entry::default()
    };
    let sender = Entry {
        wallet: Some(SENDER.to_string().to_lowercase()),
        ..Entry::default()
    };
    let nobody = Entry {
        wallet: Some(NOBODY.to_string()),
        ..Entry::default()
    };
    let mixed = Entry {
        x_username: Some(ALICE_HANDLE.to_uppercase()),
        email: Some("not-an-email".into()),
        ..Entry::default()
    };
    let malformed = Entry {
        email: Some("two@at@example.com".into()),
        wallet: Some("0x3a3a".into()),
        ..Entry::default()
    };
    let alice_by_wallet = Entry {
        wallet: Some(ALICE.to_string()),
        ..Entry::default()
    };
    let asked = vec![
        alice_by_email_and_id,
        sender,
        nobody,
        mixed,
        malformed,
        alice_by_wallet,
    ];

    let answer = campaign.ask(&Ask::entries(asked.clone())).await.answer();

    let alice = |asked: Entry| Row {
        asked,
        person_keys: vec![ALICE_KEY],
        activity: Some(alice_activity()),
    };
    let none = |asked: Entry| Row {
        asked,
        person_keys: vec![],
        activity: None,
    };
    let expected = vec![
        alice(asked[0].clone()),
        Row {
            asked: asked[1].clone(),
            person_keys: vec![SENDER_KEY],
            activity: Some(sender_activity()),
        },
        none(asked[2].clone()),
        alice(asked[3].clone()),
        none(asked[4].clone()),
        alice(asked[5].clone()),
    ];
    assert_eq!(answer.rows, expected);
    let indexed = answer
        .chains
        .iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(indexed.last_indexed_block, Some(AFTER));
    assert_eq!(indexed.lag_blocks, Some(0));
    suite.done();
}

#[tokio::test]
async fn a_list_of_one_type_answers_a_row_per_identifier() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let ask = Ask {
        x_ids: Some(vec![ALICE_X_ID.into(), "12ab".into()]),
        ..Ask::period()
    };

    let answer = campaign.ask(&ask).await.answer();

    let by_id = |id: &str| Entry {
        x_id: Some(id.into()),
        ..Entry::default()
    };
    assert_eq!(
        answer.rows,
        vec![
            Row {
                asked: by_id(ALICE_X_ID),
                person_keys: vec![ALICE_KEY],
                activity: Some(alice_activity()),
            },
            Row {
                asked: by_id("12ab"),
                person_keys: vec![],
                activity: None,
            },
        ]
    );
    suite.done();
}

/// The listed token's minimum, from the setting, reaches the read: the 9
/// paid in it, under a minimum of 10, adds to its amount and to no count.
#[tokio::test]
async fn a_payment_under_its_listed_minimum_moves_the_amount_only() {
    let suite = journey().await;
    let campaign = Campaign::serving(suite.pool.clone(), settings(10, BATCHES));
    let ask = Ask {
        wallets: Some(vec![ALICE.to_string()]),
        ..Ask::period()
    };

    let answer = campaign.ask(&ask).await.answer();

    let [row] = answer.rows.try_into().expect("one row");
    let activity = row.activity.expect("alice's activity");
    let [chain] = activity.chains.try_into().expect("the suite's chain");
    assert_eq!(
        chain.received,
        PaymentFigures {
            tokens: vec![
                TokenFigures {
                    token: LISTED,
                    count: 0,
                    amount: "9".into(),
                },
                TokenFigures {
                    token: NATIVE_COIN,
                    count: 1,
                    amount: "5".into(),
                },
            ],
            counterparties: 1,
        }
    );
    assert_eq!(activity.totals.received, 1);
    suite.done();
}

/// One X account bound and published by one wallet on two chains is one
/// link and one published name in the totals, and one on each chain.
#[tokio::test]
async fn one_identity_on_two_chains_totals_one_link() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = Suite::open(&OTHER_SUITE, OTHER_CHAIN).await;
    let wallet = Address::left_padding_from(&[0x3A, 0x0C]);
    for chain in [&suite, &other] {
        let bind = NamesEvent::bind(wallet, X, ACROSS_X_ID, ACROSS_HANDLE, 1, true);
        chain.apply_tx(IN, bind).await;
    }
    let campaign = Campaign::over(suite.pool.clone());
    let ask = Ask {
        wallets: Some(vec![wallet.to_string()]),
        ..Ask::period()
    };

    let answer = campaign.ask(&ask).await.answer();

    let [row] = answer.rows.try_into().expect("one row");
    let activity = row.activity.expect("the wallet's activity");
    let per_chain: Vec<(i64, i64, i64)> = activity
        .chains
        .iter()
        .map(|chain| (chain.chain_id, chain.links, chain.published))
        .collect();
    assert_eq!(per_chain, [(CHAIN, 1, 1), (OTHER_CHAIN, 1, 1)]);
    assert_eq!(
        activity.totals,
        Totals {
            links: 1,
            published: 1,
            ..Totals::default()
        }
    );
    other.done();
    suite.done();
}

/// With one batch slot, a second batch while the first reads is answered
/// 503, and `/v1` still reads through the same pool.
#[tokio::test]
async fn a_batch_past_the_slots_is_refused_while_v1_reads() {
    let suite = journey().await;
    // The route reads on sessions of its own name, so the wait below is the
    // first batch's wait and no other session's.
    const ROUTE_SESSIONS: &str = "campaign route under test";
    const HOLDER: &str = "holding the address events";
    let campaign =
        Campaign::serving(suite.pool.named(ROUTE_SESSIONS).await, settings(1, 1));
    let holding = suite.pool.named(HOLDER).await;
    let mut hold = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/lock_address_events.sql"))
        .execute(&mut *hold)
        .await
        .expect("the address events are held");
    let by_wallet = Ask {
        wallets: Some(vec![ALICE.to_string()]),
        ..Ask::period()
    };
    let first = tokio::spawn({
        let (campaign, ask) = (campaign.clone(), by_wallet.clone_lists());
        async move { campaign.ask(&ask).await }
    });
    suite.pool.waits_on(ROUTE_SESSIONS, HOLDER).await;

    let (status, refused) =
        time::timeout(Duration::from_secs(5), campaign.ask(&by_wallet))
            .await
            .expect("refused without waiting on the held table")
            .refusal();
    let status_read = campaign
        .send(
            Request::get("/v1/status")
                .body(Body::empty())
                .expect("a request"),
        )
        .await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.error.code, ErrorCode::Busy);
    assert_eq!(status_read.status, StatusCode::OK);
    hold.rollback().await.expect("the hold ends");
    let answer = first.await.expect("the first batch").answer();
    assert_eq!(answer.rows.len(), 1);
    suite.done();
}

#[tokio::test]
async fn a_thousand_identifiers_are_answered() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let wallets: Vec<String> = (0u16..1000)
        .map(|n| {
            let [high, low] = n.to_be_bytes();
            Address::left_padding_from(&[0x3C, 0xFF, high, low]).to_string()
        })
        .collect();
    let ask = Ask {
        wallets: Some(wallets),
        ..Ask::period()
    };

    let answer = campaign.ask(&ask).await.answer();

    assert_eq!(answer.rows.len(), 1000);
    assert!(answer.rows.iter().all(|row| row.activity.is_none()));
    suite.done();
}

#[tokio::test]
async fn a_preflight_gets_no_cross_origin_grant() {
    let campaign = Campaign::offline();

    let served = campaign.preflight(ROUTE).await;
    let read_api = campaign.preflight("/v1/status").await;

    assert_eq!(served.headers.get(ACCESS_CONTROL_ALLOW_ORIGIN), None);
    // The same preflight on a read route is granted: the layer is there.
    assert!(read_api.headers.contains_key(ACCESS_CONTROL_ALLOW_ORIGIN));
}

/// A caller without a key cannot make the route read a body: one that
/// never ends is refused at once.
#[tokio::test]
async fn a_missing_key_is_refused_before_the_body_is_read() {
    let campaign = Campaign::offline();
    let endless = stream::pending::<Result<Bytes, io::Error>>();
    let request = Request::post(ROUTE)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from_stream(endless))
        .expect("a request");

    let served = time::timeout(Duration::from_secs(5), campaign.send(request))
        .await
        .expect("refused without waiting for the body");

    let (status, refused) = served.refusal();
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(refused.error.code, ErrorCode::Unauthorized);
}

#[tokio::test]
async fn a_wrong_or_missing_key_is_unauthorized() {
    let campaign = Campaign::offline();
    let body = Ask::entries(vec![]).bytes();

    for key in [None, Some("campaign-suite-kez"), Some("")] {
        let (status, refused) = campaign.post(key, body.clone()).await.refusal();
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{key:?}");
        assert_eq!(refused.error.code, ErrorCode::Unauthorized, "{key:?}");
    }
}

#[tokio::test]
async fn a_body_past_the_byte_limit_is_refused_unread() {
    let campaign = Campaign::offline();
    let long = format!("{}@example.com", "a".repeat(200));
    let ask = Ask {
        emails: Some(vec![long; 1000]),
        ..Ask::period()
    };
    assert!(ask.bytes().len() > MAX_BODY_BYTES);

    let (status, refused) = campaign.ask(&ask).await.refusal();

    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(refused.error.code, ErrorCode::BodyTooLarge);
}

#[tokio::test]
async fn more_than_a_thousand_identifiers_are_refused() {
    let campaign = Campaign::offline();
    let in_one_list = Ask {
        x_ids: Some(vec!["1".into(); 1001]),
        ..Ask::period()
    };
    let two_per_entry = Ask::entries(vec![
        Entry {
            x_id: Some("1".into()),
            email: Some("a@example.com".into()),
            ..Entry::default()
        };
        501
    ]);

    for ask in [in_one_list, two_per_entry] {
        let (status, refused) = campaign.ask(&ask).await.refusal();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(refused.error.code, ErrorCode::TooManyIdentifiers);
    }
}

#[tokio::test]
async fn an_unreadable_body_is_refused_in_fixed_words() {
    let campaign = Campaign::offline();
    let leaked = "leaked.value@example.com";
    let emails = Ask {
        emails: Some(vec![leaked.into()]),
        ..Ask::period()
    };
    let mut cut = emails.bytes();
    cut.truncate(cut.len() - 2);
    let bad_time = Ask {
        from: leaked.into(),
        ..emails.clone_lists()
    };
    let two_lists = Ask {
        wallets: Some(vec![leaked.into()]),
        ..emails.clone_lists()
    };
    let no_list = Ask::period();

    let mut messages = Vec::new();
    for body in [cut, bad_time.bytes(), two_lists.bytes(), no_list.bytes()] {
        let (status, refused) = campaign.post(Some(KEY), body).await.refusal();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(refused.error.code, ErrorCode::InvalidBody);
        messages.push(refused.error.message);
    }
    messages.dedup();
    assert_eq!(messages.len(), 1, "one fixed message: {messages:?}");
    assert!(!messages[0].contains("leaked"), "{}", messages[0]);
}

#[tokio::test]
async fn a_period_that_does_not_move_forward_is_refused() {
    let campaign = Campaign::offline();
    let backwards = Ask {
        from: TO.into(),
        to: FROM.into(),
        ..Ask::entries(vec![])
    };

    let (status, refused) = campaign.ask(&backwards).await.refusal();

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused.error.code, ErrorCode::InvalidPeriod);
}

#[tokio::test(start_paused = true)]
async fn a_key_past_its_budget_waits_the_retry_after() {
    let campaign = Campaign::offline();
    let refused_body = Ask::period().bytes();
    for _ in 0..120 {
        let (status, _) = campaign
            .post(Some(KEY), refused_body.clone())
            .await
            .refusal();
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let limited = campaign.post(Some(KEY), refused_body.clone()).await;
    let retry_after = limited.headers.get(RETRY_AFTER).cloned();
    let (status, refused) = limited.refusal();
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.error.code, ErrorCode::RateLimited);
    assert_eq!(retry_after.as_ref().map(|v| v.as_bytes()), Some(&b"1"[..]));

    time::advance(Duration::from_secs(1)).await;
    let (status, _) = campaign.post(Some(KEY), refused_body).await.refusal();
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// The campaign settings, on a command line that holds every other one.
fn config(extra: &[&str]) -> Config {
    let mut argv = vec![
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
    ];
    argv.extend_from_slice(extra);
    Config::try_parse_from(argv).expect("parse")
}

/// The suite's key and secret, its `CAMPAIGN_TOKENS` with the listed
/// token from `listed_minimum`, and `batches` slots.
fn settings(listed_minimum: u64, batches: usize) -> campaign::Config {
    let access = Access::new(
        vec![KEY_SHA256.parse().expect("a key hash")],
        SECRET.parse().expect("a person secret"),
    )
    .expect("one key");
    let tokens = tokens(listed_minimum)
        .split(',')
        .map(|token| token.parse::<ListedToken>().expect("a listed token"))
        .collect();
    campaign::Config {
        access,
        tokens,
        batches,
    }
}

/// The suite's `CAMPAIGN_TOKENS`: the chain's coin from one unit, and the
/// listed token from `listed_minimum`.
fn tokens(listed_minimum: u64) -> String {
    format!("{CHAIN}:{NATIVE_COIN}:1,{CHAIN}:{LISTED}:{listed_minimum}")
}

#[test]
fn without_any_setting_the_route_is_absent() {
    let access = config(&[]).campaign().expect("nothing set is not an error");
    assert!(access.is_none());
}

#[test]
fn all_three_settings_turn_the_route_on() {
    let tokens = tokens(1);
    let campaign = config(&[
        "--campaign-key-sha256",
        KEY_SHA256,
        "--campaign-person-secret",
        SECRET,
        "--campaign-tokens",
        &tokens,
    ])
    .campaign()
    .expect("a whole configuration");
    assert!(campaign.is_some());
}

/// One or two of the three settings, in each combination, is refused by a
/// message naming each one missing.
#[test]
fn part_of_a_campaign_configuration_is_refused() {
    let tokens = tokens(1);
    let settings = [
        ("CAMPAIGN_KEY_SHA256", ["--campaign-key-sha256", KEY_SHA256]),
        (
            "CAMPAIGN_PERSON_SECRET",
            ["--campaign-person-secret", SECRET],
        ),
        ("CAMPAIGN_TOKENS", ["--campaign-tokens", tokens.as_str()]),
    ];
    for set in 1..(1 << settings.len()) - 1 {
        let chosen = |i: usize| set & (1 << i) != 0;
        let extra: Vec<&str> = (0..settings.len())
            .filter(|&i| chosen(i))
            .flat_map(|i| settings[i].1)
            .collect();
        let refused = config(&extra)
            .campaign()
            .expect_err("part of a configuration");
        let message = refused.to_string();
        for (i, (name, _)) in settings.iter().enumerate() {
            assert_eq!(message.contains(name), !chosen(i), "{set:03b}: {message}");
        }
    }
}

#[test]
fn a_third_key_hash_is_refused() {
    let keys = [KEY_SHA256; 3].join(",");
    let tokens = tokens(1);
    let refused = config(&[
        "--campaign-key-sha256",
        &keys,
        "--campaign-person-secret",
        SECRET,
        "--campaign-tokens",
        &tokens,
    ])
    .campaign()
    .expect_err("three keys");
    assert!(refused.to_string().contains("one or two"), "{refused}");
}

#[test]
fn a_mangled_hash_does_not_parse() {
    let mangled = &KEY_SHA256[..63];
    let argv = [
        "usernames-api",
        "--database-url",
        "postgres://u:p@h/db",
        "--campaign-key-sha256",
        mangled,
    ];
    assert!(Config::try_parse_from(argv).is_err());
}

/// A short secret parses, and is refused by a message that does not quote
/// it: a parser's error would print it to the log.
#[test]
fn a_short_secret_is_refused_without_its_value() {
    let short = &SECRET[..31];
    let tokens = tokens(1);
    let refused = config(&[
        "--campaign-key-sha256",
        KEY_SHA256,
        "--campaign-person-secret",
        short,
        "--campaign-tokens",
        &tokens,
    ])
    .campaign()
    .expect_err("a 31-byte secret");
    let message = format!("{refused:#}");
    assert!(message.contains("at least 32 bytes"), "{message}");
    assert!(!message.contains(short), "{message}");
}

#[tokio::test]
async fn without_the_settings_the_route_is_not_served() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("lazy pool");
    let router = Service {
        api: AppState::new(Store::new(pool)),
        gateway: None,
        campaign: None,
    }
    .router();
    let request = Request::post(ROUTE)
        .header(AUTHORIZATION, format!("Bearer {KEY}"))
        .body(Body::from(Ask::entries(vec![]).bytes()))
        .expect("a request");

    let response = router.oneshot(request).await.expect("request");

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
