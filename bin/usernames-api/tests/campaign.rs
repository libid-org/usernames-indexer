//! `POST /campaign/v1/activity` as the binary serves it: outside the CORS
//! layer, behind a key, refusing a body it will not read in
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
            Entry,
            Record,
            BATCHES,
            MAX_BODY_BYTES,
            ROUTE,
        },
        model::{
            ErrorBody,
            ErrorCode,
        },
        AppState,
        REQUEST_TIMEOUT,
    },
    chain::NATIVE_COIN,
    db::{
        campaign::{
            Accounts,
            CAMPAIGN_DEADLINE,
        },
        Store,
    },
    events::{
        EscrowEvent,
        NamesEvent,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainId,
    Events,
    Sessions,
    Suite,
};

const CHAIN: i64 = ChainId::CampaignChain.row();

static SUITE: Mutex<()> = Mutex::const_new(());

/// The key the suite calls with, and its partner and SHA-256 as configured.
const KEY: &str = "campaign-suite-key";
const PARTNER_KEY: &str =
    "campaign-suite:975e2e31703f4404cfe3c6a458d8231ad8e0d9cb7810d15e4cd402510ddf5eb8";
/// The suite partner's next key during a rotation, and its SHA-256.
const ROTATED_KEY: &str = "campaign-rotated-key";
const ROTATED_SHA256: &str =
    "e22b868aead5f51b2ac560725ba77cd391d3ad7ffceaa4ae159b275da032de22";
/// A second partner's key, and its SHA-256.
const OTHER_KEY: &str = "campaign-other-key";
const OTHER_SHA256: &str =
    "de081c868530a70b61fd6a2747b9abf0cd1dd6843e910e1fc5efc812bfe1b130";
const SECRET: &str = "campaign-suite-person-secret-0123456789";

const X: KnownPlatform = KnownPlatform::X;
const GOOGLE: KnownPlatform = KnownPlatform::Google;
/// Two tokens besides the chain's coin: a payment in any token counts.
const TOKEN: Address = Address::repeat_byte(0x3E);
const OTHER_TOKEN: Address = Address::repeat_byte(0x3F);

/// Wallets on no other suite's chains: the route reads every chain.
const ALICE: Address = Address::repeat_byte(0x3A);
const SENDER: Address = Address::repeat_byte(0x3B);
const NOBODY: Address = Address::repeat_byte(0x3C);
const BOB: Address = Address::repeat_byte(0x34);
const CAROL: Address = Address::repeat_byte(0x35);
/// Dana's X account, linked in the period, where Dana pays once, and moved
/// to another wallet after it; and Erin's, first linked after the period.
const DANA: Address = Address::repeat_byte(0x36);
const DANA_LATER: Address = Address::repeat_byte(0x37);
const ERIN: Address = Address::repeat_byte(0x38);
const ALICE_X_ID: &str = "7700000001";
const ALICE_HANDLE: &str = "campaign_alice";
const ALICE_SUB: &str = "7700000002";
const ALICE_EMAIL: &str = "campaign.alice@example.com";
const ALICE_TELEGRAM_ID: &str = "7700000003";
const ALICE_TELEGRAM_HANDLE: &str = "campaign_alice_tg";
const BOB_X_ID: &str = "7700000004";
const CAROL_X_ID: &str = "7700000005";
const DANA_X_ID: &str = "7700000006";
const DANA_HANDLE: &str = "campaign_dana";
const ERIN_X_ID: &str = "7700000007";
/// Three X handles nobody holds when the sender pays them: bob binds the
/// first and carol the second.
const NEW_HANDLES: [&str; 3] = ["campaign_bob", "campaign_carol", "campaign_nobody"];

/// `HMAC-SHA256(SECRET, partner || wallet)` for the suite's partner,
/// `campaign-suite`, pinned.
const ALICE_KEY: B256 =
    b256!("0b9da8601e0483dbaf7c2b781d03b172bc237929fe3a7ffc7a3d247604a43e36");
const SENDER_KEY: B256 =
    b256!("766fb058fc19950e5ec0b232242785570e67cf6dd22bc02f4e412b4fe70905ba");
/// The same for the second partner, `campaign-other`, and alice's wallet.
const ALICE_OTHER_KEY: B256 =
    b256!("ffc7da6e89216977c43f521f25cef474c35ec278c8adf2253d873fdff26d5d72");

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
    telegram_ids: Option<Vec<String>>,
    from: String,
    to: String,
    /// A field the route does not take.
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens: Option<Vec<String>>,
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

    fn bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a body")
    }
}

/// An entry by a wallet alone.
fn by_wallet(wallet: impl ToString) -> Entry {
    Entry {
        wallet: Some(wallet.to_string()),
        ..Entry::default()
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

    /// Over `pool`, with the binary's batch slots.
    fn over(pool: PgPool) -> Self {
        Self::serving(pool, settings(BATCHES))
    }

    /// Over `pool`, serving `campaign`.
    fn serving(pool: PgPool, campaign: campaign::Config) -> Self {
        let router = Service {
            api: AppState::new(Store::new(pool)),
            gateway: None,
            campaign: Some(campaign),
            request_timeout: REQUEST_TIMEOUT,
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

/// The suite's chain with the journey written, inside the period but for
/// the last payment:
/// - alice links an X account and publishes its handle, and links a Google
///   and a Telegram account;
/// - the sender forwards to alice's handle in the coin and two tokens, and
///   again after the period;
/// - the sender deposits to the three new handles; bob and carol bind and
///   claim theirs, and bob then pays the third.
async fn journey() -> Suite {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mut tx = NamesEvent::bind(ALICE, Account(X, ALICE_X_ID, ALICE_HANDLE), 1, true);
    tx.extend(NamesEvent::bind(
        ALICE,
        Account(GOOGLE, ALICE_SUB, ALICE_EMAIL),
        1,
        false,
    ));
    tx.extend(NamesEvent::bind(
        ALICE,
        Account(
            KnownPlatform::Telegram,
            ALICE_TELEGRAM_ID,
            ALICE_TELEGRAM_HANDLE,
        ),
        1,
        false,
    ));
    suite.apply_tx(IN, tx).await;
    suite.apply(IN + 1, forward(NATIVE_COIN, 5)).await;
    suite.apply(IN + 2, forward(TOKEN, 9)).await;
    suite.apply(IN + 3, forward(OTHER_TOKEN, 11)).await;
    for (block, handle) in (IN + 4..).zip(NEW_HANDLES) {
        suite.apply(block, deposit(SENDER, handle)).await;
    }
    let [bobs, carols, unheld] = NEW_HANDLES;
    suite
        .apply_tx(
            IN + 7,
            NamesEvent::bind(BOB, Account(X, BOB_X_ID, bobs), 1, false),
        )
        .await;
    suite.apply(IN + 8, claim(BOB, bobs)).await;
    suite
        .apply_tx(
            IN + 9,
            NamesEvent::bind(CAROL, Account(X, CAROL_X_ID, carols), 1, false),
        )
        .await;
    suite.apply(IN + 10, claim(CAROL, carols)).await;
    suite.apply(IN + 11, deposit(BOB, unheld)).await;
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
        source: None,
    })
}

/// `sender` pays 3 of the coin to the X `handle` nobody holds: the escrow
/// keeps it in the handle's first round.
fn deposit(sender: Address, handle: &str) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Deposited {
        handle_node: X.handle_node(handle).expect("an X handle"),
        token: NATIVE_COIN,
        sender,
        round: U256::ZERO,
        amount: U256::from(3),
        refundable_at: 1_800_000_000,
        source: None,
        source_fee: U256::ZERO,
    })
}

/// `claimer`, holding the X `handle`, takes its first round's coin.
fn claim(claimer: Address, handle: &str) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Claimed {
        handle_node: X.handle_node(handle).expect("an X handle"),
        token: NATIVE_COIN,
        claimer,
        recipient: claimer,
        round: U256::ZERO,
        released: U256::from(3),
        received: U256::from(3),
    })
}

/// Alice asked by `asked`: three links, an X, a Google and a Telegram
/// account, her name, and the sender's three forwards in the period.
fn alice(asked: Entry) -> Record {
    Record {
        asked,
        person_keys: vec![ALICE_KEY],
        transfers: Some(0),
        new_people: Some(0),
        joined: Some(0),
        active: Some(0),
        received: Some(3),
        referrals: Some(0),
        referred_x_accounts: Some(0),
        referred_accounts: Some(Accounts::default()),
        links: Some(3),
        x_accounts: Some(1),
        accounts: Some(
            [X, GOOGLE, KnownPlatform::Telegram]
                .map(|platform| (platform, 1))
                .into_iter()
                .collect(),
        ),
        published: Some(1),
    }
}

/// The sender asked by `asked`: three forwards to alice and three deposits
/// to new handles, two of them claimed and one claimer paying on.
fn sender(asked: Entry) -> Record {
    Record {
        asked,
        person_keys: vec![SENDER_KEY],
        transfers: Some(6),
        new_people: Some(3),
        joined: Some(2),
        active: Some(1),
        received: Some(0),
        referrals: Some(0),
        referred_x_accounts: Some(0),
        referred_accounts: Some(Accounts::default()),
        links: Some(0),
        x_accounts: Some(0),
        accounts: Some(Accounts::default()),
        published: Some(0),
    }
}

/// A row that reaches nobody: its echo, every count null.
fn not_found(asked: Entry) -> Record {
    Record {
        asked,
        person_keys: vec![],
        transfers: None,
        new_people: None,
        joined: None,
        active: None,
        received: None,
        referrals: None,
        referred_x_accounts: None,
        referred_accounts: None,
        links: None,
        x_accounts: None,
        accounts: None,
        published: None,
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
    let sender_by_wallet = Entry {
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
        sender_by_wallet,
        nobody,
        mixed,
        malformed,
        alice_by_wallet,
    ];

    let answer = campaign.ask(&Ask::entries(asked.clone())).await.answer();

    let expected = vec![
        alice(asked[0].clone()),
        sender(asked[1].clone()),
        not_found(asked[2].clone()),
        alice(asked[3].clone()),
        not_found(asked[4].clone()),
        alice(asked[5].clone()),
    ];
    assert_eq!(answer.data, expected);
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
        answer.data,
        vec![alice(by_id(ALICE_X_ID)), not_found(by_id("12ab"))]
    );
    suite.done();
}

/// A row reaches the wallet its identifier was linked to at `to`: a move to
/// another wallet after the period changes nothing, and an account first
/// linked after it is not found.
#[tokio::test]
async fn an_identifier_reaches_the_wallet_it_was_linked_to_at_to() {
    let suite = journey().await;
    suite
        .apply_tx(
            IN + 12,
            NamesEvent::bind(DANA, Account(X, DANA_X_ID, DANA_HANDLE), 1, false),
        )
        .await;
    suite.apply(IN + 13, deposit(DANA, NEW_HANDLES[2])).await;
    suite
        .apply_tx(
            AFTER + 1,
            NamesEvent::bind(DANA_LATER, Account(X, DANA_X_ID, DANA_HANDLE), 1, false),
        )
        .await;
    suite
        .apply_tx(
            AFTER + 2,
            NamesEvent::bind(ERIN, Account(X, ERIN_X_ID, "campaign_erin"), 1, false),
        )
        .await;
    let campaign = Campaign::over(suite.pool.clone());
    let by_x_id = |id: &str| Entry {
        x_id: Some(id.into()),
        ..Entry::default()
    };
    let asked = vec![by_x_id(DANA_X_ID), by_wallet(DANA), by_x_id(ERIN_X_ID)];

    let answer = campaign.ask(&Ask::entries(asked.clone())).await.answer();

    let [by_id, by_old_wallet, late] = &answer.data[..] else {
        panic!("{:?}", answer.data);
    };
    assert_eq!(
        Record {
            asked: asked[1].clone(),
            ..by_id.clone()
        },
        *by_old_wallet
    );
    assert_eq!((by_id.transfers, by_id.links), (Some(1), Some(1)));
    assert_eq!(*late, not_found(asked[2].clone()));
    suite.done();
}

#[tokio::test]
async fn a_telegram_id_list_answers_a_row_per_id() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let ask = Ask {
        telegram_ids: Some(vec![ALICE_TELEGRAM_ID.into(), "-12".into()]),
        ..Ask::period()
    };

    let answer = campaign.ask(&ask).await.answer();

    let by_id = |id: &str| Entry {
        telegram_id: Some(id.into()),
        ..Entry::default()
    };
    assert_eq!(
        answer.data,
        vec![alice(by_id(ALICE_TELEGRAM_ID)), not_found(by_id("-12"))]
    );
    suite.done();
}

/// An account id with a leading zero, or zero, is malformed for its own row
/// even where a bind sits under that padded id: the chain names another node
/// by it than the account's own.
#[tokio::test]
async fn an_account_id_with_a_leading_zero_reaches_no_wallet() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let padded_x = format!("0{ALICE_X_ID}");
    let padded_telegram = format!("0{ALICE_TELEGRAM_ID}");
    let mut tx =
        NamesEvent::bind(CAROL, Account(X, &padded_x, "campaign_padded_x"), 1, false);
    tx.extend(NamesEvent::bind(
        CAROL,
        Account(
            KnownPlatform::Telegram,
            &padded_telegram,
            "campaign_padded_tg",
        ),
        1,
        false,
    ));
    tx.extend(NamesEvent::bind(
        ALICE,
        Account(
            KnownPlatform::Telegram,
            ALICE_TELEGRAM_ID,
            ALICE_TELEGRAM_HANDLE,
        ),
        1,
        false,
    ));
    suite.apply_tx(IN, tx).await;
    let campaign = Campaign::over(suite.pool.clone());
    let by_x = |id: &str| Entry {
        x_id: Some(id.into()),
        ..Entry::default()
    };
    let by_telegram = |id: &str| Entry {
        telegram_id: Some(id.into()),
        ..Entry::default()
    };
    let ask = Ask::entries(vec![
        by_x(&padded_x),
        by_telegram(&padded_telegram),
        by_x("0"),
        by_telegram(ALICE_TELEGRAM_ID),
    ]);

    let answer = campaign.ask(&ask).await.answer();

    let [padded_x_row, padded_telegram_row, zero_row, alices] = &answer.data[..] else {
        panic!("four rows: {:?}", answer.data);
    };
    assert_eq!(*padded_x_row, not_found(by_x(&padded_x)));
    assert_eq!(
        *padded_telegram_row,
        not_found(by_telegram(&padded_telegram))
    );
    assert_eq!(*zero_row, not_found(by_x("0")));
    assert_eq!(alices.person_keys, vec![ALICE_KEY]);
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
    let campaign = Campaign::serving(suite.pool.named(ROUTE_SESSIONS).await, settings(1));
    let holding = suite.pool.named(HOLDER).await;
    let mut hold = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/lock_address_events.sql"))
        .execute(&mut *hold)
        .await
        .expect("the address events are held");
    let alice = Ask::entries(vec![by_wallet(ALICE)]);
    let first = tokio::spawn({
        let campaign = campaign.clone();
        async move { campaign.ask(&Ask::entries(vec![by_wallet(ALICE)])).await }
    });
    suite.pool.waits_on(ROUTE_SESSIONS, HOLDER).await;

    let (status, refused) = time::timeout(Duration::from_secs(5), campaign.ask(&alice))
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
    assert_eq!(answer.data.len(), 1);
    suite.done();
}

#[tokio::test]
async fn a_thousand_identifiers_are_answered() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let ask = Ask::entries(
        (0u16..1000)
            .map(|n| {
                let [high, low] = n.to_be_bytes();
                by_wallet(Address::left_padding_from(&[0x3C, 0xFF, high, low]))
            })
            .collect(),
    );

    let answer = campaign.ask(&ask).await.answer();

    assert_eq!(answer.data.len(), 1000);
    assert!(answer.data.iter().all(|record| record.transfers.is_none()));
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
async fn a_wrong_or_empty_key_is_unauthorized() {
    let campaign = Campaign::offline();
    let body = Ask::entries(vec![]).bytes();

    for key in [Some("campaign-suite-kez"), Some("")] {
        let (status, refused) = campaign.post(key, body.clone()).await.refusal();
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{key:?}");
        assert_eq!(refused.error.code, ErrorCode::Unauthorized, "{key:?}");
    }
}

#[tokio::test]
async fn a_body_past_the_byte_limit_is_refused_unread() {
    let campaign = Campaign::offline();
    let long = Entry {
        email: Some(format!("{}@example.com", "a".repeat(200))),
        ..Entry::default()
    };
    let ask = Ask::entries(vec![long; 1000]);
    assert!(ask.bytes().len() > MAX_BODY_BYTES);

    let (status, refused) = campaign.ask(&ask).await.refusal();

    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(refused.error.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn more_than_a_thousand_identifiers_are_refused() {
    let campaign = Campaign::offline();
    let two_per_entry = Ask::entries(vec![
        Entry {
            x_id: Some("1".into()),
            email: Some("a@example.com".into()),
            ..Entry::default()
        };
        501
    ]);

    let (status, refused) = campaign.ask(&two_per_entry).await.refusal();

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused.error.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn an_unreadable_body_is_refused_in_fixed_words() {
    let campaign = Campaign::offline();
    let leaked = "leaked.value@example.com";
    let email = || {
        Ask::entries(vec![Entry {
            email: Some(leaked.into()),
            ..Entry::default()
        }])
    };
    let mut cut = email().bytes();
    cut.truncate(cut.len() - 2);
    let bad_time = Ask {
        from: leaked.into(),
        ..email()
    };
    let two_lists = Ask {
        wallets: Some(vec![leaked.into()]),
        ..email()
    };
    let no_list = Ask::period();
    let unknown_field = Ask {
        tokens: Some(vec![leaked.into()]),
        ..email()
    };

    let mut messages = Vec::new();
    for body in [
        cut,
        bad_time.bytes(),
        two_lists.bytes(),
        no_list.bytes(),
        unknown_field.bytes(),
    ] {
        let (status, refused) = campaign.post(Some(KEY), body).await.refusal();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(refused.error.code, ErrorCode::InvalidArgument);
        messages.push(refused.error.message);
    }
    messages.dedup();
    assert_eq!(messages.len(), 1, "one fixed message: {messages:?}");
    assert!(!messages[0].contains("leaked"), "{}", messages[0]);
}

/// A batch whose wallets' reach outlives the batch's deadline answers 503
/// `busy`, as a batch past the slots does: the caller retries either. It
/// waits the whole deadline, 20 seconds.
#[tokio::test]
async fn a_campaign_read_past_its_deadline_is_busy() {
    let suite = journey().await;
    let campaign = Campaign::over(suite.pool.clone());
    let mut hold = suite.pool.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/lock_address_events.sql"))
        .execute(&mut *hold)
        .await
        .expect("the address events are held");

    let served = time::timeout(
        CAMPAIGN_DEADLINE + Duration::from_secs(5),
        campaign.ask(&Ask::entries(vec![by_wallet(ALICE)])),
    )
    .await
    .expect("answered at the deadline");
    hold.rollback().await.expect("the hold ends");

    let (status, refused) = served.refusal();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.error.code, ErrorCode::Busy);
    suite.done();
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
    assert_eq!(refused.error.code, ErrorCode::InvalidArgument);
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

/// The suite's key and secret, and `batches` slots.
fn settings(batches: usize) -> campaign::Config {
    let access = Access::new(
        vec![PARTNER_KEY.parse().expect("a partner key")],
        SECRET.parse().expect("a person secret"),
    )
    .expect("one key");
    campaign::Config { access, batches }
}

/// One of the two settings alone is refused by a message naming the other.
#[test]
fn part_of_a_campaign_configuration_is_refused() {
    let settings = [
        (
            "CAMPAIGN_KEY_SHA256",
            ["--campaign-key-sha256", PARTNER_KEY],
        ),
        (
            "CAMPAIGN_PERSON_SECRET",
            ["--campaign-person-secret", SECRET],
        ),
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
            assert_eq!(message.contains(name), !chosen(i), "{set:02b}: {message}");
        }
    }
}

/// Each listed partner's key is admitted: the body, refused after the key
/// check, is what each call is refused for.
#[tokio::test]
async fn every_listed_partner_is_admitted() {
    let keys = format!("{PARTNER_KEY},campaign-other:{OTHER_SHA256}");
    let campaign = config(&[
        "--campaign-key-sha256",
        &keys,
        "--campaign-person-secret",
        SECRET,
    ])
    .campaign()
    .expect("two partners")
    .expect("the route on");
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("lazy pool");
    let served = Campaign::serving(pool, campaign);
    let mut cut = Ask::entries(vec![]).bytes();
    cut.truncate(cut.len() - 2);

    for key in [KEY, OTHER_KEY] {
        let (status, refused) = served.post(Some(key), cut.clone()).await.refusal();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{key}");
        assert_eq!(refused.error.code, ErrorCode::InvalidArgument, "{key}");
    }
}

/// A wallet's person key is per partner: one partner gets the same key on
/// every call and through each of its keys while one rotates, another
/// partner a different one, so two partners' lists do not join on it.
#[tokio::test]
async fn a_wallets_person_key_is_per_partner() {
    let suite = journey().await;
    let keys = format!(
        "{PARTNER_KEY},campaign-suite:{ROTATED_SHA256},campaign-other:{OTHER_SHA256}"
    );
    let two_partners = config(&[
        "--campaign-key-sha256",
        &keys,
        "--campaign-person-secret",
        SECRET,
    ])
    .campaign()
    .expect("two partners")
    .expect("the route on");
    let campaign = Campaign::serving(suite.pool.clone(), two_partners);
    let alice = Ask::entries(vec![by_wallet(ALICE)]).bytes();

    let mut answered = Vec::new();
    for key in [KEY, KEY, ROTATED_KEY, OTHER_KEY] {
        let answer = campaign.post(Some(key), alice.clone()).await.answer();
        answered.push(answer.data[0].person_keys.clone());
    }

    assert_eq!(
        answered,
        [
            vec![ALICE_KEY],
            vec![ALICE_KEY],
            vec![ALICE_KEY],
            vec![ALICE_OTHER_KEY]
        ]
    );
    suite.done();
}

/// A hash listed twice, under one name or two, refuses start-up.
#[test]
fn a_hash_listed_twice_is_refused() {
    let twice = [
        format!("{PARTNER_KEY},{PARTNER_KEY}"),
        format!("{PARTNER_KEY},campaign-other:{}", &PARTNER_KEY[15..]),
    ];
    for keys in twice {
        let refused = config(&[
            "--campaign-key-sha256",
            &keys,
            "--campaign-person-secret",
            SECRET,
        ])
        .campaign()
        .expect_err("listed twice");
        assert!(refused.to_string().contains("listed once"), "{refused}");
    }
}

#[test]
fn a_mangled_partner_key_does_not_parse() {
    let mangled = [
        OTHER_SHA256.to_owned(),
        format!("campaign-other:{}", &OTHER_SHA256[..63]),
        format!(":{OTHER_SHA256}"),
        format!("campaign other:{OTHER_SHA256}"),
    ];
    for entry in mangled {
        let argv = [
            "usernames-api",
            "--database-url",
            "postgres://u:p@h/db",
            "--campaign-key-sha256",
            &entry,
        ];
        assert!(Config::try_parse_from(argv).is_err(), "{entry}");
    }
}

/// A short secret parses, and is refused by a message that does not quote
/// it: a parser's error would print it to the log.
#[test]
fn a_short_secret_is_refused_without_its_value() {
    let short = &SECRET[..31];
    let refused = config(&[
        "--campaign-key-sha256",
        PARTNER_KEY,
        "--campaign-person-secret",
        short,
    ])
    .campaign()
    .expect_err("a 31-byte secret");
    let message = format!("{refused:#}");
    assert!(message.contains("at least 32 bytes"), "{message}");
    assert!(!message.contains(short), "{message}");
}

/// With neither setting the route is absent: a 404, not an
/// error at start.
#[tokio::test]
async fn without_the_settings_the_route_is_not_served() {
    let campaign = config(&[]).campaign().expect("nothing set is not an error");
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("lazy pool");
    let router = Service {
        api: AppState::new(Store::new(pool)),
        gateway: None,
        campaign,
        request_timeout: REQUEST_TIMEOUT,
    }
    .router();
    let request = Request::post(ROUTE)
        .header(AUTHORIZATION, format!("Bearer {KEY}"))
        .body(Body::from(Ask::entries(vec![]).bytes()))
        .expect("a request");

    let response = router.oneshot(request).await.expect("request");

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
