//! A read of one chain refuses an index the ENS gateway would refuse: 503
//! `stale` when its indexer's report expired or it trails its target past
//! `max_lag_blocks`. A read across chains answers, and the escrow totals
//! name such a chain.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.
//! The suite's chain is its own.

use alloy::primitives::{
    Address,
    B256,
};
use axum::http::StatusCode;
use sqlx::PgPool;
use tokio::sync::Mutex;
use usernames_core::{
    api::model::{
        AddressTotals,
        ErrorBody,
        ErrorCode,
    },
    events::NamesEvent,
    lag::DEFAULT_MAX_LAG_BLOCKS,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainId,
    Events,
    Reads,
    Suite,
    REPORT_VALID_FOR,
};

const CHAIN: i64 = ChainId::StaleChain.row();

static SUITE: Mutex<()> = Mutex::const_new(());

const HOLDER: Address = Address::repeat_byte(0xA1);

/// The cursor every test leaves the chain at.
const CURSOR: u64 = 3;

/// Every route that reads one chain when asked, without its chain.
fn routes() -> Vec<String> {
    let node = KnownPlatform::X.handle_node("ann_1").expect("an X handle");
    let id = B256::repeat_byte(0x1D);
    vec![
        "/v1/resolve/handle/x/ann_1".into(),
        format!("/v1/resolve/handle-node/{node}"),
        format!("/v1/resolve/id-node/{id}"),
        format!("/v1/resolve/address/{HOLDER}"),
        "/v1/search?q=ann".into(),
        format!("/v1/history/address/{HOLDER}"),
        "/v1/history/handle/x/ann_1".into(),
        format!("/v1/history/node/{node}"),
        format!("/v1/escrow/claimable/{HOLDER}"),
        format!("/v1/escrow/awaiting/{HOLDER}"),
        format!("/v1/escrow/refundable/{HOLDER}"),
        "/v1/escrow/handle/x/ann_1".into(),
        format!("/v1/escrow/node/{node}"),
        "/v1/escrow/unclaimed".into(),
        format!("/v1/referrals/address/{HOLDER}"),
        "/v1/referrals/handle/x/ann_1".into(),
        format!("/v1/referrals/node/{node}"),
    ]
}

/// Every route that names its chain in the path.
fn chain_routes() -> Vec<String> {
    let tx = B256::repeat_byte(0x7A);
    vec![
        format!("/v1/history/chain/{CHAIN}"),
        format!("/v1/tx/{CHAIN}/{tx}"),
    ]
}

/// Every route asked for the suite's chain alone.
fn on_chain_routes() -> Vec<String> {
    routes()
        .iter()
        .map(|path| on_chain(path))
        .chain(chain_routes())
        .collect()
}

/// `path` scoped to the suite's chain.
fn on_chain(path: &str) -> String {
    let join = if path.contains('?') { '&' } else { '?' };
    format!("{path}{join}chain={CHAIN}")
}

/// What the suite reads of an answer: its status, and the code of a 503.
trait Outcome {
    /// The status, with the error code when the API refused with 503.
    async fn outcome(&self, path: &str) -> (StatusCode, Option<ErrorCode>);
}

impl Outcome for PgPool {
    async fn outcome(&self, path: &str) -> (StatusCode, Option<ErrorCode>) {
        let (status, bytes) = self.served(path).await;
        let code = (status == StatusCode::SERVICE_UNAVAILABLE).then(|| {
            let body: ErrorBody = serde_json::from_slice(&bytes)
                .unwrap_or_else(|e| panic!("{path}: not the error shape: {e}"));
            body.error.code
        });
        (status, code)
    }
}

/// The suite's chain with a bound handle and its cursor at [`CURSOR`].
async fn indexed() -> Suite {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            CURSOR,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "1", "ann_1"),
                1_000,
                true,
            ),
        )
        .await;
    suite
}

/// What each route answers of the suite's chain.
trait OnChain {
    /// Panics unless each route asked for the suite's chain answers 503
    /// `stale`, and the same route across chains answers.
    async fn refused_on_chain_only(&self);
    /// Whether the escrow totals name the suite's chain as behind.
    async fn named_behind(&self) -> bool;
    /// Panics unless each route asked for the suite's chain answers.
    async fn answered_on_chain(&self);
}

impl OnChain for Suite {
    async fn refused_on_chain_only(&self) {
        let stale = (StatusCode::SERVICE_UNAVAILABLE, Some(ErrorCode::Stale));
        for path in routes() {
            assert_eq!(self.pool.outcome(&on_chain(&path)).await, stale, "{path}");
            let across = self.pool.outcome(&path).await;
            assert_ne!(
                across.0,
                StatusCode::SERVICE_UNAVAILABLE,
                "{path}: {across:?}"
            );
        }
        for path in chain_routes() {
            assert_eq!(self.pool.outcome(&path).await, stale, "{path}");
        }
    }

    async fn named_behind(&self) -> bool {
        let totals: AddressTotals = self
            .get(&format!("/v1/escrow/totals/{HOLDER}"))
            .await
            .answer();
        totals.behind.contains(&CHAIN)
    }

    async fn answered_on_chain(&self) {
        for path in on_chain_routes() {
            let (status, code) = self.pool.outcome(&path).await;
            assert_ne!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {code:?}");
        }
    }
}

#[tokio::test]
async fn a_current_chain_answers_every_route() {
    let suite = indexed().await;
    suite.answered_on_chain().await;
    assert!(!suite.named_behind().await);
    suite.done();
}

#[tokio::test]
async fn a_chain_whose_report_expired_is_stale_on_every_route() {
    let suite = indexed().await;
    suite.store().set_chain_target_valid_until(1).await;
    suite.refused_on_chain_only().await;
    assert!(suite.named_behind().await);
    suite.done();
}

#[tokio::test]
async fn a_chain_past_max_lag_blocks_is_stale_on_every_route() {
    let suite = indexed().await;
    let target = CURSOR + DEFAULT_MAX_LAG_BLOCKS + 1;
    assert!(
        suite
            .writer
            .set_chain_target(target, REPORT_VALID_FOR)
            .await
    );
    suite.refused_on_chain_only().await;
    assert!(suite.named_behind().await);
    suite.done();
}

#[tokio::test]
async fn a_chain_at_max_lag_blocks_still_answers() {
    let suite = indexed().await;
    let target = CURSOR + DEFAULT_MAX_LAG_BLOCKS;
    assert!(
        suite
            .writer
            .set_chain_target(target, REPORT_VALID_FOR)
            .await
    );
    suite.answered_on_chain().await;
    assert!(!suite.named_behind().await);
    suite.done();
}
