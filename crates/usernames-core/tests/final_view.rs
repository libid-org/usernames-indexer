//! `?view=final` on a handle resolution: a chain answers only when its index
//! reached its `final_block` and its newest binding of the node sits at or
//! below it; the default view answers from the newest binding as before.
//! Each binding names the block that set it, or none on a binding a v0.17.1
//! writer added that its chain's start has not filled yet, which is never
//! final.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.
//! The suite's chain is its own.

use alloy::primitives::Address;
use axum::http::StatusCode;
use tokio::sync::Mutex;
use usernames_core::{
    api::model::{
        ErrorCode,
        HandleResolution,
    },
    db::reads::Scope,
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainId,
    Events,
    Reads,
    Reply,
    Seed,
    Sessions,
    Suite,
};

const CHAIN: i64 = ChainId::FinalViewChain.row();

/// v0.17.1's statement that writes a bind into `names.handles`
/// (migrations.rs says how the fixture is made).
const V0_17_1_UPSERT_HANDLE: &str =
    include_str!("fixtures/v0_17_1_writes/upsert_handle.sql");

static SUITE: Mutex<()> = Mutex::const_new(());

/// A second chain, for a handle bound on both.
const OTHER_CHAIN: i64 = ChainId::FinalViewOtherChain.row();

static OTHER_SUITE: Mutex<()> = Mutex::const_new(());

const HOLDER: Address = Address::repeat_byte(0xA1);

const NEXT_HOLDER: Address = Address::repeat_byte(0xA2);

/// The block the suite binds `ann_1` at.
const BOUND_AT: u64 = 3;

/// The block a later bind moves `ann_1` at.
const MOVED_AT: u64 = 5;

/// What a resolution of `ann_1` answered: its status, and each chain's
/// holder and block, or the refusal's code.
trait Resolved {
    /// The holder and block of the single binding, or the refusal's code.
    fn binding(self) -> Result<(Address, Option<i64>), ErrorCode>;
}

impl Resolved for Reply<HandleResolution> {
    fn binding(self) -> Result<(Address, Option<i64>), ErrorCode> {
        match self.body {
            Ok(resolution) => {
                assert_eq!(self.status, StatusCode::OK);
                assert_eq!(resolution.bindings.len(), 1, "{resolution:?}");
                let binding = &resolution.bindings[0];
                Ok((binding.owner, binding.block))
            }
            Err(refusal) => Err(refusal.error.code),
        }
    }
}

/// The suite's chain with `ann_1` bound to [`HOLDER`] at [`BOUND_AT`].
async fn bound() -> Suite {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            BOUND_AT,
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

/// A read of `ann_1` on the suite's chain.
trait Resolve {
    /// `ann_1` resolved in `view`, or the default view.
    async fn resolved(
        &self,
        view: Option<&str>,
    ) -> Result<(Address, Option<i64>), ErrorCode>;
}

impl Resolve for Suite {
    async fn resolved(
        &self,
        view: Option<&str>,
    ) -> Result<(Address, Option<i64>), ErrorCode> {
        let path = match view {
            Some(view) => format!("/v1/resolve/handle/x/ann_1?view={view}"),
            None => "/v1/resolve/handle/x/ann_1".to_string(),
        };
        self.pool
            .get_on::<HandleResolution>(CHAIN, &path)
            .await
            .binding()
    }
}

#[tokio::test]
async fn a_binding_names_the_block_that_set_it() {
    let suite = bound().await;
    let at = Ok((HOLDER, Some(BOUND_AT as i64)));
    assert_eq!(suite.resolved(None).await, at);
    assert_eq!(suite.resolved(Some("latest")).await, at);
    suite.done();
}

#[tokio::test]
async fn a_final_view_waits_for_the_binding_to_be_final() {
    let suite = bound().await;
    let withheld = Err(ErrorCode::HandleNotFinal);
    assert_eq!(
        suite.resolved(Some("final")).await,
        withheld,
        "no final block yet"
    );

    suite.writer.set_chain_final(BOUND_AT - 1).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        withheld,
        "below the bind"
    );

    suite.writer.set_chain_final(BOUND_AT).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        Ok((HOLDER, Some(BOUND_AT as i64)))
    );

    // A lower block written after a higher one leaves the higher. A block
    // above the cursor at the bind withholds every read, so the higher is
    // the bind's own.
    suite.writer.set_chain_final(BOUND_AT - 1).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        Ok((HOLDER, Some(BOUND_AT as i64))),
        "lowered below the bind"
    );
    suite.done();
}

#[tokio::test]
async fn a_final_view_withholds_a_chain_whose_newest_binding_is_not_final() {
    let suite = bound().await;
    suite
        .apply_tx(
            MOVED_AT,
            NamesEvent::bind(
                NEXT_HOLDER,
                Account(KnownPlatform::X, "2", "ann_1"),
                2_000,
                true,
            ),
        )
        .await;
    suite.writer.set_chain_final(MOVED_AT - 1).await;

    assert_eq!(
        suite.resolved(None).await,
        Ok((NEXT_HOLDER, Some(MOVED_AT as i64)))
    );
    assert_eq!(
        suite.resolved(Some("final")).await,
        Err(ErrorCode::HandleNotFinal)
    );

    suite.writer.set_chain_final(MOVED_AT).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        Ok((NEXT_HOLDER, Some(MOVED_AT as i64)))
    );
    suite.done();
}

#[tokio::test]
async fn a_final_view_answers_a_retirement_once_it_is_final() {
    let suite = bound().await;
    suite
        .apply(
            MOVED_AT,
            NamesEvent::retire(KnownPlatform::X, "ann_1", HOLDER),
        )
        .await;
    suite.writer.set_chain_final(MOVED_AT - 1).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        Err(ErrorCode::HandleNotFinal),
        "the retirement is not final"
    );

    suite.writer.set_chain_final(MOVED_AT).await;
    assert_eq!(
        suite.resolved(Some("final")).await,
        Err(ErrorCode::HandleRetired)
    );
    suite.done();
}

#[tokio::test]
async fn a_final_view_names_the_chains_it_withheld() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = Suite::open(&OTHER_SUITE, OTHER_CHAIN).await;
    suite
        .apply_tx(
            BOUND_AT,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "7", "fin_w"),
                1_000,
                true,
            ),
        )
        .await;
    other
        .apply_tx(
            MOVED_AT,
            NamesEvent::bind(
                NEXT_HOLDER,
                Account(KnownPlatform::X, "8", "fin_w"),
                2_000,
                true,
            ),
        )
        .await;
    suite.writer.set_chain_final(BOUND_AT).await;
    other.writer.set_chain_final(MOVED_AT - 1).await;

    let read = |view: &'static str| {
        let pool = suite.pool.clone();
        async move {
            let reply = pool
                .get::<HandleResolution>(&format!(
                    "/v1/resolve/handle/x/fin_w?view={view}"
                ))
                .await;
            let resolution = reply.body.expect("both chains bind the handle");
            let holders: Vec<(i64, Address)> = resolution
                .bindings
                .iter()
                .map(|binding| (binding.chain_id, binding.owner))
                .collect();
            // Other suites' chains share the database, and any of them behind
            // its final block is withheld too.
            let ours: Vec<i64> = resolution
                .withheld
                .into_iter()
                .filter(|chain| [CHAIN, OTHER_CHAIN].contains(chain))
                .collect();
            (holders, ours)
        }
    };
    assert_eq!(
        read("final").await,
        (vec![(CHAIN, HOLDER)], vec![OTHER_CHAIN])
    );
    assert_eq!(
        read("latest").await,
        (vec![(CHAIN, HOLDER), (OTHER_CHAIN, NEXT_HOLDER)], vec![])
    );
    other.done();
    suite.done();
}

#[tokio::test]
async fn a_final_view_of_a_handle_never_bound_is_not_bound() {
    let suite = bound().await;
    suite.writer.set_chain_final(BOUND_AT).await;
    let reply = suite
        .pool
        .get_on::<HandleResolution>(CHAIN, "/v1/resolve/handle/x/bob_2?view=final")
        .await;
    assert_eq!(reply.binding(), Err(ErrorCode::HandleNotBound));
    suite.done();
}

#[tokio::test]
async fn a_view_that_is_neither_latest_nor_final_is_refused() {
    let suite = bound().await;
    let reply = suite
        .pool
        .get_on::<HandleResolution>(CHAIN, "/v1/resolve/handle/x/ann_1?view=safe")
        .await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert_eq!(reply.binding(), Err(ErrorCode::InvalidArgument));
    suite.done();
}

/// Whether the suite's chain is listed as lagging: its index has not reached
/// its final block.
trait Lagging {
    /// Whether a final read names the suite's chain as lagging.
    async fn lagging(&self) -> bool;
}

impl Lagging for Suite {
    async fn lagging(&self) -> bool {
        let chain = self.store().chain_id();
        Scope(Some(chain))
            .lagging()
            .build_query_scalar::<i64>()
            .fetch_all(&self.pool)
            .await
            .expect("lagging chains")
            == vec![chain]
    }
}

#[tokio::test]
async fn a_chain_is_final_indexed_once_its_cursor_reaches_its_final_block() {
    let suite = bound().await;
    assert!(suite.lagging().await, "no final block");
    // A write never lowers the final block, so each step sets
    // a higher one.
    suite.writer.set_chain_final(BOUND_AT - 1).await;
    assert!(!suite.lagging().await, "the cursor above the final block");
    suite.writer.set_chain_final(BOUND_AT).await;
    assert!(!suite.lagging().await, "the cursor at the final block");
    suite.writer.set_chain_final(BOUND_AT + 1).await;
    assert!(suite.lagging().await, "the cursor below the final block");
    suite.done();
}

/// red-1 goal 89: with the cursor at 1 and the final block at 2, the owner of
/// block 1 is no final answer, since a bind at block 2 is not indexed yet; and
/// a lagging chain with no row is named in `withheld` too.
#[tokio::test]
async fn a_final_view_withholds_a_chain_whose_index_is_behind_its_final_block() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = Suite::open(&OTHER_SUITE, OTHER_CHAIN).await;
    suite
        .apply_tx(
            1,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "991", "fin_gap"),
                1_000,
                true,
            ),
        )
        .await;
    other.apply_tx(1, Vec::new()).await;
    other.writer.set_chain_final(2).await;

    // A write never lowers the final block: final at 1 answers
    // first, then final at 2 withholds.
    let path = "/v1/resolve/handle/x/fin_gap?view=final";
    suite.writer.set_chain_final(1).await;
    let across = suite.pool.get::<HandleResolution>(path).await;
    let resolution = across.body.expect("the suite's chain answers");
    assert_eq!(
        resolution
            .bindings
            .iter()
            .map(|binding| (binding.chain_id, binding.owner))
            .collect::<Vec<_>>(),
        vec![(CHAIN, HOLDER)]
    );
    assert!(
        resolution.withheld.contains(&OTHER_CHAIN),
        "the lagging chain holds no row and is named: {:?}",
        resolution.withheld
    );

    suite.writer.set_chain_final(2).await;
    let scoped = suite.pool.get_on::<HandleResolution>(CHAIN, path).await;
    assert_eq!(scoped.binding(), Err(ErrorCode::HandleNotFinal));
    let across = suite.pool.get::<HandleResolution>(path).await;
    let refusal = across.body.expect_err("no chain answers final");
    assert_eq!(refusal.error.code, ErrorCode::HandleNotFinal);
    other.done();
    suite.done();
}

/// A final read's rows and its withheld chains come from one snapshot: a
/// fold that moves the cursor past the final block while the rows are read
/// leaves the chain answered or withheld, never both or neither.
/// Breaks: read the two concurrently, and the chain is answered and withheld;
/// read them one after the other on the pool, and the rows read waits in a
/// transaction of its own, which a fold can commit after.
#[tokio::test]
async fn a_final_read_takes_its_rows_and_its_lagging_chains_from_one_snapshot() {
    const HOLD: &str = "hold of the handles";
    const READER: &str = "final reader";
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            1,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "992", "fin_snap"),
                1_000,
                true,
            ),
        )
        .await;
    suite.writer.set_chain_final(2).await;

    let holding = suite.pool.named(HOLD).await;
    let mut hold = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/hold_handles.sql"))
        .execute(&mut *hold)
        .await
        .expect("the handles held");
    sqlx::query(include_str!("sql/move_cursor.sql"))
        .bind(CHAIN)
        .bind(2_i64)
        .execute(&mut *hold)
        .await
        .expect("the cursor moved");
    let reader = suite.pool.named(READER).await;
    let path = "/v1/resolve/handle/x/fin_snap?view=final";
    let (reply, in_snapshot) =
        tokio::join!(reader.get_on::<HandleResolution>(CHAIN, path), async {
            suite.pool.waits_on(READER, HOLD).await;
            let in_snapshot: bool =
                sqlx::query_scalar(include_str!("sql/waits_in_a_transaction.sql"))
                    .bind(READER)
                    .fetch_one(&suite.pool)
                    .await
                    .expect("the reader's session");
            hold.commit().await.expect("the fold commits");
            in_snapshot
        });

    assert!(
        in_snapshot,
        "the rows read waits outside the final read's snapshot"
    );

    match reply.body {
        Ok(resolution) => assert!(
            !resolution.withheld.contains(&CHAIN),
            "answered and withheld: {resolution:?}"
        ),
        Err(refusal) => assert_eq!(refusal.error.code, ErrorCode::HandleNotFinal),
    }
    suite.done();
}

/// A v0.17.1 pod still writing this chain after this build set its final
/// block adds a bind with no block: every read serves it without one, a final
/// read withholds it, and the chain's next start sets its block, after which
/// it reads final once the chain is final again. Break: fill nothing at a start once the chain has a final
/// block.
#[tokio::test]
async fn a_bind_a_v0_17_1_writer_added_reads_final_once_the_chain_s_start_fills_it() {
    let suite = bound().await;
    suite.writer.set_chain_final(BOUND_AT).await;
    let (node, platform, owner, observed_at, ceremony, id_node): (
        Vec<u8>,
        Vec<u8>,
        Vec<u8>,
        i64,
        i64,
        Vec<u8>,
    ) = sqlx::query_as(include_str!("sql/take_handles.sql"))
        .bind(CHAIN)
        .fetch_one(&suite.pool)
        .await
        .expect("the bind, taken out");
    sqlx::query(V0_17_1_UPSERT_HANDLE)
        .bind(CHAIN)
        .bind(&node)
        .bind(&platform)
        .bind(&owner)
        .bind(observed_at)
        .bind(ceremony)
        .bind(&id_node)
        .execute(&suite.pool)
        .await
        .expect("v0.17.1's bind");
    assert_eq!(suite.resolved(None).await, Ok((HOLDER, None)));
    assert_eq!(
        suite.resolved(Some("final")).await,
        Err(ErrorCode::HandleNotFinal)
    );

    // The start clears the final block until the new writer's first poll.
    let restarted = suite.store().writer().await;
    restarted.set_chain_final(BOUND_AT).await;

    assert_eq!(
        suite.resolved(Some("final")).await,
        Ok((HOLDER, Some(BOUND_AT as i64)))
    );
    suite.done();
}
