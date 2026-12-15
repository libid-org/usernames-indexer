//! `?view=final` on a handle resolution: a chain answers only when its
//! newest binding of the node sits at or below its `final_block`; the
//! default view answers from the newest binding as before. Each binding
//! names the block that set it, or none on a binding a v0.17.1 writer added
//! that its chain's start has not filled yet, which is never final.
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
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Events,
    Reads,
    Reply,
    Seed,
    Suite,
};

const CHAIN: i64 = 31412;

/// v0.17.1's statement that writes a bind into `names.handles`
/// (migrations.rs says how the fixture is made).
const V0_17_1_UPSERT_HANDLE: &str =
    include_str!("fixtures/v0_17_1_writes/upsert_handle.sql");

static SUITE: Mutex<()> = Mutex::const_new(());

/// A second chain, for a handle bound on both.
const OTHER_CHAIN: i64 = 31413;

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
            NamesEvent::bind(HOLDER, KnownPlatform::X, "1", "ann_1", 1_000, true),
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
    suite.done();
}

#[tokio::test]
async fn a_final_view_withholds_a_chain_whose_newest_binding_is_not_final() {
    let suite = bound().await;
    suite
        .apply_tx(
            MOVED_AT,
            NamesEvent::bind(NEXT_HOLDER, KnownPlatform::X, "2", "ann_1", 2_000, true),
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
            NamesEvent::bind(HOLDER, KnownPlatform::X, "7", "fin_w", 1_000, true),
        )
        .await;
    other
        .apply_tx(
            MOVED_AT,
            NamesEvent::bind(NEXT_HOLDER, KnownPlatform::X, "8", "fin_w", 2_000, true),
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
            (holders, resolution.withheld)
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
    suite.writer.set_chain_final(MOVED_AT).await;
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
