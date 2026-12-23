//! A reorg against a real chain: anvil runs the contracts a deployment runs,
//! the indexer's own loop indexes them, `anvil_rollback` removes the blocks
//! that held an event and anvil mines a longer chain in their place. The
//! next cycle rolls the index back to the newest block both chains share and
//! indexes the replacing blocks, so every read answers what the replacing
//! chain holds, and every table holds what an index of that chain alone
//! would.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::collections::BTreeMap;

use alloy::{
    primitives::U256,
    providers::{
        ext::AnvilApi,
        Provider,
    },
};
use axum::http::StatusCode;
use serde::de::DeserializeOwned;
use sqlx::PgPool;
use usernames_core::{
    api::model::{
        AddressHistory,
        AddressReferrals,
        HandleAmounts,
        HandleHistory,
        HandleResolution,
        HistoryEvent,
    },
    db::{
        self,
        ChainStore,
    },
    indexer::Finality,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Disclose,
        Handle,
        Proof,
        BIND_FEE,
    },
    relay::Relay,
    ChainId,
    Entries,
    IndexedChain,
    OwnDatabase,
    Reads,
    Reply,
    Tables,
    PATIENCE,
};

/// The chains of this suite, one per test.
const BIND_CHAIN: u64 = ChainId::AnvilReorgBindChain.id();
const ESCROW_CHAIN: u64 = ChainId::AnvilReorgEscrowChain.id();
const REFERRAL_CHAIN: u64 = ChainId::AnvilReorgReferralChain.id();
const DEEP_CHAIN: u64 = ChainId::AnvilReorgDeepChain.id();
const RACE_CHAIN: u64 = ChainId::AnvilReorgRaceChain.id();
const LAG_CHAIN: u64 = ChainId::AnvilReorgLagChain.id();
const LOST_CHAIN: u64 = ChainId::AnvilReorgLostChain.id();
const TEXT_CHAIN: u64 = ChainId::AnvilReorgTextChain.id();
const SPLIT_CHAIN: u64 = ChainId::AnvilReorgSplitChain.id();
const HIDDEN_CHAIN: u64 = ChainId::AnvilReorgHiddenChain.id();
const SHORT_CHAIN: u64 = ChainId::AnvilReorgShortChain.id();
const GAP_CHAIN: u64 = ChainId::AnvilReorgGapChain.id();
const RESTART_CHAIN: u64 = ChainId::AnvilReorgRestartChain.id();
const UPGRADED_CHAIN: u64 = ChainId::AnvilReorgUpgradedChain.id();
const UNVOUCHED_CHAIN: u64 = ChainId::AnvilReorgUnvouchedChain.id();
const BEHIND_CHAIN: u64 = ChainId::AnvilReorgBehindChain.id();
const COUNTED_CHAIN: u64 = ChainId::AnvilReorgCountedChain.id();
const COMPARED_CHAIN: u64 = ChainId::AnvilReorgComparedChain.id();
const UNCOUNTED_CHAIN: u64 = ChainId::AnvilReorgUncountedChain.id();
const UNCOUNTED_BESIDE_CHAIN: u64 = ChainId::AnvilReorgUncountedBesideChain.id();
const BESIDE_CHAIN: u64 = ChainId::AnvilReorgBesideChain.id();
const ADDED_SPLITTER_CHAIN: u64 = ChainId::AnvilReorgAddedSplitterChain.id();

/// A day, which the rollups count by.
const DAY: u64 = 86_400;

/// Columns that say who indexed a chain, when and through which block, or in
/// which order the chains folded a wallet: they tell two indexes of the same
/// events apart. `moved_from` is written with a first day's move and read by
/// that same statement alone.
const LEFT_OUT: [&str; 11] = [
    "writer",
    "stats_writer",
    "reported_at",
    "valid_until",
    "cursor",
    "head",
    "target",
    "protocol_block",
    "final_block",
    "final_indexed",
    "moved_from",
];

/// The table of kept hashes, which follow where each index's windows ended.
const KEPT_HASHES: &str = "blocks";

/// The tables no block writes: the chains' names, and the splitters a
/// deployment lists.
const UNWRITTEN: [&str; 2] = ["chain_names", "splitters"];

/// Anvil's `finalized` tag trails its head by 64 blocks, so under it every
/// block of a short test can still be replaced.
const REVERSIBLE: Finality = Finality::Finalized;

/// A proof of `handle` for the account behind platform id `id`.
fn proof(handle: Handle, id: &'static str) -> Proof {
    Proof {
        handle,
        id,
        observed_at: 1000,
    }
}

/// An indexed chain and the database its reads answer from.
struct Reorged {
    pool: PgPool,
    chain: IndexedChain,
}

impl Reorged {
    async fn start(id: u64) -> Self {
        let pool = db::connect_and_migrate(&database_url())
            .await
            .expect("database");
        let chain = IndexedChain::start(&pool, id).await;
        Self { pool, chain }
    }

    /// A chain in a database of the test's own, whose accounts derive from
    /// `seed`.
    async fn seeded(pool: &PgPool, id: u64, seed: u64) -> Self {
        Self {
            pool: pool.clone(),
            chain: IndexedChain::start_seeded(pool, id, seed).await,
        }
    }

    /// The same chain, indexed into `pool` from here on.
    fn point_at(&mut self, pool: &PgPool) {
        self.pool = pool.clone();
        self.chain.store = ChainStore::new(pool.clone(), self.chain.store.chain_id());
    }

    /// Every block from `block` on replaced by a longer chain of empty
    /// blocks, as a reorg leaves it.
    async fn replace_from(&self, block: u64) {
        let provider = &self.chain.node.provider;
        let head = provider.get_block_number().await.expect("head");
        provider
            .anvil_rollback(Some(head - block + 1))
            .await
            .expect("the blocks go");
        provider
            .anvil_mine(Some(head - block + 3), None)
            .await
            .expect("a longer chain");
    }

    /// The chain's latest block.
    async fn head(&self) -> u64 {
        let provider = &self.chain.node.provider;
        provider.get_block_number().await.expect("head")
    }

    /// The block the index has committed through.
    async fn cursor(&self) -> u64 {
        self.chain
            .store
            .state()
            .await
            .expect("the chain's row")
            .position()
            .cursor
            .expect("an indexed block")
    }

    /// The loop run until it indexed every block mined so far.
    async fn index(&self) {
        self.chain.index_under(&self.pool, REVERSIBLE).await;
    }

    /// `path`, as this chain answers it.
    async fn get<T: DeserializeOwned>(&self, path: &str) -> Reply<T> {
        self.pool.get_on(self.chain.store.chain_id(), path).await
    }
}

/// A day's users across every chain: the day, or `None` for every day
/// together, its wallets and its new wallets.
type AcrossDay = (Option<i64>, i64, i64);

/// What an index derives from its chains' events.
#[derive(Debug, PartialEq)]
struct Derived {
    /// Every table's rows by its name, but what tells two indexes of the
    /// same events apart.
    tables: BTreeMap<String, Vec<String>>,
    /// The users across the chains, which `tables` leaves out of the rollups:
    /// the chain that folds a wallet first counts it.
    across: Vec<AcrossDay>,
}

impl Derived {
    async fn of(pool: &PgPool) -> Self {
        let mut tables = pool.contents(&LEFT_OUT).await;
        tables.remove(KEPT_HASHES).expect("the kept hashes");
        for rollup in ["stats_counts", "stats_totals"] {
            tables
                .get_mut(rollup)
                .expect("a rollup")
                .retain(|row| !row.contains(r#""all_chains_users""#));
        }
        let across = sqlx::query_as(include_str!("sql/users_across_chains.sql"))
            .fetch_all(pool)
            .await
            .expect("the users across the chains");
        Self { tables, across }
    }

    /// Fails at the first table whose rows differ from `fresh`'s.
    fn assert_equals(&self, fresh: &Self) {
        assert!(self.tables.keys().eq(fresh.tables.keys()));
        for (table, rows) in &self.tables {
            assert_eq!(rows, &fresh.tables[table], "{table}");
        }
        assert_eq!(self.across, fresh.across);
    }
}

/// A bind the reorg removed leaves the handle unbound and its holder's
/// history empty.
#[tokio::test]
async fn a_removed_bind_unbinds_the_handle() {
    let mut reorged = Reorged::start(BIND_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let handle = Handle(KnownPlatform::X, "reorg_bind");
    let bound = reorged
        .chain
        .libid
        .bind(alice, proof(handle, "811"), Disclose::Name, U256::ZERO)
        .await;
    reorged.index().await;
    let resolved: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_bind")
        .await
        .answer();
    assert_eq!(resolved.bindings.len(), 1, "{resolved:?}");

    reorged.replace_from(bound).await;
    reorged.index().await;

    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_bind")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
    let history: AddressHistory = reorged
        .get(&format!("/v1/history/address/{alice}"))
        .await
        .answer();
    assert!(history.entries.is_empty(), "{history:?}");
}

/// A claim the reorg removed puts the deposit back in escrow, and a history
/// cursor at the claim still pages on; a deposit the reorg removed leaves
/// nothing held and no history.
#[tokio::test]
async fn a_removed_claim_and_deposit_restore_the_books() {
    let mut reorged = Reorged::start(ESCROW_CHAIN).await;
    let &[_, bob, payer, ..] = reorged.chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let handle = Handle(KnownPlatform::X, "reorg_escrow");
    let libid = &mut reorged.chain.libid;
    let deposited = libid.deposit(payer, handle, 40).await;
    libid
        .bind(bob, proof(handle, "822"), Disclose::Name, U256::ZERO)
        .await;
    libid.claim(bob, handle).await;
    let claimed = reorged
        .chain
        .node
        .provider
        .get_block_number()
        .await
        .expect("head");
    reorged.index().await;
    let held: HandleAmounts = reorged
        .get("/v1/escrow/handle/x/reorg_escrow")
        .await
        .answer();
    assert!(held.amounts.is_empty(), "{held:?}");
    // A reader one page into the payer's history holds a cursor at the claim.
    let first: AddressHistory = reorged
        .get(&format!("/v1/history/address/{payer}?limit=1"))
        .await
        .answer();
    assert!(
        matches!(first.entries.events()[..], [HistoryEvent::Claimed { .. }]),
        "{first:?}"
    );
    let cursor = first.next.expect("a page after the claim");

    reorged.replace_from(claimed).await;
    reorged.index().await;
    // The cursor's row is gone; the page after it still answers.
    let next: AddressHistory = reorged
        .get(&format!(
            "/v1/history/address/{payer}?limit=1&before={cursor}"
        ))
        .await
        .answer();
    assert!(
        matches!(next.entries.events()[..], [HistoryEvent::Deposited { .. }]),
        "{next:?}"
    );
    let held: HandleAmounts = reorged
        .get("/v1/escrow/handle/x/reorg_escrow")
        .await
        .answer();
    assert_eq!(held.amounts.len(), 1, "{held:?}");
    assert_eq!(held.amounts[0].amount, U256::from(40u64));
    assert_eq!(
        held.amounts[0].amount,
        reorged.chain.libid.escrowed(handle).await
    );
    let history: AddressHistory = reorged
        .get(&format!("/v1/history/address/{payer}"))
        .await
        .answer();
    assert!(
        matches!(
            history.entries.events()[..],
            [HistoryEvent::Deposited { .. }]
        ),
        "{history:?}"
    );

    reorged.replace_from(deposited).await;
    reorged.index().await;
    let held: HandleAmounts = reorged
        .get("/v1/escrow/handle/x/reorg_escrow")
        .await
        .answer();
    assert!(held.amounts.is_empty(), "{held:?}");
    let history: AddressHistory = reorged
        .get(&format!("/v1/history/address/{payer}"))
        .await
        .answer();
    assert!(history.entries.is_empty(), "{history:?}");
}

/// A referred bind the reorg removed takes its referral and the share paid
/// to the referrer out of the referrer's pages.
#[tokio::test]
async fn a_removed_referral_leaves_the_referrer_nothing() {
    let mut reorged = Reorged::start(REFERRAL_CHAIN).await;
    let &[_, alice, bob, ..] = reorged.chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (referrer, referred) = (
        Handle(KnownPlatform::X, "reorg_referrer"),
        Handle(KnownPlatform::X, "reorg_referred"),
    );
    let libid = &mut reorged.chain.libid;
    libid
        .bind(alice, proof(referrer, "833"), Disclose::Name, U256::ZERO)
        .await;
    let paid = libid
        .bind_referred(bob, proof(referred, "844"), referrer, U256::from(BIND_FEE))
        .await;
    reorged.index().await;
    let referrals: AddressReferrals = reorged
        .get(&format!("/v1/referrals/address/{alice}"))
        .await
        .answer();
    assert_eq!(referrals.referrals.len(), 1, "{referrals:?}");
    let shared = |history: &AddressHistory| {
        history.entries.iter().any(|entry| {
            matches!(
                entry.event,
                HistoryEvent::Forwarded { .. } | HistoryEvent::Referred { .. }
            )
        })
    };
    let history: AddressHistory = reorged
        .get(&format!("/v1/history/address/{alice}"))
        .await
        .answer();
    assert!(shared(&history), "{history:?}");

    reorged.replace_from(paid).await;
    reorged.index().await;
    let referrals: AddressReferrals = reorged
        .get(&format!("/v1/referrals/address/{alice}"))
        .await
        .answer();
    assert!(referrals.referrals.is_empty(), "{referrals:?}");
    let history: AddressHistory = reorged
        .get(&format!("/v1/history/address/{alice}"))
        .await
        .answer();
    assert!(!shared(&history), "{history:?}");
    assert!(
        !history.entries.is_empty(),
        "alice's own bind stays: {history:?}"
    );
}

/// A reorg that replaced the final block too stops the chain with an error
/// that names the depth, and indexes nothing of the replacing chain.
#[tokio::test]
async fn a_fork_below_the_kept_blocks_stops_the_chain() {
    let mut reorged = Reorged::start(DEEP_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_deep"), "855"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    // Every indexed block is final under `count`: the store keeps only the
    // last one's hash.
    reorged
        .chain
        .index_under(&reorged.pool, Finality::Count)
        .await;
    let indexed = reorged
        .chain
        .node
        .provider
        .get_block_number()
        .await
        .expect("head")
        - 1;

    reorged.replace_from(bound).await;
    let mut following = reorged.chain.follow(&reorged.pool, Finality::Count).await;
    let state = following
        .watch
        .until(|state| state.window_error.is_some())
        .await;
    following.stop().await;
    let error = state.window_error.expect("the chain stopped");
    assert!(error.contains("needs a replay"), "{error}");
    assert_eq!(state.cursor, Some(indexed as i64));
    let resolved: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_deep")
        .await
        .answer();
    assert_eq!(resolved.bindings.len(), 1, "{resolved:?}");
}

/// A reorg that lands after a window's logs were read, before the window
/// commits, is found before the next window and rolled back: the window
/// keeps the hash it read before its logs, the replaced fork's.
#[tokio::test]
async fn a_reorg_while_a_window_is_read_is_rolled_back_before_the_next() {
    let mut reorged = Reorged::start(RACE_CHAIN).await;
    reorged.index().await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_race"), "866"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    // Windows of three blocks from the bind on, so the bind's window ends
    // below the head and reads its hash with a call of its own.
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(6), None).await.expect("mine");
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.hold_after_logs_of(bound);
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;

    relay.holding().await;
    reorged.replace_from(bound).await;
    let head = provider.get_block_number().await.expect("head");
    relay.release();
    following.watch.cursor_at(head - 1).await;
    following.stop().await;

    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_race")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A reorg that lands after the newest kept hash was compared and before
/// the next window reads its own hash is found by the comparison after that
/// read: the window's hash is the new fork's, and nothing would compare the
/// replaced one again.
#[tokio::test]
async fn a_reorg_before_a_window_reads_its_hash_is_rolled_back() {
    let mut reorged = Reorged::start(GAP_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_gap"), "899"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let indexed = reorged.cursor().await;
    // Three windows of three blocks to catch up: the first ends below the
    // head, so it reads its hash with a call of its own.
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(9), None).await.expect("mine");
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.hold_block(indexed + 3);
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;

    relay.holding().await;
    reorged.replace_from(bound).await;
    let head = provider.get_block_number().await.expect("head");
    relay.release();
    following.watch.cursor_at(head - 1).await;
    following.stop().await;

    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_gap")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A reorg while the loop was down, followed by a catch-up whose first
/// windows sit well below the final block and keep no hash, is compared
/// before any of them commits on top of the replaced blocks.
#[tokio::test]
async fn a_reorg_while_down_is_compared_before_the_catch_up_commits() {
    let mut reorged = Reorged::start(RESTART_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_restart"), "911"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let indexed = reorged.cursor().await;
    // Down: the bind's block replaced, then the final block, 64 behind the
    // head, moves past the cursor by more than a window.
    reorged.replace_from(bound).await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(80), None).await.expect("mine");
    // The comparison reads the newest kept block, the cursor's.
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.hold_block(indexed);
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;

    relay.holding().await;
    assert_eq!(
        reorged.cursor().await,
        indexed,
        "nothing committed before the comparison"
    );
    relay.release();
    let head = provider.get_block_number().await.expect("head");
    following.watch.cursor_at(head - 1).await;
    following.stop().await;
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_restart")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A node whose head is behind the newest kept block, as a load-balanced
/// endpoint answers now and then, is behind and not forked: no block is
/// rolled back and no cycle fails.
#[tokio::test]
async fn a_head_behind_the_kept_blocks_neither_rolls_back_nor_fails() {
    let mut reorged = Reorged::start(LAG_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_lag"), "877"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(6), None).await.expect("mine");
    reorged.index().await;
    let indexed = reorged
        .chain
        .store
        .state()
        .await
        .expect("the chain's row")
        .position()
        .cursor;

    // A head below the bind: a rollback to any block the node still
    // answers would take the bind out.
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.pin_latest(Some(bound - 1));
    let calls = relay.count("eth_getBlockByNumber");
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;
    relay.called("eth_getBlockByNumber", calls + 9).await;
    let state = following.watch.until(|_| true).await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    assert_eq!(state.position().cursor, indexed);
    let resolved: HandleResolution =
        reorged.get("/v1/resolve/handle/x/reorg_lag").await.answer();
    assert_eq!(resolved.bindings.len(), 1, "{resolved:?}");
}

/// A node that answers no block for the newest kept one, below its head,
/// fails the cycle and rolls nothing back: an absent block is no fork.
#[tokio::test]
async fn an_unanswered_kept_block_fails_the_cycle_and_rolls_nothing_back() {
    let reorged = Reorged::start(LOST_CHAIN).await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(6), None).await.expect("mine");
    reorged.index().await;
    let indexed = reorged
        .chain
        .store
        .state()
        .await
        .expect("the chain's row")
        .position()
        .cursor
        .expect("a cursor");

    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.forget(Some(indexed));
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;
    let state = following
        .watch
        .until(|state| state.window_error.is_some())
        .await;
    let error = state.window_error.as_deref().expect("the cycle failed");
    assert!(error.contains("answered no block"), "{error}");
    assert_eq!(state.position().cursor, Some(indexed));

    relay.forget(None);
    following.watch.cursor_at(indexed + 1).await;
    following.stop().await;
}

/// A handle disclosed below the fork keeps its text through a rollback: the
/// journal holds no text, so the rollback keeps every node it still names.
#[tokio::test]
async fn a_handle_disclosed_below_the_fork_keeps_its_text() {
    let mut reorged = Reorged::start(TEXT_CHAIN).await;
    let [_, alice, bob, ..] = reorged.chain.node.accounts()[..] else {
        panic!("anvil's accounts");
    };
    reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_kept"), "888"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let gone = reorged
        .chain
        .libid
        .bind(
            bob,
            proof(Handle(KnownPlatform::X, "reorg_gone"), "889"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;

    reorged.replace_from(gone).await;
    reorged.index().await;

    let resolved: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_kept")
        .await
        .answer();
    let texts: Vec<_> = resolved
        .bindings
        .iter()
        .map(|binding| binding.handle.as_deref())
        .collect();
    assert_eq!(texts, [Some("reorg_kept")], "{resolved:?}");
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_gone")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// Logs of a block answered with another fork's hash, as an endpoint whose
/// backends sit on different forks answers them, fail the window: nothing
/// of it commits until the logs agree with the chain.
#[tokio::test]
async fn logs_of_another_fork_fail_the_window() {
    let mut reorged = Reorged::start(SPLIT_CHAIN).await;
    reorged.index().await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_split"), "899"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(6), None).await.expect("mine");
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.fork_logs(Some(bound));
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, REVERSIBLE, relay.url())
        .await;

    let state = following
        .watch
        .until(|state| state.window_error.is_some())
        .await;
    let error = state.window_error.as_deref().expect("the window failed");
    assert!(error.contains(&format!("block {bound} changed")), "{error}");
    assert!(state.position().cursor < Some(bound), "{state:?}");

    relay.fork_logs(None);
    let head = provider.get_block_number().await.expect("head");
    following.watch.cursor_at(head - 1).await;
    following.stop().await;
    let resolved: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_split")
        .await
        .answer();
    assert_eq!(resolved.bindings.len(), 1, "{resolved:?}");
}

/// What only a removed block named leaves the node: a deposit below the fork
/// keeps the node, but no remaining event names its platform or text.
#[tokio::test]
async fn text_only_a_removed_block_disclosed_is_withdrawn() {
    let mut reorged = Reorged::start(HIDDEN_CHAIN).await;
    let &[_, bob, payer, ..] = reorged.chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let handle = Handle(KnownPlatform::X, "reorg_hidden");
    reorged.chain.libid.deposit(payer, handle, 40).await;
    reorged.index().await;
    let disclosed = reorged
        .chain
        .libid
        .bind(bob, proof(handle, "877"), Disclose::Text, U256::ZERO)
        .await;
    reorged.index().await;
    let node = reorged.chain.libid.node(handle).await;
    let history: HandleHistory = reorged
        .get(&format!("/v1/history/node/{node}"))
        .await
        .answer();
    assert_eq!(history.handle.handle.as_deref(), Some("reorg_hidden"));

    reorged.replace_from(disclosed).await;
    reorged.index().await;

    let history: HandleHistory = reorged
        .get(&format!("/v1/history/node/{node}"))
        .await
        .answer();
    assert_eq!(history.handle.handle, None, "{history:?}");
    assert_eq!(history.handle.platform_id, None, "{history:?}");
    assert_eq!(history.entries.len(), 1, "{history:?}");
}

/// A fork that leaves the chain shorter than the newest kept block is
/// compared at the kept blocks the head still reaches, and rolled back.
#[tokio::test]
async fn a_shorter_fork_is_rolled_back() {
    let mut reorged = Reorged::start(SHORT_CHAIN).await;
    reorged.index().await;
    let first = reorged.cursor().await;
    let alice = reorged.chain.node.accounts()[1];
    reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_short"), "866"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(2), None).await.expect("mine");
    reorged.index().await;
    provider.anvil_mine(Some(3), None).await.expect("mine");
    reorged.index().await;
    let newest = reorged.cursor().await;

    let head = provider.get_block_number().await.expect("head");
    provider
        .anvil_rollback(Some(head - first))
        .await
        .expect("the blocks go");
    provider
        .anvil_mine(Some(newest - first - 2), None)
        .await
        .expect("a shorter chain");
    // `follow` mines one more: the head stays below the newest kept block.
    let shorter = provider.get_block_number().await.expect("head");
    assert!(
        shorter + 1 < newest,
        "head {shorter}, kept {first} to {newest}"
    );
    let mut following = reorged.chain.follow(&reorged.pool, REVERSIBLE).await;
    let state = following
        .watch
        .until(|state| {
            let position = state.position();
            position.cursor.is_some_and(|cursor| cursor < newest)
                && position.cursor == position.target
        })
        .await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_short")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A chain an earlier release indexed, as migration 002 leaves it, whose
/// blocks above the final one a reorg replaced while no indexer ran: they are
/// indexed again from the final block, so a bind the reorg removed is gone.
#[tokio::test]
async fn an_upgraded_chain_indexes_its_unvouched_blocks_again() {
    let mut reorged = Reorged::start(UNVOUCHED_CHAIN).await;
    let accounts = reorged.chain.node.accounts();
    reorged
        .chain
        .libid
        .bind(
            accounts[1],
            proof(Handle(KnownPlatform::X, "reorg_vouched"), "893"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let orphaned = reorged
        .chain
        .libid
        .bind(
            accounts[2],
            proof(Handle(KnownPlatform::X, "reorg_orphaned"), "894"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let indexed = reorged.cursor().await;
    sqlx::query(include_str!("sql/as_upgraded.sql"))
        .bind(reorged.chain.store.chain_id())
        .execute(&reorged.pool)
        .await
        .expect("the chain as 002 leaves it");

    // While no indexer runs, the second bind's block goes; the final block
    // trails the head by 64, below both binds.
    reorged.replace_from(orphaned).await;
    let mut following = reorged.chain.follow(&reorged.pool, REVERSIBLE).await;
    let state = following
        .watch
        .until(|state| {
            let position = state.position();
            state.window_error.is_some()
                || (position.cursor > Some(indexed) && position.cursor == position.target)
        })
        .await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    let kept: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_vouched")
        .await
        .answer();
    assert_eq!(kept.bindings.len(), 1, "{kept:?}");
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_orphaned")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A chain an earlier release indexed, as migration 002 leaves it with no
/// kept hash and no final block: before its first window the indexer keeps
/// the hash of a block it indexed earlier, so a reorg that replaces that
/// first window too rolls back, with no replay.
#[tokio::test]
async fn an_upgraded_chain_rolls_back_past_its_first_window() {
    let mut reorged = Reorged::start(UPGRADED_CHAIN).await;
    let accounts = reorged.chain.node.accounts();
    reorged
        .chain
        .libid
        .bind(
            accounts[1],
            proof(Handle(KnownPlatform::X, "reorg_kept"), "891"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    sqlx::query(include_str!("sql/as_upgraded.sql"))
        .bind(reorged.chain.store.chain_id())
        .execute(&reorged.pool)
        .await
        .expect("the chain as 002 leaves it");
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(2), None).await.expect("mine");
    reorged.index().await;
    let first = reorged.cursor().await;
    reorged
        .chain
        .libid
        .bind(
            accounts[2],
            proof(Handle(KnownPlatform::X, "reorg_upgraded"), "892"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let indexed = reorged.cursor().await;

    // The first window's block goes too: only the hash kept before it holds.
    reorged.replace_from(first).await;
    let mut following = reorged.chain.follow(&reorged.pool, REVERSIBLE).await;
    let state = following
        .watch
        .until(|state| {
            let position = state.position();
            state.window_error.is_some()
                || (position.cursor > Some(indexed) && position.cursor == position.target)
        })
        .await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    let kept: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_kept")
        .await
        .answer();
    assert_eq!(kept.bindings.len(), 1, "{kept:?}");
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_upgraded")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// An upgraded chain whose node answers a head behind its cursor rolls
/// nothing back: under `count` its final block is then below the cursor, and
/// says nothing of the blocks above it.
#[tokio::test]
async fn an_upgraded_chain_behind_its_node_keeps_its_binds() {
    let mut reorged = Reorged::start(BEHIND_CHAIN).await;
    let alice = reorged.chain.node.accounts()[1];
    let bound = reorged
        .chain
        .libid
        .bind(
            alice,
            proof(Handle(KnownPlatform::X, "reorg_lag_up"), "899"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let provider = &reorged.chain.node.provider;
    provider.anvil_mine(Some(6), None).await.expect("mine");
    reorged.index().await;
    let indexed = reorged.cursor().await;
    sqlx::query(include_str!("sql/as_upgraded.sql"))
        .bind(reorged.chain.store.chain_id())
        .execute(&reorged.pool)
        .await
        .expect("the chain as 002 leaves it");

    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.pin_latest(Some(bound - 1));
    let calls = relay.count("eth_getBlockByNumber");
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, Finality::Count, relay.url())
        .await;
    relay.called("eth_getBlockByNumber", calls + 9).await;
    let state = following.watch.until(|_| true).await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    assert_eq!(state.position().cursor, Some(indexed));
    let resolved: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_lag_up")
        .await
        .answer();
    assert_eq!(resolved.bindings.len(), 1, "{resolved:?}");
}

/// An upgraded chain under `count`, as every mainnet chain runs: its final
/// block is the target, so the anchor keeps the cursor's hash and rolls
/// nothing back, and blocks a reorg replaced above it are indexed from the
/// chain as it is now. The next window's hash then replaces the anchor's.
#[tokio::test]
async fn an_upgraded_chain_under_count_keeps_its_cursors_hash() {
    let mut reorged = Reorged::start(COUNTED_CHAIN).await;
    let accounts = reorged.chain.node.accounts();
    reorged
        .chain
        .libid
        .bind(
            accounts[1],
            proof(Handle(KnownPlatform::X, "reorg_counted"), "895"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.index().await;
    let upgraded = reorged.cursor().await;
    sqlx::query(include_str!("sql/as_upgraded.sql"))
        .bind(reorged.chain.store.chain_id())
        .execute(&reorged.pool)
        .await
        .expect("the chain as 002 leaves it");
    let read = reorged.chain.store.state().await.expect("the chain's row");

    // The head held one block past the cursor: the target is the cursor, so
    // the cycle commits the anchor and no window, and records the final
    // block after it.
    let relay = Relay::start(reorged.chain.node.rpc()).await;
    relay.pin_latest(Some(upgraded + 1));
    let mut following = reorged
        .chain
        .follow_over(&reorged.pool, Finality::Count, relay.url())
        .await;
    let state = following
        .watch
        .until(|state| state.final_block().is_some())
        .await;
    following.stop().await;
    let anchored = reorged.chain.store.state().await.expect("the chain's row");
    let kept: Vec<i64> = sqlx::query_scalar(include_str!("sql/kept_block_numbers.sql"))
        .bind(reorged.chain.store.chain_id())
        .fetch_all(&reorged.pool)
        .await
        .expect("the kept blocks");
    assert_eq!(state.window_error, None);
    assert_eq!(anchored.position().cursor, Some(upgraded));
    assert_eq!(kept, [i64::try_from(upgraded).expect("a block number")]);
    // A rollback withdraws the protocol values; the anchor at the cursor
    // leaves them as read.
    assert_eq!(anchored.protocol_block, read.protocol_block);
    assert!(anchored.protocol_block.is_some());

    reorged
        .chain
        .libid
        .bind(
            accounts[2],
            proof(Handle(KnownPlatform::X, "reorg_counted_after"), "896"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    reorged.replace_from(upgraded + 1).await;
    let mut following = reorged.chain.follow(&reorged.pool, Finality::Count).await;
    let state = following
        .watch
        .until(|state| {
            let position = state.position();
            state.window_error.is_some()
                || (position.cursor > Some(upgraded)
                    && position.cursor == position.target)
        })
        .await;
    following.stop().await;

    assert_eq!(state.window_error, None);
    let counted: HandleResolution = reorged
        .get("/v1/resolve/handle/x/reorg_counted")
        .await
        .answer();
    assert_eq!(counted.bindings.len(), 1, "{counted:?}");
    let (status, _) = reorged
        .get::<HandleResolution>("/v1/resolve/handle/x/reorg_counted_after")
        .await
        .refusal();
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A chain reorged beside another holds, in every table, what a fresh index
/// of both final chains holds: the users across the chains too, though the
/// removed blocks and the other chain name the same wallets on days either
/// side of each other. The removed blocks write every table a block writes,
/// so a table added later is compared, and joins the blocks below first.
/// Break: leave a table out of `roll_back_chain.sql`, or the other chains'
/// refold out of `clear_rollups`.
#[tokio::test]
async fn a_reorged_chain_equals_a_fresh_index_of_its_final_fork() {
    let database = OwnDatabase::open("usernames_reorg_compared").await;
    let pool = database.pool().await;
    db::MIGRATOR.run(&pool).await.expect("the tables");
    let mut reorged = Reorged::seeded(&pool, COMPARED_CHAIN, COMPARED_CHAIN).await;
    let mut beside = Reorged::seeded(&pool, BESIDE_CHAIN, COMPARED_CHAIN).await;
    let &[_, alice, bob, carol, dave, payer, ..] = reorged.chain.node.accounts() else {
        panic!("anvil has fewer than six accounts");
    };
    let x = |handle| Handle(KnownPlatform::X, handle);
    let (first, renamed) = (x("compared_first"), x("compared_renamed"));
    let (referred, waiting) = (x("compared_referred"), x("compared_waiting"));
    let (refunded, late) = (x("compared_refunded"), x("compared_late"));
    let fee = U256::from(BIND_FEE);

    // Below the fork: a name, a delivered share, and a share and two deposits
    // that wait in escrow.
    let libid = &mut reorged.chain.libid;
    libid
        .bind(alice, proof(first, "901"), Disclose::Name, U256::ZERO)
        .await;
    libid
        .bind_referred(bob, proof(referred, "902"), first, fee)
        .await;
    libid
        .bind_referred(
            bob,
            proof(
                Handle(KnownPlatform::Google, "compared.bob@gmail.com"),
                "100000000000000000902",
            ),
            waiting,
            fee,
        )
        .await;
    libid.deposit(payer, waiting, 40).await;
    libid.deposit(payer, refunded, 50).await;
    reorged.index().await;
    let below = Derived::of(&pool).await;

    // Removed later: the waiting handle bound and claimed, a rename, a
    // withdrawn name, a referral, a refund and another fee.
    let fork = reorged.head().await + 1;
    reorged.chain.wait(2 * DAY).await;
    let libid = &mut reorged.chain.libid;
    libid
        .bind(carol, proof(waiting, "903"), Disclose::Name, U256::ZERO)
        .await;
    libid.claim(carol, waiting).await;
    libid
        .bind(
            alice,
            Proof {
                handle: renamed,
                id: "901",
                observed_at: 2000,
            },
            Disclose::Text,
            U256::ZERO,
        )
        .await;
    libid
        .bind_referred(dave, proof(late, "904"), referred, fee)
        .await;
    libid.pass_refund_grace().await;
    libid.refund(payer, refunded).await;
    libid.set_bind_fee(fee + U256::from(1u64)).await;
    reorged.index().await;
    let removed = Derived::of(&pool).await;
    let unwritten: Vec<&str> = removed
        .tables
        .iter()
        .filter(|(table, rows)| below.tables[*table] == **rows)
        .map(|(table, _)| table.as_str())
        .collect();
    assert_eq!(
        unwritten, UNWRITTEN,
        "tables the removed blocks leave as they are"
    );

    // The other chain folds after them: carol a day before the removed
    // blocks, dave a day after.
    beside.chain.wait(DAY).await;
    beside
        .chain
        .libid
        .bind(carol, proof(waiting, "903"), Disclose::Name, U256::ZERO)
        .await;
    beside.chain.wait(2 * DAY).await;
    beside.chain.libid.deposit(dave, refunded, 7).await;
    beside.index().await;

    reorged.replace_from(fork).await;
    reorged.index().await;
    let libid = &mut reorged.chain.libid;
    libid
        .bind(dave, proof(waiting, "904"), Disclose::Text, U256::ZERO)
        .await;
    libid.claim(dave, waiting).await;
    libid.unpublish(alice).await;
    libid.deposit(carol, late, 60).await;
    reorged.index().await;

    let fresh = OwnDatabase::open("usernames_reorg_fresh").await;
    let fresh_pool = fresh.pool().await;
    db::MIGRATOR.run(&fresh_pool).await.expect("the tables");
    for chain in [&mut reorged, &mut beside] {
        chain.point_at(&fresh_pool);
        chain.index().await;
    }
    Derived::of(&pool)
        .await
        .assert_equals(&Derived::of(&fresh_pool).await);

    pool.close().await;
    fresh_pool.close().await;
    database.close().await;
    fresh.close().await;
}

/// A chain that took in the old logs of a splitter added below its cursor,
/// and then lost blocks to a reorg, holds what a fresh index of the final
/// fork with both splitters listed holds. Break: leave the splitter's rows
/// out of `Window::backfill`'s journal.
#[tokio::test]
async fn a_chain_reorged_after_an_added_splitter_equals_a_fresh_index() {
    let database = OwnDatabase::open("usernames_reorg_added").await;
    let pool = database.pool().await;
    db::MIGRATOR.run(&pool).await.expect("the tables");
    let mut reorged =
        Reorged::seeded(&pool, ADDED_SPLITTER_CHAIN, ADDED_SPLITTER_CHAIN).await;
    let &[_, alice, bob, carol, dave, ..] = reorged.chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let x = |handle| Handle(KnownPlatform::X, handle);
    let referrer = x("added_referrer");
    let fee = U256::from(BIND_FEE);
    let listed = reorged.chain.libid.contracts();
    let libid = &mut reorged.chain.libid;
    libid
        .bind(alice, proof(referrer, "911"), Disclose::Name, U256::ZERO)
        .await;
    libid
        .bind_referred(bob, proof(x("added_first"), "912"), referrer, fee)
        .await;
    libid.replace_splitter().await;
    libid
        .bind_referred(carol, proof(x("added_second"), "913"), referrer, fee)
        .await;
    reorged.chain.index_listing(&pool, REVERSIBLE, listed).await;
    let unlisted = Derived::of(&pool).await;
    let mut following = reorged.chain.follow(&pool, REVERSIBLE).await;
    tokio::time::timeout(PATIENCE, async {
        while Derived::of(&pool).await.tables["referrals"] == unlisted.tables["referrals"]
        {
            following.watch.next().await;
        }
    })
    .await
    .expect("the added splitter's old referral is listed in time");
    following.stop().await;

    let removed = reorged
        .chain
        .libid
        .bind_referred(dave, proof(x("added_third"), "914"), referrer, fee)
        .await;
    reorged.index().await;
    reorged.replace_from(removed).await;
    reorged.index().await;
    reorged
        .chain
        .libid
        .bind_referred(dave, proof(x("added_fourth"), "915"), referrer, fee)
        .await;
    reorged.index().await;

    let fresh = OwnDatabase::open("usernames_reorg_added_fresh").await;
    let fresh_pool = fresh.pool().await;
    db::MIGRATOR.run(&fresh_pool).await.expect("the tables");
    reorged.point_at(&fresh_pool);
    reorged.index().await;
    Derived::of(&pool)
        .await
        .assert_equals(&Derived::of(&fresh_pool).await);

    pool.close().await;
    fresh_pool.close().await;
    database.close().await;
    fresh.close().await;
}

/// A wallet two chains count on one day, whose blocks both chains lose one
/// after the other, leaves every table as it was before the binds, with no user across them.
/// Break: leave the shared rows out of `stats_clear.sql`.
#[tokio::test]
async fn a_wallet_two_chains_lose_is_counted_nowhere() {
    let database = OwnDatabase::open("usernames_reorg_uncounted").await;
    let pool = database.pool().await;
    db::MIGRATOR.run(&pool).await.expect("the tables");
    let mut chains = [
        Reorged::seeded(&pool, UNCOUNTED_CHAIN, UNCOUNTED_CHAIN).await,
        Reorged::seeded(&pool, UNCOUNTED_BESIDE_CHAIN, UNCOUNTED_CHAIN).await,
    ];
    for reorged in &chains {
        reorged.index().await;
    }
    let before = Derived::of(&pool).await;
    let mut bound = Vec::new();
    for reorged in &mut chains {
        let alice = reorged.chain.node.accounts()[1];
        let handle = Handle(KnownPlatform::X, "uncounted");
        let block = reorged
            .chain
            .libid
            .bind(alice, proof(handle, "921"), Disclose::Name, U256::ZERO)
            .await;
        bound.push(block);
        reorged.index().await;
    }
    let counted = Derived::of(&pool).await;
    assert_eq!(counted.across.last(), Some(&(None, 1, 0)), "{counted:?}");

    for (reorged, block) in chains.iter().zip(bound) {
        reorged.replace_from(block).await;
        reorged.index().await;
    }
    let left = Derived::of(&pool).await;
    assert!(left.across.is_empty(), "{left:?}");
    left.assert_equals(&before);

    pool.close().await;
    database.close().await;
}
