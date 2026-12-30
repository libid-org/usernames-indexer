//! The polling loop against a real chain. anvil answers through a relay that
//! records every call the indexer makes and can stop answering or drop the
//! logs' block times, so each test checks what the indexer committed and what
//! the RPC was asked for it.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
    sync::{
        Arc,
        LazyLock,
    },
    time::{
        Duration,
        Instant,
    },
};

use alloy::{
    eips::BlockNumberOrTag,
    primitives::{
        Address,
        Bytes,
        B256,
        U256,
    },
    providers::{
        ext::AnvilApi,
        Provider,
        MULTICALL3_ADDRESS,
    },
    rpc::types::{
        Filter,
        Log,
        TransactionRequest,
    },
};
use axum::http::StatusCode;
use chrono::TimeDelta;
use sqlx::PgPool;
use tokio::{
    sync::{
        OwnedRwLockReadGuard,
        OwnedRwLockWriteGuard,
        RwLock,
    },
    task::JoinHandle,
    time::{
        sleep,
        timeout,
    },
};
use tokio_util::sync::CancellationToken;
use usernames_core::{
    api::model::{
        ErrorCode,
        HandleHistory,
        HandleResolution,
        Stats,
        Status,
    },
    db::{
        self,
        sql,
        ChainState,
        ChainStore,
        ChainWriter,
        Superseded,
        WriterLease,
    },
    indexer::{
        Finality,
        Indexer,
        IndexerConfig,
        RpcUrl,
    },
    lag::{
        Lag,
        DEFAULT_MAX_LAG_BLOCKS,
    },
    nodes::KnownPlatform,
};

use usernames_fixtures::{
    database_url,
    libid::{
        Disclose,
        Handle,
        Libid,
        Node,
        Proof,
        Transacts,
        BIND_FEE,
    },
    protocol::Verifiers,
    relay::Relay,
    ChainId,
    ChainWatch,
    Reads,
    Reply,
    Sessions,
    PATIENCE,
};

/// One test's chain: anvil with the libid contracts deployed, the relay the
/// indexer dials, and the store it writes under the chain's writer lease.
/// Reads without a chain span every suite's rows, so the handles and
/// addresses this suite binds are its own.
struct Chain {
    node: Node,
    libid: Libid,
    relay: Relay,
    pool: PgPool,
    writer: ChainWriter,
    lease: WriterLease,
    schema: Schema,
}

/// The `names.chains` triggers this binary's tests run under. A test that
/// creates or drops one takes them alone: its DDL queues every later read and
/// write of the table behind a lock another test's window may hold while it
/// waits on that test, and neither ends.
static TRIGGERS: LazyLock<Arc<RwLock<()>>> = LazyLock::new(Arc::default);

/// A test's hold of [`TRIGGERS`].
enum Schema {
    /// Runs beside every other test that leaves the triggers as they are.
    Shared(OwnedRwLockReadGuard<()>),
    /// Changes a trigger, alone.
    Changing(OwnedRwLockWriteGuard<()>),
}

impl Schema {
    /// A hold beside the other tests.
    async fn shared() -> Self {
        Self::Shared(TRIGGERS.clone().read_owned().await)
    }

    /// The one hold, once every other test has ended.
    async fn changing() -> Self {
        Self::Changing(TRIGGERS.clone().write_owned().await)
    }

    /// Let the tests that wait on this hold start.
    fn release(self) {
        match self {
            Self::Shared(shared) => drop(shared),
            Self::Changing(alone) => drop(alone),
        }
    }
}

/// The indexer task a test runs, and the token that stops it.
struct Running {
    cancel: CancellationToken,
    task: JoinHandle<Result<(), Superseded>>,
}

/// An indexer that waits with two binds indexed.
struct TwoBinds {
    running: Running,
    /// The block the first landed in.
    first: u64,
    /// The block the second landed in.
    second: u64,
}

/// An indexer under a tag whose final block, `tagged`, stands between the kept
/// blocks `kept` and `newest`.
struct TaggedFinal {
    running: Running,
    watch: ChainWatch,
    kept: u64,
    tagged: u64,
    newest: u64,
}

/// A topic no build declares.
const UNKNOWN_TOPIC: B256 = B256::repeat_byte(0x7E);

/// What a proof that `handle` on X is held reports: the handle doubles as
/// the account id.
fn x_proof(handle: &'static str) -> Proof {
    Proof {
        handle: Handle(KnownPlatform::X, handle),
        id: handle,
        observed_at: 1000,
    }
}

impl Chain {
    /// A fresh chain with id `chain_id` and its rows cleared.
    async fn start(chain_id: u64) -> Self {
        let schema = Schema::shared().await;
        Self::start_under(chain_id, Node::spawn(chain_id), schema).await
    }

    /// A fresh chain with id `chain_id`, for a test that changes a
    /// `names.chains` trigger: it starts once every other test has ended.
    async fn start_changing_triggers(chain_id: u64) -> Self {
        let schema = Schema::changing().await;
        Self::start_under(chain_id, Node::spawn(chain_id), schema).await
    }

    /// A fresh chain with id `chain_id` whose node finalizes every `epoch`
    /// slots, with its rows cleared.
    async fn start_with_epoch(chain_id: u64, epoch: u64) -> Self {
        let schema = Schema::shared().await;
        Self::start_under(chain_id, Node::spawn_with_epoch(chain_id, epoch), schema).await
    }

    /// A fresh chain on `node` under `schema`, with its rows cleared. The
    /// caller takes `schema` before it spawns `node`, so a test queued
    /// behind the lock holds no idle node.
    async fn start_under(chain_id: u64, node: Node, schema: Schema) -> Self {
        let url = database_url();

        let pool = db::connect_and_migrate(&url).await.expect("database");
        ChainStore::new(pool.clone(), chain_id as i64)
            .forget()
            .await;
        // The indexer writes on sessions of its own name, so a wait of its
        // is told from any other session's.
        let indexer_pool = pool.named(&Self::indexer_session(chain_id)).await;
        let store = ChainStore::new(indexer_pool, chain_id as i64);

        let libid = Libid::deploy(&node.provider, node.accounts()[0]).await;
        // A few blocks of history, so the catch-up spans more than a window.
        node.provider.anvil_mine(Some(8), None).await.expect("mine");
        let relay = Relay::start(node.rpc()).await;

        let mut lease = store.acquire_writer().await.expect("writer lease");
        let writer = store
            .prepare(&mut lease, &libid.contracts())
            .await
            .expect("prepare");
        Self {
            node,
            libid,
            relay,
            pool,
            writer,
            lease,
            schema,
        }
    }

    /// The name of the sessions the indexer of chain `chain_id` writes on.
    fn indexer_session(chain_id: u64) -> String {
        format!("indexer of chain {chain_id}")
    }

    /// The suite's indexer settings: polling through the relay,
    /// `confirmations` behind the head, on short intervals.
    fn config(&self, confirmations: u64) -> IndexerConfig {
        IndexerConfig {
            contracts: self.libid.contracts(),
            confirmations,
            finality: Finality::Count,
            finality_max_age: Duration::from_secs(30 * 60),
            reorg_depth: 0,
            poll_interval: Duration::from_millis(100),
            max_block_range: 5,
            max_log_addresses: NonZeroUsize::MIN,
            start_block: Some(0),
            stale_after: Duration::from_secs(120),
            subscription_renewal: None,
        }
    }

    /// As [`Self::config`], over a log subscription renewed every
    /// `renewal`, each catch-up in one window.
    fn subscribing(&self, confirmations: u64, renewal: Duration) -> IndexerConfig {
        IndexerConfig {
            max_block_range: 10_000,
            subscription_renewal: Some(renewal),
            ..self.config(confirmations)
        }
    }

    /// Run the indexer over a subscription until it waits: the blocks
    /// through the head its first poll over the subscription found are
    /// indexed, and no poll is due.
    async fn run_until_waiting(&self, config: IndexerConfig) -> Running {
        let confirmations = config.confirmations;
        let running = self.run(config);
        timeout(PATIENCE, self.relay.subscribed(1))
            .await
            .expect("the indexer subscribed");
        self.waiting(confirmations).await;
        running
    }

    /// Run the indexer over a subscription until it waits with two binds
    /// indexed, each in a window of its own: `alice`'s "alice" and, a block
    /// or more later, `bob`'s "bob".
    async fn two_binds(&mut self, alice: Address, bob: Address) -> TwoBinds {
        let running = self
            .run_until_waiting(IndexerConfig {
                reorg_depth: 20,
                ..self.subscribing(0, UNREACHED)
            })
            .await;
        let first = self.bind("alice", alice).await;
        self.wait_for_index(first).await;
        let second = self.bind("bob", bob).await;
        self.wait_for_index(second).await;
        self.waiting(0).await;
        TwoBinds {
            running,
            first,
            second,
        }
    }

    /// Return once the loop made no call for five poll intervals, blocks
    /// mined over what it may still await. Nothing announces a wait.
    async fn waiting(&self, confirmations: u64) {
        timeout(PATIENCE, async {
            loop {
                if confirmations > 0 {
                    self.mine(confirmations).await;
                }
                let calls = self.relay.count("eth_getBlockByNumber");
                sleep(5 * self.config(0).poll_interval).await;
                if self.relay.count("eth_getBlockByNumber") == calls {
                    return;
                }
            }
        })
        .await
        .expect("the loop waits");
    }

    /// The last log the registry emitted in `block`.
    async fn registry_log(&self, block: u64) -> Log {
        self.node
            .provider
            .get_logs(
                &Filter::new()
                    .select(block)
                    .address(*self.libid.registry.address()),
            )
            .await
            .expect("eth_getLogs")
            .pop()
            .expect("the registry logged in the block")
    }

    /// How many events the chain's journal holds.
    async fn journaled(&self) -> i64 {
        sqlx::query_scalar(include_str!("sql/journal_count.sql"))
            .bind(self.writer.store().chain_id())
            .fetch_one(&self.pool)
            .await
            .expect("the journal's count")
    }

    /// As [`Self::config`], each catch-up in one window, with every block it
    /// ends at kept.
    fn keeping(&self) -> IndexerConfig {
        IndexerConfig {
            max_block_range: 10_000,
            reorg_depth: 1_000,
            ..self.config(0)
        }
    }

    /// Mine four blocks one at a time, the index following each: one question
    /// a block, where a rollback asks again, and each for `indexed` too.
    async fn follow_asking_again_for(&self, indexed: u64) {
        let registry = *self.libid.registry.address();
        let asked = self.relay.logs_ranges(registry).len();
        for _ in 0..4 {
            self.mine(1).await;
            self.wait_for_index(self.head().await).await;
        }
        let ranges = self.relay.logs_ranges(registry).split_off(asked);
        assert_eq!(ranges.len(), 4, "{ranges:?}");
        assert!(
            ranges.iter().all(|range| range.contains(&indexed)),
            "block {indexed} in each of {ranges:?}"
        );
    }

    /// `holder` binds `handle` with the registry's logs of the bind left out
    /// of every answer; the block it landed in.
    async fn bind_omitted(&mut self, handle: &'static str, holder: Address) -> u64 {
        let registry = *self.libid.registry.address();
        let from = self.head().await + 1;
        self.relay.omit_logs_of(Some((registry, from..=u64::MAX)));
        let bound = self.bind(handle, holder).await;
        self.relay.omit_logs_of(Some((registry, from..=bound)));
        bound
    }

    /// The escrow logs [`UNKNOWN_TOPIC`], as an escrow upgraded to a new
    /// event would, then runs its own code again; the log's block.
    async fn log_unknown_topic(&self, sender: Address) -> u64 {
        let escrow = *self.libid.escrow.address();
        let provider = &self.node.provider;
        let code = provider
            .get_code_at(escrow)
            .await
            .expect("the escrow's code");
        // PUSH32 topic, PUSH1 0, PUSH1 0, LOG1, STOP.
        let emitter = [
            &[0x7F][..],
            UNKNOWN_TOPIC.as_slice(),
            &[0x60, 0, 0x60, 0, 0xA1, 0],
        ]
        .concat();
        provider
            .anvil_set_code(escrow, emitter.into())
            .await
            .expect("the escrow logs the topic");
        let logged = provider
            .mined(TransactionRequest::default().from(sender).to(escrow))
            .await
            .block_number
            .expect("a mined block");
        provider
            .anvil_set_code(escrow, code)
            .await
            .expect("the escrow's code again");
        logged
    }

    /// Run the indexer over the relay.
    fn run(&self, config: IndexerConfig) -> Running {
        self.run_over(self.relay.url(), config)
    }

    /// Run the indexer over `rpc`.
    fn run_over(&self, rpc: RpcUrl, config: IndexerConfig) -> Running {
        let cancel = CancellationToken::new();
        let indexer = Indexer::new(self.writer.clone(), rpc, config);
        let task = tokio::spawn(indexer.run(cancel.clone()));
        Running { cancel, task }
    }

    /// The dev accounts that act in a test, after the deployer.
    fn accounts(&self) -> &[Address] {
        &self.node.accounts()[1..]
    }

    /// The chain head.
    async fn head(&self) -> u64 {
        self.node.provider.get_block_number().await.expect("head")
    }

    /// Mine `blocks` empty blocks.
    async fn mine(&self, blocks: u64) {
        self.node
            .provider
            .anvil_mine(Some(blocks), None)
            .await
            .expect("mine");
    }

    /// `holder` binds `handle` on X, unlisted; the block the bind landed in.
    async fn bind(&mut self, handle: &'static str, holder: Address) -> u64 {
        self.libid
            .bind(holder, x_proof(handle), Disclose::Nothing, U256::ZERO)
            .await
    }

    /// `holder` binds `handle` on X for the bind's fee, referred by the handle
    /// `referrer`; the block the bind landed in.
    async fn bind_referred(
        &mut self,
        handle: &'static str,
        holder: Address,
        referrer: &'static str,
    ) -> u64 {
        self.libid
            .bind_referred(
                holder,
                x_proof(handle),
                Handle(KnownPlatform::X, referrer),
                U256::from(BIND_FEE),
            )
            .await
    }

    /// Wait until the index stands at `block` or past it: the cursor
    /// committed through it, and the target reported beside it.
    async fn wait_for_index(&self, block: u64) {
        let reached = |at: Option<u64>| at.is_some_and(|at| at >= block);
        ChainWatch::new(&self.pool, self.writer.store())
            .await
            .until(|state| {
                let position = state.position();
                reached(position.cursor) && reached(position.target)
            })
            .await;
    }

    /// Wait until a read of `block` is answered: the index stands at it or
    /// past it under a report the read gate still takes, by the gate's own
    /// rule.
    async fn wait_to_answer(&self, block: u64) {
        let reached = |at: Option<u64>| at.is_some_and(|at| at >= block);
        ChainWatch::new(&self.pool, self.writer.store())
            .await
            .until(|state| {
                let position = state.position();
                reached(position.cursor)
                    && reached(position.target)
                    && Lag::of(Some(position))
                        .staleness(DEFAULT_MAX_LAG_BLOCKS)
                        .is_none()
            })
            .await;
    }

    /// The chain's row once the indexer has seen a head at `head` or past
    /// it, has set a target at `target` or past it, and has committed
    /// through that target.
    async fn wait_for_catch_up(&self, head: u64, target: u64) -> ChainState {
        ChainWatch::new(&self.pool, self.writer.store())
            .await
            .until(|state| {
                let position = state.position();
                state.head().is_some_and(|seen| seen >= head)
                    && position.target.is_some_and(|at| at >= target)
                    && position.cursor == position.target
            })
            .await
    }

    /// Every block from `block` on replaced by as many empty ones, their
    /// transactions dropped.
    async fn replace_from(&self, block: u64) {
        let blocks = self.drop_from(block).await;
        self.mine(blocks).await;
    }

    /// Take `block` and every one after it off the chain, their transactions
    /// too; how many went.
    async fn drop_from(&self, block: u64) -> u64 {
        let blocks = self.head().await - block + 1;
        let provider = &self.node.provider;
        provider
            .anvil_rollback(Some(blocks))
            .await
            .expect("the rollback");
        provider
            .anvil_drop_all_transactions()
            .await
            .expect("the transactions dropped");
        blocks
    }

    /// Runs the indexer under a tag until its final block, past the block
    /// where `holder` binds "alice", stands between two kept blocks.
    async fn final_between_kept(&mut self, holder: Address) -> TaggedFinal {
        self.mine(2).await;
        let kept = self.head().await;
        self.relay.pin_tagged(Some(kept));
        let running = self.run(IndexerConfig {
            finality: Finality::Safe,
            ..self.config(0)
        });
        self.wait_for_catch_up(kept, kept).await;
        let mut watch = ChainWatch::new(&self.pool, self.writer.store()).await;
        watch.until(|state| state.final_block() == Some(kept)).await;

        // One window past the kept block keeps only its last block's hash;
        // the tag stands one below it, past alice's bind.
        self.relay.pin_latest(Some(kept));
        let bound = self.bind("alice", holder).await;
        let newest = kept + 5;
        self.mine(newest - self.head().await).await;
        let tagged = newest - 1;
        assert!(bound <= tagged, "alice bound at {bound}");
        self.relay.pin_tagged(Some(tagged));
        self.relay.pin_latest(None);
        watch
            .until(|state| state.final_block() == Some(tagged))
            .await;
        TaggedFinal {
            running,
            watch,
            kept,
            tagged,
            newest,
        }
    }

    /// The hash of block `number` on the node.
    async fn block_hash(&self, number: u64) -> B256 {
        self.node
            .provider
            .get_block_by_number(number.into())
            .await
            .expect("eth_getBlockByNumber")
            .expect("the block")
            .header
            .hash
    }

    /// The number of the block the node tags `tag`.
    async fn tagged(&self, tag: BlockNumberOrTag) -> u64 {
        self.node
            .provider
            .get_block_by_number(tag)
            .await
            .expect("eth_getBlockByNumber")
            .expect("the tagged block")
            .header
            .number
    }

    /// Who `handle` on X resolves to, or the refusal's status.
    async fn resolve(&self, handle: &str) -> Result<Address, StatusCode> {
        let reply = self
            .pool
            .get_on::<HandleResolution>(
                self.writer.store().chain_id(),
                &format!("/v1/resolve/handle/x/{handle}"),
            )
            .await;
        if reply.status.is_success() {
            Ok(reply.answer().bindings[0].owner)
        } else {
            Err(reply.refusal().0)
        }
    }

    /// `handle` on X under `?view=final`, as this chain answers it.
    async fn final_read(&self, handle: &str) -> Reply<HandleResolution> {
        self.pool
            .get_on(
                self.writer.store().chain_id(),
                &format!("/v1/resolve/handle/x/{handle}?view=final"),
            )
            .await
    }

    /// Stop the indexer and claim the chain again, as the next process
    /// does: a new writer, with no final block until it stores one.
    async fn restart(&mut self, running: Running) {
        running.cancel.cancel();
        running
            .task
            .await
            .expect("the indexer task")
            .expect("the indexer stops cleanly");
        self.writer = self
            .writer
            .store()
            .prepare(&mut self.lease, &self.libid.contracts())
            .await
            .expect("prepare");
        assert_eq!(
            self.writer
                .store()
                .state()
                .await
                .expect("the chain's row")
                .final_block(),
            None
        );
    }

    /// The settings of a restart suite: `finalized`, two blocks behind the
    /// head, so a window's hash is read by a call the relay can refuse.
    fn finalized_config(&self) -> IndexerConfig {
        IndexerConfig {
            finality: Finality::Finalized,
            ..self.config(2)
        }
    }

    /// Index alice's bind, final, and bob's after it, then restart with the
    /// cursor at bob's block, which the restarted process has not yet
    /// compared with the chain. bob's block.
    async fn index_and_restart(&mut self) -> u64 {
        let (alice, bob) = (self.accounts()[0], self.accounts()[1]);
        let running = self.run(self.finalized_config());
        self.bind("alice", alice).await;
        self.mine(3 * EPOCH).await;
        let cursor = self.bind("bob", bob).await;
        self.mine(2).await;
        self.wait_for_catch_up(cursor + 2, cursor).await;
        self.restart(running).await;
        cursor
    }

    /// Run the restarted indexer two blocks further on, with the head held
    /// and the block at its target answered as absent: every window fails.
    async fn run_with_failing_windows(&mut self) -> Running {
        self.mine(2).await;
        let head = self.head().await;
        self.relay.pin_latest(Some(head));
        self.relay.forget(Some(head - 2));
        let mut watch = ChainWatch::new(&self.pool, self.writer.store()).await;
        let running = self.run(self.finalized_config());
        watch.until(|state| state.window_error.is_some()).await;
        running
    }

    /// Stop the indexer and give the writer lease back.
    async fn stop(self, running: Running) {
        running.cancel.cancel();
        running
            .task
            .await
            .expect("the indexer task")
            .expect("the indexer stops cleanly");
        self.lease.release().await.expect("the lease releases");
        self.schema.release();
    }
}

/// A steady poll records the chain's final block with its one window, so a
/// final read while that window is open answers from the last commit: the
/// chain is never named as behind its final block between a poll's start and
/// its commit.
#[tokio::test]
async fn a_final_read_during_a_poll_answers_from_the_last_commit() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAFinalReadDuringAPollAnswersFromTheLastCommit.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let first = chain.bind("alice", alice).await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(first).await;

    // The rollups are held, so a window that folds a bind waits on them with
    // the window open.
    let hold = Hold::of_rollups(&chain).await;
    let second = chain.bind("bob", bob).await;
    hold.waited_on(&chain, CHAIN_ID).await;

    let reply = chain.final_read("alice").await;
    hold.end().await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.answer().bindings[0].owner, alice);
    chain.wait_for_index(second).await;
    chain.stop(running).await;
}

/// A catch-up of several windows records the final block with each, ahead of
/// the cursor until the last commits: a final read in between withholds the
/// chain rather than answer from a partial index (arch-1, rev-1).
#[tokio::test]
async fn a_final_read_during_a_catch_up_withholds_the_chain() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAFinalReadDuringACatchUpWithholdsTheChain.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let first = chain.bind("alice", alice).await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(first).await;

    // Bob binds past a window of empty blocks: the poll's first window
    // commits, and its second, with bob's bind, waits on the hold.
    let hold = Hold::of_rollups(&chain).await;
    chain.relay.pin_latest(Some(chain.head().await));
    chain.mine(6).await;
    let second = chain.bind("bob", bob).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    chain.relay.pin_latest(None);
    hold.waited_on(&chain, CHAIN_ID).await;
    watch.until(|state| state.final_block > state.cursor).await;

    let reply = chain.final_read("alice").await;
    hold.end().await;
    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    chain.wait_for_index(second).await;
    chain.stop(running).await;
}

/// A window that fails leaves the final block where the last commit put
/// it: a final read keeps answering while the loop retries.
#[tokio::test]
async fn a_final_read_after_a_failed_window_answers_from_the_last_commit() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAFinalReadAfterAFailedWindowAnswersFromTheLastCommit.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let first = chain.bind("alice", alice).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(first).await;

    // The head held while bob binds, then the logs of his block name another
    // fork, so each window through it fails and is read again.
    chain.relay.pin_latest(Some(chain.head().await));
    let second = chain.bind("bob", bob).await;
    chain.relay.fork_logs(Some(second));
    chain.relay.pin_latest(None);
    watch.until(|state| state.window_error.is_some()).await;

    let reply = chain.final_read("alice").await;
    chain.relay.fork_logs(None);
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.answer().bindings[0].owner, alice);
    chain.wait_for_index(second).await;
    chain.stop(running).await;
}

/// An endpoint behind the one a poll read its final block from answers an
/// older head, still at or above the cursor, so its poll stores a final
/// block: the stored one stays, and a handle once final stays final (red-1
/// goal 105). Break: write each poll's final block as read, and the second
/// pin finds it lowered below alice's bind and the handle withheld.
#[tokio::test]
async fn a_lagging_endpoint_leaves_the_final_block_where_it_was() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopALaggingEndpointLeavesTheFinalBlockWhereItWas.id();
    const CONFIRMATIONS: u64 = 5;
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let bound = chain.bind("alice", alice).await;
    chain.mine(CONFIRMATIONS).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let running = chain.run(chain.config(CONFIRMATIONS));
    chain.wait_for_index(bound).await;
    let committed = watch
        .until(|state| state.final_block().is_some_and(|block| block >= bound))
        .await
        .final_block();

    // Both heads stand above the cursor at `bound`, and their final blocks
    // below it. The poll that reads the second head starts after the one
    // that read the first has written its final block.
    chain.relay.pin_latest(Some(bound + 2));
    watch
        .until(|state| state.head == i64::try_from(bound + 2).ok())
        .await;
    chain.relay.pin_latest(Some(bound + 1));
    let state = watch
        .until(|state| state.head == i64::try_from(bound + 1).ok())
        .await;

    assert_eq!(state.final_block(), committed);
    let reply = chain.final_read("alice").await;
    chain.relay.pin_latest(None);
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.answer().bindings[0].owner, alice);
    chain.stop(running).await;
}

/// A shorter fork whose head stands below the stored final block withdraws
/// it on its first poll, though an older kept hash still matches: the bind
/// it removed is withheld (red-1 goal 111). Break: keep the final block on a
/// head below the newest kept block, and alice answers until a block at her
/// height shows the changed hash.
#[tokio::test]
async fn a_shorter_fork_below_the_final_block_withdraws_it() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAShorterForkBelowTheFinalBlockWithdrawsIt.id();
    const CONFIRMATIONS: u64 = 5;
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let bound = chain.bind("alice", alice).await;
    chain.mine(CONFIRMATIONS).await;
    let head = chain.head().await;
    let running = chain.run(chain.config(CONFIRMATIONS));
    chain.wait_for_catch_up(head, bound).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    watch
        .until(|state| state.final_block() == Some(bound))
        .await;

    // The fork ends at the bind's parent; its poll sets the target after it
    // withdrew the final block.
    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(head - bound + 1))
        .await
        .expect("the shorter fork");
    provider
        .anvil_drop_all_transactions()
        .await
        .expect("the bind dropped");
    let state = watch
        .until(|state| state.target == i64::try_from(bound - 1 - CONFIRMATIONS).ok())
        .await;
    let reply = chain.final_read("alice").await;

    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), None);
    chain.stop(running).await;
}

/// Under a tag the final block stands between kept blocks: a shorter fork
/// whose head stands at or past it, below the next kept block, matches only
/// the kept block below it, and its first poll withdraws the final block
/// (arch-1, lead-2 on E2f). Break: withdraw only past the head, and alice's
/// removed bind stays final.
#[tokio::test]
async fn a_shorter_fork_past_a_tagged_final_block_withdraws_it() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAShorterForkPastATaggedFinalBlockWithdrawsIt.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let TaggedFinal {
        running,
        mut watch,
        kept,
        tagged,
        newest,
    } = chain.final_between_kept(alice).await;
    assert_eq!(chain.final_read("alice").await.status, StatusCode::OK);

    // The fork replaces every block past the kept one and ends at the tag:
    // polls meanwhile find no latest block.
    chain.relay.pin_latest(Some(newest));
    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(newest - kept))
        .await
        .expect("the shorter fork");
    provider
        .anvil_drop_all_transactions()
        .await
        .expect("the bind dropped");
    chain.mine(tagged - kept).await;
    chain.relay.pin_latest(None);
    let state = watch
        .until(|state| state.target == i64::try_from(tagged).ok())
        .await;
    let reply = chain.final_read("alice").await;
    chain.relay.pin_tagged(None);

    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), None, "{state:?}");
    chain.stop(running).await;
}

/// A poll behind the newest kept block withdraws the final block; the next
/// poll back on the chain restores it from the cursor before its window, so
/// a window that fails leaves final reads answering. Break: keep the session
/// counting the block as stored, and alice stays withheld while the window
/// fails.
#[tokio::test]
async fn a_poll_after_a_behind_withdrawal_restores_the_final_block() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAPollAfterABehindWithdrawalRestoresTheFinalBlock.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let TaggedFinal {
        running,
        mut watch,
        tagged,
        ..
    } = chain.final_between_kept(alice).await;

    // A head at the tag matches only the older kept block: the block goes.
    chain.relay.pin_latest(Some(tagged));
    watch.until(|state| state.final_block().is_none()).await;

    // Back on the chain, the next window's logs, bob's bind, name another
    // fork.
    let second = chain.bind("bob", bob).await;
    chain.relay.fork_logs(Some(second));
    chain.relay.pin_latest(None);
    let state = watch.until(|state| state.window_error.is_some()).await;
    let reply = chain.final_read("alice").await;
    chain.relay.fork_logs(None);
    chain.relay.pin_tagged(None);

    assert_eq!(state.final_block(), Some(tagged), "{state:?}");
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    chain.stop(running).await;
}

/// A poll behind the newest kept block withdraws the final block; the next
/// poll back on the chain reads a tag one past the cursor, so the index does
/// not hold every final block and nothing is stored: final reads stay
/// withheld while the window fails, as a handle may have moved between the
/// cursor and the tag. Break: store the cursor as final, and alice reads as
/// final from the old cursor's state.
#[tokio::test]
async fn a_poll_after_a_behind_withdrawal_under_a_tag_past_the_cursor_withholds_final_reads(
) {
    const CHAIN_ID: u64 = ChainId::IndexerLoopAPollAfterABehindWithdrawalUnderATagPastTheCursorWithholdsFinalReads.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let TaggedFinal {
        running,
        mut watch,
        tagged,
        newest,
        ..
    } = chain.final_between_kept(alice).await;

    // A head at the tag matches only the older kept block: the block goes.
    chain.relay.pin_latest(Some(tagged));
    watch.until(|state| state.final_block().is_none()).await;

    // Back on the chain, the tag stands one past the cursor, and the next
    // window's logs, bob's bind, name another fork.
    let second = chain.bind("bob", bob).await;
    chain.relay.pin_tagged(Some(newest + 1));
    chain.relay.fork_logs(Some(second));
    chain.relay.pin_latest(None);
    let state = watch.until(|state| state.window_error.is_some()).await;
    let reply = chain.final_read("alice").await;
    chain.relay.fork_logs(None);
    chain.relay.pin_tagged(None);

    assert_eq!(state.cursor, i64::try_from(newest).ok(), "{state:?}");
    assert_eq!(state.final_block(), None, "{state:?}");
    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    chain.stop(running).await;
}

/// A window committed under an endpoint whose `finalized` tag trails the one
/// an earlier poll read: the stored final block stays, and a handle once
/// final stays final. Break: write each window's final block as read
/// (`set_window_final.sql`), and bob's window lowers it below alice's block.
#[tokio::test]
async fn a_window_under_a_lagging_tag_leaves_the_final_block_where_it_was() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAWindowUnderALaggingTagLeavesTheFinalBlockWhereItWas.id();
    let mut chain = Chain::start_with_epoch(CHAIN_ID, EPOCH).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let running = chain.run(IndexerConfig {
        finality: Finality::Finalized,
        ..chain.config(0)
    });
    let bound = chain.bind("alice", alice).await;
    chain.mine(2 * EPOCH + 1).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    watch
        .until(|state| state.final_block().is_some_and(|block| block >= bound))
        .await;

    chain.relay.pin_tagged(Some(bound - 1));
    let second = chain.bind("bob", bob).await;
    chain.wait_for_index(second).await;
    let state = chain.writer.store().state().await.expect("the chain's row");

    assert!(
        state.final_block() >= Some(bound),
        "{:?}",
        state.final_block()
    );
    let reply = chain.final_read("alice").await;
    chain.relay.pin_tagged(None);
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.answer().bindings[0].owner, alice);
    chain.stop(running).await;
}

/// A rollback below the final block a former process stored leaves the new
/// one with no final block while its windows need a replay: the floor keeps
/// nothing across a process start, so the handle stays withheld.
#[tokio::test]
async fn a_rollback_below_a_former_process_s_final_block_stays_withheld() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopARollbackBelowAFormerProcessSFinalBlockStaysWithheld.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let bound = chain.bind("alice", alice).await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(bound).await;
    chain.restart(running).await;

    let orphaned = chain.block_hash(bound).await;
    chain.replace_from(bound).await;
    assert_ne!(chain.block_hash(bound).await, orphaned);
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let running = chain.run(chain.config(0));
    let state = watch.until(|state| state.window_error.is_some()).await;

    assert!(
        state
            .window_error
            .as_deref()
            .is_some_and(|error| error.contains("needs a replay")),
        "{state:?}"
    );
    assert_eq!(state.final_block(), None);
    assert_eq!(
        chain.final_read("alice").await.refusal().1,
        ErrorCode::HandleNotFinal
    );
    chain.stop(running).await;
}

/// A reorg that replaced every kept block stops the chain for a replay and
/// withdraws its final block in the same process: the orphaned bind is not
/// served as final while the chain waits. Break: leave the final block in
/// place when `fork` bails, and the final read answers alice.
#[tokio::test]
async fn a_reorg_that_needs_a_replay_withdraws_the_final_block() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAReorgThatNeedsAReplayWithdrawsTheFinalBlock.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let running = chain.run(chain.config(0));
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    assert_eq!(
        chain
            .writer
            .store()
            .state()
            .await
            .expect("the chain's row")
            .final_block(),
        Some(bound)
    );

    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    chain.replace_from(bound).await;
    let state = watch.until(|state| state.window_error.is_some()).await;

    assert!(
        state
            .window_error
            .as_deref()
            .is_some_and(|error| error.contains("needs a replay")),
        "{state:?}"
    );
    assert_eq!(
        chain.final_read("alice").await.refusal().1,
        ErrorCode::HandleNotFinal
    );
    assert_eq!(state.final_block(), None);
    chain.stop(running).await;
}

/// Under `count` the final block is the newest indexed one, and a reorg that
/// replaces it is rolled back while a kept hash within `REORG_DEPTH` below it
/// still stands: the final block goes with the bind it covered. Break: prune
/// the hashes at the final block, and the chain stops for a replay.
#[tokio::test]
async fn a_reorg_below_the_final_block_within_the_depth_rolls_back() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAReorgBelowTheFinalBlockWithinTheDepthRollsBack.id();
    const DEPTH: u64 = 20;
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let running = chain.run(IndexerConfig {
        reorg_depth: DEPTH,
        ..chain.config(0)
    });
    let before = chain.head().await;
    chain.wait_for_catch_up(before, before).await;
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;

    let head = chain.head().await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    // The first window after the rollback waits, so its state can be read.
    chain.relay.hold_logs_of(bound);
    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(head - bound + 1))
        .await
        .expect("the rollback");
    provider
        .anvil_drop_all_transactions()
        .await
        .expect("the bind dropped");
    let replaced = head + 2;
    provider
        .anvil_mine(Some(replaced - bound + 1), None)
        .await
        .expect("a longer chain");
    let rolled_back = watch
        .until(|state| {
            state.window_error.is_some()
                || state.position().cursor.is_some_and(|at| at < bound)
        })
        .await;
    assert_eq!(rolled_back.window_error, None, "{rolled_back:?}");
    assert_eq!(rolled_back.final_block(), None);
    chain.relay.release();
    let state = watch
        .until(|state| {
            state.window_error.is_some()
                || state.position().cursor.is_some_and(|at| at >= replaced)
        })
        .await;

    assert_eq!(state.window_error, None, "{state:?}");
    assert_eq!(state.final_block(), Some(replaced));
    assert_eq!(
        chain.final_read("alice").await.refusal().1,
        ErrorCode::HandleNotBound
    );
    chain.stop(running).await;
}

/// After a stop for a replay, a poll whose endpoint answers a head below
/// every kept block stores no final block: nothing vouches for the cursor,
/// and the orphaned bind stays withheld. Break: store the final block in
/// every poll with no window, and the lagging poll serves alice as final.
#[tokio::test]
async fn a_lagging_poll_after_a_replay_stop_stores_no_final_block() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopALaggingPollAfterAReplayStopStoresNoFinalBlock.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let running = chain.run(chain.config(0));
    let bound = chain.bind("alice", alice).await;
    chain.mine(2).await;
    let head = chain.head().await;
    chain.wait_for_catch_up(head, head).await;

    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    chain.replace_from(bound).await;
    watch.until(|state| state.window_error.is_some()).await;

    // Two polls behind every kept block in turn: once the second sets its
    // target, the first has finished writing.
    chain.relay.pin_latest(Some(bound));
    watch
        .until(|state| state.target == Some(bound as i64))
        .await;
    chain.relay.pin_latest(Some(bound - 1));
    let state = watch
        .until(|state| state.target == Some(bound as i64 - 1))
        .await;
    let reply = chain.final_read("alice").await;
    chain.relay.pin_latest(None);

    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), None);
    chain.stop(running).await;
}

/// A stop for a replay whose withdrawal of the final block failed tries it
/// again at each poll, one whose head stands below every kept block too, so
/// the orphaned bind is withheld once the write succeeds. Break: withdraw
/// only at the stop, and the lagging polls leave the removed fork's final
/// block stored and alice served as final.
#[tokio::test]
async fn a_failed_withdrawal_is_retried_by_a_lagging_poll() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAFailedWithdrawalIsRetriedByALaggingPoll.id();
    let mut chain = Chain::start_changing_triggers(CHAIN_ID).await;
    let alice = chain.accounts()[0];
    let running = chain.run(chain.config(0));
    let bound = chain.bind("alice", alice).await;
    chain.mine(2).await;
    let head = chain.head().await;
    chain.wait_for_catch_up(head, head).await;

    sqlx::raw_sql(include_str!("sql/refuse_final_clear.sql"))
        .execute(&chain.pool)
        .await
        .expect("the clear refused");
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    chain.replace_from(bound).await;
    watch.until(|state| state.window_error.is_some()).await;

    // A lagging poll fails its retry while the clear is refused; once it
    // is allowed, the next lagging poll withdraws the block before it sets
    // its target.
    chain.relay.pin_latest(Some(bound));
    let refused = watch
        .until(|state| state.target == Some(bound as i64))
        .await;
    sqlx::raw_sql(include_str!("sql/allow_final_clear.sql"))
        .execute(&chain.pool)
        .await
        .expect("the clear allowed");
    chain.relay.pin_latest(Some(bound - 1));
    let state = watch
        .until(|state| state.target == Some(bound as i64 - 1))
        .await;
    let reply = chain.final_read("alice").await;
    chain.relay.pin_latest(None);

    assert!(refused.final_block().is_some(), "{refused:?}");
    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), None);
    chain.stop(running).await;
}

/// A reorg below the stored final block, which a lagging `finalized` tag let
/// through, rolls back and clears it: the window after the rollback stores
/// the tag's block, and bob's bind on the new fork stays withheld. Break:
/// keep the final block through the rollback (`roll_back_chain.sql`), and
/// bob's bind reads as final under the old block.
#[tokio::test]
async fn a_rollback_below_the_final_block_clears_it() {
    const CHAIN_ID: u64 = ChainId::IndexerLoopARollbackBelowTheFinalBlockClearsIt.id();
    let mut chain = Chain::start_with_epoch(CHAIN_ID, EPOCH).await;
    let bob = chain.accounts()[1];
    let running = chain.run(IndexerConfig {
        finality: Finality::Finalized,
        ..chain.config(0)
    });
    chain.mine(1).await;
    let kept = chain.head().await;
    chain.wait_for_catch_up(kept, kept).await;
    // One window over the next 3 * EPOCH blocks: its end is kept, and the
    // final block lands EPOCH above `kept`, the newest kept block at or below
    // it, room for the blocks bob's bind takes.
    chain.mine(3 * EPOCH).await;
    let head = chain.head().await;
    // Caught up to the head, no poll still holds a window it read the honest
    // tag for, which the rollback below would fill with bob's bind.
    chain.wait_for_catch_up(head, head).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let stored = watch
        .until(|state| state.final_block().is_some_and(|block| block > kept))
        .await
        .final_block()
        .expect("a final block");

    chain.relay.pin_tagged(Some(kept));
    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(head - kept))
        .await
        .expect("the rollback to the kept block");
    let replaced = chain.bind("bob", bob).await;
    assert!(
        replaced <= stored,
        "bob's bind at {replaced}, final {stored}"
    );
    chain.mine(head - kept).await;
    let state = watch
        .until(|state| {
            state.window_error.is_none()
                && state.position().cursor.is_some_and(|at| at > head)
        })
        .await;
    let reply = chain.final_read("bob").await;
    chain.relay.pin_tagged(None);

    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), Some(kept), "{state:?}");
    chain.stop(running).await;
}

/// A reorg a window of a catch-up finds, below the stored final block, ends
/// the poll: its final block was read on the replaced fork, and the next
/// poll stores the new fork's tag. Break: go on with the poll's windows, and
/// they store the old tag over bob's bind on the new fork, which `GREATEST`
/// then keeps against the lower tag.
#[tokio::test]
async fn a_rollback_inside_a_catch_up_ends_the_poll() {
    const CHAIN_ID: u64 = ChainId::IndexerLoopARollbackInsideACatchUpEndsThePoll.id();
    const WINDOWS: u64 = 20;
    let mut chain = Chain::start_with_epoch(CHAIN_ID, EPOCH).await;
    let bob = chain.accounts()[1];
    let running = chain.run(IndexerConfig {
        finality: Finality::Finalized,
        ..chain.config(0)
    });
    chain.mine(3 * EPOCH).await;
    let top = chain.head().await;
    chain.wait_for_catch_up(top, top).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let stored = watch
        .until(|state| state.final_block().is_some())
        .await
        .final_block()
        .expect("a final block");
    let kept = chain
        .writer
        .kept_blocks()
        .await
        .expect("the kept blocks")
        .iter()
        .map(|kept| u64::try_from(kept.block_number).expect("a block number"))
        .filter(|&block| block <= stored)
        .max()
        .expect("a kept block at or below the final block");

    // Polls behind every kept block store nothing while the tag is pinned
    // at the head; the catch-up past it then holds its first window, which
    // keeps a hash, until the reorg below the stored block has landed.
    chain.relay.pin_latest(Some(kept - 1));
    watch
        .until(|state| state.head == i64::try_from(kept - 1).ok())
        .await;
    chain.relay.hold_block(top + 5);
    chain.relay.pin_tagged(Some(top));
    chain.mine(WINDOWS).await;
    chain.relay.pin_latest(None);
    chain.relay.holding().await;

    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(top + WINDOWS - kept))
        .await
        .expect("the rollback to the kept block");
    let replaced = chain.bind("bob", bob).await;
    assert!(
        replaced <= top,
        "bob's bind at {replaced}, the old tag {top}"
    );
    chain.mine(top + WINDOWS - replaced).await;
    let head = chain.head().await;
    chain.relay.pin_tagged(Some(kept));
    chain.relay.release();
    let state = chain.wait_for_catch_up(head, head).await;
    let reply = chain.final_read("bob").await;
    chain.relay.pin_tagged(None);

    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    assert_eq!(state.final_block(), Some(kept), "{state:?}");
    chain.stop(running).await;
}

/// After a restart whose windows keep failing, a chain whose cursor stands
/// past its final block, on a block the chain still holds, keeps answering
/// final reads: its index holds every block through the final block.
#[tokio::test]
async fn a_restart_whose_windows_fail_answers_final_reads() {
    let mut chain = Chain::start_with_epoch(
        ChainId::IndexerLoopARestartWhoseWindowsFailAnswersFinalReads.id(),
        EPOCH,
    )
    .await;
    chain.index_and_restart().await;
    let running = chain.run_with_failing_windows().await;

    let reply = chain.final_read("alice").await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.answer().bindings[0].owner, chain.accounts()[0]);
    chain.stop(running).await;
}

/// The same restart with the cursor's block replaced while no indexer ran:
/// the chain stays withheld, since no window has compared the blocks it
/// holds with the chain's.
#[tokio::test]
async fn a_restart_on_a_replaced_cursor_block_withholds_the_chain() {
    let mut chain = Chain::start_with_epoch(
        ChainId::IndexerLoopARestartOnAReplacedCursorBlockWithholdsTheChain.id(),
        EPOCH,
    )
    .await;
    let cursor = chain.index_and_restart().await;
    let bobs = chain.block_hash(cursor).await;
    let provider = &chain.node.provider;
    provider
        .anvil_rollback(Some(3))
        .await
        .expect("the blocks from the cursor's go");
    provider
        .anvil_drop_all_transactions()
        .await
        .expect("bob's bind goes with them");
    provider
        .anvil_mine(Some(3), None)
        .await
        .expect("empty blocks in their place");
    assert_ne!(chain.block_hash(cursor).await, bobs);
    let running = chain.run_with_failing_windows().await;

    let reply = chain.final_read("alice").await;
    assert_eq!(reply.refusal().1, ErrorCode::HandleNotFinal);
    chain.stop(running).await;
}

/// A session holding the rollups, as a clear of them does until it commits:
/// the next window that folds a bind waits on it, open. Held through the
/// clear's lock rather than a rollup row, which another suite's start can
/// clear meanwhile. Named by its chain: every suite's hold takes the same
/// lock, and a wait on another suite's says nothing of this one.
struct Hold {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    session: String,
}

impl Hold {
    /// The rollups, held for the indexer of `chain`.
    async fn of_rollups(chain: &Chain) -> Self {
        let session = format!(
            "hold of the rollups for chain {}",
            chain.writer.store().chain_id()
        );
        let holding = chain.pool.named(&session).await;
        let mut tx = holding.begin().await.expect("a transaction");
        sqlx::query(sql::STATS_CLEAR_LOCK)
            .execute(&mut *tx)
            .await
            .expect("the rollups are held");
        Self { tx, session }
    }

    /// Return once the indexer of chain `chain_id` waits on the hold.
    async fn waited_on(&self, chain: &Chain, chain_id: u64) {
        chain
            .pool
            .waits_on(&Chain::indexer_session(chain_id), &self.session)
            .await;
    }

    /// Let the waiting window go on.
    async fn end(self) {
        self.tx.rollback().await.expect("the hold ends");
    }
}

/// Each of `times` comes at least most of `interval` after the one before:
/// the loop waited between the calls rather than making them back to back.
fn spaced(times: &[Instant], interval: Duration) {
    for pair in times.windows(2) {
        let gap = pair[1] - pair[0];
        assert!(
            gap >= interval * 9 / 10,
            "{gap:?} between calls, interval {interval:?}"
        );
    }
}

/// An idle chain costs one head read per poll interval and no `eth_getLogs`:
/// a poll whose head has not passed the cursor's confirmation depth asks for
/// no logs.
#[tokio::test]
async fn an_idle_chain_is_polled_once_an_interval_without_logs() {
    let chain = Chain::start(
        ChainId::IndexerLoopAnIdleChainIsPolledOnceAnIntervalWithoutLogs.id(),
    )
    .await;
    let interval = Duration::from_millis(200);
    let running = chain.run(IndexerConfig {
        poll_interval: interval,
        ..chain.config(1)
    });
    chain.wait_for_index(chain.head().await - 1).await;

    let (heads, logs) = (
        chain.relay.count("eth_getBlockByNumber"),
        chain.relay.count("eth_getLogs"),
    );
    let polls = 5;
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", heads + polls),
    )
    .await
    .expect("the loop kept polling");
    spaced(
        &chain.relay.times("eth_getBlockByNumber")[heads..heads + polls],
        interval,
    );
    assert_eq!(
        chain.relay.count("eth_getLogs"),
        logs,
        "an idle poll asked for logs"
    );
    assert!(
        chain.relay.sockets().is_empty(),
        "a loop that only polls subscribed"
    );
    chain.stop(running).await;
}

/// An endpoint that refuses every call is retried once a poll interval, not
/// in a tight loop.
#[tokio::test]
async fn a_refusing_endpoint_is_retried_once_an_interval() {
    let chain =
        Chain::start(ChainId::IndexerLoopARefusingEndpointIsRetriedOnceAnInterval.id())
            .await;
    let interval = Duration::from_millis(200);
    let running = chain.run(IndexerConfig {
        poll_interval: interval,
        ..chain.config(1)
    });
    chain.wait_for_index(chain.head().await - 1).await;

    chain.relay.refuse(true);
    let heads = chain.relay.count("eth_getBlockByNumber");
    let tries = 5;
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", heads + tries),
    )
    .await
    .expect("the loop kept retrying");
    spaced(
        &chain.relay.times("eth_getBlockByNumber")[heads..heads + tries],
        interval,
    );
    chain.relay.refuse(false);
    chain.stop(running).await;
}

/// An endpoint that takes calls but stops answering would hold the loop
/// forever; a call left unanswered for the loop's patience fails, the
/// failure is stored where a monitor looks, and once the endpoint answers
/// again the next session catches up from the cursor.
#[tokio::test]
async fn a_deaf_endpoint_is_left_and_the_next_session_catches_up() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopADeafEndpointIsLeftAndTheNextSessionCatchesUp.id(),
    )
    .await;
    // A block a second, as a live chain makes them, so the head stays
    // younger than the report while the endpoint is deaf. The report lives
    // past the longest gap a loaded runner leaves between two polls (7 s
    // seen with every test of this binary at once), or the read after the
    // catch-up meets an expired report and is refused as stale.
    chain
        .node
        .provider
        .anvil_set_interval_mining(1)
        .await
        .expect("interval mining");
    let running = chain.run(IndexerConfig {
        stale_after: Duration::from_secs(12),
        ..chain.config(2)
    });
    chain.wait_for_index(chain.head().await - 2).await;

    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    // The next poll asks for the head, and nothing answers. A head that
    // aged past `stale_after` on a loaded runner may store its own error
    // first; the wait passes over it to the deaf call's.
    chain.relay.deafen(true);
    let stored = watch
        .until(|state| {
            state
                .window_error
                .as_deref()
                .is_some_and(|error| error.contains("no answer within"))
        })
        .await
        .window_error
        .expect("the unanswered call failed and its error was stored");
    assert_eq!(stored.matches("no answer within").count(), 1, "{stored}");

    chain.relay.deafen(false);
    let holder = chain.accounts()[0];
    let bound = chain.bind("deafened_1", holder).await;
    chain.mine(3).await;
    chain.wait_to_answer(bound).await;

    assert_eq!(chain.resolve("deafened_1").await, Ok(holder));
    chain.stop(running).await;
}

/// An escrow log whose topic this build neither reads nor names as unread
/// fails its window: the error is stored where a monitor looks, and the
/// cursor stays before the log rather than skip a payment it cannot read.
#[tokio::test]
async fn an_unknown_escrow_topic_stops_the_index_before_it() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnUnknownEscrowTopicStopsTheIndexBeforeIt.id())
            .await;
    let holder = chain.accounts()[0];
    let bound = chain.bind("unknown_1", holder).await;
    // Past a window, so the bind commits before the window that fails.
    chain.mine(5).await;

    let logged = chain.log_unknown_topic(holder).await;
    chain.mine(3).await;

    let running = chain.run(chain.config(1));
    let stopped = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| state.window_error.is_some())
        .await;
    let cursor = stopped.position().cursor;
    let escrow = chain.libid.escrow.address();
    let error = stopped.window_error.expect("the failed window's error");
    assert!(
        error.contains(&format!(
            "unknown event topic {UNKNOWN_TOPIC} from the escrow {escrow} at block {logged}:"
        )),
        "{error}"
    );
    assert!(
        cursor.is_some_and(|cursor| bound <= cursor && cursor < logged),
        "cursor {cursor:?}, bound at {bound}, logged at {logged}"
    );
    assert_eq!(chain.resolve("unknown_1").await, Ok(holder));
    chain.stop(running).await;
}

/// A failed call's error names the URL it called, without its
/// `user:password@` but with the key in its path. The stored error and
/// `/v1/status` name the endpoint by its setting alone.
#[tokio::test]
async fn a_failed_window_names_an_endpoint_with_userinfo_by_its_setting() {
    let chain = Chain::start(
        ChainId::IndexerLoopAFailedWindowNamesAnEndpointWithUserinfoByItsSetting.id(),
    )
    .await;
    let rpc = "http://u:MARKER-A@127.0.0.1:1/v2/MARKER-B"
        .parse()
        .expect("an http URL");
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let running = chain.run_over(rpc, chain.config(1));
    let stored = watch
        .until(|state| state.window_error.is_some())
        .await
        .window_error
        .expect("the refused call's error was stored");
    assert!(stored.contains("<RPC_URL>"), "{stored}");
    assert!(!stored.contains("MARKER"), "{stored}");

    let status: Status = chain.pool.get("/v1/status").await.answer();
    let shown = status
        .chains
        .iter()
        .find(|c| c.chain_id == ChainId::IndexerLoopAFailedWindowNamesAnEndpointWithUserinfoByItsSetting.row())
        .and_then(|c| c.last_window_error.clone())
        .unwrap_or_else(|| panic!("the chain shows its error: {status:?}"));
    assert!(!shown.contains("MARKER"), "{shown}");
    chain.stop(running).await;
}

/// A node that still answers but stopped following its chain reports the
/// same head on every poll. Once that head is older than the report may
/// live, the loop stores why and renews the report no more, so the gateway
/// refuses the chain; a head that moves again brings the report back.
#[tokio::test]
async fn a_head_older_than_the_report_lets_the_report_expire() {
    let chain =
        Chain::start(ChainId::IndexerLoopAHeadOlderThanTheReportLetsTheReportExpire.id())
            .await;
    chain.mine(1).await;
    let running = chain.run(IndexerConfig {
        stale_after: Duration::from_secs(2),
        ..chain.config(1)
    });
    chain.wait_for_index(chain.head().await - 1).await;

    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let stalled = watch
        .until(|state| {
            state.window_error.as_deref().is_some_and(|error| {
                error.contains("not following its chain, or the chain makes no blocks")
            })
        })
        .await;
    assert_eq!(
        stalled
            .window_error
            .as_deref()
            .map(|e| e.matches("STALE_AFTER").count()),
        Some(1)
    );

    // Nothing renews the report now, so the clock alone runs it out; the
    // polls in between see the same head and change nothing in the row.
    let left = stalled
        .position()
        .valid_for
        .and_then(|left| left.to_std().ok())
        .unwrap_or_default();
    sleep(left + Duration::from_secs(2)).await;
    let expired = chain.writer.store().state().await.expect("the chain's row");
    assert!(
        expired
            .position()
            .valid_for
            .is_some_and(|left| left < TimeDelta::zero()),
        "{expired:?}"
    );
    assert_eq!(expired.window_error, stalled.window_error);

    chain.mine(1).await;
    watch
        .until(|state| {
            state.window_error.is_none()
                && state
                    .position()
                    .valid_for
                    .is_some_and(|left| left > TimeDelta::zero())
        })
        .await;
    chain.stop(running).await;
}

/// An indexer whose chain another instance took stops at its next window,
/// rather than retrying a chain that is no longer its to write.
#[tokio::test]
async fn an_indexer_whose_chain_was_taken_stops() {
    let chain =
        Chain::start(ChainId::IndexerLoopAnIndexerWhoseChainWasTakenStops.id()).await;
    let running = chain.run(chain.config(1));
    chain.wait_for_index(chain.head().await - 1).await;

    // Another instance takes the chain: this lease's session ends, and the
    // next holder's prepare names a new writer.
    let store = chain.writer.store();
    sqlx::query(include_str!("sql/end_writer_session.sql"))
        .bind(store.chain_id())
        .execute(&chain.pool)
        .await
        .expect("the lease's session ends");
    let mut lease = store.acquire_writer().await.expect("the next lease");
    store
        .prepare(&mut lease, &chain.libid.contracts())
        .await
        .expect("the next holder prepares");
    lease.release().await.expect("the lease goes back");
    chain.mine(2).await;

    let stopped = timeout(PATIENCE, running.task)
        .await
        .expect("the indexer stops")
        .expect("the indexer task");
    assert!(
        matches!(stopped, Err(Superseded { chain_id }) if chain_id == store.chain_id()),
        "{stopped:?}"
    );
}

/// A window whose commit fails in its stats fold, as a deadlock would abort
/// it, leaves nothing behind: the indexer retries it from the cursor, and
/// its rows count once.
#[tokio::test]
async fn a_window_aborted_in_its_fold_is_retried_and_counts_once() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAWindowAbortedInItsFoldIsRetriedAndCountsOnce.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let first = chain.bind("alice", alice).await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(first).await;

    // The rollups are held, so the next window's fold waits on them; the
    // wait is cancelled, which fails the window as a deadlock does.
    const HOLD: &str = "hold of the rollups";
    let holding = chain.pool.named(HOLD).await;
    let mut hold = holding.begin().await.expect("a transaction");
    sqlx::query(sql::STATS_CLEAR_LOCK)
        .execute(&mut *hold)
        .await
        .expect("the rollups are held");
    let second = chain.bind("bob", bob).await;
    let indexer = Chain::indexer_session(CHAIN_ID);
    chain.pool.waits_on(&indexer, HOLD).await;
    let cancelled: bool = sqlx::query_scalar(include_str!("sql/cancel_lock_wait.sql"))
        .bind(&indexer)
        .bind(HOLD)
        .fetch_one(&chain.pool)
        .await
        .expect("the window's wait is cancelled");
    assert!(cancelled, "the window waited on the rollups");
    hold.rollback().await.expect("the hold ends");
    chain.wait_for_index(second).await;

    let stats: Stats = chain.pool.get("/v1/stats").await.answer();
    let ours = stats
        .chains
        .into_iter()
        .find(|entry| entry.chain_id == CHAIN_ID as i64)
        .expect("the chain is listed");
    assert_eq!(ours.total.users, 2);
    assert_eq!(
        ours.total
            .links
            .iter()
            .map(|links| links.count)
            .sum::<i64>(),
        2,
        "each bind links once"
    );
    chain.stop(running).await;
}

/// A catch-up over several windows, the deployment's own config events in
/// its first, reads the protocol values once, after its last `eth_getLogs`:
/// a replay never asks an endpoint for state at blocks it may have pruned.
#[tokio::test]
async fn a_catch_up_reads_the_protocol_values_once_at_its_target() {
    let chain = Chain::start(
        ChainId::IndexerLoopACatchUpReadsTheProtocolValuesOnceAtItsTarget.id(),
    )
    .await;
    let head = chain.head().await;
    let running = chain.run(chain.config(0));
    chain.wait_for_index(head).await;

    let windows = chain.relay.times("eth_getLogs");
    assert!(windows.len() > 1, "the catch-up spans one window");
    let last_window = windows.last().copied().expect("a window");
    let reads: Vec<_> = chain
        .relay
        .times("eth_call")
        .into_iter()
        .filter(|at| *at > windows[0])
        .collect();
    assert!(!reads.is_empty(), "the protocol values were never read");
    assert!(
        reads.iter().all(|at| *at > last_window),
        "{} of {} reads came before the last window",
        reads.iter().filter(|at| **at < last_window).count(),
        reads.len()
    );
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert_eq!(state.protocol().map(|protocol| protocol.block), Some(head));
    chain.stop(running).await;
}

/// The indexer reads a window in one `eth_getLogs` per `max_log_addresses`
/// watched contracts: at two, a catch-up in a single window, before any
/// protocol values are known, asks once per two contracts. A limit of one
/// or of ten, wherever it comes from, asks a different number of times.
#[tokio::test]
async fn a_window_asks_once_per_max_log_addresses_contracts() {
    let chain =
        Chain::start(ChainId::IndexerLoopAWindowAsksOncePerMaxLogAddressesContracts.id())
            .await;
    let head = chain.head().await;
    let limit = NonZeroUsize::new(2).expect("two");
    let running = chain.run(IndexerConfig {
        max_block_range: head + 1,
        max_log_addresses: limit,
        ..chain.config(0)
    });
    chain.wait_for_index(head).await;

    let watched = chain.libid.contracts().watched().len();
    assert!(watched > limit.get(), "the watched set fits one filter");
    assert_eq!(
        chain.relay.count("eth_getLogs"),
        watched.div_ceil(limit.get())
    );
    chain.stop(running).await;
}

/// An endpoint whose `eth_getLogs` answers leave out `blockTimestamp` still
/// has every event indexed, at its block's time.
#[tokio::test]
async fn logs_without_block_times_take_their_blocks_time() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopLogsWithoutBlockTimesTakeTheirBlocksTime.id())
            .await;
    chain.relay.strip_block_times(true);
    let running = chain.run(chain.config(1));
    let holder = chain.accounts()[0];
    let bound = chain.bind("timeless_1", holder).await;
    chain.mine(2).await;
    chain.wait_for_index(bound).await;

    let history: HandleHistory = chain
        .pool
        .get_on(
            chain.writer.store().chain_id(),
            "/v1/history/handle/x/timeless_1",
        )
        .await
        .answer();
    let block = chain
        .node
        .provider
        .get_block_by_number(bound.into())
        .await
        .expect("the block")
        .expect("a mined block");
    let times: Vec<i64> = history
        .entries
        .iter()
        .map(|entry| entry.block_time)
        .collect();
    assert!(!times.is_empty());
    // One header per block that holds a watched log, the contracts'
    // deployments included.
    let filter = Filter::new()
        .address(chain.libid.contracts().watched())
        .from_block(0)
        .to_block(bound);
    let logged: BTreeSet<_> = chain
        .node
        .provider
        .get_logs(&filter)
        .await
        .expect("the logs")
        .into_iter()
        .filter_map(|log| log.block_hash)
        .collect();
    assert_eq!(chain.relay.count("eth_getBlockByHash"), logged.len());
    assert!(
        times
            .iter()
            .all(|time| *time == block.header.timestamp as i64),
        "{times:?} against {}",
        block.header.timestamp
    );
    chain.stop(running).await;
}

/// The finality suites' epoch: the node's `safe` block trails its head by
/// this many blocks, its `finalized` block by twice as many.
const EPOCH: u64 = 4;

/// The count rule commits a bind once it is `CONFIRMATIONS` deep, while the
/// node's finalized block still trails it, and calls that same block final.
#[tokio::test]
async fn the_count_rule_commits_and_calls_final_at_the_confirmation_depth() {
    let mut chain = Chain::start_with_epoch(
        ChainId::IndexerLoopTheCountRuleCommitsAndCallsFinalAtTheConfirmationDepth.id(),
        EPOCH,
    )
    .await;
    let running = chain.run(chain.config(1));
    let holder = chain.accounts()[0];

    let bound = chain.bind("countedbind", holder).await;
    chain.mine(1).await;
    let head = chain.head().await;
    let state = chain.wait_for_catch_up(head, head - 1).await;

    assert!(chain.tagged(BlockNumberOrTag::Finalized).await < bound);
    assert_eq!(state.position().target, Some(bound));
    assert_eq!(state.final_block(), Some(bound));
    assert_eq!(chain.resolve("countedbind").await, Ok(holder));
    chain.stop(running).await;
}

/// Under `finalized`, the loop still commits a bind once it is
/// `CONFIRMATIONS` deep, and the chain's final block stays at the node's
/// finalized block until the node finalizes the bind's.
#[tokio::test]
async fn the_finalized_rule_sets_the_final_block_and_commits_at_the_confirmation_depth() {
    let mut chain = Chain::start_with_epoch(ChainId::IndexerLoopTheFinalizedRuleSetsTheFinalBlockAndCommitsAtTheConfirmationDepth.id(), EPOCH).await;
    let running = chain.run(IndexerConfig {
        finality: Finality::Finalized,
        ..chain.config(1)
    });
    let holder = chain.accounts()[0];

    let bound = chain.bind("finalizedbind", holder).await;
    chain.mine(2).await;
    let (head, finalized) = (
        chain.head().await,
        chain.tagged(BlockNumberOrTag::Finalized).await,
    );
    assert!(finalized < bound, "the bind is not final yet");
    let state = chain.wait_for_catch_up(head, head - 1).await;
    assert_eq!(state.position().target, Some(head - 1));
    // The head and the tag are two reads: a poll can see the last block's
    // head with the tag before it, so wait for a poll that saw both.
    ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| state.final_block() == Some(finalized))
        .await;
    assert_eq!(chain.resolve("finalizedbind").await, Ok(holder));

    chain.mine(2 * EPOCH + 1).await;
    let finalized = chain.tagged(BlockNumberOrTag::Finalized).await;
    assert!(finalized >= bound, "the bind is final");
    ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| state.final_block() == Some(finalized))
        .await;
    chain.stop(running).await;
}

/// A node whose finalized block stops moving while its head keeps going:
/// once that block is older than `FINALITY_MAX_AGE`, the loop stores why and
/// renews the report no more, so the chain reads stale rather than caught up
/// at the frozen block. The head it records keeps moving.
#[tokio::test]
async fn a_tagged_block_older_than_its_limit_lets_the_report_expire() {
    // An epoch longer than the test: the finalized block stays at genesis.
    let chain = Chain::start_with_epoch(
        ChainId::IndexerLoopATaggedBlockOlderThanItsLimitLetsTheReportExpire.id(),
        1_000_000,
    )
    .await;
    chain
        .node
        .provider
        .anvil_set_interval_mining(1)
        .await
        .expect("interval mining");
    let stale_after = Duration::from_secs(4);
    let running = chain.run(IndexerConfig {
        finality: Finality::Finalized,
        finality_max_age: Duration::from_secs(2),
        reorg_depth: 0,
        stale_after,
        ..chain.config(1)
    });

    let stalled = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| {
            state
                .window_error
                .as_deref()
                .is_some_and(|error| error.contains("older than FINALITY_MAX_AGE"))
        })
        .await;
    let head = chain.head().await;
    sleep(stale_after + Duration::from_secs(2)).await;

    assert!(chain.head().await > head, "the head kept moving");
    let expired = chain.writer.store().state().await.expect("the chain's row");
    assert!(
        expired
            .position()
            .valid_for
            .is_none_or(|left| left < TimeDelta::zero()),
        "{expired:?}"
    );
    assert_eq!(expired.window_error, stalled.window_error);
    assert!(
        expired
            .head
            .is_some_and(|recorded| recorded > i64::try_from(head).unwrap()),
        "the recorded head moved past {head}: {expired:?}"
    );
    chain.stop(running).await;
}

/// A renewal time no test reaches: what a poll follows here is a log.
const UNREACHED: Duration = Duration::from_secs(3600);

/// A log wakes a waiting loop, which polls every interval until the log's
/// block has its confirmations and is indexed, and then waits again.
#[tokio::test]
async fn a_log_polls_until_its_event_is_indexed() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopALogPollsUntilItsEventIsIndexed.id()).await;
    let alice = chain.accounts()[0];
    let running = chain
        .run_until_waiting(chain.subscribing(2, UNREACHED))
        .await;

    let polls = chain.relay.count("eth_getBlockByNumber");
    let bound = chain.bind("alice", alice).await;
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 3),
    )
    .await
    .expect("the log woke the loop");
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert!(state.position().cursor.is_some_and(|cursor| cursor < bound));

    chain.mine(2).await;
    let confirmed = Instant::now();
    chain.wait_for_index(bound).await;
    let took = confirmed.elapsed();
    assert!(took < Duration::from_secs(5), "indexed after {took:?}");
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    chain.waiting(0).await;
    chain.stop(running).await;
}

/// An event neither subscription told of, the one before the renewal or the
/// one after it, is indexed by the poll that follows a renewal.
#[tokio::test]
async fn an_event_no_subscription_told_is_indexed_at_the_renewal() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnEventNoSubscriptionToldIsIndexedAtTheRenewal.id(),
    )
    .await;
    let alice = chain.accounts()[0];
    let running = chain
        .run_until_waiting(chain.subscribing(0, Duration::from_secs(3)))
        .await;

    chain.relay.silence(true);
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    assert!(chain.relay.subscriptions().len() >= 2);
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    chain.stop(running).await;
}

/// The logs that come while a poll runs are taken up after it.
#[tokio::test]
async fn an_event_during_a_poll_is_indexed() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnEventDuringAPollIsIndexed.id()).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;

    chain.relay.hold_logs_of(chain.head().await + 1);
    chain.bind("alice", alice).await;
    timeout(PATIENCE, chain.relay.holding())
        .await
        .expect("the poll for alice's bind is held");
    let bound = chain.bind("bob", bob).await;
    chain.relay.release();
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    assert_eq!(chain.resolve("bob").await, Ok(bob));
    chain.stop(running).await;
}

/// An endpoint that refuses the WebSocket is polled every interval, asked
/// again at each renewal, and subscribed to once it serves one.
#[tokio::test]
async fn an_endpoint_without_subscriptions_is_polled_every_interval() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnEndpointWithoutSubscriptionsIsPolledEveryInterval.id(),
    )
    .await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    chain.relay.refuse_sockets(true);
    let config = chain.subscribing(0, Duration::from_secs(1));
    let interval = config.poll_interval;
    let running = chain.run(config);
    timeout(PATIENCE, chain.relay.socket_asked(1))
        .await
        .expect("the indexer asked for a WebSocket");
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;

    let polls = chain.relay.count("eth_getBlockByNumber");
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 5),
    )
    .await
    .expect("the loop polls without a subscription");
    spaced(
        &chain.relay.times("eth_getBlockByNumber")[polls..polls + 5],
        interval,
    );
    timeout(PATIENCE, chain.relay.socket_asked(3))
        .await
        .expect("each renewal asks again");
    assert!(chain.relay.subscriptions().is_empty());

    chain.relay.refuse_sockets(false);
    timeout(PATIENCE, chain.relay.subscribed(1))
        .await
        .expect("the indexer subscribed");
    let bound = chain.bind("bob", bob).await;
    chain.wait_for_index(bound).await;
    chain.stop(running).await;
}

/// A WebSocket left unanswered is given up at the call limit, and the loop
/// polls every interval meanwhile.
#[tokio::test]
async fn an_unanswered_socket_holds_up_no_poll() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnUnansweredSocketHoldsUpNoPoll.id()).await;
    let alice = chain.accounts()[0];
    chain.relay.hold_sockets(true);
    // Half of it is the call limit.
    let stale_after = Duration::from_secs(60);
    let running = chain.run(IndexerConfig {
        stale_after,
        ..chain.subscribing(0, Duration::from_secs(1))
    });
    timeout(PATIENCE, chain.relay.socket_asked(1))
        .await
        .expect("the indexer asked for a WebSocket");
    let asked = Instant::now();
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    let took = asked.elapsed();
    assert!(took < stale_after / 2, "indexed after {took:?}");
    assert_eq!(chain.relay.sockets().len(), 1, "one opening at a time");

    chain.relay.hold_sockets(false);
    timeout(PATIENCE, chain.relay.subscribed(1))
        .await
        .expect("the indexer subscribed");
    chain.stop(running).await;
}

/// A subscription whose connection ends is opened again without waiting for
/// the renewal, and tells of the next event.
#[tokio::test]
async fn an_ended_subscription_is_opened_again() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnEndedSubscriptionIsOpenedAgain.id()).await;
    let alice = chain.accounts()[0];
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;

    chain.relay.close_sockets();
    timeout(PATIENCE, chain.relay.subscribed(2))
        .await
        .expect("the indexer subscribed again");
    chain.waiting(0).await;
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    chain.stop(running).await;
}

/// A push that is no log ends its subscription as a lost connection does.
#[tokio::test]
async fn an_unreadable_push_opens_another_subscription() {
    let chain =
        Chain::start(ChainId::IndexerLoopAnUnreadablePushOpensAnotherSubscription.id())
            .await;
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;

    chain.relay.push_unreadable();
    timeout(PATIENCE, chain.relay.subscribed(2))
        .await
        .expect("the indexer subscribed again");
    chain.stop(running).await;
}

/// A log naming a block the chain does not reach is polled for one renewal
/// time; after it each renewal polls once.
#[tokio::test]
async fn a_log_far_ahead_ends_its_polls_after_a_renewal_time() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopALogFarAheadEndsItsPollsAfterARenewalTime.id())
            .await;
    let alice = chain.accounts()[0];
    let bound = chain.bind("alice", alice).await;
    let renewal = Duration::from_secs(3);
    let running = chain.run_until_waiting(chain.subscribing(0, renewal)).await;

    let mut log = chain.registry_log(bound).await;
    log.block_number = Some(bound + 1_000_000);
    let polls = chain.relay.count("eth_getBlockByNumber");
    chain.relay.push(log);
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 5),
    )
    .await
    .expect("the log woke the loop");
    // Past the time it is polled for, a second holds ten poll intervals and
    // at most one renewal.
    sleep(renewal + Duration::from_secs(1)).await;
    let polls = chain.relay.count("eth_getBlockByNumber");
    sleep(Duration::from_secs(1)).await;
    let polled = chain.relay.count("eth_getBlockByNumber") - polls;
    assert!(polled <= 2, "{polled} polls in a second");
    chain.stop(running).await;
}

/// The block a log named before a renewal is polled for after it, though
/// the new subscription does not tell of it again.
#[tokio::test]
async fn an_awaited_block_outlives_a_renewal() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnAwaitedBlockOutlivesARenewal.id()).await;
    let alice = chain.accounts()[0];
    let renewal = Duration::from_secs(5);
    let running = chain.run(chain.subscribing(2, renewal));
    timeout(PATIENCE, chain.relay.subscribed(2))
        .await
        .expect("the first renewal");
    sleep(renewal - Duration::from_secs(1)).await;
    let bound = chain.bind("alice", alice).await;
    timeout(PATIENCE, chain.relay.subscribed(3))
        .await
        .expect("the renewal after the log");
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert!(state.position().cursor.is_some_and(|cursor| cursor < bound));

    chain.mine(2).await;
    chain.wait_for_index(bound).await;
    assert_eq!(
        chain.relay.subscriptions().len(),
        3,
        "indexed at the next renewal alone"
    );
    chain.stop(running).await;
}

/// The first subscription tells nothing of an event before it: the blocks
/// through the head found once it stands are polled for.
#[tokio::test]
async fn an_event_before_the_first_subscription_is_indexed_once_confirmed() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnEventBeforeTheFirstSubscriptionIsIndexedOnceConfirmed.id(),
    )
    .await;
    let alice = chain.accounts()[0];
    chain.relay.hold_sockets(true);
    let running = chain.run(chain.subscribing(2, UNREACHED));
    timeout(PATIENCE, chain.relay.socket_asked(1))
        .await
        .expect("the indexer asked for a WebSocket");
    let bound = chain.bind("alice", alice).await;
    chain.relay.hold_sockets(false);
    timeout(PATIENCE, chain.relay.subscribed(1))
        .await
        .expect("the indexer subscribed");

    // Two polls later the one that follows the subscription has read the
    // head.
    let polls = chain.relay.count("eth_getBlockByNumber");
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 3),
    )
    .await
    .expect("the loop polls for the head it found");
    chain.mine(2).await;
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    chain.stop(running).await;
}

/// An endpoint that closes each connection as soon as it stands is asked for
/// the next one a poll interval later at the soonest.
#[tokio::test]
async fn a_connection_closed_at_once_is_opened_again_once_an_interval() {
    let chain = Chain::start(
        ChainId::IndexerLoopAConnectionClosedAtOnceIsOpenedAgainOnceAnInterval.id(),
    )
    .await;
    chain.relay.close_each_socket(true);
    let interval = chain.config(0).poll_interval;
    // A connection that closes before its answer is read counts as refused,
    // and the next one waits for the renewal.
    let config = chain.subscribing(0, 5 * interval);
    let running = chain.run(config);
    chain.wait_for_index(chain.head().await).await;
    let calls = chain.relay.count("eth_getBlockByNumber");
    let sockets = chain.relay.sockets().len();
    timeout(PATIENCE, chain.relay.socket_asked(sockets + 6))
        .await
        .expect("the indexer went on asking");
    spaced(&chain.relay.sockets(), interval);
    spaced(
        &chain.relay.times("eth_getBlockByNumber")[calls..],
        interval,
    );
    chain.stop(running).await;
}

/// A log its chain removed polls at once: the chain rolls back to the last
/// block it kept, and the next poll indexes the new fork.
#[tokio::test]
async fn a_removed_log_rolls_the_chain_back_at_once() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopARemovedLogRollsTheChainBackAtOnce.id()).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let TwoBinds {
        running, second, ..
    } = chain.two_binds(alice, bob).await;
    let mut log = chain.registry_log(second).await;

    chain.replace_from(second).await;
    chain.mine(1).await;
    log.removed = true;
    chain.relay.push(log);
    chain.wait_for_index(second + 1).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    assert_eq!(chain.resolve("bob").await, Err(StatusCode::NOT_FOUND));
    chain.stop(running).await;
}

/// The endpoint that is polled may learn of a reorg after the socket told of
/// it: the loop polls until the blocks are rolled back.
#[tokio::test]
async fn a_removed_log_is_polled_for_until_the_rollback() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopARemovedLogIsPolledForUntilTheRollback.id())
            .await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let TwoBinds {
        running, second, ..
    } = chain.two_binds(alice, bob).await;
    let mut log = chain.registry_log(second).await;

    chain.relay.silence(true);
    let polls = chain.relay.count("eth_getBlockByNumber");
    log.removed = true;
    chain.relay.push(log);
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 5),
    )
    .await
    .expect("the loop polls for the rollback");
    assert_eq!(chain.resolve("bob").await, Ok(bob));

    chain.replace_from(second).await;
    chain.mine(1).await;
    chain.wait_for_index(second + 1).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    assert_eq!(chain.resolve("bob").await, Err(StatusCode::NOT_FOUND));
    chain.waiting(0).await;
    chain.stop(running).await;
}

/// A log of the new fork in a block the index stood at is awaited through the
/// rollback, which the polled endpoint may allow before it holds that block.
#[tokio::test]
async fn a_log_of_a_replaced_block_is_awaited_through_the_rollback() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopALogOfAReplacedBlockIsAwaitedThroughTheRollback.id(),
    )
    .await;
    let (alice, bob, carol) = (
        chain.accounts()[0],
        chain.accounts()[1],
        chain.accounts()[2],
    );
    let TwoBinds {
        running,
        first,
        second,
    } = chain.two_binds(alice, bob).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;

    // The polled endpoint stands one block below the new fork's bind.
    chain.relay.pin_latest(Some(second - 1));
    chain.drop_from(first).await;
    chain.mine(1).await;
    // A bind takes as many blocks as bob's did after `first`.
    assert_eq!(chain.bind("carol", carol).await, second);
    watch
        .until(|state| state.position().cursor == Some(second - 1))
        .await;
    let polls = chain.relay.count("eth_getBlockByNumber");
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 10),
    )
    .await
    .expect("the loop polls for the new fork's block");

    chain.relay.pin_latest(None);
    chain.wait_for_index(second).await;
    assert_eq!(chain.resolve("alice").await, Err(StatusCode::NOT_FOUND));
    assert_eq!(chain.resolve("bob").await, Err(StatusCode::NOT_FOUND));
    assert_eq!(chain.resolve("carol").await, Ok(carol));
    chain.waiting(0).await;
    chain.stop(running).await;
}

/// The socket's endpoint may be ahead of the one that is polled when it
/// subscribes, and pushes no log of a block it already holds.
#[tokio::test]
async fn an_event_the_polled_endpoint_lacks_at_subscribing_is_indexed() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnEventThePolledEndpointLacksAtSubscribingIsIndexed.id(),
    )
    .await;
    let alice = chain.accounts()[0];
    let bound = chain.bind("alice", alice).await;
    chain.relay.pin_latest(Some(bound - 1));
    let running = chain.run(chain.subscribing(0, UNREACHED));
    timeout(PATIENCE, chain.relay.subscribed(1))
        .await
        .expect("the indexer subscribed");
    let polls = chain.relay.count("eth_getBlockByNumber");
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 5),
    )
    .await
    .expect("the loop polls for the socket's head");
    assert_eq!(chain.resolve("alice").await, Err(StatusCode::NOT_FOUND));

    chain.relay.pin_latest(None);
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    chain.waiting(0).await;
    chain.stop(running).await;
}

/// A process that dies with a window open leaves none of it, and the next
/// one indexes each event once.
#[tokio::test]
async fn a_process_killed_in_a_window_indexes_each_event_once() {
    const CHAIN_ID: u64 =
        ChainId::IndexerLoopAProcessKilledInAWindowIndexesEachEventOnce.id();
    let mut chain = Chain::start(CHAIN_ID).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;
    let before = chain.journaled().await;
    let first = chain.bind("alice", alice).await;
    chain.wait_for_index(first).await;
    let bind = chain.journaled().await - before;

    let hold = Hold::of_rollups(&chain).await;
    let second = chain.bind("bob", bob).await;
    hold.waited_on(&chain, CHAIN_ID).await;
    running.task.abort();
    assert!(running.task.await.is_err_and(|end| end.is_cancelled()));
    hold.end().await;

    chain.writer = chain
        .writer
        .store()
        .prepare(&mut chain.lease, &chain.libid.contracts())
        .await
        .expect("prepare");
    assert_eq!(chain.journaled().await, before + bind);
    let running = chain.run(chain.subscribing(0, UNREACHED));
    chain.wait_for_index(second).await;
    assert_eq!(chain.journaled().await, before + 2 * bind);
    assert_eq!(chain.resolve("bob").await, Ok(bob));
    chain.stop(running).await;
}

/// A question over more blocks than a reader lets an index trail moves the
/// target with the blocks: at no moment does the index read as behind.
#[tokio::test]
async fn a_question_over_many_blocks_never_reads_as_behind() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAQuestionOverManyBlocksNeverReadsAsBehind.id())
            .await;
    let alice = chain.accounts()[0];
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;

    chain.mine(600).await;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    let bound = chain.bind("alice", alice).await;
    timeout(PATIENCE, async {
        loop {
            let position = watch.next().await.position();
            assert_eq!(position.lag_blocks(), Some(0), "{position:?}");
            assert!(Lag::of(Some(position))
                .staleness(DEFAULT_MAX_LAG_BLOCKS)
                .is_none());
            if position.cursor.is_some_and(|cursor| cursor >= bound) {
                return;
            }
        }
    })
    .await
    .expect("the question reached the bind");
    chain.stop(running).await;
}

/// A question whose `eth_getLogs` fails leaves the target, the cursor and
/// the report of the one before it, which nothing renews from then on, and
/// its error shows; it is asked again every interval.
#[tokio::test]
async fn a_failed_question_leaves_the_target_and_its_report() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAFailedQuestionLeavesTheTargetAndItsReport.id())
            .await;
    let alice = chain.accounts()[0];
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;
    let before = chain
        .writer
        .store()
        .state()
        .await
        .expect("the chain's row")
        .position();

    let registry = *chain.libid.registry.address();
    chain.relay.refuse_logs_of(Some((registry, u64::MAX)));
    let bound = chain.bind("alice", alice).await;
    let failed = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| state.window_error.is_some())
        .await
        .position();
    assert_eq!(failed.target, before.target);
    assert_eq!(failed.cursor, before.cursor);
    assert_eq!(failed.reported_at, before.reported_at);

    chain.relay.refuse_logs_of(None);
    chain.wait_for_index(bound).await;
    chain.stop(running).await;
}

/// A loop that waits for a log renews its report without a call to the
/// endpoint.
#[tokio::test]
async fn a_waiting_loop_renews_its_report() {
    let chain = Chain::start(ChainId::IndexerLoopAWaitingLoopRenewsItsReport.id()).await;
    chain.mine(1).await;
    let stale_after = Duration::from_secs(6);
    let running = chain
        .run_until_waiting(IndexerConfig {
            stale_after,
            ..chain.subscribing(0, UNREACHED)
        })
        .await;

    let calls = chain.relay.count("eth_getBlockByNumber");
    let first = chain.writer.store().state().await.expect("the chain's row");
    let renewed = |state: &ChainState| state.reported_at > first.reported_at;
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    watch.until(renewed).await;
    sleep(stale_after).await;
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert!(
        state
            .position()
            .valid_for
            .is_some_and(|left| left > TimeDelta::zero()),
        "{state:?}"
    );
    assert_eq!(chain.relay.count("eth_getBlockByNumber"), calls);
    chain.stop(running).await;
}

/// A platform's new verifier is watched from the window that read it: the
/// subscription is renewed at once to name it.
#[tokio::test]
async fn a_new_verifier_is_subscribed_to_at_once() {
    let chain =
        Chain::start(ChainId::IndexerLoopANewVerifierIsSubscribedToAtOnce.id()).await;
    let running = chain
        .run_until_waiting(chain.subscribing(0, UNREACHED))
        .await;
    let verifier =
        Verifiers::deploy(&chain.node.provider, chain.node.accounts()[0], U256::ZERO)
            .await
            .x;
    let named = |addresses: &Vec<Address>| addresses.contains(&verifier);
    assert!(!chain.relay.subscriptions().iter().any(named));

    let subscriptions = chain.relay.subscriptions().len();
    chain.libid.set_verifier(KnownPlatform::X, verifier).await;
    timeout(PATIENCE, chain.relay.subscribed(subscriptions + 1))
        .await
        .expect("the indexer subscribed again");
    assert!(chain.relay.subscriptions().last().is_some_and(named));
    chain.stop(running).await;
}

/// An event whose log came after one subscription ended and before the next
/// one stood is indexed once confirmed, without a wait for the renewal.
#[tokio::test]
async fn an_event_between_two_subscriptions_is_indexed_once_confirmed() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnEventBetweenTwoSubscriptionsIsIndexedOnceConfirmed.id(),
    )
    .await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let running = chain
        .run_until_waiting(chain.subscribing(2, Duration::from_secs(8)))
        .await;

    // The next subscription is being opened while alice's poll is held.
    let subscriptions = chain.relay.subscriptions().len();
    chain.relay.hold_sockets(true);
    let sockets = chain.relay.sockets().len();
    timeout(PATIENCE, chain.relay.socket_asked(sockets + 1))
        .await
        .expect("the renewal asks for a WebSocket");
    let first = chain.bind("alice", alice).await;
    chain.relay.hold_logs_of(first);
    chain.mine(2).await;
    timeout(PATIENCE, chain.relay.holding())
        .await
        .expect("the poll for alice's bind is held");

    chain.relay.close_sockets();
    let bound = chain.bind("bob", bob).await;
    chain.relay.hold_sockets(false);
    timeout(PATIENCE, chain.relay.subscribed(subscriptions + 1))
        .await
        .expect("the indexer subscribed again");
    let polls = chain.relay.count("eth_getBlockByNumber");
    chain.relay.release();
    timeout(
        PATIENCE,
        chain.relay.called("eth_getBlockByNumber", polls + 3),
    )
    .await
    .expect("the loop polls for the head it found");
    chain.mine(2).await;
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("bob").await, Ok(bob));
    assert_eq!(
        chain.relay.sockets().len(),
        sockets + 1,
        "indexed before the next renewal"
    );
    chain.stop(running).await;
}

/// A log an answer left out is indexed once a later question's answer holds
/// it, and every table then holds what a fresh index of the chain holds.
#[tokio::test]
async fn a_log_left_out_of_an_answer_is_indexed_by_a_later_question() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopALogLeftOutOfAnAnswerIsIndexedByALaterQuestion.id(),
    )
    .await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    let config = chain.keeping();
    let running = chain.run(config.clone());
    chain.wait_for_index(chain.head().await).await;

    let bound = chain.bind_omitted("alice", alice).await;
    let after = chain.bind("bob", bob).await;
    chain.wait_for_index(after).await;
    assert_eq!(chain.resolve("alice").await, Err(StatusCode::NOT_FOUND));
    assert_eq!(chain.resolve("bob").await, Ok(bob));

    chain.relay.omit_logs_of(None);
    chain.mine(1).await;
    let head = chain.head().await;
    timeout(PATIENCE, async {
        while chain.resolve("alice").await != Ok(alice) {
            sleep(chain.config(0).poll_interval).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("alice's bind at {bound} is indexed"));
    chain.wait_for_index(head).await;
    assert_eq!(chain.resolve("bob").await, Ok(bob));

    chain.restart(running).await;
    let mut reader = chain.pool.acquire().await.expect("a connection");
    let tables: Vec<String> =
        sqlx::query_scalar(include_str!("sql/undo_recorded_tables.sql"))
            .fetch_all(&mut *reader)
            .await
            .expect("the tables the index writes");
    assert!(!tables.is_empty());
    let id = chain.writer.store().chain_id();
    for table in &tables {
        let snapshot = include_str!("sql/undo_snapshot.sql")
            .replace("{table}", table)
            .replace("{chain}", &id.to_string());
        sqlx::raw_sql(&snapshot)
            .execute(&mut *reader)
            .await
            .expect("the rows before");
    }
    chain.writer.store().forget().await;
    chain.writer = chain
        .writer
        .store()
        .prepare(&mut chain.lease, &chain.libid.contracts())
        .await
        .expect("prepare");
    let running = chain.run(config);
    chain.wait_for_index(head).await;
    for table in &tables {
        let differing: i64 = sqlx::query_scalar(
            &include_str!("sql/undo_differing.sql").replace("{table}", table),
        )
        .bind(id)
        .fetch_one(&mut *reader)
        .await
        .expect("the rows compared");
        assert_eq!(differing, 0, "names.{table}");
    }
    chain.stop(running).await;
}

/// An answer that lacks an indexed event takes nothing from the index.
#[tokio::test]
async fn an_answer_without_an_indexed_event_changes_nothing() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopAnAnswerWithoutAnIndexedEventChangesNothing.id(),
    )
    .await;
    let alice = chain.accounts()[0];
    let registry = *chain.libid.registry.address();
    let running = chain.run(chain.keeping());
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    let journaled = chain.journaled().await;

    chain.relay.omit_logs_of(Some((registry, bound..=bound)));
    chain.follow_asking_again_for(bound).await;
    assert_eq!(chain.journaled().await, journaled);
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    chain.stop(running).await;
}

/// Each question holds at most `max_block_range` blocks, every block is
/// asked for, and the question that reaches the target fills its range with
/// indexed blocks, from past a kept one.
#[tokio::test]
async fn a_window_at_the_target_asks_for_as_many_blocks_as_it_may() {
    let chain = Chain::start(
        ChainId::IndexerLoopAWindowAtTheTargetAsksForAsManyBlocksAsItMay.id(),
    )
    .await;
    let registry = *chain.libid.registry.address();
    let config = IndexerConfig {
        max_block_range: 5,
        ..chain.keeping()
    };
    let most = config.max_block_range;
    let first = chain.head().await;
    let running = chain.run(config);
    chain.wait_for_index(first).await;
    for _ in 0..8 {
        chain.mine(1).await;
        chain.wait_for_index(chain.head().await).await;
    }
    chain.mine(most + 2).await;
    let head = chain.head().await;
    chain.wait_for_index(head).await;

    let ranges = chain.relay.logs_ranges(registry);
    for range in &ranges {
        assert!(range.end() - range.start() < most, "{range:?}");
    }
    for block in 0..=head {
        assert!(
            ranges.iter().any(|range| range.contains(&block)),
            "block {block} of {ranges:?}"
        );
    }
    // The blocks mined one at a time are each a kept one.
    let followed = first + 8;
    assert!(
        ranges.contains(&(followed + 1 - most..=followed)),
        "{ranges:?}"
    );
    chain.stop(running).await;
}

/// What an answer left out is still found by the process after a failed
/// question and a restart.
#[tokio::test]
async fn a_log_left_out_is_indexed_after_an_error_and_a_restart() {
    let mut chain = Chain::start(
        ChainId::IndexerLoopALogLeftOutIsIndexedAfterAnErrorAndARestart.id(),
    )
    .await;
    let alice = chain.accounts()[0];
    let registry = *chain.libid.registry.address();
    let config = chain.keeping();
    let running = chain.run(config.clone());
    chain.wait_for_index(chain.head().await).await;
    let bound = chain.bind_omitted("alice", alice).await;
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("alice").await, Err(StatusCode::NOT_FOUND));

    chain.relay.refuse_logs_of(Some((registry, u64::MAX)));
    let mut watch = ChainWatch::new(&chain.pool, chain.writer.store()).await;
    chain.mine(1).await;
    watch.until(|state| state.window_error.is_some()).await;
    chain.restart(running).await;
    chain.relay.refuse_logs_of(None);
    chain.relay.omit_logs_of(None);

    let running = chain.run(config);
    timeout(PATIENCE, async {
        while chain.resolve("alice").await != Ok(alice) {
            sleep(chain.config(0).poll_interval).await;
        }
    })
    .await
    .expect("alice's bind is indexed");
    chain.stop(running).await;
}

/// An added splitter's logs, which the journal lacks until its backfill is
/// listed, roll nothing back.
#[tokio::test]
async fn an_unlisted_splitter_s_logs_roll_nothing_back() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopAnUnlistedSplitterSLogsRollNothingBack.id())
            .await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    chain.bind("alice", alice).await;
    chain.libid.replace_splitter().await;
    let config = chain.keeping();
    let running = chain.run(IndexerConfig {
        contracts: chain.libid.contracts_before_the_splitter(),
        ..config.clone()
    });
    chain.wait_for_index(chain.head().await).await;
    let bound = chain.bind_referred("bob", bob, "alice").await;
    chain.wait_for_index(bound).await;
    chain.restart(running).await;
    assert_eq!(chain.writer.added_splitters().len(), 1);
    let unlisted = chain.journaled().await;

    let added = *chain.libid.splitter.address();
    chain.relay.slow_logs_of(Some((added, bound)));
    let running = chain.run(config);
    timeout(PATIENCE, chain.relay.slowed(added))
        .await
        .expect("the backfill waits");
    chain.follow_asking_again_for(bound).await;
    assert_eq!(chain.journaled().await, unlisted);

    chain.relay.slow_logs_of(None);
    timeout(PATIENCE, async {
        while chain.journaled().await == unlisted {
            sleep(chain.config(0).poll_interval).await;
        }
    })
    .await
    .expect("the backfill is listed");
    chain.follow_asking_again_for(bound).await;
    chain.stop(running).await;
}

/// What a splitter's address logged before the splitter's start is no event
/// the journal lacks.
#[tokio::test]
async fn a_splitter_s_earlier_logs_roll_nothing_back() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopASplitterSEarlierLogsRollNothingBack.id()).await;
    let (alice, bob) = (chain.accounts()[0], chain.accounts()[1]);
    chain.bind("alice", alice).await;
    chain.libid.list_splitter_from(chain.head().await + 100);
    chain.writer.store().forget().await;
    chain.writer = chain
        .writer
        .store()
        .prepare(&mut chain.lease, &chain.libid.contracts())
        .await
        .expect("prepare");
    let running = chain.run(chain.keeping());
    chain.wait_for_index(chain.head().await).await;
    let bound = chain.bind_referred("bob", bob, "alice").await;
    chain.wait_for_index(bound).await;
    chain.follow_asking_again_for(bound).await;
    assert_eq!(chain.resolve("bob").await, Ok(bob));
    chain.stop(running).await;
}

/// A new verifier whose event an answer left out is read once a later
/// question's answer holds it.
#[tokio::test]
async fn a_protocol_event_left_out_is_read_by_a_later_question() {
    let chain = Chain::start(
        ChainId::IndexerLoopAProtocolEventLeftOutIsReadByALaterQuestion.id(),
    )
    .await;
    let verifier =
        Verifiers::deploy(&chain.node.provider, chain.node.accounts()[0], U256::ZERO)
            .await
            .x;
    let running = chain.run(chain.keeping());
    let head = chain.head().await;
    chain.wait_for_index(head).await;

    chain
        .relay
        .omit_logs_of(Some((chain.libid.proof_verifier, head + 1..=u64::MAX)));
    let set = chain.libid.set_verifier(KnownPlatform::X, verifier).await;
    chain.wait_for_index(set).await;
    let reads = |state: &ChainState| {
        state
            .protocol()
            .is_some_and(|protocol| protocol.watched().contains(&verifier))
    };
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert!(!reads(&state));

    chain.relay.omit_logs_of(None);
    chain.mine(1).await;
    ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(reads)
        .await;
    chain.stop(running).await;
}

/// An escrow log of an unknown topic that an answer left out stops the index
/// before it once a later question's answer holds it.
#[tokio::test]
async fn an_unknown_escrow_topic_left_out_stops_the_index_later() {
    let chain = Chain::start(
        ChainId::IndexerLoopAnUnknownEscrowTopicLeftOutStopsTheIndexLater.id(),
    )
    .await;
    let escrow = *chain.libid.escrow.address();
    let running = chain.run(chain.keeping());
    let head = chain.head().await;
    chain.wait_for_index(head).await;

    chain
        .relay
        .omit_logs_of(Some((escrow, head + 1..=u64::MAX)));
    let logged = chain.log_unknown_topic(chain.accounts()[0]).await;
    chain.wait_for_index(logged).await;

    chain.relay.omit_logs_of(None);
    chain.mine(1).await;
    let stopped = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| state.window_error.is_some())
        .await;
    let error = stopped.window_error.as_deref().expect("the error");
    assert!(
        error.contains(&format!(
            "unknown event topic {UNKNOWN_TOPIC} from the escrow {escrow} at block {logged}:"
        )),
        "{error}"
    );
    let cursor = stopped.position().cursor;
    assert!(cursor.is_some_and(|cursor| cursor < logged), "{cursor:?}");
    chain.stop(running).await;
}

/// An endpoint that refuses the range with the indexed blocks still has its
/// new blocks indexed, in the same poll and with no window error.
#[tokio::test]
async fn a_refused_longer_range_leaves_the_new_blocks_read() {
    let mut chain =
        Chain::start(ChainId::IndexerLoopARefusedLongerRangeLeavesTheNewBlocksRead.id())
            .await;
    let alice = chain.accounts()[0];
    let registry = *chain.libid.registry.address();
    let running = chain.run(chain.keeping());
    chain.wait_for_index(chain.head().await).await;
    chain.mine(1).await;
    let head = chain.head().await;
    chain.wait_for_index(head).await;

    chain.relay.refuse_logs_from(Some(head));
    let asked = chain.relay.logs_ranges(registry).len();
    let bound = chain.bind("alice", alice).await;
    chain.wait_for_index(bound).await;
    assert_eq!(chain.resolve("alice").await, Ok(alice));
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert_eq!(state.window_error, None);
    let ranges = chain.relay.logs_ranges(registry).split_off(asked);
    assert!(
        ranges.iter().any(|range| *range.start() <= head),
        "a longer range was asked for: {ranges:?}"
    );
    chain.stop(running).await;
}

/// An endpoint that leaves the range with the indexed blocks unanswered is
/// not asked for the new blocks alone: one missed deadline ends the session.
#[tokio::test]
async fn an_unanswered_longer_range_is_asked_for_once() {
    let chain =
        Chain::start(ChainId::IndexerLoopAnUnansweredLongerRangeIsAskedForOnce.id())
            .await;
    let registry = *chain.libid.registry.address();
    let running = chain.run(IndexerConfig {
        stale_after: Duration::from_secs(12),
        ..chain.keeping()
    });
    chain.wait_for_index(chain.head().await).await;
    chain.mine(1).await;
    let indexed = chain.head().await;
    chain.wait_for_index(indexed).await;

    chain.relay.slow_logs_of(Some((registry, u64::MAX)));
    let asked = chain.relay.logs_ranges(registry).len();
    chain.mine(1).await;
    let failed = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| {
            state
                .window_error
                .as_deref()
                .is_some_and(|error| error.contains("no answer within"))
        })
        .await;
    assert!(
        failed
            .position()
            .valid_for
            .is_some_and(|left| left > TimeDelta::zero()),
        "the report outlives the unanswered call: {failed:?}"
    );
    // The next session may have asked already, for indexed blocks too.
    let ranges = chain.relay.logs_ranges(registry).split_off(asked);
    assert!(!ranges.is_empty());
    assert!(
        ranges.iter().all(|range| range.contains(&indexed)),
        "block {indexed} in each of {ranges:?}"
    );

    chain.relay.slow_logs_of(None);
    chain.stop(running).await;
}

/// A fee change that a read took in is no change when its block is asked for
/// again: the values stay served while every later read would fail.
#[tokio::test]
async fn a_change_already_read_is_not_read_again() {
    let chain =
        Chain::start(ChainId::IndexerLoopAChangeAlreadyReadIsNotReadAgain.id()).await;
    let running = chain.run(chain.keeping());
    chain.wait_for_index(chain.head().await).await;
    let fee = U256::from(3 * BIND_FEE);
    let changed = chain.libid.set_bind_fee(fee).await;
    let read = ChainWatch::new(&chain.pool, chain.writer.store())
        .await
        .until(|state| {
            state
                .protocol()
                .is_some_and(|protocol| protocol.block >= changed)
        })
        .await
        .protocol();
    assert_eq!(read.as_ref().and_then(|read| read.bind_fee), Some(fee));

    // Multicall3 gone: every read fails from here.
    chain
        .node
        .provider
        .anvil_set_code(MULTICALL3_ADDRESS, Bytes::new())
        .await
        .expect("the code is replaced");
    chain.follow_asking_again_for(changed).await;
    let state = chain.writer.store().state().await.expect("the chain's row");
    assert_eq!(state.protocol(), read);
    chain.stop(running).await;
}
