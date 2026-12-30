//! The indexing loop: read the head and commit the blocks it confirmed in
//! `eth_getLogs` windows, every poll interval, or, over a log subscription,
//! when an event comes and at every renewal.
//!
//! Each window commits through [`crate::db::Window`] — journal rows, projection
//! writes and the cursor together — so a crash replays a whole window instead
//! of resuming inside one, and the journal's conflict gates every write, so
//! the replay converges.

pub mod deadline;
pub mod finality;
pub mod head;
pub mod retry;
pub mod rpc;
mod wake;

use std::{
    future::Future,
    num::NonZeroUsize,
    ops::RangeInclusive,
    pin::{
        pin,
        Pin,
    },
    sync::{
        atomic::{
            AtomicBool,
            Ordering,
        },
        Mutex,
        MutexGuard,
        PoisonError,
    },
    time::Duration,
};

use alloy::{
    primitives::B256,
    providers::{
        Provider,
        RootProvider,
    },
    rpc::types::Log,
    transports::TransportError,
};
use anyhow::Context;
use futures_util::future::{
    Fuse,
    FusedFuture,
    FutureExt,
    Ready,
};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use self::{
    deadline::Unanswered,
    head::Head,
    wake::{
        LogWatch,
        Polled,
    },
};
pub use self::{
    finality::Finality,
    rpc::{
        RpcUrl,
        RpcUrlError,
        RpcUrlSetting,
    },
};
use crate::{
    chain::{
        Contracts,
        Splitter,
    },
    db::{
        BackfillError,
        ChainWriter,
        Superseded,
        WindowError,
    },
    events::{
        LogBlock,
        LogPosition,
        NamesEvent,
    },
    protocol::Protocol,
};

/// The loop's knobs, resolved by the CLI. The chain itself is carried by the
/// [`ChainWriter`] the [`Indexer`] is built over.
#[derive(Debug, Clone)]
pub struct IndexerConfig {
    /// The contracts to watch. The escrow's events share the registry's
    /// windows and cursor: it is deployed after the registry it names, so
    /// the registry's deployment block covers it.
    pub contracts: Contracts,
    /// Blocks behind the head this indexer stays. The loop never commits past
    /// `latest - confirmations`, so a reorg shallower than this cannot leave
    /// the read model holding events the canonical chain never emitted.
    pub confirmations: u64,
    /// The rule that sets the chain's final block: `CONFIRMATIONS` behind
    /// the head, and no further than the node's `safe` or `finalized`
    /// block under a tag.
    pub finality: Finality,
    /// How old the tagged block may be before a poll refuses it, as it
    /// refuses a head older than `stale_after`.
    pub finality_max_age: Duration,
    /// How far below the chain's final block a reorg may reach and still be
    /// rolled back: the block hashes and the undo kept there.
    pub reorg_depth: u64,
    /// The poll cycle, and the retry delay after a failure.
    pub poll_interval: Duration,
    /// Largest `eth_getLogs` window, sized to the RPC provider's limits.
    pub max_block_range: u64,
    /// Most contracts one `eth_getLogs` filter names, sized to the RPC
    /// provider's limits; a window over more is read with one call per this
    /// many.
    pub max_log_addresses: NonZeroUsize,
    /// Where a FRESH scan starts — used only when no cursor exists (a new
    /// database, or right after a re-index). When unset, the deployment block
    /// is detected by binary search over `eth_getCode` and cached.
    pub start_block: Option<u64>,
    /// How long readers may trust a report this loop makes. Set beside every
    /// target and renewed per committed chunk; a reader that finds it expired
    /// treats the index as stale. It has to cover a poll interval, a slow
    /// chunk and a missed cycle, which is why the CLI derives it from
    /// `poll_interval` when nothing sets it.
    pub stale_after: Duration,
    /// How often the subscription to the contracts' logs is renewed, with a
    /// poll after each renewal; a log polls every `poll_interval` until its
    /// block is indexed. Unset subscribes to nothing and polls every
    /// `poll_interval`.
    pub subscription_renewal: Option<Duration>,
}

impl IndexerConfig {
    /// What a catch-up under `head` works toward. The final block is the
    /// target, and at or below `tagged`, the block the finality rule's tag
    /// names, when it names one.
    fn goal(&self, head: u64, tagged: Option<u64>) -> Goal {
        let target = head.saturating_sub(self.confirmations);
        Goal {
            target,
            final_block: tagged.map_or(target, |tagged| target.min(tagged)),
        }
    }

    /// A client for `rpc` as this loop uses it, each call failing once
    /// unanswered for half of [`Self::stale_after`].
    pub fn provider(&self, rpc: &RpcUrl) -> RootProvider {
        rpc.provider(self.patience())
    }

    /// How long a call waits for an answer before it fails and the session
    /// ends: half the report's life, so a stuck endpoint is left and its
    /// error stored while the report still holds.
    fn patience(&self) -> Duration {
        self.stale_after / 2
    }

    /// The last block of the `eth_getLogs` window that starts at `from`, at
    /// most `through`.
    fn window_end(&self, from: u64, through: u64) -> u64 {
        from.saturating_add(self.max_block_range.max(1) - 1)
            .min(through)
    }

    /// Whether `window` keeps its last block's hash for the
    /// next cycles' comparison, and records its undo: every window that ends
    /// at the target, and those near or past the block `reorg_depth` below the
    /// final one, where the walk to a fork stops.
    fn keeps_hash(&self, window: &RangeInclusive<u64>, goal: Goal) -> bool {
        let (from, to) = (*window.start(), *window.end());
        let span = to - from + 1;
        to == goal.target
            || to.saturating_add(span)
                >= goal.final_block.saturating_sub(self.reorg_depth)
    }
}

/// The two blocks a catch-up works toward, from [`IndexerConfig::goal`].
#[derive(Clone, Copy)]
struct Goal {
    /// The newest block to commit: `confirmations` behind the head.
    target: u64,
    /// The newest final block.
    final_block: u64,
}

/// A fetched window, as [`Indexer::commit`] takes it.
struct FetchedWindow<'a> {
    /// Every watched log past the cursor through block `through`, in chain
    /// order.
    logs: &'a [Log],
    /// The window's last block, where its commit leaves the cursor.
    through: u64,
    /// The chain's newest final block.
    final_block: u64,
    /// The hash of block `through`, when the window keeps it.
    hash: Option<B256>,
    /// Whether the window records its last block as the target, reported
    /// from now.
    sets_target: bool,
    /// What the window writes of the stored protocol values.
    protocol: ProtocolWrite<'a>,
}

/// How a session's protocol values stand against the chain.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProtocolValues {
    /// A read took in every indexed change.
    Current,
    /// To be read at the next catch-up's target: every session starts here,
    /// so a value that changed while no session ran is read again.
    Unread,
    /// An indexed change is in no read yet: every window withdraws the
    /// stored values, so no client prices from a value the chain has moved
    /// past, and the next catch-up's target reads them again.
    Outdated,
}

/// How a window of the catch-up ended.
enum Fetched {
    /// Committed, with this many new events.
    Committed(usize),
    /// Not committed: a reorg found after its hash was read, or an event of
    /// an indexed block that the journal lacks, rolled the chain back to this
    /// block.
    RolledBack(u64),
}

/// What a window's `eth_getLogs` answered, each part in chain order.
struct FetchedLogs {
    /// The logs of the indexed blocks it asked for again.
    again: Vec<Log>,
    /// The logs of the window's own blocks, with their blocks' times.
    new: Vec<Log>,
}

/// What a comparison of the kept hashes with the chain found.
enum Fork {
    /// The newest kept block is still the chain's.
    Held,
    /// The head stands below the newest kept block, so that block went
    /// uncompared: the blocks from `unchecked` on may be another fork's, as
    /// a shorter fork's are. `unchecked` follows the newest kept block at or
    /// below the head, which matched, or is 0 when none stands there.
    Behind { unchecked: u64 },
    /// A reorg replaced kept blocks; the chain is rolled back to the newest
    /// one it still holds, this block.
    RolledBack(u64),
}

/// What a window writes of the stored protocol values.
enum ProtocolWrite<'a> {
    /// Nothing: the stored values still hold.
    Keep,
    /// The values read at the window's end.
    Read(&'a Protocol),
    /// None: a change was indexed that no read has taken in.
    Outdated,
}

/// One chain's indexer: the chain's writer, the RPC endpoint and the knobs
/// fused, so the loop's operations take only what actually varies between
/// calls.
pub struct Indexer {
    writer: ChainWriter,
    rpc: RpcUrl,
    config: IndexerConfig,
    /// A withdrawal of the final block from block 0 failed, by a stop for a
    /// replay or a poll whose head stands below every kept block: each poll
    /// tries again, as such a poll never reaches the stop.
    clear_pending: AtomicBool,
    /// The splitters the list added to the chain are listed beside its rows,
    /// their logs through the cursor taken in: no session backfills again.
    backfilled: AtomicBool,
    /// Why the last read of an added splitter's logs failed, while no read
    /// after it succeeded: each poll shows it as the window error.
    backfill_error: Mutex<Option<String>>,
    /// The added splitters' logs read so far, until they are listed: a
    /// session that ends resumes the reads where the last one stopped.
    backfill: Mutex<Option<Backfill>>,
}

impl Indexer {
    /// The indexer of `writer`'s chain over `rpc`.
    pub fn new(writer: ChainWriter, rpc: RpcUrl, config: IndexerConfig) -> Self {
        let none_added = writer.added_splitters().is_empty();
        Self {
            writer,
            rpc,
            config,
            clear_pending: AtomicBool::new(false),
            backfilled: AtomicBool::new(none_added),
            backfill_error: Mutex::new(None),
            backfill: Mutex::new(None),
        }
    }

    /// The `max_block_range` windows of each added splitter's logs from
    /// block `from`, or its own start when later, through `through`.
    fn added_windows(
        &self,
        from: u64,
        through: u64,
    ) -> Vec<(Splitter, RangeInclusive<u64>)> {
        let mut windows = Vec::new();
        for splitter in self.writer.added_splitters() {
            let mut from = splitter.from_block.max(from);
            while from <= through {
                let to = self.config.window_end(from, through);
                windows.push((*splitter, from..=to));
                from = to + 1;
            }
        }
        windows
    }

    /// Read the added splitters' windows `backfill` has not read, one at a
    /// time, each read again after a poll interval while it fails, keeping
    /// each on the indexer as it lands: a range of thousands of reads keeps
    /// what it read, across sessions too.
    async fn read_added(&self, provider: RootProvider, backfill: Backfill) {
        let Some(through) = backfill.through else {
            return;
        };
        // A resumed backfill already read, or one with no windows, lists at
        // the poll's start; its lag shown after that would outlive the listing.
        if backfill.is_read(self) {
            return;
        }
        while let Some(error) = self.behind(&provider, through).await {
            self.show_unread(through, error).await;
            sleep(self.config.poll_interval).await;
        }
        // The endpoint holds the cursor now: its lag is no longer shown.
        self.set_backfill_error(None);
        let windows = self.added_windows(backfill.deployed, through);
        for (splitter, blocks) in windows.into_iter().skip(backfill.windows_read) {
            loop {
                let read = self
                    .config
                    .contracts
                    .splitter_logs(&provider, &splitter, blocks.clone())
                    .await;
                match read {
                    Ok(read) => {
                        self.with_backfill(|backfill| backfill.add_window(read));
                        self.set_backfill_error(None);
                        break;
                    }
                    Err(error) => {
                        self.unread(&splitter, &blocks, error).await;
                        sleep(self.config.poll_interval).await;
                    }
                }
            }
        }
    }

    /// The added splitters' reads, locked.
    fn backfill(&self) -> MutexGuard<'_, Option<Backfill>> {
        self.backfill.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The added splitters' reads, once every window through their cursor
    /// is read.
    fn backfill_read(&self) -> Option<Backfill> {
        self.backfill()
            .as_ref()
            .filter(|backfill| backfill.is_read(self))
            .cloned()
    }

    /// Change the added splitters' reads in place, if any run.
    fn with_backfill(&self, change: impl FnOnce(&mut Backfill)) {
        if let Some(backfill) = self.backfill().as_mut() {
            change(backfill);
        }
    }

    /// Note a rollback to `block` for the added splitters' reads: the logs
    /// they read above it may be of the replaced blocks.
    fn rolled_back(&self, block: u64) {
        self.with_backfill(|backfill| {
            backfill.rolled_back =
                Some(backfill.rolled_back.map_or(block, |low| low.min(block)));
        });
    }

    /// Why the endpoint cannot answer the added splitters' logs through
    /// `through`: an endpoint whose head is below it answers the blocks it
    /// lacks with no logs, which would list the splitters without them.
    async fn behind(&self, provider: &RootProvider, through: u64) -> Option<String> {
        match Head::latest(provider).await {
            Ok(head) if head.number >= through => None,
            Ok(head) => Some(format!(
                "the endpoint's head {} is behind the cursor {through}",
                head.number
            )),
            Err(error) => Some(self.rpc.redact(&error)),
        }
    }

    /// Log and show why the added splitters' logs through `through` wait.
    async fn show_unread(&self, through: u64, error: String) {
        tracing::warn!(
            %error,
            through,
            "the added splitters' logs unread; reading them again"
        );
        self.writer.set_window_error(Some(&error)).await;
        self.set_backfill_error(Some(error));
    }

    /// Log and show a failed read of an added splitter's `blocks`.
    async fn unread(
        &self,
        splitter: &Splitter,
        blocks: &RangeInclusive<u64>,
        error: TransportError,
    ) {
        let error = self.rpc.redact(&error.into());
        tracing::warn!(
            %error,
            splitter = %splitter.address,
            from = blocks.start(),
            to = blocks.end(),
            "the added splitter's logs unread; reading them again"
        );
        self.writer.set_window_error(Some(&error)).await;
        self.set_backfill_error(Some(error));
    }

    fn backfill_error(&self) -> Option<String> {
        self.backfill_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_backfill_error(&self, error: Option<String>) {
        *self
            .backfill_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = error;
    }

    /// Whether a window journals `log`, once its topic is one the index
    /// reads. An added splitter's logs are journaled with the rest of its
    /// backfill, so a stop before it commits leaves none to list twice.
    fn journals(&self, log: &Log) -> bool {
        self.config.contracts.reads(log)
            && (self.backfilled.load(Ordering::Relaxed)
                || !self
                    .writer
                    .added_splitters()
                    .iter()
                    .any(|splitter| splitter.address == log.address()))
    }

    /// The events of `logs`, in their order, past the ones the index does
    /// not read.
    fn events(&self, logs: &[Log]) -> anyhow::Result<Vec<(NamesEvent, LogPosition)>> {
        let contracts = &self.config.contracts;
        let mut events = Vec::with_capacity(logs.len());
        for log in logs.iter().filter(|log| contracts.reads(log)) {
            match contracts.decode(log) {
                Ok(Some(event)) => events.push(event),
                Ok(None) => tracing::debug!(
                    emitter = %log.address(),
                    block = log.block_number,
                    "splitter event the index does not read; skipped"
                ),
                Err(e) => {
                    anyhow::bail!("undecodable log at block {:?}: {e}", log.block_number)
                }
            }
        }
        Ok(events)
    }

    /// Withdraw the final block when it stands at `from` or above; a
    /// failure is logged. One from block 0 that fails is left pending for
    /// the next poll.
    async fn withdraw_final(&self, from: u64) {
        let cleared = self.writer.clear_chain_final(from).await;
        if let Err(error) = &cleared {
            tracing::warn!(%error, from, "failed to withdraw the final block");
        }
        if from == 0 {
            self.clear_pending
                .store(cleared.is_err(), Ordering::Relaxed);
        }
    }

    /// Apply `window`'s logs and commit them with the cursor, the chain's final
    /// block and the stored protocol values. The final block lands with a
    /// cursor, and a write never lowers it: a steady poll's one window reaches
    /// the target, at or past it, so a final read never sees it ahead of the
    /// cursor; a catch-up of several windows is withheld until its last one
    /// commits. A rollback below it clears it, and the next window stores the
    /// node's value. An error leaves the cursor where it was. Returns how many
    /// events were NEW — replayed journal rows are skipped by the window and
    /// not counted, so the caller's log line stays honest.
    async fn commit(&self, window: FetchedWindow<'_>) -> anyhow::Result<usize> {
        let FetchedWindow {
            logs,
            through,
            final_block,
            hash,
            sets_target,
            protocol,
        } = window;
        let contracts = &self.config.contracts;
        let mut window = match hash {
            Some(_) => self.writer.begin_recorded(through).await?,
            None => self.writer.begin_window().await?,
        };
        let mut applied = 0usize;
        // A protocol contract's logs only say when to read the protocol
        // again, which the session did before this window.
        for log in logs.iter().filter(|log| self.journals(log)) {
            match contracts.decode(log) {
                Ok(Some((event, position))) => {
                    if window.apply(&event, &position).await? {
                        applied += 1;
                    }
                }
                Ok(None) => match contracts.unread(log) {
                    Some(event) => tracing::debug!(
                        emitter = %log.address(),
                        event,
                        block = log.block_number,
                        "event the index does not read; skipped"
                    ),
                    None if contracts.reads_every_topic(log.address()) => anyhow::bail!(
                        "unknown event topic {} from the escrow {} at block {}: \
                         run an indexer built against the escrow that logs it",
                        log.topic0()
                            .map_or("(none)".to_owned(), ToString::to_string),
                        log.address(),
                        log.block_label()
                    ),
                    // A topic this build does not read from the registry or
                    // the splitter: survivable, but not silent, since a new
                    // event type usually means the read model is due for a
                    // version bump.
                    None => tracing::warn!(
                        emitter = %log.address(),
                        topic0 = ?log.topic0(),
                        block = log.block_number,
                        "unknown event topic from a watched contract; skipped"
                    ),
                },
                Err(e) => {
                    anyhow::bail!("undecodable log at block {}: {e}", log.block_label())
                }
            }
        }
        match protocol {
            ProtocolWrite::Keep => {}
            ProtocolWrite::Read(protocol) => window.set_protocol(protocol).await?,
            ProtocolWrite::Outdated => window.clear_protocol().await?,
        }
        // Before the kept hashes are pruned, which keeps the newest at or
        // below it.
        window.set_final(final_block).await?;
        if let Some(hash) = hash {
            window
                .record_block(through, hash, self.config.reorg_depth)
                .await?;
        }
        if sets_target {
            window.set_target(through, self.config.stale_after).await?;
        }
        window.commit(through).await?;
        Ok(applied)
    }

    /// Run until cancelled, or until the chain is no longer this writer's.
    /// Never returns early on an RPC or database error: those end the
    /// session, which logs, sleeps one interval, and opens another that
    /// resumes from the cursor.
    pub async fn run(self, cancel: CancellationToken) -> Result<(), Superseded> {
        tracing::info!(
            contract = %self.config.contracts.registry,
            escrow = ?self.config.contracts.escrow,
            chain_id = self.writer.store().chain_id(),
            confirmations = self.config.confirmations,
            finality = %self.config.finality,
            "usernames indexer starting"
        );

        let mut watch = LogWatch::new(&self.writer, &self.rpc, &self.config);
        while !cancel.is_cancelled() {
            let session = Session::open(&self).follow(&mut watch, &cancel);
            if let Err(e) = session.await {
                if let Some(WindowError::Superseded(superseded)) = e.downcast_ref() {
                    return Err(*superseded);
                }
                let error = self.rpc.redact(&e);
                tracing::warn!(%error, "indexing stopped; resuming from the cursor");
                // Surfaced in /v1/status: a deterministic failure, an
                // undecodable log say, stalls the cursor rather than skip
                // the log, and a monitor has to see the stall.
                self.writer.set_window_error(Some(&error)).await;
                cancel
                    .run_until_cancelled(sleep(self.config.poll_interval))
                    .await;
            }
        }
        tracing::info!("usernames indexer shutting down");
        Ok(())
    }
}

/// An error and its causes as one line.
pub trait OneLine {
    /// Each cause once: a cause is left out when the line already ends with
    /// it as a whole part, as it does after an error that prints its cause
    /// in its own message and also returns it as its source.
    fn one_line(&self) -> String;
}

impl OneLine for anyhow::Error {
    fn one_line(&self) -> String {
        let mut line = String::new();
        for cause in self.chain() {
            let text = cause.to_string();
            if text.is_empty() || line == text || line.ends_with(&format!(": {text}")) {
                continue;
            }
            if !line.is_empty() {
                line.push_str(": ");
            }
            line.push_str(&text);
        }
        line
    }
}

/// The logs of the splitters the list added, read through the cursor the
/// first session that read them started at.
#[derive(Clone)]
struct Backfill {
    logs: Vec<Log>,
    /// The registry's deployment block, or the configured start block: no
    /// log the chain indexes lies before it.
    deployed: u64,
    /// The cursor the reads stop at; `None` reads nothing.
    through: Option<u64>,
    /// How many of the windows from `deployed` through `through` are read,
    /// in [`Indexer::added_windows`]'s order.
    windows_read: usize,
    /// The lowest block a rollback reached since the reads started.
    rolled_back: Option<u64>,
}

impl Backfill {
    /// Keep one more window's logs.
    fn add_window(&mut self, logs: Vec<Log>) {
        self.logs.extend(logs);
        self.windows_read += 1;
    }

    /// Whether every window through the cursor is read.
    fn is_read(&self, indexer: &Indexer) -> bool {
        self.through.is_none_or(|through| {
            self.windows_read >= indexer.added_windows(self.deployed, through).len()
        })
    }

    /// The block the read logs are kept through: the cursor they were read
    /// to, or the lowest block a rollback reached, when lower.
    fn kept_through(&self) -> Option<u64> {
        match (self.through, self.rolled_back) {
            (Some(through), Some(low)) => Some(through.min(low)),
            (through, _) => through,
        }
    }
}

/// The reads of the added splitters' logs, run while the session follows
/// the chain.
struct AddedReads<'a> {
    reads: Pin<Box<dyn FusedFuture<Output = ()> + Send + 'a>>,
}

impl<'a> AddedReads<'a> {
    /// The reads from the registry's deployment block through the cursor,
    /// resumed where an earlier session stopped, or none when every added
    /// splitter is listed.
    async fn start(indexer: &'a Indexer, provider: RootProvider) -> anyhow::Result<Self> {
        if indexer.backfilled.load(Ordering::Relaxed) {
            return Ok(Self {
                reads: Box::pin(Fuse::<Ready<()>>::terminated()),
            });
        }
        let kept = indexer.backfill().clone();
        let backfill = match kept {
            Some(backfill) => backfill,
            None => {
                let store = indexer.writer.store();
                let (deployed, through) = tokio::try_join!(
                    store.deploy_block(indexer.config.contracts.registry),
                    store.cursor()
                )
                .context("reading the deployment block and the cursor")?;
                let backfill = Backfill {
                    logs: Vec::new(),
                    // A chain started at a set block reads from it, as its
                    // windows do.
                    deployed: indexer.config.start_block.or(deployed).unwrap_or(0),
                    through,
                    windows_read: 0,
                    rolled_back: None,
                };
                *indexer.backfill() = Some(backfill.clone());
                backfill
            }
        };
        Ok(Self {
            reads: Box::pin(indexer.read_added(provider, backfill).fuse()),
        })
    }

    /// `work`'s output, the reads running beside it until they are done.
    async fn beside<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        while !self.reads.is_terminated() {
            tokio::select! {
                out = &mut work => return out,
                () = &mut self.reads => {}
            }
        }
        work.await
    }
}

/// One run of the loop over its own RPC client, from its first catch-up to
/// the cancellation or first error that ends it; the next session resumes
/// from the cursor.
struct Session<'a> {
    indexer: &'a Indexer,
    provider: RootProvider,
    /// The protocol values as last stored, whose contracts the windows watch
    /// beside the indexer's own.
    protocol: Option<Protocol>,
    /// How the stored protocol values stand against the chain.
    values: ProtocolValues,
    /// Whether this session has made sure the chain keeps a block hash to
    /// roll back to: see [`Session::anchor`].
    anchored: bool,
    /// Whether this session has stored the chain's final block, by a window,
    /// a poll with none, or [`Session::restore_final`].
    final_stored: bool,
}

impl<'a> Session<'a> {
    /// A session over `indexer`'s endpoint.
    fn open(indexer: &'a Indexer) -> Self {
        let provider = indexer.config.provider(&indexer.rpc);
        Self {
            indexer,
            provider,
            protocol: None,
            values: ProtocolValues::Unread,
            anchored: false,
            final_stored: false,
        }
    }

    /// Catch up now and again whenever `watch` says, until cancelled, while
    /// the logs of the splitters the list added are read beside it; they
    /// are listed at the start of the first poll that finds them read.
    async fn follow(
        mut self,
        watch: &mut LogWatch<'_>,
        cancel: &CancellationToken,
    ) -> anyhow::Result<()> {
        self.protocol = self
            .indexer
            .writer
            .store()
            .state()
            .await
            .context("reading the protocol values")?
            .protocol();
        let indexer = self.indexer;
        let mut reads = AddedReads::start(indexer, self.provider.clone()).await?;
        loop {
            // Listed before the poll's windows, which read the protocol
            // values the backfill withdrew.
            self.list_added().await?;
            let polled = reads.beside(self.catch_up(cancel)).await?;
            let watched = indexer
                .config
                .contracts
                .watched_with(self.protocol.as_ref());
            if !reads.beside(watch.wait(polled, &watched, cancel)).await {
                return Ok(());
            }
        }
    }

    /// List the splitters the list added to the indexed chain once the
    /// reads hold their logs through the cursor they started at: their logs
    /// from there, or from the lowest block a rollback reached since, through
    /// the cursor now are read here, and [`ChainWriter::backfill`] journals
    /// both and rebuilds the chain from its journal at that cursor in one
    /// transaction. A failed read of those few windows keeps none of them,
    /// and the next poll reads them all again. A failed commit ends the
    /// session, and the next one lists the kept reads again; nothing was
    /// committed.
    async fn list_added(&mut self) -> anyhow::Result<()> {
        let indexer = self.indexer;
        let Some(added) = indexer.backfill_read() else {
            return Ok(());
        };
        let writer = &indexer.writer;
        let cursor = writer
            .store()
            .cursor()
            .await
            .context("reading the cursor")?;
        // Logs above a rollback's block may be of the blocks it replaced.
        let kept_through = added.kept_through();
        let mut logs = added.logs;
        logs.retain(|log| {
            log.block_number
                .is_some_and(|block| kept_through.is_some_and(|kept| block <= kept))
        });
        if let Some(through) = cursor {
            if let Some(error) = indexer.behind(&self.provider, through).await {
                indexer.show_unread(through, error).await;
                return Ok(());
            }
            let from = kept_through.map_or(0, |kept| kept + 1);
            for (splitter, blocks) in
                indexer.added_windows(added.deployed.max(from), through)
            {
                let gap = indexer
                    .config
                    .contracts
                    .splitter_logs(&self.provider, &splitter, blocks.clone())
                    .await;
                match gap {
                    Ok(gap) => logs.extend(gap),
                    Err(error) => {
                        indexer.unread(&splitter, &blocks, error).await;
                        return Ok(());
                    }
                }
            }
        }
        // A rollback during this poll's reads leaves logs of blocks the
        // windows read again once the splitters are listed.
        logs.retain(|log| {
            log.block_number
                .is_some_and(|block| cursor.is_some_and(|cursor| block <= cursor))
        });
        logs.sort_by_key(|log| (log.block_number, log.log_index));
        let events = indexer.events(&logs)?;
        let withdrawn =
            writer
                .backfill(cursor, &events)
                .await
                .map_err(|error| match error {
                    // Bare, so `run` finds a lost lease and stops.
                    BackfillError::Window(error) => anyhow::Error::from(error),
                    error => anyhow::Error::from(error),
                })?;
        indexer.backfilled.store(true, Ordering::Relaxed);
        *indexer.backfill() = None;
        indexer.set_backfill_error(None);
        if let Some(cursor) = cursor.filter(|_| withdrawn) {
            self.values = ProtocolValues::Outdated;
            // Read again at once: the next window may be a block away.
            if let Some(protocol) = self.read_protocol(cursor).await {
                let mut window = writer.begin_window().await?;
                window.set_protocol(&protocol).await?;
                window.commit(cursor).await?;
                self.protocol = Some(protocol);
                self.values = ProtocolValues::Current;
            }
        }
        tracing::info!(
            splitters = ?writer.added_splitters(),
            events = events.len(),
            ?cursor,
            "the added referral splitters are listed, with their logs through the cursor"
        );
        Ok(())
    }

    /// Read the head, and the finality rule's tagged block, and commit every
    /// block `CONFIRMATIONS` deep past the cursor in `eth_getLogs` windows,
    /// each with the chain's final block. A target that has not passed the
    /// cursor costs no `eth_getLogs` call, and records the final block alone.
    /// The target is reported with the blocks when one window reaches it, so
    /// an index a poll behind never reads as behind, and before the windows
    /// of a longer catch-up.
    async fn catch_up(&mut self, cancel: &CancellationToken) -> anyhow::Result<Polled> {
        let indexer = self.indexer;
        let config = &indexer.config;
        if indexer.clear_pending.load(Ordering::Relaxed) {
            indexer.withdraw_final(0).await;
        }
        let (head, tagged, mut from) = tokio::try_join!(
            Head::latest(&self.provider),
            config.finality.tagged(&self.provider),
            self.next_block()
        )?;
        // Before the report below is renewed: a node that answers with a
        // head it stopped moving would keep the report fresh forever, and so
        // would a tag that stopped moving under a head that did not.
        let head = head.recent(config.stale_after)?;
        // Recorded before the tag is judged, so a tag that stopped moving
        // shows as a head that moves under a target that does not.
        indexer.writer.set_chain_head(head.number).await;
        let tagged = tagged
            .map(|tagged| config.finality.fresh(tagged, config.finality_max_age))
            .transpose()?;
        let goal = config.goal(head.number, tagged);
        let Goal {
            target,
            final_block,
        } = goal;
        // A node behind the cursor answers a final block below it that says
        // nothing of the blocks above: the anchor waits for one that has
        // caught up, as `fork` compares nothing above such a head.
        if !self.anchored && target >= from.saturating_sub(1) {
            if let Some(anchor) = self.anchor(&head, final_block).await? {
                from = anchor + 1;
            }
            self.anchored = true;
        }
        // Compared before the first window commits anything on top of the
        // newest kept block; a first window that keeps a hash compares right
        // after reading it instead, which a reorg between the two reads
        // cannot slip past.
        let first_keeps = from <= target
            && config.keeps_hash(&(from..=config.window_end(from, target)), goal);
        // A poll with no window stores the final block only over a cursor
        // whose newest kept hash the chain still holds: a head below it, a
        // lagging endpoint after a stop for a replay say, vouches for nothing.
        // A rollback ends the poll's fetching: its head and final block are
        // the replaced fork's, and a window storing that block would serve
        // the new fork's blocks below it as final. The poll still writes its
        // target, and as the window error the backfill read's, or none; the
        // next poll reads the head and the final block again.
        let mut vouched_cursor = true;
        let mut rolled_back = None;
        if !first_keeps {
            match self.fork(&head).await? {
                Fork::Held => {}
                Fork::Behind { unchecked } => {
                    vouched_cursor = false;
                    // A shorter fork may have replaced every block past the
                    // matched kept block, the final one among them: nothing
                    // vouches for a final block there. A failure is retried
                    // by the next such poll. A later poll restores it from a
                    // cursor the chain still holds, before its first window.
                    indexer.withdraw_final(unchecked).await;
                    self.final_stored = false;
                }
                Fork::RolledBack(to) => rolled_back = Some(to),
            }
        }
        // `head` is how far the chain has grown, `target` how far this loop
        // intends to get. A reader measuring staleness must use the second:
        // the cursor is never advanced past it. Where one window reaches it,
        // that window's commit records it.
        let one_window = from <= target && config.window_end(from, target) == target;
        let mut vouched = !one_window
            && indexer
                .writer
                .set_chain_target(target, config.stale_after)
                .await;

        let mut total = 0usize;
        if rolled_back.is_some() {
            // Nothing to store or fetch: the next poll reads head and tag
            // again.
        } else if from > target {
            // No window this poll: the cursor stands at the target or past
            // it, and so at the final block or past it. A chain with no
            // cursor yet starts past the target, and reads as final nowhere
            // until a window commits one.
            if vouched_cursor {
                indexer.writer.set_chain_final(final_block).await;
                self.final_stored = true;
            }
        } else if !self.final_stored {
            match self.restore_final(&head, final_block).await {
                Ok(stored) => self.final_stored = stored,
                Err(error) => {
                    tracing::warn!(%error, "the final block before the first window unchecked; the window stores it")
                }
            }
        }
        while rolled_back.is_none() && from <= target && !cancel.is_cancelled() {
            let to = config.window_end(from, target);
            // Renewed before the fetch as well as after the commit: the fetch
            // is the slow part, and a report expiring during it would refuse
            // a loop that is busy catching up.
            if vouched {
                indexer.writer.touch_chain_target(config.stale_after).await;
            }
            let window = from..=to;
            let hash = config.keeps_hash(&window, goal).then_some(&head);
            match self.commit_fetched(window, goal, hash, one_window).await? {
                Fetched::Committed(events) => {
                    total += events;
                    from = to + 1;
                    self.final_stored = true;
                    vouched |= one_window;
                }
                Fetched::RolledBack(to) => {
                    rolled_back = Some(to);
                    if one_window {
                        indexer
                            .writer
                            .set_chain_target(target, config.stale_after)
                            .await;
                    }
                }
            }
        }
        // A backfill read refused since its last success stays shown.
        indexer
            .writer
            .set_window_error(indexer.backfill_error().as_deref())
            .await;
        if total > 0 {
            tracing::info!(events = total, through_block = from - 1, "indexed");
        }
        Ok(Polled {
            through: rolled_back.unwrap_or(from.saturating_sub(1)),
            head: head.number,
            settled: vouched
                && rolled_back.is_none()
                && self.final_stored
                && self.values == ProtocolValues::Current
                && indexer.backfilled.load(Ordering::Relaxed),
            rolled_back: rolled_back.is_some(),
        })
    }

    /// Fetch the blocks of `window` and commit them with the cursor and
    /// `goal`'s final block, and how many events were new; or, when the window
    /// keeps a hash, that a reorg found after that hash was read rolled the
    /// chain back, with nothing fetched. An event that can change a protocol
    /// value marks the values outdated, and the window that reaches the target
    /// reads them again at its end, which takes in every change before it: a
    /// replay reads once, at the head, not at blocks an endpoint may no longer
    /// hold. The contracts the new values name are watched from the next window
    /// on. A window that is the poll's `only_window` records the target. The
    /// window that reaches the target asks for indexed blocks again
    /// ([`Self::asked_from`]) and commits nothing when they hold an event the
    /// journal lacks ([`Self::index_again`]).
    async fn commit_fetched(
        &mut self,
        window: RangeInclusive<u64>,
        goal: Goal,
        keep_hash: Option<&Head>,
        only_window: bool,
    ) -> anyhow::Result<Fetched> {
        let (from, to) = (*window.start(), *window.end());
        // Read before the logs: a reorg between the two reads then leaves
        // the replaced fork's hash kept, which the next comparison finds.
        // The newest kept hash is compared after it: a reorg before the read
        // leaves this window's hash the new fork's, over a kept hash nothing
        // would compare again.
        let hash = match keep_hash {
            Some(head) => {
                let hash = self.held_hash(head, to).await?;
                if let Fork::RolledBack(to) = self.fork(head).await? {
                    return Ok(Fetched::RolledBack(to));
                }
                Some(hash)
            }
            None => None,
        };
        let asked_from = if to == goal.target {
            self.asked_from(from, to).await?
        } else {
            from
        };
        let FetchedLogs { again, new: logs } =
            self.fetch_with_indexed(asked_from, from, to).await?;
        // An added splitter's among them: its fee changes the protocol
        // values though its logs are not journaled yet. A read took in every
        // change through its block, whether or not an answer held the log.
        let read_through = self.protocol.as_ref().map(|protocol| protocol.block);
        let changed = again
            .iter()
            .chain(&logs)
            .filter(|log| log.block_number > read_through)
            .any(Protocol::changed_by);
        if let Some(head) = keep_hash {
            if let Some(to) = self.index_again(again, head).await? {
                return Ok(Fetched::RolledBack(to));
            }
        }
        // A log of block `to` from another block than the one whose hash is
        // kept: the chain moved while the window was read, and the next
        // cycle reads it again.
        if let (Some(hash), Some(head)) = (hash, keep_hash) {
            self.check_forks(&logs, head, to, hash).await?;
        }
        // A splitter starting in the window names the bind fee from then on.
        if changed
            || self
                .indexer
                .config
                .contracts
                .referral_splitters
                .start_within(window)
        {
            self.values = ProtocolValues::Outdated;
        }
        let protocol = if self.values != ProtocolValues::Current && to == goal.target {
            self.read_protocol(to).await
        } else {
            None
        };
        let write = match &protocol {
            Some(read) => ProtocolWrite::Read(read),
            None if self.values == ProtocolValues::Outdated => ProtocolWrite::Outdated,
            None => ProtocolWrite::Keep,
        };
        let applied = self
            .indexer
            .commit(FetchedWindow {
                logs: &logs,
                through: to,
                final_block: goal.final_block,
                hash,
                sets_target: only_window,
                protocol: write,
            })
            .await
            .with_context(|| format!("blocks {from}..{to}"))?;
        if protocol.is_some() {
            self.protocol = protocol;
            self.values = ProtocolValues::Current;
        }
        Ok(Fetched::Committed(applied))
    }

    /// The first block the window from `from` through `to` asks for: past the
    /// lowest kept block from which the range fits `max_block_range`, so one
    /// `eth_getLogs` answers the new blocks and as many indexed ones as it
    /// can, and each of those has a kept block below it to roll back to.
    /// `from` itself when no kept block is that near.
    async fn asked_from(&self, from: u64, to: u64) -> anyhow::Result<u64> {
        let kept = self
            .indexer
            .writer
            .kept_blocks()
            .await
            .context("reading the kept block hashes")?;
        let lowest = to.saturating_sub(self.indexer.config.max_block_range);
        Ok(kept
            .iter()
            .rev()
            .filter_map(|kept| kept.number().ok())
            .find(|block| (lowest..from).contains(block))
            .map_or(from, |block| block + 1))
    }

    /// Whether `again`, the logs of indexed blocks as the endpoint answers
    /// them now, holds an event the journal lacks. The chain is then rolled
    /// back to the newest kept block below it, which is returned, and the next
    /// poll indexes from there: the projections take the events in chain order
    /// alone. An event the journal holds and `again` lacks changes nothing, as
    /// an endpoint behind the chain answers without it.
    async fn index_again(
        &mut self,
        mut again: Vec<Log>,
        head: &Head,
    ) -> anyhow::Result<Option<u64>> {
        let indexer = self.indexer;
        let writer = &indexer.writer;
        again.retain(|log| indexer.journals(log));
        if again.is_empty() {
            return Ok(None);
        }
        let position = |log: &Log| log.block_number.zip(log.log_index);
        let positions: Vec<(u64, u64)> = again.iter().filter_map(position).collect();
        let absent = writer
            .unjournaled(&positions)
            .await
            .context("looking the logs up in the journal")?;
        again.retain(|log| position(log).is_some_and(|at| absent.contains(&at)));
        let again = indexer
            .config
            .contracts
            .timed(&self.provider, again)
            .await
            .context("the block times of logs")?;
        // A topic the index does not read has no row either. One that must
        // stop the index does so in the window that commits it, which the
        // rollback brings.
        let events = indexer.events(&again)?;
        let first = events.first().map(|(_, position)| position.block_number);
        let stops = again
            .iter()
            .find(|log| indexer.config.contracts.stops_at(log))
            .and_then(|log| log.block_number);
        let Some(block) = first.into_iter().chain(stops).min() else {
            return Ok(None);
        };
        let hash = self.held_hash(head, block).await?;
        anyhow::ensure!(
            again
                .iter()
                .filter(|log| log.block_number == Some(block))
                .all(|log| log.block_hash == Some(hash)),
            "block {block} changed while its logs were read"
        );
        let to = writer
            .kept_blocks()
            .await
            .context("reading the kept block hashes")?
            .iter()
            .filter_map(|kept| kept.number().ok())
            .find(|kept| *kept < block)
            .with_context(|| format!("no kept block below block {block}"))?;
        writer.begin_window().await?.roll_back(to).await?;
        indexer.rolled_back(to);
        tracing::warn!(
            block,
            rolled_back_to = to,
            "the endpoint answers an event of an indexed block that the index does not hold; indexing again from the kept block below it"
        );
        // The rollback withdrew the protocol values: the window that reaches
        // the target reads them again.
        self.values = ProtocolValues::Outdated;
        Ok(Some(to))
    }

    /// Store the final block before a window when the cursor stands at it
    /// or past it and the cursor's kept hash is still the chain's: the index
    /// then holds every block through it, and a window that keeps failing
    /// leaves the chain read as final. Whether it stored: a cursor below the
    /// final block, without a kept hash, or on a block the chain replaced
    /// stores nothing, and the chain stays withheld until this or a window
    /// stores it.
    async fn restore_final(&self, head: &Head, final_block: u64) -> anyhow::Result<bool> {
        let writer = &self.indexer.writer;
        let (cursor, kept) =
            tokio::try_join!(writer.store().cursor(), writer.kept_blocks())
                .context("reading the cursor and the kept block hashes")?;
        let Some(cursor) = cursor.filter(|cursor| final_block <= *cursor) else {
            return Ok(false);
        };
        let Some(kept) = kept.iter().find(|kept| kept.number() == Ok(cursor)) else {
            return Ok(false);
        };
        if self.hash_of(head, cursor).await? != Some(kept.block_hash) {
            return Ok(false);
        }
        writer.set_chain_final(final_block).await;
        Ok(true)
    }

    /// Keep a hash to roll back to on a chain with a cursor and no kept hash,
    /// as one an earlier release indexed is left by the migration that added
    /// `names.blocks`: its cursor's, or its final block's when that is lower,
    /// which no reorg below the finality rule replaces. A reorg of the blocks
    /// after it then rolls back to it, as on a chain indexed with hashes from
    /// the start. Below the cursor, the chain is rolled back to that block, so
    /// the blocks above it, which no kept hash vouches for, are indexed again
    /// from the chain as it is now, and the block is returned. Read once a
    /// session; a chain that keeps a hash reads no block.
    async fn anchor(
        &mut self,
        head: &Head,
        final_block: u64,
    ) -> anyhow::Result<Option<u64>> {
        let writer = &self.indexer.writer;
        let (cursor, kept) =
            tokio::try_join!(writer.store().cursor(), writer.kept_blocks())
                .context("reading the cursor and the kept block hashes")?;
        let Some(cursor) = cursor.filter(|_| kept.is_empty()) else {
            return Ok(None);
        };
        let block = cursor.min(final_block);
        let hash = self.held_hash(head, block).await?;
        let mut window = writer.begin_window().await?;
        window
            .record_block(block, hash, self.indexer.config.reorg_depth)
            .await?;
        if block == cursor {
            window.commit(cursor).await?;
            return Ok(None);
        }
        window.roll_back(block).await?;
        self.indexer.rolled_back(block);
        tracing::info!(
            block,
            cursor,
            "a chain indexed without block hashes kept its final block's and indexes again from it"
        );
        // The rollback withdrew the protocol values: the window that reaches
        // the target reads them again.
        self.values = ProtocolValues::Outdated;
        Ok(Some(block))
    }

    /// Compare the newest kept hash with the chain, and on a difference walk
    /// the older kept hashes back to the newest the chain still has and roll
    /// the chain back to it: the next poll indexes again from the block after
    /// it. A chain that replaced every kept block also has its final block
    /// cleared before it stops. A cycle whose newest kept block is still the
    /// chain's makes no call when the head is that block or the next one, and
    /// one otherwise.
    /// A chain that replaced every kept block, `reorg_depth` below its final
    /// block and deeper, stops: its replay is the operator's. A head below the
    /// newest kept block is compared from the newest kept block at or below
    /// it: a node behind matches there, and a shorter fork differs. A head
    /// below every kept block compares nothing. A node that answers no block
    /// it should hold fails the cycle, which the next one repeats.
    async fn fork(&mut self, head: &Head) -> anyhow::Result<Fork> {
        let writer = &self.indexer.writer;
        let kept = writer
            .kept_blocks()
            .await
            .context("reading the kept block hashes")?;
        let below = kept
            .iter()
            .position(|kept| {
                kept.block_number <= i64::try_from(head.number).unwrap_or(i64::MAX)
            })
            .unwrap_or(kept.len());
        let newest_kept = kept.first().map_or(0, |kept| kept.block_number);
        let Some((newest, older)) = kept[below..].split_first() else {
            return Ok(if kept.is_empty() {
                Fork::Held
            } else {
                Fork::Behind { unchecked: 0 }
            });
        };
        let newest_block = newest.number().context("a kept block number is negative")?;
        if self.held_hash(head, newest_block).await? == newest.block_hash {
            return Ok(if below == 0 {
                Fork::Held
            } else {
                Fork::Behind {
                    unchecked: newest_block + 1,
                }
            });
        }
        for kept in older {
            let block = kept.number().context("a kept block number is negative")?;
            if self.held_hash(head, block).await? == kept.block_hash {
                writer.begin_window().await?.roll_back(block).await?;
                self.indexer.rolled_back(block);
                let depth = newest_kept - kept.block_number;
                tracing::warn!(
                    block,
                    depth,
                    "a reorg replaced indexed blocks; the chain is rolled back to the last block it kept"
                );
                // The rollback withdrew the protocol values: the window that
                // reaches the target reads them again.
                self.values = ProtocolValues::Outdated;
                return Ok(Fork::RolledBack(block));
            }
        }
        let oldest = kept[below..]
            .last()
            .map_or(newest.block_number, |kept| kept.block_number);
        self.indexer.withdraw_final(0).await;
        anyhow::bail!(
            "a reorg replaced every kept block, {oldest} through {}, at least {} deep: below the final block, so the chain needs a replay",
            newest.block_number,
            newest.block_number - oldest + 1
        )
    }

    /// Every log of a window whose hash is kept, checked against the hash of
    /// its block on the chain: a reorg while the window was read, or an
    /// endpoint whose backends sit on different forks, answers logs of
    /// another fork, and the next cycle reads the window again. One block
    /// read per block that holds a log, `to` aside, whose hash is `to_hash`.
    async fn check_forks(
        &self,
        logs: &[Log],
        head: &Head,
        to: u64,
        to_hash: B256,
    ) -> anyhow::Result<()> {
        let mut blocks: Vec<u64> =
            logs.iter().filter_map(|log| log.block_number).collect();
        blocks.dedup();
        for block in blocks {
            let hash = if block == to {
                to_hash
            } else {
                self.held_hash(head, block).await?
            };
            anyhow::ensure!(
                logs.iter()
                    .filter(|log| log.block_number == Some(block))
                    .all(|log| log.block_hash == Some(hash)),
                "block {block} changed while its logs were read"
            );
        }
        Ok(())
    }

    /// The hash of block `number`, at or below `head`, which the node must
    /// hold: one it answers without is a node that lost or never had it.
    async fn held_hash(&self, head: &Head, number: u64) -> anyhow::Result<B256> {
        self.hash_of(head, number).await?.with_context(|| {
            format!(
                "the node answered no block {number} below its head {}",
                head.number
            )
        })
    }

    /// The hash of block `number` on the chain whose head is `head`: the
    /// head's own or its parent's without a call, `None` past the head.
    async fn hash_of(&self, head: &Head, number: u64) -> anyhow::Result<Option<B256>> {
        match head.number.checked_sub(number) {
            None => Ok(None),
            Some(0) => Ok(Some(head.hash)),
            Some(1) => Ok(Some(head.parent_hash)),
            Some(_) => Head::hash_of(&self.provider, number).await,
        }
    }

    /// Every protocol value at `block`, or `None` when the read failed: the
    /// window commits without them and the next catch-up reads again. The
    /// resolution and escrow answers do not wait on these values, so their
    /// failure never holds the cursor.
    async fn read_protocol(&self, block: u64) -> Option<Protocol> {
        let read =
            Protocol::read(&self.provider, &self.indexer.config.contracts, block).await;
        match read {
            Ok(protocol) => Some(protocol),
            Err(error) => {
                let error = self.indexer.rpc.redact(&error.into());
                tracing::warn!(%error, block, "protocol values unread; the next catch-up reads them");
                None
            }
        }
    }

    /// [`Self::fetch`], or its new blocks alone when that fails: an endpoint
    /// that limits the logs of an answer may refuse the longer range, and the
    /// new blocks are read all the same. A call left unanswered fails the
    /// window: a second deadline would outlast the report.
    async fn fetch_with_indexed(
        &self,
        asked_from: u64,
        from: u64,
        to: u64,
    ) -> anyhow::Result<FetchedLogs> {
        match self.fetch(asked_from, from, to).await {
            Err(error) if asked_from < from && !Unanswered::ended(&error) => {
                let error = self.indexer.rpc.redact(&error);
                tracing::warn!(
                    %error,
                    asked_from,
                    from,
                    to,
                    "the indexed blocks were not read again; asking for the new ones alone"
                );
                self.fetch(from, from, to).await
            }
            fetched => fetched,
        }
    }

    /// One `eth_getLogs` window from `asked_from` through `to`, inclusive on
    /// both ends, split at `from`, its first block past the cursor.
    async fn fetch(
        &self,
        asked_from: u64,
        from: u64,
        to: u64,
    ) -> anyhow::Result<FetchedLogs> {
        let config = &self.indexer.config;
        let mut logs = config
            .contracts
            .logs(
                &self.provider,
                self.protocol.as_ref(),
                asked_from..=to,
                config.max_log_addresses,
            )
            .await
            .with_context(|| format!("the logs of blocks {asked_from}..{to}"))?;
        // Every log has to sit in the window the cursor will pass.
        anyhow::ensure!(
            logs.iter().all(|log| log
                .block_number
                .is_some_and(|block| (asked_from..=to).contains(&block))),
            "eth_getLogs {asked_from}..{to} answered a log outside the window"
        );
        logs.sort_by_key(|log| (log.block_number, log.log_index));
        let new =
            logs.split_off(logs.partition_point(|log| {
                log.block_number.is_some_and(|block| block < from)
            }));
        let new = config
            .contracts
            .timed(&self.provider, new)
            .await
            .with_context(|| format!("the logs of blocks {from}..{to}"))?;
        Ok(FetchedLogs { again: logs, new })
    }

    /// The first block past the cursor, or where a fresh scan starts.
    async fn next_block(&self) -> anyhow::Result<u64> {
        match self
            .indexer
            .writer
            .store()
            .cursor()
            .await
            .context("reading the cursor")?
        {
            Some(cursor) => Ok(cursor + 1),
            None => self
                .resolve_start_block()
                .await
                .context("no start block: deployment detection failed on RPC"),
        }
    }

    /// Where a fresh scan starts: the override, the cached detection, or a
    /// new binary search. An RPC failure mid-detection ends the session, and
    /// the next one retries instead of committing to a guess. Only a genuine
    /// detection is cached: a cached fallback would outlive the failure that
    /// produced it and pin this deployment to genesis scans forever.
    async fn resolve_start_block(&self) -> anyhow::Result<u64> {
        let indexer = self.indexer;
        let contracts = &indexer.config.contracts;
        if let Some(block) = indexer.config.start_block {
            return Ok(block);
        }
        match indexer
            .writer
            .store()
            .deploy_block(contracts.registry)
            .await
        {
            Ok(Some(block)) => return Ok(block),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "failed to read the cached deployment block")
            }
        }
        let latest = self
            .provider
            .get_block_number()
            .await
            .context("eth_blockNumber")?;
        match contracts
            .registry_deployment_block(&self.provider, latest)
            .await?
        {
            Some(block) => {
                tracing::info!(block, "detected contract deployment block");
                if let Err(error) = indexer.writer.set_deploy_block(block).await {
                    tracing::warn!(%error, "failed to cache the deployment block");
                }
                Ok(block)
            }
            None => {
                // Absence is an answer, but not one worth caching: the
                // contract may simply not be deployed yet. Scanning from
                // genesis is slow but never wrong, and the next fresh cycle
                // re-checks.
                tracing::warn!(
                    "the contract has no code at the chain head; scanning from genesis"
                );
                Ok(0)
            }
        }
    }
}
