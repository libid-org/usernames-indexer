//! The indexer: one process per chain, mirroring `IdentityRegistry`,
//! `HandleEscrow` and `ReferralSplitter` events into Postgres under that
//! chain's writer lease.
//!
//! It exposes no port. An indexer that stops advancing exits, and the
//! supervisor notices; the read API is a separate binary over the same
//! database.

#![deny(missing_docs)]
#![deny(dead_code)]

use std::{
    num::NonZeroUsize,
    time::Duration,
};

use alloy::{
    primitives::Address,
    providers::Provider,
};
use anyhow::Context;
use clap::Parser;
use tokio::{
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use usernames_core::{
    chain::{
        Contracts,
        Splitter,
        Splitters,
    },
    db::{
        self,
        ChainStore,
        Superseded,
        WriterLease,
    },
    ens::ChainName,
    indexer::{
        Finality,
        Indexer,
        IndexerConfig,
        RpcUrlSetting,
    },
    stop::StopSignals,
};

/// Everything comes from flags or the environment; a `.env` file is read
/// first so local runs need no exports.
#[derive(Debug, Parser)]
#[command(name = "usernames-indexer", about)]
pub struct Config {
    /// Postgres connection string.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: String,

    /// JSON-RPC endpoint of the chain to follow, `http` or `https`. Checked
    /// when the indexer starts, and named by this setting in its messages.
    #[arg(long, env = "RPC_URL", hide_env_values = true)]
    pub rpc_url: RpcUrlSetting,

    /// The IdentityRegistry ERC1967 proxy address. Typed as an address so
    /// garbage is a usage error before anything connects, not a mid-startup
    /// failure.
    #[arg(long, env = "IDENTITY_REGISTRY_ADDRESS")]
    pub identity_registry_address: Address,

    /// The HandleEscrow ERC1967 proxy, when the chain has one. Its `registry`
    /// must be `IDENTITY_REGISTRY_ADDRESS`: the escrow pays whoever that registry
    /// says holds a handle, and the index joins the two on that. Setting it,
    /// changing it or unsetting it replays the chain.
    #[arg(long, env = "HANDLE_ESCROW_ADDRESS")]
    pub handle_escrow_address: Option<Address>,

    /// The ReferralSplitter, when the chain has one, read from block 0, as
    /// `REFERRAL_SPLITTERS` reads a bare address. It needs `HANDLE_ESCROW_ADDRESS`, and its
    /// `REGISTRY()` and `ESCROW()` must be the two configured: a paid
    /// referral is read beside the escrow's deposit. Setting it on a chain
    /// indexed without one adds it as `REFERRAL_SPLITTERS` adds one;
    /// changing or unsetting it replays the chain beside a new registry or
    /// escrow, and refuses the start for the same contracts.
    #[arg(
        long,
        env = "REFERRAL_SPLITTER_ADDRESS",
        conflicts_with = "referral_splitters"
    )]
    pub referral_splitter_address: Option<Address>,

    /// Every ReferralSplitter the chain has had, comma-separated, each
    /// `0x…@block` with the first block its logs count from; the newest one
    /// started by a block names the bind fee there. Each is checked as
    /// `REFERRAL_SPLITTER_ADDRESS` is. Adding one keeps the chain's rows and
    /// reads its logs from its start while the chain follows new blocks,
    /// listing them with its later logs in one commit; leaving out one the
    /// chain indexed, or moving its start later, refuses the start, unless
    /// the registry or escrow is new.
    #[arg(long, env = "REFERRAL_SPLITTERS", value_delimiter = ',')]
    pub referral_splitters: Vec<Splitter>,

    /// Refuse to start unless the RPC reports this chain id. Optional, but a
    /// deployment that sets it cannot silently index the wrong chain.
    #[arg(long, env = "CHAIN_ID")]
    pub chain_id: Option<u64>,

    /// The names this chain goes by in an ENS name, comma-separated: the
    /// `base` in `alice.x.base.handles.link`. Labels only — lowercase ASCII
    /// letters, digits and hyphens — and never a platform key. Written to the
    /// store at every start for the gateway to read, replacing what this
    /// chain declared before; a name belongs to one chain across the store.
    #[arg(long, env = "CHAIN_NAMES", value_delimiter = ',', required = true)]
    pub chain_names: Vec<ChainName>,

    /// Blocks behind the head to stay; shallow-reorg protection.
    #[arg(long, env = "CONFIRMATIONS", default_value_t = 5)]
    pub confirmations: u64,

    /// The rule for the chain's final block, which `/v1/status` serves as
    /// `finalBlock`. `count`: `CONFIRMATIONS` behind the head. `safe` and
    /// `finalized`: also no further than the block the node tags so; an
    /// endpoint that answers no such block refuses the start.
    #[arg(long, env = "FINALITY", default_value_t = Finality::Count)]
    pub finality: Finality,

    /// Under a `FINALITY` tag, how old the tagged block may be: `1h`. A
    /// poll that finds it older renews no report, as with a stale head. It
    /// has to exceed the tag's distance behind the head on a healthy chain,
    /// plus the chain's longest gap between blocks: an OP Stack chain's
    /// `finalized` block runs up to about 28 minutes old.
    #[arg(long, env = "FINALITY_MAX_AGE", default_value = "1h", value_parser = humantime::parse_duration)]
    pub finality_max_age: Duration,

    /// How many blocks below the final block a reorg may reach and still be
    /// rolled back; a deeper one stops the chain for a replay.
    #[arg(long, env = "REORG_DEPTH", default_value_t = 128)]
    pub reorg_depth: u64,

    /// The poll cycle, and the retry delay after a failure: `5s`, `1500ms`.
    #[arg(long, env = "POLL_INTERVAL", default_value = "5s", value_parser = humantime::parse_duration)]
    pub poll_interval: Duration,

    /// Subscribe to the contracts' logs on `RPC_URL`'s WebSocket, renew the
    /// subscription this often, `2m` say, and poll after each renewal. A log
    /// polls every `POLL_INTERVAL` until its block is indexed, and so does an
    /// endpoint that serves no subscription. Unset polls every
    /// `POLL_INTERVAL` and subscribes to nothing.
    #[arg(long, env = "SUBSCRIPTION_RENEWAL", value_parser = humantime::parse_duration)]
    pub subscription_renewal: Option<Duration>,

    /// Largest eth_getLogs window, sized to the RPC provider's limits.
    #[arg(long, env = "MAX_BLOCK_RANGE", default_value_t = 10_000)]
    pub max_block_range: u64,

    /// Most contracts one eth_getLogs filter names, sized to the RPC
    /// provider's limits (publicnode refuses more than 10); a window over
    /// more is read with one call per this many.
    #[arg(long, env = "MAX_LOG_ADDRESSES", default_value = "10")]
    pub max_log_addresses: NonZeroUsize,

    /// Scan start override. Unset means: detect the deployment block.
    #[arg(long, env = "START_BLOCK")]
    pub start_block: Option<u64>,

    /// How long readers may trust this indexer's last report: `80s`, `2m`.
    /// The API refuses a chain whose report has expired, so this decides how
    /// soon a stopped indexer is noticed — and how long a slow chunk or a
    /// missed cycle may take without a healthy loop reading as stopped. It has
    /// to exceed the chain's longest gap between blocks: a poll whose head is
    /// older ends without renewing the report. Unset means four poll
    /// intervals plus a minute.
    #[arg(long, env = "STALE_AFTER", value_parser = humantime::parse_duration)]
    pub stale_after: Option<Duration>,
}

impl Config {
    /// The contracts this indexer follows; a list of splitters that repeats
    /// an address or a start is refused.
    fn contracts(&self) -> anyhow::Result<Contracts> {
        let referral_splitters = match self.referral_splitter_address {
            Some(address) => Splitters::from(Splitter::from(address)),
            None => Splitters::try_from(self.referral_splitters.clone())
                .context("REFERRAL_SPLITTERS")?,
        };
        Ok(Contracts {
            registry: self.identity_registry_address,
            escrow: self.handle_escrow_address,
            referral_splitters,
        })
    }

    /// The indexer this configuration describes, under its chain's writer
    /// lease: endpoints checked, the schema migrated, the chain prepared and its
    /// names declared.
    pub async fn start(self) -> anyhow::Result<(WriterLease, Indexer)> {
        let contracts = self.contracts()?;
        // Pure configuration, checked before anything is touched: `prepare`
        // below may wipe the chain's rows on a version bump, and a refusal has
        // to come before that, not after.
        let rpc_url = self.rpc_url.url().context("RPC_URL")?;
        let config = IndexerConfig {
            contracts: contracts.clone(),
            confirmations: self.confirmations,
            finality: self.finality,
            finality_max_age: self.finality_max_age()?,
            reorg_depth: self.reorg_depth,
            poll_interval: self.poll_interval()?,
            max_block_range: self.max_block_range,
            max_log_addresses: self.max_log_addresses,
            start_block: self.start_block,
            stale_after: self.report_validity()?,
            subscription_renewal: self.subscription_renewal()?,
        };

        let provider = config.provider(&rpc_url);
        let chain_id = self
            .check_endpoint(&provider, &contracts)
            .await
            .map_err(|e| anyhow::anyhow!(rpc_url.redact(&e)))?;

        // The indexer migrates because the indexer writes. The read API only
        // connects.
        let pool = db::connect_and_migrate(&self.database_url).await?;
        let store = ChainStore::new(pool, chain_id);
        // The writer lease outlives the indexer: as long as this process may
        // write the chain, no other instance may. prepare runs under it —
        // the lease is a parameter there, so a version-bump replay cannot race a
        // still-running older pod.
        let mut lease = store.acquire_writer().await?;
        // Names first: a name another chain holds refuses the start, and it
        // has to before `prepare` may clear the chain for a replay.
        store.set_chain_names(&mut lease, &self.chain_names).await?;
        let writer = store.prepare(&mut lease, &contracts).await?;

        // Startup's own connection: every session of the loop opens its own.
        drop(provider);
        let indexer = Indexer::new(writer, rpc_url, config);
        tracing::info!(
            chain_id,
            contract = %contracts.registry,
            escrow = ?contracts.escrow,
            referral_splitters = ?contracts.referral_splitters,
            "indexing"
        );
        Ok((lease, indexer))
    }

    /// The chain `provider` follows, once it is the configured one and its
    /// contracts are ones this build reads. Checked before `prepare`, which
    /// clears the chain when a contract changes: a misconfiguration refuses
    /// without touching the rows.
    async fn check_endpoint(
        &self,
        provider: &impl Provider,
        contracts: &Contracts,
    ) -> anyhow::Result<i64> {
        let reported = provider.get_chain_id().await.context("eth_chainId")?;
        if let Some(expected) = self.chain_id {
            anyhow::ensure!(
                reported == expected,
                "RPC reports chain id {reported}, config expects {expected}"
            );
        }
        let chain_id = i64::try_from(reported).map_err(|_| {
            anyhow::anyhow!("chain id {reported} does not fit in a BIGINT")
        })?;
        // Every poll asks the tag; a node without one would stall the loop.
        self.finality.tagged(provider).await.context("FINALITY")?;
        // An older registry's events would be misread.
        contracts
            .check_registry(provider)
            .await
            .context("IDENTITY_REGISTRY_ADDRESS")?;
        contracts
            .check_escrow(provider)
            .await
            .context("HANDLE_ESCROW_ADDRESS")?;
        contracts
            .check_referrals(provider)
            .await
            .context("REFERRAL_SPLITTERS or REFERRAL_SPLITTER_ADDRESS")?;
        Ok(chain_id)
    }

    /// How long the loop waits between polls and before a retry:
    /// `POLL_INTERVAL`, refused at zero, which would poll and retry back to
    /// back.
    pub fn poll_interval(&self) -> anyhow::Result<Duration> {
        anyhow::ensure!(
            !self.poll_interval.is_zero(),
            "POLL_INTERVAL must be above zero, or the loop polls and retries \
             back to back"
        );
        Ok(self.poll_interval)
    }

    /// How often the log subscription is renewed: `SUBSCRIPTION_RENEWAL`,
    /// refused unless it exceeds a poll interval, where polling alone asks
    /// as often.
    pub fn subscription_renewal(&self) -> anyhow::Result<Option<Duration>> {
        let Some(renewal) = self.subscription_renewal else {
            return Ok(None);
        };
        anyhow::ensure!(
            renewal > self.poll_interval,
            "SUBSCRIPTION_RENEWAL ({}) must exceed POLL_INTERVAL ({}), or polling \
             alone asks as often",
            humantime::format_duration(renewal),
            humantime::format_duration(self.poll_interval)
        );
        Ok(Some(renewal))
    }

    /// How old a `FINALITY` tag may be: `FINALITY_MAX_AGE`, refused under a
    /// second, the unit block times are kept in, where every poll would find
    /// the tag stale and renew no report.
    pub fn finality_max_age(&self) -> anyhow::Result<Duration> {
        anyhow::ensure!(
            self.finality_max_age >= Duration::from_secs(1),
            "FINALITY_MAX_AGE ({}) is under a second, the unit block times are \
             kept in; every poll would find the tagged block stale",
            humantime::format_duration(self.finality_max_age)
        );
        Ok(self.finality_max_age)
    }

    /// How long readers may trust a report: `STALE_AFTER`, or four poll
    /// intervals plus a minute. Refused unless it outlasts a poll interval,
    /// or every idle cycle would expire the report before the next one
    /// renews it, and unless it stays between a second and a year.
    pub fn report_validity(&self) -> anyhow::Result<Duration> {
        let validity = self.stale_after.unwrap_or(
            self.poll_interval
                .saturating_mul(4)
                .saturating_add(Duration::from_secs(60)),
        );
        anyhow::ensure!(
            validity > self.poll_interval,
            "STALE_AFTER ({}) must exceed POLL_INTERVAL ({}), or every idle cycle \
             expires the report before the next one renews it",
            humantime::format_duration(validity),
            humantime::format_duration(self.poll_interval)
        );
        anyhow::ensure!(
            validity >= db::MIN_VALID_FOR,
            "STALE_AFTER ({}) is under a second, the unit the store keeps report \
             times in; a shorter report would expire as it is written",
            humantime::format_duration(validity)
        );
        anyhow::ensure!(
            validity <= db::MAX_VALID_FOR,
            "STALE_AFTER ({}) is more than a year; a report nobody expects to \
             expire is not a report",
            humantime::format_duration(validity)
        );
        Ok(validity)
    }

    /// Connect everything, and index until ctrl-c or SIGTERM.
    pub async fn run(self) -> anyhow::Result<()> {
        // From the start, so a stop request during a long startup (waiting on
        // another instance's lease, say) ends the process.
        let mut signals = StopSignals::listen()?;
        let (mut lease, indexer) = tokio::select! {
            started = self.start() => started?,
            () = signals.received() => {
                tracing::info!("stopped before indexing");
                return Ok(());
            }
        };
        let mut indexing = Indexing::start(indexer);

        let stopped = tokio::select! {
            () = signals.received() => {
                tracing::info!("shutting down");
                indexing.stop(LEASE_CHECK).await;
                Ok(())
            }
            r = &mut indexing.task => match r {
                Ok(Ok(())) => Err(anyhow::anyhow!("indexer task exited unexpectedly")),
                // The lease's session is most likely gone, and releasing a dead
                // one fails or hangs; dropping the lease closes it either way.
                Ok(Err(superseded)) => return Err(superseded.into()),
                Err(e) => Err(anyhow::anyhow!("indexer task died: {e}")),
            },
            // Another instance may take the chain once the lock is gone, so this
            // one stops writing and exits for its supervisor to restart.
            lost = lease.lost(LEASE_CHECK) => {
                indexing.stop(LEASE_CHECK).await;
                return Err(anyhow::Error::new(lost).context("the writer lease was lost"));
            }
        };
        // The loop no longer writes: the chain is the next instance's. Bounded
        // like the stop, since the database may be the reason it stopped;
        // dropping the lease closes its session either way.
        match timeout(LEASE_CHECK, lease.release()).await {
            Ok(released) => released?,
            Err(_) => {
                tracing::warn!(within = ?LEASE_CHECK, "the writer lease was not released in time")
            }
        }
        stopped
    }
}

/// How often the indexer asks its writer lease's session whether it still
/// answers, and how long the session has to answer.
const LEASE_CHECK: Duration = Duration::from_secs(5);

/// The indexer loop running as a task, and the token that stops it.
pub struct Indexing {
    /// The token that stops it.
    pub cancel: CancellationToken,
    /// The loop task.
    pub task: JoinHandle<Result<(), Superseded>>,
}

impl Indexing {
    /// Run `indexer` until it is stopped.
    pub fn start(indexer: Indexer) -> Self {
        let cancel = CancellationToken::new();
        let task = tokio::spawn(indexer.run(cancel.clone()));
        Self { cancel, task }
    }

    /// Cancel the loop and give it `within` to finish its window. A loop
    /// stuck in a write to a silent database is aborted: its transaction
    /// commits whole or not at all, before any later writer's prepare, and
    /// the writer generation keeps anything after from landing.
    pub async fn stop(&mut self, within: Duration) {
        self.cancel.cancel();
        if timeout(within, &mut self.task).await.is_err() {
            tracing::warn!(?within, "the indexer did not stop in time; aborting it");
            self.task.abort();
        }
    }
}
