//! Postgres, behind types that carry the invariants.
//!
//! [`ChainStore`] fuses the pool with the chain it scopes every query to, so
//! no call site can pass the wrong chain id or forget it. [`ChainWriter`] is
//! the right to write one chain, which only a prepare under the writer lease
//! hands out. [`Window`] is an open window: applying events and
//! committing-with-cursor are its only operations, which makes "the cursor
//! and the writes it stands for commit together or not at all" a fact of the
//! type rather than caller discipline.
//! The journal's `(chain, block, log)` conflict gates every write in
//! [`Window::apply`], so replaying a window — after a crash, or after a
//! version-bump re-index — converges instead of counting an event twice.

use std::{
    num::TryFromIntError,
    str::FromStr,
    sync::LazyLock,
    time::Duration,
};

use alloy::primitives::{
    Address,
    B256,
    U256,
};
use chrono::TimeDelta;
use sqlx::{
    migrate::{
        MigrateError,
        Migrator,
    },
    postgres::{
        PgConnectOptions,
        PgPoolOptions,
    },
    types::Json,
    Connection,
    PgPool,
    Postgres,
    QueryBuilder,
    Transaction,
};
use tokio::time::{
    sleep,
    timeout,
};

use crate::{
    chain::{
        Contracts,
        Splitter,
        Splitters,
    },
    ens::ChainName,
    events::{
        LogPosition,
        NamesEvent,
    },
    nodes::KnownPlatform,
    protocol::{
        Protocol,
        StoredPlatforms,
    },
};

pub mod awaiting;
pub mod campaign;
pub mod escrow;
pub mod fold;
pub mod history;
pub mod journal;
pub mod links;
pub mod page;
pub mod reads;
pub mod referral;
pub mod referrals;
pub mod search;
// Each statement is named by its file under `sql/`, which says what it does.
#[expect(
    missing_docs,
    reason = "each statement is named by its file, which says what it does"
)]
pub mod sql;
pub mod stats;
pub mod totals;
mod undo;

pub use self::{
    escrow::{
        ContributionRow,
        EscrowSlotRow,
        SlotCursor,
        UnclaimedCursor,
    },
    history::{
        ChainEvents,
        ChainEventsPage,
        HistoryCursor,
        HistoryRow,
        SECONDS_PER_DAY,
    },
    journal::{
        EventColumns,
        JournalError,
    },
    links::{
        ReferralLinkRow,
        ReferralLinks,
    },
    page::{
        Cursor,
        InvalidCursor,
        Page,
        Rows,
    },
    reads::{
        EnsAnswer,
        HandleNodeRow,
        HandleRow,
        IdentityRow,
        UnknownView,
        View,
    },
    referral::{
        CodeOwner,
        ReferrerNode,
        ReferrerRow,
    },
    referrals::{
        ReferralRow,
        Referrer,
    },
    search::{
        Search,
        SearchCursor,
        SearchGroup,
        SearchRow,
    },
    stats::{
        Candidate,
        CountRow,
        FeeReceivers,
        Flow,
        HandlesRow,
        HeldSharesRow,
        ListedAddress,
        ListedAddressError,
        Listing,
        Measure,
        NamedTokens,
        Share,
        StatsDay,
        StatsDays,
        StatsSnapshot,
        UnknownMeasure,
        CANDIDATES_PER_CHAIN,
    },
    totals::TotalsRow,
};
use self::{
    fold::{
        Fold,
        JournalPosition,
        Rollups,
        FOLD_PAGE,
    },
    history::Involvement,
    journal::JournalRow,
    undo::{
        Undo,
        HEX,
        UNSET,
    },
};
use crate::events::ShareMove;

/// Bump when what the indexer writes changes but the tables do not; a change
/// to the tables is a new migration, which the running database takes in
/// place with no replay.
pub const SHAPE_VERSION: &str = "2";

/// The rule the stats rollups fold a journal row by (stats_fold_facts.sql).
/// Bump when what a row counts changes and the journal does not: each
/// chain's next start folds its journal into the rollups again, under its
/// writer lease, with no replay. A start also folds again after a build that
/// does not check the rule claimed the chain (claim_chain.sql).
pub const STATS_RULE: i32 = 1;

/// The version a chain's rows are stamped with: the written shape, and every
/// platform whose disclosed text this build checks and keeps. A mismatch at
/// startup clears the chain's rows and cursor, so the next loop replays the
/// chain from the deployment block, on the same database, and a
/// build that learns a platform stores the text earlier windows dropped.
pub static INDEXER_VERSION: LazyLock<String> = LazyLock::new(|| {
    let platforms: Vec<&str> = KnownPlatform::ALL.iter().map(|p| p.key()).collect();
    format!("{SHAPE_VERSION}+{}", platforms.join(","))
});

/// One chain's row: what its indexer watches and writes, how far it got,
/// and its last report. Blocks and times are what the indexer wrote, so
/// never negative.
#[derive(Clone, Debug, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct ChainState {
    /// The chain.
    pub chain_id: i64,
    /// The [`INDEXER_VERSION`] its rows were written by.
    pub indexer_version: Option<String>,
    /// The registry its rows come from.
    pub contract: Option<Address>,
    /// The escrow its escrow rows come from, when it watches one.
    pub escrow: Option<Address>,
    /// The newest referral splitter started by the block the protocol
    /// values were last read at; None while they are withdrawn. Referrals
    /// come from every splitter in `names.splitters`, each from its start.
    pub referral_splitter: Option<Address>,
    /// The registry's deployment block, once detected.
    pub deploy_block: Option<i64>,
    /// The last block a window committed through.
    pub cursor: Option<i64>,
    /// How far the chain had grown at the indexer's last look.
    pub head: Option<i64>,
    /// The block the indexer last set out to reach.
    pub target: Option<i64>,
    /// The newest block the chain's finality rule called final at the
    /// indexer's last look.
    pub final_block: Option<i64>,
    /// Unix seconds at which the indexer last reported.
    pub reported_at: Option<i64>,
    /// Seconds until that report expires; negative once it has.
    pub valid_for: Option<i64>,
    /// The last window failure, while the most recent window failed.
    pub window_error: Option<String>,
    /// The registry's Proof Verifier, at `protocol_block`.
    pub proof_verifier: Option<Address>,
    /// What a bind through the referral splitter pays, at `protocol_block`,
    /// in decimal.
    pub bind_fee: Option<String>,
    /// The block the protocol values were read at, once they were.
    pub protocol_block: Option<i64>,
    /// The registry's operation domain, at `protocol_block`.
    pub operation_domain: Option<B256>,
    /// The registry's `nodeKeyed()`, at `protocol_block`.
    pub node_keyed: Option<bool>,
    /// The splitter's share in basis points, at `protocol_block`.
    pub share_bps: Option<i32>,
    /// The escrow's source fee recipient, at `protocol_block`.
    pub source_fee_recipient: Option<Address>,
    /// Each platform's values, at `protocol_block`.
    pub platforms: Option<Json<StoredPlatforms>>,
}

impl ChainState {
    /// How far the chain had grown at the indexer's last look.
    pub fn head(&self) -> Option<u64> {
        block(self.head)
    }

    /// The newest block the chain's finality rule called final, as stored.
    pub fn final_block(&self) -> Option<u64> {
        block(self.final_block)
    }

    /// The registry's deployment block as stored, while the row is about
    /// `contract`.
    pub fn deploy_block_of(&self, contract: Address) -> Option<i64> {
        self.deploy_block
            .filter(|_| self.contract == Some(contract))
    }

    /// The protocol values as last read, once they were.
    pub fn protocol(&self) -> Option<Protocol> {
        Some(Protocol {
            block: block(self.protocol_block)?,
            operation_domain: self.operation_domain,
            node_keyed: self.node_keyed,
            proof_verifier: self.proof_verifier,
            bind_fee: self.bind_fee.as_deref().and_then(|fee| fee.parse().ok()),
            share_bps: self.share_bps.and_then(|bps| u16::try_from(bps).ok()),
            source_fee_recipient: self.source_fee_recipient,
            platforms: self
                .platforms
                .as_ref()
                .map(|platforms| platforms.0 .0.clone())
                .unwrap_or_default(),
        })
    }

    /// Where the index stands.
    pub fn position(&self) -> IndexPosition {
        IndexPosition {
            target: block(self.target),
            cursor: block(self.cursor),
            reported_at: block(self.reported_at),
            valid_for: self.valid_for.and_then(TimeDelta::try_seconds),
        }
    }
}

/// A stored block number or time, which the indexer wrote from a `u64`.
fn block(value: Option<i64>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}

/// A chain's row and the names it goes by: one entry of `/v1/status`.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct ChainStatusRow {
    /// The chain's row.
    #[sqlx(flatten)]
    pub state: ChainState,
    /// The names its indexer declared.
    pub names: Vec<String>,
}

/// The index's standing, as [`ChainState::position`] reads it, every moment
/// by the database's clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct IndexPosition {
    /// The block the indexer last set out to reach.
    pub target: Option<u64>,
    /// The block the cursor has committed through.
    pub cursor: Option<u64>,
    /// Unix seconds at which the indexer last reported.
    pub reported_at: Option<u64>,
    /// How long until the indexer's last report expires; negative once it
    /// has.
    pub valid_for: Option<TimeDelta>,
}

impl IndexPosition {
    /// Blocks the cursor trails the target by; absent until both exist.
    pub fn lag_blocks(&self) -> Option<u64> {
        Some(self.target?.saturating_sub(self.cursor?))
    }

    /// Whole seconds until the last report expires, negative once it has.
    pub fn valid_for_seconds(&self) -> Option<i64> {
        self.valid_for.map(|valid_for| valid_for.num_seconds())
    }
}

/// The channel every change to a chain's row is announced on, with the
/// chain's id as the payload, once the change commits.
#[cfg(feature = "test-helpers")]
pub const CHAIN_CHANNEL: &str = "names_chains";

/// The longest a report may be trusted: a year. The indexer refuses a longer
/// setting at startup; the store adds it to the clock as a `bigint`.
pub const MAX_VALID_FOR: Duration = Duration::from_secs(366 * 24 * 60 * 60);

/// The shortest a report may be trusted: a second, the unit the store keeps
/// report times in. The indexer refuses a shorter setting at startup.
pub const MIN_VALID_FOR: Duration = Duration::from_secs(1);

/// The whole store: every chain any indexer has written into one database.
///
/// What the gateway serves is exactly what this holds — nothing to configure,
/// and a new indexer is served the first time it commits a window. A
/// [`ChainStore`] is one chain's view of the same pool.
#[derive(Clone)]
pub struct Store {
    pool: PgPool,
}

impl Store {
    /// The store over a pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// One chain's view of this store.
    pub fn chain(&self, chain_id: i64) -> ChainStore {
        ChainStore::new(self.pool.clone(), chain_id)
    }

    /// Every chain an indexer has prepared, cursor or not, with its names:
    /// what `/v1/status` and the gateway's `/ens/status` list, so a chain
    /// still in its first window is visible there.
    pub async fn chain_statuses(&self) -> Result<Vec<ChainStatusRow>, sqlx::Error> {
        sqlx::query_as(sql::CHAIN_STATUSES)
            .fetch_all(&self.pool)
            .await
    }

    /// Every chain an indexer has prepared in this store, a chain still in
    /// its first window included.
    pub async fn chains(&self) -> Result<Vec<i64>, sqlx::Error> {
        sqlx::query_scalar(sql::CHAINS).fetch_all(&self.pool).await
    }
}

/// The migrations this crate owns, embedded at compile time, applied in order:
/// a schema change is the next migration, which a database built by the
/// earlier ones takes in place. A database that applied another version of a
/// migration this build has is refused. One that applied a migration this
/// build lacks is taken: a newer indexer on another chain applied it, and
/// every migration leaves the tables an older writer can still write, so
/// chains upgrade one at a time.
///
/// Exposed because `sqlx::migrate!` resolves its path against the crate that
/// invokes it, so anything outside this crate — a test in either binary —
/// would have to spell a relative path back to here and would break the day
/// the layout moves.
pub static MIGRATOR: LazyLock<Migrator> = LazyLock::new(|| {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator
});

/// Why the store could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// The database refused the connection.
    #[error("connecting to the database")]
    Connect(#[from] sqlx::Error),
    /// A migration failed, or the database holds one this build carries with
    /// other bytes: deploy a release that fixes forward. One the database
    /// applied that this build lacks is no refusal.
    #[error("migrating the schema")]
    Migrate(#[from] MigrateError),
}

/// Why a chain could not be prepared for its writer.
#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    /// The database refused or the connection failed.
    #[error(transparent)]
    Db(#[from] sqlx::Error),
    /// The configured splitters leave out one the store already indexed. A
    /// replay without it would drop its referrals while its logs stay on
    /// chain: list it again, with the block it was read from.
    #[error("the referral splitters drop {address}, which this chain indexed from block {from_block}")]
    DroppedSplitter {
        /// The splitter the store holds and the list leaves out.
        address: Address,
        /// The block it was read from.
        from_block: i64,
    },
    /// The configured splitters move the start of one the store already
    /// indexed later: the later start hides its earlier logs, as a drop does.
    #[error("the referral splitters move {address} to block {to}; this chain indexed it from block {from_block}")]
    MovedSplitter {
        /// The splitter the store holds.
        address: Address,
        /// The block it was read from.
        from_block: i64,
        /// The block the list names now.
        to: i64,
    },
}

/// The most connections an indexer's pool opens. Its loop queries the pool
/// two at once, where `catch_up` writes the head and the target together,
/// and never waits for a second connection while it holds one, so the loop
/// cannot stall on its own pool. The writer lease's session is outside it.
pub const INDEXER_CONNECTIONS: u32 = 2;

/// The most connections the read API's pool opens unless configured.
pub const DEFAULT_API_CONNECTIONS: u32 = 10;

/// How long one statement of the read API may run unless configured: far
/// above what a read takes, so only a runaway statement reaches it, and below
/// [`crate::api::STATS_DEADLINE`], so a stopped statement frees its
/// connection before a request waiting on it gives up.
pub const DEFAULT_API_STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);

/// Connect and apply the migrations the database lacks, or refuse one that
/// holds a migration of this build with other bytes, or a failed one.
pub async fn connect_and_migrate(database_url: &str) -> Result<PgPool, ConnectError> {
    // A startup parameter, so no connection of the pool, nor the writer
    // lease's own, is without it.
    let options = PgConnectOptions::from_str(database_url)?.options([UNSET, HEX]);
    let pool = PgPoolOptions::new()
        .max_connections(INDEXER_CONNECTIONS)
        .connect_with(options)
        .await?;
    MIGRATOR.run(&pool).await?;
    Ok(pool)
}

/// Connect without touching the schema, opening at most `max_connections`,
/// each session's statements stopped after `statement_timeout`.
///
/// For the read API: the indexer owns the schema and migrates it, so the API's
/// role needs no right to change it. On a reader started before the schema
/// exists, queries fail until the indexer has migrated it.
///
/// The timeout is a startup parameter of every connection, so no session of
/// the pool runs a statement without it. A transaction that sets its own,
/// as the stats and campaign reads do, keeps that one until it ends.
pub async fn connect(
    database_url: &str,
    max_connections: u32,
    statement_timeout: Duration,
) -> Result<PgPool, sqlx::Error> {
    let options = PgConnectOptions::from_str(database_url)?.options([(
        "statement_timeout",
        statement_timeout.as_millis().to_string(),
    )]);
    PgPoolOptions::new()
        .max_connections(max_connections)
        .connect_with(options)
        .await
}

/// Why applying an event failed. Distinct from [`sqlx::Error`] because not
/// every failure is the database's: a chain value that does not fit a BIGINT
/// is this indexer's limit, and blaming the driver for it would send an
/// operator debugging the wrong layer.
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    /// The database refused or the connection failed.
    #[error(transparent)]
    Db(#[from] sqlx::Error),
    /// A refund released less than the index had booked for its sender,
    /// which the contract never does, or the booked amount is no `uint256`:
    /// the index's own books are wrong, and applying the window would hide
    /// it.
    #[error(
        "a refund released {released}, but the index booked {booked} for its sender"
    )]
    Books {
        /// What the index had booked, as stored.
        booked: String,
        /// What the refund released.
        released: U256,
    },
    /// A chain value does not fit the column that stores it.
    #[error("{what} {value} does not fit in a BIGINT")]
    OutOfRange {
        /// Which value, named the way the event names it.
        what: &'static str,
        /// The value itself.
        value: u64,
    },
    /// A journal row a rollback rebuilds from does not decode back into its
    /// event: the journal holds a row this build did not write.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// A paid referral without the splitter's deposit before it in its
    /// transaction, which the splitter never logs.
    #[error("a paid referral at block {block}, log {log_index}, without its deposit")]
    UnpairedReferral {
        /// The referral's block.
        block: i64,
        /// The referral's log index.
        log_index: i64,
    },
}

/// Why a chain's names could not be declared.
#[derive(Debug, thiserror::Error)]
pub enum ChainNamesError {
    /// Another chain in the store already goes by this name. Nothing was
    /// written: a name has to mean one chain, and the deployment that
    /// declared it second is the one to fix.
    #[error("chain name {name:?} already belongs to chain {chain_id}")]
    Taken {
        /// The name both chains claimed.
        name: String,
        /// The chain that holds it.
        chain_id: i64,
    },
    /// The database refused or the connection failed.
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

/// The chain's row no longer names this writer: a later prepare took the
/// chain, or the row is gone.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("chain {chain_id} is no longer this writer's to write")]
pub struct Superseded {
    /// The chain.
    pub chain_id: i64,
}

/// Why a window could not open.
#[derive(Debug, thiserror::Error)]
pub enum WindowError {
    /// This writer may no longer write the chain.
    #[error(transparent)]
    Superseded(#[from] Superseded),
    /// The database refused or the connection failed.
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

/// Why the added splitters' backfill did not commit; the chain is as it was.
#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    /// The window could not open, or this writer may no longer write the
    /// chain.
    #[error(transparent)]
    Window(#[from] WindowError),
    /// A write failed, or the journal did not rebuild.
    #[error(transparent)]
    Apply(#[from] ApplyError),
    /// The cursor moved after it was read: the logs read stop short of it.
    #[error("the cursor moved from {read:?} to {stored:?} while the added splitters' logs were read")]
    CursorMoved {
        /// The cursor the logs were read up to.
        read: Option<u64>,
        /// The cursor the chain's row holds.
        stored: Option<u64>,
    },
}

impl From<sqlx::Error> for BackfillError {
    fn from(error: sqlx::Error) -> Self {
        Self::Apply(error.into())
    }
}

/// Why a writer lease is lost. Either way another instance may take the
/// chain, and this one is no longer its writer.
#[derive(Debug, thiserror::Error)]
pub enum LeaseLost {
    /// The lease's session failed a query: it ended, and the lock with it.
    #[error("the writer lease's session ended")]
    Ended(#[from] sqlx::Error),
    /// The lease's session did not answer in time, which its client cannot
    /// tell from an ended one.
    #[error("the writer lease's session did not answer within {0:?}")]
    Silent(Duration),
}

/// A held per-chain writer lease. One process indexes one chain at a time:
/// the Postgres advisory lock lives on this dedicated connection for the
/// process's lifetime, so a second instance — a rolling-deploy overlap, a
/// stray operator shell — blocks instead of interleaving writes with ours.
///
/// It is also where [`ChainStore::prepare`] runs: the check-clear-stamp
/// sequence is a transaction on this session, so it cannot commit without
/// the lock that makes it safe. The lease remembers which chain it locks,
/// and `prepare` verifies the match, so a lease from one store cannot vouch
/// for another.
pub struct WriterLease {
    /// The lease's own session, not a pooled one: the advisory lock belongs to
    /// the session, so a pooled connection would carry the lock back into the
    /// pool. Dropping this one closes the socket, and Postgres releases it.
    conn: sqlx::PgConnection,
    /// The chain whose advisory lock this connection holds.
    chain_id: i64,
}

impl WriterLease {
    /// Return once the lease is lost: its session ended or stopped
    /// answering. Asked every `every`, with as long again to answer; the
    /// asking also keeps the session from idling out.
    pub async fn lost(&mut self, every: Duration) -> LeaseLost {
        loop {
            sleep(every).await;
            let alive = sqlx::query(sql::WRITER_ALIVE).execute(&mut self.conn);
            match timeout(every, alive).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return LeaseLost::Ended(e),
                Err(_) => return LeaseLost::Silent(every),
            }
        }
    }

    /// Give the lock back and close the session.
    ///
    /// Dropping the lease also releases it, by closing the socket — but on
    /// Postgres's schedule rather than the caller's. Prefer this where the
    /// release has to have happened before the next statement runs, which is
    /// every test that takes a second lease on the same chain.
    pub async fn release(mut self) -> Result<(), sqlx::Error> {
        let key = format!("usernames-indexer:{}", self.chain_id);
        sqlx::query(sql::WRITER_UNLOCK)
            .bind(&key)
            .execute(&mut self.conn)
            .await?;
        self.conn.close().await
    }
}

/// All persistence for one chain: the pool and the chain id fused, so chain
/// scoping is carried by the type instead of threaded through every call.
#[derive(Clone)]
pub struct ChainStore {
    pool: PgPool,
    chain_id: i64,
}

impl ChainStore {
    /// A store scoped to one chain. Cheap to clone — clones share the pool.
    pub fn new(pool: PgPool, chain_id: i64) -> Self {
        Self { pool, chain_id }
    }

    /// The chain this store is scoped to.
    pub fn chain_id(&self) -> i64 {
        self.chain_id
    }

    /// The chain's row; all `None` before an indexer prepared it.
    pub async fn state(&self) -> Result<ChainState, sqlx::Error> {
        let state: Option<ChainState> = sqlx::query_as(sql::CHAIN_STATE)
            .bind(self.chain_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(state.unwrap_or(ChainState {
            chain_id: self.chain_id,
            ..ChainState::default()
        }))
    }

    /// Take the chain's writer lease, waiting (with a log line) if another
    /// instance still holds it.
    pub async fn acquire_writer(&self) -> Result<WriterLease, sqlx::Error> {
        // Its own session, not `pool.acquire()` — see [`WriterLease`].
        let mut conn =
            sqlx::PgConnection::connect_with(&self.pool.connect_options()).await?;
        let key = format!("usernames-indexer:{}", self.chain_id);
        let taken: bool = sqlx::query_scalar(sql::WRITER_TRY_LOCK)
            .bind(&key)
            .fetch_one(&mut conn)
            .await?;
        if !taken {
            tracing::warn!(
                chain_id = self.chain_id,
                "another indexer holds this chain's writer lock; waiting"
            );
            sqlx::query(sql::WRITER_LOCK)
                .bind(&key)
                .execute(&mut conn)
                .await?;
        }
        Ok(WriterLease {
            conn,
            chain_id: self.chain_id,
        })
    }

    /// Clear and rescan this chain when this build writes a different shape
    /// than the database holds — or when a watched contract changed, because
    /// the old contract's bindings are not the new contract's bindings, and an
    /// escrow watched from now on has events behind the cursor.
    /// Strictly scoped to this chain: a co-tenant chain's rows are
    /// untouched. Rollups a different [`STATS_RULE`] wrote are cleared and
    /// the journal folded again, with no replay. The registry's deployment
    /// block survives a replay of the same registry: `eth_getCode` history
    /// does not change shape with the read model.
    ///
    /// The lease parameter is the safety argument in the signature: without
    /// the chain's writer lock, the check-clear-stamp sequence could race a
    /// still-running older instance. It runs on the lease's own session, so
    /// it commits only while the lock is held: a lease whose session ended
    /// while the prepare waited on the chain's row takes the prepare's
    /// transaction with it. The writer it returns carries a new
    /// generation, which the chain's row names from then on, so whatever an
    /// earlier writer still tries to write after its lease was lost lands
    /// nowhere.
    ///
    /// A lease for a DIFFERENT chain is a hard panic, not a debug assert:
    /// proceeding would clear this chain's rows without the lock that makes
    /// the clear safe — a data-destroying race — and this runs once at
    /// startup, where crashing is cheap and the bug is a miswired process,
    /// not bad input.
    pub async fn prepare(
        &self,
        lease: &mut WriterLease,
        contracts: &Contracts,
    ) -> Result<ChainWriter, PrepareError> {
        assert_eq!(
            lease.chain_id, self.chain_id,
            "writer lease locks chain {}, but this store prepares chain {}",
            lease.chain_id, self.chain_id
        );
        let mut tx = lease.conn.begin().await?;
        tx.undo_off().await?;
        sqlx::query(sql::LOCK_CHAIN)
            .bind(self.chain_id)
            .execute(&mut *tx)
            .await?;
        let known: ChainState = sqlx::query_as(sql::CHAIN_STATE)
            .bind(self.chain_id)
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or_default();
        let known_splitters: Vec<(Address, i64)> = sqlx::query_as(sql::CHAIN_SPLITTERS)
            .bind(self.chain_id)
            .fetch_all(&mut *tx)
            .await?;
        let splitters: Vec<(Address, i64)> = contracts
            .referral_splitters
            .all()
            .iter()
            .map(|s| (s.address, i64::try_from(s.from_block).unwrap_or(i64::MAX)))
            .collect();
        // New contracts replay the chain without the old ones' referrals, so
        // only a list for the same contracts must keep every indexed entry.
        let same_contracts = known.contract == Some(contracts.registry)
            && known.escrow == contracts.escrow;
        for &(address, from_block) in known_splitters.iter().filter(|_| same_contracts) {
            match splitters.iter().find(|(listed, _)| *listed == address) {
                None => {
                    return Err(PrepareError::DroppedSplitter {
                        address,
                        from_block,
                    })
                }
                Some(&(_, to)) if to > from_block => {
                    return Err(PrepareError::MovedSplitter {
                        address,
                        from_block,
                        to,
                    })
                }
                Some(_) => {}
            }
        }
        // A list that keeps every indexed splitter at its start and adds
        // others keeps the rows: the writer backfills each added one's logs
        // while the chain follows new blocks ([`ChainWriter::backfill`]).
        if known.indexer_version.as_deref() == Some(INDEXER_VERSION.as_str())
            && same_contracts
            && known_splitters
                .iter()
                .all(|known| splitters.contains(known))
        {
            // A writer of a release before 002, still running when 002
            // applied, left out or kept the block of the handles it wrote,
            // and a set final block does not rule it out: one that passed its
            // migration check before 002 can take the lease after a poll of
            // this build set it.
            let filled = sqlx::query(sql::FILL_HANDLE_BLOCKS)
                .bind(self.chain_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if filled > 0 {
                tracing::info!(
                    chain_id = self.chain_id,
                    filled,
                    "set the block of handles an older writer wrote"
                );
            }
            let (writer, folded, recorded): (i64, bool, bool) =
                sqlx::query_as(sql::CLAIM_CHAIN)
                    .bind(self.chain_id)
                    .bind(STATS_RULE)
                    .fetch_one(&mut *tx)
                    .await?;
            // Rows an unrecorded writer or this start changed: the undo's
            // images are older than them.
            if !recorded || !folded || filled > 0 {
                tx.undo_drop(self.chain_id).await?;
            }
            // Rollups another fold rule wrote, or a build that does not check
            // the rule folded since the last check: the journal holds every
            // row, so they are folded again below, page by page.
            if !folded {
                tracing::info!(
                    chain_id = self.chain_id,
                    "the stats rollups are not this build's fold; folding the journal again"
                );
                tx.clear_rollups(self.chain_id).await?;
                sqlx::query(sql::STATS_REFOLD)
                    .bind(self.chain_id)
                    .bind(STATS_RULE)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
            if self.fold_journal_page(lease, FOLD_PAGE).await? {
                tracing::info!(
                    chain_id = self.chain_id,
                    "folding the journal into the stats rollups"
                );
                while self.fold_journal_page(lease, FOLD_PAGE).await? {}
                tracing::info!(
                    chain_id = self.chain_id,
                    "the journal is folded into the stats rollups"
                );
            }
            let added = contracts
                .referral_splitters
                .all()
                .iter()
                .filter(|s| !known_splitters.iter().any(|(known, _)| *known == s.address))
                .copied()
                .collect();
            return Ok(ChainWriter {
                store: self.clone(),
                writer,
                splitters: contracts.referral_splitters.clone(),
                added,
            });
        }
        tracing::warn!(
            chain_id = self.chain_id,
            version_from = known.indexer_version.as_deref().unwrap_or("<none>"),
            version_to = INDEXER_VERSION.as_str(),
            contract_from = ?known.contract,
            contract_to = %contracts.registry,
            escrow_from = ?known.escrow,
            escrow_to = ?contracts.escrow,
            referral_splitters_from = ?known_splitters,
            referral_splitters_to = ?splitters,
            "read-model shape or a watched contract changed; clearing this chain for a full replay"
        );
        sqlx::query(sql::CLEAR_CHAIN)
            .bind(self.chain_id)
            .execute(&mut *tx)
            .await?;
        // The row starts over, so nothing it holds survives the replay unless
        // it is carried here: the deployment block, while the registry stays.
        sqlx::query(sql::FORGET_CHAIN)
            .bind(self.chain_id)
            .execute(&mut *tx)
            .await?;
        let deploy_block = known.deploy_block_of(contracts.registry);
        let writer = sqlx::query_scalar(sql::RESET_CHAIN)
            .bind(self.chain_id)
            .bind(INDEXER_VERSION.as_str())
            .bind(contracts.registry)
            .bind(contracts.escrow)
            .bind(deploy_block)
            // The replay starts at the deployment block: the splitter started
            // by then, and a later one once a window's protocol read passes
            // its start.
            .bind(
                contracts
                    .referral_splitters
                    .at(deploy_block.and_then(|block| u64::try_from(block).ok()).unwrap_or(0)),
            )
            .bind(STATS_RULE)
            .fetch_one(&mut *tx)
            .await?;
        let (addresses, starts): (Vec<Vec<u8>>, Vec<i64>) = splitters
            .iter()
            .map(|(address, from_block)| (address.to_vec(), *from_block))
            .unzip();
        sqlx::query(sql::SET_SPLITTERS)
            .bind(self.chain_id)
            .bind(addresses)
            .bind(starts)
            .execute(&mut *tx)
            .await?;
        let wallets = tx.take_back_rollups(self.chain_id).await?;
        tx.correct_across(self.chain_id, &wallets).await?;
        tx.commit().await?;
        tracing::info!(
            chain_id = self.chain_id,
            version = INDEXER_VERSION.as_str(),
            "replay armed; starts next cycle"
        );
        Ok(ChainWriter {
            store: self.clone(),
            writer,
            splitters: contracts.referral_splitters.clone(),
            added: Vec::new(),
        })
    }

    /// Fold the next `rows` rows of this chain's journal into the stats
    /// rollups while they do not hold it whole: a journal written before
    /// them. The page commits with how far the fold got, so a restart goes
    /// on from there and never folds a row twice. On the writer lease's
    /// session, like [`Self::prepare`], which folds every page before the
    /// chain is indexed. `Ok(false)` once the rollups hold the journal whole.
    pub(crate) async fn fold_journal_page(
        &self,
        lease: &mut WriterLease,
        rows: i64,
    ) -> Result<bool, sqlx::Error> {
        assert_eq!(
            lease.chain_id, self.chain_id,
            "writer lease locks chain {}, but this store folds chain {}",
            lease.chain_id, self.chain_id
        );
        let mut tx = lease.conn.begin().await?;
        tx.undo_off().await?;
        let folded: Option<JournalPosition> = sqlx::query_as(sql::STATS_BACKFILL)
            .bind(self.chain_id)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(after) = folded else {
            tx.commit().await?;
            return Ok(false);
        };
        let Some(through) = tx.page_end(self.chain_id, after, rows).await? else {
            sqlx::query(sql::STATS_FOLDED)
                .bind(self.chain_id)
                .bind(true)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(false);
        };
        tx.undo_drop(self.chain_id).await?;
        tx.fold(self.chain_id, Fold::Page { after, through }, &Measure::ALL)
            .await?;
        sqlx::query(sql::STATS_BACKFILLED)
            .bind(self.chain_id)
            .bind(through.block_number)
            .bind(through.log_index)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Declare the names this chain goes by in an ENS name, replacing whatever
    /// it declared before. On the writer lease's session like
    /// [`Self::prepare`], and for the same reason: the check-clear-write must
    /// not race another instance of this chain. A name another chain holds
    /// refuses the whole set, so a misconfigured deployment writes nothing
    /// rather than half.
    pub async fn set_chain_names(
        &self,
        lease: &mut WriterLease,
        names: &[ChainName],
    ) -> Result<(), ChainNamesError> {
        assert_eq!(
            lease.chain_id, self.chain_id,
            "writer lease locks chain {}, but this store names chain {}",
            lease.chain_id, self.chain_id
        );
        let mut wanted: Vec<String> =
            names.iter().map(|n| n.as_str().to_string()).collect();
        // Two chains that start together insert in one order, so neither
        // waits for a name while it holds one the other waits for.
        wanted.sort();
        wanted.dedup();

        let mut tx = lease.conn.begin().await?;
        let taken: Vec<(String, i64)> = sqlx::query_as(sql::CHAIN_NAMES_TAKEN)
            .bind(&wanted)
            .bind(self.chain_id)
            .fetch_all(&mut *tx)
            .await?;
        if let Some((name, chain_id)) = taken.into_iter().next() {
            return Err(ChainNamesError::Taken { name, chain_id });
        }
        sqlx::query(sql::CLEAR_CHAIN_NAMES)
            .bind(self.chain_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(sql::INSERT_CHAIN_NAMES)
            .bind(&wanted)
            .bind(self.chain_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Set when the report expires, as absolute Unix seconds: how a suite
    /// stands up an indexer that stopped reporting. Production writes
    /// validity through [`ChainWriter::set_chain_target`] and
    /// [`ChainWriter::touch_chain_target`], relative to the database's clock.
    #[cfg(feature = "test-helpers")]
    pub async fn set_chain_target_valid_until(&self, secs: u64) {
        sqlx::query(sql::SET_VALID_UNTIL)
            .bind(self.chain_id)
            .bind(i64::try_from(secs).unwrap_or(i64::MAX))
            .execute(&self.pool)
            .await
            .expect("the report's expiry is written");
    }

    /// Delete every row this chain has: the read model, the chain's row and
    /// its names. How a suite starts its chain from nothing.
    #[cfg(feature = "test-helpers")]
    pub async fn forget(&self) {
        let mut tx = self.pool.begin().await.expect("a transaction");
        tx.undo_off().await.expect("no undo is recorded");
        for statement in [sql::CLEAR_CHAIN, sql::FORGET_CHAIN, sql::CLEAR_CHAIN_NAMES] {
            sqlx::query(statement)
                .bind(self.chain_id)
                .execute(&mut *tx)
                .await
                .expect("the chain is forgotten");
        }
        tx.clear_rollups(self.chain_id)
            .await
            .expect("the chain's rollups are cleared");
        tx.commit().await.expect("the chain is forgotten");
    }

    /// Clear the chain's stats rollups and mark its journal unfolded, as a
    /// journal written before the rollups existed: the next
    /// [`Self::prepare`] folds it page by page.
    #[cfg(feature = "test-helpers")]
    pub async fn unfold(&self) {
        let mut tx = self.pool.begin().await.expect("a transaction");
        tx.undo_off().await.expect("no undo is recorded");
        tx.clear_rollups(self.chain_id)
            .await
            .expect("the chain's rollups are cleared");
        sqlx::query(sql::STATS_FOLDED)
            .bind(self.chain_id)
            .bind(false)
            .execute(&mut *tx)
            .await
            .expect("the journal is marked unfolded");
        tx.commit().await.expect("the chain is unfolded");
    }

    /// Fold the first `rows` rows of an unfolded journal, as a first start
    /// does, and stop there: a first start that ended between two pages.
    #[cfg(feature = "test-helpers")]
    pub async fn fold_one_page(&self, rows: i64) {
        let mut lease = self.acquire_writer().await.expect("the writer lease");
        let more = self
            .fold_journal_page(&mut lease, rows)
            .await
            .expect("a page of the journal is folded");
        assert!(more, "the journal had a page to fold");
        lease.release().await.expect("the lease goes back");
    }

    /// Drop the chain's cursor and keep everything else: an index that
    /// cannot say how far it got.
    #[cfg(feature = "test-helpers")]
    pub async fn forget_progress(&self) {
        sqlx::query(sql::FORGET_CURSOR)
            .bind(self.chain_id)
            .execute(&self.pool)
            .await
            .expect("the chain's cursor is dropped");
    }

    /// The last fully-processed block, if any window ever committed.
    pub async fn cursor(&self) -> Result<Option<u64>, sqlx::Error> {
        Ok(self.state().await?.position().cursor)
    }

    /// The cached deployment block of `contract` on this chain, if detected
    /// for it before.
    pub async fn deploy_block(
        &self,
        contract: Address,
    ) -> Result<Option<u64>, sqlx::Error> {
        Ok(block(self.state().await?.deploy_block_of(contract)))
    }
}

/// The right to write one chain, from [`ChainStore::prepare`]. The chain's
/// row names the writer generation that prepared it last, and a write lands
/// only while the row names this one: an instance whose lease was lost
/// cannot write over the chain of the instance that took it.
#[derive(Clone)]
pub struct ChainWriter {
    store: ChainStore,
    /// The generation `prepare` wrote into the chain's row.
    writer: i64,
    /// The referral splitters the chain's rows list, whose escrow deposits
    /// pair with their referrals.
    splitters: Splitters,
    /// The splitters the list adds to the ones the chain's rows were read
    /// from, until [`Self::backfill`] lists them.
    added: Vec<Splitter>,
}

impl ChainWriter {
    /// The splitters the list adds to an indexed chain, whose logs through
    /// the cursor [`Self::backfill`] takes in once the indexer read them.
    pub fn added_splitters(&self) -> &[Splitter] {
        &self.added
    }

    /// List the added splitters beside the chain's rows, with `events`, the
    /// logs they emitted from their starts through `cursor`, in chain order:
    /// their journal rows, every projection and the stats rollups rebuilt
    /// from the journal so the escrow deposits they sent pair with their
    /// referrals, and the protocol values withdrawn when one started by the
    /// cursor, so the next read names its bind fee. One transaction: a
    /// process that dies before it commits leaves the chain as it was, and
    /// the next start backfills again. Refused when the cursor moved since
    /// `cursor` was read. Returns whether the protocol values were
    /// withdrawn.
    pub async fn backfill(
        &self,
        cursor: Option<u64>,
        events: &[(NamesEvent, LogPosition)],
    ) -> Result<bool, BackfillError> {
        let mut window = self.begin_window().await?;
        let (addresses, starts): (Vec<Vec<u8>>, Vec<i64>) = self
            .added
            .iter()
            .map(|s| {
                (
                    s.address.to_vec(),
                    i64::try_from(s.from_block).unwrap_or(i64::MAX),
                )
            })
            .unzip();
        sqlx::query(sql::SET_SPLITTERS)
            .bind(self.store.chain_id)
            .bind(addresses)
            .bind(starts)
            .execute(&mut *window.tx)
            .await?;
        let started = cursor
            .is_some_and(|cursor| self.added.iter().any(|s| s.from_block <= cursor));
        window.backfill(cursor, events, started).await
    }

    /// The chain this writer writes, for reading it.
    pub fn store(&self) -> &ChainStore {
        &self.store
    }

    /// Record how far the chain itself has grown; `/v1/status` reports the
    /// gap between this and the cursor as lag. Best effort, outside any
    /// window.
    pub async fn set_chain_head(&self, head: u64) {
        let written = sqlx::query(sql::SET_CHAIN_HEAD)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(i64::try_from(head).unwrap_or(i64::MAX))
            .execute(&self.store.pool)
            .await;
        if let Err(error) = written {
            tracing::warn!(%error, "failed to record the chain head");
        }
    }

    /// Withdraw the chain's final block when it stands at `from` or above: a
    /// reorg replaced every kept block and the chain stops until a replay
    /// (`from` 0), or a poll behind the newest kept block matched only the
    /// kept block before `from`. Under the writer's claim; a failed write is
    /// an error, which the next such stop or poll retries, since the old
    /// block would go on being served as final.
    pub async fn clear_chain_final(&self, from: u64) -> Result<(), sqlx::Error> {
        sqlx::query(sql::CLEAR_CHAIN_FINAL)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(i64::try_from(from).unwrap_or(i64::MAX))
            .execute(&self.store.pool)
            .await
            .map(drop)
    }

    /// Record the newest block the chain's finality rule calls final; a
    /// reader that must not move on a reorg reads nothing above it. For a
    /// poll that commits no window, whose cursor already stands past it; a
    /// window records it with its cursor ([`Window::set_final`]). A block
    /// below the stored one leaves it: only a process start, a rollback below
    /// it ([`Window::roll_back`]), a stop for a replay, or a poll behind the
    /// newest kept block while it stands past the kept block that poll
    /// matched ([`Self::clear_chain_final`]) clears it. Best effort: a failed write
    /// leaves the older, lower block in place.
    pub async fn set_chain_final(&self, final_block: u64) {
        let written = sqlx::query(sql::SET_CHAIN_FINAL)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(i64::try_from(final_block).unwrap_or(i64::MAX))
            .execute(&self.store.pool)
            .await;
        if let Err(error) = written {
            tracing::warn!(%error, "failed to record the chain's final block");
        }
    }

    /// Record the block the cursor is actually chasing: the head minus the
    /// confirmation depth. For a poll whose cursor does not reach it in one
    /// window; a window that does records it with its cursor
    /// ([`Window::set_target`]).
    ///
    /// Separate from [`Self::set_chain_head`] because the two answer different
    /// questions. The head is how far the CHAIN has grown, which is what
    /// `/v1/status` reports. This is how far the indexer INTENDS to get, and
    /// it is the only honest thing to measure a cursor against: the cursor is
    /// never advanced past it, so a fully caught-up index sits exactly here
    /// and that far behind the head. Comparing the cursor to the head instead
    /// makes a healthy index look permanently late by that distance.
    ///
    /// Record the target, when it was reported, and how long readers may
    /// trust that report — `valid_for` from now, by the database's clock.
    /// One statement, so the three cannot disagree: a report must never
    /// vouch for a target write that failed, and no host's clock enters
    /// into it.
    ///
    /// Returns whether the write landed, so a caller renewing the report
    /// later in the same cycle can decline to vouch for a target that never
    /// made it.
    pub async fn set_chain_target(&self, target: u64, valid_for: Duration) -> bool {
        let written = sqlx::query(sql::SET_CHAIN_TARGET)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(i64::try_from(target).unwrap_or(i64::MAX))
            .bind(Self::valid_for_bind(valid_for))
            .execute(&self.store.pool)
            .await;
        match written {
            Ok(done) => done.rows_affected() == 1,
            Err(error) => {
                tracing::warn!(%error, "failed to record the chain target");
                false
            }
        }
    }

    /// Renew the report without moving the target. A long catch-up commits
    /// chunk by chunk under one target, and every committed chunk is proof
    /// that the loop is alive and the chain reachable; without this a healthy
    /// backfill would expire.
    pub async fn touch_chain_target(&self, valid_for: Duration) {
        let touched = sqlx::query(sql::TOUCH_CHAIN_TARGET)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(Self::valid_for_bind(valid_for))
            .execute(&self.store.pool)
            .await;
        if let Err(error) = touched {
            tracing::warn!(%error, "failed to renew the chain target's report");
        }
    }

    /// The validity the store will write for a report, in the whole seconds
    /// the SQL adds to its clock.
    fn valid_for_bind(valid_for: Duration) -> i64 {
        i64::try_from(valid_for.as_secs()).unwrap_or(i64::MAX)
    }

    /// Record (or clear, with `None`) the last window failure, so a stalled
    /// loop is visible in `/v1/status` instead of only in the logs. Best
    /// effort.
    pub async fn set_window_error(&self, error: Option<&str>) {
        let written = sqlx::query(sql::SET_WINDOW_ERROR)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(error)
            .execute(&self.store.pool)
            .await;
        if let Err(error) = written {
            tracing::warn!(%error, "failed to record the window error state");
        }
    }

    /// Cache a detected deployment block so a re-index does not redo the
    /// binary search. The chain's row names the contract it belongs to.
    pub async fn set_deploy_block(&self, block: u64) -> Result<(), ApplyError> {
        sqlx::query(sql::SET_DEPLOY_BLOCK)
            .bind(self.store.chain_id)
            .bind(self.writer)
            .bind(as_i64(block, "deployment block")?)
            .execute(&self.store.pool)
            .await?;
        Ok(())
    }

    /// Of `positions`, each a block and a log's index in it, the ones the
    /// journal holds no event at.
    pub async fn unjournaled(
        &self,
        positions: &[(u64, u64)],
    ) -> Result<Vec<(u64, u64)>, ApplyError> {
        let mut blocks = Vec::with_capacity(positions.len());
        let mut indexes = Vec::with_capacity(positions.len());
        for (block, index) in positions {
            blocks.push(as_i64(*block, "block number")?);
            indexes.push(as_i64(*index, "log index")?);
        }
        let absent: Vec<(i64, i64)> = sqlx::query_as(sql::UNJOURNALED)
            .bind(self.store.chain_id)
            .bind(blocks)
            .bind(indexes)
            .fetch_all(&self.store.pool)
            .await?;
        // Each came from a `u64`.
        Ok(absent
            .into_iter()
            .map(|(block, index)| (block.unsigned_abs(), index.unsigned_abs()))
            .collect())
    }

    /// The block hashes kept for this chain, newest first: the last block of
    /// each committed window, as deep as [`Window::record_block`] keeps them.
    pub async fn kept_blocks(&self) -> Result<Vec<KeptBlock>, sqlx::Error> {
        sqlx::query_as(sql::KEPT_BLOCKS)
            .bind(self.store.chain_id)
            .fetch_all(&self.store.pool)
            .await
    }

    /// Open a window. Everything applied through it commits atomically
    /// with the cursor when [`Window::commit`] runs, or not at all. It
    /// records no undo: no rollback undoes it.
    pub async fn begin_window(&self) -> Result<Window, WindowError> {
        let mut window = self.hold_window().await?;
        window.tx.undo_off().await?;
        Ok(window)
    }

    /// Open the window from the chain's cursor through block `through`, past
    /// it, as [`Self::begin_window`] does, and record what its writes replace.
    pub async fn begin_recorded(&self, through: u64) -> Result<Window, WindowError> {
        let through = i64::try_from(through).unwrap_or(i64::MAX);
        let mut window = self.hold_window().await?;
        window.tx.undo_record(window.chain_id, through).await?;
        Ok(window)
    }

    /// A transaction that holds the chain's row under this writer.
    async fn hold_window(&self) -> Result<Window, WindowError> {
        let chain_id = self.store.chain_id;
        let mut tx = self.store.pool.begin().await?;
        let held: Option<bool> = sqlx::query_scalar(sql::HOLD_CHAIN)
            .bind(chain_id)
            .bind(self.writer)
            .fetch_optional(&mut *tx)
            .await?;
        if held.is_none() {
            return Err(Superseded { chain_id }.into());
        }
        Ok(Window {
            tx,
            chain_id,
            bind: None,
            splitters: self.splitters.clone(),
            deposit: None,
            fresh_blocks: Vec::new(),
            fresh_logs: Vec::new(),
        })
    }
}

/// `value` as the `i64` Postgres stores, refused when it does not fit.
pub fn as_i64(value: u64, what: &'static str) -> Result<i64, ApplyError> {
    i64::try_from(value).map_err(|_| ApplyError::OutOfRange { what, value })
}

/// A block whose hash the store kept, as a window committed through it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct KeptBlock {
    /// Its number.
    pub block_number: i64,
    /// Its hash, as the chain answered when the window committed.
    pub block_hash: B256,
}

impl KeptBlock {
    /// Its number as a block number, which the store keeps non-negative.
    pub fn number(&self) -> Result<u64, TryFromIntError> {
        u64::try_from(self.block_number)
    }
}

/// Where a log sat, in the columns the store keeps it in.
pub struct Position {
    pub(crate) block: i64,
    pub(crate) log_index: i64,
    pub(crate) tx_hash: B256,
    pub(crate) block_time: i64,
}

impl Position {
    fn of(pos: &LogPosition) -> Result<Self, ApplyError> {
        Ok(Self {
            block: as_i64(pos.block_number, "block number")?,
            log_index: as_i64(pos.log_index, "log index")?,
            tx_hash: pos.tx_hash,
            block_time: as_i64(pos.block_time, "block timestamp")?,
        })
    }
}

/// One open window: a transaction that only knows how to apply events
/// and how to commit together with the cursor. That the cursor cannot be
/// left behind — or advanced without its writes — is not a convention here,
/// it is the shape of the API.
pub struct Window {
    tx: Transaction<'static, Postgres>,
    chain_id: i64,
    /// The last bind this window took up, applied or replayed. A bind's
    /// `CeremonyBound` and `BindFeePaid` follow its `IdentityBound` in the
    /// same transaction, and a window holds whole blocks.
    bind: Option<history::Bind>,
    /// The referral splitters, whose escrow deposits pair with their
    /// referrals.
    splitters: Splitters,
    /// The splitter's last deposit this window took up, for the paid
    /// `Referred` after it in the same transaction.
    deposit: Option<referrals::Deposit>,
    /// The blocks and log indexes of the journal rows this window added,
    /// pairwise: what its commit folds into the stats rollups.
    fresh_blocks: Vec<i64>,
    fresh_logs: Vec<i64>,
}

impl Window {
    /// Advance the cursor and commit everything applied so far as one
    /// transaction: the cursor and the writes it stands for land together or
    /// not at all.
    pub async fn commit(mut self, through_block: u64) -> Result<(), ApplyError> {
        if !self.fresh_blocks.is_empty() {
            let fresh = Fold::Window {
                blocks: &self.fresh_blocks,
                logs: &self.fresh_logs,
            };
            self.tx.fold(self.chain_id, fresh, &Measure::ALL).await?;
        }
        sqlx::query(sql::SET_CURSOR)
            .bind(self.chain_id)
            .bind(as_i64(through_block, "block")?)
            .execute(&mut *self.tx)
            .await?;
        Ok(self.tx.commit().await?)
    }

    /// Record the chain's final block with this window's cursor; a block
    /// below the stored one leaves it.
    pub async fn set_final(&mut self, final_block: u64) -> Result<(), ApplyError> {
        sqlx::query(sql::SET_WINDOW_FINAL)
            .bind(self.chain_id)
            .bind(as_i64(final_block, "final block")?)
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Record the target this window reaches, and a report good for
    /// `valid_for` from its start, with the window's cursor: a reader sees
    /// the target move and the blocks up to it at once.
    pub async fn set_target(
        &mut self,
        target: u64,
        valid_for: Duration,
    ) -> Result<(), ApplyError> {
        sqlx::query(sql::SET_WINDOW_TARGET)
            .bind(self.chain_id)
            .bind(as_i64(target, "target")?)
            .bind(ChainWriter::valid_for_bind(valid_for))
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Store the protocol values read for this window, in place of the
    /// last ones.
    pub async fn set_protocol(&mut self, protocol: &Protocol) -> Result<(), ApplyError> {
        sqlx::query(sql::SET_PROTOCOL)
            .bind(self.chain_id)
            .bind(as_i64(protocol.block, "protocol block")?)
            .bind(protocol.operation_domain)
            .bind(protocol.node_keyed)
            .bind(protocol.proof_verifier)
            .bind(protocol.bind_fee.map(|fee| fee.to_string()))
            .bind(protocol.share_bps.map(i32::from))
            .bind(protocol.source_fee_recipient)
            .bind(Json(&protocol.platforms))
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Withdraw the stored protocol values: a change was indexed that no
    /// read has taken in, so `/v1/status` serves none until one does.
    pub async fn clear_protocol(&mut self) -> Result<(), ApplyError> {
        sqlx::query(sql::CLEAR_PROTOCOL)
            .bind(self.chain_id)
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Keep `hash` as block `number`'s, the last block this window commits
    /// through, for the next cycle's comparison with the chain. Older hashes
    /// go but the newest at or `depth` blocks below the chain's final block,
    /// and with them the undo through it.
    pub async fn record_block(
        &mut self,
        number: u64,
        hash: B256,
        depth: u64,
    ) -> Result<(), ApplyError> {
        sqlx::query(sql::RECORD_BLOCK)
            .bind(self.chain_id)
            .bind(as_i64(number, "block")?)
            .bind(hash)
            .bind(as_i64(depth, "reorg depth")?)
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Roll the chain back to block `to` and commit: the journal and kept
    /// hashes above it go, every projection and the stats rollups stand as
    /// they did at `to`, the protocol values are withdrawn until the next
    /// read, and the cursor moves to `to`. By the undo of the windows above
    /// `to` where it covers every one, else by [`Self::rebuild`]. One
    /// transaction, so a reader sees the index before the rollback or after
    /// it, never between.
    pub async fn roll_back(mut self, to: u64) -> Result<(), ApplyError> {
        let block = as_i64(to, "block")?;
        let Some(rows) = self.tx.undo_covered(self.chain_id, block).await? else {
            tracing::info!(
                chain_id = self.chain_id,
                to,
                "rolling back by a replay of the journal: the undo doesn't reach the block"
            );
            return self.rebuild(to).await;
        };
        tracing::info!(
            chain_id = self.chain_id,
            to,
            rows,
            "rolling back by the undo"
        );
        self.tx.undo_off().await?;
        self.tx.undo_to(self.chain_id, block).await?;
        self.rolled_back(block).await
    }

    /// What a rollback to block `to` ends with: the protocol values
    /// withdrawn, the cursor moved, and the commit.
    async fn rolled_back(mut self, to: i64) -> Result<(), ApplyError> {
        sqlx::query(sql::CLEAR_PROTOCOL)
            .bind(self.chain_id)
            .execute(&mut *self.tx)
            .await?;
        sqlx::query(sql::SET_CURSOR)
            .bind(self.chain_id)
            .bind(to)
            .execute(&mut *self.tx)
            .await?;
        Ok(self.tx.commit().await?)
    }

    /// Roll the chain back to block `to`, its cursor or below, as
    /// [`Self::roll_back`] does, with every projection and the stats rollups
    /// rebuilt from the journal that remains. Drops the chain's undo.
    async fn rebuild(mut self, to: u64) -> Result<(), ApplyError> {
        let to = as_i64(to, "block")?;
        self.tx.undo_off().await?;
        self.tx.undo_drop(self.chain_id).await?;
        sqlx::query(sql::ROLL_BACK_CHAIN)
            .bind(self.chain_id)
            .bind(to)
            .execute(&mut *self.tx)
            .await?;
        let mut after = JournalPosition::START;
        loop {
            let rows: Vec<JournalRow> = sqlx::query_as(sql::JOURNAL_PAGE)
                .bind(self.chain_id)
                .bind(after.block_number)
                .bind(after.log_index)
                .bind(FOLD_PAGE)
                .fetch_all(&mut *self.tx)
                .await?;
            let Some(last) = rows.last() else { break };
            after = JournalPosition {
                block_number: last.block_number,
                log_index: last.log_index,
            };
            for row in &rows {
                let event = NamesEvent::try_from(&row.event)?;
                self.replay(&event, &row.position()).await?;
            }
        }
        // After the replay, which touches no rollup: the lock it takes holds
        // off every other chain's fold until this transaction commits.
        let wallets = self.tx.take_back_rollups(self.chain_id).await?;
        let mut after = JournalPosition::START;
        while let Some(through) =
            self.tx.page_end(self.chain_id, after, FOLD_PAGE).await?
        {
            let page = Fold::Page { after, through };
            self.tx.fold(self.chain_id, page, &Measure::ALL).await?;
            after = through;
        }
        // After the fold, so a wallet's rows that stay are not written.
        self.tx.correct_across(self.chain_id, &wallets).await?;
        // The whole journal is folded now: a backfill that was under way
        // would fold its rows a second time.
        sqlx::query(sql::STATS_FOLDED)
            .bind(self.chain_id)
            .bind(true)
            .execute(&mut *self.tx)
            .await?;
        self.rolled_back(to).await
    }

    /// Take in the logs splitters added to an indexed chain emitted through
    /// `cursor`, as [`ChainWriter::backfill`] does, and commit. When one
    /// `started` by the cursor, the journal gains their rows and everything
    /// is rebuilt from it at the cursor ([`Self::rebuild`]), which also withdraws
    /// the protocol values: the stats fold reads the list, so rollups folded
    /// without it count the splitter as a user. Returns whether the values
    /// were withdrawn.
    async fn backfill(
        mut self,
        cursor: Option<u64>,
        events: &[(NamesEvent, LogPosition)],
        started: bool,
    ) -> Result<bool, BackfillError> {
        let stored: Option<i64> = sqlx::query_scalar(sql::CHAIN_CURSOR)
            .bind(self.chain_id)
            .fetch_one(&mut *self.tx)
            .await?;
        let stored = stored.and_then(|cursor| u64::try_from(cursor).ok());
        if stored != cursor {
            return Err(BackfillError::CursorMoved {
                read: cursor,
                stored,
            });
        }
        let Some(cursor) = cursor.filter(|_| started) else {
            self.tx.commit().await?;
            return Ok(false);
        };
        for (event, pos) in events {
            let at = Position::of(pos)?;
            let involvement = self.involvement(event, &at).await?;
            let row = EventColumns::of(event, involvement.handle_node)?;
            row.journal(&mut self.tx, self.chain_id, &at).await?;
        }
        self.rebuild(cursor).await?;
        Ok(true)
    }

    /// Apply a journaled event's projection writes again, as a rollback
    /// rebuilds them: everything [`Self::apply`] does but the journal row.
    async fn replay(
        &mut self,
        event: &NamesEvent,
        at: &Position,
    ) -> Result<(), ApplyError> {
        let involvement = self.involvement(event, at).await?;
        let deposit = self.deposit(event, at)?;
        self.project(event, at, involvement, deposit).await
    }

    /// Apply one decoded event: journal row, projection writes in the order
    /// the contract wrote its own storage, and the rows that put the event in
    /// the histories of the addresses and the handle it involves. `Ok(false)`
    /// means the journal already held this (chain, block, log) — an earlier
    /// window applied it and committed — so the projections were left alone
    /// and the caller should not count it as new.
    pub async fn apply(
        &mut self,
        event: &NamesEvent,
        pos: &LogPosition,
    ) -> Result<bool, ApplyError> {
        let chain_id = self.chain_id;
        let at = Position::of(pos)?;

        // Read before the projections move: a bind's previous holders are the
        // rows it is about to overwrite, and the journal row files the event
        // under the handle it concerns.
        let involvement = self.involvement(event, &at).await?;
        let deposit = self.deposit(event, &at)?;

        let row = EventColumns::of(event, involvement.handle_node)?;
        if !row.journal(&mut self.tx, chain_id, &at).await? {
            // Running the projection writes again would double-count every
            // escrowed amount, so the journal's conflict is the one
            // idempotency gate for everything.
            return Ok(false);
        }
        self.fresh_blocks.push(at.block);
        self.fresh_logs.push(at.log_index);
        self.project(event, &at, involvement, deposit).await?;
        Ok(true)
    }

    /// The projection writes of `event` at `at`, in the order the contract
    /// wrote its own storage, and the rows that put it in the histories of
    /// the addresses and the handle it involves.
    async fn project(
        &mut self,
        event: &NamesEvent,
        at: &Position,
        involvement: Involvement,
        deposit: Option<ShareMove>,
    ) -> Result<(), ApplyError> {
        let chain_id = self.chain_id;
        match event {
            NamesEvent::IdentityBound {
                holder,
                id_node,
                handle_node,
                platform_id,
                observed_at,
                ceremony_version,
            } => {
                let observed = as_i64(*observed_at, "observedAt")?;
                sqlx::query(sql::UPSERT_ID)
                    .bind(chain_id)
                    .bind(id_node)
                    .bind(platform_id)
                    .bind(holder)
                    .bind(observed)
                    .bind(i64::from(*ceremony_version))
                    .bind(handle_node)
                    .execute(&mut *self.tx)
                    .await?;
                sqlx::query(sql::UPSERT_HANDLE)
                    .bind(chain_id)
                    .bind(handle_node)
                    .bind(platform_id)
                    .bind(holder)
                    .bind(observed)
                    .bind(i64::from(*ceremony_version))
                    .bind(id_node)
                    .bind(at.block)
                    .execute(&mut *self.tx)
                    .await?;
            }

            // Its text goes beside its node with the histories; it moves
            // nothing else.
            NamesEvent::HandleRevealed { .. } => {}

            // The holder's one name, on whichever platform: a name on
            // another platform is replaced, and the contract logs no
            // HandleUnpublished for it.
            NamesEvent::HandlePublished {
                holder,
                platform_id,
                handle_node,
                ..
            } => {
                sqlx::query(sql::PUBLISH)
                    .bind(chain_id)
                    .bind(holder)
                    .bind(platform_id)
                    .bind(handle_node)
                    .execute(&mut *self.tx)
                    .await?;
            }

            NamesEvent::HandleRetired {
                platform_id: _,
                handle_node,
                holder: _,
            } => {
                sqlx::query(sql::RETIRE_HANDLE)
                    .bind(chain_id)
                    .bind(handle_node)
                    .bind(at.block)
                    .execute(&mut *self.tx)
                    .await?;
            }

            NamesEvent::HandleUnpublished { holder } => {
                sqlx::query(sql::WITHDRAW_NAME)
                    .bind(chain_id)
                    .bind(holder)
                    .execute(&mut *self.tx)
                    .await?;
            }

            // No projection of their own: nothing resolves by a ceremony's
            // client or a bind's fee, and the journal and histories hold
            // them. The Proof Verifier, the splitter's fee and the escrow's
            // source fees are protocol values, which the window reads from
            // the contracts after their events ([`Window::set_protocol`]).
            NamesEvent::CeremonyBound { .. }
            | NamesEvent::BindFeePaid { .. }
            | NamesEvent::ProofVerifierConfigured { .. }
            | NamesEvent::BindFeeSet { .. }
            | NamesEvent::SourceFeeSet { .. }
            | NamesEvent::SourceFeeRecipientSet { .. } => {}

            NamesEvent::Escrow(escrow) => {
                self.book_escrow(escrow, at).await?;
                self.settle_referrals(escrow).await?;
            }

            NamesEvent::Referred { .. } => {
                self.book_referral(event, deposit, at).await?;
            }
        }

        self.record(involvement, at).await
    }
}

// ─── The read statements ────────────────────────────────────────────────────
// Each read over the big tables composes its WHERE clause per request, so
// every shape is its own prepared statement with its own plan. A fixed
// `($1 IS NULL OR col = $1)` would not do: the generic plan a prepared
// statement settles on cannot drop the branch, and the index the lookup was
// written for goes unused. The builders take a prefix so the plan test can
// put `EXPLAIN` in front of the exact statement the store runs.

/// A statement a lookup builds for its request shape.
pub type Statement = QueryBuilder<'static, Postgres>;

/// A read over `holder`'s handles, opened with `h`: each node it holds once,
/// from the first chain it holds it on, up to `upto` when given. Picking the
/// node once here keeps the read linear in the holder's handles; a join over
/// them pairs each with every other.
pub fn holder_nodes(prefix: &str, holder: Address, upto: Option<B256>) -> Statement {
    let mut statement = QueryBuilder::new(format!("{prefix}{}", sql::HOLDER_NODES));
    statement.push_bind(holder);
    if let Some(node) = upto {
        statement.push(" AND handle_node <= ").push_bind(node);
    }
    statement.push(" ORDER BY handle_node, chain_id)\n");
    statement
}
