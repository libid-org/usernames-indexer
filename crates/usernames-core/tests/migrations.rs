//! The schema on databases of their own: the migrations build an empty one,
//! a database an earlier release built takes the later ones in place, one
//! that applied a later migration is taken, and one that applied another
//! `001` is refused untouched. A v0.17.1 writer still writes the migrated
//! tables, and the chain's first start sets what it left out.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it; each
//! test creates and drops its own database there.

use std::{
    borrow::Cow,
    fs,
    path::Path,
    str::FromStr,
};

use alloy::{
    hex,
    primitives::{
        Address,
        B256,
        U256,
    },
};
use sqlx::{
    migrate::{
        MigrateError,
        Migration,
        MigrationType,
        Migrator,
    },
    postgres::PgConnectOptions,
    ConnectOptions,
    Executor,
    PgPool,
};
use usernames_core::{
    chain::{
        Contracts,
        Splitter,
        Splitters,
    },
    db::{
        connect_and_migrate,
        journal::EventColumns,
        sql::JOURNAL_PAGE,
        ChainStore,
        MIGRATOR,
        STATS_RULE,
    },
    events::{
        EscrowEvent,
        NamesEvent,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    ChainId,
    Events,
    Seed,
    Writes,
};

/// One chain as v0.17.1's indexer left it on the schema of migration 001.
const V0_17_1_INDEX: &str = include_str!("fixtures/v0_17_1_index.sql");
/// Fees v0.17.1 folded on the fixture's chain, its splitter's among them.
const V0_17_1_SPLITTER_FEES: &str = include_str!("fixtures/v0_17_1_splitter_fees.sql");
/// The fixture chain's registry, escrow and referral splitter.
const FIXTURE_REGISTRY: Address = Address::repeat_byte(0x1D);
const FIXTURE_ESCROW: Address = Address::repeat_byte(0xE5);
const FIXTURE_SPLITTER: Address = Address::repeat_byte(0x5B);
/// The fixture's chain.
const UPGRADED_CHAIN: i64 = ChainId::MigrationsUpgradedChain.row();
/// v0.17.1's statement that writes a bind into `names.handles`.
const V0_17_1_UPSERT_HANDLE: &str =
    include_str!("fixtures/v0_17_1_writes/upsert_handle.sql");
/// v0.17.1's statement that records a referral, which 0.17.2 and 0.20.0
/// keep.
const V0_17_1_RECORD_REFERRAL: &str =
    include_str!("fixtures/v0_17_1_writes/record_referral.sql");
/// v0.17.1's statement that journals an event.
const V0_17_1_JOURNAL_EVENT: &str =
    include_str!("fixtures/v0_17_1_writes/journal_event.sql");
/// Every statement of v0.17.1 that writes the read model, one file each, and
/// the parts its stats fold is composed of. Regenerate: for each file
/// `git grep -l -i -E "(insert into|update names|delete from)" v0.17.1 --
/// crates/usernames-core/sql` lists, and `stats_fold_window.sql`,
/// `stats_fold_page.sql` and `stats_fold_facts.sql`, `git show
/// v0.17.1:<file>` into this folder under its base name.
const V0_17_1_WRITES: &str = "tests/fixtures/v0_17_1_writes";
/// v0.17.1's stats fold: either head, what the rows count, then the fold.
const V0_17_1_FOLD_HEADS: [&str; 2] = ["stats_fold_window.sql", "stats_fold_page.sql"];
const V0_17_1_FOLD_PARTS: [&str; 2] = ["stats_fold_facts.sql", "stats_fold.sql"];
/// sqlx's checksum (SHA-384) of each migration a released database applied:
/// 001 from v0.17.1 on, 002 as v0.19.1 carries it, 003-006 as v0.20.0 carries
/// them. A build whose copy differs refuses that database, which
/// `ignore_missing` does not cover.
const RELEASED_CHECKSUMS: [(i64, &str); 6] = [
    (
        1,
        "dde811d1b7e2bfcb38f06e655c8afdee9605b7bff43da36b0ab68ce8933d23f683af969ba2e7e17fbe88ddd1b2c7098c",
    ),
    (
        2,
        "9006893f3c9475d53f58ffd0bff3bd9caeaa326ad357cc9dc34a6cbd7f0fff25e18d6600e31762dcc5bed72ee03df026",
    ),
    (
        3,
        "e189bcbf07bb06b9c059f043a62299ef0a2f1ab12d06b4303efe31e3df525f7f0308f4fa547b4deb8306acbd39a31afb",
    ),
    (
        4,
        "7235bdef164ba22fa13b14231cd7af98c30cfac8203860afda8325c3f87bee2733354052009be2117b769a2b328559d2",
    ),
    (
        5,
        "88c50f91d2b055dea40c1f13c04ea1919ae3d25087d08ff66db4eb48e77c08fa6c47a2c3cfb5774bf7aa38eddd19b1b8",
    ),
    (
        6,
        "22657b65ed61965749a09cecedf89179341468f2917bedc71df9996f1dbf85ebc529d11b465352b6f573a9294b1b244f",
    ),
];

/// A database of one test's own, created empty.
struct Empty {
    server: PgPool,
    name: &'static str,
    options: PgConnectOptions,
}

impl Empty {
    /// The database `name`, emptied of what an earlier run left.
    async fn open(name: &'static str) -> Self {
        let url = database_url();
        let server = PgPool::connect(&url).await.expect("connecting");
        server
            .execute(format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)").as_str())
            .await
            .expect("dropping the earlier run's database");
        server
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .expect("creating the database");
        let options = PgConnectOptions::from_str(&url)
            .expect("DATABASE_URL")
            .database(name);
        Self {
            server,
            name,
            options,
        }
    }

    /// A new pool on the database.
    async fn pool(&self) -> PgPool {
        PgPool::connect_with(self.options.clone())
            .await
            .expect("connecting to the test's database")
    }

    /// Drop the database.
    async fn close(self) {
        let name = self.name;
        self.server
            .execute(format!("DROP DATABASE {name} WITH (FORCE)").as_str())
            .await
            .expect("dropping the database");
    }
}

/// Migrations a database applied before this build runs on it: stand-ins of
/// `versions` with a `001` no release applied ([`Release::of`]), or this
/// build's own `001` alone, as every release from v0.17.1 to v0.18.1 applied
/// it ([`Release::first_of_this_build`]).
struct Release(Migrator);

impl Release {
    fn of(versions: &[i64]) -> Self {
        let migrations = versions
            .iter()
            .map(|&version| {
                let sql = match version {
                    1 => "CREATE SCHEMA names",
                    _ => "SELECT 1",
                };
                Migration::new(
                    version,
                    Cow::Borrowed("another release"),
                    MigrationType::Simple,
                    Cow::Borrowed(sql),
                    false,
                )
            })
            .collect::<Vec<_>>();
        Self(Migrator {
            migrations: Cow::Owned(migrations),
            ..Migrator::DEFAULT
        })
    }

    /// The first migration of this build alone: the schema v0.17.1 and
    /// every release before the second migration built.
    fn first_of_this_build() -> Self {
        let first = MIGRATOR
            .migrations
            .iter()
            .filter(|migration| migration.version == 1)
            .cloned()
            .collect::<Vec<_>>();
        Self(Migrator {
            migrations: Cow::Owned(first),
            ..Migrator::DEFAULT
        })
    }

    /// This build's migrations up to `last`: a release before the later
    /// ones.
    fn of_this_build_to(last: i64) -> Self {
        let migrations = MIGRATOR
            .migrations
            .iter()
            .filter(|migration| migration.version <= last)
            .cloned()
            .collect::<Vec<_>>();
        Self(Migrator {
            migrations: Cow::Owned(migrations),
            ..Migrator::DEFAULT
        })
    }

    /// The database as this release migrated it.
    async fn migrate(&self, pool: &PgPool) {
        self.0
            .run(pool)
            .await
            .expect("the other release's migrations");
    }
}

/// What a test reads of a database's schema.
trait Schema {
    /// The migration versions the database applied.
    async fn applied(&self) -> Vec<i64>;
    /// Whether this build's tables exist.
    async fn built(&self) -> bool;
    /// Each table's name, then its rows, in an order that does not depend
    /// on the order its columns were added in.
    async fn contents(&self) -> Vec<String>;
    /// Each chain, the fold rule its rollups hold its journal by, and
    /// whether its writer last checked it.
    async fn stats_rules(&self) -> Vec<(i64, i32, bool)>;
    /// Each listed splitter: its chain, address and first block.
    async fn listed_splitters(&self) -> Vec<(i64, Vec<u8>, i64)>;
    /// The fixture chain's daily rows of `measure`.
    async fn measure_counts(&self, measure: &str) -> Vec<CountRow>;
    /// The fixture chain's all-time rows of `measure`.
    async fn measure_totals(&self, measure: &str) -> Vec<TotalRow>;
}

/// A daily rollup row: key, day, count, amount, wallets and new wallets.
type CountRow = (Vec<u8>, i64, i64, String, i64, i64);
/// An all-time rollup row: key, count, amount and wallets.
type TotalRow = (Vec<u8>, i64, String, i64);

impl Schema for PgPool {
    async fn applied(&self) -> Vec<i64> {
        sqlx::query_scalar(include_str!("sql/applied_migrations.sql"))
            .fetch_all(self)
            .await
            .expect("the applied migrations")
    }

    async fn built(&self) -> bool {
        sqlx::query_scalar(include_str!("sql/chains_exists.sql"))
            .fetch_one(self)
            .await
            .expect("whether names.chains exists")
    }

    async fn contents(&self) -> Vec<String> {
        let mut contents = Vec::new();
        let tables: Vec<String> =
            sqlx::query_scalar(include_str!("sql/names_tables.sql"))
                .fetch_all(self)
                .await
                .expect("the tables");
        for table in tables {
            let rows = include_str!("sql/table_rows.sql").replace("{table}", &table);
            let rows: Vec<String> = sqlx::query_scalar(&rows)
                .fetch_all(self)
                .await
                .expect("a table's rows");
            contents.push(table);
            contents.extend(rows);
        }
        contents
    }

    async fn stats_rules(&self) -> Vec<(i64, i32, bool)> {
        sqlx::query_as(include_str!("sql/stats_rules.sql"))
            .fetch_all(self)
            .await
            .expect("the fold rules")
    }

    async fn listed_splitters(&self) -> Vec<(i64, Vec<u8>, i64)> {
        sqlx::query_as(include_str!("sql/listed_splitters.sql"))
            .fetch_all(self)
            .await
            .expect("the listed splitters")
    }

    async fn measure_counts(&self, measure: &str) -> Vec<CountRow> {
        sqlx::query_as(include_str!("sql/measure_counts.sql"))
            .bind(UPGRADED_CHAIN)
            .bind(measure)
            .fetch_all(self)
            .await
            .expect("the measure's daily rows")
    }

    async fn measure_totals(&self, measure: &str) -> Vec<TotalRow> {
        sqlx::query_as(include_str!("sql/measure_totals.sql"))
            .bind(UPGRADED_CHAIN)
            .bind(measure)
            .fetch_all(self)
            .await
            .expect("the measure's all-time rows")
    }
}

/// The writes of v0_17_1_index.sql's chain.
trait FixtureChain {
    /// The fixture's chain written fresh by this build, block by block as
    /// the fixture's header lists it.
    async fn index_the_fixture_chain(&self);
}

impl FixtureChain for PgPool {
    async fn index_the_fixture_chain(&self) {
        let store = ChainStore::new(self.clone(), UPGRADED_CHAIN);
        let writer = store.writer().await;
        let (x, github) = (KnownPlatform::X, KnownPlatform::GitHub);
        let alice = Address::repeat_byte(0xA1);
        let bob = Address::repeat_byte(0xB2);
        let carol = Address::repeat_byte(0xC3);
        let dave = Address::repeat_byte(0xD4);
        let mut rename = vec![
            NamesEvent::retire(x, "alice_1", alice),
            NamesEvent::unpublish(alice),
        ];
        rename.extend(NamesEvent::bind(alice, x, "111", "alice_2", 2500, true));
        let blocks = [
            NamesEvent::bind(alice, x, "111", "alice_1", 1000, true),
            NamesEvent::bind(bob, github, "9001", "bob_gh", 1000, false),
            NamesEvent::bind(alice, x, "111", "alice_1", 1500, true),
            NamesEvent::bind(carol, x, "333", "popular", 1000, false),
            NamesEvent::bind(dave, x, "444", "popular", 2000, false),
            rename,
            vec![NamesEvent::retire(github, "bob_gh", bob)],
            NamesEvent::bind(dave, x, "444", "popular", 3000, true),
        ];
        for (block, events) in (1u64..).zip(blocks) {
            writer.apply_tx(block, events).await;
        }
    }
}

#[tokio::test]
async fn two_first_starts_on_an_empty_database_build_it_once() {
    let db = Empty::open("usernames_migrations_first_starts").await;
    let (a, b) = (db.pool().await, db.pool().await);

    let (built_a, built_b) = tokio::join!(MIGRATOR.run(&a), MIGRATOR.run(&b));
    built_a.expect("the first start");
    built_b.expect("the second start");
    MIGRATOR.run(&a).await.expect("a restart");

    assert_eq!(a.applied().await, [1, 2, 3, 4, 5, 6, 7]);
    assert!(a.built().await);
    db.close().await;
}

/// A newer release on another chain applied a migration this build lacks:
/// this build still migrates and starts its chain. Break: run sqlx's default
/// migrator, which refuses the database with `VersionMissing(99)`.
#[tokio::test]
async fn a_database_a_later_release_migrated_still_starts_this_build() {
    let db = Empty::open("usernames_migrations_later").await;
    let pool = db.pool().await;
    let mut later = MIGRATOR.migrations.to_vec();
    later.push(Migration::new(
        99,
        Cow::Borrowed("a later release"),
        MigrationType::Simple,
        Cow::Borrowed("SELECT 1"),
        false,
    ));
    Release(Migrator {
        migrations: Cow::Owned(later),
        ..Migrator::DEFAULT
    })
    .migrate(&pool)
    .await;

    MIGRATOR.run(&pool).await.expect("this build's migrations");
    let url = database_url();
    let url = PgConnectOptions::from_str(&url)
        .expect("DATABASE_URL")
        .database(db.name);
    let started = connect_and_migrate(url.to_url_lossy().as_ref())
        .await
        .expect("this build's start");
    ChainStore::new(started.clone(), UPGRADED_CHAIN)
        .writer()
        .await;

    let versions: Vec<i64> = MIGRATOR
        .migrations
        .iter()
        .map(|migration| migration.version)
        .chain([99])
        .collect();
    assert_eq!(pool.applied().await, versions);
    started.close().await;
    pool.close().await;
    db.close().await;
}

/// v0.17.1 ran sqlx's default migrator over its `001` alone: on a database
/// this build migrated it refuses to start, so no v0.17.1 starts after 002.
#[tokio::test]
async fn v0_17_1_refuses_a_database_this_build_migrated() {
    let db = Empty::open("usernames_migrations_v0_17_1_after").await;
    let pool = db.pool().await;
    MIGRATOR.run(&pool).await.expect("this build's migrations");

    assert!(matches!(
        Release::first_of_this_build().0.run(&pool).await,
        Err(MigrateError::VersionMissing(2))
    ));
    pool.close().await;
    db.close().await;
}

/// Each of v0.17.1's writes still parses and plans against the migrated
/// tables, so every column it names exists, and each insert names every
/// column that has neither a default nor a NULL. Break: add a column
/// v0.17.1 does not write as `NOT NULL` with no default.
#[tokio::test]
async fn every_v0_17_1_write_plans_on_the_migrated_tables() {
    let db = Empty::open("usernames_migrations_v0_17_1_writes").await;
    let pool = db.pool().await;
    MIGRATOR.run(&pool).await.expect("this build's migrations");
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join(V0_17_1_WRITES);
    let read =
        |name: &str| fs::read_to_string(folder.join(name)).expect("a v0.17.1 statement");
    let parts: Vec<String> = V0_17_1_FOLD_PARTS.iter().map(|part| read(part)).collect();
    let mut statements: Vec<(String, String)> = V0_17_1_FOLD_HEADS
        .iter()
        .map(|head| {
            (
                format!("{head} + fold"),
                [read(head), parts.concat()].concat(),
            )
        })
        .collect();
    for file in fs::read_dir(&folder).expect("the fixture folder") {
        let name = file
            .expect("a fixture file")
            .file_name()
            .to_string_lossy()
            .into_owned();
        if !V0_17_1_FOLD_HEADS.contains(&name.as_str())
            && !V0_17_1_FOLD_PARTS.contains(&name.as_str())
        {
            statements.push((name.clone(), read(&name)));
        }
    }
    let mut inserts = 0;
    for (name, statement) in &statements {
        pool.describe(statement)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        for insert in Insert::all(statement) {
            let required: Vec<String> =
                sqlx::query_scalar(include_str!("sql/required_columns.sql"))
                    .bind(insert.table)
                    .fetch_all(&pool)
                    .await
                    .expect("the table's required columns");
            let missing: Vec<&String> = required
                .iter()
                .filter(|column| !insert.columns.contains(&column.as_str()))
                .collect();
            assert!(
                missing.is_empty(),
                "{name} leaves out {}.{missing:?}",
                insert.table
            );
            inserts += 1;
        }
    }
    assert_eq!(statements.len(), 37);
    assert_eq!(inserts, 19);
    pool.close().await;
    db.close().await;
}

/// A v0.17.1 pod still running when 002 applied keeps writing its chain,
/// with no block on the handles it adds: the chain's first start on this
/// build sets each from the journal, as a fresh index has them. Breaks: keep
/// 002's `SET NOT NULL`, and the v0.17.1 writes fail; skip the start's fill,
/// and the blocks stay NULL.
#[tokio::test]
async fn handles_v0_17_1_added_after_002_take_their_blocks_at_the_chain_s_first_start() {
    let upgraded = Empty::open("usernames_migrations_added_after").await;
    let upgraded_pool = upgraded.pool().await;
    // The index before the upgrade, so 003 lists the chain's splitter and
    // the start takes the path that keeps the chain's rows.
    Release::first_of_this_build().migrate(&upgraded_pool).await;
    sqlx::raw_sql(V0_17_1_INDEX)
        .execute(&upgraded_pool)
        .await
        .expect("v0.17.1's index");
    MIGRATOR.run(&upgraded_pool).await.expect("the upgrade");
    sqlx::query(include_str!("sql/unset_handle_blocks.sql"))
        .bind(UPGRADED_CHAIN)
        .execute(&upgraded_pool)
        .await
        .expect("v0.17.1's writes after 002");
    ChainStore::new(upgraded_pool.clone(), UPGRADED_CHAIN)
        .writer()
        .await;

    let fresh = Empty::open("usernames_migrations_added_fresh").await;
    let fresh_pool = fresh.pool().await;
    MIGRATOR.run(&fresh_pool).await.expect("a fresh database");
    fresh_pool.index_the_fixture_chain().await;

    let blocks = include_str!("sql/handle_blocks.sql");
    let blocks_of = |pool: PgPool| async move {
        sqlx::query_as::<_, (Vec<u8>, Option<i64>)>(blocks)
            .bind(UPGRADED_CHAIN)
            .fetch_all(&pool)
            .await
            .expect("the handles' blocks")
    };
    let upgraded_blocks = blocks_of(upgraded_pool.clone()).await;
    assert_eq!(upgraded_blocks.len(), 4);
    assert_eq!(upgraded_blocks, blocks_of(fresh_pool.clone()).await);
    upgraded_pool.close().await;
    fresh_pool.close().await;
    upgraded.close().await;
    fresh.close().await;
}

/// A v0.17.1 rebind after 002 updates the row and keeps its earlier block,
/// so a final read would serve the new bind as final at the old block. The
/// chain's next start on this build sets the block of the newest bind, also
/// where a poll of this build had set the chain's final block before it.
/// Break: fill only the handles with no block, or choose the
/// fill by the final block.
#[tokio::test]
async fn a_rebind_v0_17_1_wrote_after_002_takes_its_block_at_the_chain_s_first_start() {
    let db = Empty::open("usernames_migrations_rebind_after").await;
    let pool = db.pool().await;
    Release::first_of_this_build().migrate(&pool).await;
    sqlx::raw_sql(V0_17_1_INDEX)
        .execute(&pool)
        .await
        .expect("v0.17.1's index");
    MIGRATOR.run(&pool).await.expect("the upgrade");
    ChainStore::new(pool.clone(), UPGRADED_CHAIN)
        .writer()
        .await
        .set_chain_final(9)
        .await;
    let (node, platform, holder, id_node, observed_at, ceremony): (
        Vec<u8>,
        Vec<u8>,
        Vec<u8>,
        Vec<u8>,
        i64,
        i32,
    ) = sqlx::query_as(include_str!("sql/rejournal_bind.sql"))
        .bind(UPGRADED_CHAIN)
        .bind(8_i64)
        .bind(9_i64)
        .fetch_one(&pool)
        .await
        .expect("block 8's re-proof again at block 9");
    sqlx::query(V0_17_1_UPSERT_HANDLE)
        .bind(UPGRADED_CHAIN)
        .bind(&node)
        .bind(&platform)
        .bind(&holder)
        .bind(observed_at)
        .bind(ceremony)
        .bind(&id_node)
        .execute(&pool)
        .await
        .expect("v0.17.1's rebind");
    let block_of = |pool: PgPool| {
        let node = node.clone();
        async move {
            sqlx::query_as::<_, (Vec<u8>, Option<i64>)>(include_str!(
                "sql/handle_blocks.sql"
            ))
            .bind(UPGRADED_CHAIN)
            .fetch_all(&pool)
            .await
            .expect("the handles' blocks")
            .into_iter()
            .find(|(handle, _)| *handle == node)
            .map(|(_, block)| block)
        }
    };
    assert_eq!(block_of(pool.clone()).await, Some(Some(8)));

    ChainStore::new(pool.clone(), UPGRADED_CHAIN).writer().await;

    assert_eq!(block_of(pool.clone()).await, Some(Some(9)));
    pool.close().await;
    db.close().await;
}

#[tokio::test]
async fn a_database_another_001_built_is_refused() {
    let db = Empty::open("usernames_migrations_another_001").await;
    let pool = db.pool().await;
    Release::of(&[1]).migrate(&pool).await;

    assert!(matches!(
        MIGRATOR.run(&pool).await,
        Err(MigrateError::VersionMismatch(1))
    ));
    assert!(!pool.built().await);
    db.close().await;
}

/// A database v0.17.1 built and indexed takes the later migrations in place
/// and holds what this build indexes fresh from the same blocks: each
/// handle's block is its last bind's or retirement's, a re-proof included.
#[tokio::test]
async fn a_database_v0_17_1_indexed_upgrades_to_a_fresh_index() {
    let upgraded = Empty::open("usernames_migrations_upgraded").await;
    let upgraded_pool = upgraded.pool().await;
    Release::first_of_this_build().migrate(&upgraded_pool).await;
    sqlx::raw_sql(V0_17_1_INDEX)
        .execute(&upgraded_pool)
        .await
        .expect("v0.17.1's index");
    MIGRATOR.run(&upgraded_pool).await.expect("the upgrade");

    let fresh = Empty::open("usernames_migrations_fresh").await;
    let fresh_pool = fresh.pool().await;
    MIGRATOR.run(&fresh_pool).await.expect("a fresh database");
    fresh_pool.index_the_fixture_chain().await;

    assert_eq!(upgraded_pool.applied().await, [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(upgraded_pool.contents().await, fresh_pool.contents().await);
    // The upgraded chain folds its journal again at its next start.
    assert_eq!(
        upgraded_pool.stats_rules().await,
        [(UPGRADED_CHAIN, 0, false)]
    );
    assert_eq!(
        fresh_pool.stats_rules().await,
        [(UPGRADED_CHAIN, STATS_RULE, true)]
    );
    upgraded_pool.close().await;
    fresh_pool.close().await;
    upgraded.close().await;
    fresh.close().await;
}

/// A deposit journaled before 007 reads as one with no source: 007 gives it
/// a source fee of 0, which the journal needs to decode a deposit.
#[tokio::test]
async fn a_deposit_from_before_007_gets_a_source_fee_of_0() {
    let database = Empty::open("usernames_migrations_007_deposit").await;
    let pool = database.pool().await;
    Release::of_this_build_to(6).migrate(&pool).await;
    sqlx::query(
        "INSERT INTO names.events (chain_id, block_number, log_index, tx_hash,
             block_time, kind, handle_node, token, sender, round, amount, refundable_at)
         VALUES (1, 1, 0, '\\x00', 0, 'deposited', '\\x01', '\\x02', '\\x03', 0, 5, 0)",
    )
    .execute(&pool)
    .await
    .expect("a deposit as 006 journaled it");
    MIGRATOR.run(&pool).await.expect("007");

    let row: (Option<String>, Option<Vec<u8>>, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT source_fee::text, source_platform, source_id FROM names.events",
    )
    .fetch_one(&pool)
    .await
    .expect("the deposit");
    assert_eq!(row, (Some("0".to_owned()), None, None));
    pool.close().await;
    database.close().await;
}

/// 007 withdraws a chain's protocol values: the source fee recipient and fees
/// were never read, so no value answers until the indexer reads them all.
#[tokio::test]
async fn migration_007_withdraws_the_protocol_values() {
    let database = Empty::open("usernames_migrations_007_protocol").await;
    let pool = database.pool().await;
    Release::of_this_build_to(6).migrate(&pool).await;
    sqlx::query(
        "INSERT INTO names.chains (chain_id, writer, protocol_block, operation_domain,
             node_keyed, proof_verifier, bind_fee, share_bps, platforms)
         VALUES (1, 1, 7, '\\x01', true, '\\x02', 3, 500, '[]')",
    )
    .execute(&pool)
    .await
    .expect("a chain as 006 read it");
    MIGRATOR.run(&pool).await.expect("007");

    let kept: i32 = sqlx::query_scalar(
        "SELECT num_nonnulls(protocol_block, operation_domain, node_keyed, proof_verifier,
             bind_fee, share_bps, platforms)
         FROM names.chains",
    )
    .fetch_one(&pool)
    .await
    .expect("the chain");
    assert_eq!(kept, 0);
    pool.close().await;
    database.close().await;
}

/// An older indexer still running when 007 applied journals its deposits
/// without a source fee: each reads as one with no source and a fee of 0.
/// Break: have 007 require a deposit's fee, or the journal need it.
#[tokio::test]
async fn a_deposit_v0_17_1_writes_after_007_reads_with_a_source_fee_of_0() {
    let database = Empty::open("usernames_migrations_007_older_deposit").await;
    let pool = database.pool().await;
    MIGRATOR.run(&pool).await.expect("this build's migrations");
    let [node, tx] = [0x0D, 0x01].map(B256::repeat_byte);
    let [token, sender] = [0x02, 0x03].map(Address::repeat_byte);
    let bytes = |value: &[u8]| format!("'\\x{}'", hex::encode(value));
    let deposit = format!(
        "PREPARE deposit AS {V0_17_1_JOURNAL_EVENT};
         EXECUTE deposit (1, 1, 0, {tx}, 0, 'deposited', {node}, NULL, NULL, NULL, NULL,
             NULL, NULL, NULL, NULL, NULL, {token}, {sender}, NULL, NULL, 0, 5, NULL,
             NULL, 0, NULL, NULL, NULL, NULL)",
        tx = bytes(tx.as_slice()),
        node = bytes(node.as_slice()),
        token = bytes(token.as_slice()),
        sender = bytes(sender.as_slice()),
    );
    sqlx::raw_sql(&deposit)
        .execute(&pool)
        .await
        .expect("v0.17.1's deposit");

    let row: EventColumns = sqlx::query_as(JOURNAL_PAGE)
        .bind(1i64)
        .bind(0i64)
        .bind(0i64)
        .bind(1i64)
        .fetch_one(&pool)
        .await
        .expect("the journaled deposit");
    assert_eq!(
        NamesEvent::try_from(&row).expect("a deposit"),
        NamesEvent::Escrow(EscrowEvent::Deposited {
            handle_node: node,
            token,
            sender,
            round: U256::ZERO,
            amount: U256::from(5),
            refundable_at: 0,
            source: None,
            source_fee: U256::ZERO,
        })
    );
    pool.close().await;
    database.close().await;
}

/// A database a release with one configured splitter indexed lists that
/// splitter from block 0 and keeps the fees already folded for it, so the
/// indexer configured as before keeps the chain and `collected` stays.
#[tokio::test]
async fn a_database_with_one_splitter_keeps_its_chain_and_its_fees() {
    let db = Empty::open("usernames_migrations_one_splitter").await;
    let pool = db.pool().await;
    Release::first_of_this_build().migrate(&pool).await;
    sqlx::raw_sql(V0_17_1_INDEX)
        .execute(&pool)
        .await
        .expect("v0.17.1's index");
    sqlx::raw_sql(V0_17_1_SPLITTER_FEES)
        .execute(&pool)
        .await
        .expect("v0.17.1's folded fees");
    MIGRATOR.run(&pool).await.expect("the upgrade");

    assert_eq!(
        pool.listed_splitters().await,
        [(UPGRADED_CHAIN, FIXTURE_SPLITTER.to_vec(), 0)]
    );
    let splitter_days: Vec<CountRow> = pool
        .measure_counts("fees")
        .await
        .into_iter()
        .filter(|row| row.0 == FIXTURE_SPLITTER.to_vec())
        .collect();
    assert_eq!(splitter_days.len(), 1);
    assert_eq!(pool.measure_counts("splitter_fees").await, splitter_days);
    assert_eq!(
        pool.measure_totals("splitter_fees").await,
        [(FIXTURE_SPLITTER.to_vec(), 2, "3000".to_owned(), 0)]
    );

    let store = ChainStore::new(pool.clone(), UPGRADED_CHAIN);
    let mut lease = store.acquire_writer().await.expect("lease");
    let contracts = Contracts {
        registry: FIXTURE_REGISTRY,
        escrow: Some(FIXTURE_ESCROW),
        referral_splitters: Splitters::from(Splitter::from(FIXTURE_SPLITTER)),
    };
    store
        .prepare(&mut lease, &contracts)
        .await
        .expect("configured as before");
    assert_eq!(
        store.cursor().await.expect("the cursor"),
        Some(8),
        "the chain is kept"
    );
    lease.release().await.expect("the lease releases");
    pool.close().await;
    db.close().await;
}

#[test]
fn each_released_migration_is_the_one_released_databases_applied() {
    for (version, released) in RELEASED_CHECKSUMS {
        let migration = MIGRATOR
            .migrations
            .iter()
            .find(|migration| migration.version == version)
            .unwrap_or_else(|| panic!("migration {version}"));
        assert_eq!(
            hex::encode(&migration.checksum),
            released,
            "migration {version}"
        );
    }
}

/// One `INSERT INTO names.<table> (...)` of a statement.
struct Insert<'a> {
    /// The table it writes.
    table: &'a str,
    /// The columns it names.
    columns: Vec<&'a str>,
}

impl<'a> Insert<'a> {
    /// Each insert in `statement`, in order.
    fn all(statement: &'a str) -> Vec<Self> {
        statement
            .split("INSERT INTO names.")
            .skip(1)
            .map(|rest| {
                let table = rest
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or_default();
                let columns = rest
                    .split_once('(')
                    .and_then(|(_, list)| list.split_once(')'))
                    .map(|(list, _)| list.split(',').map(str::trim).collect())
                    .unwrap_or_default();
                Insert { table, columns }
            })
            .collect()
    }
}

/// An older writer keeps recording `Referred` rows on tables 006 migrated:
/// a paid share with where the escrow put it, and a self-referral without.
/// Break: tie a delivery to `outcome = 'paid'` alone and require `paid`, as
/// a `BindFee` row has it, and both inserts fail.
#[tokio::test]
async fn a_v0_17_1_referral_records_on_the_migrated_tables() {
    let db = Empty::open("usernames_migrations_v0_17_1_referrals").await;
    let pool = db.pool().await;
    MIGRATOR.run(&pool).await.expect("this build's migrations");

    let forwarded = (1i64, "paid", Some("forwarded"), Some(FIXTURE_ESCROW));
    let own = (2i64, "self_referral", None, None);
    for (log_index, outcome, delivery, token) in [forwarded, own] {
        sqlx::query(V0_17_1_RECORD_REFERRAL)
            .bind(UPGRADED_CHAIN)
            .bind(7i64)
            .bind(log_index)
            .bind(1_700_000_000i64)
            .bind(B256::repeat_byte(0x0A))
            .bind(Address::repeat_byte(0xB1))
            .bind(B256::repeat_byte(0x01))
            .bind(B256::repeat_byte(0x0B))
            .bind("10")
            .bind("3")
            .bind(outcome)
            .bind(delivery)
            .bind(token)
            .bind(None::<String>)
            .execute(&pool)
            .await
            .expect(outcome);
    }
    pool.close().await;
    db.close().await;
}
