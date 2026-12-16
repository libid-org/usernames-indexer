//! The schema on databases of their own: the migrations build an empty one,
//! a database an earlier release built takes the later ones in place, and a
//! database that applied other migrations, or another `001`, is refused
//! untouched.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it; each
//! test creates and drops its own database there.

use std::{
    borrow::Cow,
    str::FromStr,
};

use alloy::{
    hex,
    primitives::Address,
};
use sqlx::{
    migrate::{
        MigrateError,
        Migration,
        MigrationType,
        Migrator,
    },
    postgres::PgConnectOptions,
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
        ChainStore,
        MIGRATOR,
        STATS_RULE,
    },
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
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
const UPGRADED_CHAIN: i64 = 31390;
/// sqlx's checksum (SHA-384) of the migration 001 every release from v0.17.1
/// to v0.18.1 applied: a database any of them built refuses another.
const RELEASED_001_CHECKSUM: &str = "dde811d1b7e2bfcb38f06e655c8afdee9605b7bff43da36b0ab68ce8933d23f683af969ba2e7e17fbe88ddd1b2c7098c";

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

/// A release's migrations applied as that release did: stand-ins of
/// `versions` whose `001` differs from this build's ([`Release::of`]), or this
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

    assert_eq!(a.applied().await, [1, 2, 3, 4, 5]);
    assert!(a.built().await);
    db.close().await;
}

#[tokio::test]
async fn a_database_with_migrations_this_build_lacks_is_refused() {
    let db = Empty::open("usernames_migrations_earlier").await;
    let pool = db.pool().await;
    Release::of(&[1, 6, 7, 8]).migrate(&pool).await;

    assert!(matches!(
        MIGRATOR.run(&pool).await,
        Err(MigrateError::VersionMissing(6))
    ));
    assert_eq!(pool.applied().await, [1, 6, 7, 8]);
    assert!(!pool.built().await);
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

    assert_eq!(upgraded_pool.applied().await, [1, 2, 3, 4, 5]);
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
fn migration_001_is_the_one_released_databases_applied() {
    let first = MIGRATOR
        .migrations
        .iter()
        .find(|migration| migration.version == 1)
        .expect("migration 001");
    assert_eq!(hex::encode(&first.checksum), RELEASED_001_CHECKSUM);
}
