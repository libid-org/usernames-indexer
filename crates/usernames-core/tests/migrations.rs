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
    db::{
        ChainStore,
        MIGRATOR,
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
}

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

    assert_eq!(a.applied().await, [1, 2, 3]);
    assert!(a.built().await);
    db.close().await;
}

#[tokio::test]
async fn a_database_with_migrations_this_build_lacks_is_refused() {
    let db = Empty::open("usernames_migrations_earlier").await;
    let pool = db.pool().await;
    Release::of(&[1, 4, 5, 6, 7]).migrate(&pool).await;

    assert!(matches!(
        MIGRATOR.run(&pool).await,
        Err(MigrateError::VersionMissing(4))
    ));
    assert_eq!(pool.applied().await, [1, 4, 5, 6, 7]);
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

    assert_eq!(upgraded_pool.applied().await, [1, 2, 3]);
    assert_eq!(upgraded_pool.contents().await, fresh_pool.contents().await);
    upgraded_pool.close().await;
    fresh_pool.close().await;
    upgraded.close().await;
    fresh.close().await;
}

/// A deposit journaled before 003 reads as one with no source: 003 gives it
/// a source fee of 0, which the journal needs to decode a deposit.
#[tokio::test]
async fn a_deposit_from_before_003_gets_a_source_fee_of_0() {
    let database = Empty::open("usernames_migrations_003_deposit").await;
    let pool = database.pool().await;
    Release::of_this_build_to(2).migrate(&pool).await;
    sqlx::query(
        "INSERT INTO names.events (chain_id, block_number, log_index, tx_hash,
             block_time, kind, handle_node, token, sender, round, amount, refundable_at)
         VALUES (1, 1, 0, '\\x00', 0, 'deposited', '\\x01', '\\x02', '\\x03', 0, 5, 0)",
    )
    .execute(&pool)
    .await
    .expect("a deposit as 002 journaled it");
    MIGRATOR.run(&pool).await.expect("003");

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

/// 003 withdraws a chain's protocol values: the source fee recipient and fees
/// were never read, so no value answers until the indexer reads them all.
#[tokio::test]
async fn migration_003_withdraws_the_protocol_values() {
    let database = Empty::open("usernames_migrations_003_protocol").await;
    let pool = database.pool().await;
    Release::of_this_build_to(2).migrate(&pool).await;
    sqlx::query(
        "INSERT INTO names.chains (chain_id, writer, protocol_block, operation_domain,
             node_keyed, proof_verifier, bind_fee, share_bps, platforms)
         VALUES (1, 1, 7, '\\x01', true, '\\x02', 3, 500, '[]')",
    )
    .execute(&pool)
    .await
    .expect("a chain as 002 read it");
    MIGRATOR.run(&pool).await.expect("003");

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

/// After 003 a deposit without a source fee is refused: an older build that
/// leaves the column out fails its insert rather than journal a row this one
/// cannot read.
#[tokio::test]
async fn a_deposit_without_a_source_fee_is_refused_after_003() {
    let database = Empty::open("usernames_migrations_003_refusal").await;
    let pool = database.pool().await;
    MIGRATOR.run(&pool).await.expect("this build's migrations");
    let deposit = |log_index: i64, source_fee: Option<&'static str>| {
        sqlx::query(
            "INSERT INTO names.events (chain_id, block_number, log_index, tx_hash,
                 block_time, kind, handle_node, token, sender, round, amount,
                 refundable_at, source_fee)
             VALUES (1, 1, $1, '\\x00', 0, 'deposited', '\\x01', '\\x02', '\\x03', 0, 5,
                 0, $2::numeric)",
        )
        .bind(log_index)
        .bind(source_fee)
        .execute(&pool)
    };
    deposit(0, Some("0")).await.expect("a deposit with its fee");
    let refused = deposit(1, None)
        .await
        .expect_err("a deposit without its fee");
    assert!(
        refused.to_string().contains("events_source_fee_check"),
        "{refused}"
    );
    pool.close().await;
    database.close().await;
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
