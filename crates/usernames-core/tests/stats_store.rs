//! The stats rollups' own reads.

use std::{
    collections::HashMap,
    time::Duration,
};

use alloy::primitives::{
    keccak256,
    Address,
    B256,
};
use sqlx::{
    PgConnection,
    PgPool,
};
use usernames_fixtures::{
    database_url,
    ChainId,
};

use usernames_core::{
    chain::NATIVE_COIN,
    db::{
        self,
        sql,
        stats::*,
    },
    nodes::KnownPlatform,
};

/// What the stats read counts on a connection.
trait Counts {
    /// The accounts per platform, by platform id.
    async fn accounts(&mut self) -> HashMap<B256, i64>;
}

impl Counts for PgConnection {
    async fn accounts(&mut self) -> HashMap<B256, i64> {
        sqlx::query_as::<_, AccountsRow>(sql::STATS_ACCOUNTS)
            .fetch_all(self)
            .await
            .expect("the accounts")
            .into_iter()
            .map(|row| (row.platform_id, row.accounts))
            .collect()
    }
}

/// An account bound on two chains is one account of its platform, and
/// another platform's counts apart. The test reads and writes in one
/// snapshot and rolls back, so the suites sharing the database stay out.
#[tokio::test]
async fn an_account_bound_on_two_chains_is_one() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut tx = pool.begin().await.expect("transaction");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .expect("one snapshot");
    sqlx::query(sql::UNDO_OFF)
        .execute(&mut *tx)
        .await
        .expect("no undo is recorded");
    let before = tx.accounts().await;
    let x = keccak256("stats_store: one X account");
    let github = keccak256("stats_store: one GitHub account");
    for (chain_id, id_node, platform) in [
        (
            ChainId::StatsStoreBothAccountsChain.row(),
            x,
            KnownPlatform::X,
        ),
        (
            ChainId::StatsStoreXAccountAgainChain.row(),
            x,
            KnownPlatform::X,
        ),
        (
            ChainId::StatsStoreBothAccountsChain.row(),
            github,
            KnownPlatform::GitHub,
        ),
    ] {
        sqlx::query(
            "INSERT INTO names.ids (chain_id, id_node, platform_id, owner, observed_at, \
             ceremony_version, handle_node) VALUES ($1, $2, $3, $4, 1, 1, $5)",
        )
        .bind(chain_id)
        .bind(id_node)
        .bind(platform.id())
        .bind(Address::repeat_byte(0x31))
        .bind(B256::repeat_byte(0x31))
        .execute(&mut *tx)
        .await
        .expect("an id bound");
    }
    let after = tx.accounts().await;
    let added = |platform: KnownPlatform| {
        let id = platform.id();
        after.get(&id).copied().unwrap_or(0) - before.get(&id).copied().unwrap_or(0)
    };
    assert_eq!(
        (added(KnownPlatform::X), added(KnownPlatform::GitHub)),
        (1, 1)
    );
    tx.rollback().await.expect("rollback");
}

/// A computation's statements share its deadline: the second gets only
/// what the first left, and the database stops it there.
#[tokio::test]
async fn the_statements_share_one_deadline() {
    let url = database_url();
    let pool = PgPool::connect(&url).await.expect("connect");
    let mut tx = pool.begin().await.expect("transaction");
    let deadline = Deadline::after(Duration::from_secs(1));
    sqlx::query("SELECT pg_sleep(0.6)")
        .execute(deadline.bound(&mut tx).await.expect("bounded"))
        .await
        .expect("the first statement ends in time");
    let stopped = sqlx::query("SELECT pg_sleep(0.6)")
        .execute(deadline.bound(&mut tx).await.expect("bounded"))
        .await
        .expect_err("the second statement outlasts the deadline");
    let code = stopped.as_database_error().and_then(|error| error.code());
    // query_canceled: the statement timeout stopped it on the server.
    assert_eq!(code.as_deref(), Some("57014"), "{stopped}");
}

/// A listed address reads from its `<chain id>:<address>` text and
/// prints back to it; anything else is refused.
#[test]
fn a_listed_address_parses_from_its_text() {
    let text = "8453:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913";
    let listed: ListedAddress = text.parse().expect("a listed address");
    assert_eq!(listed.chain_id, 8453);
    assert_eq!(listed.to_string(), text);
    for refused in [
        "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
        "base:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
        "8453:0x8335",
    ] {
        assert!(refused.parse::<ListedAddress>().is_err(), "{refused}");
    }
}

/// A page of days reads every key of the measures read whole, and of the
/// others each listed key that has a row: the coin, a listed token, a
/// listed fee receiver and every key together, which `other` is counted
/// from. A listed key without a row, an unlisted one, a day off the page
/// and another chain read nothing.
#[tokio::test]
async fn a_day_page_reads_the_listed_keys_that_have_rows() {
    let url = database_url();
    let pool = PgPool::connect(&url).await.expect("connect");
    let mut tx = pool.begin().await.expect("transaction");
    sqlx::query(include_str!("sql/day_counts_rows.sql"))
        .execute(&mut *tx)
        .await
        .expect("seed the rollups");
    let chain_id = 990_250i64;
    let listed = |byte| ListedAddress {
        chain_id,
        address: Address::repeat_byte(byte),
    };
    let listing = Listing {
        tokens: vec![listed(0x11), listed(0x22)],
        fee_receivers: vec![listed(0xFE)],
    };
    let measures = Measure::ALL
        .into_iter()
        .filter(|measure| *measure != Measure::AllChainsUsers);
    let keys = Keys::of(&[chain_id], measures, &listing);
    let day = |day: i64| day * 86_400;
    let rows: Vec<CountRow> = sqlx::query_as(sql::STATS_DAY_COUNTS)
        .bind(&[chain_id][..])
        .bind(&[day(100), day(101)][..])
        .bind(&keys.every)
        .bind(&keys.chains)
        .bind(&keys.measures)
        .bind(&keys.keys)
        .fetch_all(&mut *tx)
        .await
        .expect("a page of days");
    tx.rollback().await.expect("rollback");
    let mut read: Vec<_> = rows
        .iter()
        .map(|row| {
            let CountRow {
                chain_id,
                measure,
                key,
                day,
                count,
                ..
            } = row;
            (*chain_id, measure.as_str(), key.clone(), *day, *count)
        })
        .collect();
    read.sort();
    let every = Vec::new();
    let of = |byte: u8| vec![byte; 20];
    let mut expected = vec![
        (chain_id, "users", every.clone(), Some(day(100)), 1),
        (chain_id, "users", every.clone(), Some(day(101)), 2),
        (chain_id, "links", vec![0x01; 32], Some(day(100)), 4),
        (chain_id, "fees", every.clone(), Some(day(100)), 5),
        (chain_id, "fees", of(0xFE), Some(day(100)), 6),
        (chain_id, "deposited", every.clone(), Some(day(100)), 8),
        (chain_id, "deposited", every, Some(day(101)), 9),
        (
            chain_id,
            "deposited",
            NATIVE_COIN.to_vec(),
            Some(day(100)),
            10,
        ),
        (chain_id, "deposited", of(0x11), Some(day(100)), 11),
        (chain_id, "deposited", of(0x11), Some(day(101)), 12),
        (chain_id, "claimed", of(0x11), Some(day(101)), 14),
    ];
    expected.sort();
    assert_eq!(read, expected);
}
