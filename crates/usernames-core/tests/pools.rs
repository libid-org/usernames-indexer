//! How many connections each pool may open, and how long the read API's
//! statements may run.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.

use std::time::Duration;

use usernames_core::db::{
    self,
    stats::Deadline,
    INDEXER_CONNECTIONS,
};
use usernames_fixtures::database_url;

/// Postgres' code for a statement its `statement_timeout` cancelled.
const QUERY_CANCELED: &str = "57014";

/// The read API's statement timeout, short enough for a test to pass it.
const STATEMENT: Duration = Duration::from_millis(200);

/// A statement that runs as long as it is asked, in seconds.
const SLEEP: &str = include_str!("sql/sleep.sql");

/// Every indexer of a deployment shares one database: its pool stops at the
/// loop's own concurrency, not at sqlx's default.
#[tokio::test]
async fn the_indexer_pool_opens_at_most_its_loops_concurrency() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    assert_eq!(pool.options().get_max_connections(), INDEXER_CONNECTIONS);
    pool.close().await;
}

/// A read past the statement timeout is stopped by the database, and the
/// pool's one connection serves the next statement.
#[tokio::test]
async fn a_read_past_the_statement_timeout_is_stopped_and_its_connection_reused() {
    let pool = db::connect(&database_url(), 1, STATEMENT)
        .await
        .expect("database");
    let stopped = sqlx::query(SLEEP)
        .bind(1.0)
        .execute(&pool)
        .await
        .expect_err("stopped at the timeout");
    let code = stopped
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned());
    assert_eq!(code.as_deref(), Some(QUERY_CANCELED), "{stopped}");
    sqlx::query(SLEEP)
        .bind(0.0)
        .execute(&pool)
        .await
        .expect("the connection serves the next");
    pool.close().await;
}

/// A transaction that sets its own deadline, as the stats and campaign
/// reads do, runs past the session's statement timeout.
#[tokio::test]
async fn a_deadline_set_in_a_transaction_outlasts_the_statement_timeout() {
    let pool = db::connect(&database_url(), 1, STATEMENT)
        .await
        .expect("database");
    let mut tx = pool.begin().await.expect("a transaction");
    let deadline = Deadline::after(Duration::from_secs(5));
    sqlx::query(SLEEP)
        .bind(0.5)
        .execute(deadline.bound(&mut tx).await.expect("bound"))
        .await
        .expect("runs under its own deadline");
    tx.commit().await.expect("commits");
    pool.close().await;
}
