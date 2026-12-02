//! How many connections the indexer's pool may open.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.

use usernames_core::db::{
    self,
    INDEXER_CONNECTIONS,
};
use usernames_fixtures::database_url;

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
