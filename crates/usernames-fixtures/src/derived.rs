//! What an index derives from its chains' events, compared whole.

use std::collections::BTreeMap;

use sqlx::PgPool;

use crate::Tables;

/// Columns that say who indexed a chain, when and through which block, or in
/// which order the chains folded a wallet: they tell two indexes of the same
/// events apart. `moved_from` is written with a first day's move and read by
/// that same statement alone.
const LEFT_OUT: [&str; 12] = [
    "writer",
    "stats_writer",
    "undo_writer",
    "reported_at",
    "valid_until",
    "cursor",
    "head",
    "target",
    "protocol_block",
    "final_block",
    "final_indexed",
    "moved_from",
];

/// The tables of kept hashes and of undo, which follow where each index's
/// windows ended.
const BY_WINDOW: [&str; 3] = ["blocks", "undo", "undo_windows"];

/// A day's users across every chain: the day, or `None` for every day
/// together, its wallets and its new wallets.
pub type AcrossDay = (Option<i64>, i64, i64);

/// What an index derives from its chains' events.
#[derive(Debug, PartialEq)]
pub struct Derived {
    /// Every table's rows by its name, but what tells two indexes of the
    /// same events apart.
    pub tables: BTreeMap<String, Vec<String>>,
    /// The users across the chains, which `tables` leaves out of the rollups:
    /// the chain that folds a wallet first counts it.
    pub across: Vec<AcrossDay>,
}

impl Derived {
    /// What `pool`'s database holds.
    pub async fn of(pool: &PgPool) -> Self {
        let mut tables = pool.contents(&LEFT_OUT).await;
        for table in BY_WINDOW {
            tables.remove(table).expect("a table by window");
        }
        for rollup in ["stats_counts", "stats_totals"] {
            tables
                .get_mut(rollup)
                .expect("a rollup")
                .retain(|row| !row.contains(r#""all_chains_users""#));
        }
        let across = sqlx::query_as(include_str!("users_across_chains.sql"))
            .fetch_all(pool)
            .await
            .expect("the users across the chains");
        Self { tables, across }
    }

    /// Fails at the first table whose rows differ from `fresh`'s.
    pub fn assert_equals(&self, fresh: &Self) {
        assert!(self.tables.keys().eq(fresh.tables.keys()));
        for (table, rows) in &self.tables {
            assert_eq!(rows, &fresh.tables[table], "{table}");
        }
        assert_eq!(self.across, fresh.across);
    }
}
