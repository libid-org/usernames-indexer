//! Deep search pages, planned and run: a page past a cursor reads about one
//! page of index entries at any depth, and a page past an offset reads at
//! most the group it skips into, never the table.

use sqlx::PgConnection;
use usernames_core::db::{
    Page,
    Search,
    SearchCursor,
    SearchGroup,
};

use crate::Plan;

/// The prefix group's hits a deep page starts past.
const DEPTH: i64 = 15_000;
/// The hits a page serves.
const LIMIT: i64 = 50;
/// The prefix tests/sql/plan_search.sql gives [`PREFIXED`] handles.
const QUERY: &str = "deep";
/// The handles starting with [`QUERY`].
const PREFIXED: i64 = 20_000;
/// The hit at [`DEPTH`]: shortest first, so after the 9999 shorter ones and
/// 5001 of length 9 ('deep10000' to 'deep15000').
const AT_DEPTH: &str = "deep15000";
/// `EXPLAIN` that runs the statement and counts what each node read.
const RUN: &str = "EXPLAIN (ANALYZE, TIMING OFF, BUFFERS OFF) ";

/// Deep search pages over tests/sql/plan_search.sql, run.
pub(crate) trait SearchPlans {
    /// A page past a cursor and a page past an offset, both [`DEPTH`] hits
    /// into the prefix group.
    async fn search_plans(&mut self) -> Vec<Plan>;
}

impl SearchPlans for PgConnection {
    async fn search_plans(&mut self) -> Vec<Plan> {
        let handle_node = sqlx::query_scalar(
            "SELECT handle_node FROM names.handles WHERE chain_id = 1 AND handle = $1",
        )
        .bind(AT_DEPTH)
        .fetch_one(&mut *self)
        .await
        .expect("the hit at depth");
        let cursor = SearchCursor {
            group: SearchGroup::Prefix,
            handle: AT_DEPTH.to_owned(),
            chain_id: 1,
            handle_node,
        };
        let search = |before: Option<SearchCursor>, offset: i64| Search {
            page: Page {
                chain: None,
                before,
                limit: LIMIT,
            },
            platform_id: None,
            owner: None,
            folded_query: Some(QUERY),
            offset,
        };
        let page = LIMIT + 1;
        vec![
            Plan::of(
                self,
                "search page past a deep cursor",
                Some(&["handles_search_idx"]),
                search(Some(cursor), 0).lookup(RUN),
            )
            .await
            .reading_at_most("handles_search_idx", 2 * page)
            .cut_before("handles_pkey"),
            Plan::of(
                self,
                "search page past a deep offset",
                Some(&["handles_search_idx"]),
                search(None, DEPTH).lookup(RUN),
            )
            .await
            .reading_at_most("handles_search_idx", PREFIXED + 2 * page)
            .cut_before("handles_pkey"),
        ]
    }
}
