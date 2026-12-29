//! The plan test: every read over the big tables, planned over
//! production-shaped volume.

mod awaiting;
mod campaign;
mod escrow;
mod history;
mod links;
mod referral;
mod referrals;
mod search;
mod stats;
mod totals;

use alloy::{
    hex,
    primitives::{
        Address,
        B256,
    },
};
use sqlx::{
    PgConnection,
    PgPool,
};
use usernames_fixtures::{
    database_url,
    ChainId,
};

use usernames_core::db::{
    reads::Scope,
    *,
};

use crate::{
    awaiting::AwaitingPlans,
    campaign::CampaignPlans,
    escrow::EscrowPlans,
    history::HistoryPlans,
    links::ReferralLinkPlans,
    referral::ReferralPlans,
    referrals::ReferralHistoryPlans,
    search::SearchPlans,
    stats::StatsPlans,
    totals::TotalsPlans,
};

/// The five chains the volume spreads over, the first the one every probe
/// names; the volume reads them from `plans.chains`.
pub(crate) const CHAINS: [i64; 5] = [
    ChainId::PlansProbedChain.row(),
    ChainId::PlansSecondChain.row(),
    ChainId::PlansThirdChain.row(),
    ChainId::PlansFourthChain.row(),
    ChainId::PlansFifthChain.row(),
];
/// The chain every probe names.
pub(crate) const CHAIN: i64 = CHAINS[0];

/// Rows in the shape production holds them, on the chain every probe
/// names; the file says how they are shaped.
const VOLUME: &str = include_str!("../sql/plan_volume.sql");
/// The same tables, cleared of what earlier loads left behind.
const VACUUM: &str = include_str!("../sql/plan_vacuum.sql");
/// The campaign read's heavy keys, beside the volume.
const CAMPAIGN: &str = include_str!("../sql/plan_campaign.sql");
/// Wallets in no campaign batch, beside the campaign's keys.
const OTHER_WALLETS: &str = include_str!("../sql/plan_other_wallets.sql");
/// A deep prefix group for the search pages, beside the volume.
const SEARCH: &str = include_str!("../sql/plan_search.sql");

/// One statement's plan, and the indexes it must seek: `a|b` where either
/// seeks exactly, `None` where only the row count decides between them.
/// `index:a,b` asks more: every scan of `index` has columns `a` and `b` in
/// its index condition, so a scan that walks the index, or binds a later
/// column without the leading one, cannot pass for a seek; `x|y:a,b` asks
/// it of whichever of them the plan scans.
pub(crate) struct Plan {
    pub(crate) name: &'static str,
    pub(crate) seeks: Option<&'static [&'static str]>,
    pub(crate) text: String,
}

impl Plan {
    /// The plan of a composed lookup, built with an `EXPLAIN ` prefix.
    pub(crate) async fn of(
        conn: &mut PgConnection,
        name: &'static str,
        seeks: Option<&'static [&'static str]>,
        mut statement: Statement,
    ) -> Self {
        let text = statement
            .build_query_scalar::<String>()
            .fetch_all(&mut *conn)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"))
            .join("\n");
        Self { name, seeks, text }
    }

    /// Panics unless the plan seeks `holder`'s handles once: a second read
    /// of them joins each with every other, quadratic in their count.
    pub(crate) fn reading_once(self, holder: Address) -> Self {
        let Self { name, text, .. } = &self;
        let owner = format!("owner = '\\x{}'", hex::encode(holder));
        let reads = text
            .lines()
            .filter(|line| line.contains("Index Cond") && line.contains(&owner))
            .count();
        assert_eq!(
            reads, 1,
            "{name} reads the holder's handles {reads} times:\n{text}"
        );
        self
    }

    /// Panics unless the run plan's scans of `index` read at most `most`
    /// entries in all: each scan's rows times its loops.
    pub(crate) fn reading_at_most(self, index: &str, most: i64) -> Self {
        let read: i64 = self
            .scans(index)
            .into_iter()
            .filter_map(|at| {
                let line = self.text.lines().nth(at)?;
                let counts = line.split("(actual ").nth(1)?;
                let field = |name: &str| -> Option<i64> {
                    counts
                        .split(name)
                        .nth(1)?
                        .split(|c: char| !c.is_ascii_digit())
                        .next()?
                        .parse()
                        .ok()
                };
                Some(field("rows=")? * field("loops=")?)
            })
            .sum();
        let Self { name, text, .. } = &self;
        assert!(
            read <= most,
            "{name} reads {read} entries of {index}, more than {most}:\n{text}"
        );
        self
    }

    /// Panics if the scans of `index` touch more than `most` buffers in all,
    /// hit or read: the pages a scan steps through, which its row counts
    /// leave out. Needs [`TOUCH`] output.
    pub(crate) fn touching_at_most(self, index: &str, most: i64) -> Self {
        let lines: Vec<&str> = self.text.lines().collect();
        let touched: i64 = self
            .scans(index)
            .into_iter()
            .filter_map(|at| {
                let buffers = lines[at + 1..]
                    .iter()
                    .take_while(|line| !line.contains("->"))
                    .find_map(|line| line.trim().strip_prefix("Buffers: shared "))?;
                Some(
                    buffers
                        .split(' ')
                        .filter_map(|count| count.split_once('='))
                        .filter(|(kind, _)| matches!(*kind, "hit" | "read"))
                        .filter_map(|(_, pages)| pages.parse::<i64>().ok())
                        .sum::<i64>(),
                )
            })
            .sum();
        let Self { name, text, .. } = &self;
        assert!(
            touched <= most,
            "{name} touches {touched} buffers of {index}, more than {most}:\n{text}"
        );
        self
    }

    /// Panics if the scans of `index` descend it more than `most` times in
    /// all, over every loop: the `Index Searches` a run plan prints. A scan
    /// that takes several keys at once in one search counts once. Needs
    /// [`RUN`] or [`TOUCH`] output from Postgres 18 or later, which prints
    /// the count under every scan.
    pub(crate) fn searching_at_most(self, index: &str, most: i64) -> Self {
        let lines: Vec<&str> = self.text.lines().collect();
        let counts: Vec<Option<i64>> = self
            .scans(index)
            .into_iter()
            .map(|at| {
                lines[at + 1..]
                    .iter()
                    .take_while(|line| !line.contains("->"))
                    .find_map(|line| line.trim().strip_prefix("Index Searches: "))?
                    .parse()
                    .ok()
            })
            .collect();
        let Self { name, text, .. } = &self;
        assert!(
            !counts.is_empty() && counts.iter().all(Option::is_some),
            "{name} prints no Index Searches under a scan of {index}:\n{text}"
        );
        let searches: i64 = counts.into_iter().flatten().sum();
        assert!(
            searches <= most,
            "{name} searches {index} {searches} times, more than {most}:\n{text}"
        );
        self
    }

    /// Panics unless the plan cuts the page before it seeks `index`: no scan
    /// of it sits under the outermost `Limit`, so the join runs once per row
    /// served rather than once per row the page was cut from.
    pub(crate) fn cut_before(self, index: &str) -> Self {
        let Self { name, text, .. } = &self;
        let depth = |line: &str| line.len() - line.trim_start().len();
        let lines: Vec<&str> = text.lines().collect();
        let limit = (0..lines.len())
            .filter(|&at| lines[at].contains("Limit"))
            .min_by_key(|&at| depth(lines[at]))
            .unwrap_or_else(|| panic!("{name} has no Limit:\n{text}"));
        let under = lines[limit + 1..]
            .iter()
            .take_while(|line| depth(line) > depth(lines[limit]))
            .any(|line| line.contains(index));
        assert!(
            !under,
            "{name} seeks {index} before it cuts the page:\n{text}"
        );
        self
    }

    /// Panics unless the plan seeks every index it names, scans none of the
    /// big tables, and reads no table it writes.
    fn check(&self) {
        let Self { name, seeks, text } = self;
        for written in text
            .lines()
            .filter_map(|line| line.split("Insert on ").nth(1)?.split_whitespace().next())
        {
            assert!(
                !text.lines().any(|line| line.contains("Scan")
                    && line
                        .split(" on ")
                        .skip(1)
                        .any(|rest| rest.split_whitespace().next() == Some(written))),
                "{name} reads {written}, which it writes:\n{text}"
            );
        }
        for index in seeks.unwrap_or_default() {
            match index.split_once(':') {
                Some((index, columns)) => {
                    let scanned: Vec<&str> = index
                        .split('|')
                        .filter(|index| !self.scans(index).is_empty())
                        .collect();
                    assert!(
                        !scanned.is_empty()
                            && scanned.iter().all(|index| self.bounds(index, columns)),
                        "{name} scans {index} without {columns} in its index condition:\n{text}"
                    )
                }
                None => assert!(
                    index.split('|').any(|index| text.contains(index)),
                    "{name} does not seek {index}:\n{text}"
                ),
            }
        }
        for table in [
            "handles",
            "ids",
            "published",
            "events",
            "escrow_held",
            "escrow_refundable",
            "address_events",
            "handle_nodes",
            "stats_counts",
            "stats_totals",
            "stats_wallet_days",
            "stats_firsts",
            "referrals",
        ] {
            assert!(
                !text.contains(&format!("Seq Scan on {table}")),
                "{name} scans {table}:\n{text}"
            );
        }
    }

    /// The lines of the plan that scan `index`: `Index Scan using <index>
    /// on`, or `Bitmap Index Scan on <index>`.
    fn scans(&self, index: &str) -> Vec<usize> {
        let names = [format!("using {index} "), format!("Index Scan on {index} ")];
        self.text
            .lines()
            .enumerate()
            .filter(|(_, line)| names.iter().any(|name| line.contains(name)))
            .map(|(at, _)| at)
            .collect()
    }

    /// Whether the plan scans `index` and every scan of it names each of the
    /// comma-separated `columns` in its `Index Cond`: the lines under a
    /// scan, up to the next node.
    fn bounds(&self, index: &str, columns: &str) -> bool {
        let lines: Vec<&str> = self.text.lines().collect();
        let scans = self.scans(index);
        !scans.is_empty()
            && scans.iter().all(|&at| {
                lines[at + 1..]
                    .iter()
                    .take_while(|line| !line.contains("->"))
                    .any(|line| {
                        line.contains("Index Cond:")
                            && columns.split(',').all(|column| line.contains(column))
                    })
            })
    }
}

/// `EXPLAIN` that runs the statement and counts what each node read.
pub(crate) const RUN: &str = "EXPLAIN (ANALYZE, TIMING OFF, BUFFERS OFF) ";
/// `EXPLAIN` that runs the statement and counts the buffers each node
/// touched.
pub(crate) const TOUCH: &str = "EXPLAIN (ANALYZE, TIMING OFF, BUFFERS) ";

/// `EXPLAIN` in front of a statement file.
pub(crate) fn explain(sql: &str) -> String {
    format!("EXPLAIN {sql}")
}
/// The store's lookups, planned.
pub(crate) trait StorePlans {
    /// The resolution and search lookups, in every shape the API asks them.
    async fn store_plans(&mut self) -> Vec<Plan>;
}

impl StorePlans for PgConnection {
    async fn store_plans(&mut self) -> Vec<Plan> {
        let platform = B256::repeat_byte(1);
        let node = B256::repeat_byte(3);
        let owner = Address::repeat_byte(2);
        let mut plans = Vec::new();
        for (name, seeks, statement) in [
            (
                "handle node, any chain",
                Some(&["handles_node_chain_idx"][..]),
                Scope(None).handle_lookup("EXPLAIN ", node),
            ),
            (
                "handle node, one chain",
                Some(&["handles_pkey|handles_node_chain_idx"][..]),
                Scope(Some(CHAIN)).handle_lookup("EXPLAIN ", node),
            ),
            (
                "a handle node's text, any chain",
                Some(&["handle_nodes_node_chain_idx"][..]),
                Scope(None).handle_node_lookup("EXPLAIN ", node),
            ),
            (
                "a handle node's text, one chain",
                Some(&["handle_nodes_pkey|handle_nodes_node_chain_idx"][..]),
                Scope(Some(CHAIN)).handle_node_lookup("EXPLAIN ", node),
            ),
            (
                "id node, any chain",
                Some(&["ids_node_chain_idx"][..]),
                Scope(None).id_lookup("EXPLAIN ", node),
            ),
            (
                "id node, one chain",
                Some(&["ids_pkey|ids_node_chain_idx"][..]),
                Scope(Some(CHAIN)).id_lookup("EXPLAIN ", node),
            ),
            (
                "wallet, any chain",
                Some(&["ids_owner_chain_idx"][..]),
                Scope(None).identities_lookup("EXPLAIN ", owner),
            ),
            (
                "wallet, one chain",
                Some(&["ids_owner_chain_idx"][..]),
                Scope(Some(CHAIN)).identities_lookup("EXPLAIN ", owner),
            ),
            (
                "search by wallet, any chain",
                Some(&["handles_owner_chain_node_idx"][..]),
                Search {
                    page: Page {
                        chain: None,
                        before: None,
                        limit: 10,
                    },
                    platform_id: None,
                    owner: Some(owner),
                    folded_query: None,
                    offset: 0,
                }
                .lookup("EXPLAIN "),
            ),
            (
                "search by wallet on a platform, one chain",
                Some(&["handles_owner_chain_node_idx|handles_live_idx"][..]),
                Search {
                    page: Page {
                        chain: Some(CHAIN),
                        before: None,
                        limit: 10,
                    },
                    platform_id: Some(platform),
                    owner: Some(owner),
                    folded_query: None,
                    offset: 0,
                }
                .lookup("EXPLAIN "),
            ),
            (
                "search by wallet and a short text, any chain",
                Some(&["handles_owner_chain_node_idx"][..]),
                Search {
                    page: Page {
                        chain: None,
                        before: None,
                        limit: 10,
                    },
                    platform_id: None,
                    owner: Some(owner),
                    folded_query: Some("a"),
                    offset: 0,
                }
                .lookup("EXPLAIN "),
            ),
            (
                "search by text, any chain",
                Some(&["handles_search_idx", "handles_handle_trgm_idx"][..]),
                Search {
                    page: Page {
                        chain: None,
                        before: None,
                        limit: 10,
                    },
                    platform_id: None,
                    owner: None,
                    folded_query: Some("ali"),
                    offset: 0,
                }
                .lookup("EXPLAIN "),
            ),
            (
                "search by text on a platform, one chain",
                Some(&["handles_platform_search_idx", "handles_handle_trgm_idx"][..]),
                Search {
                    page: Page {
                        chain: Some(CHAIN),
                        before: None,
                        limit: 10,
                    },
                    platform_id: Some(platform),
                    owner: None,
                    folded_query: Some("ali"),
                    offset: 0,
                }
                .lookup("EXPLAIN "),
            ),
        ] {
            plans.push(Plan::of(self, name, seeks, statement).await);
        }

        let reads = [
            (
                "the gateway's answer",
                &["handles_pkey|handles_node_chain_idx"][..],
                sqlx::query_scalar::<_, String>(&explain(sql::ENS_ANSWER))
                    .bind(CHAIN)
                    .bind(node)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the logs a window asked for again",
                &["events_pkey:chain_id,block_number,log_index"][..],
                sqlx::query_scalar(&explain(sql::UNJOURNALED))
                    .bind(CHAIN)
                    .bind((0..100i64).collect::<Vec<_>>())
                    .bind(vec![0i64; 100])
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a withdrawn name",
                &["published_pkey"][..],
                sqlx::query_scalar(&explain(sql::WITHDRAW_NAME))
                    .bind(CHAIN)
                    .bind(owner)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the name an unpublish withdraws",
                &["published_pkey"][..],
                sqlx::query_scalar(&explain(sql::PUBLISHED_NAME))
                    .bind(CHAIN)
                    .bind(owner)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a name published over another",
                &["published_pkey"][..],
                sqlx::query_scalar(&explain(sql::PUBLISH))
                    .bind(CHAIN)
                    .bind(owner)
                    .bind(platform)
                    .bind(node)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the handles a start fills with their blocks",
                &[
                    "events_chain_kind_time_idx:chain_id",
                    "handles_pkey:chain_id",
                ][..],
                sqlx::query_scalar(&explain(sql::FILL_HANDLE_BLOCKS))
                    .bind(CHAIN)
                    .fetch_all(&mut *self)
                    .await,
            ),
        ];
        for (name, seeks, text) in reads {
            let text: Vec<String> = text.unwrap_or_else(|e| panic!("{name}: {e}"));
            plans.push(Plan {
                name,
                seeks: Some(seeks),
                text: text.join("\n"),
            });
        }
        plans
    }
}

/// Every read over the big tables seeks the index built for it, in every
/// shape it is asked in, the indexer's own reads included. The index is
/// named, not just "some index": a lookup missing its leading column
/// walks a whole index and still reads as an index scan.
///
/// The plans are taken over [`VOLUME`], inside a transaction that rolls
/// back with its statistics: on a handful of rows every index costs the
/// same. Sequential scans stay switched off so none hides behind a small
/// table.
#[tokio::test]
async fn every_read_over_the_big_tables_seeks_its_index() {
    let url = database_url();
    let pool = PgPool::connect(&url).await.expect("connect");
    MIGRATOR.run(&pool).await.expect("migrations");
    sqlx::raw_sql(VACUUM)
        .execute(&pool)
        .await
        .expect("the tables vacuumed");
    let mut conn = pool.begin().await.expect("transaction");
    sqlx::query("SET LOCAL enable_seqscan = off")
        .execute(&mut *conn)
        .await
        .expect("session setting");
    let chains = CHAINS.map(|chain| chain.to_string()).join(",");
    sqlx::query("SELECT set_config('plans.chains', $1, true)")
        .bind(chains)
        .execute(&mut *conn)
        .await
        .expect("the suite's chains");
    sqlx::raw_sql(VOLUME)
        .execute(&mut *conn)
        .await
        .expect("the volume loads");
    sqlx::raw_sql(CAMPAIGN)
        .execute(&mut *conn)
        .await
        .expect("the campaign's keys load");
    sqlx::raw_sql(OTHER_WALLETS)
        .execute(&mut *conn)
        .await
        .expect("the other wallets load");
    sqlx::raw_sql(SEARCH)
        .execute(&mut *conn)
        .await
        .expect("the search's deep group loads");

    let mut all = conn.store_plans().await;
    all.extend(conn.history_plans().await);
    all.extend(conn.escrow_plans().await);
    all.extend(conn.stats_plans().await);
    all.extend(conn.referral_plans().await);
    all.extend(conn.referral_history_plans().await);
    all.extend(conn.awaiting_plans().await);
    all.extend(conn.referral_link_plans().await);
    all.extend(conn.totals_plans().await);
    all.extend(conn.campaign_plans().await);
    all.extend(conn.search_plans().await);
    for plan in all {
        plan.check();
    }
    conn.rollback().await.expect("rollback")
}
