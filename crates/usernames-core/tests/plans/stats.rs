//! The stats reads, planned.

use crate::{
    explain,
    Plan,
    CHAIN,
    CHAINS,
    RUN,
};
use alloy::primitives::Address;
use usernames_core::{
    chain::NATIVE_COIN,
    db::sql,
};

use sqlx::{
    PgConnection,
    Row,
};

use usernames_core::db::{
    fold::{
        Fold,
        JournalPosition,
    },
    stats::*,
};

/// The stats reads and the rollups' writes, planned.
pub(crate) trait StatsPlans {
    /// The totals, the referral shares held, every shape of a day page,
    /// and the folds of a window's rows and of a journal's page, with the
    /// indexes they seek.
    async fn stats_plans(&mut self) -> Vec<Plan>;
}

impl StatsPlans for PgConnection {
    async fn stats_plans(&mut self) -> Vec<Plan> {
        // A cursor near the newest day, where a page read the wrong way
        // has most of the days still ahead of it.
        let before = 190 * 86_400i64;
        let days: Vec<i64> = (161..190).map(|day| day * 86_400).collect();
        // Every day the volume holds: the longest page it can serve.
        let all_days: Vec<i64> = (1..=200).map(|day| day * 86_400).collect();
        let listed = |byte| {
            vec![ListedAddress {
                chain_id: CHAIN,
                address: Address::repeat_byte(byte),
            }]
        };
        let listing = Listing {
            tokens: listed(0xEE),
            fee_receivers: listed(0xFE),
        };
        let chains = CHAINS;
        let chain_measures = Measure::ALL
            .into_iter()
            .filter(|measure| *measure != Measure::AllChainsUsers);
        let chain_keys = Keys::of(&[CHAIN], chain_measures.clone(), &listing);
        // Production's listing: Ethereum names 90 tokens beside its coin.
        let production = Listing {
            tokens: (1..=90u8)
                .map(|byte| ListedAddress {
                    chain_id: CHAIN,
                    address: Address::repeat_byte(byte),
                })
                .collect(),
            fee_receivers: listed(0xFE),
        };
        let production_keys = Keys::of(&[CHAIN], chain_measures.clone(), &production);
        let all_chains = Keys::of(&chains, [Measure::AllChainsUsers], &listing);
        let every = Keys::of(&chains, Measure::ALL, &listing);
        let measures: Vec<&str> = Measure::ALL.iter().map(|m| m.as_str()).collect();
        let (blocks, logs) = ([10i64, 20, 30], [0i64, 0, 0]);
        let (after, through) = (
            JournalPosition {
                block_number: 4_000,
                log_index: 0,
            },
            JournalPosition {
                block_number: 4_100,
                log_index: 0,
            },
        );
        let window = Fold::Window {
            blocks: &blocks,
            logs: &logs,
        };
        let page = Fold::Page { after, through };
        let reads = [
            (
                "the live handles",
                &["handles_live_idx"][..],
                sqlx::query_scalar::<_, String>(&explain(sql::STATS_HANDLES))
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the totals",
                &["stats_totals_pkey:chain_id,measure"][..],
                sqlx::query_scalar(&explain(sql::STATS_TOTALS))
                    .bind(&every.every)
                    .bind(&every.chains)
                    .bind(&every.measures)
                    .bind(&every.keys)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the price candidates",
                &["stats_totals_pkey:chain_id,measure"][..],
                sqlx::query_scalar(&explain(sql::STATS_CANDIDATES))
                    .bind(NATIVE_COIN.to_vec())
                    .bind(&[CHAIN][..])
                    .bind(vec![Address::repeat_byte(0xEE).to_vec()])
                    .bind(CANDIDATES_PER_CHAIN)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the referral shares held",
                &["referrals_held_idx"][..],
                sqlx::query_scalar(&explain(sql::STATS_HELD_SHARES))
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a chain's days",
                &["stats_counts_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_CHAIN_DAYS))
                    .bind(CHAIN)
                    .bind(before)
                    .bind(31i64)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the days across chains",
                &["stats_counts_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_ALL_DAYS))
                    .bind(before)
                    .bind(31i64)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a chain's day page",
                &["stats_counts_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_DAY_COUNTS))
                    .bind(&[CHAIN][..])
                    .bind(&days)
                    .bind(&chain_keys.every)
                    .bind(&chain_keys.chains)
                    .bind(&chain_keys.measures)
                    .bind(&chain_keys.keys)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a chain's longest day page",
                &["stats_counts_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_DAY_COUNTS))
                    .bind(&[CHAIN][..])
                    .bind(&all_days)
                    .bind(&chain_keys.every)
                    .bind(&chain_keys.chains)
                    .bind(&chain_keys.measures)
                    .bind(&chain_keys.keys)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a day page across chains",
                &["stats_counts_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_DAY_COUNTS))
                    .bind(&chains[..])
                    .bind(&days)
                    .bind(&all_chains.every)
                    .bind(&all_chains.chains)
                    .bind(&all_chains.measures)
                    .bind(&all_chains.keys)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a journal's next page",
                &["events_pkey"][..],
                sqlx::query_scalar(&explain(sql::STATS_PAGE_END))
                    .bind(CHAIN)
                    .bind(after.block_number)
                    .bind(after.log_index)
                    .bind(10_000i64)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a window's fold",
                &[
                    "events_pkey",
                    "events_first_deposit_idx",
                    "events_binds_idx",
                    "referrals_pkey",
                ][..],
                sqlx::query_scalar(&explain(&window.statement()))
                    .bind(CHAIN)
                    .bind(&measures)
                    .bind(&blocks[..])
                    .bind(&logs[..])
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "a journal page's fold",
                &[
                    "events_pkey",
                    "events_first_deposit_idx",
                    "events_binds_idx",
                    "referrals_pkey",
                ][..],
                sqlx::query_scalar(&explain(&page.statement()))
                    .bind(CHAIN)
                    .bind(&measures)
                    .bind(after.block_number)
                    .bind(after.log_index)
                    .bind(through.block_number)
                    .bind(through.log_index)
                    .fetch_all(&mut *self)
                    .await,
            ),
        ];
        let mut plans: Vec<Plan> = reads
            .into_iter()
            .map(|(name, seeks, text)| {
                let text: Vec<String> = text.unwrap_or_else(|e| panic!("{name}: {e}"));
                Plan {
                    name,
                    seeks: Some(seeks),
                    text: text.join("\n"),
                }
            })
            .collect();
        // A search per named key would grow with the listed tokens times
        // the days; the page takes one per day and measure at most.
        let name = "a chain's longest day page under production's listing";
        let text: Vec<String> =
            sqlx::query_scalar(&format!("{RUN}{}", sql::STATS_DAY_COUNTS))
                .bind(&[CHAIN][..])
                .bind(&all_days)
                .bind(&production_keys.every)
                .bind(&production_keys.chains)
                .bind(&production_keys.measures)
                .bind(&production_keys.keys)
                .fetch_all(&mut *self)
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        let searches = all_days.len() * chain_measures.count();
        plans.push(
            Plan {
                name,
                seeks: Some(&["stats_counts_pkey"]),
                text: text.join("\n"),
            }
            .searching_at_most("stats_counts_pkey", searches as i64),
        );
        // The accounts per platform read names.ids whole, once per stats
        // period: the one read over a big table that scans it. Its rows are
        // one per chain and id node ever bound, at most the binds every chain
        // logged: 134 in names.handles.link's /v1/stats on 2026-12-16.
        let name = "the accounts per platform";
        let text = sqlx::raw_sql(&format!(
            "SAVEPOINT accounts; SET LOCAL enable_seqscan = on; {}; ROLLBACK TO SAVEPOINT accounts",
            explain(sql::STATS_ACCOUNTS)
        ))
        .fetch_all(&mut *self)
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .iter()
        .map(|row| row.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n");
        let scans: Vec<&str> =
            text.lines().filter(|line| line.contains("Scan")).collect();
        assert!(
            !scans.is_empty() && scans.iter().all(|line| line.contains(" on ids")),
            "{name} reads a table besides names.ids:\n{text}"
        );
        plans
    }
}
