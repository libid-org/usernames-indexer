//! The campaign reads, planned.

use crate::{
    explain,
    Plan,
};
use alloy::primitives::{
    Address,
    B256,
};
use sqlx::{
    PgConnection,
    Row,
};
use usernames_core::db::sql;

/// The campaign's reach and activity, planned.
pub(crate) trait CampaignPlans {
    /// The reach of each kind of identifier, and each activity statement
    /// over one batch that names the heavy keys of tests/sql/plan_campaign.sql.
    async fn campaign_plans(&mut self) -> Vec<Plan>;
}

impl CampaignPlans for PgConnection {
    async fn campaign_plans(&mut self) -> Vec<Plan> {
        let mut plans = Vec::new();
        let reach = sqlx::query_scalar::<_, String>(&explain(sql::CAMPAIGN_REACH))
            .bind([0, 1, 2, 3])
            .bind(["wallet", "wallet", "id_node", "handle_node"])
            .bind([
                Address::repeat_byte(0xCA).to_vec(),
                Address::repeat_byte(2).to_vec(),
                B256::repeat_byte(3).to_vec(),
                B256::repeat_byte(3).to_vec(),
            ])
            .fetch_all(&mut *self)
            .await
            .unwrap_or_else(|e| panic!("campaign reach: {e}"))
            .join("\n");
        plans.push(Plan {
            name: "campaign reach",
            seeks: Some(&[
                "address_events_history_idx:address",
                "ids_node_chain_idx|ids_pkey",
                "handles_node_chain_idx|handles_pkey",
            ]),
            text: reach,
        });
        plans.push(Plan {
            name: "campaign reach, generic",
            seeks: Some(&[
                "address_events_history_idx:address",
                "ids_node_chain_idx|ids_pkey",
                "handles_node_chain_idx|handles_pkey",
            ]),
            text: self.generic_plan(sql::CAMPAIGN_REACH).await,
        });
        // The long history, the claimer of the deep round, and a wallet the
        // volume holds nothing for, each its own entry; a period over all of
        // plan_campaign.sql's blocks.
        let wallets = [0xCA, 0xCB, 2].map(|byte| Address::repeat_byte(byte).to_vec());
        let entries = [0, 1, 2];
        // `sent` and `received` also take the listed tokens: the coin and a
        // token nobody moved, on chain 1.
        let listed_chains = [1_i64, 1];
        let listed_tokens = [0xEE, 0xE5].map(|byte| Address::repeat_byte(byte).to_vec());
        let history: &[&str] = &[
            "address_events_history_idx:address,block_time",
            "events_pkey",
        ];
        // Only `sent` limits its first-deposit seeks to the round's first:
        // `received` reads each round's deposits by that index, to net them
        // per sender. Only `received` checks its senders' identities.
        for (name, generic, statement, seeks, first_only, senders, listing) in [
            (
                "campaign sent",
                "campaign sent, generic",
                sql::CAMPAIGN_SENT,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                ][..],
                true,
                false,
                true,
            ),
            (
                "campaign received",
                "campaign received, generic",
                sql::CAMPAIGN_RECEIVED,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                    "events_handle_history_idx:handle_node,block_time",
                ][..],
                false,
                true,
                true,
            ),
            (
                "campaign referrals",
                "campaign referrals, generic",
                sql::CAMPAIGN_REFERRALS,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "referrals_referrer_idx:referrer_node,block_time",
                    "events_binds_idx:handle_node,chain_id",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                ][..],
                true,
                false,
                false,
            ),
            (
                "campaign acts",
                "campaign acts, generic",
                sql::CAMPAIGN_ACTS,
                history,
                true,
                false,
                false,
            ),
        ] {
            let explained = explain(statement);
            let mut query = sqlx::query_scalar::<_, String>(&explained)
                .bind(entries)
                .bind(&wallets)
                .bind(99_000_i64)
                .bind(200_000_i64);
            if listing {
                query = query.bind(listed_chains).bind(&listed_tokens);
            }
            let text = query
                .fetch_all(&mut *self)
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"))
                .join("\n");
            plans.push(
                Plan {
                    name,
                    seeks: Some(seeks),
                    text,
                }
                .reading_no_chain_index()
                .reading_first_deposits_once(first_only)
                .reading_senders_once(senders),
            );
            plans.push(
                Plan {
                    name: generic,
                    seeks: Some(seeks),
                    text: self.generic_plan(statement).await,
                }
                .reading_no_chain_index()
                .reading_first_deposits_once(first_only)
                .reading_senders_once(senders),
            );
        }
        plans
    }
}

/// The plan a prepared statement switches to after five executions, which
/// knows none of the values it runs with.
trait GenericPlan {
    async fn generic_plan(&mut self, statement: &str) -> String;
}

impl GenericPlan for PgConnection {
    async fn generic_plan(&mut self, statement: &str) -> String {
        sqlx::raw_sql(&format!("EXPLAIN (GENERIC_PLAN) {statement}"))
            .fetch_all(&mut *self)
            .await
            .unwrap_or_else(|e| panic!("generic plan: {e}"))
            .iter()
            .map(|row| row.get::<String, _>(0))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// What a campaign plan must not read beyond the wallets' own rows.
trait CampaignPlan: Sized {
    /// Panics if the plan seeks an `events_chain_*` index: those walk a
    /// chain's events of one token or kind, whoever sent them.
    fn reading_no_chain_index(self) -> Self;

    /// When `first_only`, panics unless every seek of
    /// `events_first_deposit_idx` sits right under a `Limit`: the round's
    /// first deposit, not its whole deposit list for each wallet.
    fn reading_first_deposits_once(self, first_only: bool) -> Self;

    /// When `senders`, panics unless the identity seek (`address_events h`)
    /// is bound by each sender's last payment (`max(`): one seek per sender,
    /// not one per payment.
    fn reading_senders_once(self, senders: bool) -> Self;
}

impl CampaignPlan for Plan {
    fn reading_no_chain_index(self) -> Self {
        let Self { name, text, .. } = &self;
        assert!(
            !text.contains("events_chain_"),
            "{name} seeks a chain-wide index:\n{text}"
        );
        self
    }

    fn reading_first_deposits_once(self, first_only: bool) -> Self {
        let Self { name, text, .. } = &self;
        let depth = |line: &str| line.len() - line.trim_start().len();
        let lines: Vec<&str> = text.lines().collect();
        for (at, line) in lines.iter().enumerate() {
            if !first_only || !line.contains("using events_first_deposit_idx") {
                continue;
            }
            let parent = lines[..at]
                .iter()
                .rev()
                .find(|above| depth(above) < depth(line) && !above.contains(':'))
                .unwrap_or_else(|| panic!("{name}: a scan with no parent:\n{text}"));
            assert!(
                parent.contains("Limit"),
                "{name} reads a round's deposits beyond its first:\n{text}"
            );
        }
        self
    }

    fn reading_senders_once(self, senders: bool) -> Self {
        if !senders {
            return self;
        }
        let Self { name, text, .. } = &self;
        let mut lines = text
            .lines()
            .skip_while(|line| !line.contains("on address_events h "));
        lines
            .next()
            .unwrap_or_else(|| panic!("{name} has no identity seek:\n{text}"));
        let bound = lines
            .find(|line| line.contains("Index Cond"))
            .unwrap_or_else(|| panic!("{name}: an identity seek with no bound:\n{text}"));
        assert!(
            bound.contains("max("),
            "{name} seeks a sender's identity per payment:\n{text}"
        );
        self
    }
}
