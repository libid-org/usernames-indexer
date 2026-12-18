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

/// 996 of the volume's addresses: with the four heavy keys, a batch of
/// 1,000 rows.
const VOLUME_WALLETS: &str = include_str!("../sql/plan_volume_wallets.sql");

/// What `reach` seeks: a wallet's own history, an identity's or a handle's
/// rows, each bind by its handle, a rename's retire by its block, and a
/// handle's retire after its last bind in its own history.
const REACH_SEEKS: &[&str] = &[
    "address_events_history_idx:address,block_time",
    "ids_node_chain_idx|ids_pkey",
    "handles_node_chain_idx|handles_pkey",
    "events_binds_idx:handle_node,chain_id",
    "events_pkey:chain_id,block_number",
    "events_handle_history_idx:handle_node,block_time",
];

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
            .bind(200_000_i64)
            .fetch_all(&mut *self)
            .await
            .unwrap_or_else(|e| panic!("campaign reach: {e}"))
            .join("\n");
        plans.push(
            Plan {
                name: "campaign reach",
                seeks: Some(REACH_SEEKS),
                text: reach,
            }
            .reading_no_chain_index()
            .reading_node_history(true),
        );
        plans.push(
            Plan {
                name: "campaign reach, generic",
                seeks: Some(REACH_SEEKS),
                text: self.generic_plan(sql::CAMPAIGN_REACH).await,
            }
            .reading_no_chain_index()
            .reading_node_history(true),
        );
        // The long history, the claimer of the deep round, a wallet the
        // volume holds nothing for, and the sender behind 3000 forwards, each
        // its own entry; a period over all of plan_campaign.sql's blocks.
        let wallets =
            [0xCA, 0xCB, 2, 0xC5].map(|byte| Address::repeat_byte(byte).to_vec());
        let entries = [0, 1, 2, 3];
        // A batch of 1,000 rows: those four and 996 of the volume's
        // addresses, each its own entry, the referrer of 10,000 forwards
        // among them.
        let mut batch = wallets.to_vec();
        batch.extend(
            sqlx::query_scalar::<_, Vec<u8>>(VOLUME_WALLETS)
                .fetch_all(&mut *self)
                .await
                .expect("the volume's wallets"),
        );
        let batch_entries: Vec<i32> = (0..1_000).collect();
        assert_eq!(batch.len(), batch_entries.len(), "a batch of 1,000 rows");
        let history: &[&str] = &[
            "address_events_history_idx:address,block_time",
            "events_pkey",
        ];
        // Of these, only `received` reads a node's history, between a claimed
        // round's first deposit and its claim; `paid` reaches a deposit's claim
        // through the node's binds and the binders' own claims.
        let statements = [
            (
                "campaign paid",
                "campaign paid, generic",
                "campaign paid, 1,000 rows",
                sql::CAMPAIGN_PAID,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_binds_idx:handle_node,chain_id",
                ][..],
                false,
            ),
            (
                "campaign received",
                "campaign received, generic",
                "campaign received, 1,000 rows",
                sql::CAMPAIGN_RECEIVED,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                    "events_handle_history_idx:handle_node,block_time",
                ][..],
                true,
            ),
            (
                "campaign referrals",
                "campaign referrals, generic",
                "campaign referrals, 1,000 rows",
                sql::CAMPAIGN_REFERRALS,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "referrals_referrer_idx:referrer_node,block_time",
                    "events_binds_idx:handle_node,chain_id",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                ][..],
                false,
            ),
            (
                "campaign acts",
                "campaign acts, generic",
                "campaign acts, 1,000 rows",
                sql::CAMPAIGN_ACTS,
                history,
                false,
            ),
        ];
        for (name, generic, batched, statement, seeks, walks_nodes) in statements {
            let text = self.batch_plan(name, statement, &entries, &wallets).await;
            plans.push(
                Plan {
                    name,
                    seeks: Some(seeks),
                    text,
                }
                .reading_no_chain_index()
                .reading_first_deposits_once(!walks_nodes)
                .reading_node_history(walks_nodes),
            );
            plans.push(
                Plan {
                    name: generic,
                    seeks: Some(seeks),
                    text: self.generic_plan(statement).await,
                }
                .reading_no_chain_index()
                .reading_first_deposits_once(!walks_nodes)
                .reading_node_history(walks_nodes),
            );
            // Over 1,000 rows each wallet still seeks its own history: the
            // other wallets' binds and claims outnumber the batch's, so a
            // read of a whole kind would read theirs too. An entry drops the
            // payments and invites between its own wallets, a few.
            plans.push(
                Plan {
                    name: batched,
                    seeks: Some(seeks),
                    text: self
                        .batch_plan(batched, statement, &batch_entries, &batch)
                        .await,
                }
                .reading_no_chain_index()
                .reading_first_deposits_once(!walks_nodes)
                .reading_node_history(walks_nodes)
                .anti_joining_by_hash(),
            );
        }
        plans
    }
}

/// An activity statement's plan over one batch.
trait BatchPlan {
    /// `statement`'s plan over `entries` and `wallets`, in a period over all
    /// of plan_campaign.sql's blocks.
    async fn batch_plan(
        &mut self,
        name: &str,
        statement: &str,
        entries: &[i32],
        wallets: &[Vec<u8>],
    ) -> String;
}

impl BatchPlan for PgConnection {
    async fn batch_plan(
        &mut self,
        name: &str,
        statement: &str,
        entries: &[i32],
        wallets: &[Vec<u8>],
    ) -> String {
        sqlx::query_scalar::<_, String>(&explain(statement))
            .bind(entries)
            .bind(wallets)
            .bind(99_000_i64)
            .bind(200_000_i64)
            .fetch_all(&mut *self)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"))
            .join("\n")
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

    /// Unless `walks_nodes`, panics if the plan seeks
    /// `events_handle_history_idx`: a node's history grows with every
    /// deposit anyone sends it.
    fn reading_node_history(self, walks_nodes: bool) -> Self;

    /// Panics if the plan anti-joins in a nested loop: an entry drops the
    /// payments and invites between its own wallets, and a nested loop over
    /// the batch compares every row with every entry.
    fn anti_joining_by_hash(self) -> Self;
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

    fn reading_node_history(self, walks_nodes: bool) -> Self {
        let Self { name, text, .. } = &self;
        assert!(
            walks_nodes || !text.contains("events_handle_history_idx"),
            "{name} walks a node's history:\n{text}"
        );
        self
    }

    fn anti_joining_by_hash(self) -> Self {
        let Self { name, text, .. } = &self;
        assert!(
            !text.contains("Nested Loop Anti Join"),
            "{name} anti-joins in a nested loop:\n{text}"
        );
        self
    }
}
