//! The campaign reads, planned.

use crate::{
    explain,
    Plan,
};
use alloy::primitives::{
    Address,
    B256,
};
use sqlx::PgConnection;
use usernames_core::{
    chain::NATIVE_COIN,
    db::{
        sql,
        ListedAddress,
    },
};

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
        // The long history, the claimer of the deep round, and a wallet the
        // volume holds nothing for, each its own entry; the coin and one
        // token listed on chain 1, each with a minimum; a period over all of
        // plan_campaign.sql's blocks.
        let wallets = [0xCA, 0xCB, 2].map(|byte| Address::repeat_byte(byte).to_vec());
        let entries = [0, 1, 2];
        let (chains, tokens) = ListedAddress::columns(&[
            ListedAddress {
                chain_id: 1,
                address: NATIVE_COIN,
            },
            ListedAddress {
                chain_id: 1,
                address: Address::repeat_byte(0xE5),
            },
        ]);
        let minimums = ["10", "10"];
        let history: &[&str] = &[
            "address_events_history_idx:address,block_time",
            "events_pkey",
        ];
        for (name, statement, seeks) in [
            (
                "campaign sent",
                sql::CAMPAIGN_SENT,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                ][..],
            ),
            (
                "campaign received",
                sql::CAMPAIGN_RECEIVED,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                    "events_handle_history_idx:handle_node,block_time",
                ][..],
            ),
            (
                "campaign referrals",
                sql::CAMPAIGN_REFERRALS,
                &[
                    "address_events_history_idx:address,block_time",
                    "events_pkey",
                    "referrals_referrer_idx:referrer_node,block_time",
                    "events_binds_idx:handle_node,chain_id",
                    "events_first_deposit_idx:handle_node,chain_id,token,round",
                ][..],
            ),
            ("campaign acts", sql::CAMPAIGN_ACTS, history),
        ] {
            let text = sqlx::query_scalar::<_, String>(&explain(statement))
                .bind(entries)
                .bind(&wallets)
                .bind(99_000_i64)
                .bind(200_000_i64)
                .bind(&chains)
                .bind(&tokens)
                .bind(minimums)
                .fetch_all(&mut *self)
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"))
                .join("\n");
            plans.push(Plan {
                name,
                seeks: Some(seeks),
                text,
            });
        }
        plans
    }
}
