//! The totals reads, planned.

use alloy::primitives::Address;
use usernames_core::{
    chain::NATIVE_COIN,
    db::{
        sql,
        ListedAddress,
    },
};

use sqlx::PgConnection;

use crate::{
    explain,
    Plan,
    CHAIN,
};

/// An address's totals, planned.
pub(crate) trait TotalsPlans {
    /// The totals of an address holding nothing, of one holding many
    /// handles, for one token and for a hundred, and of one whose node holds
    /// thousands of spam tokens anyone can deposit and referral shares.
    async fn totals_plans(&mut self) -> Vec<Plan>;
}

impl TotalsPlans for PgConnection {
    async fn totals_plans(&mut self) -> Vec<Plan> {
        // The volume's spam: 0x7a..7a holds one node, 5000 tokens deep,
        // that 10000 binds referred.
        // The coin is named on every chain, the tokens on the probed one.
        let named: Vec<_> = (0..100u8)
            .map(|i| ListedAddress {
                chain_id: CHAIN,
                address: Address::repeat_byte(0xE5 - i),
            })
            .collect();
        let holders = [
            ("totals, nothing held", Address::repeat_byte(2), 1),
            ("totals, many handles", Address::repeat_byte(0x4E), 1),
            (
                "totals, many handles and tokens",
                Address::repeat_byte(0x4E),
                named.len(),
            ),
            ("totals, a node deep in spam", Address::repeat_byte(0x7A), 1),
        ];
        let seeks: &[&str] = &[
            "handles_owner_chain_node_idx",
            "escrow_held_pkey|escrow_held_node_idx:chain_id,handle_node,token",
            "referrals_held_idx:chain_id,referrer_node,token",
        ];
        let mut plans = Vec::new();
        for (name, holder, count) in holders {
            let (chains, tokens) = ListedAddress::columns(&named[..count]);
            let text = sqlx::query_scalar::<_, String>(&explain(sql::ESCROW_TOTALS))
                .bind(holder)
                .bind(&chains)
                .bind(&tokens)
                .bind(NATIVE_COIN.to_vec())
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
                .reading_once(holder),
            );
        }
        plans
    }
}
