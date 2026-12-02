//! The campaign answer as it goes on the wire: one row per row asked, the
//! read's activity per chain with totals over chains, and how far each
//! chain is indexed.

use alloy::primitives::{
    Address,
    B256,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::request::Entry;
use crate::{
    api::model::ChainStatus,
    db::{
        campaign::{
            Activity,
            ChainActivity,
            Payments,
            Tally,
            TokenAmount,
        },
        ChainStatusRow,
    },
};

/// The answer: one row per row asked, in order, and how far each chain is
/// indexed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityAnswer {
    /// The rows.
    pub rows: Vec<Row>,
    /// Each chain the store holds: activity after its last indexed block is
    /// not in the answer yet.
    pub chains: Vec<Indexed>,
}

/// One row: the identifiers it was asked by, as sent, and what they reach.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    /// The identifiers, echoed as sent, malformed ones included.
    pub asked: Entry,
    /// The sorted person key of each wallet the row reaches; empty when it
    /// reaches none.
    pub person_keys: Vec<B256>,
    /// What those wallets did in the period; `null` when no identifier of
    /// the row is well formed and reaches a wallet, zeros for one that did
    /// nothing.
    pub activity: Option<RowActivity>,
}

/// What a row's wallets did: counts over every chain, and each chain's
/// figures, which amounts never leave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowActivity {
    /// Counts over every chain.
    pub totals: Totals,
    /// Each chain where the wallets did anything.
    pub chains: Vec<ChainFigures>,
}

/// Counts over every chain. Amounts are per chain and token only: a sum
/// across tokens or chains would add unlike units.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    /// Payments sent and delivered.
    pub sent: i64,
    /// Payments received.
    pub received: i64,
    /// Identities linked, once per wallet and identity across chains.
    pub links: i64,
    /// Paid referral shares.
    pub referrals: i64,
    /// Names published, once per wallet and name across chains.
    pub published: i64,
}

/// One chain's figures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainFigures {
    /// The chain.
    pub chain_id: i64,
    /// Payments sent and delivered.
    pub sent: PaymentFigures,
    /// Payments received.
    pub received: PaymentFigures,
    /// Identities linked, once per wallet and identity.
    pub links: i64,
    /// Paid referral shares, and their sum in the chain's coin.
    pub referrals: CountAmount,
    /// Refunds taken back, per token.
    pub refunds: Vec<TokenFigures>,
    /// Bind fees paid, and their sum in the chain's coin.
    pub bind_fees: CountAmount,
    /// Names published.
    pub published: i64,
}

/// Payments one way on one chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentFigures {
    /// Per token: the chain's coin and the listed tokens only.
    pub tokens: Vec<TokenFigures>,
    /// The distinct wallets on the other side, over every token.
    pub counterparties: i64,
}

/// A count and its amount in one token, in the token's smallest unit as a
/// decimal string.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenFigures {
    /// The token; `0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE` is the chain's
    /// own coin.
    pub token: Address,
    /// How many.
    pub count: i64,
    /// What they moved.
    pub amount: String,
}

/// A count and its amount in the chain's coin, as a decimal string of its
/// smallest unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountAmount {
    /// How many.
    pub count: i64,
    /// What they moved.
    pub amount: String,
}

/// How far one chain is indexed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Indexed {
    /// The chain.
    pub chain_id: i64,
    /// The last block whose events the answer holds.
    pub last_indexed_block: Option<u64>,
    /// Blocks the index trails the chain's confirmed head. A period's
    /// answer is final once every chain answers at most 32 here and an
    /// `indexer_reported_at` at least 600 seconds after its end.
    pub lag_blocks: Option<u64>,
    /// Unix seconds at which the chain's indexer last reported.
    pub indexer_reported_at: Option<u64>,
}

impl From<ChainStatusRow> for Indexed {
    fn from(row: ChainStatusRow) -> Self {
        let status = ChainStatus::of(row);
        Self {
            chain_id: status.chain_id,
            last_indexed_block: status.last_indexed_block,
            lag_blocks: status.lag_blocks,
            indexer_reported_at: status.indexer_reported_at,
        }
    }
}

impl From<Activity> for RowActivity {
    fn from(activity: Activity) -> Self {
        let chains: Vec<ChainFigures> =
            activity.chains.into_iter().map(Into::into).collect();
        // Links and published names are distinct across chains: a wallet
        // binding one id on two chains is one link, not two.
        let totals = chains.iter().fold(
            Totals {
                links: activity.links,
                published: activity.published,
                ..Totals::default()
            },
            |totals, chain| Totals {
                sent: totals.sent + chain.sent.count(),
                received: totals.received + chain.received.count(),
                referrals: totals.referrals + chain.referrals.count,
                ..totals
            },
        );
        Self { totals, chains }
    }
}

impl From<ChainActivity> for ChainFigures {
    fn from(chain: ChainActivity) -> Self {
        Self {
            chain_id: chain.chain_id,
            sent: chain.sent.into(),
            received: chain.received.into(),
            links: chain.links,
            referrals: chain.referrals.into(),
            refunds: chain.refunds.into_iter().map(Into::into).collect(),
            bind_fees: chain.bind_fees.into(),
            published: chain.published,
        }
    }
}

impl From<Payments> for PaymentFigures {
    fn from(payments: Payments) -> Self {
        Self {
            tokens: payments.tokens.into_iter().map(Into::into).collect(),
            counterparties: payments.counterparties,
        }
    }
}

impl PaymentFigures {
    /// The payments over every token.
    fn count(&self) -> i64 {
        self.tokens.iter().map(|token| token.count).sum()
    }
}

impl From<TokenAmount> for TokenFigures {
    fn from(amount: TokenAmount) -> Self {
        Self {
            token: amount.token,
            count: amount.count,
            amount: amount.amount,
        }
    }
}

impl From<Tally> for CountAmount {
    fn from(tally: Tally) -> Self {
        Self {
            count: tally.count,
            amount: tally.amount,
        }
    }
}
