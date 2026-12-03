//! The campaign answer as it goes on the wire: one flat record per row
//! asked, every number at a fixed path, and how far each chain is indexed.

use std::{
    collections::BTreeMap,
    fmt,
    str::FromStr,
};

use alloy::primitives::{
    Address,
    B256,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_with::{
    DeserializeFromStr,
    SerializeDisplay,
};

use super::request::Entry;
use crate::{
    api::model::ChainStatus,
    chain::NATIVE_COIN,
    db::{
        campaign::{
            Activity,
            ChainActivity,
            ListedToken,
            Payments,
        },
        ListedAddress,
        ListedAddressError,
    },
};

/// The answer: one record per row asked, in order, and each chain's
/// `/v1/status` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityAnswer {
    /// The records.
    pub data: Vec<Record>,
    /// Each chain the store holds: activity after its `lastIndexedBlock` is
    /// not in the answer yet.
    pub chains: Vec<ChainStatus>,
}

/// One row asked: its identifiers as sent, and what the wallets they reach
/// did in the period. Every figure is `null` when no identifier of the row
/// is well formed and reaches a wallet, and zero for one that did nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// The identifiers, echoed under the keys they were sent by, malformed
    /// ones included.
    #[serde(flatten)]
    pub asked: Entry,
    /// The sorted person key of each wallet the row reaches; empty when it
    /// reaches none.
    pub person_keys: Vec<B256>,
    /// Payments sent and delivered.
    pub sent: Option<PaymentFigures>,
    /// Payments received.
    pub received: Option<PaymentFigures>,
    /// Paid referral shares.
    pub referrals: Option<ReferralFigures>,
    /// Identities linked, once per wallet and identity across chains.
    pub links: Option<i64>,
    /// Names published, once per wallet and name across chains.
    pub published: Option<i64>,
}

/// Payments one way, over every chain and token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaymentFigures {
    /// How many.
    pub count: i64,
    /// The distinct wallets on the other side.
    pub counterparties: i64,
    /// What they moved in each listed token, in its smallest unit as a
    /// decimal string; `"0"` for a listed token nothing moved in.
    pub amounts: BTreeMap<TokenKey, String>,
}

/// Paid referral shares, over every chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReferralFigures {
    /// How many.
    pub count: i64,
    /// Their sum in each listed chain coin, keyed as
    /// [`PaymentFigures::amounts`] is.
    pub amounts: BTreeMap<TokenKey, String>,
}

/// A token on one chain as an `amounts` key: `<chain id>:<address>`, the
/// address in lowercase so a scoring rule's path is spelled one way.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    SerializeDisplay,
    DeserializeFromStr,
)]
pub struct TokenKey {
    /// The chain.
    pub chain_id: i64,
    /// The token; [`NATIVE_COIN`] is the chain's own coin.
    pub token: Address,
}

impl fmt::Display for TokenKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:#x}", self.chain_id, self.token)
    }
}

impl FromStr for TokenKey {
    type Err = ListedAddressError;

    fn from_str(key: &str) -> Result<Self, ListedAddressError> {
        key.parse::<ListedAddress>().map(Self::from)
    }
}

impl From<ListedAddress> for TokenKey {
    fn from(listed: ListedAddress) -> Self {
        Self {
            chain_id: listed.chain_id,
            token: listed.address,
        }
    }
}

impl Record {
    /// A row that reaches no wallet: its echo, and every figure `null`.
    pub(crate) fn not_found(asked: Entry) -> Self {
        Self {
            asked,
            person_keys: Vec::new(),
            sent: None,
            received: None,
            referrals: None,
            links: None,
            published: None,
        }
    }

    /// A row that reaches wallets: what they did, with an amount for each
    /// of `listed` and no other token.
    pub(crate) fn found(
        asked: Entry,
        person_keys: Vec<B256>,
        activity: &Activity,
        listed: &[ListedToken],
    ) -> Self {
        let zeros: BTreeMap<TokenKey, String> = listed
            .iter()
            .map(|listed| (TokenKey::from(listed.token), "0".to_owned()))
            .collect();
        let payments = |side: fn(&ChainActivity) -> &Payments| {
            PaymentFigures::of(
                activity
                    .chains
                    .iter()
                    .map(|chain| (chain.chain_id, side(chain))),
                zeros.clone(),
            )
        };
        // Referral shares are paid in each chain's coin alone.
        let coins = zeros
            .iter()
            .filter(|(key, _)| key.token == NATIVE_COIN)
            .map(|(&key, zero)| (key, zero.clone()))
            .collect();
        let referrals = activity.chains.iter().fold(
            ReferralFigures {
                count: 0,
                amounts: coins,
            },
            |mut figures, chain| {
                figures.count += chain.referrals.count;
                let coin = TokenKey {
                    chain_id: chain.chain_id,
                    token: NATIVE_COIN,
                };
                if let Some(amount) = figures.amounts.get_mut(&coin) {
                    amount.clone_from(&chain.referrals.amount);
                }
                figures
            },
        );
        Self {
            asked,
            person_keys,
            sent: Some(payments(|chain| &chain.sent)),
            received: Some(payments(|chain| &chain.received)),
            referrals: Some(referrals),
            links: Some(activity.links),
            published: Some(activity.published),
        }
    }
}

impl PaymentFigures {
    /// Each chain's payments one way, folded: counts summed, and each
    /// listed token's amount in place of its zero.
    fn of<'a>(
        chains: impl Iterator<Item = (i64, &'a Payments)>,
        amounts: BTreeMap<TokenKey, String>,
    ) -> Self {
        chains.fold(
            Self {
                count: 0,
                counterparties: 0,
                amounts,
            },
            |mut figures, (chain_id, payments)| {
                figures.counterparties += payments.counterparties;
                for token in &payments.tokens {
                    figures.count += token.count;
                    let key = TokenKey {
                        chain_id,
                        token: token.token,
                    };
                    if let Some(amount) = figures.amounts.get_mut(&key) {
                        amount.clone_from(&token.amount);
                    }
                }
                figures
            },
        )
    }
}
