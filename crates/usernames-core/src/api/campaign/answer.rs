//! The campaign answer as it goes on the wire: one flat record of counts
//! per row asked, and how far each chain is indexed.

use alloy::primitives::B256;
use serde::{
    Deserialize,
    Serialize,
};

use super::request::Entry;
use crate::{
    api::model::ChainStatus,
    db::campaign::{
        Accounts,
        Activity,
    },
    nodes::KnownPlatform,
};

/// The answer: one record per row asked, in order, and each chain's
/// `/v1/status` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityAnswer {
    /// The records.
    pub data: Vec<Record>,
    /// Each chain the store holds: activity after its `lastIndexedBlock` is
    /// not in the answer yet. A period's answer is final once every chain
    /// answers `lagBlocks` of at most 32 and an `indexerReportedAt` at least
    /// 600 seconds after `to`: each identifier reaches the wallet it was
    /// linked to at `to`. An identity first linked after `to` is not found
    /// for that period, and so is one that, after `to`, re-linked away from a
    /// username another account had taken.
    pub chains: Vec<ChainStatus>,
}

/// One row asked: its identifiers as sent, and what the wallets they reach
/// did in the period, counted over every chain. Every count is `null` when
/// no identifier of the row is well formed and reaches a wallet, and zero
/// for one that did nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// The identifiers, echoed under the keys they were sent by, malformed
    /// ones included: snake_case as the request spells them, beside the
    /// camelCase counts.
    #[serde(flatten)]
    pub asked: Entry,
    /// The sorted person key of each wallet the row reaches; empty when it
    /// reaches none.
    pub person_keys: Vec<B256>,
    /// [`Activity::transfers`].
    pub transfers: Option<i64>,
    /// [`Activity::new_people`].
    pub new_people: Option<i64>,
    /// [`Activity::joined`].
    pub joined: Option<i64>,
    /// [`Activity::active`].
    pub active: Option<i64>,
    /// [`Activity::received`].
    pub received: Option<i64>,
    /// [`Activity::referrals`].
    pub referrals: Option<i64>,
    /// X's count of [`Activity::referred_accounts`]. Distinct within the
    /// period: a partner summing periods counts an account once in each
    /// period it was bound in.
    pub referred_x_accounts: Option<i64>,
    /// [`Activity::referred_accounts`], every platform's key present.
    /// Distinct within the period, like `referredXAccounts`.
    pub referred_accounts: Option<Accounts>,
    /// [`Activity::links`].
    pub links: Option<i64>,
    /// X's count of [`Activity::accounts`]. Distinct within the period, like
    /// `referredXAccounts`.
    pub x_accounts: Option<i64>,
    /// [`Activity::accounts`], every platform's key present. Distinct within
    /// the period, like `referredXAccounts`.
    pub accounts: Option<Accounts>,
    /// [`Activity::published`].
    pub published: Option<i64>,
}

impl Record {
    /// A row that reaches no wallet: its echo, and every count `null`.
    pub(crate) fn not_found(asked: Entry) -> Self {
        Self {
            asked,
            person_keys: Vec::new(),
            transfers: None,
            new_people: None,
            joined: None,
            active: None,
            received: None,
            referrals: None,
            referred_x_accounts: None,
            referred_accounts: None,
            links: None,
            x_accounts: None,
            accounts: None,
            published: None,
        }
    }

    /// A row that reaches wallets: what they did.
    pub(crate) fn found(
        asked: Entry,
        person_keys: Vec<B256>,
        activity: Activity,
    ) -> Self {
        let Activity {
            transfers,
            new_people,
            joined,
            active,
            received,
            referrals,
            referred_accounts,
            links,
            accounts,
            published,
        } = activity;
        Self {
            asked,
            person_keys,
            transfers: Some(transfers),
            new_people: Some(new_people),
            joined: Some(joined),
            active: Some(active),
            received: Some(received),
            referrals: Some(referrals),
            referred_x_accounts: Some(referred_accounts.of(KnownPlatform::X)),
            referred_accounts: Some(referred_accounts),
            links: Some(links),
            x_accounts: Some(accounts.of(KnownPlatform::X)),
            accounts: Some(accounts),
            published: Some(published),
        }
    }
}
