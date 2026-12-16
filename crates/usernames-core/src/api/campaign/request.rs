//! The campaign request: a batch of identifiers and a period, and each
//! identifier turned into what the chain keys by.

use alloy::primitives::{
    Address,
    B256,
};
use chrono::{
    DateTime,
    FixedOffset,
};
use libid_identity::platforms::{
    PLATFORM_TELEGRAM,
    PLATFORM_X,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_with::{
    serde_as,
    DisplayFromStr,
};

use crate::{
    db::campaign::{
        Identifier,
        Period,
    },
    nodes::KnownPlatform,
};

/// The most identifiers one request may carry, across all its entries.
pub(crate) const MAX_IDENTIFIERS: usize = 1_000;

/// The most bytes a body may hold: a thousand of the longest identifiers,
/// each under its key, with room for whitespace. Refused before parsing, so
/// it also bounds what a parse holds.
pub const MAX_BODY_BYTES: usize = 128 * 1024;

/// What one row asks by: any of the five identifiers of one person, as
/// sent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// An EVM wallet, `0x` and 40 hex digits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wallet: Option<String>,
    /// An X account's numeric id, as a string of digits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub x_id: Option<String>,
    /// An X username, without the `@`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub x_username: Option<String>,
    /// A Google account's email address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    /// A Telegram account's numeric id, as a string of digits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telegram_id: Option<String>,
}

/// The body: exactly one of the entry list or a list of one identifier type,
/// and the period `[from, to)`.
#[serde_as]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default)]
    entries: Option<Vec<Entry>>,
    #[serde(default)]
    wallets: Option<Vec<String>>,
    #[serde(default)]
    x_ids: Option<Vec<String>>,
    #[serde(default)]
    x_usernames: Option<Vec<String>>,
    #[serde(default)]
    emails: Option<Vec<String>>,
    #[serde(default)]
    telegram_ids: Option<Vec<String>>,
    #[serde_as(as = "DisplayFromStr")]
    from: DateTime<FixedOffset>,
    #[serde_as(as = "DisplayFromStr")]
    to: DateTime<FixedOffset>,
}

/// Why a parsed body is still refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// None, or more than one, of the six lists.
    NotOneList,
    /// More than [`MAX_IDENTIFIERS`] identifiers.
    TooMany,
    /// `from` is not before `to`.
    EmptyPeriod,
    /// A Telegram id with a leading zero: the chain hashes the digits as
    /// sent, so it would name another node than the account's own.
    PaddedTelegramId,
}

impl Request {
    /// The rows to answer, in the order sent, and the period.
    pub(crate) fn rows(self) -> Result<(Vec<Entry>, Period), Refused> {
        let Self {
            entries,
            wallets,
            x_ids,
            x_usernames,
            emails,
            telegram_ids,
            from,
            to,
        } = self;
        let seconds = |time: DateTime<FixedOffset>| u64::try_from(time.timestamp()).ok();
        let period = seconds(from)
            .zip(seconds(to))
            .and_then(|(from, to)| Period::new(from, to).ok())
            .ok_or(Refused::EmptyPeriod)?;
        let typed = |list: Option<Vec<String>>, entry: fn(String) -> Entry| {
            list.map(|list| list.into_iter().map(entry).collect())
        };
        let lists = [
            entries,
            typed(wallets, |wallet| Entry {
                wallet: Some(wallet),
                ..Entry::default()
            }),
            typed(x_ids, |x_id| Entry {
                x_id: Some(x_id),
                ..Entry::default()
            }),
            typed(x_usernames, |x_username| Entry {
                x_username: Some(x_username),
                ..Entry::default()
            }),
            typed(emails, |email| Entry {
                email: Some(email),
                ..Entry::default()
            }),
            typed(telegram_ids, |telegram_id| Entry {
                telegram_id: Some(telegram_id),
                ..Entry::default()
            }),
        ];
        let mut sent = lists.into_iter().flatten();
        let (Some(entries), None) = (sent.next(), sent.next()) else {
            return Err(Refused::NotOneList);
        };
        if entries.iter().map(Entry::count).sum::<usize>() > MAX_IDENTIFIERS {
            return Err(Refused::TooMany);
        }
        if entries.iter().any(Entry::padded_telegram_id) {
            return Err(Refused::PaddedTelegramId);
        }
        Ok((entries, period))
    }
}

impl Entry {
    /// The identifiers it carries.
    fn count(&self) -> usize {
        [
            &self.wallet,
            &self.x_id,
            &self.x_username,
            &self.email,
            &self.telegram_id,
        ]
        .into_iter()
        .flatten()
        .count()
    }

    /// Whether its Telegram id starts with a zero, as no Telegram account's
    /// id does.
    fn padded_telegram_id(&self) -> bool {
        self.telegram_id
            .as_deref()
            .is_some_and(|id| id.starts_with('0'))
    }

    /// What the chain keys each well-formed identifier by. A malformed one
    /// costs only its own answer.
    pub(crate) fn identifiers(&self) -> Vec<Identifier> {
        [
            self.wallet
                .as_deref()
                .and_then(wallet)
                .map(Identifier::Wallet),
            self.x_id
                .as_deref()
                .and_then(|id| PLATFORM_X.id_node(id).ok())
                .map(|node| Identifier::IdNode(B256::from(node))),
            self.x_username
                .as_deref()
                .and_then(|name| KnownPlatform::X.handle_node(name).ok())
                .map(Identifier::HandleNode),
            self.email
                .as_deref()
                .filter(|email| email.bytes().filter(|&b| b == b'@').count() == 1)
                .and_then(|email| KnownPlatform::Google.handle_node(email).ok())
                .map(Identifier::HandleNode),
            self.telegram_id
                .as_deref()
                .and_then(|id| PLATFORM_TELEGRAM.id_node(id).ok())
                .map(|node| Identifier::IdNode(B256::from(node))),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

/// A wallet as `0x` and 40 hex digits, any case.
fn wallet(text: &str) -> Option<Address> {
    let hex = text.strip_prefix("0x")?;
    (hex.len() == 40).then(|| hex.parse().ok()).flatten()
}
