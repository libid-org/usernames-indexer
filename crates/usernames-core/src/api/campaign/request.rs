//! The campaign request: a batch of identifiers and a period, read without
//! ever holding more than the batch allows, and each identifier turned into
//! what the chain keys by.

use std::{
    fmt,
    marker::PhantomData,
};

use alloy::primitives::{
    Address,
    B256,
};
use chrono::{
    DateTime,
    FixedOffset,
};
use libid_identity::platforms::PLATFORM_X;
use serde::{
    de::{
        IgnoredAny,
        SeqAccess,
        Visitor,
    },
    Deserialize,
    Deserializer,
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
/// each under its key, with room for whitespace. Refused before parsing.
pub const MAX_BODY_BYTES: usize = 128 * 1024;

/// What one row asks by: any of the four identifiers, as sent.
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
}

/// The body: exactly one of the entry list or a list of one identifier type,
/// and the period `[from, to)`.
#[serde_as]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default)]
    entries: Option<Capped<Entry>>,
    #[serde(default)]
    wallets: Option<Capped<String>>,
    #[serde(default)]
    x_ids: Option<Capped<String>>,
    #[serde(default)]
    x_usernames: Option<Capped<String>>,
    #[serde(default)]
    emails: Option<Capped<String>>,
    #[serde_as(as = "DisplayFromStr")]
    from: DateTime<FixedOffset>,
    #[serde_as(as = "DisplayFromStr")]
    to: DateTime<FixedOffset>,
}

/// Why a parsed body is still refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// None, or more than one, of the five lists.
    NotOneList,
    /// More than [`MAX_IDENTIFIERS`] identifiers.
    TooMany,
    /// `from` is not before `to`.
    EmptyPeriod,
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
            from,
            to,
        } = self;
        let seconds = |time: DateTime<FixedOffset>| u64::try_from(time.timestamp()).ok();
        let period = seconds(from)
            .zip(seconds(to))
            .and_then(|(from, to)| Period::new(from, to).ok())
            .ok_or(Refused::EmptyPeriod)?;
        let typed = |list: Option<Capped<String>>, entry: fn(String) -> Entry| {
            list.map(|list| list.map(entry))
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
        ];
        let mut sent = lists.into_iter().flatten();
        let (Some(list), None) = (sent.next(), sent.next()) else {
            return Err(Refused::NotOneList);
        };
        if list.overflowed
            || list.items.iter().map(Entry::count).sum::<usize>() > MAX_IDENTIFIERS
        {
            return Err(Refused::TooMany);
        }
        Ok((list.items, period))
    }
}

impl Entry {
    /// The identifiers it carries.
    fn count(&self) -> usize {
        [&self.wallet, &self.x_id, &self.x_username, &self.email]
            .into_iter()
            .flatten()
            .count()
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

/// A list read up to [`MAX_IDENTIFIERS`] items: past that it only counts,
/// skipping each further item without keeping it.
#[derive(Debug)]
pub(crate) struct Capped<T> {
    items: Vec<T>,
    overflowed: bool,
}

impl<T> Capped<T> {
    fn map<U>(self, f: impl FnMut(T) -> U) -> Capped<U> {
        Capped {
            items: self.items.into_iter().map(f).collect(),
            overflowed: self.overflowed,
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Capped<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(CappedVisitor(PhantomData))
    }
}

struct CappedVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for CappedVisitor<T> {
    type Value = Capped<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Capped<T>, A::Error> {
        let mut items = Vec::new();
        while items.len() < MAX_IDENTIFIERS {
            match seq.next_element()? {
                Some(item) => items.push(item),
                None => {
                    return Ok(Capped {
                        items,
                        overflowed: false,
                    })
                }
            }
        }
        let mut overflowed = false;
        while seq.next_element::<IgnoredAny>()?.is_some() {
            overflowed = true;
        }
        Ok(Capped { items, overflowed })
    }
}
