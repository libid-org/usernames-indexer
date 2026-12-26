//! The journal: every decoded event in typed columns, one row per log. A
//! row sets the columns its kind carries and leaves the rest NULL.

use std::str::FromStr;

use alloy::primitives::{
    Address,
    Bytes,
    B256,
    U256,
};

use sqlx::{
    Postgres,
    Transaction,
};

use super::{
    as_i64,
    sql,
    ApplyError,
    Position,
};
use crate::events::{
    EscrowEvent,
    EventKind,
    NamesEvent,
    Source,
    UnknownKind,
    UnknownOutcome,
};

/// A journal row that does not read back as the event its kind names.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// A kind this build does not write.
    #[error(transparent)]
    Kind(#[from] UnknownKind),
    /// A referral outcome this build does not write.
    #[error(transparent)]
    Outcome(#[from] UnknownOutcome),
    /// A column the kind carries is NULL.
    #[error("{kind} row without {field}")]
    Missing {
        /// The row's kind.
        kind: String,
        /// The NULL column.
        field: &'static str,
    },
    /// A number column out of a `uint256`'s range, or a count out of its
    /// type's.
    #[error("{kind} row with {field} out of range")]
    Range {
        /// The row's kind.
        kind: String,
        /// The column.
        field: &'static str,
    },
}

/// One event's columns, as the journal stores them. `handle_node` is the
/// handle the event concerns, a ceremony's and a fee's included, which is
/// what a handle history lists; numbers travel as decimal text. The other
/// fields are the event parameters of the same names.
#[derive(Debug, Default, sqlx::FromRow)]
#[expect(
    missing_docs,
    reason = "the fields are the event parameters of the same names"
)]
pub struct EventColumns {
    /// The variant, as [`NamesEvent::kind`] names it.
    pub kind: String,
    /// The handle the event concerns.
    pub handle_node: Option<B256>,
    /// The platform the event names.
    pub platform_id: Option<B256>,
    pub holder: Option<Address>,
    pub id_node: Option<B256>,
    pub observed_at: Option<i64>,
    pub ceremony_version: Option<i32>,
    pub verifier: Option<Address>,
    pub authorization_digest: Option<B256>,
    pub client_identifier: Option<Vec<u8>>,
    pub receiver: Option<Address>,
    pub token: Option<Address>,
    pub sender: Option<Address>,
    pub claimer: Option<Address>,
    pub recipient: Option<Address>,
    pub round: Option<String>,
    pub amount: Option<String>,
    pub released: Option<String>,
    pub received: Option<String>,
    pub refundable_at: Option<i64>,
    pub referrer_node: Option<B256>,
    pub referrer_platform: Option<B256>,
    pub share: Option<String>,
    pub outcome: Option<String>,
    /// A deposit's or a forward's source: both set, or neither for none.
    pub source_platform: Option<B256>,
    pub source_id: Option<B256>,
    pub source_fee: Option<String>,
    /// What a `BindFee` bind paid; `None` on every other row.
    pub paid: Option<String>,
}

/// One journal row with where its log sat, as a rollback reads the journal
/// back to rebuild the projections.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct JournalRow {
    pub(crate) block_number: i64,
    pub(crate) log_index: i64,
    pub(crate) tx_hash: B256,
    pub(crate) block_time: i64,
    #[sqlx(flatten)]
    pub(crate) event: EventColumns,
}

impl JournalRow {
    /// Where the row's log sat.
    pub(crate) fn position(&self) -> Position {
        Position {
            block: self.block_number,
            log_index: self.log_index,
            tx_hash: self.tx_hash,
            block_time: self.block_time,
        }
    }
}

impl EventColumns {
    /// The columns `event` sets, filed under the handle node it concerns,
    /// as the window's involvement decided it.
    pub fn of(event: &NamesEvent, concerned: Option<B256>) -> Result<Self, ApplyError> {
        let text = |value: &U256| Some(value.to_string());
        let base = Self {
            kind: event.kind().to_string(),
            handle_node: concerned,
            ..Self::default()
        };
        Ok(match event {
            NamesEvent::IdentityBound {
                holder,
                id_node,
                platform_id,
                observed_at,
                ceremony_version,
                ..
            } => Self {
                holder: Some(*holder),
                id_node: Some(*id_node),
                platform_id: Some(*platform_id),
                observed_at: Some(as_i64(*observed_at, "observedAt")?),
                ceremony_version: Some(i32::from(*ceremony_version)),
                ..base
            },
            NamesEvent::HandleRevealed { platform_id, .. } => Self {
                platform_id: Some(*platform_id),
                ..base
            },
            NamesEvent::HandlePublished {
                holder,
                platform_id,
                ..
            }
            | NamesEvent::HandleRetired {
                holder,
                platform_id,
                ..
            } => Self {
                holder: Some(*holder),
                platform_id: Some(*platform_id),
                ..base
            },
            NamesEvent::HandleUnpublished { holder } => Self {
                holder: Some(*holder),
                ..base
            },
            NamesEvent::ProofVerifierConfigured { verifier } => Self {
                verifier: Some(*verifier),
                ..base
            },
            NamesEvent::CeremonyBound {
                authorization_digest,
                holder,
                platform_id,
                client_identifier,
            } => Self {
                authorization_digest: Some(*authorization_digest),
                holder: Some(*holder),
                platform_id: Some(*platform_id),
                client_identifier: Some(client_identifier.to_vec()),
                ..base
            },
            NamesEvent::BindFeePaid {
                authorization_digest,
                receiver,
                amount,
            } => Self {
                authorization_digest: Some(*authorization_digest),
                receiver: Some(*receiver),
                amount: text(amount),
                ..base
            },
            NamesEvent::Escrow(EscrowEvent::Deposited {
                token,
                sender,
                round,
                amount,
                refundable_at,
                source,
                source_fee,
                ..
            }) => Self {
                token: Some(*token),
                sender: Some(*sender),
                round: text(round),
                amount: text(amount),
                refundable_at: Some(as_i64(*refundable_at, "refundableAt")?),
                source_fee: text(source_fee),
                ..Self::sourced(*source, base)
            },
            NamesEvent::BindFeeSet { fee } => Self {
                amount: text(fee),
                ..base
            },
            NamesEvent::SourceFeeSet { platform_id, fee } => Self {
                platform_id: Some(*platform_id),
                amount: text(fee),
                ..base
            },
            NamesEvent::SourceFeeRecipientSet { recipient } => Self {
                recipient: Some(*recipient),
                ..base
            },
            // In the columns a bind's fee uses, beside the referrer's own.
            NamesEvent::Referred {
                referrer_node,
                binder,
                session_id,
                referrer_platform_id,
                platform_id,
                paid,
                fee,
                share,
                outcome,
                ..
            } => Self {
                referrer_node: Some(*referrer_node),
                holder: Some(*binder),
                authorization_digest: Some(*session_id),
                referrer_platform: Some(*referrer_platform_id),
                platform_id: Some(*platform_id),
                amount: text(fee),
                share: text(share),
                outcome: Some(outcome.to_string()),
                paid: paid.as_ref().and_then(text),
                ..base
            },
            NamesEvent::Escrow(EscrowEvent::Forwarded {
                token,
                sender,
                holder,
                amount,
                received,
                source,
                ..
            }) => Self {
                token: Some(*token),
                sender: Some(*sender),
                holder: Some(*holder),
                amount: text(amount),
                received: text(received),
                ..Self::sourced(*source, base)
            },
            NamesEvent::Escrow(EscrowEvent::Claimed {
                token,
                claimer,
                recipient,
                round,
                released,
                received,
                ..
            }) => Self {
                token: Some(*token),
                claimer: Some(*claimer),
                recipient: Some(*recipient),
                round: text(round),
                released: text(released),
                received: text(received),
                ..base
            },
            NamesEvent::Escrow(EscrowEvent::Refunded {
                token,
                sender,
                recipient,
                round,
                released,
                received,
                ..
            }) => Self {
                token: Some(*token),
                sender: Some(*sender),
                recipient: Some(*recipient),
                round: text(round),
                released: text(released),
                received: text(received),
                ..base
            },
        })
    }

    /// Write the row at `at`; `false` when the journal already holds the
    /// log, which is what keeps a replayed window from applying twice.
    pub(crate) async fn journal(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        chain_id: i64,
        at: &Position,
    ) -> Result<bool, sqlx::Error> {
        let written = sqlx::query(sql::JOURNAL_EVENT)
            .bind(chain_id)
            .bind(at.block)
            .bind(at.log_index)
            .bind(at.tx_hash)
            .bind(at.block_time)
            .bind(&self.kind)
            .bind(self.handle_node)
            .bind(self.platform_id)
            .bind(self.holder)
            .bind(self.id_node)
            .bind(self.observed_at)
            .bind(self.ceremony_version)
            .bind(self.verifier)
            .bind(self.authorization_digest)
            .bind(&self.client_identifier)
            .bind(self.receiver)
            .bind(self.token)
            .bind(self.sender)
            .bind(self.claimer)
            .bind(self.recipient)
            .bind(&self.round)
            .bind(&self.amount)
            .bind(&self.released)
            .bind(&self.received)
            .bind(self.refundable_at)
            .bind(self.referrer_node)
            .bind(self.referrer_platform)
            .bind(&self.share)
            .bind(&self.outcome)
            .bind(self.source_platform)
            .bind(self.source_id)
            .bind(&self.source_fee)
            .bind(&self.paid)
            .execute(&mut **tx)
            .await?;
        Ok(written.rows_affected() == 1)
    }

    /// `base` with `source`'s columns.
    fn sourced(source: Option<Source>, base: Self) -> Self {
        Self {
            source_platform: source.map(|s| s.platform_id),
            source_id: source.map(|s| s.id),
            ..base
        }
    }

    /// The source a deposit's or a forward's columns hold.
    fn source(&self) -> Result<Option<Source>, JournalError> {
        match (self.source_platform, self.source_id) {
            (None, None) => Ok(None),
            (platform_id, id) => Ok(Some(Source {
                platform_id: self.need(platform_id, "source_platform")?,
                id: self.need(id, "source_id")?,
            })),
        }
    }

    /// A column the kind carries.
    fn need<T>(&self, value: Option<T>, field: &'static str) -> Result<T, JournalError> {
        value.ok_or_else(|| JournalError::Missing {
            kind: self.kind.clone(),
            field,
        })
    }

    /// A `uint256` column the kind carries.
    fn number(
        &self,
        value: &Option<String>,
        field: &'static str,
    ) -> Result<U256, JournalError> {
        let text = self.need(value.as_deref(), field)?;
        U256::from_str(text).map_err(|_| self.range(field))
    }

    fn range(&self, field: &'static str) -> JournalError {
        JournalError::Range {
            kind: self.kind.clone(),
            field,
        }
    }
}

/// The event a journal row holds. Disclosed text never enters the journal,
/// so a `HandleRevealed` reads back without it.
impl TryFrom<&EventColumns> for NamesEvent {
    type Error = JournalError;

    fn try_from(row: &EventColumns) -> Result<Self, JournalError> {
        let handle_node = || row.need(row.handle_node, "handle_node");
        let platform_id = || row.need(row.platform_id, "platform_id");
        let holder = || row.need(row.holder, "holder");
        let token = || row.need(row.token, "token");
        let sender = || row.need(row.sender, "sender");
        let recipient = || row.need(row.recipient, "recipient");
        let unsigned = |value: Option<i64>, field| {
            let value = row.need(value, field)?;
            u64::try_from(value).map_err(|_| row.range(field))
        };
        Ok(match row.kind.parse::<EventKind>()? {
            EventKind::IdentityBound => Self::IdentityBound {
                holder: holder()?,
                id_node: row.need(row.id_node, "id_node")?,
                handle_node: handle_node()?,
                platform_id: platform_id()?,
                observed_at: unsigned(row.observed_at, "observed_at")?,
                ceremony_version: u16::try_from(
                    row.need(row.ceremony_version, "ceremony_version")?,
                )
                .map_err(|_| row.range("ceremony_version"))?,
            },
            EventKind::HandleRevealed => Self::HandleRevealed {
                platform_id: platform_id()?,
                handle_node: handle_node()?,
                handle: None,
            },
            EventKind::HandlePublished => Self::HandlePublished {
                holder: holder()?,
                platform_id: platform_id()?,
                handle_node: handle_node()?,
            },
            EventKind::HandleRetired => Self::HandleRetired {
                platform_id: platform_id()?,
                handle_node: handle_node()?,
                holder: holder()?,
            },
            EventKind::HandleUnpublished => Self::HandleUnpublished { holder: holder()? },
            EventKind::ProofVerifierConfigured => Self::ProofVerifierConfigured {
                verifier: row.need(row.verifier, "verifier")?,
            },
            EventKind::CeremonyBound => Self::CeremonyBound {
                authorization_digest: row
                    .need(row.authorization_digest, "authorization_digest")?,
                holder: holder()?,
                platform_id: platform_id()?,
                client_identifier: Bytes::copy_from_slice(
                    row.need(row.client_identifier.as_deref(), "client_identifier")?,
                ),
            },
            EventKind::BindFeePaid => Self::BindFeePaid {
                authorization_digest: row
                    .need(row.authorization_digest, "authorization_digest")?,
                receiver: row.need(row.receiver, "receiver")?,
                amount: row.number(&row.amount, "amount")?,
            },
            EventKind::Deposited => Self::Escrow(EscrowEvent::Deposited {
                handle_node: handle_node()?,
                token: token()?,
                sender: sender()?,
                round: row.number(&row.round, "round")?,
                amount: row.number(&row.amount, "amount")?,
                refundable_at: unsigned(row.refundable_at, "refundable_at")?,
                source: row.source()?,
                // An older indexer's deposit has none.
                source_fee: match row.source_fee {
                    Some(_) => row.number(&row.source_fee, "source_fee")?,
                    None => U256::ZERO,
                },
            }),
            EventKind::Forwarded => Self::Escrow(EscrowEvent::Forwarded {
                handle_node: handle_node()?,
                token: token()?,
                sender: sender()?,
                holder: holder()?,
                amount: row.number(&row.amount, "amount")?,
                received: row.number(&row.received, "received")?,
                source: row.source()?,
            }),
            EventKind::Claimed => Self::Escrow(EscrowEvent::Claimed {
                handle_node: handle_node()?,
                token: token()?,
                claimer: row.need(row.claimer, "claimer")?,
                recipient: recipient()?,
                round: row.number(&row.round, "round")?,
                released: row.number(&row.released, "released")?,
                received: row.number(&row.received, "received")?,
            }),
            EventKind::Refunded => Self::Escrow(EscrowEvent::Refunded {
                handle_node: handle_node()?,
                token: token()?,
                sender: sender()?,
                recipient: recipient()?,
                round: row.number(&row.round, "round")?,
                released: row.number(&row.released, "released")?,
                received: row.number(&row.received, "received")?,
            }),
            EventKind::Referred => Self::Referred {
                referrer_node: row.need(row.referrer_node, "referrer_node")?,
                binder: holder()?,
                session_id: row.need(row.authorization_digest, "authorization_digest")?,
                referrer_platform_id: row
                    .need(row.referrer_platform, "referrer_platform")?,
                platform_id: platform_id()?,
                handle_node: handle_node()?,
                paid: row
                    .paid
                    .is_some()
                    .then(|| row.number(&row.paid, "paid"))
                    .transpose()?,
                fee: row.number(&row.amount, "amount")?,
                share: row.number(&row.share, "share")?,
                outcome: row.need(row.outcome.as_deref(), "outcome")?.parse()?,
            },
            EventKind::BindFeeSet => Self::BindFeeSet {
                fee: row.number(&row.amount, "amount")?,
            },
            EventKind::SourceFeeSet => Self::SourceFeeSet {
                platform_id: platform_id()?,
                fee: row.number(&row.amount, "amount")?,
            },
            EventKind::SourceFeeRecipientSet => Self::SourceFeeRecipientSet {
                recipient: recipient()?,
            },
        })
    }
}
