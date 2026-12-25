//! Referrals: each `Referred` or `BindFee` a splitter logs, with where the escrow put a
//! paid share, and the history of the referrals a holder's handles, or one
//! handle, earned.

use super::{
    holder_nodes,
    reads::HandleText,
    sql,
    ApplyError,
    Cursor,
    HistoryCursor,
    Page,
    Position,
    Rows,
    Statement,
    Store,
    Window,
};
use crate::events::{
    EscrowEvent,
    NamesEvent,
    Outcome,
    ShareMove,
};
use alloy::primitives::{
    Address,
    B256,
    U256,
};

/// The splitter's last deposit in a window: the paid share above zero whose
/// referral event comes after it in the same transaction.
pub(crate) struct Deposit {
    tx_hash: B256,
    share: ShareMove,
}

impl Window {
    /// Where the escrow put the share `event` reports, once it is a paid
    /// referral with a share above zero (a zero share makes no deposit): its
    /// deposit is the splitter's last one before it, in its
    /// transaction and for the referrer's node. A splitter deposit is
    /// remembered here for the referral after it. Called for every event,
    /// replayed ones included, before the journal decides whether it is new.
    ///
    /// A paid referral without that deposit fails the window: the splitter
    /// checked at startup never logs one, so only another contract at its
    /// address could.
    pub(crate) fn deposit(
        &mut self,
        event: &NamesEvent,
        at: &Position,
    ) -> Result<Option<ShareMove>, ApplyError> {
        match event {
            NamesEvent::Escrow(escrow) => {
                let share = self
                    .splitters
                    .started_by(at.block)
                    .find_map(|splitter| escrow.deposit_by(splitter));
                if let Some(share) = share {
                    self.deposit = Some(Deposit {
                        tx_hash: at.tx_hash,
                        share,
                    });
                }
                Ok(None)
            }
            NamesEvent::Referred {
                referrer_node,
                share,
                outcome: Outcome::Paid,
                ..
            } if !share.is_zero() => self
                .deposit
                .take()
                .filter(|deposit| {
                    deposit.tx_hash == at.tx_hash
                        && deposit.share.handle_node == *referrer_node
                })
                .map(|deposit| Some(deposit.share))
                .ok_or(ApplyError::UnpairedReferral {
                    block: at.block,
                    log_index: at.log_index,
                }),
            NamesEvent::IdentityBound { .. }
            | NamesEvent::HandlePublished { .. }
            | NamesEvent::HandleUnpublished { .. }
            | NamesEvent::HandleRetired { .. }
            | NamesEvent::ProofVerifierConfigured { .. }
            | NamesEvent::CeremonyBound { .. }
            | NamesEvent::BindFeePaid { .. }
            | NamesEvent::BindFeeSet { .. }
            | NamesEvent::SourceFeeSet { .. }
            | NamesEvent::SourceFeeRecipientSet { .. }
            | NamesEvent::HandleRevealed { .. }
            | NamesEvent::Referred { .. } => Ok(None),
        }
    }

    /// Project a referral into the referrer's history, with the deposit
    /// that took a paid share. A bind that named no referrer has no referrer
    /// to list it; the journal keeps it.
    pub(crate) async fn book_referral(
        &mut self,
        event: &NamesEvent,
        deposit: Option<ShareMove>,
        at: &Position,
    ) -> Result<(), ApplyError> {
        let NamesEvent::Referred {
            referrer_node,
            binder,
            platform_id,
            handle_node,
            paid,
            fee,
            share,
            outcome,
            ..
        } = event
        else {
            return Ok(());
        };
        // A waived bind on the zero node names nobody and moves no share.
        // Any other outcome on it keeps its row, as a share paid to that
        // node waits in the escrow under it.
        if *outcome == Outcome::NoReferral
            || (*outcome == Outcome::Waived && referrer_node.is_zero())
        {
            return Ok(());
        }
        sqlx::query(sql::RECORD_REFERRAL)
            .bind(self.chain_id)
            .bind(at.block)
            .bind(at.log_index)
            .bind(at.block_time)
            .bind(referrer_node)
            .bind(binder)
            .bind(platform_id)
            .bind(handle_node)
            .bind(fee.to_string())
            .bind(share.to_string())
            .bind(outcome.as_str())
            .bind(deposit.map(|deposit| deposit.delivery.as_str()))
            .bind(deposit.map(|deposit| deposit.token))
            .bind(
                deposit
                    .and_then(|deposit| deposit.round)
                    .map(|round| round.to_string()),
            )
            .bind(paid.map(|paid| paid.to_string()))
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Mark the shares a claim took out of a slot's round as claimed.
    pub(crate) async fn settle_referrals(
        &mut self,
        escrow: &EscrowEvent,
    ) -> Result<(), ApplyError> {
        if self.splitters.is_empty() {
            return Ok(());
        }
        let Some(settled) = escrow.settles() else {
            return Ok(());
        };
        sqlx::query(sql::SETTLE_REFERRALS)
            .bind(self.chain_id)
            .bind(settled.handle_node)
            .bind(settled.token)
            .bind(settled.round.map(|round| round.to_string()))
            .bind(settled.delivery.as_str())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }
}

/// One referral as the store holds it, with the binder's published handle.
#[derive(Debug, sqlx::FromRow)]
pub struct ReferralRow {
    /// The chain the bind happened on.
    pub chain_id: i64,
    /// Its block.
    pub block_number: i64,
    /// Its log's index in the block.
    pub log_index: i64,
    /// The transaction that bound.
    pub tx_hash: B256,
    /// Its block's time, in unix seconds.
    pub block_time: i64,
    /// The referrer's handle node, which the share is for.
    pub referrer_node: B256,
    /// The platform the referrer's node is bound on, for a holder's
    /// referrals; a handle's leave it to the handle.
    pub referrer_platform: Option<B256>,
    /// The wallet that bound.
    pub binder: Address,
    /// The platform of the handle bound.
    pub platform_id: B256,
    /// The handle bound.
    pub handle_node: B256,
    /// The bind's fee, as Postgres prints a `numeric`.
    pub fee: String,
    /// The referrer's share of it, likewise.
    pub share: String,
    /// What the bind sent, where its splitter logged it, likewise.
    pub paid: Option<String>,
    /// What became of the share, as stored.
    pub outcome: String,
    /// Where the escrow put a paid share, as stored.
    pub delivery: Option<String>,
    /// The referrer handle's disclosed text.
    pub referrer_handle: Option<String>,
    /// The binder's published handle on the referral's chain, as it stands.
    pub binder_handle: Option<String>,
}

impl ReferralRow {
    /// The fee as the chain counts it; `None` only for a value no build
    /// writes.
    pub fn fee(&self) -> Option<U256> {
        self.fee.parse().ok()
    }

    /// The share, under the same rule.
    pub fn share(&self) -> Option<U256> {
        self.share.parse().ok()
    }
}

impl Cursor<ReferralRow> for HistoryCursor {
    fn after(row: &ReferralRow) -> Option<Self> {
        Some(Self {
            block_time: row.block_time,
            chain_id: row.chain_id,
            block_number: row.block_number,
            log_index: row.log_index,
        })
    }
}

/// Whose referrals a read lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Referrer {
    /// Every handle a holder holds, each node once, from the first chain it
    /// holds the node on.
    Holder(Address),
    /// One handle node, whether or not a bind ever filed it.
    Node(B256),
}

impl Referrer {
    /// `h`, the referrer's nodes, which the referrals read goes through.
    fn nodes(self, prefix: &str) -> Statement {
        match self {
            Self::Holder(holder) => holder_nodes(prefix, holder, None),
            Self::Node(node) => {
                let mut statement = Statement::new(format!("{prefix}{}", sql::ONE_NODE));
                statement.push_bind(node).push(" AS handle_node)\n");
                statement
            }
        }
    }
}

impl Page<HistoryCursor> {
    /// `referrer`'s referrals: a page's worth per node, then the page
    /// across them, newest first.
    pub fn referrals_lookup(&self, prefix: &str, referrer: Referrer) -> Statement {
        let newest =
            " ORDER BY r.block_time DESC, r.chain_id DESC, r.block_number DESC, \
                      r.log_index DESC";
        let mut statement = referrer.nodes(prefix);
        statement.push(sql::REFERRALS_BY_NODE);
        self.bound(&mut statement, "r");
        // The page is cut before the joins, which then run once per row it
        // serves rather than once per row each node returned.
        statement
            .push(") r")
            .push(newest)
            .push(" LIMIT ")
            .push_bind(self.fetch())
            .push(")\n")
            .push(sql::REFERRALS_HOLDER)
            .push(HandleText {
                node: "r.referrer_node",
                alias: "rv",
            })
            .push(newest);
        statement
    }
}

impl Store {
    /// The referrals `referrer` earned, newest first. A referral names a
    /// node, so it counts on every chain, once per node.
    pub async fn referrals(
        &self,
        referrer: Referrer,
        page: Page<HistoryCursor>,
    ) -> Result<Rows<ReferralRow, HistoryCursor>, sqlx::Error> {
        let rows = page
            .referrals_lookup("", referrer)
            .build_query_as()
            .fetch_all(&self.pool)
            .await?;
        Ok(page.split(rows))
    }
}
