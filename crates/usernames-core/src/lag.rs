//! Whether an index may answer for its chain: the one rule the ENS gateway
//! and the read API's per-chain routes share, so supervision sees what both
//! refuse.

use std::time::Duration;

use chrono::TimeDelta;

use crate::db::IndexPosition;

/// How many blocks an index may trail its indexer's target and still
/// answer, unless the operator sets another.
pub const DEFAULT_MAX_LAG_BLOCKS: u64 = 32;

/// How far behind the chain an answer would be.
///
/// Against the TARGET, not the chain head: the indexer only ever advances
/// the cursor to `head - CONFIRMATIONS`, or to the node's tagged block under
/// a `FINALITY` tag, so a caught-up index sits permanently that far behind
/// the head, and measured that way a healthy
/// deployment would refuse forever. And WHETHER the report is still good,
/// because the target is the indexer's own claim: a loop that stopped
/// leaves target and cursor frozen together, so by blocks alone a dead
/// indexer reads as caught up for as long as it stays dead. The report it
/// makes beside the target expires on its own schedule, and that notices.
pub enum Lag {
    /// Read from an index: this many blocks behind the target its indexer
    /// last set, and this long before that indexer's report expires —
    /// negative once it has.
    Indexed {
        /// Blocks the cursor trails the target.
        blocks: u64,
        /// How long until the indexer's report expires.
        valid_for: TimeDelta,
    },
    /// An index that cannot say. Treated as too stale, because a source that
    /// does not know its own position has not earned the right to deny a
    /// binding.
    Unknown,
}

impl Lag {
    /// The lag an index position amounts to. Missing pieces are `Unknown`,
    /// and unknown is refused: folding it into "no lag" is how a gateway ends
    /// up signing authoritative nulls off a wiped database — a chain still
    /// in its first window, or one a replay reset, produces it.
    pub fn of(position: Option<IndexPosition>) -> Self {
        match position.map(|position| (position.lag_blocks(), position.valid_for)) {
            Some((Some(blocks), Some(valid_for))) => Self::Indexed { blocks, valid_for },
            _ => Self::Unknown,
        }
    }

    /// Why an index in this position may not answer, if it may not. The one
    /// rule the gate and `/status` share, so supervision sees what the gate
    /// sees.
    pub fn staleness(&self, max_lag_blocks: u64) -> Option<Staleness> {
        match *self {
            Self::Indexed { valid_for, .. } if valid_for < TimeDelta::zero() => Some(
                Staleness::Expired(valid_for.abs().to_std().unwrap_or_default()),
            ),
            Self::Indexed { blocks, .. } if blocks > max_lag_blocks => {
                Some(Staleness::Behind(blocks))
            }
            Self::Indexed { .. } => None,
            Self::Unknown => Some(Staleness::Unknown),
        }
    }
}

/// Why an index was refused an answer.
#[derive(Debug)]
pub enum Staleness {
    /// The cursor trails the target by this many blocks.
    Behind(u64),
    /// The indexer's last report expired this long ago.
    Expired(Duration),
    /// The index cannot report its position at all.
    Unknown,
}

impl Staleness {
    /// What the refusal tells the caller.
    pub fn message(&self) -> String {
        match self {
            Self::Behind(lag) => {
                format!("read model is {lag} blocks behind; not answering")
            }
            Self::Expired(ago) => {
                format!(
                    "the indexer's last report expired {}s ago; not answering",
                    ago.as_secs()
                )
            }
            Self::Unknown => {
                "read model cannot report its position; not answering".into()
            }
        }
    }
}
