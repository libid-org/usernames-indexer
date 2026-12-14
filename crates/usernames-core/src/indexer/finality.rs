//! When a block is final enough to commit.

use std::{
    fmt,
    str::FromStr,
    time::Duration,
};

use alloy::{
    eips::BlockNumberOrTag,
    providers::Provider,
};

use super::head::Head;

/// The rule that decides the newest block the loop commits. Every rule keeps
/// `CONFIRMATIONS` blocks behind the head; a tag also keeps the loop at or
/// below the block the chain's node marks with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Finality {
    /// `CONFIRMATIONS` blocks behind the head, and nothing more.
    #[default]
    Count,
    /// No further than the block the node calls `safe`.
    Safe,
    /// No further than the block the node calls `finalized`.
    Finalized,
}

impl Finality {
    /// Every rule, in the order the setting lists them.
    pub const ALL: [Self; 3] = [Self::Count, Self::Safe, Self::Finalized];

    /// The setting's spelling, which is also the block tag a tag rule asks.
    pub fn key(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Safe => "safe",
            Self::Finalized => "finalized",
        }
    }

    /// The block tag this rule follows; none for [`Self::Count`].
    fn tag(self) -> Option<BlockNumberOrTag> {
        match self {
            Self::Count => None,
            Self::Safe => Some(BlockNumberOrTag::Safe),
            Self::Finalized => Some(BlockNumberOrTag::Finalized),
        }
    }

    /// The block `provider` marks with this rule's tag; none for
    /// [`Self::Count`], which asks nothing. A node that knows no such block
    /// is an error, so a chain that names none is refused rather than
    /// followed by the count alone.
    pub async fn tagged(self, provider: &impl Provider) -> anyhow::Result<Option<Head>> {
        match self.tag() {
            Some(tag) => Head::tagged(provider, tag).await.map(Some),
            None => Ok(None),
        }
    }

    /// The number of `tagged`, this rule's block, unless its timestamp is
    /// more than `max_age` old.
    pub fn fresh(self, tagged: Head, max_age: Duration) -> Result<u64, StaleTag> {
        if tagged.older_than(max_age) {
            Err(StaleTag {
                finality: self,
                number: tagged.number,
                time: tagged.time,
            })
        } else {
            Ok(tagged.number)
        }
    }
}

/// A tagged block older than `FINALITY_MAX_AGE` while the head is recent:
/// the chain stopped finalizing, or the endpoint serves an old tag. A target
/// held there would keep the report fresh with nothing past it indexed. The
/// message names the block alone, so it stays the same on every poll that
/// sees that block and is stored once.
#[derive(Debug, thiserror::Error)]
#[error(
    "the {finality} block, block {number} stamped at unix time {time}, is older than FINALITY_MAX_AGE: the chain is not finalizing, or the endpoint serves an old tag"
)]
pub struct StaleTag {
    /// The rule whose tag it is.
    pub finality: Finality,
    /// The block's number.
    pub number: u64,
    /// The block's timestamp, in unix seconds.
    pub time: u64,
}

/// A `FINALITY` value that names no rule.
#[derive(Debug, thiserror::Error)]
#[error("unknown finality {raw:?}: use count, safe or finalized")]
pub struct UnknownFinality {
    raw: String,
}

impl FromStr for Finality {
    type Err = UnknownFinality;

    fn from_str(key: &str) -> Result<Self, UnknownFinality> {
        Self::ALL
            .into_iter()
            .find(|rule| rule.key() == key)
            .ok_or_else(|| UnknownFinality {
                raw: key.to_string(),
            })
    }
}

impl fmt::Display for Finality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.key())
    }
}

#[cfg(test)]
mod tests {
    use super::Finality;

    #[test]
    fn every_rule_reads_back_from_its_key() {
        for rule in Finality::ALL {
            assert_eq!(rule.to_string().parse::<Finality>().unwrap(), rule);
        }
        assert!("Finalized".parse::<Finality>().is_err());
        assert!("latest".parse::<Finality>().is_err());
    }
}
