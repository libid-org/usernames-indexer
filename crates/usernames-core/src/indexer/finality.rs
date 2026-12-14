//! When a block is final enough to commit.

use std::{
    fmt,
    str::FromStr,
};

use alloy::{
    consensus::BlockHeader,
    eips::BlockNumberOrTag,
    network::BlockResponse,
    providers::Provider,
};
use anyhow::Context;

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

    /// The number of the block `provider` marks with this rule's tag; none
    /// for [`Self::Count`], which asks nothing. A node that knows no such
    /// block is an error, so a chain that names none is refused rather than
    /// followed by the count alone.
    pub async fn tagged(self, provider: &impl Provider) -> anyhow::Result<Option<u64>> {
        let Some(tag) = self.tag() else {
            return Ok(None);
        };
        let block = provider
            .get_block_by_number(tag)
            .await
            .with_context(|| format!("eth_getBlockByNumber({self})"))?
            .with_context(|| format!("eth_getBlockByNumber answered no {self} block"))?;
        Ok(Some(block.header().number()))
    }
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
