//! The referral splitters a chain has had, each read from the block it
//! started at: a replaced splitter keeps its history, and the newest one
//! names the bind fee.

use std::{
    fmt,
    num::ParseIntError,
    ops::RangeInclusive,
    str::FromStr,
};

use alloy::{
    hex::FromHexError,
    primitives::Address,
};

/// A ReferralSplitter and the first block whose logs the index reads from
/// it; written `0x…@block`, or a bare address for block 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Splitter {
    /// The splitter's address.
    pub address: Address,
    /// The first block its logs count from, and its fee is read at.
    pub from_block: u64,
}

impl Splitter {
    /// Whether the index reads `address`'s log at `block` as this splitter's.
    pub fn reads(&self, address: Address, block: u64) -> bool {
        self.address == address && block >= self.from_block
    }
}

/// Why a splitter's text is not `0x…@block`.
#[derive(Debug, thiserror::Error)]
pub enum SplitterUnparsed {
    /// The address part is not a 20-byte hex address.
    #[error("splitter address: {0}")]
    Address(#[from] FromHexError),
    /// The block after `@` is not a block number.
    #[error("splitter block: {0}")]
    Block(#[from] ParseIntError),
}

impl From<Address> for Splitter {
    /// A splitter read from the chain's first block.
    fn from(address: Address) -> Self {
        Self {
            address,
            from_block: 0,
        }
    }
}

impl FromStr for Splitter {
    type Err = SplitterUnparsed;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let text = text.trim();
        let (address, from_block) = match text.split_once('@') {
            Some((address, block)) => (address, block.parse()?),
            None => (text, 0),
        };
        Ok(Self {
            address: address.parse()?,
            from_block,
        })
    }
}

impl fmt::Display for Splitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.address, self.from_block)
    }
}

/// Every splitter a chain lists, oldest start first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Splitters(Vec<Splitter>);

/// Why a list of splitters is refused.
#[derive(Debug, thiserror::Error)]
pub enum SplittersRefused {
    /// One address listed twice: its logs would count under two starts.
    #[error("splitter {0} is listed twice")]
    Repeated(Address),
    /// Two splitters start at one block: neither is the newest there.
    #[error("two splitters start at block {0}")]
    SameStart(u64),
}

impl From<Splitter> for Splitters {
    fn from(splitter: Splitter) -> Self {
        Self(vec![splitter])
    }
}

impl TryFrom<Vec<Splitter>> for Splitters {
    type Error = SplittersRefused;

    fn try_from(mut list: Vec<Splitter>) -> Result<Self, Self::Error> {
        list.sort_by_key(|splitter| splitter.from_block);
        for (i, splitter) in list.iter().enumerate() {
            if list[..i].iter().any(|s| s.address == splitter.address) {
                return Err(SplittersRefused::Repeated(splitter.address));
            }
        }
        if let Some(pair) = list
            .windows(2)
            .find(|pair| pair[0].from_block == pair[1].from_block)
        {
            return Err(SplittersRefused::SameStart(pair[0].from_block));
        }
        Ok(Self(list))
    }
}

impl Splitters {
    /// The list, oldest start first.
    pub fn all(&self) -> &[Splitter] {
        &self.0
    }

    /// Whether the chain lists no splitter.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The block `address` is read from, when it is listed.
    pub fn start_of(&self, address: Address) -> Option<u64> {
        self.0
            .iter()
            .find(|splitter| splitter.address == address)
            .map(|splitter| splitter.from_block)
    }

    /// Whether `address` is a listed splitter, at any block.
    pub fn lists(&self, address: Address) -> bool {
        self.0.iter().any(|splitter| splitter.address == address)
    }

    /// Whether the index reads `address`'s log at `block` as a splitter's:
    /// a listed splitter, at or after its start.
    pub fn reads(&self, address: Address, block: u64) -> bool {
        self.0.iter().any(|splitter| splitter.reads(address, block))
    }

    /// The splitters started at or before `block`, a stored row's block.
    pub fn started_by(&self, block: i64) -> impl Iterator<Item = Address> + '_ {
        self.0
            .iter()
            .filter(move |s| {
                i64::try_from(s.from_block).is_ok_and(|start| start <= block)
            })
            .map(|splitter| splitter.address)
    }

    /// The splitter that names the bind fee at `block`: the newest one
    /// started at or before it.
    pub fn at(&self, block: u64) -> Option<Address> {
        self.0
            .iter()
            .rev()
            .find(|splitter| splitter.from_block <= block)
            .map(|splitter| splitter.address)
    }

    /// Whether a listed splitter starts at a block in `blocks`.
    pub fn start_within(&self, blocks: RangeInclusive<u64>) -> bool {
        self.0
            .iter()
            .any(|splitter| blocks.contains(&splitter.from_block))
    }
}
