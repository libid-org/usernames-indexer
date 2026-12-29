//! The contracts an indexer follows, and what it reads of them from the
//! chain: their checks at startup, the registry's deployment block, and
//! their logs window by window.

use std::{
    collections::{
        BTreeSet,
        HashMap,
    },
    num::NonZeroUsize,
    ops::RangeInclusive,
};

use alloy::{
    consensus::BlockHeader,
    contract,
    eips::BlockNumberOrTag,
    network::BlockResponse,
    primitives::{
        address,
        Address,
        B256,
    },
    providers::Provider,
    rpc::types::{
        Filter,
        Log,
    },
    sol_types::SolEvent,
    transports::{
        TransportError,
        TransportErrorKind,
    },
};
use futures_util::{
    future,
    stream,
    StreamExt,
    TryStreamExt,
};
use libid_contracts::bindings::{
    escrow::HandleEscrow,
    identity::IdentityRegistry,
    referral::{
        ReferralSplitter,
        ReferralSplitterV2,
    },
};

use crate::{
    events::{
        DecodeError,
        LogPosition,
        NamesEvent,
    },
    protocol::Protocol,
};

mod splitter;

pub use splitter::{
    Splitter,
    SplitterUnparsed,
    Splitters,
    SplittersRefused,
};

/// How many block headers a window asks for at once, when its endpoint
/// leaves the block times out of the logs.
const HEADERS_AT_ONCE: usize = 8;

/// The address `HandleEscrow` names the chain's own coin by (EIP-7528).
pub const NATIVE_COIN: Address = address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE");

/// The libid contracts one indexer follows on its chain: the registry, and
/// the escrow and the referral splitters when it watches them. The registry
/// and the escrow are ERC1967 proxies, the addresses that emit; the
/// implementation behind each changes on upgrade. A splitter is no proxy: a
/// new one is a new address, listed beside the old.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contracts {
    /// The IdentityRegistry.
    pub registry: Address,
    /// The HandleEscrow, when the indexer watches one.
    pub escrow: Option<Address>,
    /// Every ReferralSplitter the chain has had, each from its start. They
    /// deposit through the escrow, so they are watched only beside one.
    pub referral_splitters: Splitters,
}

/// A contract an indexer watches, by the part it plays.
#[derive(Clone, Copy)]
enum Watched {
    Registry,
    Escrow,
    Splitter,
}

/// An event a watched contract declares and the index does not read.
struct Unread {
    topic: B256,
    signature: &'static str,
}

impl Unread {
    const fn of<E: SolEvent>() -> Self {
        Self {
            topic: E::SIGNATURE_HASH,
            signature: E::SIGNATURE,
        }
    }
}

/// The registry's proxy and ownership events.
const REGISTRY_UNREAD: &[Unread] = &[
    Unread::of::<IdentityRegistry::Initialized>(),
    Unread::of::<IdentityRegistry::OwnershipTransferStarted>(),
    Unread::of::<IdentityRegistry::OwnershipTransferred>(),
    Unread::of::<IdentityRegistry::Upgraded>(),
];

/// The escrow's proxy and ownership events.
const ESCROW_UNREAD: &[Unread] = &[
    Unread::of::<HandleEscrow::Initialized>(),
    Unread::of::<HandleEscrow::OwnershipTransferStarted>(),
    Unread::of::<HandleEscrow::OwnershipTransferred>(),
    Unread::of::<HandleEscrow::Upgraded>(),
];

/// The splitter's ownership, share and treasury events, and a
/// `ReferralSplitterV2`'s proxy and discount events: a referral's own event
/// carries the share and the treasury it paid, and what a discounted bind paid.
const SPLITTER_UNREAD: &[Unread] = &[
    Unread::of::<ReferralSplitterV2::DiscountAllowed>(),
    Unread::of::<ReferralSplitterV2::DiscountDisallowed>(),
    Unread::of::<ReferralSplitterV2::DiscountedBind>(),
    Unread::of::<ReferralSplitterV2::Initialized>(),
    Unread::of::<ReferralSplitterV2::Upgraded>(),
    Unread::of::<ReferralSplitter::OwnershipTransferStarted>(),
    Unread::of::<ReferralSplitter::OwnershipTransferred>(),
    Unread::of::<ReferralSplitter::ShareSet>(),
    Unread::of::<ReferralSplitter::TreasurySet>(),
];

impl Watched {
    /// The events this contract declares that the index does not read.
    fn unread(self) -> &'static [Unread] {
        match self {
            Self::Registry => REGISTRY_UNREAD,
            Self::Escrow => ESCROW_UNREAD,
            Self::Splitter => SPLITTER_UNREAD,
        }
    }
}

impl Contracts {
    /// Every contract whose logs the indexer reads.
    pub fn watched(&self) -> Vec<Address> {
        std::iter::once(self.registry)
            .chain(self.escrow)
            .chain(self.referral_splitters.all().iter().map(|s| s.address))
            .collect()
    }

    /// Every contract a window reads: [`Self::watched`] and the ones
    /// `protocol` names, each once, in order.
    pub fn watched_with(&self, protocol: Option<&Protocol>) -> Vec<Address> {
        let mut watched = self.watched();
        watched.extend(protocol.map(Protocol::watched).unwrap_or_default());
        watched.sort_unstable();
        watched.dedup();
        watched
    }

    /// Whether the index reads `log`: one of these contracts emitted it, a
    /// splitter at or after its start. A splitter's earlier logs belong to
    /// whatever the address was before the chain listed it.
    pub fn reads(&self, log: &Log) -> bool {
        match self.watched_as(log.address()) {
            Some(Watched::Splitter) => log
                .block_number
                .is_some_and(|block| self.referral_splitters.reads(log.address(), block)),
            Some(_) => true,
            None => false,
        }
    }

    /// Which watched contract `emitter` is.
    fn watched_as(&self, emitter: Address) -> Option<Watched> {
        if emitter == self.registry {
            Some(Watched::Registry)
        } else if Some(emitter) == self.escrow {
            Some(Watched::Escrow)
        } else if self.referral_splitters.lists(emitter) {
            Some(Watched::Splitter)
        } else {
            None
        }
    }

    /// Decode a log by the contract that emitted it: each contract's topics
    /// mean something only from that contract. The filter admits no other
    /// emitter, so one would be an RPC answering a different question.
    pub fn decode(
        &self,
        log: &Log,
    ) -> Result<Option<(NamesEvent, LogPosition)>, DecodeError> {
        match self.watched_as(log.address()) {
            Some(Watched::Registry) => NamesEvent::from_registry(log),
            Some(Watched::Escrow) => NamesEvent::from_escrow(log),
            Some(Watched::Splitter) => NamesEvent::from_splitter(log),
            None => {
                tracing::warn!(
                    emitter = %log.address(),
                    "a log from a contract the filter does not name; skipped"
                );
                Ok(None)
            }
        }
    }

    /// The signature of `log`'s event when it is one its emitter declares
    /// and the index does not read, for a log [`Self::decode`] skips. `None`
    /// is any other topic: a contract changed under the indexer, or an event
    /// the bindings carry that the index does not read yet.
    pub fn unread(&self, log: &Log) -> Option<&'static str> {
        let topic0 = log.topic0()?;
        self.watched_as(log.address())?
            .unread()
            .iter()
            .find(|event| event.topic == *topic0)
            .map(|event| event.signature)
    }

    /// Whether a topic from `emitter` that [`Self::decode`] does not read
    /// and [`Self::unread`] does not name must stop the index: skipping an
    /// escrow payment logged in a shape this build does not know would
    /// corrupt the held totals.
    pub fn reads_every_topic(&self, emitter: Address) -> bool {
        matches!(self.watched_as(emitter), Some(Watched::Escrow))
    }

    /// Whether a window that holds `log` must stop the index: its topic is
    /// unknown and its emitter's are all read
    /// ([`Self::reads_every_topic`]).
    pub fn stops_at(&self, log: &Log) -> bool {
        self.reads_every_topic(log.address())
            && self.unread(log).is_none()
            && matches!(self.decode(log), Ok(None))
    }

    /// Binary search for the block at which the registry was deployed: the
    /// first block where `eth_getCode` returns non-empty bytecode. `Ok(None)`
    /// means the contract has no code at `latest_block` — absence is an
    /// answer. An RPC failure is an `Err`, kept apart so a transient flake
    /// cannot masquerade as "not deployed" and end up cached as if it were a
    /// fact.
    ///
    /// Cost: about log2(latest_block) RPC calls (~26 for 50M blocks).
    pub async fn registry_deployment_block(
        &self,
        provider: &impl Provider,
        latest_block: u64,
    ) -> Result<Option<u64>, TransportError> {
        let address = self.registry;
        let code = provider
            .get_code_at(address)
            .block_id(BlockNumberOrTag::Number(latest_block).into())
            .await?;
        if code.is_empty() {
            return Ok(None);
        }

        let code_at_zero = provider
            .get_code_at(address)
            .block_id(BlockNumberOrTag::Number(0).into())
            .await?;
        if !code_at_zero.is_empty() {
            return Ok(Some(0));
        }

        let mut lo: u64 = 0;
        let mut hi: u64 = latest_block;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let code = provider
                .get_code_at(address)
                .block_id(BlockNumberOrTag::Number(mid).into())
                .await?;
            if code.is_empty() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(Some(lo))
    }

    /// The logs of the watched contracts, and of the ones `protocol` names,
    /// over the window `blocks`, as the endpoint answers them, in no set
    /// order. One `eth_getLogs` per `max_log_addresses` contracts reads the
    /// same window; the caller sizes windows with its `max_block_range`. A
    /// failed read fails the window so the cursor stays put and the same
    /// blocks are retried next cycle.
    pub async fn logs(
        &self,
        provider: &impl Provider,
        protocol: Option<&Protocol>,
        blocks: RangeInclusive<u64>,
        max_log_addresses: NonZeroUsize,
    ) -> Result<Vec<Log>, TransportError> {
        let watched = self.watched_with(protocol);
        let window = Filter::new()
            .from_block(BlockNumberOrTag::Number(*blocks.start()))
            .to_block(BlockNumberOrTag::Number(*blocks.end()));
        let reads = watched.chunks(max_log_addresses.get()).map(|addresses| {
            let filter = window.clone().address(addresses.to_vec());
            async move { provider.get_logs(&filter).await }
        });
        let logs: Vec<Log> = future::try_join_all(reads)
            .await?
            .into_iter()
            .flatten()
            .collect();
        Ok(logs)
    }

    /// The logs `splitter` emitted over the window `blocks` from its start
    /// on, each with its block's time, in no set order: the logs a splitter
    /// added to the list brings to blocks the chain already indexed. One
    /// `eth_getLogs`; the caller sizes windows with its `max_block_range`.
    pub async fn splitter_logs(
        &self,
        provider: &impl Provider,
        splitter: &Splitter,
        blocks: RangeInclusive<u64>,
    ) -> Result<Vec<Log>, TransportError> {
        let from = (*blocks.start()).max(splitter.from_block);
        if from > *blocks.end() {
            return Ok(Vec::new());
        }
        let filter = Filter::new()
            .from_block(BlockNumberOrTag::Number(from))
            .to_block(BlockNumberOrTag::Number(*blocks.end()))
            .address(splitter.address);
        let logs = provider.get_logs(&filter).await?;
        // Every log has to sit in the window the backfill counts as read.
        let window = from..=*blocks.end();
        if !logs.iter().all(|log| {
            log.block_number
                .is_some_and(|block| window.contains(&block))
        }) {
            return Err(TransportErrorKind::custom_str(&format!(
                "eth_getLogs {from}..{} answered a log outside the window",
                blocks.end()
            )));
        }
        self.timed(provider, logs).await
    }

    /// `logs` with the block time of each log the index reads.
    /// `blockTimestamp` is not part of `eth_getLogs`'s standard answer, and
    /// an endpoint that omits it is asked for the block's header instead:
    /// once per block, by hash so the time is the logged block's, a few
    /// blocks at a time.
    pub async fn timed(
        &self,
        provider: &impl Provider,
        mut logs: Vec<Log>,
    ) -> Result<Vec<Log>, TransportError> {
        let untimed: BTreeSet<B256> = logs
            .iter()
            .filter(|log| log.block_timestamp.is_none() && self.reads(log))
            .filter_map(|log| log.block_hash)
            .collect();
        let times: HashMap<B256, u64> = stream::iter(untimed)
            .map(|hash| async move {
                let block = provider.get_block_by_hash(hash).await?.ok_or_else(|| {
                    TransportErrorKind::custom_str(&format!(
                        "no block {hash} for the logs logged in it"
                    ))
                })?;
                Ok::<_, TransportError>((hash, block.header().timestamp()))
            })
            .buffer_unordered(HEADERS_AT_ONCE)
            .try_collect()
            .await?;
        for log in &mut logs {
            if log.block_timestamp.is_none() && self.reads(log) {
                log.block_timestamp =
                    log.block_hash.and_then(|hash| times.get(&hash).copied());
            }
        }
        Ok(logs)
    }

    /// Refuse a registry whose events this build would misread: one not
    /// keyed by circuit nodes. Checked once, at startup, before a row is
    /// touched.
    pub async fn check_registry(
        &self,
        provider: &impl Provider,
    ) -> Result<(), RegistryRefused> {
        let registry = self.registry;
        let keyed = IdentityRegistry::new(registry, provider)
            .nodeKeyed()
            .call()
            .await
            .map_err(|source| RegistryRefused::Unread {
                registry,
                source: Box::new(source),
            })?;
        if keyed {
            Ok(())
        } else {
            Err(RegistryRefused::NotNodeKeyed { registry })
        }
    }

    /// Refuse an escrow that does not resolve holders through the registry,
    /// or that names the chain's coin by another address than
    /// [`NATIVE_COIN`]; without an escrow there is nothing to refuse. An
    /// escrow keeps both for life, so an indexer checks once, at startup,
    /// before it touches a row.
    pub async fn check_escrow(
        &self,
        provider: &impl Provider,
    ) -> Result<(), EscrowRefused> {
        let Some(escrow) = self.escrow else {
            return Ok(());
        };
        let instance = HandleEscrow::new(escrow, provider);
        let (registry, native) = (instance.registry(), instance.NATIVE());
        let (resolves, native) = tokio::try_join!(registry.call(), native.call())
            .map_err(|source| EscrowRefused::Unread {
                escrow,
                source: Box::new(source),
            })?;
        if resolves != self.registry {
            return Err(EscrowRefused::OtherRegistry {
                escrow,
                registry: resolves,
                indexed: self.registry,
            });
        }
        if native != NATIVE_COIN {
            return Err(EscrowRefused::OtherNative { escrow, native });
        }
        Ok(())
    }

    /// Refuse a splitter that is not wired to the registry and the escrow
    /// this indexer follows; without a splitter there is nothing to refuse.
    /// Each listed splitter is checked.
    /// A paid referral is read from the escrow's event before it, so a
    /// splitter that pays through another escrow, or with none watched,
    /// would leave every paid referral unpaired. Both addresses are
    /// immutable in the splitter, so an indexer checks once, at startup. A
    /// start above the chain's head is refused too: nothing could confirm
    /// it, and the newest listed splitter would be named before it started.
    pub async fn check_referrals(
        &self,
        provider: &impl Provider,
    ) -> Result<(), ReferralsRefused> {
        if let Some(splitter) = self.referral_splitters.all().last() {
            let head = provider
                .get_block_number()
                .await
                .map_err(|source| ReferralsRefused::HeadUnread { source })?;
            if splitter.from_block > head {
                return Err(ReferralsRefused::NotStarted {
                    splitter: splitter.address,
                    from_block: splitter.from_block,
                    head,
                });
            }
        }
        future::try_join_all(
            self.referral_splitters
                .all()
                .iter()
                .map(|splitter| self.check_splitter(splitter.address, provider)),
        )
        .await?;
        Ok(())
    }

    /// Refuse `splitter` unless it pays the registry and the escrow indexed.
    async fn check_splitter(
        &self,
        splitter: Address,
        provider: &impl Provider,
    ) -> Result<(), ReferralsRefused> {
        let Some(escrow) = self.escrow else {
            return Err(ReferralsRefused::NoEscrow { splitter });
        };
        let instance = ReferralSplitter::new(splitter, provider);
        let unread = |source| ReferralsRefused::Unread {
            splitter,
            source: Box::new(source),
        };
        let (registry, escrow_call) = (instance.REGISTRY(), instance.ESCROW());
        let (registry, pays_through) =
            tokio::try_join!(registry.call(), escrow_call.call()).map_err(unread)?;
        if registry != self.registry || pays_through != escrow {
            return Err(ReferralsRefused::OtherContracts {
                splitter,
                registry,
                escrow: pays_through,
            });
        }
        Ok(())
    }
}

/// Why a referral splitter is refused beside the contracts an indexer follows.
#[derive(Debug, thiserror::Error)]
pub enum ReferralsRefused {
    /// The chain's head could not be read to check the starts against.
    #[error("the chain's head could not be read to check the splitters' starts")]
    HeadUnread {
        /// The call's failure.
        #[source]
        source: TransportError,
    },
    /// A splitter listed from a block the chain has not reached.
    #[error(
        "splitter {splitter} starts at block {from_block}, past the chain's head {head}"
    )]
    NotStarted {
        /// The splitter listed.
        splitter: Address,
        /// Its start.
        from_block: u64,
        /// The chain's head at startup.
        head: u64,
    },
    /// A splitter configured with no escrow to read its deposits from.
    #[error(
        "splitter {splitter} needs HANDLE_ESCROW_ADDRESS: it pays through the escrow"
    )]
    NoEscrow {
        /// The splitter configured.
        splitter: Address,
    },
    /// The splitter's `REGISTRY()` or `ESCROW()` could not be read.
    #[error("splitter {splitter}: REGISTRY() or ESCROW() could not be read")]
    Unread {
        /// The splitter asked.
        splitter: Address,
        /// The call's failure.
        #[source]
        source: Box<contract::Error>,
    },
    /// The splitter is paid by another registry or pays through another
    /// escrow.
    #[error(
        "splitter {splitter} serves registry {registry} through escrow {escrow}, \
         not the ones indexed"
    )]
    OtherContracts {
        /// The splitter asked.
        splitter: Address,
        /// The registry it takes fees from.
        registry: Address,
        /// The escrow it pays through.
        escrow: Address,
    },
}

/// Why a registry is refused.
#[derive(Debug, thiserror::Error)]
pub enum RegistryRefused {
    /// `nodeKeyed()` could not be read: not a node-keyed registry.
    #[error(
        "registry {registry}: nodeKeyed() could not be read; point it at a node-keyed libID-contracts IdentityRegistry"
    )]
    Unread {
        /// The registry asked.
        registry: Address,
        /// The call's failure.
        #[source]
        source: Box<contract::Error>,
    },
    /// The registry says it is not keyed by nodes.
    #[error("registry {registry} is not keyed by nodes")]
    NotNodeKeyed {
        /// The registry asked.
        registry: Address,
    },
}

/// Why an escrow is refused beside the registry an indexer follows.
#[derive(Debug, thiserror::Error)]
pub enum EscrowRefused {
    /// The escrow's `registry()` or `NATIVE()` could not be read.
    #[error("escrow {escrow}: registry() or NATIVE() could not be read")]
    Unread {
        /// The escrow asked.
        escrow: Address,
        /// The call's failure.
        #[source]
        source: Box<contract::Error>,
    },
    /// The escrow pays the holders of another registry.
    #[error(
        "escrow {escrow} resolves holders through registry {registry}, not {indexed}"
    )]
    OtherRegistry {
        /// The escrow asked.
        escrow: Address,
        /// The registry it resolves holders through.
        registry: Address,
        /// The registry the indexer follows.
        indexed: Address,
    },
    /// The escrow names the chain's coin by another address, so its coin
    /// rows would be filed under a token nobody asks for.
    #[error("escrow {escrow} names the chain's coin {native}, not {NATIVE_COIN}")]
    OtherNative {
        /// The escrow asked.
        escrow: Address,
        /// Its `NATIVE()`.
        native: Address,
    },
}
