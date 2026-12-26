//! The read API's answers, as the wire carries them.
//!
//! Serialized by the handlers and deserialized by whatever reads the API in
//! Rust — the integration suites first of all, so a test asserts on the type
//! a caller gets rather than on JSON it picks apart by hand. Every field
//! serializes in camelCase; addresses are EIP-55 strings and nodes 0x-hex.

use alloy::primitives::{
    Address,
    Bytes,
    B256,
    U256,
    U512,
};
use std::{
    fmt,
    str::FromStr,
};

use serde::{
    Deserialize,
    Serialize,
};
use serde_with::{
    serde_as,
    DeserializeFromStr,
    DisplayFromStr,
    SerializeDisplay,
};

use super::prices::Price;
pub use crate::events::{
    Delivery,
    Outcome,
    Role,
};
use crate::{
    events::{
        EscrowEvent,
        NamesEvent,
        Source,
    },
    nodes::{
        KnownPlatform,
        Platform,
    },
    protocol::PlatformState,
    referral::Code,
};

/// One error shape for the whole API, beside the HTTP status: a stable code
/// and prose. The code is the machine-readable half of the contract — a UI
/// that renders "retired" differently from "never claimed" branches on it,
/// not on English sentences that may be reworded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// The error itself.
    pub error: ErrorDetail,
}

/// Why a request was refused, stable and machine-readable: a UI branches on
/// it, never on the prose beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// No chain in scope binds the handle.
    HandleNotBound,
    /// Under `?view=final`: no final binding answers, and a chain in scope
    /// is withheld: its newer bind or retirement of the handle is not final
    /// yet, or its index has not reached its final block.
    HandleNotFinal,
    /// The handle was bound and retired: it no longer resolves.
    HandleRetired,
    /// No chain in scope binds the account.
    IdNotBound,
    /// No chain has bound a handle node the referral code names.
    CodeNotIssued,
    /// More than one bound handle node starts with the referral code's
    /// bytes, so it names none; each node goes by a longer code.
    CodeAmbiguous,
    /// Text the platform could never hold as a handle.
    HandleImpossible,
    /// No indexer has committed a first window for the chains in scope.
    NotSynced,
    /// The one chain asked for is behind, its indexer's report expired, or
    /// its position is unknown: the ENS gateway refuses it too. Other chains
    /// keep answering.
    Stale,
    /// The stats computation failed moments ago; it runs again once
    /// `STATS_DEADLINE` has passed, so a retry shortly after can succeed.
    StatsBackingOff,
    /// Neither a known platform key nor a 0x-hex platform id.
    InvalidPlatform,
    /// Not an address.
    InvalidAddress,
    /// Not a 0x-hex 32-byte handle node.
    InvalidNode,
    /// Not a 0x-hex 32-byte transaction hash.
    InvalidTxHash,
    /// Not a referral code: the base58 of 8 to 32 bytes.
    InvalidCode,
    /// Not a chain id.
    InvalidChain,
    /// Not a cursor the list handed out.
    InvalidCursor,
    /// A query value or body the route refuses.
    InvalidArgument,
    /// A path that does not parse.
    InvalidPath,
    /// A query string that does not parse.
    InvalidQuery,
    /// No key, or a key the campaign route does not answer.
    Unauthorized,
    /// Every batch the campaign route answers at once is taken; retry
    /// shortly.
    Busy,
    /// A failure of the service, whatever the request.
    Internal,
}

/// The two halves of an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorDetail {
    /// Stable and machine-readable.
    pub code: ErrorCode,
    /// For humans; may be reworded.
    pub message: String,
}

/// One chain the store holds, as its indexer last left it.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainStatus {
    /// The chain.
    pub chain_id: i64,
    /// The names the chain goes by in an ENS name, as its indexer declared
    /// them.
    pub names: Vec<String>,
    /// The contract the rows were indexed from, as the indexer recorded it.
    pub contract: Option<Address>,
    /// The HandleEscrow the escrow rows were indexed from, when the indexer
    /// watches one.
    pub escrow: Option<Address>,
    /// The ReferralSplitter the bind fee is paid to: the newest started by
    /// the block the protocol values were read at, or by the replay's first
    /// block before any read. Absent while those values are withdrawn, and
    /// when the indexer watches no splitter.
    pub referral_splitter: Option<Address>,
    /// The cursor: the last block whose window committed.
    pub last_indexed_block: Option<u64>,
    /// The chain head as the indexer last saw it.
    pub chain_head_block: Option<u64>,
    /// The highest block the chain's `FINALITY` rule called final that any
    /// poll stored since the last clear: `CONFIRMATIONS` behind the head under
    /// `count`, and no further than the node's `safe` or `finalized` block
    /// under a tag. A process start clears it, and so do a rollback below it,
    /// a reorg that replaced every kept block and stops the chain for a
    /// replay, and a poll whose head stands below the newest kept block while
    /// it stands past the kept block that poll matched, as a shorter fork's. Stored with each window, or by a poll with none over a cursor
    /// whose newest kept hash the chain still holds, it can stand above the
    /// cursor during a catch-up. Absent after a clear until a poll stores it:
    /// by a window, by such a poll, or before the first window when the
    /// cursor stands at it or past it on a block the chain still holds.
    pub final_block: Option<u64>,
    /// Blocks the cursor trails the target, the block the indexer last set
    /// out to reach, `CONFIRMATIONS` behind the head it saw; the number
    /// `/ens/status` reports and `ENS_MAX_LAG_BLOCKS` bounds. Small and
    /// steady is healthy; growing means the loop is stalled or starved —
    /// `last_window_error` says which. Absent before the first window.
    pub lag_blocks: Option<u64>,
    /// Unix seconds at which the indexer last reported. `lag_blocks` cannot
    /// show a stopped loop — its two terms are both that loop's writes and
    /// freeze together — so watch this and `report_valid_for` too.
    pub indexer_reported_at: Option<u64>,
    /// Seconds until the indexer's last report expires, negative once it
    /// has: past zero the ENS gateway refuses this chain's index. Absent
    /// before a report, or when the stored expiry is out of range, which the
    /// gateway refuses too.
    pub report_valid_for: Option<i64>,
    /// The last window failure, while the most recent window failed.
    pub last_window_error: Option<String>,
    /// The registry's `proofVerifier()` at `protocol_block`: the one
    /// contract that checks every claim on this chain. Absent while unset.
    pub proof_verifier: Option<Address>,
    /// The `fee()` at `protocol_block` of the newest splitter started by
    /// then, in wei as a decimal string: what a bind through it pays,
    /// exactly, with a referral or without.
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub bind_fee: Option<U256>,
    /// The block every protocol value here was read at: the indexer reads
    /// them again after any event that can change one. Absent, with every
    /// protocol value, until the first read.
    pub protocol_block: Option<u64>,
    /// The registry's `OPERATION_DOMAIN`, which an authorization digest
    /// binds.
    pub operation_domain: Option<B256>,
    /// The registry's `nodeKeyed()`.
    pub node_keyed: Option<bool>,
    /// The splitter's `shareBps()`: the referrer's part of `bind_fee`, in
    /// basis points.
    pub share_bps: Option<u16>,
    /// The escrow's `sourceFeeRecipient()`: who receives every source fee.
    /// Absent while unset.
    pub source_fee_recipient: Option<Address>,
    /// Each platform this build knows, at `protocol_block`.
    pub platforms: Vec<PlatformStatus>,
}

/// One platform's protocol values on a chain, as its contracts answered them
/// at the chain's `protocolBlock`. A value whose view reverts, or whose
/// contract is not configured, is absent.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformStatus {
    /// The platform.
    pub platform: KnownPlatform,
    /// The id the contracts key the platform by.
    pub platform_id: B256,
    /// The registry's `acceptsBindings(platformId)`.
    pub accepts_bindings: Option<bool>,
    /// The Proof Verifier's `verifierOf(platformId, 1)`.
    pub verifier: Option<Address>,
    /// The registry's `quoteBind(platformId, 1)` in wei, as a decimal
    /// string: what a bind's proof costs on top of `bindFee`.
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub quote: Option<U256>,
    /// The verifier's proof lifetime, in seconds.
    pub proof_lifetime: Option<u64>,
    /// The verifier's Notary Service; the signed-token platforms hold none.
    pub notary_service: Option<Address>,
    /// That Notary Service's `fee()` per attestation in wei, as a decimal
    /// string.
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub notary_fee: Option<U256>,
    /// The verifier's JWT root list, on the signed-token platforms.
    pub jwt_roots: Option<Address>,
    /// The escrow's `sourceFee(platformId)` in wei, as a decimal string:
    /// what a deposit whose source is on this platform pays on top of its
    /// amount, `"0"` for none. Absent until the escrow answers `sourceFee`.
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub source_fee: Option<U256>,
}

impl From<PlatformState> for PlatformStatus {
    fn from(state: PlatformState) -> Self {
        Self {
            platform: state.platform,
            platform_id: state.platform.id(),
            accepts_bindings: state.accepts_bindings,
            verifier: state.verifier,
            quote: state.quote,
            proof_lifetime: state.proof_lifetime,
            notary_service: state.notary_service,
            notary_fee: state.notary_fee,
            jwt_roots: state.jwt_roots,
            source_fee: state.source_fee,
        }
    }
}

/// `GET /v1/status`: every chain the store holds. Empty on a database no
/// indexer has touched, and still a 200 — the status is how a caller learns
/// that.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    /// Every chain, by id.
    pub chains: Vec<ChainStatus>,
    /// The read-model version the indexers write.
    pub indexer_version: String,
}

/// One chain's answer to `resolveHandle`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleBinding {
    /// The chain the handle is bound on.
    pub chain_id: i64,
    /// The wallet the handle resolves to.
    pub owner: Address,
    /// The proof-freshness watermark.
    pub observed_at: i64,
    /// The ceremony version that proved the binding.
    pub ceremony_version: i64,
    /// The account id node the handle points back at (`idNodeByHandle`).
    pub id_node: B256,
    /// The handle's text, once this chain disclosed it.
    pub handle: Option<String>,
    /// The block of the last bind at this node, a re-proof by the same holder
    /// included; under `?view=final`, at or below the chain's `finalBlock`.
    /// `null` on a binding an older indexer wrote that its chain's indexer has
    /// not filled yet, which `?view=final` withholds; a binding an older
    /// indexer rebound or retired keeps its earlier block until then.
    pub block: Option<i64>,
}

/// `GET /v1/resolve/handle/{platform}/{handle}` and
/// `GET /v1/resolve/handle-node/{handleNode}`: the wallet a handle node
/// resolves to on each chain it is bound on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleResolution {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// The node the chain filed the handle under.
    pub handle_node: B256,
    /// One per chain, in chain order; never empty.
    pub bindings: Vec<HandleBinding>,
    /// Under `?view=final`: the chains left out, in chain order: those whose
    /// newest bind or retirement at the node is not final yet, and those
    /// whose index has not reached their final block, or that have none, as
    /// after the indexer starts until its first poll stores one. A holder
    /// read across chains is complete only while this is empty.
    #[serde(default)]
    pub withheld: Vec<i64>,
}

/// One chain's answer to `resolveId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdBinding {
    /// The chain the account is bound on.
    pub chain_id: i64,
    /// The wallet that proved the account.
    pub owner: Address,
    /// The proof-freshness watermark.
    pub observed_at: i64,
    /// The ceremony version that proved the binding.
    pub ceremony_version: i64,
    /// The handle's text, once disclosed and while still the account's — the
    /// `handleNodeById`/`idNodeByHandle` round trip.
    pub handle: Option<String>,
    /// The handle node this account last proved (`handleNodeById`).
    pub handle_node: B256,
    /// Whether the handle is the wallet's name.
    pub published: bool,
}

/// `GET /v1/resolve/id-node/{idNode}`: the wallet an id node resolves to on
/// each chain it is bound on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdResolution {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// The node the chain filed the account under.
    pub id_node: B256,
    /// One per chain, in chain order; never empty.
    pub bindings: Vec<IdBinding>,
}

/// One identity a wallet proved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressIdentity {
    /// The chain the identity was proved on: a wallet is the same address
    /// everywhere, its bindings are not.
    pub chain_id: i64,
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// The node the chain filed the account under.
    pub id_node: B256,
    /// The handle's text, once disclosed and while still the account's.
    pub handle: Option<String>,
    /// The handle node the account last proved.
    pub handle_node: B256,
    /// The proof-freshness watermark.
    pub observed_at: i64,
    /// The ceremony version that proved the binding.
    pub ceremony_version: i64,
    /// Whether the handle still resolves to this wallet.
    pub resolves: bool,
    /// Whether this is the wallet's name.
    pub published: bool,
}

/// `GET /v1/resolve/address/{address}`: every identity a wallet proved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressResolution {
    /// The wallet asked about.
    pub address: Address,
    /// In chain, platform, id-node order.
    pub identities: Vec<AddressIdentity>,
}

/// One search hit: a live, disclosed handle, its owner, and the id node it
/// pairs with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
    /// The chain the handle is bound on.
    pub chain_id: i64,
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// The handle's text.
    pub handle: String,
    /// The node the chain filed the handle under.
    pub handle_node: B256,
    /// The wallet it resolves to.
    pub owner: Address,
    /// The account id node behind it.
    pub id_node: B256,
    /// Whether this handle is the owner's name.
    pub published: bool,
}

/// `GET /v1/search`: the page asked for, and what it was matched against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResults {
    /// The folded text the hits were matched against, when there was one.
    pub query: Option<String>,
    /// The wallet the hits are linked to, when one was asked for.
    pub owner: Option<Address>,
    /// The page size served.
    pub limit: i64,
    /// How many hits the page skipped past `after`, or from the top.
    pub offset: i64,
    /// Ranked: exact matches by chain and node; then prefix and substring
    /// matches, shortest first; then fuzzy matches, most similar first;
    /// ties by handle, chain and node. A holder's handles with no `q` are by
    /// handle, chain and node.
    pub hits: Vec<SearchHit>,
    /// Pass as `after` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// The handle an event, an amount or a request concerns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleRef {
    /// The platform's short key, when known.
    pub platform: Option<KnownPlatform>,
    /// The platform id, once a request or an event named it (a bind, a
    /// reveal, a publish or a retire): a deposit names only the node.
    pub platform_id: Option<B256>,
    /// The node the chain filed the handle under.
    pub handle_node: B256,
    /// The handle's text, once the chain disclosed it.
    pub handle: Option<String>,
}

/// `GET /v1/referral/code/{code}` and `GET /v1/referral/node/{node}/code`:
/// the handle a referral code names, and how a landing page shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Referrer {
    /// The code asked for, or the shortest code that names the node.
    pub code: Code,
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform the handle lives on.
    pub platform_id: B256,
    /// The node the code names.
    pub handle_node: B256,
    /// The handle's text, where a holder published it as its name; `None`
    /// keeps the handle hidden.
    pub primary_handle: Option<String>,
    /// The handle's text, once any chain disclosed it: a reveal, a publish or
    /// a payment to the handle by text through the escrow; `None` while no
    /// chain has.
    pub handle: Option<String>,
    /// The chains the handle is bound on now; empty once retired everywhere,
    /// when the code still names it.
    pub chains: Vec<i64>,
}

/// The post a deposit says it pays for, as its sender logged it, unchecked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostSource {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the deposit logged.
    pub platform_id: B256,
    /// The post's id: a big-endian integer, or text left-aligned and
    /// zero-padded, as the platform's template says.
    pub id: B256,
}

impl From<Source> for PostSource {
    fn from(source: Source) -> Self {
        Self {
            platform: Platform::known_of(source.platform_id),
            platform_id: source.platform_id,
            id: source.id,
        }
    }
}

/// One event, typed by its `kind`: the journal kinds, with each event's
/// fields named the way the contract names them. A `uint256` is a decimal
/// string, as in the journal: token amounts do not fit a JSON number.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[expect(
    missing_docs,
    reason = "the fields are the log parameters of the same names"
)]
pub enum HistoryEvent {
    IdentityBound {
        holder: Address,
        id_node: B256,
        handle_node: B256,
        platform_id: B256,
        observed_at: u64,
        ceremony_version: u16,
    },
    HandleRevealed {
        platform_id: B256,
        handle_node: B256,
    },
    HandlePublished {
        holder: Address,
        platform_id: B256,
        handle_node: B256,
    },
    HandleRetired {
        platform_id: B256,
        handle_node: B256,
        holder: Address,
    },
    HandleUnpublished {
        holder: Address,
    },
    ProofVerifierConfigured {
        verifier: Address,
    },
    CeremonyBound {
        authorization_digest: B256,
        holder: Address,
        platform_id: B256,
        client_identifier: Bytes,
    },
    BindFeePaid {
        authorization_digest: B256,
        receiver: Address,
        #[serde_as(as = "DisplayFromStr")]
        amount: U256,
    },
    Deposited {
        handle_node: B256,
        token: Address,
        sender: Address,
        #[serde_as(as = "DisplayFromStr")]
        round: U256,
        #[serde_as(as = "DisplayFromStr")]
        amount: U256,
        refundable_at: u64,
        /// The post the deposit says it pays for; `null` for none.
        source: Option<PostSource>,
        /// What the sender paid for the source, in the chain's own coin;
        /// `"0"` without one.
        #[serde_as(as = "DisplayFromStr")]
        source_fee: U256,
    },
    Forwarded {
        handle_node: B256,
        token: Address,
        sender: Address,
        holder: Address,
        #[serde_as(as = "DisplayFromStr")]
        amount: U256,
        #[serde_as(as = "DisplayFromStr")]
        received: U256,
        /// As a `deposited`'s.
        source: Option<PostSource>,
    },
    Claimed {
        handle_node: B256,
        token: Address,
        claimer: Address,
        recipient: Address,
        #[serde_as(as = "DisplayFromStr")]
        round: U256,
        #[serde_as(as = "DisplayFromStr")]
        released: U256,
        #[serde_as(as = "DisplayFromStr")]
        received: U256,
    },
    Refunded {
        handle_node: B256,
        token: Address,
        sender: Address,
        recipient: Address,
        #[serde_as(as = "DisplayFromStr")]
        round: U256,
        #[serde_as(as = "DisplayFromStr")]
        released: U256,
        #[serde_as(as = "DisplayFromStr")]
        received: U256,
    },
    Referred {
        referrer_node: B256,
        binder: Address,
        session_id: B256,
        referrer_platform_id: B256,
        platform_id: B256,
        handle_node: B256,
        #[serde_as(as = "Option<DisplayFromStr>")]
        #[serde(skip_serializing_if = "Option::is_none")]
        paid: Option<U256>,
        #[serde_as(as = "DisplayFromStr")]
        fee: U256,
        #[serde_as(as = "DisplayFromStr")]
        share: U256,
        outcome: Outcome,
    },
    BindFeeSet {
        #[serde_as(as = "DisplayFromStr")]
        fee: U256,
    },
    SourceFeeSet {
        platform_id: B256,
        #[serde_as(as = "DisplayFromStr")]
        fee: U256,
    },
    SourceFeeRecipientSet {
        recipient: Address,
    },
}

/// The wire's copy of a journaled event: the same fields, so a client reads
/// what the chain emitted, in a type the journal's format does not bind.
/// Disclosed text is the entry's [`HandleRef`], shown under the visibility
/// policy.
impl From<NamesEvent> for HistoryEvent {
    fn from(event: NamesEvent) -> Self {
        match event {
            NamesEvent::IdentityBound {
                holder,
                id_node,
                handle_node,
                platform_id,
                observed_at,
                ceremony_version,
            } => Self::IdentityBound {
                holder,
                id_node,
                handle_node,
                platform_id,
                observed_at,
                ceremony_version,
            },
            NamesEvent::HandleRevealed {
                platform_id,
                handle_node,
                handle: _,
            } => Self::HandleRevealed {
                platform_id,
                handle_node,
            },
            NamesEvent::HandlePublished {
                holder,
                platform_id,
                handle_node,
            } => Self::HandlePublished {
                holder,
                platform_id,
                handle_node,
            },
            NamesEvent::HandleRetired {
                platform_id,
                handle_node,
                holder,
            } => Self::HandleRetired {
                platform_id,
                handle_node,
                holder,
            },
            NamesEvent::HandleUnpublished { holder } => {
                Self::HandleUnpublished { holder }
            }
            NamesEvent::ProofVerifierConfigured { verifier } => {
                Self::ProofVerifierConfigured { verifier }
            }
            NamesEvent::CeremonyBound {
                authorization_digest,
                holder,
                platform_id,
                client_identifier,
            } => Self::CeremonyBound {
                authorization_digest,
                holder,
                platform_id,
                client_identifier,
            },
            NamesEvent::BindFeePaid {
                authorization_digest,
                receiver,
                amount,
            } => Self::BindFeePaid {
                authorization_digest,
                receiver,
                amount,
            },
            NamesEvent::Escrow(EscrowEvent::Deposited {
                handle_node,
                token,
                sender,
                round,
                amount,
                refundable_at,
                source,
                source_fee,
            }) => Self::Deposited {
                handle_node,
                token,
                sender,
                round,
                amount,
                refundable_at,
                source: source.map(PostSource::from),
                source_fee,
            },
            NamesEvent::Escrow(EscrowEvent::Forwarded {
                handle_node,
                token,
                sender,
                holder,
                amount,
                received,
                source,
            }) => Self::Forwarded {
                handle_node,
                token,
                sender,
                holder,
                amount,
                received,
                source: source.map(PostSource::from),
            },
            NamesEvent::Escrow(EscrowEvent::Claimed {
                handle_node,
                token,
                claimer,
                recipient,
                round,
                released,
                received,
            }) => Self::Claimed {
                handle_node,
                token,
                claimer,
                recipient,
                round,
                released,
                received,
            },
            NamesEvent::Escrow(EscrowEvent::Refunded {
                handle_node,
                token,
                sender,
                recipient,
                round,
                released,
                received,
            }) => Self::Refunded {
                handle_node,
                token,
                sender,
                recipient,
                round,
                released,
                received,
            },
            NamesEvent::Referred {
                referrer_node,
                binder,
                session_id,
                referrer_platform_id,
                platform_id,
                handle_node,
                paid,
                fee,
                share,
                outcome,
            } => Self::Referred {
                referrer_node,
                binder,
                session_id,
                referrer_platform_id,
                platform_id,
                handle_node,
                paid,
                fee,
                share,
                outcome,
            },
            NamesEvent::BindFeeSet { fee } => Self::BindFeeSet { fee },
            NamesEvent::SourceFeeSet { platform_id, fee } => {
                Self::SourceFeeSet { platform_id, fee }
            }
            NamesEvent::SourceFeeRecipientSet { recipient } => {
                Self::SourceFeeRecipientSet { recipient }
            }
        }
    }
}

/// One entry in a history: an event, where and when it happened, and the
/// handle it concerns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryEntry {
    /// The chain it happened on.
    pub chain_id: i64,
    /// Its block.
    pub block_number: i64,
    /// Its index in the block.
    pub log_index: i64,
    /// The transaction that emitted it.
    pub tx_hash: B256,
    /// Its block's time, in unix seconds.
    pub block_time: i64,
    /// In an address history, every part the address plays in the event.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<Role>,
    /// The handle the event concerns, when it concerns one.
    pub handle: Option<HandleRef>,
    /// The referral the event belongs to: on a `referred` entry, and on a
    /// deposit or forward one of the chain's referral splitters sent. A
    /// `no_referral` entry, and a `waived` one, each with its zero referrer
    /// node, have none.
    pub referral: Option<ReferralLink>,
    /// The event itself.
    pub event: HistoryEvent,
}

/// A bind that named a referrer: the one a `referred` entry logs, or the one
/// whose referrer share a splitter deposit or forward paid.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReferralLink {
    /// The handle the bind named as its referrer, with the text any chain
    /// disclosed, read from the lowest chain id.
    pub referrer: HandleRef,
    /// The wallet that bound.
    pub binder: Address,
    /// The handle the binder publishes on that chain now, if any.
    pub binder_handle: Option<String>,
    /// The `Referred` log's index in the entry's block.
    pub log_index: i64,
}

/// `GET /v1/history/address/{address}`: what an address took part in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressHistory {
    /// The address asked about.
    pub address: Address,
    /// Newest first: by block time, then chain, block and log index.
    pub entries: Vec<HistoryEntry>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/history/handle/{platform}/{handle}` and
/// `GET /v1/history/node/{node}`: everything that happened to one handle,
/// from deposits made while nobody held it through every bind and claim
/// after.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleHistory {
    /// The handle, as far as the store knows it: always its node.
    pub handle: HandleRef,
    /// Newest first: by block time, then chain, block and log index.
    pub entries: Vec<HistoryEntry>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/tx/{chain}/{hash}`: the escrow payments one transaction logged,
/// as the journal holds them at `block`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TxEscrow {
    /// The chain the transaction is on.
    pub chain_id: i64,
    /// The transaction.
    pub tx_hash: B256,
    /// The chain's last indexed block: the answer is exact at it.
    pub block: i64,
    /// Its `deposited` and `forwarded` entries, newest first; none when the
    /// journal holds no payment of it up to `block`.
    pub entries: Vec<HistoryEntry>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/history/chain/{chain}`: what happened on one chain, on one UTC
/// day or over its whole journal, in one kind or one token when asked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainHistory {
    /// Unix seconds, by the database's clock, of the snapshot the page
    /// comes from.
    pub computed_at: i64,
    /// The chain asked about.
    pub chain_id: i64,
    /// The UTC day asked about, in unix seconds; absent for the whole journal.
    pub day: Option<i64>,
    /// Newest first: by block time, then block and log index.
    pub entries: Vec<HistoryEntry>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// One amount waiting in the escrow, and what it waits for.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EscrowAmount {
    /// The chain the escrow holds it on.
    pub chain_id: i64,
    /// The handle it is held against.
    pub handle: HandleRef,
    /// Who holds the handle now and may claim it; absent while nobody does.
    pub holder: Option<Address>,
    /// The token; EIP-7528 `0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE` is
    /// the chain's own coin. Anybody can deposit a token they wrote: show
    /// the ones you recognize.
    pub token: Address,
    /// Token units, as a decimal string.
    #[serde_as(as = "DisplayFromStr")]
    pub amount: U256,
    /// The slot's current round: how many claims it has seen.
    #[serde_as(as = "DisplayFromStr")]
    pub round: U256,
    /// The token's name and `amount`'s worth, at the answer's `pricedAt`;
    /// absent when unpriced.
    #[serde(flatten)]
    pub priced: TokenValue,
}

/// `GET /v1/escrow/claimable/{address}`: held for the handles the address
/// holds now, which `claim` pays it. `GET /v1/escrow/awaiting/{address}`:
/// held for those handles' nodes on chains where nobody holds them, which
/// binding the handle there makes claimable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressAmounts {
    /// The address asked about.
    pub address: Address,
    /// Unix seconds of the oldest price the amounts are valued at: the
    /// `/v1/stats` answer being served prices the tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// Claimable by chain, node and token; awaiting by node, chain and
    /// token; descending.
    pub amounts: Vec<EscrowAmount>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// One sender's contribution to a slot: what `refund` pays it, and from when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Contribution {
    /// The amount, its slot and the slot's round.
    #[serde(flatten)]
    pub amount: EscrowAmount,
    /// When `refund` opens for it, in unix seconds: `REFUND_GRACE` after the
    /// sender's last deposit to the slot. Until then only the holder's claim
    /// moves it.
    pub refundable_at: i64,
}

/// `GET /v1/escrow/refundable/{address}`: what the address sent to handles
/// nobody has claimed yet, whether or not the handle has a holder, which
/// `refund` pays back from each contribution's date.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressContributions {
    /// The address asked about.
    pub address: Address,
    /// Unix seconds of the oldest price the amounts are valued at: the
    /// `/v1/stats` answer being served prices the tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// By chain, node and token, descending.
    pub amounts: Vec<Contribution>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/escrow/handle/{platform}/{handle}` and `GET /v1/escrow/node/{node}`:
/// what one handle holds, token by token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleAmounts {
    /// The handle, as far as the store knows it.
    pub handle: HandleRef,
    /// Unix seconds of the oldest price the amounts are valued at: the
    /// `/v1/stats` answer being served prices the tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// One per chain and token still holding something, descending.
    pub amounts: Vec<EscrowAmount>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/escrow/unclaimed`: every slot still holding something.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Unclaimed {
    /// The token the list was narrowed to, when one was asked for.
    pub token: Option<Address>,
    /// Unix seconds of the oldest price the amounts are valued at: the
    /// `/v1/stats` answer being served prices the tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// The page size served.
    pub limit: i64,
    /// Token by token, descending, the largest amount first within each.
    pub amounts: Vec<EscrowAmount>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/escrow/totals/{address}`: what the address may claim now and
/// what binding its handles elsewhere makes claimable, per chain and token,
/// in each chain's coin, the listed tokens and the tokens `/v1/stats` prices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressTotals {
    /// The address asked about.
    pub address: Address,
    /// Unix seconds of the oldest price the totals are valued at: the
    /// `/v1/stats` answer being served prices the tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// By chain id; a chain where nothing is held is absent.
    pub chains: Vec<ChainTotals>,
    /// The chains whose index is not current, by id: what they hold may be
    /// missing here or already claimed. Empty when every chain is current.
    pub behind: Vec<i64>,
    /// Across chains, the priced tokens only.
    pub usd: Totals<Usd>,
}

/// One chain's totals for an address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainTotals {
    /// The chain the escrow holds them on.
    pub chain_id: i64,
    /// The chain's coin first, then by token; a token where nothing is held
    /// is absent.
    pub tokens: Vec<TokenTotals>,
    /// The priced tokens only.
    pub usd: Totals<Usd>,
}

/// One token's totals on one chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenTotals {
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// The token's symbol, as its creator wrote it: text to show, never
    /// markup. Listed tokens and chains' own coins only; absent for any
    /// other token, when unpriced or when not plain.
    pub symbol: Option<String>,
    /// The token's decimals; absent when unpriced.
    pub decimals: Option<u8>,
    /// Held for the handles the address holds on this chain, which `claim`
    /// pays it.
    pub claimable: Amount,
    /// Held for its handles' nodes on this chain, where nobody holds them:
    /// binding the handle here makes it claimable.
    pub awaiting: Amount,
    /// Of `claimable` and `awaiting`, the referral shares the escrow holds
    /// for the address's handles. On the chain's coin, the token every
    /// share is paid in; absent on any other token.
    pub referrals: Option<Totals<Amount>>,
}

/// A sum of token units, and its worth when the token is priced.
#[serde_as]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Amount {
    /// Token units, as a decimal string. A sum, so it may pass a `uint256`.
    #[serde_as(as = "DisplayFromStr")]
    pub amount: U512,
    /// `amount` after the decimals, as a decimal string; absent when
    /// unpriced.
    pub value: Option<String>,
    /// `amount` in USD, truncated to the cent; absent when unpriced.
    pub usd: Option<Usd>,
}

/// What may be claimed now, and what waits for a bind.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Totals<T> {
    /// Claimable now.
    pub claimable: T,
    /// Awaiting a bind.
    pub awaiting: T,
}

/// `GET /v1/balances/{address}`: what the address holds on each chain the
/// API indexes, in the chain's coin, the listed tokens and the tokens
/// `/v1/stats` prices, as the balance data provider reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressBalances {
    /// The address asked about.
    pub address: Address,
    /// Unix seconds of the oldest price the balances are valued at, as in
    /// [`AddressTotals`]; absent when none is priced.
    pub priced_at: Option<i64>,
    /// False when pages were left unread: a token that is absent then is
    /// unread, not zero. When true, an absent coin or listed token on an `ok`
    /// chain is zero, priced or not; on any other chain it is unknown.
    pub complete: bool,
    /// Every chain the API indexes, by chain id.
    pub chains: Vec<ChainBalances>,
}

/// One chain's balances for an address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainBalances {
    /// The chain.
    pub chain_id: i64,
    /// Whether the provider answered for it.
    pub status: BalanceStatus,
    /// On `ok` only: the chain's coin first, then by token; a zero balance
    /// is absent.
    pub tokens: Vec<TokenBalance>,
}

/// Whether a chain's balances were read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BalanceStatus {
    /// The provider answered for the chain.
    Ok,
    /// The provider failed for the chain, or the call failed.
    Failed,
    /// The deployment names no provider network for the chain.
    NotCovered,
    /// No provider key is set, or the call budget is spent.
    Unavailable,
}

/// One token an address holds on one chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenBalance {
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// The token's symbol, as its creator wrote it: text to show, never
    /// markup. Listed tokens and chains' own coins only; absent for any
    /// other token, when unpriced or when not plain.
    pub symbol: Option<String>,
    /// The token's decimals; absent when unpriced.
    pub decimals: Option<u8>,
    /// The balance, and its worth when the token is priced.
    pub balance: Amount,
}

/// One bind that named a handle as its referrer, and what became of the
/// referrer's share of the fee.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Referral {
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
    /// The handle the bind named as its referrer.
    pub referrer: HandleRef,
    /// The wallet that bound.
    pub binder: Address,
    /// The handle the binder publishes on that chain now, if any.
    pub binder_handle: Option<String>,
    /// The bind's fee, in the chain's coin units, as a decimal string.
    #[serde_as(as = "DisplayFromStr")]
    pub fee: U256,
    /// The referrer's share of it, likewise.
    #[serde_as(as = "DisplayFromStr")]
    pub share: U256,
    /// What the bind sent, where its splitter logs it: the fee, or a waived
    /// fee of one wei. Left out where the splitter takes exactly the fee, so
    /// those answers keep their bytes.
    #[serde_as(as = "Option<DisplayFromStr>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paid: Option<U256>,
    /// What became of the share.
    pub outcome: Outcome,
    /// For a paid share above zero, where it went: forwarded to the handle's
    /// holder on that chain, or held for its claim, then claimed.
    pub delivery: Option<Delivery>,
}

/// `GET /v1/referrals/address/{address}`: the binds that named a handle the
/// address holds as their referrer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressReferrals {
    /// The address asked about.
    pub address: Address,
    /// Newest first: by block time, then chain, block and log index.
    pub referrals: Vec<Referral>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/referrals/handle/{platform}/{handle}` and
/// `GET /v1/referrals/node/{node}`: the binds that named the handle as their
/// referrer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleReferrals {
    /// The handle, as far as the store knows it: always its node. Each
    /// referral names it as its referrer.
    pub handle: HandleRef,
    /// Newest first: by block time, then chain, block and log index.
    pub referrals: Vec<Referral>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// `GET /v1/stats`: what the chains this store holds recorded, chain by
/// chain, and the users across them, since the index's first block; the
/// same day by day is `GET /v1/stats/days`. Every address counts but a
/// referral splitter on the activity's own chain, which sends every paid
/// share there: its deposits and forwards count, its wallet does not; on
/// another chain it counts as any wallet. Amounts are token
/// units; a priced token also carries them after its decimals and in USD,
/// valued at the prices of [`Stats::priced_at`]. Tokens are named only
/// when they are the chain's own coin, EIP-7528
/// `0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE`, or a token the price source
/// prices with confidence; anybody can write a token, so every other one is
/// counted under `other`, without an amount.
/// Fee receivers are named only when the deployment lists them
/// (`STATS_FEE_RECEIVERS`); a bind may name any receiver, so every other
/// one is counted under `other`, with its amount, since every fee is paid
/// in the chain's own coin. The fees collected are those paid to a listed
/// receiver, or to a referral splitter the chain lists at or after its
/// start, listed or not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    /// Unix seconds, by the database's clock, of the snapshot every number
    /// comes from. The same answer is served for `STATS_TTL` after it.
    pub computed_at: i64,
    /// Unix seconds of the oldest price the answer uses; absent when it
    /// uses none.
    pub priced_at: Option<i64>,
    /// The wallets and the accounts per platform across every chain the
    /// store holds: one that used several chains counts once.
    pub total: AllChains,
    /// Every chain the store holds, by id; a chain with nothing recorded
    /// yet included.
    pub chains: Vec<ChainStats>,
}

/// The wallets and the accounts per platform across every chain the store
/// holds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllChains {
    /// Distinct wallets that linked, sent through the escrow, or claimed
    /// from it, on any chain.
    pub users: i64,
    /// The accounts bound per platform, by platform id.
    pub accounts: Vec<PlatformAccounts>,
    /// What senders paid through the escrow, deposits and forwards, on
    /// every chain.
    pub payments: UsdTotal,
    /// The registration fees collected and the referrers' shares of them,
    /// on every chain.
    pub fee_income: AllChainsFeeIncome,
}

/// Amounts across every chain, in USD where their token is priced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsdTotal {
    /// The priced amounts, in USD.
    pub usd: Usd,
    /// How many were in tokens without a price, not in `usd`.
    pub unpriced: i64,
}

/// The registration fees collected across every chain, and the referrers'
/// shares of them: in USD alone, since each chain's coin is its own.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllChainsFeeIncome {
    /// Every chain's `feeIncome.collected`; `unpriced` counts the fees on
    /// chains whose coin has no price.
    pub collected: UsdTotal,
    /// Every chain's `feeIncome.forwarded` and `feeIncome.escrowed`
    /// together.
    pub shared: UsdTotal,
}

/// A USD amount in cents, served with two places: `1234.05`.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    SerializeDisplay,
    DeserializeFromStr,
)]
pub struct Usd(U512);

/// Why a USD amount does not parse.
#[derive(Debug, thiserror::Error)]
#[error("not a USD amount with two places: {0}")]
pub struct UsdError(String);

impl Usd {
    /// `cents` cents.
    pub(crate) fn from_cents(cents: U512) -> Self {
        Self(cents)
    }

    /// The sum, unless it overflows.
    pub(crate) fn checked_add(self, other: Self) -> Option<Self> {
        self.0.checked_add(other.0).map(Self)
    }
}

impl fmt::Display for Usd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hundred = U512::from(100u8);
        write!(f, "{}.{:0>2}", self.0 / hundred, self.0 % hundred)
    }
}

impl FromStr for Usd {
    type Err = UsdError;

    fn from_str(text: &str) -> Result<Self, UsdError> {
        let refused = || UsdError(text.to_string());
        let (dollars, cents) = text.split_once('.').ok_or_else(refused)?;
        if cents.len() != 2 {
            return Err(refused());
        }
        let dollars = U512::from_str_radix(dollars, 10).map_err(|_| refused())?;
        let cents = U512::from_str_radix(cents, 10).map_err(|_| refused())?;
        dollars
            .checked_mul(U512::from(100u8))
            .and_then(|total| total.checked_add(cents))
            .map(Self)
            .ok_or_else(refused)
    }
}

/// One UTC day across every chain the store holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllChainsDay {
    /// Unix seconds of the day's start, 00:00 UTC.
    pub day: i64,
    /// Distinct wallets that day, on any chain.
    pub users: i64,
    /// Of them, those no chain had seen before.
    pub new_users: i64,
}

/// One chain's numbers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainStats {
    /// The chain.
    pub chain_id: i64,
    /// The handles that resolve now, per platform, by platform id.
    pub handles: Vec<PlatformHandles>,
    /// Everything the chain recorded since the index's first block.
    pub total: Activity,
    /// The escrowed referral shares still held for their node now:
    /// `feeIncome.escrowed` less what their holders claimed.
    pub awaiting_claim: FeeSum,
}

/// `GET /v1/stats/days`: one page of the daily series, across every chain
/// (`AllChainsDay`) or on the chain `?chain=` names (`DayActivity`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsDays<D> {
    /// Unix seconds, by the database's clock, of the snapshot the page
    /// comes from.
    pub computed_at: i64,
    /// Unix seconds of the oldest price the page values tokens at: the
    /// `/v1/stats` answer being served names and prices its tokens, and its
    /// `pricedAt` is this; absent when it uses none.
    pub priced_at: Option<i64>,
    /// The chain asked about; absent across every chain.
    pub chain_id: Option<i64>,
    /// Newest first; a day with nothing recorded is absent.
    pub days: Vec<D>,
    /// Pass as `before` for the next page; absent on the last one.
    pub next: Option<String>,
}

/// The handles one platform has that resolve now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformHandles {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// Handles with a holder: bound and never retired since.
    pub live: i64,
    /// Distinct wallets holding them.
    pub holders: i64,
}

/// What a chain recorded over a span: since the index's first block, or on
/// one day.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// Distinct wallets that linked, sent through the escrow, or claimed
    /// from it.
    pub users: i64,
    /// Bindings (`IdentityBound`) per platform, by platform id.
    pub links: Vec<PlatformLinks>,
    /// Registration fees paid (`BindFeePaid`): per listed receiver, and
    /// every other receiver's together.
    pub registration_fees: RegistrationFees,
    /// What moved through `HandleEscrow`.
    pub escrow: EscrowActivity,
    /// Claims of deposits made to a handle nobody held, claimed by the
    /// holder who bound it after the deposit: payments that brought their
    /// recipient in. The wallets are their claimers.
    pub onboarding_claims: TokenFlows,
    /// The registration fees the deployment collected, and the referrers'
    /// shares of them.
    pub fee_income: FeeIncome,
}

/// The registration fees the deployment collected, and the referrers'
/// shares of them, in the chain's own coin. What it kept is `collected`
/// less both shares.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeIncome {
    /// Fees paid to a listed receiver or to a referral splitter the chain lists,
    /// gross: the referrer's share included.
    pub collected: FeeSum,
    /// Paid shares the escrow forwarded to the referrer's holder at the
    /// bind, on the bind's day.
    pub forwarded: FeeSum,
    /// Paid shares the escrow held for the referrer's node at the bind, on
    /// the bind's day, claimed since or not.
    pub escrowed: FeeSum,
}

/// A count of fees or shares, and their sum in the chain's own coin.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeSum {
    /// Fees or shares.
    pub count: i64,
    /// Their sum, valued at the coin's price when it has one.
    #[serde(flatten)]
    pub amount: Amount,
}

/// One UTC day of a chain's activity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DayActivity {
    /// Unix seconds of the day's start, 00:00 UTC.
    pub day: i64,
    /// Of the day's users, those the chain had not seen before.
    pub new_users: i64,
    /// What the chain recorded that day.
    #[serde(flatten)]
    pub activity: Activity,
}

/// The accounts one platform has bound, over every chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformAccounts {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// Distinct accounts (id nodes) ever bound on any chain: one bound on two
    /// chains, or renamed, is one.
    pub accounts: i64,
}

/// The bindings made on one platform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformLinks {
    /// The platform's short key, when this build knows the id.
    pub platform: Option<KnownPlatform>,
    /// The platform id the chain keys by.
    pub platform_id: B256,
    /// Bindings made, a rebinding of an account to another wallet included.
    pub count: i64,
    /// Distinct wallets they bound to.
    pub holders: i64,
}

/// Registration fees: per receiver the deployment lists, and every other
/// receiver's together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistrationFees {
    /// The listed receivers paid, by address.
    pub receivers: Vec<FeesPaid>,
    /// Every other receiver's fees, together; absent when there were none.
    pub other: Option<OtherFees>,
}

/// The registration fees one address was paid.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeesPaid {
    /// The fee receiver a binding named.
    pub receiver: Address,
    /// Fees paid.
    pub count: i64,
    /// Their sum in the chain's own coin, base units, as a decimal string.
    #[serde_as(as = "DisplayFromStr")]
    pub amount: U512,
}

/// The registration fees of every receiver `/v1/stats` does not name,
/// together: one sum, since every fee is in the chain's own coin.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OtherFees {
    /// Fees paid.
    pub count: i64,
    /// Their sum in the chain's own coin, base units, as a decimal string.
    #[serde_as(as = "DisplayFromStr")]
    pub amount: U512,
}

/// What moved through `HandleEscrow`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EscrowActivity {
    /// Held for a handle nobody held (`Deposited`); the wallets are their
    /// senders.
    pub deposits: TokenFlows,
    /// Paid straight to a handle's holder (`Forwarded`); the wallets are
    /// their senders.
    pub forwards: TokenFlows,
    /// Taken by a holder (`Claimed`); the wallets are their claimers.
    pub claims: TokenFlows,
    /// Taken back by a sender (`Refunded`); the wallets are their senders.
    pub refunds: TokenFlows,
}

/// Movements of one kind: per named token, and every other token together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenFlows {
    /// The chain's own coin and the priced tokens, by token address.
    pub tokens: Vec<TokenFlow>,
    /// The priced tokens' movements in USD, each truncated to the cent
    /// before the sum.
    pub usd: Usd,
    /// Every other token's movements, together; absent when there were
    /// none.
    pub other: Option<OtherTokens>,
}

/// One token's movements of one kind.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenFlow {
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// Movements.
    pub count: i64,
    /// Their sum in token units, as a decimal string: what was sent, or
    /// what a claim or refund released. A sum, so it may pass a `uint256`.
    #[serde_as(as = "DisplayFromStr")]
    pub amount: U512,
    /// Distinct wallets that made them, as the list that holds this one
    /// names them.
    pub wallets: i64,
    /// `amount`'s worth, and for a listed token or the chain's coin its
    /// symbol; absent when unpriced.
    #[serde(flatten)]
    pub priced: TokenValue,
}

/// A token amount as the price source values it: every field is absent
/// when the token is unpriced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenValue {
    /// The token's symbol, as its creator wrote it: text to show, never
    /// markup. Listed tokens and chains' own coins only; absent for any
    /// other token or when not plain.
    pub symbol: Option<String>,
    /// The token's decimals.
    pub decimals: Option<u8>,
    /// The amount after the decimals, as a decimal string.
    pub value: Option<String>,
    /// The amount in USD, truncated to the cent.
    pub usd: Option<Usd>,
}

/// `GET /v1/prices`: the coin prices the served `/v1/stats` answer values
/// its amounts at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceList {
    /// One entry per priced coin, by `chainId`, then `token`; a coin
    /// without a confident price under a day old is absent.
    pub prices: Vec<TokenPrice>,
}

/// One coin's price.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenPrice {
    /// The chain.
    pub chain_id: i64,
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// The token's symbol, as its creator wrote it: text to show, never
    /// markup. Listed tokens and chains' own coins only; absent for any
    /// other token or when not plain.
    pub symbol: Option<String>,
    /// The token's decimals.
    pub decimals: u8,
    /// USD per whole token, as a decimal string at up to 18 places.
    #[serde_as(as = "DisplayFromStr")]
    pub price_usd: Price,
    /// Unix seconds the price was taken at.
    pub priced_at: i64,
}

/// The movements of every token `/v1/stats` does not name, together: a
/// count alone, since a sum across tokens means nothing and the wallets of
/// any number of tokens cannot be read in a bounded time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OtherTokens {
    /// Movements.
    pub count: i64,
}
