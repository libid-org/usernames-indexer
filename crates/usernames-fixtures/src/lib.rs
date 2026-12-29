//! Fixtures the usernames integration suites share.
//!
//! A wallet resolving `alice.x.handles.link` through ENS does not send that
//! text. It sends the name in DNS wire form and its namehash, plus an
//! ABI-encoded request for the `addr` record, wrapped in the ENSIP-10
//! `resolve(name, data)` call that the resolver forwards to the gateway. The
//! suites in `bin/usernames-api/tests` send hundreds of such requests, so
//! this crate holds one builder per piece, and every suite sends the bytes a
//! wallet would:
//!
//! - [`Labels`]: a name by its labels, as the wire carries it, and the
//!   record requests for it, in the ENSIP-11 multichain form and in the
//!   older form that means coin type 60.
//! - [`resolve_call`]: the wrapped call the gateway receives.
//! - [`Seed`]: a chain's store seeded the way its indexer writes it — the
//!   right to write it, and one binding with the chain marked synced.
//! - [`IdNode`]: a user id's node, as the chain keys it.
//! - [`Sessions`]: pools of named sessions, and a session caught waiting on a
//!   lock another named session holds.
//!
//! `gateway.rs` drives the router in process with these; `end_to_end.rs`
//! deploys the real `HandleResolver` on anvil and walks the protocol with
//! them. Neither needs ENS or a network.
//!
//! The suites that write a chain share the rest:
//!
//! - [`Suite`]: a suite's chain in the database the suites share, written
//!   through the indexer's own window ([`Writes`]) and read through the real
//!   router ([`Reads`]), its answers typed ([`Reply`]).
//! - [`Events`]: the events the contracts emit, as the suites write them.
//! - [`ChainWatch`]: a chain's row, followed through the notices of its
//!   changes.
//! - [`OwnDatabase`]: a database of one test's own, and [`Tables`], every row
//!   a database holds.
//! - [`Derived`]: what an index derives from its chains' events, compared
//!   with another index of them.
//! - [`StatsRoute`] and [`ChainEntry`]: `/v1/stats` from a router of the
//!   suite's own, one chain's entry at a time.
//! - [`IndexedChain`]: anvil running those contracts, indexed by the
//!   indexer's own loop.
//! - [`libid`]: the libid contracts deployed on anvil, and the calls a
//!   holder or a payer makes to them.
//! - [`protocol`]: the real verifiers behind them, and the calls their
//!   owner makes to change a price or a trust root.
//! - [`Log`]: the `tracing` lines a suite's code writes, read back.

#![deny(missing_docs)]
#![deny(dead_code)]

mod chain_id;
mod derived;
mod indexed;
pub mod libid;
mod log;
mod own_database;
pub mod protocol;
pub mod relay;
mod stats;
mod suite;

use std::{
    future::Future,
    time::Duration,
};

use alloy::{
    primitives::{
        Address,
        B256,
        U256,
    },
    sol_types::SolCall,
};
use libid_identity::platforms;
use sqlx::PgPool;
use tokio::time::{
    sleep,
    timeout,
};
use usernames_core::{
    chain::{
        Contracts,
        Splitter,
        Splitters,
    },
    db::{
        ChainStore,
        ChainWriter,
    },
    ens::Name,
    events::{
        LogPosition,
        NamesEvent,
    },
    nodes::{
        DisclosedHandle,
        KnownPlatform,
    },
};

mod calls {
    use alloy::sol;

    sol! {
        /// ENSIP-10, as the resolver forwards it.
        function resolve(bytes name, bytes data) external view returns (bytes);
        /// ENSIP-11's multichain form.
        function addr(bytes32 node, uint256 coinType) external view returns (bytes);
        /// The pre-ENSIP-11 form, which implies coin type 60.
        function addr(bytes32 node) external view returns (address);
    }
}
use calls::{
    addr_0Call,
    addr_1Call,
    resolveCall,
};

/// A name under `handles.link`, by its labels before the domain:
/// `["alice", "x"]` spells `alice.x.handles.link`.
pub trait Labels {
    /// The name in DNS wire format.
    fn wire_name(&self) -> Vec<u8>;

    /// The name's namehash, as a wallet sends it beside the wire form.
    fn namehash(&self) -> B256;

    /// `addr(node, coinType)` for the name.
    fn addr_call(&self, coin: u64) -> Vec<u8>;

    /// `addr(node)` for the name: the legacy shape, which means coin type 60.
    fn legacy_addr_call(&self) -> Vec<u8>;
}

impl Labels for [&str] {
    fn wire_name(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for label in self.iter().chain(["handles", "link"].iter()) {
            out.push(label.len() as u8);
            out.extend_from_slice(label.as_bytes());
        }
        out.push(0);
        out
    }

    fn namehash(&self) -> B256 {
        Name::decode(&self.wire_name())
            .expect("a name in wire format")
            .node()
    }

    fn addr_call(&self, coin: u64) -> Vec<u8> {
        addr_0Call {
            node: self.namehash(),
            coinType: U256::from(coin),
        }
        .abi_encode()
    }

    fn legacy_addr_call(&self) -> Vec<u8> {
        addr_1Call {
            node: self.namehash(),
        }
        .abi_encode()
    }
}

/// `resolve(name, data)`, encoded by the same codec the gateway decodes with.
pub fn resolve_call(name: &[u8], inner: &[u8]) -> Vec<u8> {
    resolveCall {
        name: name.to_vec().into(),
        data: inner.to_vec().into(),
    }
    .abi_encode()
}

pub use chain_id::ChainId;
pub use derived::{
    AcrossDay,
    Derived,
};
pub use indexed::{
    Following,
    IndexedChain,
};
pub use log::Log;
pub use own_database::{
    OwnDatabase,
    Tables,
};
pub use stats::{
    ChainEntry,
    StatsRoute,
};
pub use suite::{
    database_url,
    Account,
    ChainWatch,
    Entries,
    Events,
    Reads,
    Reply,
    Suite,
    TwoChains,
    Writes,
    PATIENCE,
    REPORT_VALID_FOR,
};

/// The registry a chain these fixtures write is prepared for.
const REGISTRY: Address = Address::repeat_byte(0x1D);

/// The escrow a chain these fixtures write is prepared for.
pub const ESCROW: Address = Address::repeat_byte(0xE5);

/// The referral splitter a chain these fixtures write is prepared for: the
/// escrow deposits it sends pair with its referrals.
pub const SPLITTER: Address = Address::repeat_byte(0x5B);

/// A user id's node on a platform.
pub trait IdNode {
    /// The node `id` is bound under, as libid-identity derives it.
    fn id_node(self, id: &str) -> B256;
}

impl IdNode for KnownPlatform {
    fn id_node(self, id: &str) -> B256 {
        let spec = platforms::platform(self.key()).expect("a libid platform");
        B256::from(spec.id_node(id).expect("an id"))
    }
}

/// The sessions of a database, told apart by name, as the suites watch them.
pub trait Sessions {
    /// A new pool on the same database whose sessions are named
    /// `application`.
    fn named(&self, application: &str) -> impl Future<Output = PgPool> + Send;

    /// Return once a session of this database named `waiting` waits on a lock
    /// a session named `blocker` holds, directly or behind other sessions
    /// waiting on it: another suite's statement can queue for that lock
    /// first, as a start clearing every chain's rollups does. Postgres announces no lock wait, so
    /// this reads `pg_stat_activity` every few milliseconds, for at most five
    /// seconds.
    fn waits_on(&self, waiting: &str, blocker: &str) -> impl Future<Output = ()> + Send;
}

impl Sessions for PgPool {
    async fn named(&self, application: &str) -> PgPool {
        PgPool::connect_with(
            (*self.connect_options())
                .clone()
                .application_name(application),
        )
        .await
        .expect("a pool of named sessions")
    }

    async fn waits_on(&self, waiting: &str, blocker: &str) {
        let wait = async {
            while !sqlx::query_scalar::<_, bool>(include_str!("waiting_on.sql"))
                .bind(waiting)
                .bind(blocker)
                .fetch_one(self)
                .await
                .expect("the sessions")
            {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(5), wait)
            .await
            .unwrap_or_else(|_| panic!("{waiting} never waited on {blocker}"));
    }
}

/// A chain's store, seeded the way its indexer writes it.
pub trait Seed {
    /// The right to write the chain, taken the way an indexer takes it at
    /// startup: under the chain's lease, prepared for one registry. The
    /// lease goes back at once; the writer stays good until the chain is
    /// prepared again.
    fn writer(&self) -> impl Future<Output = ChainWriter> + Send;

    /// [`Seed::writer`], with the chain listing `splitters` in place of
    /// [`SPLITTER`] alone; one added to a seeded chain is listed at once.
    fn listing(&self, splitters: Splitters) -> impl Future<Output = ChainWriter> + Send;

    /// One disclosing X binding: its `IdentityBound`, `HandleRevealed` and
    /// `HandlePublished`, in one transaction, with the chain marked synced.
    fn bind(&self, handle: &str, holder: Address) -> impl Future<Output = ()> + Send;

    /// [`Seed::bind`] on `platform`.
    fn bind_on(
        &self,
        platform: KnownPlatform,
        handle: &str,
        holder: Address,
    ) -> impl Future<Output = ()> + Send;

    /// [`Seed::bind`] without the `HandleRevealed` and `HandlePublished`:
    /// an unlisted binding.
    fn bind_private(
        &self,
        handle: &str,
        holder: Address,
    ) -> impl Future<Output = ()> + Send;
}

impl Seed for ChainStore {
    async fn writer(&self) -> ChainWriter {
        self.listing(Splitters::from(Splitter::from(SPLITTER)))
            .await
    }

    async fn listing(&self, splitters: Splitters) -> ChainWriter {
        let mut lease = self.acquire_writer().await.expect("the writer lease");
        let writer = self
            .prepare(
                &mut lease,
                &Contracts {
                    registry: REGISTRY,
                    escrow: Some(ESCROW),
                    referral_splitters: splitters,
                },
            )
            .await
            .expect("the chain is prepared");
        // The chain is seeded event by event, with no logs to read: an added
        // splitter is listed as an indexer's start lists it.
        if !writer.added_splitters().is_empty() {
            let cursor = self.cursor().await.expect("the cursor");
            writer
                .backfill(cursor, &[])
                .await
                .expect("the added splitters are listed");
        }
        lease.release().await.expect("the lease goes back");
        writer
    }

    async fn bind(&self, handle: &str, holder: Address) {
        self.bind_on(KnownPlatform::X, handle, holder).await;
    }

    async fn bind_on(&self, platform: KnownPlatform, handle: &str, holder: Address) {
        self.writer()
            .await
            .seed(platform, handle, holder, true)
            .await;
    }

    async fn bind_private(&self, handle: &str, holder: Address) {
        self.writer()
            .await
            .seed(KnownPlatform::X, handle, holder, false)
            .await;
    }
}

/// A binding written the way the indexer writes one.
trait Binding {
    /// A binding of `handle` on `platform` to `holder` at block 1, disclosed
    /// or not, and the chain's head and target there.
    async fn seed(
        &self,
        platform: KnownPlatform,
        handle: &str,
        holder: Address,
        disclosed: bool,
    );
}

impl Binding for ChainWriter {
    async fn seed(
        &self,
        platform: KnownPlatform,
        handle: &str,
        holder: Address,
        disclosed: bool,
    ) {
        let handle_node = platform
            .handle_node(handle)
            .expect("a handle of the platform");
        let mut events = vec![NamesEvent::IdentityBound {
            holder,
            id_node: platform.id_node("42"),
            handle_node,
            platform_id: platform.id(),
            observed_at: 1_700_000_000,
            ceremony_version: 1,
        }];
        if disclosed {
            events.push(NamesEvent::HandleRevealed {
                platform_id: platform.id(),
                handle_node,
                handle: DisclosedHandle::verify(platform, handle_node, handle),
            });
            events.push(NamesEvent::HandlePublished {
                holder,
                platform_id: platform.id(),
                handle_node,
            });
        }
        let mut window = self.begin_window().await.expect("begin");
        for (log_index, event) in (0u64..).zip(&events) {
            window
                .apply(
                    event,
                    &LogPosition {
                        block_number: 1,
                        log_index,
                        tx_hash: B256::from([1u8; 32]),
                        block_time: 1_700_000_000,
                    },
                )
                .await
                .expect("apply");
        }
        window.commit(1).await.expect("commit");
        // The indexer records both every cycle, and the gateway refuses to
        // answer from an index that cannot say how far behind it is.
        // Staleness is measured against the TARGET — the block the cursor
        // chases — so that is the one a fixture must record.
        self.set_chain_head(1).await;
        self.set_chain_target(1, Duration::from_secs(120)).await;
    }
}
