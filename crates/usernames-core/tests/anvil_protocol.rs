//! The protocol values `/v1/status` serves, against a real chain: anvil runs
//! the registry, the splitter, the Proof Verifier and the real X and Google
//! verifiers with their Notary Service and JWT root list, and the indexer's
//! own loop follows them. Each change an owner can make moves the status to
//! what the contracts answer, at a block past the change.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::{
    num::NonZeroUsize,
    time::Duration,
};

use alloy::{
    primitives::{
        Address,
        Bytes,
        U256,
    },
    providers::{
        ext::AnvilApi,
        Provider,
        MULTICALL3_ADDRESS,
    },
};
use libid_contracts::bindings::ceremony::PlatformVerifierBase;
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use usernames_core::{
    api::model::{
        ChainStatus,
        PlatformStatus,
        Status,
    },
    db::{
        self,
        ChainStore,
        Superseded,
        WriterLease,
    },
    indexer,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Libid,
        Node,
        Transacts,
        BIND_FEE,
        SHARE_BPS,
    },
    protocol::Verifiers,
    ChainId,
    ChainWatch,
    Reads,
};

/// The chain of the test that changes every value, apart from every other
/// suite's.
const CHAIN: u64 = ChainId::AnvilProtocolChain.id();
/// The chain of the test whose reads fail.
const UNREAD_CHAIN: u64 = ChainId::AnvilProtocolUnreadChain.id();

/// What X's Notary Service charges per attestation as deployed.
const NOTARY_FEE: u64 = 7;

/// One platform's entry of a chain's status.
trait Platforms {
    /// `platform`'s entry.
    fn platform(&self, platform: KnownPlatform) -> &PlatformStatus;
}

impl Platforms for ChainStatus {
    fn platform(&self, platform: KnownPlatform) -> &PlatformStatus {
        self.platforms
            .iter()
            .find(|entry| entry.platform == platform)
            .unwrap_or_else(|| panic!("no entry for {platform}"))
    }
}

/// The chain, its contracts, and the indexer's loop following it.
struct Followed {
    chain: u64,
    pool: PgPool,
    node: Node,
    libid: Libid,
    watch: ChainWatch,
    lease: WriterLease,
    cancel: CancellationToken,
    task: JoinHandle<Result<(), Superseded>>,
}

impl Followed {
    /// Anvil with the contracts deployed, and the indexer's loop started on
    /// an emptied chain, every indexed block final.
    async fn start(chain: u64) -> Self {
        Self::start_with(chain, indexer::Finality::Count).await
    }

    /// The same, under `finality`: anvil's `finalized` tag is 64 blocks
    /// behind its head, so every block of a short test stays reversible.
    async fn start_with(chain: u64, finality: indexer::Finality) -> Self {
        let pool = db::connect_and_migrate(&database_url())
            .await
            .expect("database");
        let store = ChainStore::new(pool.clone(), chain as i64);
        store.forget().await;
        let node = Node::spawn(chain);
        let libid = Libid::deploy(&node.provider, node.accounts()[0]).await;
        let contracts = libid.contracts();
        let mut lease = store.acquire_writer().await.expect("writer lease");
        let writer = store
            .prepare(&mut lease, &contracts)
            .await
            .expect("prepare");
        let watch = ChainWatch::new(&pool, &store).await;
        let cancel = CancellationToken::new();
        let config = indexer::IndexerConfig {
            contracts,
            confirmations: 1,
            finality,
            finality_max_age: Duration::from_secs(30 * 60),
            reorg_depth: 0,
            poll_interval: Duration::from_millis(20),
            max_block_range: 3,
            max_log_addresses: NonZeroUsize::MIN,
            start_block: None,
            stale_after: Duration::from_secs(120),
            subscription_renewal: None,
        };
        let task = tokio::spawn(
            indexer::Indexer::new(
                writer,
                node.rpc().try_into().expect("anvil serves http"),
                config,
            )
            .run(cancel.clone()),
        );
        Self {
            chain,
            pool,
            node,
            libid,
            watch,
            lease,
            cancel,
            task,
        }
    }

    /// The chain's status once the protocol values were read at `block` or
    /// later: one block is mined past it, which the confirmation depth
    /// waits for.
    async fn read_after(&mut self, block: u64) -> ChainStatus {
        self.node
            .provider
            .anvil_mine(Some(1), None)
            .await
            .expect("mine");
        self.watch
            .until(|state| state.protocol().is_some_and(|p| p.block >= block))
            .await;
        self.status().await
    }

    /// The chain's status once its stored protocol values are withdrawn.
    async fn withdrawn(&mut self) -> ChainStatus {
        self.node
            .provider
            .anvil_mine(Some(1), None)
            .await
            .expect("mine");
        self.watch.until(|state| state.protocol().is_none()).await;
        self.status().await
    }

    /// The indexed chain's entry of `/v1/status`.
    async fn status(&self) -> ChainStatus {
        let status: Status = self.pool.get("/v1/status").await.answer();
        status
            .chains
            .into_iter()
            .find(|chain| chain.chain_id == self.chain as i64)
            .expect("the indexed chain")
    }

    /// The loop stopped and the lease given back.
    async fn stop(self) {
        self.cancel.cancel();
        self.task
            .await
            .expect("the loop ends")
            .expect("the loop ends cleanly");
        self.lease.release().await.expect("the lease releases");
    }
}

/// Every value a bind pays or checks against follows the owner's change of
/// it: a new verifier slot, a Notary Fee, a trust root, a JWT root list,
/// an upgrade, the splitter's fee and share, and a new Proof Verifier.
#[tokio::test]
async fn each_protocol_change_moves_the_status_to_the_contracts_answer() {
    let mut chain = Followed::start(CHAIN).await;
    let (x, google, github) = (
        KnownPlatform::X,
        KnownPlatform::Google,
        KnownPlatform::GitHub,
    );
    let deployed = chain.node.provider.get_block_number().await.expect("block");

    // The first window of a session reads every value.
    let status = chain.read_after(deployed).await;
    let registry = &chain.libid.registry;
    assert_eq!(
        status.operation_domain,
        Some(registry.OPERATION_DOMAIN().call().await.expect("domain"))
    );
    assert_eq!(status.node_keyed, Some(true));
    assert_eq!(status.proof_verifier, Some(chain.libid.proof_verifier));
    assert_eq!(status.bind_fee, Some(U256::from(BIND_FEE)));
    assert_eq!(status.share_bps, Some(SHARE_BPS));
    let platforms: Vec<_> = status.platforms.iter().map(|p| p.platform).collect();
    assert_eq!(platforms, KnownPlatform::ALL);
    assert_eq!(status.platform(x).accepts_bindings, Some(true));
    assert_eq!(status.platform(x).quote, Some(U256::ZERO));
    assert_eq!(status.platform(github).accepts_bindings, Some(false));
    assert_eq!(status.platform(github).verifier, None);
    assert_eq!(status.platform(github).quote, None);

    // VerifierConfigured: X's slot moves from its stub to the real verifier,
    // which pays a Notary Service twice per bind.
    let verifiers = Verifiers::deploy(
        &chain.node.provider,
        chain.node.accounts()[0],
        U256::from(NOTARY_FEE),
    )
    .await;
    let notary = *verifiers.notary.address();
    let block = chain.libid.set_verifier(x, verifiers.x).await;
    let status = chain.read_after(block).await;
    let lifetime = PlatformVerifierBase::new(verifiers.x, &chain.node.provider)
        .protocolParameters()
        .call()
        .await
        .expect("protocolParameters")
        .proofLifetime;
    assert_eq!(status.platform(x).verifier, Some(verifiers.x));
    assert_eq!(status.platform(x).notary_service, Some(notary));
    assert_eq!(status.platform(x).notary_fee, Some(U256::from(NOTARY_FEE)));
    assert_eq!(status.platform(x).quote, Some(U256::from(2 * NOTARY_FEE)));
    assert_eq!(status.platform(x).proof_lifetime, Some(lifetime));
    assert_eq!(status.platform(x).jwt_roots, None);

    // Google's real verifier holds no Notary Service and costs nothing.
    let block = chain.libid.set_verifier(google, verifiers.google).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.platform(google).verifier, Some(verifiers.google));
    assert_eq!(status.platform(google).jwt_roots, Some(verifiers.jwt_roots));
    assert_eq!(status.platform(google).notary_service, None);
    assert_eq!(status.platform(google).quote, Some(U256::ZERO));

    // FeeChanged on the Notary Service the last read named.
    let block = verifiers.set_notary_fee(U256::from(9u64)).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.platform(x).notary_fee, Some(U256::from(9u64)));
    assert_eq!(status.platform(x).quote, Some(U256::from(18u64)));

    // NotaryTrustChanged: no served value moves, but the values are read
    // again past it.
    let block = verifiers.trust_notary(Address::repeat_byte(0x4E)).await;
    let status = chain.read_after(block).await;
    assert!(status.protocol_block >= Some(block));

    // TrustRootsChanged: X's verifier moves to a Notary Service charging
    // more.
    let (moved, block) = verifiers.move_x_to_new_notary(U256::from(11u64)).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.platform(x).notary_service, Some(moved));
    assert_eq!(status.platform(x).quote, Some(U256::from(22u64)));

    // JwtRootsChanged.
    let (roots, block) = verifiers.move_google_to_new_roots().await;
    let status = chain.read_after(block).await;
    assert_eq!(status.platform(google).jwt_roots, Some(roots));

    // Upgraded: a new implementation behind X's verifier.
    let block = verifiers.upgrade_x().await;
    let status = chain.read_after(block).await;
    assert!(status.protocol_block >= Some(block));

    // FeeSet and ShareSet on the splitter.
    let price = U256::from(3 * BIND_FEE);
    let block = chain.libid.set_bind_fee(price).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.bind_fee, Some(price));
    let block = chain.libid.set_share(1_234).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.share_bps, Some(1_234));

    // ProofVerifierConfigured: a Proof Verifier with X's slot alone, so
    // Google's slot is empty from here.
    let block = chain.libid.replace_proof_verifier(x, verifiers.x).await;
    let status = chain.read_after(block).await;
    assert_eq!(status.proof_verifier, Some(chain.libid.proof_verifier));
    assert_eq!(status.platform(x).verifier, Some(verifiers.x));
    assert_eq!(status.platform(google).verifier, None);
    assert_eq!(status.platform(google).accepts_bindings, Some(false));

    chain.stop().await;
}

/// A change the indexer cannot read withdraws the stored values, so no
/// client prices from a fee the chain has moved past; the next read that
/// answers serves them again.
#[tokio::test]
async fn a_change_no_read_takes_in_withdraws_the_values() {
    let mut chain = Followed::start(UNREAD_CHAIN).await;
    let deployed = chain.node.provider.get_block_number().await.expect("block");
    chain.read_after(deployed).await;

    // Multicall3 gone: every read fails from here.
    chain
        .node
        .provider
        .anvil_set_code(MULTICALL3_ADDRESS, Bytes::new())
        .await
        .expect("Multicall3 removed");
    let price = U256::from(3 * BIND_FEE);
    chain.libid.set_bind_fee(price).await;
    let status = chain.withdrawn().await;
    assert_eq!(status.protocol_block, None);
    assert_eq!(status.bind_fee, None);
    assert!(status.platforms.is_empty(), "{status:?}");

    chain.node.provider.install_multicall3().await;
    let block = chain.node.provider.get_block_number().await.expect("block");
    let status = chain.read_after(block).await;
    assert_eq!(status.bind_fee, Some(price));
    chain.stop().await;
}

/// A reorg that removes a fee change takes the change's value back out of
/// the status: the rollback withdraws the protocol values, and the next read
/// answers what the replacing chain holds.
#[tokio::test]
async fn a_reorg_that_removes_a_change_serves_the_replacing_chain() {
    let mut chain = Followed::start_with(
        ChainId::AnvilProtocolAReorgThatRemovesAChangeServesTheReplacingChain.id(),
        indexer::Finality::Finalized,
    )
    .await;
    let deployed = chain.node.provider.get_block_number().await.expect("block");
    chain.read_after(deployed).await;
    let replacement = U256::from(5 * BIND_FEE);
    let changed = chain.libid.set_bind_fee(replacement).await;
    let status = chain.read_after(changed).await;
    assert_eq!(status.bind_fee, Some(replacement));

    let head = chain.node.provider.get_block_number().await.expect("block");
    chain
        .node
        .provider
        .anvil_rollback(Some(head - changed + 1))
        .await
        .expect("remove the fee change and the block after it");
    chain
        .node
        .provider
        .anvil_mine(Some(5), None)
        .await
        .expect("a longer replacing chain");
    let replaced = chain.node.provider.get_block_number().await.expect("block");
    chain
        .watch
        .until(|state| {
            state.protocol().is_some_and(|protocol| {
                protocol.block + 1 >= replaced
                    && protocol.bind_fee == Some(U256::from(BIND_FEE))
            })
        })
        .await;
    let status = chain.status().await;
    assert_eq!(status.bind_fee, Some(U256::from(BIND_FEE)));
    chain.stop().await;
}
