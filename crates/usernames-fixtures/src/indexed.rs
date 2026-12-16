//! An anvil chain running the contracts a deployment runs, indexed into the
//! store by the indexer's own loop.

use std::{
    num::NonZeroUsize,
    time::Duration,
};

use alloy::{
    eips::BlockNumberOrTag,
    providers::{
        ext::AnvilApi,
        Provider,
    },
};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use usernames_core::{
    chain::Contracts,
    db::{
        ChainStore,
        WriterLease,
    },
    indexer::{
        self,
        Stopped,
    },
};

use crate::{
    libid::{
        Libid,
        Node,
    },
    ChainWatch,
};

/// Anvil on one chain id with the contracts deployed by its first account,
/// and the store's rows for that chain.
pub struct IndexedChain {
    /// The anvil node.
    pub node: Node,
    /// The contracts on it.
    pub libid: Libid,
    /// The store's rows for the chain.
    pub store: ChainStore,
    /// The block the indexer starts at, as `START_BLOCK` sets it; `None`
    /// finds the registry's deployment block.
    pub start_block: Option<u64>,
}

impl IndexedChain {
    /// Anvil on `id` with the contracts deployed by its first account, and
    /// the store's rows for `id` emptied.
    pub async fn start(pool: &PgPool, id: u64) -> Self {
        Self::on(pool, id, Node::spawn(id)).await
    }

    /// As [`IndexedChain::start`], with dev accounts derived from `seed`:
    /// chains started with one seed share their accounts with no other suite.
    pub async fn start_seeded(pool: &PgPool, id: u64, seed: u64) -> Self {
        Self::on(pool, id, Node::spawn_seeded(id, seed)).await
    }

    async fn on(pool: &PgPool, id: u64, node: Node) -> Self {
        let store = ChainStore::new(pool.clone(), id as i64);
        store.forget().await;
        let libid = Libid::deploy(&node.provider, node.accounts()[0]).await;
        Self {
            node,
            libid,
            store,
            start_block: None,
        }
    }

    /// Runs the indexer's own loop until it committed every block mined so
    /// far, then stops it. Three blocks a window, so a run spans several.
    pub async fn index(&self, pool: &PgPool) {
        self.index_under(pool, indexer::Finality::Count).await;
    }

    /// As [`IndexedChain::index`], under `finality`.
    pub async fn index_under(&self, pool: &PgPool, finality: indexer::Finality) {
        self.index_listing(pool, finality, self.libid.contracts())
            .await;
    }

    /// As [`IndexedChain::index`], under `finality`, following `contracts`
    /// in place of the ones deployed: a list without a splitter the chain
    /// runs, say.
    pub async fn index_listing(
        &self,
        pool: &PgPool,
        finality: indexer::Finality,
        contracts: Contracts,
    ) {
        let latest = self.node.provider.get_block_number().await.expect("latest");
        let rpc = self.node.rpc().try_into().expect("anvil serves http");
        let mut following = self.follow_listing(pool, finality, rpc, contracts).await;
        following.watch.cursor_at(latest).await;
        following.stop().await;
    }

    /// Mines one block, so every block before it is confirmed, and starts
    /// the indexer's own loop under `finality`, one block of confirmation and
    /// three blocks a window.
    pub async fn follow(&self, pool: &PgPool, finality: indexer::Finality) -> Following {
        let rpc = self.node.rpc().try_into().expect("anvil serves http");
        self.follow_over(pool, finality, rpc).await
    }

    /// As [`IndexedChain::follow`], with the loop reading the chain through
    /// `rpc`.
    pub async fn follow_over(
        &self,
        pool: &PgPool,
        finality: indexer::Finality,
        rpc: indexer::RpcUrl,
    ) -> Following {
        self.follow_listing(pool, finality, rpc, self.libid.contracts())
            .await
    }

    /// As [`IndexedChain::follow_over`], following `contracts`.
    async fn follow_listing(
        &self,
        pool: &PgPool,
        finality: indexer::Finality,
        rpc: indexer::RpcUrl,
        contracts: Contracts,
    ) -> Following {
        self.node
            .provider
            .anvil_mine(Some(1), None)
            .await
            .expect("mine");
        let mut lease = self.store.acquire_writer().await.expect("writer lease");
        let writer = self
            .store
            .prepare(&mut lease, &contracts)
            .await
            .expect("prepare");
        let watch = ChainWatch::new(pool, &self.store).await;
        let cancel = CancellationToken::new();
        let config = indexer::IndexerConfig {
            contracts,
            confirmations: 1,
            finality,
            finality_max_age: Duration::from_secs(30 * 60),
            poll_interval: Duration::from_millis(20),
            max_block_range: 3,
            max_log_addresses: NonZeroUsize::MIN,
            start_block: self.start_block,
            stale_after: Duration::from_secs(120),
        };
        let task =
            tokio::spawn(indexer::Indexer::new(writer, rpc, config).run(cancel.clone()));
        Following {
            watch,
            lease,
            cancel,
            task,
        }
    }

    /// The time of the chain's latest block, in unix seconds.
    pub async fn now(&self) -> u64 {
        self.node
            .provider
            .get_block_by_number(BlockNumberOrTag::Latest)
            .await
            .expect("the latest block")
            .expect("a latest block")
            .header
            .timestamp
    }

    /// Moves the chain's clock `seconds` on, mining a block at the new time.
    pub async fn wait(&self, seconds: u64) {
        let provider = &self.node.provider;
        provider
            .anvil_increase_time(seconds)
            .await
            .expect("the clock moves");
        provider.anvil_mine(Some(1), None).await.expect("mine");
    }

    /// Mines every block from here on at the latest block's time, until
    /// [`IndexedChain::start_clock`].
    pub async fn stop_clock(&self) {
        self.node
            .provider
            .anvil_set_block_timestamp_interval(0)
            .await
            .expect("the clock stops");
    }

    /// Mines blocks at the wall clock's time again.
    pub async fn start_clock(&self) {
        self.node
            .provider
            .anvil_remove_block_timestamp_interval()
            .await
            .expect("the clock starts");
    }
}

/// The indexer's own loop running on an [`IndexedChain`], and a watch on
/// the chain's row it writes.
pub struct Following {
    /// The chain's row, as each commit announces it.
    pub watch: ChainWatch,
    lease: WriterLease,
    cancel: CancellationToken,
    task: JoinHandle<Result<(), Stopped>>,
}

impl Following {
    /// The loop stopped and the lease given back.
    pub async fn stop(self) {
        self.cancel.cancel();
        self.task
            .await
            .expect("the loop ends")
            .expect("the loop ends cleanly");
        self.lease.release().await.expect("the lease releases");
    }

    /// How the loop ended on its own, the lease given back.
    pub async fn ended(self) -> Result<(), Stopped> {
        let ended = self.task.await.expect("the loop ends");
        self.lease.release().await.expect("the lease releases");
        ended
    }
}
