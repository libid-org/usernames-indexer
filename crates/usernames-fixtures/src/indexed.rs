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
use tokio_util::sync::CancellationToken;
use usernames_core::{
    db::ChainStore,
    indexer,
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
        Self { node, libid, store }
    }

    /// Runs the indexer's own loop until it committed every block mined so
    /// far, then stops it. Three blocks a window, so a run spans several.
    pub async fn index(&self, pool: &PgPool) {
        let provider = &self.node.provider;
        let latest = provider.get_block_number().await.expect("latest");
        provider.anvil_mine(Some(1), None).await.expect("mine");
        let contracts = self.libid.contracts();
        let mut lease = self.store.acquire_writer().await.expect("writer lease");
        let writer = self
            .store
            .prepare(&mut lease, &contracts)
            .await
            .expect("prepare");
        let cancel = CancellationToken::new();
        let config = indexer::IndexerConfig {
            contracts,
            confirmations: 1,
            finality: indexer::Finality::Count,
            finality_max_age: Duration::from_secs(30 * 60),
            poll_interval: Duration::from_millis(20),
            max_block_range: 3,
            max_log_addresses: NonZeroUsize::MIN,
            start_block: None,
            stale_after: Duration::from_secs(120),
        };
        let task = tokio::spawn(
            indexer::Indexer::new(
                writer,
                self.node.rpc().try_into().expect("anvil serves http"),
                config,
            )
            .run(cancel.clone()),
        );
        ChainWatch::new(pool, &self.store)
            .await
            .cursor_at(latest)
            .await;
        cancel.cancel();
        task.await
            .expect("the loop ends")
            .expect("the loop ends cleanly");
        lease.release().await.expect("the lease releases");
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
