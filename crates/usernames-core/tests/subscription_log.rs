//! The log of a subscription the endpoint refuses and of one that ends, read
//! back through a subscriber of the test's own.
//!
//! This binary holds one test, for the reason `retry_log.rs` does.

use std::{
    num::NonZeroUsize,
    time::Duration,
};

use alloy::primitives::Address;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::Level;
use usernames_core::{
    chain::{
        Contracts,
        Splitters,
    },
    db::{
        self,
        ChainStore,
    },
    indexer::{
        Finality,
        Indexer,
        IndexerConfig,
    },
};
use usernames_fixtures::{
    database_url,
    libid::Node,
    relay::Relay,
    ChainId,
    ChainWatch,
    Log,
    PATIENCE,
};

/// Neither the log nor the stored error holds the user or the key of the
/// endpoint's URL, whichever of its two clients failed.
#[tokio::test]
async fn the_subscription_log_names_no_endpoint() {
    let log = Log::default();
    let logging = tracing::subscriber::set_default(log.subscriber(Level::INFO));
    let node = Node::spawn(ChainId::SubscriptionLogChain.id());
    let relay = Relay::start(node.rpc()).await;
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let store = ChainStore::new(pool.clone(), ChainId::SubscriptionLogChain.row());
    store.forget().await;
    let contracts = Contracts {
        registry: Address::repeat_byte(0x11),
        escrow: None,
        referral_splitters: Splitters::default(),
    };
    let mut lease = store.acquire_writer().await.expect("writer lease");
    let writer = store
        .prepare(&mut lease, &contracts)
        .await
        .expect("prepare");
    let config = IndexerConfig {
        contracts,
        confirmations: 0,
        finality: Finality::Count,
        finality_max_age: Duration::from_secs(30 * 60),
        reorg_depth: 0,
        poll_interval: Duration::from_millis(100),
        max_block_range: 100,
        max_log_addresses: NonZeroUsize::MIN,
        start_block: Some(0),
        stale_after: Duration::from_secs(120),
        subscription_renewal: Some(Duration::from_secs(1)),
    };
    let rpc = relay
        .keyed_url("u:MARKER-A", "MARKER-B")
        .as_str()
        .parse()
        .expect("an http URL");
    let cancel = CancellationToken::new();

    relay.refuse_sockets(true);
    let task = tokio::spawn(Indexer::new(writer, rpc, config).run(cancel.clone()));
    timeout(PATIENCE, relay.socket_asked(3))
        .await
        .expect("each renewal asks for a WebSocket");
    relay.refuse_sockets(false);
    timeout(PATIENCE, relay.subscribed(1))
        .await
        .expect("the indexer subscribed");
    relay.close_sockets();
    timeout(PATIENCE, relay.subscribed(2))
        .await
        .expect("the indexer subscribed again");
    relay.refuse(true);
    let state = ChainWatch::new(&pool, &store)
        .await
        .until(|state| state.window_error.is_some())
        .await;

    cancel.cancel();
    task.await
        .expect("the indexer task")
        .expect("the indexer stops cleanly");
    lease.release().await.expect("the lease releases");
    drop(logging);
    let log = log.text();
    assert_eq!(log.matches("no log subscription").count(), 1, "{log}");
    assert_eq!(
        log.matches("the log subscription ended").count(),
        1,
        "{log}"
    );
    assert!(!log.contains("MARKER"), "{log}");
    assert!(
        state
            .window_error
            .as_deref()
            .is_some_and(|error| !error.contains("MARKER")),
        "{state:?}"
    );
}
