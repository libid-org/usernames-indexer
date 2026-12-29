//! The retry's log, read back through a subscriber of the test's own.
//!
//! This binary holds one test. tracing caches each callsite's interest per
//! process, and a callsite another test's thread registers while this test
//! installs its subscriber can keep the interest it computed without it,
//! leaving the retry's `warn!` off and the log empty.

use std::{
    num::NonZeroUsize,
    time::Duration,
};

use alloy::{
    primitives::Address,
    providers::Provider,
};
use tracing::Level;
use usernames_core::{
    chain::{
        Contracts,
        Splitters,
    },
    indexer::{
        Finality,
        IndexerConfig,
        RpcUrl,
    },
};
use usernames_fixtures::Log;

/// A refused connection's error names the URL it called, without its
/// `user:password@` but with the key in its path, and the retry logs each
/// failed try.
#[tokio::test]
async fn the_retry_log_names_no_endpoint() {
    let log = Log::default();
    let rpc: RpcUrl = "http://u:MARKER-A@127.0.0.1:1/v2/MARKER-B"
        .parse()
        .expect("an http URL");
    let config = IndexerConfig {
        contracts: Contracts {
            registry: Address::ZERO,
            escrow: None,
            referral_splitters: Splitters::default(),
        },
        confirmations: 0,
        finality: Finality::Count,
        finality_max_age: Duration::from_secs(30 * 60),
        reorg_depth: 0,
        poll_interval: Duration::from_secs(1),
        max_block_range: 1,
        max_log_addresses: NonZeroUsize::MIN,
        start_block: None,
        stale_after: Duration::from_secs(40),
        subscription_renewal: None,
    };
    let logging = tracing::subscriber::set_default(log.subscriber(Level::INFO));
    config
        .provider(&rpc)
        .get_block_number()
        .await
        .expect_err("nothing listens on port 1");
    drop(logging);
    let log = log.text();
    assert!(log.contains("trying again"), "{log}");
    assert!(log.contains("<RPC_URL>"), "{log}");
    assert!(!log.contains("MARKER"), "{log}");
}
