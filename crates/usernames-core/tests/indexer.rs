//! The indexing loop's own rules, apart from a chain.

use alloy::primitives::B256;
use usernames_core::indexer::*;

/// An error that prints its cause in its own message and returns it as
/// its source, as sqlx's and alloy's do.
#[derive(Debug, thiserror::Error)]
#[error("answer lost: {0}")]
struct Repeats(#[source] std::io::Error);

#[test]
fn a_stored_error_names_each_cause_once() {
    let error = anyhow::Error::new(Repeats(std::io::Error::other("socket closed")))
        .context("eth_blockNumber");
    assert_eq!(
        error.one_line(),
        "eth_blockNumber: answer lost: socket closed"
    );
}

/// Two polls that read the same oldest kept block under the same hash found
/// the same fork, whatever newest kept block each head reached: a node behind
/// answers a head below the newest. Break: compare `newest` too, and a
/// lagging backend keeps a replaced chain from stopping.
#[test]
fn a_deep_fork_read_below_a_lower_head_is_the_same_fork() {
    let served = B256::repeat_byte(0xf1);
    let found = DeepReorg {
        chain_id: 1,
        oldest: 10,
        newest: 14,
        served,
    };
    let behind = DeepReorg {
        newest: 12,
        ..found
    };
    assert!(found.is_same_fork(&behind));
    let other = DeepReorg {
        served: B256::repeat_byte(0xf2),
        ..found
    };
    assert!(!found.is_same_fork(&other));
}
