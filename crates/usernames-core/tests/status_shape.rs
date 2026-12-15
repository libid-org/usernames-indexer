//! The JSON one chain's `/v1/status` entry is served as: every field's name
//! and type, which handles.link's `protocolOf` parses. A rename or a number
//! turned string makes that client fall back to its RPC with no error.

use alloy::primitives::{
    Address,
    B256,
    U256,
};
use usernames_core::{
    api::model::{
        ChainStatus,
        PlatformStatus,
    },
    nodes::KnownPlatform,
};

/// A chain with every field set, the protocol values from one snapshot.
fn chain() -> ChainStatus {
    let platform = |platform: KnownPlatform| PlatformStatus {
        platform,
        platform_id: platform.id(),
        accepts_bindings: Some(true),
        verifier: Some(Address::repeat_byte(0x11)),
        quote: Some(U256::from(14u64)),
        proof_lifetime: Some(3_600),
        notary_service: (platform == KnownPlatform::X)
            .then(|| Address::repeat_byte(0x22)),
        notary_fee: (platform == KnownPlatform::X).then(|| U256::from(7u64)),
        jwt_roots: (platform == KnownPlatform::Google)
            .then(|| Address::repeat_byte(0x33)),
        source_fee: Some(U256::from(if platform == KnownPlatform::X {
            5u64
        } else {
            0
        })),
    };
    ChainStatus {
        chain_id: 8453,
        names: vec!["base".to_owned()],
        contract: Some(Address::repeat_byte(0x1D)),
        escrow: Some(Address::repeat_byte(0xE5)),
        referral_splitter: Some(Address::repeat_byte(0x5B)),
        last_indexed_block: Some(100),
        chain_head_block: Some(102),
        final_block: Some(97),
        lag_blocks: Some(1),
        indexer_reported_at: Some(1_700_000_000),
        report_valid_for: Some(60),
        last_window_error: None,
        proof_verifier: Some(Address::repeat_byte(0xAA)),
        bind_fee: Some(U256::from(10u64).pow(U256::from(18u64))),
        protocol_block: Some(99),
        operation_domain: Some(B256::repeat_byte(0x0D)),
        node_keyed: Some(true),
        share_bps: Some(2_000),
        source_fee_recipient: Some(Address::repeat_byte(0x5F)),
        platforms: KnownPlatform::ALL.iter().copied().map(platform).collect(),
    }
}

#[test]
fn a_chain_s_status_is_served_with_each_field_s_name_and_type() {
    let served =
        serde_json::to_string_pretty(&chain()).expect("a chain's status serializes");
    assert_eq!(
        served,
        include_str!("fixtures/chain_status.json").trim_end()
    );
}
