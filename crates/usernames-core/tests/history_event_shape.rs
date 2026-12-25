//! The JSON a deposit's, a forward's and a source fee's history event is
//! served as: every field's name and type, which the notifier parses. No
//! source is an explicit `null`, and a `uint256` a decimal string.

use alloy::primitives::{
    Address,
    B256,
    U256,
};
use usernames_core::{
    api::model::{
        HistoryEvent,
        PostSource,
    },
    nodes::KnownPlatform,
};

fn events() -> Vec<HistoryEvent> {
    let x = KnownPlatform::X;
    vec![
        HistoryEvent::Deposited {
            handle_node: B256::repeat_byte(0x11),
            token: Address::repeat_byte(0x22),
            sender: Address::repeat_byte(0x33),
            round: U256::from(2),
            amount: U256::from(5_000_000u64),
            refundable_at: 1_800_000_000,
            source: Some(PostSource {
                platform: Some(x),
                platform_id: x.id(),
                id: B256::from(U256::from(1_866_000_000_000_000_000u64)),
            }),
            source_fee: U256::from(10_000_000_000_000u64),
        },
        HistoryEvent::Forwarded {
            handle_node: B256::repeat_byte(0x11),
            token: Address::repeat_byte(0x22),
            sender: Address::repeat_byte(0x33),
            holder: Address::repeat_byte(0x44),
            amount: U256::from(7u64),
            received: U256::from(7u64),
            source: None,
        },
        HistoryEvent::SourceFeeSet {
            platform_id: x.id(),
            fee: U256::from(10_000_000_000_000u64),
        },
    ]
}

#[test]
fn escrow_history_events_are_served_with_each_field_s_name_and_type() {
    let served = serde_json::to_string_pretty(&events()).expect("the events serialize");
    assert_eq!(
        served,
        include_str!("fixtures/history_events.json").trim_end()
    );
}
