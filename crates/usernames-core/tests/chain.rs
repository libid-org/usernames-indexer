//! A chain's configuration: what it names and how it is read.

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        Mutex,
    },
};

use alloy::{
    contract,
    primitives::{
        self,
        Address,
        LogData,
        B256,
        U256,
    },
    providers::RootProvider,
    rpc::{
        client::RpcClient,
        json_rpc::{
            ErrorPayload,
            RequestPacket,
            Response,
            ResponsePacket,
            ResponsePayload,
        },
        types::{
            Filter,
            Log,
        },
    },
    sol_types::SolEvent,
    transports::{
        TransportFut,
        TransportResult,
    },
};
use libid_contracts::bindings::{
    escrow::HandleEscrow,
    identity::IdentityRegistry,
    referral::{
        ReferralSplitter,
        ReferralSplitterV2,
    },
};
use serde_json::value::to_raw_value;
use usernames_core::{
    chain::*,
    events::NamesEvent,
    nodes::KnownPlatform,
    protocol::{
        PlatformState,
        Protocol,
    },
};

const SPLITTER: Address = Address::repeat_byte(0x5B);

const REGISTRY: Address = Address::repeat_byte(0x11);
const ESCROW: Address = Address::repeat_byte(0xE5);

/// The three contracts, all watched.
fn contracts() -> Contracts {
    Contracts {
        registry: REGISTRY,
        escrow: Some(ESCROW),
        referral_splitters: Splitters::from(Splitter::from(SPLITTER)),
    }
}

/// A mined log of `data`, as `emitter` would emit it.
fn mined(emitter: Address, data: LogData) -> Log {
    Log {
        inner: primitives::Log {
            address: emitter,
            data,
        },
        block_number: Some(7),
        log_index: Some(3),
        transaction_hash: Some(B256::repeat_byte(0x22)),
        block_timestamp: Some(1_700_000_000),
        ..Log::default()
    }
}

/// A mined `Referred` log, as `emitter` would emit it.
fn referred_by(emitter: Address) -> Log {
    mined(
        emitter,
        ReferralSplitter::Referred {
            referrerNode: B256::repeat_byte(0x0A),
            binder: Address::repeat_byte(0xB1),
            sessionId: B256::ZERO,
            referrerPlatformId: B256::ZERO,
            platformId: B256::ZERO,
            handleNode: B256::repeat_byte(0x0B),
            fee: U256::from(10u64),
            share: U256::from(3u64),
            outcome: 0,
        }
        .encode_log_data(),
    )
}

/// A `Referred` counts only from the configured splitter: the same log
/// from the registry, the escrow or any other address is skipped.
#[test]
fn a_referral_is_read_only_from_the_configured_splitter() {
    let contracts = contracts();
    let decoded = contracts.decode(&referred_by(SPLITTER)).unwrap();
    assert!(matches!(decoded, Some((NamesEvent::Referred { .. }, _))));
    for other in [contracts.registry, ESCROW, Address::repeat_byte(0x5C)] {
        assert!(contracts.decode(&referred_by(other)).unwrap().is_none());
    }
    let unwatched = Contracts {
        referral_splitters: Splitters::default(),
        ..contracts
    };
    assert!(unwatched.decode(&referred_by(SPLITTER)).unwrap().is_none());
}

/// The splitter that replaced [`SPLITTER`], listed from block 8.
const NEXT_SPLITTER: Splitter = Splitter {
    address: Address::repeat_byte(0x5D),
    from_block: 8,
};

/// [`SPLITTER`] from the first block, and [`NEXT_SPLITTER`] after it.
fn two_splitters() -> Contracts {
    Contracts {
        referral_splitters: Splitters::try_from(vec![
            NEXT_SPLITTER,
            Splitter::from(SPLITTER),
        ])
        .expect("two splitters"),
        ..contracts()
    }
}

/// A listed splitter's logs count from its start: a log from its address
/// before it is not read, and the old splitter's logs still are.
#[test]
fn a_splitter_is_read_from_its_start() {
    let contracts = two_splitters();
    assert!(contracts.reads(&referred_by(SPLITTER)));
    assert!(!contracts.reads(&referred_by(NEXT_SPLITTER.address)));
    let at_start = Log {
        block_number: Some(NEXT_SPLITTER.from_block),
        ..referred_by(NEXT_SPLITTER.address)
    };
    assert!(contracts.reads(&at_start));
    assert!(!contracts.reads(&referred_by(Address::repeat_byte(0x5C))));
}

/// The bind fee comes from the newest splitter started by the block read,
/// never from one whose start is still ahead.
#[test]
fn the_bind_fee_splitter_is_the_newest_started() {
    let splitters = two_splitters().referral_splitters;
    assert_eq!(splitters.at(NEXT_SPLITTER.from_block - 1), Some(SPLITTER));
    assert_eq!(
        splitters.at(NEXT_SPLITTER.from_block),
        Some(NEXT_SPLITTER.address)
    );
    assert_eq!(splitters.at(u64::MAX), Some(NEXT_SPLITTER.address));
    assert_eq!(Splitters::default().at(u64::MAX), None);
}

/// A window that holds a splitter's start re-reads the bind fee: from that
/// block the fee is the new splitter's.
#[test]
fn a_window_holding_a_splitter_start_is_named() {
    let splitters = two_splitters().referral_splitters;
    let start = NEXT_SPLITTER.from_block;
    assert!(splitters.start_within(start - 2..=start));
    assert!(splitters.start_within(start..=start + 2));
    assert!(!splitters.start_within(start + 1..=start + 9));
    assert!(!splitters.start_within(1..=start - 1));
}

/// A splitter is written `0x…@block`, or a bare address for block 0; a list
/// naming one address twice, or two splitters at one start, is refused.
#[test]
fn a_splitter_list_parses_and_refuses_repeats() {
    let text = format!("{}@8", NEXT_SPLITTER.address);
    let parsed: Splitter = text.parse().expect("parses");
    assert_eq!(parsed, NEXT_SPLITTER);
    assert_eq!(
        parsed.to_string().parse::<Splitter>().expect("round trip"),
        parsed
    );
    assert_eq!(
        format!(" {text} ").parse::<Splitter>().expect("spaced"),
        NEXT_SPLITTER
    );
    let bare: Splitter = SPLITTER.to_string().parse().expect("bare");
    assert_eq!(bare, Splitter::from(SPLITTER));
    assert_eq!(
        text.replace('@', " @ ")
            .parse::<Splitter>()
            .expect("spaced around @"),
        NEXT_SPLITTER
    );
    assert!("0x5d@eight".parse::<Splitter>().is_err());
    let moved = Splitter {
        from_block: 9,
        ..NEXT_SPLITTER
    };
    assert!(matches!(
        Splitters::try_from(vec![NEXT_SPLITTER, moved]),
        Err(SplittersRefused::Repeated(_))
    ));
    let same_start = Splitter {
        address: SPLITTER,
        ..NEXT_SPLITTER
    };
    assert!(matches!(
        Splitters::try_from(vec![NEXT_SPLITTER, same_start]),
        Err(SplittersRefused::SameStart(8))
    ));
}

/// An event a watched contract declares and the index does not read is
/// named, from that contract only; any other topic is not.
#[test]
fn an_unread_event_is_named_by_the_contract_that_declares_it() {
    let upgraded = IdentityRegistry::Upgraded {
        implementation: Address::repeat_byte(0x1A),
    }
    .encode_log_data();
    let initialized = HandleEscrow::Initialized { version: 1 }.encode_log_data();
    let transferred = ReferralSplitter::OwnershipTransferred {
        previousOwner: Address::ZERO,
        newOwner: Address::repeat_byte(0x0E),
    }
    .encode_log_data();
    let share_set = ReferralSplitter::ShareSet { shareBps: 3000 }.encode_log_data();

    assert_eq!(
        contracts().unread(&mined(REGISTRY, upgraded.clone())),
        Some("Upgraded(address)")
    );
    assert_eq!(
        contracts().unread(&mined(ESCROW, initialized)),
        Some("Initialized(uint64)")
    );
    assert_eq!(
        contracts().unread(&mined(SPLITTER, transferred)),
        Some("OwnershipTransferred(address,address)")
    );
    assert_eq!(
        contracts().unread(&mined(SPLITTER, share_set.clone())),
        Some("ShareSet(uint16)")
    );

    assert_eq!(contracts().unread(&mined(REGISTRY, share_set)), None);
    // A V2 splitter is a proxy too.
    assert_eq!(
        contracts().unread(&mined(SPLITTER, upgraded)),
        Some("Upgraded(address)")
    );
    let undeclared =
        LogData::new_unchecked(vec![B256::repeat_byte(0x7E)], Default::default());
    assert_eq!(contracts().unread(&mined(REGISTRY, undeclared)), None);
}

/// Every event a watched contract's bindings declare is either read by
/// `decode` or named as unread, never both: a bindings bump that adds an
/// event fails here until the index reads it or lists it. A read event's
/// empty payload fails to decode, so `Ok(None)` marks exactly the skipped
/// topics.
#[test]
fn every_declared_event_is_read_or_named_unread() {
    let watched = [
        (
            REGISTRY,
            IdentityRegistry::IdentityRegistryEvents::SELECTORS,
        ),
        (ESCROW, HandleEscrow::HandleEscrowEvents::SELECTORS),
        (
            SPLITTER,
            ReferralSplitter::ReferralSplitterEvents::SELECTORS,
        ),
        (
            SPLITTER,
            ReferralSplitterV2::ReferralSplitterV2Events::SELECTORS,
        ),
    ];
    for (emitter, selectors) in watched {
        for selector in selectors {
            let topic = B256::from(*selector);
            let log = mined(
                emitter,
                LogData::new_unchecked(vec![topic], Default::default()),
            );
            let skipped = matches!(contracts().decode(&log), Ok(None));
            let named = contracts().unread(&log).is_some();
            assert_eq!(
                skipped, named,
                "{emitter} {topic}: skipped by decode {skipped}, named unread {named}"
            );
        }
    }
}

/// The refusal names no libID-contracts release, so a dependency bump cannot
/// leave it pointing operators at an older one.
#[test]
fn an_unread_registry_is_pointed_at_a_node_keyed_registry() {
    let refused = RegistryRefused::Unread {
        registry: REGISTRY,
        source: Box::new(contract::Error::UnknownFunction("nodeKeyed".into())),
    };
    assert_eq!(
        refused.to_string(),
        format!(
            "registry {REGISTRY}: nodeKeyed() could not be read; point it at a node-keyed libID-contracts IdentityRegistry"
        )
    );
}

/// The most addresses publicnode lets one `eth_getLogs` filter name.
const PUBLICNODE_ADDRESSES: usize = 10;

/// An endpoint that refuses a log filter naming more than
/// [`PUBLICNODE_ADDRESSES`], as publicnode does with `-32602`, and answers
/// any other with one log per named address, the last address first.
#[derive(Clone, Default)]
struct Capped {
    /// How many addresses each `eth_getLogs` named.
    filters: Arc<Mutex<Vec<usize>>>,
}

impl Capped {
    fn provider(&self) -> RootProvider {
        let endpoint = self.clone();
        RootProvider::new(RpcClient::new(
            tower::service_fn(move |request: RequestPacket| {
                let answer = endpoint.answer(request);
                Box::pin(async move { answer }) as TransportFut<'static>
            }),
            true,
        ))
    }

    fn answer(&self, request: RequestPacket) -> TransportResult<ResponsePacket> {
        let RequestPacket::Single(request) = request else {
            panic!("one request at a time");
        };
        assert_eq!(request.method(), "eth_getLogs");
        let (filter,): (Filter,) =
            serde_json::from_str(request.params().expect("the filter").get())
                .expect("an eth_getLogs filter");
        let named: Vec<Address> = filter.address.iter().copied().collect();
        self.filters.lock().expect("the record").push(named.len());
        let payload = if named.len() > PUBLICNODE_ADDRESSES {
            ResponsePayload::Failure(ErrorPayload {
                code: -32602,
                message: "A maximum of 10 addresses is allowed".into(),
                data: None,
            })
        } else {
            let logs: Vec<Log> = named
                .iter()
                .rev()
                .map(|emitter| mined(*emitter, LogData::default()))
                .collect();
            ResponsePayload::Success(to_raw_value(&logs).expect("logs serialize"))
        };
        Ok(ResponsePacket::Single(Response {
            id: request.id().clone(),
            payload,
        }))
    }
}

/// Telegram's contracts took arbitrum-sepolia past publicnode's 10 addresses
/// per filter: the window's logs still come back, from every contract, each
/// once, through filters of at most 10, a contract both lists name included.
#[tokio::test]
async fn a_window_past_ten_contracts_reads_through_filters_of_ten() {
    // The registry is the Proof Verifier too, and nine contracts sort below
    // it, so its two entries straddle the first filter's end unless the
    // watched set is deduplicated first: a filter's own addresses are a set.
    let protocol = Protocol {
        proof_verifier: Some(REGISTRY),
        platforms: KnownPlatform::ALL
            .iter()
            .zip(0x01u8..)
            .map(|(platform, byte)| PlatformState {
                platform: *platform,
                accepts_bindings: Some(true),
                verifier: Some(Address::repeat_byte(byte)),
                quote: None,
                proof_lifetime: None,
                notary_service: Some(Address::repeat_byte(byte + 0x04)),
                notary_fee: None,
                jwt_roots: Some(Address::repeat_byte(0x20 * byte - 0x17)),
                source_fee: None,
            })
            .collect(),
        ..Protocol::default()
    };
    let mut watched = contracts().watched();
    watched.extend(protocol.watched());
    watched.sort_unstable();
    watched.dedup();
    assert!(
        watched.len() > PUBLICNODE_ADDRESSES,
        "{} contracts",
        watched.len()
    );
    assert_eq!(watched[PUBLICNODE_ADDRESSES - 1], REGISTRY);

    let endpoint = Capped::default();
    let logs = contracts()
        .logs(
            &endpoint.provider(),
            Some(&protocol),
            7..=7,
            NonZeroUsize::new(PUBLICNODE_ADDRESSES).expect("a limit above zero"),
        )
        .await
        .expect("the window's logs");

    let mut emitters: Vec<Address> = logs.iter().map(Log::address).collect();
    emitters.sort_unstable();
    assert_eq!(emitters, watched);
    let filters = endpoint.filters.lock().expect("the record").clone();
    assert!(
        filters.iter().all(|named| *named <= PUBLICNODE_ADDRESSES),
        "addresses per filter: {filters:?}"
    );
    assert_eq!(filters.iter().sum::<usize>(), watched.len());
}
