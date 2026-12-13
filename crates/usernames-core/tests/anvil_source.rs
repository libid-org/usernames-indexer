//! Deposit sources against a real chain: the escrow's proxy runs the code
//! before `Deposited` and `Forwarded` logged a source, then the code after,
//! with a recipient and an X source fee set, and the indexer's own loop
//! indexes both shapes and the fee settings into Postgres, where the API
//! answers.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use alloy::{
    primitives::{
        Address,
        Bytes,
        B256,
        U256,
    },
    rpc::types::TransactionRequest,
};
use libid_contracts::{
    deploy::upgrade_uups,
    Artifacts,
};
use serde_json::{
    json,
    Value,
};
use usernames_core::{
    api::model::{
        HandleAmounts,
        HandleHistory,
        HistoryEvent,
        Source,
        Status,
        TxEscrow,
    },
    db,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Disclose,
        Handle,
        Proof,
        Transacts,
    },
    Entries,
    IndexedChain,
    Reads,
};

/// The indexed chain, apart from every other suite's.
const CHAIN: u64 = 43191;

/// An escrow payment entry, as the suite compares it.
trait Payment {
    /// The kind, amount, source and source fee; a forward logs no fee.
    fn paid(&self) -> (&'static str, U256, Option<Source>, U256);
}

impl Payment for HistoryEvent {
    fn paid(&self) -> (&'static str, U256, Option<Source>, U256) {
        match self {
            Self::Deposited {
                amount,
                source,
                source_fee,
                ..
            } => ("deposited", *amount, *source, *source_fee),
            Self::Forwarded { amount, source, .. } => {
                ("forwarded", *amount, *source, U256::ZERO)
            }
            other => panic!("not a payment: {other:?}"),
        }
    }
}

/// What a deposit with an X source pays on top of its amount once the
/// owner sets it.
const SOURCE_FEE: u64 = 7;

/// Who receives every source fee.
const RECIPIENT: Address = Address::repeat_byte(0x5F);

#[tokio::test]
async fn indexes_deposits_logged_before_and_after_the_source() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, CHAIN).await;
    let &[_, bob, payer, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let x = KnownPlatform::X;
    let (bob_s, nobody_s) = (Handle(x, "bob_s"), Handle(x, "nobody_s"));
    chain
        .libid
        .bind(
            bob,
            Proof {
                handle: bob_s,
                id: "222",
                observed_at: 1000,
            },
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    let libid = &chain.libid;
    let provider = &chain.node.provider;
    let escrow = *libid.escrow.address();
    let (held, owned) = (libid.node(nobody_s).await, libid.node(bob_s).await);
    let pay = |request: TransactionRequest, amount: U256| async move {
        provider
            .mined(request.from(payer).value(amount))
            .await
            .transaction_hash
    };
    let deposit = |node, amount: u64| {
        let amount = U256::from(amount);
        let request = libid
            .escrow
            .deposit(x.id(), node, libid.native, amount)
            .into_transaction_request();
        pay(request, amount)
    };
    // An X post: its id is the big-endian integer.
    let post = Source {
        platform: x.id(),
        id: U256::from(1_866_000_000_000_000_000u64)
            .to_be_bytes::<32>()
            .into(),
    };
    let deposit_with_source = |node, amount: u64| {
        let amount = U256::from(amount);
        let request = libid
            .escrow
            .depositWithSource(x.id(), node, libid.native, amount, post.platform, post.id)
            .into_transaction_request();
        pay(request, amount + U256::from(SOURCE_FEE))
    };

    // The proxy runs the escrow from before the source: one deposit held for
    // a handle nobody holds, one forwarded to Bob.
    libid_contracts_pre_source::deploy::upgrade_uups(
        provider,
        &libid_contracts_pre_source::Artifacts::embedded(),
        escrow,
        "HandleEscrow",
        Bytes::new(),
        None,
    )
    .await
    .expect("the proxy runs the escrow before the source");
    let legacy_held = deposit(held, 1).await;
    let legacy_forwarded = deposit(owned, 2).await;

    // Upgraded, the same two with a source, and a deposit without one.
    upgrade_uups(
        provider,
        &Artifacts::embedded(),
        escrow,
        "HandleEscrow",
        Bytes::new(),
        None,
    )
    .await
    .expect("the proxy runs the escrow with the source");
    let owner = libid
        .escrow
        .owner()
        .call()
        .await
        .expect("the escrow's owner");
    for request in [
        libid
            .escrow
            .setSourceFeeRecipient(RECIPIENT)
            .into_transaction_request(),
        libid
            .escrow
            .setSourceFee(x.id(), U256::from(SOURCE_FEE))
            .into_transaction_request(),
    ] {
        provider.mined(request.from(owner)).await;
    }
    let sourced_held = deposit_with_source(held, 3).await;
    let sourced_forwarded = deposit_with_source(owned, 4).await;
    let plain_held = deposit(held, 5).await;

    chain.index(&pool).await;

    let chain_id = CHAIN as i64;
    for (tx, expected) in [
        (legacy_held, ("deposited", 1, None, 0)),
        (legacy_forwarded, ("forwarded", 2, None, 0)),
        (sourced_held, ("deposited", 3, Some(post), SOURCE_FEE)),
        (sourced_forwarded, ("forwarded", 4, Some(post), 0)),
        (plain_held, ("deposited", 5, None, 0)),
    ] {
        let path = format!("/v1/tx/{chain_id}/{tx}");
        let answer: TxEscrow = pool.get(&path).await.answer();
        let entries: Vec<_> = answer
            .entries
            .events()
            .into_iter()
            .map(|event| event.paid())
            .collect();
        let (kind, amount, source, fee) = expected;
        assert_eq!(
            entries,
            [(kind, U256::from(amount), source, U256::from(fee))],
            "{path}"
        );
    }

    // On the wire, no source is an explicit null; a source its two words.
    let pool = &pool;
    let wire = |tx: B256| async move {
        let (status, body) = pool.served(&format!("/v1/tx/{chain_id}/{tx}")).await;
        assert!(status.is_success(), "{status}");
        let body: Value = serde_json::from_slice(&body).expect("JSON");
        body["entries"][0]["event"].clone()
    };
    assert_eq!(wire(legacy_forwarded).await["source"], Value::Null);
    let sourced = wire(sourced_held).await;
    assert_eq!(
        sourced["source"],
        json!({
            "platform": x.id(),
            "id": "0x00000000000000000000000000000000000000000000000019e55d1d0ee10000",
        })
    );
    // The fee a deposit paid for its source is a decimal string.
    assert_eq!(sourced["sourceFee"], json!(SOURCE_FEE.to_string()));
    assert_eq!(wire(legacy_held).await["sourceFee"], json!("0"));

    // /v1/status serves the recipient and each platform's fee, "0" unset.
    let status: Status = pool.get("/v1/status").await.answer();
    let indexed = status
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN as i64)
        .expect("the indexed chain");
    assert_eq!(indexed.source_fee_recipient, Some(RECIPIENT));
    let fee_of = |platform: KnownPlatform| {
        indexed
            .platforms
            .iter()
            .find(|entry| entry.platform == platform)
            .expect("the platform")
            .source_fee
    };
    assert_eq!(fee_of(x), Some(U256::from(SOURCE_FEE)));
    assert_eq!(fee_of(KnownPlatform::GitHub), Some(U256::ZERO));

    // The handle's history lists the same sources, newest first.
    let history: HandleHistory = pool
        .get_on(chain_id, "/v1/history/handle/x/nobody_s")
        .await
        .answer();
    let deposits: Vec<_> = history
        .entries
        .events()
        .into_iter()
        .map(|event| event.paid())
        .collect();
    assert_eq!(
        deposits,
        [
            ("deposited", U256::from(5), None, U256::ZERO),
            (
                "deposited",
                U256::from(3),
                Some(post),
                U256::from(SOURCE_FEE)
            ),
            ("deposited", U256::from(1), None, U256::ZERO),
        ]
    );

    // The index books the legacy deposit beside the others, as the escrow
    // does.
    let books: HandleAmounts = pool
        .get_on(chain_id, "/v1/escrow/handle/x/nobody_s")
        .await
        .answer();
    assert_eq!(books.amounts[0].amount, U256::from(9));
    assert_eq!(books.amounts[0].amount, libid.escrowed(nobody_s).await);
}
