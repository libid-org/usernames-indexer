//! Referrals against a real chain: anvil runs the registry, the escrow and
//! the `ReferralSplitter` a deployment runs, binds pay their fee through the
//! splitter, and the indexer's own loop indexes them into Postgres, where the
//! API answers. Every number the API serves is reconciled against the
//! contracts' own balances and views.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::collections::BTreeSet;

use alloy::{
    primitives::{
        Address,
        B256,
        U256,
        U512,
    },
    providers::{
        ext::AnvilApi,
        Provider,
    },
    rpc::types::Filter,
};
use sqlx::PgPool;
use usernames_core::{
    api::{
        model::{
            AddressAmounts,
            AddressHistory,
            AddressReferrals,
            AddressTotals,
            ChainStats,
            DayActivity,
            Delivery,
            EscrowAmount,
            FeeSum,
            HandleAmounts,
            HandleHistory,
            HandleReferrals,
            HistoryEntry,
            HistoryEvent,
            Outcome,
            Status,
            TokenValue,
        },
        AppState,
    },
    chain::{
        self,
        Contracts,
        Splitters,
        NATIVE_COIN,
    },
    db::{
        self,
        ChainStore,
        PrepareError,
        Store,
    },
    indexer,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Disclose,
        Handle,
        Libid,
        Node,
        Proof,
        Transacts,
        BIND_FEE,
        SHARE_BPS,
        TREASURY,
    },
    relay::Relay,
    ChainEntry,
    ChainId,
    Following,
    IndexedChain,
    Reads,
    Seed,
    StatsRoute,
    PATIENCE,
};

/// The indexed chain, apart from every other suite's.
const CHAIN: u64 = ChainId::AnvilReferralsChain.id();

/// A chain only the store knows, where a handle's holder is seeded: what
/// the splitter holds on the indexed chain waits for that holder there.
const SEEDED_CHAIN: i64 = ChainId::AnvilReferralsSeededChain.row();

/// The two chains of the journey across chains, apart from every other
/// suite's.
const CHAIN_A: u64 = ChainId::AnvilReferralsChainA.id();
const CHAIN_B: u64 = ChainId::AnvilReferralsChainB.id();

/// The chain whose splitter is replaced.
const REPLACED_CHAIN: u64 = ChainId::AnvilReferralsReplacedChain.id();

/// The chain where a splitter with past logs joins the list.
const ADDED_CHAIN: u64 = ChainId::AnvilReferralsAddedChain.id();

/// The chain whose added splitter's backfill stops part way.
const RESUMED_CHAIN: u64 = ChainId::AnvilReferralsResumedChain.id();

/// The chain whose backfilled rows are checked against a full replay.
const REPLAYED_CHAIN: u64 = ChainId::AnvilReferralsReplayedChain.id();

/// The chain followed while an added splitter's backfill reads slowly.
const SLOW_CHAIN: u64 = ChainId::AnvilReferralsSlowChain.id();

/// The chain stopped while an added splitter's backfill read waits.
const CANCELLED_CHAIN: u64 = ChainId::AnvilReferralsCancelledChain.id();

/// The chain whose added splitter is read from an endpoint behind the
/// cursor.
const LAGGING_CHAIN: u64 = ChainId::AnvilReferralsLaggingChain.id();

/// The chain indexed from a set start block.
const STARTED_CHAIN: u64 = ChainId::AnvilReferralsStartedChain.id();

/// The chain whose added splitter's backfill outlives a session's end.
const ENDED_CHAIN: u64 = ChainId::AnvilReferralsEndedChain.id();

/// The chain reorganised below the cursor an added splitter's backfill
/// started at.
const REORGED_CHAIN: u64 = ChainId::AnvilReferralsReorgedChain.id();

/// The chain whose endpoint answers an added splitter's logs outside the
/// window read.
const MISPLACED_CHAIN: u64 = ChainId::AnvilReferralsMisplacedChain.id();

/// The chain whose added splitter's backfill waits for an endpoint behind
/// the cursor, then reads slowly.
const CAUGHT_UP_CHAIN: u64 = ChainId::AnvilReferralsCaughtUpChain.id();

/// The chain whose added splitter's read backfill is listed by a later
/// session over an endpoint that falls behind right after.
const LISTED_CHAIN: u64 = ChainId::AnvilReferralsListedChain.id();

/// The two chains where one address is a wallet on the first and a splitter
/// on the second.
const WALLET_CHAIN: u64 = ChainId::AnvilReferralsWalletChain.id();
const SPLITTER_CHAIN: u64 = ChainId::AnvilReferralsSplitterChain.id();
/// The chain whose splitter is replaced by a `ReferralSplitterV2`.
const V2_CHAIN: u64 = ChainId::AnvilReferralsV2Chain.id();
/// The chains where a bind names nobody's node: waived, and at the full fee.
const WAIVED_CHAIN: u64 = ChainId::AnvilReferralsWaivedChain.id();
const ZERO_NODE_CHAIN: u64 = ChainId::AnvilReferralsZeroNodeChain.id();

/// The share of [`BIND_FEE`] at the splitter's rate.
fn share() -> U256 {
    U256::from(BIND_FEE) * U256::from(SHARE_BPS) / U256::from(10_000u64)
}

/// What the suite compares of a referrer's referrals.
trait Outcomes {
    /// Binder, outcome and delivery of each, newest first.
    fn outcomes(&self) -> Vec<(Address, Outcome, Option<Delivery>)>;
}

impl Outcomes for AddressReferrals {
    fn outcomes(&self) -> Vec<(Address, Outcome, Option<Delivery>)> {
        self.referrals
            .iter()
            .map(|r| (r.binder, r.outcome, r.delivery))
            .collect()
    }
}

/// What the journey compares of a referrer's referrals across chains.
trait OnChains {
    /// Chain, binder, outcome and delivery of each, by chain: binds on two
    /// chains in the same second list by chain, not by when they happened.
    fn on_chains(&self) -> Vec<(i64, Address, Outcome, Option<Delivery>)>;

    /// Chain and transaction of each, by chain, as [`OnChains::on_chains`].
    fn transactions(&self) -> Vec<(i64, B256)>;

    /// The `Referred`'s log index of the referral on `chain`.
    fn logged_on(&self, chain: i64) -> i64;
}

impl OnChains for AddressReferrals {
    fn on_chains(&self) -> Vec<(i64, Address, Outcome, Option<Delivery>)> {
        let mut rows: Vec<_> = self
            .referrals
            .iter()
            .map(|r| (r.chain_id, r.binder, r.outcome, r.delivery))
            .collect();
        rows.sort_by_key(|&(chain, ..)| chain);
        rows
    }

    fn transactions(&self) -> Vec<(i64, B256)> {
        let mut rows: Vec<_> = self
            .referrals
            .iter()
            .map(|r| (r.chain_id, r.tx_hash))
            .collect();
        rows.sort_by_key(|&(chain, _)| chain);
        rows
    }

    fn logged_on(&self, chain: i64) -> i64 {
        self.referrals
            .iter()
            .find(|r| r.chain_id == chain)
            .map(|r| r.log_index)
            .unwrap_or_else(|| panic!("no referral on chain {chain}"))
    }
}

/// What the journey compares of a history's referral links.
trait Links {
    /// Chain, the `Referred`'s log index, binder and referrer text of each
    /// entry that links to a referral, by chain.
    fn links(&self) -> Vec<(i64, i64, Address, Option<String>)>;
}

impl Links for [HistoryEntry] {
    fn links(&self) -> Vec<(i64, i64, Address, Option<String>)> {
        let mut rows: Vec<_> = self
            .iter()
            .filter_map(|entry| {
                let link = entry.referral.as_ref()?;
                Some((
                    entry.chain_id,
                    link.log_index,
                    link.binder,
                    link.referrer.handle.clone(),
                ))
            })
            .collect();
        rows.sort_by_key(|&(chain, ..)| chain);
        rows
    }
}

/// What the suite compares of the escrow's amounts.
trait Slots {
    /// Chain, node, amount and holder of each, in the order served.
    fn slots(&self) -> Vec<(i64, B256, U256, Option<Address>)>;
}

impl Slots for [EscrowAmount] {
    fn slots(&self) -> Vec<(i64, B256, U256, Option<Address>)> {
        self.iter()
            .map(|a| (a.chain_id, a.handle.handle_node, a.amount, a.holder))
            .collect()
    }
}

impl Slots for AddressAmounts {
    fn slots(&self) -> Vec<(i64, B256, U256, Option<Address>)> {
        self.amounts.slots()
    }
}

/// The pages a referrer reads, read across every chain the store holds a
/// full page at a time and kept to the journey's chains: other suites'
/// anvils run the same accounts on chains of their own.
#[derive(Clone, Copy)]
struct Pages<'a> {
    pool: &'a PgPool,
    holder: Address,
    chains: [i64; 2],
}

impl Pages<'_> {
    /// The referral history: the binds that named the holder's handles.
    async fn referrals(&self) -> AddressReferrals {
        let path = format!("/v1/referrals/address/{}?limit=100", self.holder);
        let mut answer: AddressReferrals = self.pool.get(&path).await.answer();
        answer
            .referrals
            .retain(|r| self.chains.contains(&r.chain_id));
        answer
    }

    /// The referral history: every event the holder took part in.
    async fn history(&self) -> AddressHistory {
        let path = format!("/v1/history/address/{}?limit=100", self.holder);
        let mut answer: AddressHistory = self.pool.get(&path).await.answer();
        answer.entries.retain(|e| self.chains.contains(&e.chain_id));
        answer
    }

    /// What happened to the handle `node`.
    async fn handle_history(&self, node: B256) -> HandleHistory {
        let path = format!("/v1/history/node/{node}?limit=100");
        let mut answer: HandleHistory = self.pool.get(&path).await.answer();
        answer.entries.retain(|e| self.chains.contains(&e.chain_id));
        answer
    }

    /// The profile: what `claim` pays the holder now.
    async fn claimable(&self) -> AddressAmounts {
        self.amounts("claimable").await
    }

    /// The profile: what binding its handles elsewhere makes claimable.
    async fn awaiting(&self) -> AddressAmounts {
        self.amounts("awaiting").await
    }

    /// The profile: the holder's totals per chain, claimable and awaiting,
    /// in each chain's coin, then the referral shares inside each, as
    /// (chain, claimable, awaiting, referred claimable, referred awaiting).
    async fn totals(&self) -> Vec<(i64, U512, U512, U512, U512)> {
        let path = format!("/v1/escrow/totals/{}", self.holder);
        let answer: AddressTotals = self.pool.get(&path).await.answer();
        answer
            .chains
            .iter()
            .filter(|c| self.chains.contains(&c.chain_id))
            .flat_map(|c| {
                c.tokens.iter().map(|t| {
                    assert_eq!(t.token, NATIVE_COIN, "only the coin is named");
                    let referred =
                        t.referrals.as_ref().expect("the coin's referral part");
                    (
                        c.chain_id,
                        t.claimable.amount,
                        t.awaiting.amount,
                        referred.claimable.amount,
                        referred.awaiting.amount,
                    )
                })
            })
            .collect()
    }

    /// One of the profile's lists, kept to the journey's chains.
    async fn amounts(&self, list: &str) -> AddressAmounts {
        let path = format!("/v1/escrow/{list}/{}?limit=100", self.holder);
        let mut answer: AddressAmounts = self.pool.get(&path).await.answer();
        answer.amounts.retain(|a| self.chains.contains(&a.chain_id));
        answer
    }
}

#[tokio::test]
async fn indexes_the_splitters_referrals_and_reconciles_them() {
    let chain_id = CHAIN;
    let url = database_url();

    let pool = db::connect_and_migrate(&url).await.expect("database");
    let seeded = ChainStore::new(pool.clone(), SEEDED_CHAIN);
    seeded.forget().await;

    let mut chain = IndexedChain::start(&pool, chain_id).await;
    let &[_, alice, bob, carol, dave, erin, frank, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than seven accounts");
    };
    let (x, google) = (KnownPlatform::X, KnownPlatform::Google);
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let (alice_r, erin_r, nobody_r) = (
        Handle(x, "alice_a"),
        Handle(x, "erin_a"),
        Handle(x, "nobody_a"),
    );

    // Alice and Erin hold handles; Erin's wallet then refuses every payment.
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(erin, proof(erin_r, "555"), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.refuse_payments(erin).await;

    // Bob's share is forwarded to Alice; Carol's is held for @nobody_a, whom
    // nobody holds here; Alice referring herself and Dave referring Erin pay
    // the treasury the whole fee.
    let treasury_before = chain.libid.balance(TREASURY).await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_a"), "222"), alice_r, fee)
        .await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_a"), "333"), nobody_r, fee)
        .await;
    chain
        .libid
        .bind_referred(
            alice,
            proof(Handle(google, "alice.a@gmail.com"), "123456789012345678901"),
            alice_r,
            fee,
        )
        .await;
    chain
        .libid
        .bind_referred(dave, proof(Handle(x, "dave_a"), "444"), erin_r, fee)
        .await;

    // The owner doubles the price after the binds that paid the old one.
    let price = fee * U256::from(2u64);
    chain.libid.set_bind_fee(price).await;

    // Frank holds @nobody_a on another chain the store holds.
    seeded.bind("nobody_a", frank).await;

    chain
        .libid
        .contracts()
        .check_referrals(&chain.node.provider)
        .await
        .expect("the splitter pays through the escrow of the registry");
    chain.index(&pool).await;
    let libid = &chain.libid;

    let referrals = |holder: Address| {
        let pool = pool.clone();
        async move {
            pool.get_on::<AddressReferrals>(
                chain_id as i64,
                &format!("/v1/referrals/address/{holder}"),
            )
            .await
            .answer()
        }
    };
    let alices = referrals(alice).await;
    assert_eq!(
        alices.outcomes(),
        [
            (alice, Outcome::SelfReferral, None),
            (bob, Outcome::Paid, Some(Delivery::Forwarded)),
        ]
    );
    assert!(alices
        .referrals
        .iter()
        .all(|r| r.fee == fee && r.share == share()));
    assert_eq!(
        alices.referrals[0].binder_handle.as_deref(),
        Some("alice_a")
    );
    assert_eq!(
        referrals(erin).await.outcomes(),
        [(dave, Outcome::Refused, None)]
    );

    // Carol's share is Frank's, by the handle he holds elsewhere: in his
    // referrals as held, and awaiting him here, where the escrow holds it.
    let franks: AddressReferrals = pool
        .get(&format!("/v1/referrals/address/{frank}"))
        .await
        .answer();
    assert_eq!(
        franks.outcomes(),
        [(carol, Outcome::Paid, Some(Delivery::Held))]
    );
    let awaiting: AddressAmounts = pool
        .get(&format!("/v1/escrow/awaiting/{frank}"))
        .await
        .answer();
    let escrowed = libid.escrowed(nobody_r).await;
    assert_eq!(escrowed, share());
    let nobody_node = libid.node(nobody_r).await;
    assert_eq!(
        awaiting.slots(),
        [(chain_id as i64, nobody_node, escrowed, None)]
    );
    // The holder's handle names the platform the node alone does not.
    assert_eq!(awaiting.amounts[0].handle.platform, Some(x));
    let held: HandleAmounts = pool
        .get_on(chain_id as i64, &format!("/v1/escrow/node/{nobody_node}"))
        .await
        .answer();
    assert_eq!(held.amounts.slots(), awaiting.slots());

    // The money reconciles: the treasury took every fee less the two shares
    // the escrow took, and the splitter keeps nothing.
    let treasury = libid.balance(TREASURY).await - treasury_before;
    assert_eq!(
        treasury,
        fee * U256::from(4u64) - share() * U256::from(2u64)
    );
    assert_eq!(libid.balance(*libid.splitter.address()).await, U256::ZERO);

    // The status shows the price the splitter charges now, from its last
    // `FeeSet`.
    let status: Status = pool.get("/v1/status").await.answer();
    let indexed = status
        .chains
        .iter()
        .find(|c| c.chain_id == chain_id as i64)
        .expect("the indexed chain");
    assert_eq!(indexed.bind_fee, Some(price));
    assert_eq!(libid.splitter.fee().call().await.expect("fee()"), price);
}

/// A replaced splitter stays listed: a referral through it still counts,
/// one through the new splitter before its listed start does not, and the
/// bind fee is the new one's once the protocol is read past its start.
#[tokio::test]
async fn a_replaced_splitter_keeps_its_referrals_and_the_new_one_names_the_fee() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, REPLACED_CHAIN).await;
    let &[_, alice, bob, carol, dave, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_swap");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_swap"), "222"), alice_r, fee)
        .await;
    let old = *chain.libid.splitter.address();

    chain.libid.replace_splitter().await;
    let price = fee * U256::from(3u64);
    chain.libid.set_bind_fee(price).await;
    let early = chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_swap"), "333"), alice_r, price)
        .await;
    chain.libid.list_splitter_from(early + 1);
    chain
        .libid
        .bind_referred(dave, proof(Handle(x, "dave_swap"), "444"), alice_r, price)
        .await;
    let new = *chain.libid.splitter.address();
    assert_ne!(old, new);

    chain.index(&pool).await;
    let alices: AddressReferrals = pool
        .get_on(
            REPLACED_CHAIN as i64,
            &format!("/v1/referrals/address/{alice}"),
        )
        .await
        .answer();
    assert_eq!(
        alices.outcomes(),
        [
            (dave, Outcome::Paid, Some(Delivery::Forwarded)),
            (bob, Outcome::Paid, Some(Delivery::Forwarded)),
        ],
        "carol's referral came before the new splitter's listed start"
    );
    let status = |pool: PgPool| async move {
        let status: Status = pool.get("/v1/status").await.answer();
        let indexed = status
            .chains
            .into_iter()
            .find(|c| c.chain_id == REPLACED_CHAIN as i64)
            .expect("the indexed chain");
        (indexed.referral_splitter, indexed.bind_fee)
    };
    assert_eq!(status(pool.clone()).await, (Some(new), Some(price)));

    // Listed from a later block, the new splitter would hide dave's
    // referral on a replay while its log stays on chain: the start is
    // refused, and the rows stay.
    let head = chain.node.provider.get_block_number().await.expect("head");
    chain.libid.list_splitter_from(head + 100);
    let Err(refused) = chain
        .libid
        .contracts()
        .check_referrals(&chain.node.provider)
        .await
    else {
        panic!("a start past the head passed the startup check");
    };
    assert!(
        matches!(
            refused,
            chain::ReferralsRefused::NotStarted { splitter, from_block, head: at }
                if splitter == new && from_block == head + 100 && at == head
        ),
        "{refused}"
    );
    let mut lease = chain.store.acquire_writer().await.expect("writer lease");
    let Err(refused) = chain
        .store
        .prepare(&mut lease, &chain.libid.contracts())
        .await
    else {
        panic!("a list moving the new splitter's start started");
    };
    lease.release().await.expect("the lease releases");
    assert!(
        matches!(refused, PrepareError::MovedSplitter { address, .. } if address == new),
        "{refused}"
    );
    assert_eq!(status(pool.clone()).await, (Some(new), Some(price)));
    let alices: AddressReferrals = pool
        .get_on(
            REPLACED_CHAIN as i64,
            &format!("/v1/referrals/address/{alice}"),
        )
        .await
        .answer();
    assert_eq!(
        alices.outcomes(),
        [
            (dave, Outcome::Paid, Some(Delivery::Forwarded)),
            (bob, Outcome::Paid, Some(Delivery::Forwarded)),
        ],
        "the rows stay"
    );
}

/// A splitter added to the list of an indexed chain, with logs below its
/// cursor, keeps every row the chain holds and gains exactly its own: its
/// referrals pair with the escrow deposits it sent, and its fee is the bind
/// fee from then on.
#[tokio::test]
async fn an_added_splitter_keeps_the_rows_and_backfills_its_own_logs() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, ADDED_CHAIN).await;
    let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_add");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_add"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    let price = fee * U256::from(3u64);
    chain.libid.set_bind_fee(price).await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_add"), "333"), alice_r, price)
        .await;
    let new = *chain.libid.splitter.address();
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;

    let referrals = |pool: PgPool| async move {
        let alices: AddressReferrals = pool
            .get_on(
                ADDED_CHAIN as i64,
                &format!("/v1/referrals/address/{alice}"),
            )
            .await
            .answer();
        alices.outcomes()
    };
    let history = |pool: PgPool, of: Address| async move {
        let entries: AddressHistory = pool
            .get_on(
                ADDED_CHAIN as i64,
                &format!("/v1/history/address/{of}?limit=100"),
            )
            .await
            .answer();
        let keys: BTreeSet<(i64, i64)> = entries
            .entries
            .iter()
            .map(|entry| (entry.block_number, entry.log_index))
            .collect();
        assert_eq!(keys.len(), entries.entries.len(), "no entry twice");
        keys
    };
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "carol's referral is the unlisted splitter's"
    );
    let cursor = chain.store.cursor().await.expect("the cursor");
    let before = history(pool.clone(), carol).await;

    let mut lease = chain.store.acquire_writer().await.expect("writer lease");
    let writer = chain
        .store
        .prepare(&mut lease, &listed)
        .await
        .expect("a list adding a splitter starts");
    lease.release().await.expect("the lease releases");
    assert_eq!(
        chain.store.cursor().await.expect("the cursor"),
        cursor,
        "the chain is not replayed"
    );
    assert_eq!(
        writer
            .added_splitters()
            .iter()
            .map(|s| s.address)
            .collect::<Vec<_>>(),
        [new]
    );
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "the rows stay"
    );

    // A refused read is read again in place, and nothing commits until the
    // backfill does.
    let relay = Relay::start(chain.node.rpc()).await;
    relay.refuse(true);
    let latest = chain
        .node
        .provider
        .get_block_number()
        .await
        .expect("latest");
    let mut following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    // Two head reads refused, the backfill's or the poll's: the indexer
    // runs against the refusing endpoint and commits nothing.
    relay.called("eth_getBlockByNumber", 2).await;
    assert_eq!(chain.store.cursor().await.expect("the cursor"), cursor);
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "a backfill that did not finish lists nothing"
    );
    assert_eq!(history(pool.clone(), carol).await, before);
    relay.refuse(false);
    following.watch.cursor_at(latest).await;
    let listed_both = [
        (carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    tokio::time::timeout(PATIENCE, async {
        while referrals(pool.clone()).await != listed_both {
            following.watch.next().await;
        }
    })
    .await
    .expect("the backfill lists carol's referral in time");
    following.stop().await;
    assert_eq!(
        referrals(pool.clone()).await,
        listed_both,
        "the new splitter's referral pairs with its deposit"
    );
    let emitted: BTreeSet<(i64, i64)> = chain
        .node
        .provider
        .get_logs(&Filter::new().address(new).from_block(0))
        .await
        .expect("the new splitter's logs")
        .into_iter()
        .map(|log| {
            (
                log.block_number.expect("a mined log") as i64,
                log.log_index.expect("a mined log") as i64,
            )
        })
        .collect();
    let after = history(pool.clone(), carol).await;
    assert!(before.is_subset(&after), "every row stays");
    let gained: BTreeSet<(i64, i64)> = after.difference(&before).copied().collect();
    assert!(
        !gained.is_empty() && gained.is_subset(&emitted),
        "carol's history gains the new splitter's logs and nothing else: {gained:?} of {emitted:?}"
    );
    let status: Status = pool.get("/v1/status").await.answer();
    let indexed = status
        .chains
        .into_iter()
        .find(|c| c.chain_id == ADDED_CHAIN as i64)
        .expect("the indexed chain");
    assert_eq!(
        (indexed.referral_splitter, indexed.bind_fee),
        (Some(new), Some(price))
    );
}

/// A process that stops part way through an added splitter's backfill, its
/// first windows of logs read, commits none of them and replays nothing,
/// while the loop beside it follows the chain; the next start backfills from
/// the splitter's start again and lists each row once, and a start after
/// that backfills nothing.
#[tokio::test]
async fn a_backfill_stopped_part_way_runs_again_and_lists_each_row_once() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, RESUMED_CHAIN).await;
    let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_resume");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_resume"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_resume"), "333"), alice_r, fee)
        .await;
    // Blocks past the new splitter's last log, so its backfill reads several
    // windows of three blocks.
    chain
        .node
        .provider
        .anvil_mine(Some(12), None)
        .await
        .expect("mine");
    let new = *chain.libid.splitter.address();
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;
    let last = chain
        .store
        .cursor()
        .await
        .expect("the cursor")
        .expect("an indexed chain has a cursor");

    let referrals = |pool: PgPool| async move {
        let alices: AddressReferrals = pool
            .get_on(
                RESUMED_CHAIN as i64,
                &format!("/v1/referrals/address/{alice}"),
            )
            .await
            .answer();
        alices.outcomes()
    };
    let history = |pool: PgPool| async move {
        let entries: AddressHistory = pool
            .get_on(
                RESUMED_CHAIN as i64,
                &format!("/v1/history/address/{carol}?limit=100"),
            )
            .await
            .answer();
        let keys: BTreeSet<(i64, i64)> = entries
            .entries
            .iter()
            .map(|entry| (entry.block_number, entry.log_index))
            .collect();
        assert_eq!(keys.len(), entries.entries.len(), "no entry twice");
        keys
    };
    let before = history(pool.clone()).await;

    // The backfill's window holding the cursor is its last: held there, the
    // windows before it are read and nothing is committed. Refused, it waits
    // to read again, and the stop ends it. The loop follows the chain beside
    // the reads: they wait until it commits the block the start confirmed,
    // which it could otherwise commit before or after the hold.
    let relay = Relay::start(chain.node.rpc()).await;
    relay.slow_logs_of(Some((new, last)));
    let mut following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    tokio::time::timeout(PATIENCE, relay.slowed(new))
        .await
        .expect("the backfill waits on its first window");
    following.watch.cursor_at(last + 1).await;
    relay.hold_logs_of(last);
    relay.slow_logs_of(None);
    tokio::time::timeout(PATIENCE, relay.holding())
        .await
        .expect("the backfill reaches the held window");
    let backfill_reads = relay
        .logs_from(new)
        .into_iter()
        .filter(|&from| from <= last)
        .count();
    // The held window is counted with those before it.
    assert!(
        backfill_reads >= 2,
        "the backfill read a window before the held one"
    );
    relay.refuse(true);
    relay.release();
    following.stop().await;
    assert_eq!(
        chain.store.cursor().await.expect("the cursor"),
        Some(last + 1),
        "the held reads commit nothing and the chain is not replayed"
    );
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "a backfill stopped part way lists nothing"
    );
    assert_eq!(history(pool.clone()).await, before);

    // The splitter is listed in the poll after its reads end.
    let resumed = [
        (carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    let mut following = chain.follow(&pool, indexer::Finality::Count).await;
    tokio::time::timeout(PATIENCE, async {
        while referrals(pool.clone()).await != resumed {
            following.watch.next().await;
        }
    })
    .await
    .expect("the next start lists carol's referral");
    following.stop().await;
    let after = history(pool.clone()).await;
    assert!(before.is_subset(&after), "every row stays");
    assert!(
        after.len() > before.len(),
        "carol's history gains the new splitter's logs"
    );

    let mut lease = chain.store.acquire_writer().await.expect("writer lease");
    let writer = chain
        .store
        .prepare(&mut lease, &listed)
        .await
        .expect("the same list starts");
    lease.release().await.expect("the lease releases");
    assert!(
        writer.added_splitters().is_empty(),
        "a listed splitter is not backfilled again"
    );
    chain.index(&pool).await;
    assert_eq!(referrals(pool.clone()).await, resumed);
    assert_eq!(history(pool.clone()).await, after);
    let status: Status = pool.get("/v1/status").await.answer();
    let indexed = status
        .chains
        .into_iter()
        .find(|c| c.chain_id == RESUMED_CHAIN as i64)
        .expect("the indexed chain");
    assert_eq!(indexed.referral_splitter, Some(new));
}

/// The rows and rollups an added splitter's backfill leaves equal those a
/// clear and full replay with the same list leaves: every history, the
/// referrals, `/v1/stats` and `/v1/stats/days`. The new splitter's fee counts
/// as collected only once it is listed.
#[tokio::test]
async fn a_backfill_leaves_what_a_full_replay_of_the_same_list_leaves() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, REPLAYED_CHAIN).await;
    let on = REPLAYED_CHAIN as i64;
    let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_replay");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_replay"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    let price = fee * U256::from(3u64);
    chain.libid.set_bind_fee(price).await;
    chain
        .libid
        .bind_referred(
            carol,
            proof(Handle(x, "carol_replay"), "333"),
            alice_r,
            price,
        )
        .await;
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;

    // A router per read: each holds its own stats cache.
    let read = |pool: PgPool| async move {
        let api = AppState::new(Store::new(pool.clone())).router();
        let stats = api.stats().await.chain(on);
        let days: Vec<DayActivity> = api.days(Some(on)).await;
        let referrals: AddressReferrals = pool
            .get_on(on, &format!("/v1/referrals/address/{alice}"))
            .await
            .answer();
        let mut histories = Vec::new();
        for of in [alice, bob, carol] {
            let history: AddressHistory = pool
                .get_on(on, &format!("/v1/history/address/{of}?limit=100"))
                .await
                .answer();
            histories.push(history);
        }
        (stats, days, referrals, histories)
    };
    let (unlisted, ..) = read(pool.clone()).await;

    // The splitter is listed in the poll after its reads end.
    let mut following = chain.follow(&pool, indexer::Finality::Count).await;
    tokio::time::timeout(PATIENCE, async {
        while read(pool.clone()).await.2.referrals.len() < 2 {
            following.watch.next().await;
        }
    })
    .await
    .expect("the backfill lists carol's referral");
    following.stop().await;
    let backfilled = read(pool.clone()).await;
    let collected = |stats: &ChainStats| stats.total.fee_income.collected.count;
    assert_eq!(
        collected(&backfilled.0),
        collected(&unlisted) + 1,
        "carol's fee counts once the new splitter is listed"
    );

    chain.store.forget().await;
    chain.index(&pool).await;
    let replayed = read(pool.clone()).await;
    assert_eq!(backfilled.0, replayed.0, "/v1/stats");
    assert_eq!(backfilled.1, replayed.1, "/v1/stats/days");
    assert_eq!(backfilled.2, replayed.2, "the referrals");
    assert_eq!(backfilled.3, replayed.3, "the histories");
}

/// While an added splitter's past logs read slowly, the chain keeps
/// following new blocks and reporting: a bind after the start commits and
/// no window error is set. A read refused sets the window error and the
/// chain still follows. Once the logs come, the splitter's referral is
/// listed once beside them.
#[tokio::test]
async fn the_chain_follows_new_blocks_while_a_backfill_reads() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, SLOW_CHAIN).await;
    let on = SLOW_CHAIN as i64;
    let &[_, alice, bob, carol, dave, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_slow");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_slow"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_slow"), "333"), alice_r, fee)
        .await;
    let new = *chain.libid.splitter.address();
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;
    let start = chain
        .store
        .cursor()
        .await
        .expect("the cursor")
        .expect("an indexed chain has a cursor");

    let referrals = |pool: PgPool| async move {
        let alices: AddressReferrals = pool
            .get_on(on, &format!("/v1/referrals/address/{alice}"))
            .await
            .answer();
        alices.outcomes()
    };
    let relay = Relay::start(chain.node.rpc()).await;
    relay.slow_logs_of(Some((new, start)));
    let mut following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    relay.slowed(new).await;

    let bound = chain
        .libid
        .bind(
            dave,
            proof(Handle(x, "dave_slow"), "444"),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain
        .node
        .provider
        .anvil_mine(Some(1), None)
        .await
        .expect("mine");
    let row = following.watch.cursor_at(bound).await;
    assert_eq!(row.window_error, None, "a slow backfill is no window error");
    let status: Status = pool.get("/v1/status").await.answer();
    let reported = status
        .chains
        .into_iter()
        .find(|c| c.chain_id == on)
        .expect("the followed chain");
    assert!(
        reported.last_indexed_block >= Some(bound),
        "/v1/status reports the chain past the bind"
    );
    assert_eq!(reported.last_window_error, None);
    let daves: AddressHistory = pool
        .get_on(on, &format!("/v1/history/address/{dave}?limit=100"))
        .await
        .answer();
    assert!(
        !daves.entries.is_empty(),
        "dave's bind after the start is indexed"
    );
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "carol's referral waits for the backfill"
    );

    relay.refuse_logs_of(Some((new, start)));
    relay.slow_logs_of(None);
    following
        .watch
        .until(|row| row.window_error.is_some())
        .await;
    let provider = &chain.node.provider;
    provider.anvil_mine(Some(2), None).await.expect("mine");
    let head = provider.get_block_number().await.expect("the head");
    // One block of confirmation: the window through the block below the head.
    following.watch.cursor_at(head - 1).await;
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "a refused backfill lists nothing"
    );

    relay.refuse_logs_of(None);
    let listed_both = [
        (carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    tokio::time::timeout(PATIENCE, async {
        while referrals(pool.clone()).await != listed_both {
            following.watch.next().await;
        }
    })
    .await
    .expect("the backfill lists carol's referral in time");
    following.stop().await;
    let again: AddressHistory = pool
        .get_on(on, &format!("/v1/history/address/{dave}?limit=100"))
        .await
        .answer();
    assert_eq!(again, daves, "the backfill keeps what followed it");
}

/// A stop while an added splitter's backfill read waits ends the indexer
/// without waiting for the read, and lists nothing; the next start lists
/// the splitter's referral once.
#[tokio::test]
async fn a_stop_during_a_backfill_read_ends_it_and_the_next_start_lists_once() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, CANCELLED_CHAIN).await;
    let on = CANCELLED_CHAIN as i64;
    let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_stop");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_stop"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_stop"), "333"), alice_r, fee)
        .await;
    let new = *chain.libid.splitter.address();
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;
    let start = chain
        .store
        .cursor()
        .await
        .expect("the cursor")
        .expect("an indexed chain has a cursor");
    let referrals = |pool: PgPool| async move {
        let alices: AddressReferrals = pool
            .get_on(on, &format!("/v1/referrals/address/{alice}"))
            .await
            .answer();
        alices.outcomes()
    };

    let relay = Relay::start(chain.node.rpc()).await;
    relay.slow_logs_of(Some((new, start)));
    let following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    relay.slowed(new).await;
    tokio::time::timeout(PATIENCE, following.stop())
        .await
        .expect("the stop ends a waiting backfill read");
    assert_eq!(
        referrals(pool.clone()).await,
        [(bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "a stopped backfill lists nothing"
    );

    let resumed = [
        (carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    let mut following = chain.follow(&pool, indexer::Finality::Count).await;
    tokio::time::timeout(PATIENCE, async {
        while referrals(pool.clone()).await != resumed {
            following.watch.next().await;
        }
    })
    .await
    .expect("the next start lists carol's referral");
    following.stop().await;
}

/// On a chain indexed from a set start block, an added splitter's logs are
/// read from that start block, not from the splitter's own earlier start nor
/// from a deployment block cached below it.
#[tokio::test]
async fn an_added_splitter_is_read_from_the_set_start_block() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, STARTED_CHAIN).await;
    let &[_, alice, bob, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_start");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.replace_splitter().await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_start"), "222"), alice_r, fee)
        .await;
    let new = *chain.libid.splitter.address();
    let provider = &chain.node.provider;
    provider.anvil_mine(Some(1), None).await.expect("mine");
    let start = provider.get_block_number().await.expect("the head");
    provider.anvil_mine(Some(6), None).await.expect("mine");
    let listed = chain.libid.contracts();
    let (added, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    assert!(
        added.from_block < start,
        "the splitter starts before the chain"
    );
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain.start_block = Some(start);
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new.clone())
        .await;
    // As a former run without the start block left it.
    let mut lease = chain.store.acquire_writer().await.expect("writer lease");
    chain
        .store
        .prepare(&mut lease, &without_new)
        .await
        .expect("prepare")
        .set_deploy_block(added.from_block)
        .await
        .expect("the deployment block cached");
    lease.release().await.expect("the lease releases");
    let cursor = chain
        .store
        .cursor()
        .await
        .expect("the cursor")
        .expect("an indexed chain has a cursor");

    let relay = Relay::start(chain.node.rpc()).await;
    relay.slow_logs_of(Some((new, cursor)));
    let following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    relay.slowed(new).await;
    assert_eq!(
        relay.logs_from(new).into_iter().min(),
        Some(start),
        "the backfill's first read starts at the start block"
    );
    relay.slow_logs_of(None);
    following.stop().await;
}

/// A splitter is followed only beside the escrow it pays through, of the
/// registry the indexer follows.
#[tokio::test]
async fn a_splitter_of_other_contracts_or_without_an_escrow_is_refused() {
    let node = Node::spawn(CHAIN);
    let (provider, owner) = (&node.provider, node.accounts()[0]);
    let libid = Libid::deploy(provider, owner).await;
    let contracts = libid.contracts();
    let splitter = *libid.splitter.address();

    let without_escrow = Contracts {
        escrow: None,
        ..contracts.clone()
    };
    assert!(matches!(
        without_escrow.check_referrals(provider).await,
        Err(chain::ReferralsRefused::NoEscrow { splitter: s }) if s == splitter
    ));

    let other_escrow = provider.deploy_escrow(owner, contracts.registry).await;
    let refused = Contracts {
        escrow: Some(other_escrow),
        ..contracts.clone()
    }
    .check_referrals(provider)
    .await;
    assert!(
        matches!(
            refused,
            Err(chain::ReferralsRefused::OtherContracts { escrow, .. })
                if Some(escrow) == contracts.escrow
        ),
        "{refused:?}"
    );

    let other_registry = provider.deploy_registry(owner).await;
    let refused = Contracts {
        registry: other_registry,
        ..contracts
    }
    .check_referrals(provider)
    .await;
    assert!(
        matches!(
            refused,
            Err(chain::ReferralsRefused::OtherContracts { registry, .. })
                if registry == contracts.registry
        ),
        "{refused:?}"
    );
}

/// A referrer's two pages across two chains. The referral history is
/// `/v1/referrals` and `/v1/history`; the profile is `/v1/escrow/claimable`
/// and `/v1/escrow/awaiting`. R holds `@referrer_r` on chain A. B1 binds on
/// chain B naming it, where nobody holds it, so the escrow holds R's share
/// there; B2 binds on chain A naming it, so the splitter forwards the share
/// to R. R then binds the handle on B and claims what it holds.
#[tokio::test]
async fn a_referral_across_two_chains_reads_on_both_pages() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut a = IndexedChain::start(&pool, CHAIN_A).await;
    let mut b = IndexedChain::start(&pool, CHAIN_B).await;
    // Accounts no other test here binds with, so their pages hold the
    // journey's rows and the leftovers of other binaries' chains alone.
    let &[r, b1, b2] = &a.node.accounts()[7..] else {
        panic!("anvil runs ten accounts");
    };
    let (on_a, on_b) = (CHAIN_A as i64, CHAIN_B as i64);
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let referrer = Handle(x, "referrer_r");
    let node = a.libid.node(referrer).await;
    assert_eq!(
        b.libid.node(referrer).await,
        node,
        "one node on every chain"
    );
    let pages = Pages {
        pool: &pool,
        holder: r,
        chains: [on_a, on_b],
    };

    // R holds @referrer_r on A; B knows the contracts and nothing else.
    a.libid
        .bind(r, proof(referrer, "777"), Disclose::Name, U256::ZERO)
        .await;
    a.index(&pool).await;
    b.index(&pool).await;

    // B1 binds on B naming it: nobody holds it there, so the escrow holds
    // R's share, awaiting R's bind on B.
    let bind = b
        .libid
        .referred(b1, proof(Handle(x, "binder_b1"), "801"), referrer, fee)
        .await;
    let bound_b1 = b.node.provider.mined(bind).await.transaction_hash;
    b.index(&pool).await;
    assert_eq!(b.libid.escrowed(referrer).await, share());
    assert_eq!(
        pages.referrals().await.on_chains(),
        [(on_b, b1, Outcome::Paid, Some(Delivery::Held))]
    );
    let awaiting = pages.awaiting().await;
    assert_eq!(awaiting.slots(), [(on_b, node, share(), None)]);
    // The share names the handle by the text A disclosed: B disclosed none.
    assert_eq!(
        awaiting.amounts[0].handle.handle.as_deref(),
        Some("referrer_r")
    );
    // No price source prices an anvil chain: the share answers raw units.
    assert_eq!(awaiting.priced_at, None);
    assert_eq!(awaiting.amounts[0].priced, TokenValue::default());
    assert_eq!(pages.claimable().await.slots(), []);
    assert_eq!(
        pages.totals().await,
        [(on_b, U512::ZERO, share().to(), U512::ZERO, share().to())],
        "the share awaits on B, a referral share"
    );
    // B1's `referred` entry is its own referral, and the splitter's deposit
    // on B links to the same one.
    let held_at = pages.referrals().await.logged_on(on_b);
    let named = || Some("referrer_r".to_owned());
    let b1s = Pages {
        holder: b1,
        ..pages
    };
    assert_eq!(
        b1s.history().await.entries.links(),
        [(on_b, held_at, b1, named())]
    );
    assert_eq!(
        pages.handle_history(node).await.entries.links(),
        [(on_b, held_at, b1, named())]
    );

    // B2 binds on A naming it: the splitter forwards the share to R.
    let before = a.libid.balance(r).await;
    let bind = a
        .libid
        .referred(b2, proof(Handle(x, "binder_b2"), "802"), referrer, fee)
        .await;
    let bound_b2 = a.node.provider.mined(bind).await.transaction_hash;
    a.index(&pool).await;
    assert_eq!(a.libid.balance(r).await - before, share());
    // Each referral names the transaction that bound, for an explorer link.
    assert_eq!(
        pages.referrals().await.transactions(),
        [(on_a, bound_b2), (on_b, bound_b1)]
    );
    assert_eq!(
        pages.referrals().await.on_chains(),
        [
            (on_a, b2, Outcome::Paid, Some(Delivery::Forwarded)),
            (on_b, b1, Outcome::Paid, Some(Delivery::Held)),
        ]
    );

    // R binds it on B: the held share is claimable there.
    b.libid
        .bind(r, proof(referrer, "777"), Disclose::Name, U256::ZERO)
        .await;
    b.index(&pool).await;
    assert_eq!(
        pages.claimable().await.slots(),
        [(on_b, node, share(), Some(r))]
    );
    assert_eq!(pages.awaiting().await.slots(), []);
    assert_eq!(
        pages.totals().await,
        [(on_b, share().to(), U512::ZERO, share().to(), U512::ZERO)],
        "the share is claimable on B, a referral share"
    );

    // R claims on B: the share reads claimed, nothing waits on either page,
    // and R's history shows the forward on A and the claim on B.
    b.libid.claim(r, referrer).await;
    b.index(&pool).await;
    assert_eq!(b.libid.escrowed(referrer).await, U256::ZERO);
    assert_eq!(
        pages.referrals().await.on_chains(),
        [
            (on_a, b2, Outcome::Paid, Some(Delivery::Forwarded)),
            (on_b, b1, Outcome::Paid, Some(Delivery::Claimed)),
        ]
    );
    assert_eq!(pages.claimable().await.slots(), []);
    assert_eq!(pages.awaiting().await.slots(), []);
    assert_eq!(pages.totals().await, [], "nothing is left to claim");
    let splitter = *a.libid.splitter.address();
    let paid: Vec<_> = pages
        .history()
        .await
        .entries
        .iter()
        .filter_map(|entry| match entry.event {
            HistoryEvent::Forwarded {
                sender,
                holder,
                amount,
                ..
            } => Some((entry.chain_id, sender, holder, amount)),
            HistoryEvent::Claimed {
                claimer,
                recipient,
                released,
                ..
            } => Some((entry.chain_id, claimer, recipient, released)),
            _ => None,
        })
        .collect();
    assert_eq!(
        paid,
        [(on_b, r, r, share()), (on_a, splitter, r, share())],
        "newest first: the claim on B, then the forward on A"
    );
    // The forward on A links to B2's referral; the claim, which settles any
    // number of shares, to none.
    let forwarded_at = pages.referrals().await.logged_on(on_a);
    assert_eq!(
        pages.history().await.entries.links(),
        [(on_a, forwarded_at, b2, named())]
    );
    assert_eq!(
        pages.handle_history(node).await.entries.links(),
        [
            (on_a, forwarded_at, b2, named()),
            (on_b, held_at, b1, named()),
        ]
    );
}

/// A wallet's deposit on one chain makes it a user there, while another
/// chain lists the same address as its referral splitter: only a splitter's
/// sends on its own chain are paid referrals. Reported by red-1.
#[tokio::test]
async fn a_splitter_on_one_chain_is_a_user_on_another() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let wallet_chain = IndexedChain::start(&pool, WALLET_CHAIN).await;
    let mut splitter_chain = IndexedChain::start(&pool, SPLITTER_CHAIN).await;
    let wallet = wallet_chain.node.accounts()[6];
    splitter_chain.libid.replace_splitter_at(wallet).await;
    splitter_chain.index(&pool).await;

    wallet_chain
        .libid
        .deposit(wallet, Handle(KnownPlatform::X, "cross_chain_wallet"), 25)
        .await;
    wallet_chain.index(&pool).await;

    let on = WALLET_CHAIN as i64;
    let api = AppState::new(Store::new(pool.clone())).router();
    assert_eq!(api.stats().await.chain(on).total.users, 1);
    let days: Vec<DayActivity> = api.days(Some(on)).await;
    assert_eq!(days.iter().map(|day| day.activity.users).sum::<i64>(), 1);
}

/// Binds through a `ReferralSplitterV2`: one naming alice and paying the
/// fee, one naming nobody, and one naming alice with the waived fee. alice
/// lists the paid and the waived bind with what each paid; the bind naming
/// nobody is listed under no node, the zero node it logs included.
#[tokio::test]
async fn a_v2_splitter_lists_paid_and_waived_binds_and_none_without_a_referrer() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, V2_CHAIN).await;
    let &[_, alice, bob, carol, dave, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let waived = U256::from(1u64);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_v2");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.replace_splitter_with_v2().await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_v2"), "222"), alice_r, fee)
        .await;
    chain
        .libid
        .bind_unreferred(carol, proof(Handle(x, "carol_v2"), "333"), fee)
        .await;
    chain
        .libid
        .bind_referred(dave, proof(Handle(x, "dave_v2"), "444"), alice_r, waived)
        .await;

    chain.index(&pool).await;
    let alices: AddressReferrals = pool
        .get_on(V2_CHAIN as i64, &format!("/v1/referrals/address/{alice}"))
        .await
        .answer();
    assert_eq!(
        alices.outcomes(),
        [
            (dave, Outcome::Waived, None),
            (bob, Outcome::Paid, Some(Delivery::Forwarded)),
        ]
    );
    assert_eq!(
        alices
            .referrals
            .iter()
            .map(|r| (r.paid, r.share))
            .collect::<Vec<_>>(),
        [(Some(waived), U256::ZERO), (Some(fee), share())]
    );
    let nobody: HandleReferrals = pool
        .get_on(
            V2_CHAIN as i64,
            &format!("/v1/referrals/node/{}", B256::ZERO),
        )
        .await
        .answer();
    assert_eq!(nobody.referrals, []);

    // Every fee to the listed splitter is collected, the waived one wei
    // included; only bob's share, the one the escrow took, is shared.
    let api = AppState::new(Store::new(pool.clone())).router();
    let income = api.stats().await.chain(V2_CHAIN as i64).total.fee_income;
    let sums = |sum: &FeeSum| (sum.count, sum.amount.amount);
    assert_eq!(
        [&income.collected, &income.forwarded, &income.escrowed].map(sums),
        [
            (3, U512::from(BIND_FEE * 2 + 1)),
            (1, U512::from(share())),
            (0, U512::ZERO),
        ]
    );
}

/// A `ReferralSplitterV2` bind that pays the waived fee and names nobody logs
/// `Waived` with the zero node; no node lists it, and the binder's history
/// shows it with no referral. Break: book every `Waived`, and the zero node
/// lists carol's bind.
#[tokio::test]
async fn a_waived_bind_naming_nobody_is_listed_under_no_node() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, WAIVED_CHAIN).await;
    let &[_, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than two accounts");
    };
    let x = KnownPlatform::X;
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    chain.libid.replace_splitter_with_v2().await;
    chain
        .libid
        .bind_unreferred(carol, proof(Handle(x, "carol_w"), "333"), U256::from(1u64))
        .await;
    chain.index(&pool).await;
    let nobody: HandleReferrals = pool
        .get_on(
            WAIVED_CHAIN as i64,
            &format!("/v1/referrals/node/{}", B256::ZERO),
        )
        .await
        .answer();
    assert_eq!(nobody.referrals, []);
    let carols: AddressHistory = pool
        .get_on(WAIVED_CHAIN as i64, &format!("/v1/history/address/{carol}"))
        .await
        .answer();
    let referred: Vec<_> = carols
        .entries
        .iter()
        .filter_map(|entry| match &entry.event {
            HistoryEvent::Referred {
                referrer_node,
                paid,
                outcome,
                ..
            } => Some((*referrer_node, *paid, *outcome, entry.referral.is_none())),
            _ => None,
        })
        .collect();
    assert_eq!(
        referred,
        [(B256::ZERO, Some(U256::from(1u64)), Outcome::Waived, true)]
    );
}

/// A full-fee bind naming a platform and the zero node pays its share into
/// the escrow under that node, so the node lists it as held.
#[tokio::test]
async fn a_paid_bind_naming_the_zero_node_is_held_under_it() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, ZERO_NODE_CHAIN).await;
    let &[_, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than two accounts");
    };
    let x = KnownPlatform::X;
    chain.libid.replace_splitter_with_v2().await;
    let proof = Proof {
        handle: Handle(x, "carol_z"),
        id: "333",
        observed_at: 1000,
    };
    chain
        .libid
        .bind_naming(carol, proof, (x, B256::ZERO), U256::from(BIND_FEE))
        .await;
    chain.index(&pool).await;
    let zero: HandleReferrals = pool
        .get_on(
            ZERO_NODE_CHAIN as i64,
            &format!("/v1/referrals/node/{}", B256::ZERO),
        )
        .await
        .answer();
    assert_eq!(
        zero.referrals
            .iter()
            .map(|r| (r.binder, r.outcome, r.delivery, r.share))
            .collect::<Vec<_>>(),
        [(carol, Outcome::Paid, Some(Delivery::Held), share())]
    );
}

/// An endpoint whose head is behind the cursor answers the blocks it lacks
/// with no logs: the added splitter's reads wait for it to catch up, showing
/// why, and then list its referral.
#[tokio::test]
async fn an_added_splitter_waits_for_an_endpoint_behind_the_cursor() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut chain = IndexedChain::start(&pool, LAGGING_CHAIN).await;
    let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let x = KnownPlatform::X;
    let fee = U256::from(BIND_FEE);
    let proof = |handle, id| Proof {
        handle,
        id,
        observed_at: 1000,
    };
    let alice_r = Handle(x, "alice_lag");
    chain
        .libid
        .bind(alice, proof(alice_r, "111"), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(bob, proof(Handle(x, "bob_lag"), "222"), alice_r, fee)
        .await;
    chain.libid.replace_splitter().await;
    chain
        .libid
        .bind_referred(carol, proof(Handle(x, "carol_lag"), "333"), alice_r, fee)
        .await;
    let provider = &chain.node.provider;
    let carols = provider.get_block_number().await.expect("carol's block");
    let listed = chain.libid.contracts();
    let (_, old) = listed
        .referral_splitters
        .all()
        .split_last()
        .expect("two splitters listed");
    let without_new = Contracts {
        referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
        ..listed.clone()
    };
    chain
        .index_listing(&pool, indexer::Finality::Count, without_new)
        .await;
    assert!(
        chain
            .store
            .cursor()
            .await
            .expect("the cursor")
            .is_some_and(|cursor| cursor >= carols),
        "carol's referral is behind the cursor"
    );
    let referrals = |pool: PgPool| async move {
        let alices: AddressReferrals = pool
            .get_on(
                LAGGING_CHAIN as i64,
                &format!("/v1/referrals/address/{alice}"),
            )
            .await
            .answer();
        alices.outcomes()
    };
    let bobs = [(bob, Outcome::Paid, Some(Delivery::Forwarded))];
    assert_eq!(referrals(pool.clone()).await, bobs);

    let relay = Relay::start(chain.node.rpc()).await;
    relay.lag(Some(carols - 1));
    let mut following = chain
        .follow_over(&pool, indexer::Finality::Count, relay.url())
        .await;
    let waiting = following
        .watch
        .until(|state| state.window_error.is_some())
        .await;
    assert!(
        waiting
            .window_error
            .is_some_and(|error| error.contains("behind the cursor")),
        "the wait shows why"
    );
    assert_eq!(
        referrals(pool.clone()).await,
        bobs,
        "nothing is listed from an endpoint behind the cursor"
    );

    relay.lag(None);
    let listed_both = [
        (carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    tokio::time::timeout(PATIENCE, async {
        while referrals(pool.clone()).await != listed_both {
            following.watch.next().await;
        }
    })
    .await
    .expect("carol's referral is listed once the endpoint catches up");
    following.stop().await;
}

/// A chain where alice referred bob through the first splitter and carol
/// through a second one, indexed with only the first listed and twelve
/// empty blocks past carol's bind: the second splitter's backfill reads
/// several windows.
struct AddedSplitter {
    chain: IndexedChain,
    pool: PgPool,
    alice: Address,
    bob: Address,
    carol: Address,
    /// The added splitter.
    new: Address,
    /// The first block the added splitter's logs are read from.
    from: u64,
    /// The block of carol's bind.
    carol_bound: u64,
    /// The cursor the backfill starts at.
    start: u64,
}

impl AddedSplitter {
    /// The chain `id`, indexed under `finality` without the added splitter.
    async fn index(id: u64, finality: indexer::Finality) -> Self {
        let pool = db::connect_and_migrate(&database_url())
            .await
            .expect("database");
        let mut chain = IndexedChain::start(&pool, id).await;
        let &[_, alice, bob, carol, ..] = chain.node.accounts() else {
            panic!("anvil has fewer than four accounts");
        };
        let alice_r = Handle(KnownPlatform::X, "alice_added");
        chain
            .libid
            .bind(
                alice,
                added_proof(alice_r, "111"),
                Disclose::Name,
                U256::ZERO,
            )
            .await;
        chain
            .libid
            .bind_referred(
                bob,
                added_proof(Handle(KnownPlatform::X, "bob_added"), "222"),
                alice_r,
                U256::from(BIND_FEE),
            )
            .await;
        chain.libid.replace_splitter().await;
        let carol_bound = chain
            .libid
            .bind_referred(
                carol,
                added_proof(Handle(KnownPlatform::X, "carol_added"), "333"),
                alice_r,
                U256::from(BIND_FEE),
            )
            .await;
        chain
            .node
            .provider
            .anvil_mine(Some(12), None)
            .await
            .expect("mine");
        let listed = chain.libid.contracts();
        let (added, old) = listed
            .referral_splitters
            .all()
            .split_last()
            .expect("two splitters listed");
        let without_new = Contracts {
            referral_splitters: Splitters::try_from(old.to_vec()).expect("a list"),
            ..listed.clone()
        };
        chain.index_listing(&pool, finality, without_new).await;
        let start = chain
            .store
            .cursor()
            .await
            .expect("the cursor")
            .expect("an indexed chain has a cursor");
        Self {
            new: added.address,
            from: added.from_block,
            chain,
            pool,
            alice,
            bob,
            carol,
            carol_bound,
            start,
        }
    }

    /// The first block of the first backfill window starting at or above
    /// `block`, the indexer reading three blocks a window.
    fn window_from(&self, block: u64) -> u64 {
        self.from + block.saturating_sub(self.from).div_ceil(3) * 3
    }

    /// Alice's referrals as the API lists them, newest first.
    async fn referrals(&self) -> Vec<(Address, Outcome, Option<Delivery>)> {
        let alices: AddressReferrals = self
            .pool
            .get_on(
                self.chain.store.chain_id(),
                &format!("/v1/referrals/address/{}", self.alice),
            )
            .await
            .answer();
        alices.outcomes()
    }

    /// Wait until alice's referrals are `listed`; with `cleanly`, no
    /// window error may show on the way.
    async fn until_listed(
        &self,
        following: &mut Following,
        listed: &[(Address, Outcome, Option<Delivery>)],
        cleanly: bool,
    ) {
        tokio::time::timeout(PATIENCE, async {
            while self.referrals().await != listed {
                let state = following.watch.next().await;
                if cleanly {
                    assert_eq!(state.window_error, None, "the backfill lists at once");
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("alice's referrals become {listed:?}"));
    }
}

/// A proof of `handle` for the account behind platform id `id`.
fn added_proof(handle: Handle, id: &'static str) -> Proof {
    Proof {
        handle,
        id,
        observed_at: 1000,
    }
}

/// A session that ends while an added splitter's backfill reads, as a
/// refused poll read ends it, leaves the windows it read: the next session
/// reads on from the window it stopped at, and lists the referral once.
#[tokio::test]
async fn a_session_ended_during_a_backfill_resumes_its_reads() {
    let added = AddedSplitter::index(ENDED_CHAIN, indexer::Finality::Count).await;
    let held = added.window_from(added.carol_bound + 1);
    assert!(held < added.start, "the backfill reads past carol's window");
    let relay = Relay::start(added.chain.node.rpc()).await;
    relay.slow_once_within(added.new, held..=added.start);
    let mut following = added
        .chain
        .follow_over(&added.pool, indexer::Finality::Count, relay.url())
        .await;
    relay.slowed(added.new).await;

    relay.refuse(true);
    following
        .watch
        .until(|row| row.window_error.is_some())
        .await;
    relay.refuse(false);
    relay.release_slow_once();
    let listed = [
        (added.carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (added.bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    added.until_listed(&mut following, &listed, false).await;
    following.stop().await;

    let read = relay.logs_from(added.new);
    let before: Vec<u64> = read.iter().copied().filter(|from| *from < held).collect();
    let windows: BTreeSet<u64> = before.iter().copied().collect();
    assert_eq!(
        before.len(),
        windows.len(),
        "no window before the held one is read twice: {read:?}"
    );
    assert!(windows.contains(&added.from), "{read:?}");
}

/// A reorg below the cursor an added splitter's backfill started at, read
/// while the backfill waits and indexed past that cursor again, lists the
/// new fork's referral and not the replaced one's, at once: a log of the
/// replaced blocks kept would fail the commit, end the session and read
/// every window again.
#[tokio::test]
async fn a_reorg_below_a_held_backfill_lists_the_new_fork_s_referral() {
    let reversible = indexer::Finality::Finalized;
    let mut added = AddedSplitter::index(REORGED_CHAIN, reversible).await;
    let erin = added.chain.node.accounts()[5];
    let held = added.window_from(added.carol_bound + 4);
    assert!(held < added.start, "the backfill reads past carol's window");
    let relay = Relay::start(added.chain.node.rpc()).await;
    relay.slow_once_within(added.new, held..=added.start);
    let mut following = added
        .chain
        .follow_over(&added.pool, reversible, relay.url())
        .await;
    relay.slowed(added.new).await;

    let provider = &added.chain.node.provider;
    let head = provider.get_block_number().await.expect("the head");
    provider
        .anvil_rollback(Some(head - added.carol_bound + 1))
        .await
        .expect("the rollback");
    provider
        .anvil_drop_all_transactions()
        .await
        .expect("carol's bind dropped");
    let erin_bound = added
        .chain
        .libid
        .bind_referred(
            erin,
            added_proof(Handle(KnownPlatform::X, "erin_added"), "555"),
            Handle(KnownPlatform::X, "alice_added"),
            U256::from(BIND_FEE),
        )
        .await;
    assert!(
        erin_bound < held,
        "erin's bind lies in a window read before"
    );
    provider
        .anvil_mine(Some(head - erin_bound + 3), None)
        .await
        .expect("a longer chain");
    let head = provider.get_block_number().await.expect("the head");
    following.watch.cursor_at(head - 1).await;
    relay.release_slow_once();

    let listed = [
        (erin, Outcome::Paid, Some(Delivery::Forwarded)),
        (added.bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    added.until_listed(&mut following, &listed, true).await;
    following.stop().await;
}

/// An endpoint answering an added splitter's past logs outside the window
/// read fails each read, which is read again, and lists nothing until it
/// answers right.
#[tokio::test]
async fn a_backfill_read_answered_outside_its_window_is_read_again() {
    let added = AddedSplitter::index(MISPLACED_CHAIN, indexer::Finality::Count).await;
    let relay = Relay::start(added.chain.node.rpc()).await;
    relay.misplace_logs_of(Some((added.new, added.start)));
    let mut following = added
        .chain
        .follow_over(&added.pool, indexer::Finality::Count, relay.url())
        .await;
    following
        .watch
        .until(|row| {
            row.window_error
                .as_deref()
                .is_some_and(|error| error.contains("outside the window"))
        })
        .await;
    assert_eq!(
        added.referrals().await,
        [(added.bob, Outcome::Paid, Some(Delivery::Forwarded))],
        "a misplaced read lists nothing"
    );

    relay.misplace_logs_of(None);
    let listed = [
        (added.carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (added.bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    added.until_listed(&mut following, &listed, false).await;
    following.stop().await;
}

/// An endpoint behind the cursor shows its lag while an added splitter's
/// backfill waits for it, and no longer once it holds the cursor, while the
/// backfill reads.
#[tokio::test]
async fn an_endpoint_that_catches_up_clears_the_backfill_s_lag_error() {
    let added = AddedSplitter::index(CAUGHT_UP_CHAIN, indexer::Finality::Count).await;
    let relay = Relay::start(added.chain.node.rpc()).await;
    relay.lag(Some(added.carol_bound - 1));
    relay.slow_once_within(added.new, added.from..=added.start);
    let mut following = added
        .chain
        .follow_over(&added.pool, indexer::Finality::Count, relay.url())
        .await;
    following
        .watch
        .until(|row| {
            row.window_error
                .as_deref()
                .is_some_and(|error| error.contains("behind the cursor"))
        })
        .await;

    relay.lag(None);
    relay.slowed(added.new).await;
    following
        .watch
        .until(|row| row.window_error.is_none())
        .await;
    relay.release_slow_once();
    let listed = [
        (added.carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (added.bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    added.until_listed(&mut following, &listed, true).await;
    following.stop().await;
}

/// A session that ends after an added splitter's backfill read every window
/// leaves it to the next one, which lists it at its first poll: an endpoint
/// behind the cursor after that shows no error, as the backfill waits on
/// nothing more.
#[tokio::test]
async fn a_resumed_backfill_listed_shows_no_later_lag() {
    let added = AddedSplitter::index(LISTED_CHAIN, indexer::Finality::Count).await;
    let gap = added.start + 1;
    let relay = Relay::start(added.chain.node.rpc()).await;
    relay.slow_logs_of(Some((added.new, added.start)));
    let mut following = added
        .chain
        .follow_over(&added.pool, indexer::Finality::Count, relay.url())
        .await;
    following.watch.cursor_at(gap).await;
    relay.hold_logs_of(gap);
    relay.slow_logs_of(None);
    tokio::time::timeout(PATIENCE, relay.holding())
        .await
        .expect("the listing reads the blocks past the backfill's cursor");

    relay.refuse(true);
    relay.release();
    following
        .watch
        .until(|row| {
            row.window_error
                .as_deref()
                .is_some_and(|error| error.contains("eth_getBlockByNumber"))
        })
        .await;
    relay.lag_after_logs_of(added.new, gap..=gap, added.start - 1);
    relay.refuse(false);
    let listed = [
        (added.carol, Outcome::Paid, Some(Delivery::Forwarded)),
        (added.bob, Outcome::Paid, Some(Delivery::Forwarded)),
    ];
    added.until_listed(&mut following, &listed, false).await;
    // Three polls end before a fourth reads the head; a lag shown by any
    // stays shown.
    tokio::time::timeout(PATIENCE, relay.latest_pinned(4))
        .await
        .expect("the polls after the listing read the head");
    let row = added.chain.store.state().await.expect("the chain's row");
    assert_eq!(row.window_error, None, "the listed backfill shows no lag");
    following.stop().await;
}
