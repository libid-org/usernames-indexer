//! The campaign read against a real chain: anvil runs the registry, the
//! escrow and the referral splitter, the indexer's own loop indexes them,
//! and the read answers who an identifier reaches and what a set of wallets
//! did in a period, each act credited to the one wallet its event names.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use alloy::primitives::{
    Address,
    U256,
};
use sqlx::PgPool;
use usernames_core::{
    chain::NATIVE_COIN,
    db::{
        self,
        campaign::{
            ChainActivity,
            Identifier,
            Payments,
            Period,
            Tally,
            TokenAmount,
        },
        Store,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Disclose,
        Handle,
        Proof,
        BIND_FEE,
        SHARE_BPS,
    },
    IdNode,
    IndexedChain,
};

/// The chains of this file's tests, apart from every other suite's.
const WORKED: u64 = 43201;
const SELF_PAY: u64 = 43202;
const REFUNDED: u64 = 43203;
const REBOUND: u64 = 43204;
const REFERRER_MOVES: u64 = 43205;
const THREE_WAYS: u64 = 43206;

/// The splitter's share of [`BIND_FEE`].
fn share() -> u64 {
    BIND_FEE * u64::from(SHARE_BPS) / 10_000
}

/// What a proof reports for `handle` under user id `id`, read at `observed_at`.
fn proof(handle: Handle, id: &'static str, observed_at: u64) -> Proof {
    Proof {
        handle,
        id,
        observed_at,
    }
}

/// Payments in the chain's coin: `count` of them moving `amount`, with
/// `counterparties` wallets on the other side.
fn coin(count: i64, amount: u64, counterparties: i64) -> Payments {
    Payments {
        tokens: vec![TokenAmount {
            token: NATIVE_COIN,
            count,
            amount: amount.to_string(),
        }],
        counterparties,
    }
}

/// The campaign read over one test's chain: other suites' anvils run the same
/// accounts on chains of their own, so answers keep this chain alone.
struct Campaign {
    store: Store,
    chain: IndexedChain,
}

impl Campaign {
    /// Anvil on `id` with the contracts, and the read over the store.
    async fn open(id: u64) -> (Self, PgPool) {
        let pool = db::connect_and_migrate(&database_url())
            .await
            .expect("database");
        let chain = IndexedChain::start(&pool, id).await;
        let store = Store::new(pool.clone());
        (Self { store, chain }, pool)
    }

    fn chain_id(&self) -> i64 {
        self.chain.store.chain_id()
    }

    /// What each entry did in `[from, to)` on this chain, nothing where it
    /// did nothing.
    async fn activity(
        &self,
        entries: &[Vec<Address>],
        from: u64,
        to: u64,
    ) -> Vec<ChainActivity> {
        let period = Period::new(from, to).expect("a period");
        self.store
            .activity(entries, period, &[])
            .await
            .expect("the activity")
            .into_iter()
            .map(|activity| {
                activity
                    .chains
                    .into_iter()
                    .find(|chain| chain.chain_id == self.chain_id())
                    .unwrap_or(ChainActivity {
                        chain_id: self.chain_id(),
                        ..ChainActivity::default()
                    })
            })
            .collect()
    }

    /// Everything this chain did so far, and up to an hour on.
    async fn so_far(&self, entries: &[Vec<Address>]) -> Vec<ChainActivity> {
        let to = self.chain.now().await + 3600;
        self.activity(entries, 0, to).await
    }
}

/// The plan's worked example: a forward and a claim received, a forward sent,
/// two links and a referral share, each once, and a payment between two
/// wallets of one entry counted nowhere.
#[tokio::test]
async fn the_worked_example_counts_each_act_once() {
    let (mut campaign, pool) = Campaign::open(WORKED).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, q, v, w2, z, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than seven accounts");
    };
    let (hx, hg, hz) = (
        Handle(KnownPlatform::X, "worked_w"),
        Handle(KnownPlatform::Google, "worked.w@gmail.com"),
        Handle(KnownPlatform::X, "worked_z"),
    );

    // Q pays W's Google handle before W binds it; it waits for the claim.
    chain.libid.deposit(q, hg, 20).await;
    chain
        .libid
        .bind(w, proof(hx, "7001", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(z, proof(hz, "7002", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.deposit(p, hx, 100).await;
    chain
        .libid
        .bind(
            w,
            proof(hg, "100000000000000000701", 1000),
            Disclose::Text,
            U256::ZERO,
        )
        .await;
    chain.libid.claim(w, hg).await;
    chain.libid.deposit(w, hz, 30).await;
    chain
        .libid
        .bind_referred(
            v,
            proof(Handle(KnownPlatform::X, "worked_v"), "7003", 1000),
            hx,
            U256::from(BIND_FEE),
        )
        .await;
    chain.libid.deposit(w2, hx, 5).await;
    chain.index(&pool).await;

    let reached = campaign
        .store
        .reach(&[
            Identifier::HandleNode(chain.libid.node(hg).await),
            Identifier::IdNode(KnownPlatform::X.id_node("7001")),
        ])
        .await
        .expect("reach");
    assert_eq!(reached, vec![vec![w], vec![w]]);

    let splitter = chain
        .libid
        .contracts()
        .referral_splitter
        .expect("the fixture deploys a splitter");
    let [alone, second, both, binder, splitting] = campaign
        .so_far(&[vec![w], vec![w2], vec![w, w2], vec![v], vec![splitter]])
        .await
        .try_into()
        .expect("five entries");
    let referral = Tally {
        count: 1,
        amount: share().to_string(),
    };
    assert_eq!(
        alone,
        ChainActivity {
            chain_id: campaign.chain_id(),
            sent: coin(1, 30, 1),
            // P's forward, Q's claimed deposit and W2's forward; the
            // splitter's forward of the share is the referral below.
            received: coin(3, 125, 3),
            links: 2,
            referrals: referral.clone(),
            published: 1,
            ..ChainActivity::default()
        }
    );
    assert_eq!(
        second,
        ChainActivity {
            chain_id: campaign.chain_id(),
            sent: coin(1, 5, 1),
            ..ChainActivity::default()
        }
    );
    assert_eq!(
        both,
        ChainActivity {
            chain_id: campaign.chain_id(),
            sent: coin(1, 30, 1),
            received: coin(2, 120, 2),
            links: 2,
            referrals: referral,
            published: 1,
            ..ChainActivity::default()
        }
    );
    assert_eq!(
        binder,
        ChainActivity {
            chain_id: campaign.chain_id(),
            links: 1,
            bind_fees: Tally {
                count: 1,
                amount: BIND_FEE.to_string(),
            },
            ..ChainActivity::default()
        }
    );
    // The splitter's forward is the referral, never a send, and the fees
    // it received are no fees it paid.
    assert_eq!(splitting.sent, Payments::default());
    assert_eq!(splitting.bind_fees, Tally::default());
}

/// A wallet paying a handle it binds later, then claiming it, sends and
/// receives nothing; the escrow refuses a holder paying a handle it holds.
#[tokio::test]
async fn a_self_payment_counts_nowhere() {
    let (mut campaign, pool) = Campaign::open(SELF_PAY).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let hx = Handle(KnownPlatform::X, "self_w");
    chain.libid.deposit(w, hx, 40).await;
    chain.libid.deposit(p, hx, 9).await;
    chain
        .libid
        .bind(w, proof(hx, "7101", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w, hx).await;
    chain.index(&pool).await;

    let [holder] = campaign
        .so_far(&[vec![w]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(holder.sent, Payments::default());
    assert_eq!(holder.received, coin(1, 9, 1));
}

/// A wallet that deposits, refunds, deposits again and is claimed sent the
/// one deposit the claim delivered, at the claim.
#[tokio::test]
async fn a_claim_delivers_what_the_sender_still_had_booked() {
    let (mut campaign, pool) = Campaign::open(REFUNDED).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, p2, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let hn = Handle(KnownPlatform::X, "refunded_w");
    chain.libid.deposit(p, hn, 10).await;
    chain.libid.deposit(p2, hn, 5).await;
    chain.libid.pass_refund_grace().await;
    chain.libid.refund(p, hn).await;
    chain.libid.deposit(p, hn, 7).await;
    let before_claim = chain.now().await + 1;
    chain.wait(100).await;
    chain
        .libid
        .bind(w, proof(hn, "7201", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w, hn).await;
    chain.index(&pool).await;

    let [payer, holder] = campaign
        .so_far(&[vec![p], vec![w]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(payer.sent, coin(1, 7, 1));
    assert_eq!(
        payer.refunds,
        vec![TokenAmount {
            token: NATIVE_COIN,
            count: 1,
            amount: "10".to_string(),
        }]
    );
    assert_eq!(holder.received, coin(2, 12, 2));

    // Before the claim, nothing was delivered.
    let [payer] = campaign
        .activity(&[vec![p]], 0, before_claim)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(payer.sent, Payments::default());
}

/// A username taken by another account keeps what it received before with
/// the old holder; the new holder gets only what came after.
#[tokio::test]
async fn a_rebound_username_keeps_its_receipts_with_the_old_holder() {
    let (mut campaign, pool) = Campaign::open(REBOUND).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, v, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let hx = Handle(KnownPlatform::X, "rebound_x");
    chain
        .libid
        .bind(w, proof(hx, "7301", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.deposit(p, hx, 100).await;
    chain
        .libid
        .bind(v, proof(hx, "7302", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.deposit(p, hx, 300).await;
    chain.index(&pool).await;

    let reached = campaign
        .store
        .reach(&[
            Identifier::HandleNode(chain.libid.node(hx).await),
            Identifier::IdNode(KnownPlatform::X.id_node("7301")),
        ])
        .await
        .expect("reach");
    assert_eq!(reached, vec![vec![v], vec![w]]);

    let [old, new] = campaign
        .so_far(&[vec![w], vec![v]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(old.received, coin(1, 100, 1));
    assert_eq!(new.received, coin(1, 300, 1));
}

/// A referral stays with the wallet that held the referrer node at the bind,
/// though another holds it by the time the period is read.
#[tokio::test]
async fn a_referral_stays_with_the_holder_at_the_bind() {
    let (mut campaign, pool) = Campaign::open(REFERRER_MOVES).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, u, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let hr = Handle(KnownPlatform::X, "moves_r");
    chain
        .libid
        .bind(w, proof(hr, "7401", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind_referred(
            v,
            proof(Handle(KnownPlatform::X, "moves_v"), "7402", 1000),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    // W referring itself pays the treasury, and is no referral.
    chain
        .libid
        .bind_referred(
            w,
            proof(
                Handle(KnownPlatform::Google, "moves.w@gmail.com"),
                "100000000000000000741",
                1000,
            ),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    let to = chain.now().await + 1;
    chain.wait(100).await;
    chain
        .libid
        .bind(u, proof(hr, "7403", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.index(&pool).await;

    let referral = Tally {
        count: 1,
        amount: share().to_string(),
    };
    let end = chain.now().await + 3600;
    for to in [to, end] {
        let [referrer, later] = campaign
            .activity(&[vec![w], vec![u]], 0, to)
            .await
            .try_into()
            .expect("two entries");
        assert_eq!(referrer.referrals, referral);
        assert_eq!(later.referrals, Tally::default());
    }
    // A period that starts after the referral holds none.
    let [referrer] = campaign
        .activity(&[vec![w]], to, end)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(referrer.referrals, Tally::default());
}

/// One wallet reached by its X id, its email and itself is one wallet, and
/// a wallet named twice in an entry counts its acts once.
#[tokio::test]
async fn one_wallet_reached_three_ways_counts_once() {
    let (mut campaign, pool) = Campaign::open(THREE_WAYS).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let (hx, hg) = (
        Handle(KnownPlatform::X, "three_w"),
        Handle(KnownPlatform::Google, "three.w@gmail.com"),
    );
    chain
        .libid
        .bind(w, proof(hx, "7501", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(
            w,
            proof(hg, "100000000000000000751", 1000),
            Disclose::Text,
            U256::ZERO,
        )
        .await;
    chain.libid.deposit(p, hg, 50).await;
    // The X account renames: the same id binds a new username, and the old
    // node is retired.
    chain
        .libid
        .bind(
            w,
            proof(Handle(KnownPlatform::X, "three_w2"), "7501", 2000),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain.index(&pool).await;

    let retired = chain.libid.node(hx).await;
    let reached = campaign
        .store
        .reach(&[
            Identifier::HandleNode(retired),
            Identifier::Wallet(w),
            Identifier::IdNode(KnownPlatform::X.id_node("7501")),
            Identifier::HandleNode(chain.libid.node(hg).await),
            Identifier::IdNode(KnownPlatform::X.id_node("7599")),
            Identifier::Wallet(Address::repeat_byte(0x7a)),
        ])
        .await
        .expect("reach");
    assert_eq!(
        reached,
        vec![vec![], vec![w], vec![w], vec![w], vec![], vec![]]
    );

    let [once, twice] = campaign
        .so_far(&[vec![w], vec![w, w]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(once.received, coin(1, 50, 1));
    // Two identities, one of them bound twice.
    assert_eq!(once.links, 2);
    assert_eq!(twice, once);
}
