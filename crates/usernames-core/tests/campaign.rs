//! The campaign read against a real chain: anvil runs the registry, the
//! escrow and the referral splitter, the indexer's own loop indexes them,
//! and the read answers who an identifier reaches and what a set of wallets
//! did in a period, each act credited to the one wallet its event names.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::time::Duration;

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
            Activity,
            ActivityError,
            ChainActivity,
            Identifier,
            Payments,
            Period,
            Tally,
            TokenAmount,
            TokenId,
        },
        stats::Deadline,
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
        FEE_RECEIVER,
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
const HELD_SHARE: u64 = 43207;
const ACROSS_A: u64 = 43208;
const ACROSS_B: u64 = 43209;
const COUNTERPARTIES: u64 = 43210;
const EDGES: u64 = 43211;

/// The X accounts [`Campaign::identify`] gives payers, one per payer.
const PAYERS: [(&str, &str); 3] = [
    ("payer_a", "7901"),
    ("payer_b", "7902"),
    ("payer_c", "7903"),
];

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
fn coin(count: i64, amount: u64, counterparties: i64) -> Paid {
    Paid {
        payments: Payments {
            count,
            amounts: vec![TokenAmount {
                token: NATIVE_COIN,
                amount: amount.to_string(),
            }],
        },
        counterparties,
    }
}

/// Payments one way: on the test's chain, and the distinct wallets on the
/// other side over every chain.
#[derive(Debug, Default, PartialEq, Eq)]
struct Paid {
    payments: Payments,
    counterparties: i64,
}

/// What one entry did, as the test's chain alone shows it: each test runs
/// on accounts no other chain uses, so the counterparties over every chain
/// are this chain's.
#[derive(Debug, Default, PartialEq, Eq)]
struct Seen {
    sent: Paid,
    received: Paid,
    links: i64,
    referrals: Tally,
    published: i64,
}

impl Seen {
    /// `activity` on `chain_id`, zeros where it did nothing there.
    fn of(activity: Activity, chain_id: i64) -> Self {
        let chain = activity
            .chains
            .into_iter()
            .find(|chain| chain.chain_id == chain_id)
            .unwrap_or_default();
        Self {
            sent: Paid {
                payments: chain.sent,
                counterparties: activity.sent_counterparties,
            },
            received: Paid {
                payments: chain.received,
                counterparties: activity.received_counterparties,
            },
            links: chain.links,
            referrals: chain.referrals,
            published: chain.published,
        }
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
        // Accounts of this chain alone: whether a sender held an identity
        // reads its history on every chain.
        let chain = IndexedChain::start_seeded(&pool, id, id).await;
        let store = Store::new(pool.clone());
        (Self { store, chain }, pool)
    }

    /// Binds an X account to each payer, so its payments count: a payment
    /// from a wallet that held no identity adds to amounts alone.
    async fn identify(&mut self, payers: &[Address]) {
        for (&payer, (handle, id)) in payers.iter().zip(PAYERS) {
            self.chain
                .libid
                .bind(
                    payer,
                    proof(Handle(KnownPlatform::X, handle), id, 1000),
                    Disclose::Name,
                    U256::ZERO,
                )
                .await;
        }
        // Each payer holds its identity a second before what follows.
        self.chain.wait(1).await;
    }

    fn chain_id(&self) -> i64 {
        self.chain.store.chain_id()
    }

    /// What each entry did in `[from, to)` on this chain, nothing where it
    /// did nothing, with the amounts of the chain's coin.
    async fn activity(&self, entries: &[Vec<Address>], from: u64, to: u64) -> Vec<Seen> {
        let coin = TokenId {
            chain_id: self.chain_id(),
            token: NATIVE_COIN,
        };
        self.listing(entries, from, to, &[coin]).await
    }

    /// What each entry did in `[from, to)` on this chain, with the amounts
    /// of the `listed` tokens.
    async fn listing(
        &self,
        entries: &[Vec<Address>],
        from: u64,
        to: u64,
        listed: &[TokenId],
    ) -> Vec<Seen> {
        let period = Period::new(from, to).expect("a period");
        self.store
            .activity(entries, period, listed)
            .await
            .expect("the activity")
            .into_iter()
            .map(|activity| Seen::of(activity, self.chain_id()))
            .collect()
    }

    /// Everything this chain did so far, and up to an hour on.
    async fn so_far(&self, entries: &[Vec<Address>]) -> Vec<Seen> {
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

    // P and W2 hold identities; Q never binds, so its payment counts, but Q
    // is no counterparty.
    for (payer, handle, id) in [(p, "worked_p", "7004"), (w2, "worked_w2", "7005")] {
        chain
            .libid
            .bind(
                payer,
                proof(Handle(KnownPlatform::X, handle), id, 1000),
                Disclose::Name,
                U256::ZERO,
            )
            .await;
    }
    chain.wait(1).await;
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
        Seen {
            sent: coin(1, 30, 1),
            // P's forward, Q's claimed deposit and W2's forward; the
            // splitter's forward of the share is the referral below.
            received: coin(3, 125, 2),
            links: 2,
            referrals: referral.clone(),
            published: 1,
        }
    );
    assert_eq!(
        second,
        Seen {
            sent: coin(1, 5, 1),
            links: 1,
            published: 1,
            ..Seen::default()
        }
    );
    assert_eq!(
        both,
        Seen {
            sent: coin(1, 30, 1),
            // P's forward and Q's claimed deposit; Q is no counterparty.
            received: coin(2, 120, 1),
            links: 3,
            referrals: referral,
            published: 2,
        }
    );
    assert_eq!(
        binder,
        Seen {
            links: 1,
            ..Seen::default()
        }
    );
    // The splitter's forward is the referral, never a send.
    assert_eq!(splitting.sent, Paid::default());
}

/// A wallet paying a handle it binds later, then claiming it, sends and
/// receives nothing; the escrow refuses a holder paying a handle it holds.
#[tokio::test]
async fn a_self_payment_counts_nowhere() {
    let (mut campaign, pool) = Campaign::open(SELF_PAY).await;
    let &[_, w, p, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    campaign.identify(&[p]).await;
    let chain = &mut campaign.chain;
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
    assert_eq!(holder.sent, Paid::default());
    assert_eq!(holder.received, coin(1, 9, 1));
}

/// A wallet that deposits, refunds, deposits again and is claimed sent the
/// one deposit the claim delivered, at the claim.
#[tokio::test]
async fn a_claim_delivers_what_the_sender_still_had_booked() {
    let (mut campaign, pool) = Campaign::open(REFUNDED).await;
    let &[_, w, p, p2, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    campaign.identify(&[p, p2]).await;
    let chain = &mut campaign.chain;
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
    assert_eq!(holder.received, coin(2, 12, 2));

    // Before the claim, nothing was delivered.
    let [payer] = campaign
        .activity(&[vec![p]], 0, before_claim)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(payer.sent, Paid::default());
}

/// A username taken by another account keeps what it received before with
/// the old holder; the new holder gets only what came after.
#[tokio::test]
async fn a_rebound_username_keeps_its_receipts_with_the_old_holder() {
    let (mut campaign, pool) = Campaign::open(REBOUND).await;
    let &[_, w, p, v, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    campaign.identify(&[p]).await;
    let chain = &mut campaign.chain;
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

/// A share the escrow held for a referrer nobody holds counts once, for the
/// wallet that binds the referrer and claims it, at the claim.
#[tokio::test]
async fn a_held_share_counts_for_its_claimer_at_the_claim() {
    let (mut campaign, pool) = Campaign::open(HELD_SHARE).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let hr = Handle(KnownPlatform::X, "held_r");
    chain
        .libid
        .bind_referred(
            v,
            proof(Handle(KnownPlatform::X, "held_v"), "7601", 1000),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    chain.wait(100).await;
    chain
        .libid
        .bind(w, proof(hr, "7602", 2000), Disclose::Name, U256::ZERO)
        .await;
    let before_claim = chain.now().await + 1;
    chain.wait(100).await;
    chain.libid.claim(w, hr).await;
    chain.index(&pool).await;

    let [before] = campaign
        .activity(&[vec![w]], 0, before_claim)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(before.referrals, Tally::default());
    let [claimer] = campaign
        .so_far(&[vec![w]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        claimer.referrals,
        Tally {
            count: 1,
            amount: share().to_string(),
        }
    );
    // The share reached W through the splitter's deposit: a referral, not a
    // payment received.
    assert_eq!(claimer.received, Paid::default());
}

/// One identity bound on two chains is a link on each, and a name
/// published again on one chain after an unpublish is one published name
/// there.
#[tokio::test]
async fn one_identity_on_two_chains_is_a_link_on_each() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    // Both chains derive their accounts from one seed no other suite uses, so
    // both chains' rows hold this test's acts alone.
    let mut a = IndexedChain::start_seeded(&pool, ACROSS_A, ACROSS_A).await;
    let mut b = IndexedChain::start_seeded(&pool, ACROSS_B, ACROSS_A).await;
    let w = a.node.accounts()[1];
    assert_eq!(b.node.accounts()[1], w);
    let hx = Handle(KnownPlatform::X, "across_w");
    for chain in [&mut a, &mut b] {
        chain
            .libid
            .bind(w, proof(hx, "7701", 1000), Disclose::Name, U256::ZERO)
            .await;
    }
    a.libid.unpublish(w).await;
    a.libid
        .bind(w, proof(hx, "7701", 2000), Disclose::Name, U256::ZERO)
        .await;
    a.index(&pool).await;
    b.index(&pool).await;

    let to = a.now().await.max(b.now().await) + 3600;
    let [activity] = Store::new(pool)
        .activity(&[vec![w]], Period::new(0, to).expect("a period"), &[])
        .await
        .expect("the activity")
        .try_into()
        .expect("one entry");
    let per_chain: Vec<(i64, i64, i64)> = activity
        .chains
        .iter()
        .map(|chain| (chain.chain_id, chain.links, chain.published))
        .collect();
    assert_eq!(
        per_chain,
        [(ACROSS_A as i64, 1, 1), (ACROSS_B as i64, 1, 1)]
    );
}

/// Every payment counts, whatever its amount; a sender counts as a
/// counterparty only once it held an identity before paying.
#[tokio::test]
async fn only_identities_are_counterparties() {
    let (mut campaign, pool) = Campaign::open(COUNTERPARTIES).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, p, u1, u2, u3, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than seven accounts");
    };
    let (hw, hv, hu) = (
        Handle(KnownPlatform::X, "party_w"),
        Handle(KnownPlatform::X, "party_v"),
        Handle(KnownPlatform::Google, "party.v@gmail.com"),
    );
    chain
        .libid
        .bind(
            p,
            proof(Handle(KnownPlatform::X, "party_p"), "7803", 1000),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain.wait(1).await;
    chain
        .libid
        .bind(w, proof(hw, "7801", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(v, proof(hv, "7802", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.deposit(p, hw, 1).await;
    chain.libid.deposit(p, hv, 1).await;
    chain.libid.deposit(p, hw, 10).await;
    // One payment loops through wallets that never bound: U1 pays V's
    // unbound handle, V binds it and claims to U2, U2 pays it again.
    chain.libid.deposit(u1, hu, 10).await;
    chain
        .libid
        .bind(
            v,
            proof(hu, "100000000000000000780", 1000),
            Disclose::Text,
            U256::ZERO,
        )
        .await;
    chain.libid.claim_to(v, hu, u2).await;
    chain.libid.deposit(u2, hu, 10).await;
    // U3 pays W, then binds in the same second: it held no identity before
    // the payment.
    chain.stop_clock().await;
    chain.libid.deposit(u3, hw, 10).await;
    chain
        .libid
        .bind(
            u3,
            proof(Handle(KnownPlatform::X, "party_u3"), "7804", 1000),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain.start_clock().await;
    chain.index(&pool).await;

    let to = chain.now().await + 3600;
    let [payer, paid, looped] = campaign
        .activity(&[vec![p], vec![w], vec![v]], 0, to)
        .await
        .try_into()
        .expect("three entries");
    assert_eq!(payer.sent, coin(3, 12, 2));
    // P's two payments and U3's; U3 bound after paying.
    assert_eq!(paid.received, coin(3, 21, 1));
    // P's payment and the loop's two; neither loop sender is a
    // counterparty.
    assert_eq!(looped.received, coin(3, 21, 1));

    // The coin of another chain listed: every payment counts, and no amount
    // is reported.
    let elsewhere = TokenId {
        chain_id: campaign.chain_id() + 1,
        token: NATIVE_COIN,
    };
    let [payer, paid] = campaign
        .listing(&[vec![p], vec![w]], 0, to, &[elsewhere])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(
        payer.sent,
        Paid {
            payments: Payments {
                count: 3,
                amounts: Vec::new(),
            },
            counterparties: 2,
        }
    );
    assert_eq!(
        paid.received,
        Paid {
            payments: Payments {
                count: 3,
                amounts: Vec::new(),
            },
            counterparties: 1,
        }
    );
}

/// A token id reads `<chain id>:<address>` in any case and prints in
/// lowercase; anything else is refused.
#[test]
fn a_token_id_reads_any_case_and_prints_lowercase() {
    let id: TokenId = "8453:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
        .parse()
        .expect("a token id");
    assert_eq!(id.chain_id, 8453);
    assert_eq!(
        id.to_string(),
        "8453:0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
    );
    assert_eq!(id.to_string().parse(), Ok(id));
    for refused in [
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
        "-1:0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
        "9223372036854775808:0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
        "8453:0x833589fcd6edb6e08f4c7c32d4f71b54bda029",
        "8453:usdc",
    ] {
        assert!(refused.parse::<TokenId>().is_err(), "{refused}");
    }
}

/// An activity reads back from the JSON it writes.
#[test]
fn an_activity_reads_back_from_its_json() {
    let activity = Activity {
        chains: vec![ChainActivity {
            chain_id: 1,
            received: coin(2, 21, 1).payments,
            links: 1,
            ..ChainActivity::default()
        }],
        sent_counterparties: 0,
        received_counterparties: 1,
    };
    let json = serde_json::to_string(&activity).expect("an activity writes");
    let back: Activity = serde_json::from_str(&json).expect("an activity reads");
    assert_eq!(back, activity);
}

/// A statement the batch's deadline cancelled is the deadline, and any
/// other failure is the database's.
#[tokio::test]
async fn a_cancelled_statement_is_the_deadline() {
    let pool = PgPool::connect(&database_url()).await.expect("connect");
    let mut tx = pool.begin().await.expect("transaction");
    let deadline = Deadline::after(Duration::from_millis(100));
    let cancelled = sqlx::query("SELECT pg_sleep(1)")
        .execute(deadline.bound(&mut tx).await.expect("bounded"))
        .await
        .expect_err("the statement outlasts the deadline");
    assert!(
        matches!(ActivityError::from(cancelled), ActivityError::Deadline),
        "a cancelled statement"
    );
    assert!(matches!(
        ActivityError::from(sqlx::Error::RowNotFound),
        ActivityError::Database(_)
    ));
}

/// Each act counts in `[T, T + 1)` at its block time `T`, and in neither
/// second beside it: consecutive periods count it once.
#[tokio::test]
async fn each_act_counts_in_the_second_of_its_block() {
    let (mut campaign, pool) = Campaign::open(EDGES).await;
    let &[_, w, p, v, b, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    campaign.identify(&[p]).await;
    let chain = &mut campaign.chain;
    let (hw, hn, hr) = (
        Handle(KnownPlatform::X, "edges_w"),
        Handle(KnownPlatform::X, "edges_n"),
        Handle(KnownPlatform::X, "edges_r"),
    );
    chain
        .libid
        .bind(w, proof(hw, "7101", 1000), Disclose::Name, U256::ZERO)
        .await;
    // B's referral of a node nobody holds is held for it.
    chain
        .libid
        .bind_referred(
            b,
            proof(Handle(KnownPlatform::X, "edges_b"), "7102", 1000),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    chain
        .libid
        .bind(w, proof(hr, "7103", 1000), Disclose::Text, U256::ZERO)
        .await;

    chain.wait(10).await;
    chain.libid.deposit(p, hw, 50).await;
    let forward = chain.now().await;
    chain.wait(10).await;
    chain
        .libid
        .bind(w, proof(hn, "7104", 2000), Disclose::Name, U256::ZERO)
        .await;
    let bound = chain.now().await;
    chain.wait(10).await;
    chain
        .libid
        .bind_referred(
            v,
            proof(Handle(KnownPlatform::X, "edges_v"), "7105", 2000),
            hw,
            U256::from(BIND_FEE),
        )
        .await;
    let referred = chain.now().await;
    chain.wait(10).await;
    chain.libid.claim(w, hr).await;
    let claimed = chain.now().await;
    chain.wait(10).await;
    chain.index(&pool).await;

    let window = async |from: u64| -> [Seen; 2] {
        campaign
            .activity(&[vec![w], vec![p]], from, from + 1)
            .await
            .try_into()
            .expect("two entries")
    };
    let referral = Tally {
        count: 1,
        amount: share().to_string(),
    };
    for at in [forward, bound, referred, claimed] {
        for beside in [at - 1, at + 1] {
            assert_eq!(
                window(beside).await,
                [Seen::default(), Seen::default()],
                "{beside}"
            );
        }
    }
    let [holder, payer] = window(forward).await;
    assert_eq!(holder.received, coin(1, 50, 1));
    assert_eq!(payer.sent, coin(1, 50, 1));
    let [holder, _] = window(bound).await;
    assert_eq!((holder.links, holder.published), (1, 1));
    let [holder, _] = window(referred).await;
    assert_eq!(holder.referrals, referral);
    let [holder, _] = window(claimed).await;
    assert_eq!(holder.referrals, referral);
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
    // P pays a bind fee: the receiver is named by the bind, not by its own act.
    chain
        .libid
        .bind(
            p,
            proof(Handle(KnownPlatform::X, "three_p"), "7502", 1000),
            Disclose::Name,
            U256::from(BIND_FEE),
        )
        .await;
    chain.wait(1).await;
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
            Identifier::Wallet(FEE_RECEIVER),
        ])
        .await
        .expect("reach");
    assert_eq!(
        reached,
        vec![vec![], vec![w], vec![w], vec![w], vec![], vec![], vec![]]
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
