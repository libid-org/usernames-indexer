//! The campaign read against a real chain: anvil runs the registry, the
//! escrow and the referral splitter, the indexer's own loop indexes them,
//! and the read answers who an identifier reaches and what a set of wallets
//! did in a period, each act credited to the one wallet its event names.
//!
//! Runs against the Postgres at `DATABASE_URL` and `anvil` on PATH, and
//! fails without either.

use std::time::{
    Duration,
    Instant,
};

use alloy::primitives::{
    Address,
    U256,
};
use sqlx::{
    FromRow,
    PgPool,
};
use usernames_core::{
    db::{
        self,
        campaign::{
            Accounts,
            Activity,
            ActivityError,
            Identifier,
            Period,
            CAMPAIGN_DEADLINE,
        },
        sql,
        stats::Deadline,
        Store,
        DEFAULT_API_STATEMENT_TIMEOUT,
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
    },
    ChainId,
    IdNode,
    IndexedChain,
};

/// How a statement prepared on a connection was planned.
const PREPARED_PLANS: &str = include_str!("sql/prepared_plans.sql");

/// The chains of this file's tests, apart from every other suite's.
const WORKED: u64 = ChainId::CampaignWorked.id();
const SELF_PAY: u64 = ChainId::CampaignSelfPay.id();
const REFUNDED: u64 = ChainId::CampaignRefunded.id();
const REBOUND: u64 = ChainId::CampaignRebound.id();
const REFERRER_MOVES: u64 = ChainId::CampaignReferrerMoves.id();
const THREE_WAYS: u64 = ChainId::CampaignThreeWays.id();
const HELD_SHARE: u64 = ChainId::CampaignHeldShare.id();
const ACROSS_A: u64 = ChainId::CampaignAcrossA.id();
const ACROSS_B: u64 = ChainId::CampaignAcrossB.id();
const PAYMENTS: u64 = ChainId::CampaignPayments.id();
const EDGES: u64 = ChainId::CampaignEdges.id();
const NEW_PEOPLE: u64 = ChainId::CampaignNewPeople.id();
const SAME_SECOND: u64 = ChainId::CampaignSameSecond.id();
const RENAMED: u64 = ChainId::CampaignRenamed.id();
const TWO_BINDS: u64 = ChainId::CampaignTwoBinds.id();
const REACH_AT: u64 = ChainId::CampaignReachAt.id();
const TAKEN: u64 = ChainId::CampaignTaken.id();
const BACK: u64 = ChainId::CampaignBack.id();
const SAME_SECOND_RETIRE: u64 = ChainId::CampaignSameSecondRetire.id();
const TWO_TOKENS: u64 = ChainId::CampaignTwoTokens.id();
const REACH_A: u64 = ChainId::CampaignReachA.id();
const REACH_B: u64 = ChainId::CampaignReachB.id();
const WALLET_HERE: u64 = ChainId::CampaignWalletHere.id();
const SPLITTER_THERE: u64 = ChainId::CampaignSplitterThere.id();
const REFERRED_A: u64 = ChainId::CampaignReferredA.id();
const BATCHED_A: u64 = ChainId::CampaignBatchedA.id();
const BATCHED_B: u64 = ChainId::CampaignBatchedB.id();
const REFERRED_B: u64 = ChainId::CampaignReferredB.id();
const SELF_INVITE: u64 = ChainId::CampaignSelfInvite.id();

/// What a proof reports for `handle` under user id `id`, read at `observed_at`.
fn proof(handle: Handle, id: &'static str, observed_at: u64) -> Proof {
    Proof {
        handle,
        id,
        observed_at,
    }
}

/// `accounts` X accounts, and none of another platform.
fn x_only(accounts: i64) -> Accounts {
    [(KnownPlatform::X, accounts)].into_iter().collect()
}

/// The campaign read over one test's chain: each test runs on accounts no
/// other chain uses, so the counts over every chain are this chain's.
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
        // Accounts of this chain alone: a claimer's later payments are read
        // from its history on every chain.
        let chain = IndexedChain::start_seeded(&pool, id, id).await;
        let store = Store::new(pool.clone());
        (Self { store, chain }, pool)
    }

    /// What each entry did in `[from, to)`.
    async fn activity(
        &self,
        entries: &[Vec<Address>],
        from: u64,
        to: u64,
    ) -> Vec<Activity> {
        let period = Period::new(from, to).expect("a period");
        self.store
            .activity(entries, period, &Deadline::after(CAMPAIGN_DEADLINE))
            .await
            .expect("the activity")
    }

    /// The wallets each identifier reached before `period`'s end.
    async fn reach(
        &self,
        identifiers: &[Identifier],
        period: Period,
    ) -> Vec<Vec<Address>> {
        self.store
            .reach(identifiers, period, &Deadline::after(CAMPAIGN_DEADLINE))
            .await
            .expect("reach")
    }

    /// Everything this chain did so far, and up to an hour on.
    async fn so_far(&self, entries: &[Vec<Address>]) -> Vec<Activity> {
        let to = self.chain.now().await + 3600;
        self.activity(entries, 0, to).await
    }
}

/// The plan's worked example: a forward and a claim received, a forward sent,
/// two links and a referral share, each once, a payment between two wallets
/// of one entry counted nowhere, and a deposit's payer seeing its payee join
/// and pay on.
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

    // P and W2 hold identities; Q never binds.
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
        .reach(
            &[
                Identifier::HandleNode(chain.libid.node(hg).await),
                Identifier::IdNode(KnownPlatform::X.id_node("7001")),
            ],
            Period::new(0, chain.now().await + 3600).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("reach");
    assert_eq!(reached, vec![vec![w], vec![w]]);

    let splitter = chain
        .libid
        .contracts()
        .referral_splitters
        .at(u64::MAX)
        .expect("the fixture deploys a splitter");
    let [alone, second, both, binder, splitting, payer] = campaign
        .so_far(&[
            vec![w],
            vec![w2],
            vec![w, w2],
            vec![v],
            vec![splitter],
            vec![q],
        ])
        .await
        .try_into()
        .expect("six entries");
    assert_eq!(
        alone,
        Activity {
            transfers: 1,
            // P's forward, Q's claimed deposit and W2's forward; the
            // splitter's forward of the share is the referral below.
            received: 3,
            referrals: 1,
            referred_accounts: x_only(1),
            // An X and a Google account.
            links: 2,
            accounts: [(KnownPlatform::X, 1), (KnownPlatform::Google, 1)]
                .into_iter()
                .collect(),
            published: 1,
            ..Activity::default()
        }
    );
    assert_eq!(
        second,
        Activity {
            transfers: 1,
            links: 1,
            accounts: x_only(1),
            published: 1,
            ..Activity::default()
        }
    );
    assert_eq!(
        both,
        Activity {
            // W's forward to Z; W2's forward to W is the person paying itself.
            transfers: 1,
            received: 2,
            referrals: 1,
            referred_accounts: x_only(1),
            links: 3,
            accounts: [(KnownPlatform::X, 2), (KnownPlatform::Google, 1)]
                .into_iter()
                .collect(),
            published: 2,
            ..Activity::default()
        }
    );
    assert_eq!(
        binder,
        Activity {
            links: 1,
            accounts: x_only(1),
            ..Activity::default()
        }
    );
    // The splitter's forward is the referral, never a transfer.
    assert_eq!(splitting, Activity::default());
    // Q paid W's handle before W bound it; W claimed it and then paid Z.
    assert_eq!(
        payer,
        Activity {
            transfers: 1,
            new_people: 1,
            joined: 1,
            active: 1,
            ..Activity::default()
        }
    );
}

/// A worked example: one person's two wallets pay, invite and
/// claim; only what reached other people counts, and a joined handle is
/// active once its claimer pays on.
#[tokio::test]
async fn a_paid_handle_joins_and_turns_active() {
    let (mut campaign, pool) = Campaign::open(NEW_PEOPLE).await;
    let chain = &mut campaign.chain;
    let &[_, w1, w2, a, b, z, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than six accounts");
    };
    let (alice, bob, carol, zed, nobody) = (
        Handle(KnownPlatform::X, "new_alice"),
        Handle(KnownPlatform::X, "new_bob"),
        Handle(KnownPlatform::X, "new_carol"),
        Handle(KnownPlatform::X, "new_zed"),
        Handle(KnownPlatform::X, "new_nobody"),
    );
    chain
        .libid
        .bind(a, proof(alice, "7811", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(z, proof(zed, "7812", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(1).await;
    let start = chain.now().await + 1;
    chain.wait(1).await;
    // 1. A forward to Alice; 2. two deposits to Bob, whom nobody holds.
    chain.libid.deposit(w1, alice, 10).await;
    chain.libid.deposit(w1, bob, 10).await;
    chain.libid.deposit(w1, bob, 10).await;
    // 4. A deposit to Carol, which W2 claims: the person paying itself.
    chain.libid.deposit(w1, carol, 10).await;
    chain
        .libid
        .bind(w2, proof(carol, "7813", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w2, carol).await;
    // 3. B pays a handle nobody holds before its claim, which makes it no
    // more active; it binds Bob, and claims after `before_claim`; it takes
    // its first payment back, which is no payment; later it pays Zed.
    chain.libid.deposit(b, nobody, 1).await;
    chain
        .libid
        .bind(b, proof(bob, "7814", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let before_claim = chain.now().await + 1;
    chain.wait(10).await;
    chain.libid.claim(b, bob).await;
    chain.libid.pass_refund_grace().await;
    chain.libid.refund(b, nobody).await;
    chain.wait(10).await;
    let before_paying = chain.now().await + 1;
    chain.wait(10).await;
    chain.libid.deposit(b, zed, 10).await;
    chain.index(&pool).await;

    let paid = |joined, active| Activity {
        transfers: 3,
        new_people: 1,
        joined,
        active,
        // W2 bound Carol.
        links: 1,
        accounts: x_only(1),
        published: 1,
        ..Activity::default()
    };
    let end = chain.now().await + 3600;
    for (to, joined, active) in [(before_claim, 0, 0), (before_paying, 1, 0), (end, 1, 1)]
    {
        let [person] = campaign
            .activity(&[vec![w1, w2]], start, to)
            .await
            .try_into()
            .expect("one entry");
        // Carol's bind falls in every period; Bob's claim and B's payment
        // only in the later ones.
        assert_eq!(person, paid(joined, active), "to {to}");
    }
}

/// One account renamed between claims is one joined person: the claimer's
/// identity counts, not the handles it held.
#[tokio::test]
async fn a_renamed_account_joins_once() {
    let (mut campaign, pool) = Campaign::open(RENAMED).await;
    let chain = &mut campaign.chain;
    let &[_, p, b, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (u1, u2) = (
        Handle(KnownPlatform::X, "renamed_u1"),
        Handle(KnownPlatform::X, "renamed_u2"),
    );
    chain.libid.deposit(p, u1, 10).await;
    chain
        .libid
        .bind(b, proof(u1, "7831", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(b, u1).await;
    chain.libid.deposit(p, u2, 10).await;
    // The same X account under a new username: u1 is retired.
    chain
        .libid
        .bind(b, proof(u2, "7831", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(b, u2).await;
    chain.libid.deposit(b, u1, 10).await;
    chain.index(&pool).await;

    let [payer, renamed] = campaign
        .so_far(&[vec![p], vec![b]])
        .await
        .try_into()
        .expect("two entries");
    // Two handles bound, one X account.
    assert_eq!(renamed.accounts.of(KnownPlatform::X), 1);
    assert_eq!(
        payer,
        Activity {
            transfers: 2,
            new_people: 2,
            joined: 1,
            active: 1,
            ..Activity::default()
        }
    );
}

/// A claim joins the identity its claimer bound last before it: the bind
/// it replaced, and any bind after the claim, join nobody.
#[tokio::test]
async fn a_claim_joins_the_claimers_identity_at_the_claim() {
    let (mut campaign, pool) = Campaign::open(TWO_BINDS).await;
    let chain = &mut campaign.chain;
    let &[_, p, b, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (h1, h2) = (
        Handle(KnownPlatform::X, "two_binds_1"),
        Handle(KnownPlatform::X, "two_binds_2"),
    );
    chain.libid.deposit(p, h1, 10).await;
    chain.libid.deposit(p, h2, 10).await;
    chain
        .libid
        .bind(b, proof(h1, "7841", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(b, proof(h1, "7842", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(b, h1).await;
    // The same account under a second username: one identity claimed both.
    chain
        .libid
        .bind(b, proof(h2, "7842", 3000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(b, h2).await;
    // A later second than the claims: the bind after them joins nobody
    // because it follows them, not because it shares their second.
    chain.wait(2).await;
    chain
        .libid
        .bind(b, proof(h1, "7843", 4000), Disclose::Name, U256::ZERO)
        .await;
    chain.index(&pool).await;

    let [payer] = campaign
        .so_far(&[vec![p]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        payer,
        Activity {
            transfers: 2,
            new_people: 2,
            joined: 1,
            ..Activity::default()
        }
    );
}

/// A holder that binds and claims in the very second of the deposit claimed
/// its round: binds are ordered by block, not by second.
#[tokio::test]
async fn a_claim_in_the_deposit_second_joins() {
    let (mut campaign, pool) = Campaign::open(SAME_SECOND).await;
    let chain = &mut campaign.chain;
    let &[_, p, b, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let hb = Handle(KnownPlatform::X, "second_b");
    chain.stop_clock().await;
    chain.libid.deposit(p, hb, 10).await;
    chain
        .libid
        .bind(b, proof(hb, "7821", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(b, hb).await;
    chain.start_clock().await;
    chain.index(&pool).await;

    let [payer] = campaign
        .so_far(&[vec![p]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        payer,
        Activity {
            transfers: 1,
            new_people: 1,
            joined: 1,
            ..Activity::default()
        }
    );
}

/// A claim in one token closes that token's round only: the payer of a
/// token the holder never claimed did not get anyone to join.
#[tokio::test]
async fn a_claim_joins_only_its_tokens_payer() {
    let (mut campaign, pool) = Campaign::open(TWO_TOKENS).await;
    let chain = &mut campaign.chain;
    let &[_, w, p, q, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let hx = Handle(KnownPlatform::X, "two_tokens");
    let token = chain.libid.deploy_token().await;
    chain.libid.deposit(p, hx, 10).await;
    chain.libid.deposit_token(q, hx, token, 10).await;
    chain
        .libid
        .bind(w, proof(hx, "7901", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w, hx).await;
    chain.index(&pool).await;

    let [coin, other] = campaign
        .so_far(&[vec![p], vec![q]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(
        coin,
        Activity {
            transfers: 1,
            new_people: 1,
            joined: 1,
            ..Activity::default()
        }
    );
    assert_eq!(
        other,
        Activity {
            transfers: 1,
            new_people: 1,
            ..Activity::default()
        }
    );
}

/// A wallet paying a handle it binds later, then claiming it, sends and
/// receives nothing; the escrow refuses a holder paying a handle it holds.
/// Its payment into the handle's next round, which nobody claimed, counts.
#[tokio::test]
async fn a_self_payment_counts_nowhere() {
    let (mut campaign, pool) = Campaign::open(SELF_PAY).await;
    let &[_, w, p, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let chain = &mut campaign.chain;
    let hx = Handle(KnownPlatform::X, "self_w");
    chain.libid.deposit(w, hx, 40).await;
    chain.libid.deposit(p, hx, 9).await;
    chain
        .libid
        .bind(w, proof(hx, "7101", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w, hx).await;
    // Renamed: the old handle is retired, and W pays it in its next round.
    chain
        .libid
        .bind(
            w,
            proof(Handle(KnownPlatform::X, "self_w2"), "7101", 2000),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain.libid.deposit(w, hx, 3).await;
    chain.index(&pool).await;

    let [holder] = campaign
        .so_far(&[vec![w]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        holder,
        Activity {
            transfers: 1,
            new_people: 1,
            received: 1,
            links: 1,
            accounts: x_only(1),
            published: 2,
            ..Activity::default()
        }
    );
}

/// A refund leaves a deposit counted as a transfer, and takes it out of
/// what the claim delivered; a deposit after the refund is delivered.
#[tokio::test]
async fn a_refund_leaves_the_transfer_but_not_the_delivery() {
    let (mut campaign, pool) = Campaign::open(REFUNDED).await;
    let &[_, w, p, p2, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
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
    assert_eq!(
        payer,
        Activity {
            transfers: 2,
            new_people: 1,
            joined: 1,
            ..Activity::default()
        }
    );
    // P2's deposit and P's after its refund.
    assert_eq!(holder.received, 2);

    // Before the claim, nobody joined.
    let [payer] = campaign
        .activity(&[vec![p]], 0, before_claim)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        payer,
        Activity {
            transfers: 2,
            new_people: 1,
            ..Activity::default()
        }
    );
}

/// A username taken by another account keeps what it received before with
/// the old holder; the new holder gets only what came after.
#[tokio::test]
async fn a_rebound_username_keeps_its_receipts_with_the_old_holder() {
    let (mut campaign, pool) = Campaign::open(REBOUND).await;
    let &[_, w, p, v, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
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
        .reach(
            &[
                Identifier::HandleNode(chain.libid.node(hx).await),
                Identifier::IdNode(KnownPlatform::X.id_node("7301")),
            ],
            Period::new(0, chain.now().await + 3600).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("reach");
    assert_eq!(reached, vec![vec![v], vec![w]]);

    let [old, new] = campaign
        .so_far(&[vec![w], vec![v]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(old.received, 1);
    assert_eq!(new.received, 1);
}

/// Each identifier reaches what it reached at the period's end: an identity
/// re-linked or renamed later still reaches its wallet then, a handle retired
/// before the end reaches nobody, and nothing bound or active only after the
/// end is found.
#[tokio::test]
async fn reach_answers_as_of_the_period_end() {
    let (mut campaign, pool) = Campaign::open(REACH_AT).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (hx, hy) = (
        Handle(KnownPlatform::X, "reach_at_x"),
        Handle(KnownPlatform::X, "reach_at_y"),
    );
    chain.wait(10).await;
    let before = chain.now().await + 1;
    chain.wait(10).await;
    chain
        .libid
        .bind(w, proof(hx, "7861", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let linked = chain.now().await + 1;
    chain.wait(10).await;
    // The same account re-linked to another wallet.
    chain
        .libid
        .bind(v, proof(hx, "7861", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let relinked = chain.now().await + 1;
    chain.wait(10).await;
    // Renamed: the new username retires the old one.
    chain
        .libid
        .bind(v, proof(hy, "7861", 3000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let renamed = chain.now().await + 1;
    chain.index(&pool).await;

    let identifiers = [
        Identifier::IdNode(KnownPlatform::X.id_node("7861")),
        Identifier::HandleNode(chain.libid.node(hx).await),
        Identifier::HandleNode(chain.libid.node(hy).await),
        Identifier::Wallet(w),
        Identifier::Wallet(v),
    ];
    for (to, reached) in [
        (before, [vec![], vec![], vec![], vec![], vec![]]),
        (linked, [vec![w], vec![w], vec![], vec![w], vec![]]),
        (relinked, [vec![v], vec![v], vec![], vec![w], vec![v]]),
        (renamed, [vec![v], vec![], vec![v], vec![w], vec![v]]),
    ] {
        let period = Period::new(0, to).expect("a period");
        let answer = campaign.reach(&identifiers, period).await;
        assert_eq!(answer, reached, "to {to}");
    }
    // W's link stays W's in its period, though the account moved on since.
    let [linker] = campaign
        .activity(&[vec![w]], 0, linked)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(
        linker,
        Activity {
            links: 1,
            accounts: x_only(1),
            published: 1,
            ..Activity::default()
        }
    );
}

/// A username another account takes after the period's end reaches its
/// holder at the end, though its old account then re-links with no retire
/// to step back by.
#[tokio::test]
async fn a_username_taken_after_the_end_reaches_its_holder_then() {
    let (mut campaign, pool) = Campaign::open(TAKEN).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (u1, u2) = (
        Handle(KnownPlatform::X, "taken_u1"),
        Handle(KnownPlatform::X, "taken_u2"),
    );
    chain
        .libid
        .bind(w, proof(u1, "7871", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let end = chain.now().await + 1;
    chain.wait(10).await;
    // Another account proves the username; then the first account renames,
    // and the contract retires nothing, since the old username is not its.
    chain
        .libid
        .bind(v, proof(u1, "7872", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(w, proof(u2, "7871", 3000), Disclose::Name, U256::ZERO)
        .await;
    chain.index(&pool).await;

    let identifiers = [
        Identifier::HandleNode(chain.libid.node(u1).await),
        Identifier::HandleNode(chain.libid.node(u2).await),
    ];
    let later = chain.now().await + 3600;
    for (to, reached) in [(end, [vec![w], vec![]]), (later, [vec![v], vec![w]])] {
        let period = Period::new(0, to).expect("a period");
        let answer = campaign.reach(&identifiers, period).await;
        assert_eq!(answer, reached, "to {to}");
    }
}

/// An identity whose username another account took after the period's end,
/// and which then returns to a username it held before, is not found for the
/// period: no retire links the return back, and the walk never skips to a
/// wallet from before its stay on the taken username.
#[tokio::test]
async fn an_identity_back_on_an_old_username_reaches_no_older_wallet() {
    let (mut campaign, pool) = Campaign::open(BACK).await;
    let chain = &mut campaign.chain;
    let &[_, w0, w1, w2, w3, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let (h1, h2) = (
        Handle(KnownPlatform::X, "back_h1"),
        Handle(KnownPlatform::X, "back_h2"),
    );
    chain
        .libid
        .bind(w0, proof(h2, "7991", 1000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(w1, proof(h1, "7991", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.wait(10).await;
    let end = chain.now().await + 1;
    chain.wait(10).await;
    chain
        .libid
        .bind(w3, proof(h1, "7992", 3000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(w2, proof(h2, "7991", 4000), Disclose::Name, U256::ZERO)
        .await;
    chain.index(&pool).await;

    let identifiers = [
        Identifier::IdNode(KnownPlatform::X.id_node("7991")),
        Identifier::HandleNode(chain.libid.node(h1).await),
    ];
    let period = Period::new(0, end).expect("a period");
    let reached = campaign.reach(&identifiers, period).await;
    assert_eq!(reached, vec![vec![], vec![w1]]);
}

/// A username retired and bound again within one second reaches its new
/// holder: only a retire after the last bind, by block and log, drops it.
#[tokio::test]
async fn a_username_bound_again_in_its_retire_second_reaches_its_holder() {
    let (mut campaign, pool) = Campaign::open(SAME_SECOND_RETIRE).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (h1, h2) = (
        Handle(KnownPlatform::X, "second_retire_h1"),
        Handle(KnownPlatform::X, "second_retire_h2"),
    );
    chain.stop_clock().await;
    chain
        .libid
        .bind(w, proof(h1, "7881", 1000), Disclose::Name, U256::ZERO)
        .await;
    // Renamed: h1 is retired, and another account proves it in that second.
    chain
        .libid
        .bind(w, proof(h2, "7881", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain
        .libid
        .bind(v, proof(h1, "7882", 3000), Disclose::Name, U256::ZERO)
        .await;
    chain.start_clock().await;
    chain.wait(10).await;
    chain.index(&pool).await;

    let period = Period::new(0, chain.now().await + 3600).expect("a period");
    let reached = campaign
        .store
        .reach(
            &[Identifier::HandleNode(chain.libid.node(h1).await)],
            period,
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("reach");
    assert_eq!(reached, vec![vec![v]]);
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

    let end = chain.now().await + 3600;
    for to in [to, end] {
        let [referrer, later] = campaign
            .activity(&[vec![w], vec![u]], 0, to)
            .await
            .try_into()
            .expect("two entries");
        assert_eq!(referrer.referrals, 1);
        assert_eq!(later.referrals, 0);
    }
    // A period that starts after the referral holds none.
    let [referrer] = campaign
        .activity(&[vec![w]], to, end)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(referrer.referrals, 0);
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
    assert_eq!(before.referrals, 0);
    let [claimer] = campaign
        .so_far(&[vec![w]])
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(claimer.referrals, 1);
    // The claim keeps the X account V bound when the share was held.
    assert_eq!(claimer.referred_accounts.of(KnownPlatform::X), 1);
    // The share reached W through the splitter's deposit: a referral, not a
    // payment received.
    assert_eq!(claimer.received, 0);
}

/// One identity bound on two chains is a link on each, and a name
/// published again on one chain after an unpublish is one published name
/// there: the record sums the chains.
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
    // A Google account is a link, and a Google account, no X account.
    a.libid
        .bind(
            w,
            proof(
                Handle(KnownPlatform::Google, "across.w@gmail.com"),
                "100000000000000000770",
                1000,
            ),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    a.libid.unpublish(w).await;
    a.libid
        .bind(w, proof(hx, "7701", 2000), Disclose::Name, U256::ZERO)
        .await;
    a.index(&pool).await;
    b.index(&pool).await;

    let to = a.now().await.max(b.now().await) + 3600;
    let [activity] = Store::new(pool)
        .activity(
            &[vec![w]],
            Period::new(0, to).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("the activity")
        .try_into()
        .expect("one entry");
    assert_eq!(
        (activity.links, activity.published, activity.accounts),
        (
            3,
            3,
            [(KnownPlatform::X, 1), (KnownPlatform::Google, 1)]
                .into_iter()
                .collect()
        )
    );
}

/// One invitee's X account bound on two chains through one referrer is two
/// referrals and one referred X account; a Google invitee is a referral and
/// a referred Google account, no X account. Chain B refers through `ReferralSplitterV2`, whose `BindFee`
/// finds its bind as `Referred` does: its own invitee is one more account.
#[tokio::test]
async fn one_invitee_on_two_chains_is_one_referred_x_account() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut a = IndexedChain::start_seeded(&pool, REFERRED_A, REFERRED_A).await;
    let mut b = IndexedChain::start_seeded(&pool, REFERRED_B, REFERRED_A).await;
    let &[_, w, v, g, u, ..] = a.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
    let hr = Handle(KnownPlatform::X, "referred_r");
    b.libid.replace_splitter_with_v2().await;
    for chain in [&mut a, &mut b] {
        chain
            .libid
            .bind(w, proof(hr, "7801", 1000), Disclose::Name, U256::ZERO)
            .await;
        chain
            .libid
            .bind_referred(
                v,
                proof(Handle(KnownPlatform::X, "referred_v"), "7802", 1000),
                hr,
                U256::from(BIND_FEE),
            )
            .await;
    }
    a.libid
        .bind_referred(
            g,
            proof(
                Handle(KnownPlatform::Google, "referred.g@gmail.com"),
                "100000000000000000780",
                1000,
            ),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    b.libid
        .bind_referred(
            u,
            proof(Handle(KnownPlatform::X, "referred_u"), "7803", 1000),
            hr,
            U256::from(BIND_FEE),
        )
        .await;
    a.index(&pool).await;
    b.index(&pool).await;

    let to = a.now().await.max(b.now().await) + 3600;
    let [referrer] = Store::new(pool)
        .activity(
            &[vec![w]],
            Period::new(0, to).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("the activity")
        .try_into()
        .expect("one entry");
    assert_eq!(
        (referrer.referrals, referrer.referred_accounts),
        (
            4,
            [(KnownPlatform::X, 2), (KnownPlatform::Google, 1)]
                .into_iter()
                .collect()
        )
    );
}

/// An invite between two wallets of one entry counts nowhere, as a share the
/// escrow forwarded or one it held: the person invited itself.
#[tokio::test]
async fn an_invite_within_one_entry_counts_nowhere() {
    let (mut campaign, pool) = Campaign::open(SELF_INVITE).await;
    let chain = &mut campaign.chain;
    let &[_, w1, w2, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (forwarded, held) = (
        Handle(KnownPlatform::X, "self_invite_r"),
        Handle(KnownPlatform::X, "self_invite_h"),
    );
    chain
        .libid
        .bind(
            w1,
            proof(forwarded, "7901", 1000),
            Disclose::Name,
            U256::ZERO,
        )
        .await;
    chain
        .libid
        .bind_referred(
            w2,
            proof(Handle(KnownPlatform::X, "self_invite_v"), "7902", 1000),
            forwarded,
            U256::from(BIND_FEE),
        )
        .await;
    chain
        .libid
        .bind_referred(
            w2,
            proof(Handle(KnownPlatform::X, "self_invite_u"), "7903", 1000),
            held,
            U256::from(BIND_FEE),
        )
        .await;
    chain.wait(100).await;
    chain
        .libid
        .bind(w1, proof(held, "7904", 2000), Disclose::Name, U256::ZERO)
        .await;
    chain.libid.claim(w1, held).await;
    chain.index(&pool).await;

    let [apart, together] = campaign
        .so_far(&[vec![w1], vec![w1, w2]])
        .await
        .try_into()
        .expect("two entries");
    assert_eq!(
        (
            apart.referrals,
            apart.referred_accounts.of(KnownPlatform::X)
        ),
        (2, 2)
    );
    assert_eq!(
        (
            together.referrals,
            together.referred_accounts.of(KnownPlatform::X)
        ),
        (0, 0)
    );
}

/// A contract wallet binds the invited handle as three X accounts in one
/// transaction: before its referred bind, through it, and after. On chain A
/// the splitter logs `Referred`, on chain B `ReferralSplitterV2` logs
/// `BindFee`; each referral names the account of the bind just before its log,
/// the same on both chains, so the referrer has one referred X account.
#[tokio::test]
async fn a_referral_names_the_bind_just_before_it_in_its_transaction() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    let mut a = IndexedChain::start_seeded(&pool, BATCHED_A, BATCHED_A).await;
    let mut b = IndexedChain::start_seeded(&pool, BATCHED_B, BATCHED_A).await;
    let &[_, w, v, ..] = a.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    let (hr, invited) = (
        Handle(KnownPlatform::X, "batched_r"),
        Handle(KnownPlatform::X, "batched_i"),
    );
    for chain in [&mut a, &mut b] {
        chain
            .libid
            .bind(w, proof(hr, "7961", 1000), Disclose::Name, U256::ZERO)
            .await;
    }
    b.libid.replace_splitter_with_v2().await;
    for (chain, before, after) in [(&mut a, "7962", "7964"), (&mut b, "7965", "7966")] {
        chain
            .libid
            .bind_in_one_transaction(
                v,
                &[
                    (proof(invited, before, 1000), None),
                    (
                        proof(invited, "7963", 2000),
                        Some((hr, U256::from(BIND_FEE))),
                    ),
                    (proof(invited, after, 3000), None),
                ],
            )
            .await;
    }
    a.index(&pool).await;
    b.index(&pool).await;

    let to = a.now().await.max(b.now().await) + 3600;
    let [referrer] = Store::new(pool)
        .activity(
            &[vec![w]],
            Period::new(0, to).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("the activity")
        .try_into()
        .expect("one entry");
    assert_eq!(
        (
            referrer.referrals,
            referrer.referred_accounts.of(KnownPlatform::X)
        ),
        (2, 1)
    );
}

/// Reach reads each chain apart: a rename on one chain retires the username
/// there only, and a step back on the other chain sees only that chain's
/// history of the username.
#[tokio::test]
async fn reach_reads_each_chain_apart() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    // Both chains derive their accounts from one seed no other suite uses.
    let mut a = IndexedChain::start_seeded(&pool, REACH_A, REACH_A).await;
    let mut b = IndexedChain::start_seeded(&pool, REACH_B, REACH_A).await;
    let &[_, wa, wb, wc, ..] = a.node.accounts() else {
        panic!("anvil has fewer than four accounts");
    };
    let (hx, hy) = (
        Handle(KnownPlatform::X, "apart_x"),
        Handle(KnownPlatform::X, "apart_y"),
    );
    b.libid
        .bind(wb, proof(hx, "7951", 1000), Disclose::Name, U256::ZERO)
        .await;
    a.libid
        .bind(wa, proof(hx, "7951", 2000), Disclose::Name, U256::ZERO)
        .await;
    // Renamed on A: hx is retired there, after B's bind.
    a.libid
        .bind(wa, proof(hy, "7951", 3000), Disclose::Name, U256::ZERO)
        .await;
    let end = a.now().await.max(b.now().await) + 1;
    // B's blocks pass A's, so A's retire falls between B's two binds by
    // block as well as by time.
    for _ in 0..20 {
        b.wait(1).await;
    }
    // On B the identity takes hx again from another wallet after the end.
    b.libid
        .bind(wc, proof(hx, "7951", 4000), Disclose::Name, U256::ZERO)
        .await;
    a.index(&pool).await;
    b.index(&pool).await;

    let identifiers = [
        Identifier::HandleNode(a.libid.node(hx).await),
        Identifier::IdNode(KnownPlatform::X.id_node("7951")),
    ];
    let reached = Store::new(pool)
        .reach(
            &identifiers,
            Period::new(0, end).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("reach");
    let mut both = vec![wa, wb];
    both.sort();
    assert_eq!(reached, vec![vec![wb], both]);
}

/// Every payment counts, whatever its sender: a loop through wallets that
/// never bound counts each payment once.
#[tokio::test]
async fn every_payment_counts_whatever_its_sender() {
    let (mut campaign, pool) = Campaign::open(PAYMENTS).await;
    let chain = &mut campaign.chain;
    let &[_, w, v, p, u1, u2, ..] = chain.node.accounts() else {
        panic!("anvil has fewer than six accounts");
    };
    let (hw, hv, hu) = (
        Handle(KnownPlatform::X, "party_w"),
        Handle(KnownPlatform::X, "party_v"),
        Handle(KnownPlatform::Google, "party.v@gmail.com"),
    );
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
    // U1 pays V's unbound handle, V binds it and claims to U2, U2 pays it
    // again.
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
    chain.index(&pool).await;

    let [payer, paid, looped, first] = campaign
        .so_far(&[vec![p], vec![w], vec![v], vec![u1]])
        .await
        .try_into()
        .expect("four entries");
    assert_eq!(payer.transfers, 3);
    assert_eq!(paid.received, 2);
    // P's payment, U1's claimed deposit and U2's forward.
    assert_eq!(looped.received, 3);
    // V claimed U1's deposit but sent nothing of its own.
    assert_eq!(
        first,
        Activity {
            transfers: 1,
            new_people: 1,
            joined: 1,
            ..Activity::default()
        }
    );
}

/// A wallet's payments on one chain count while another chain lists the
/// same address as its referral splitter: only a splitter's sends on its own
/// chain are paid referrals. Its payment counts once for it and once for the
/// holder it reached.
#[tokio::test]
async fn a_splitter_on_one_chain_pays_as_a_wallet_on_another() {
    let pool = db::connect_and_migrate(&database_url())
        .await
        .expect("database");
    // Both chains derive their accounts from one seed no other suite uses.
    let mut here = IndexedChain::start_seeded(&pool, WALLET_HERE, WALLET_HERE).await;
    let mut there = IndexedChain::start_seeded(&pool, SPLITTER_THERE, WALLET_HERE).await;
    let &[_, p, w, ..] = here.node.accounts() else {
        panic!("anvil has fewer than three accounts");
    };
    there.libid.replace_splitter_at(p).await;
    there.index(&pool).await;
    let hw = Handle(KnownPlatform::X, "paid_here_w");
    here.libid
        .bind(w, proof(hw, "8101", 1000), Disclose::Name, U256::ZERO)
        .await;
    here.libid.deposit(p, hw, 10).await;
    here.index(&pool).await;

    let to = here.now().await.max(there.now().await) + 3600;
    let [payer, paid] = Store::new(pool)
        .activity(
            &[vec![p], vec![w]],
            Period::new(0, to).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
        .await
        .expect("the activity")
        .try_into()
        .expect("two entries");
    assert_eq!((payer.transfers, paid.received), (1, 1));
}

/// An activity reads back from the JSON it writes.
#[test]
fn an_activity_reads_back_from_its_json() {
    let activity = Activity {
        transfers: 3,
        new_people: 1,
        joined: 1,
        received: 2,
        links: 1,
        ..Activity::default()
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

/// A batch past its budget fails as the deadline: every statement of it is
/// bounded, so it frees its connection once the budget is spent.
#[tokio::test]
async fn a_batch_past_its_budget_is_the_deadline() {
    let pool = PgPool::connect(&database_url()).await.expect("connect");
    db::MIGRATOR.run(&pool).await.expect("migrations");
    let budget = Duration::from_secs(1);
    // Another session holds the wallets' histories every statement reads.
    let mut holder = pool.begin().await.expect("transaction");
    sqlx::query("LOCK TABLE names.address_events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .expect("the histories locked");
    let period = Period::new(0, 1).expect("a period");
    let started = Instant::now();
    let read = tokio::time::timeout(
        2 * budget,
        Store::new(pool.clone()).activity(
            &[vec![Address::repeat_byte(0x7b)]],
            period,
            &Deadline::after(budget),
        ),
    )
    .await
    .expect("the batch stops at its budget");
    let waited = started.elapsed();
    holder.rollback().await.expect("the histories free");
    assert!(
        matches!(read, Err(ActivityError::Deadline)),
        "a batch past its budget: {read:?}"
    );
    assert!(waited >= budget, "stopped after {waited:?}");
}

/// A reach past its batch's budget fails as the deadline, and spends it for
/// the batch: the activity read after it under the same deadline fails at
/// once.
#[tokio::test]
async fn a_reach_past_its_batch_budget_is_the_deadline() {
    let pool = PgPool::connect(&database_url()).await.expect("connect");
    db::MIGRATOR.run(&pool).await.expect("migrations");
    let budget = Duration::from_secs(1);
    // Another session holds the wallets' histories a wallet's reach reads.
    let mut holder = pool.begin().await.expect("transaction");
    sqlx::query("LOCK TABLE names.address_events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .expect("the histories locked");
    let store = Store::new(pool.clone());
    let wallet = Address::repeat_byte(0x7c);
    let period = Period::new(0, 1).expect("a period");
    let deadline = Deadline::after(budget);
    let started = Instant::now();
    let batch = tokio::time::timeout(2 * budget, async {
        let reached = store
            .reach(&[Identifier::Wallet(wallet)], period, &deadline)
            .await;
        let activity = store.activity(&[vec![wallet]], period, &deadline).await;
        (reached, activity)
    })
    .await
    .expect("the batch stops at its budget");
    let waited = started.elapsed();
    holder.rollback().await.expect("the histories free");
    assert!(
        matches!(batch.0, Err(ActivityError::Deadline)),
        "a reach past its budget: {:?}",
        batch.0
    );
    assert!(
        matches!(batch.1, Err(ActivityError::Deadline)),
        "an activity past the spent budget: {:?}",
        batch.1
    );
    assert!(waited >= budget, "stopped after {waited:?}");
}

/// Each act counts in `[T, T + 1)` at its block time `T`, and in neither
/// second beside it: consecutive periods count it once.
#[tokio::test]
async fn each_act_counts_in_the_second_of_its_block() {
    let (mut campaign, pool) = Campaign::open(EDGES).await;
    let &[_, w, p, v, b, ..] = campaign.chain.node.accounts() else {
        panic!("anvil has fewer than five accounts");
    };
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

    let window = async |from: u64| -> [Activity; 2] {
        campaign
            .activity(&[vec![w], vec![p]], from, from + 1)
            .await
            .try_into()
            .expect("two entries")
    };
    for at in [forward, bound, referred, claimed] {
        for beside in [at - 1, at + 1] {
            assert_eq!(
                window(beside).await,
                [Activity::default(), Activity::default()],
                "{beside}"
            );
        }
    }
    let [holder, payer] = window(forward).await;
    assert_eq!(holder.received, 1);
    assert_eq!(payer.transfers, 1);
    let [holder, _] = window(bound).await;
    assert_eq!((holder.links, holder.published), (1, 1));
    let [holder, _] = window(referred).await;
    assert_eq!(holder.referrals, 1);
    let [holder, _] = window(claimed).await;
    assert_eq!(holder.referrals, 1);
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
        .reach(
            &[
                Identifier::HandleNode(retired),
                Identifier::Wallet(w),
                Identifier::IdNode(KnownPlatform::X.id_node("7501")),
                Identifier::HandleNode(chain.libid.node(hg).await),
                Identifier::IdNode(KnownPlatform::X.id_node("7599")),
                Identifier::Wallet(Address::repeat_byte(0x7a)),
                Identifier::Wallet(FEE_RECEIVER),
            ],
            Period::new(0, chain.now().await + 3600).expect("a period"),
            &Deadline::after(CAMPAIGN_DEADLINE),
        )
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
    assert_eq!(once.received, 1);
    // Two identities, one of them bound twice.
    assert_eq!(once.links, 2);
    assert_eq!(twice, once);
}

/// How a prepared statement's runs were planned, as `pg_prepared_statements`
/// counts them.
#[derive(Debug, PartialEq, Eq, FromRow)]
struct Planned {
    generic_plans: i64,
    custom_plans: i64,
}

/// Every run plans the batch's statements for that batch. The store keeps
/// them prepared on its connection, and from the sixth run Postgres may
/// switch one to a generic plan, which cannot tell a batch's wallets from
/// the rest of the history.
#[tokio::test]
async fn every_run_plans_the_activity_for_its_batch() {
    db::connect_and_migrate(&database_url())
        .await
        .expect("database")
        .close()
        .await;
    let one = db::connect(&database_url(), 1, DEFAULT_API_STATEMENT_TIMEOUT)
        .await
        .expect("one connection");
    let store = Store::new(one.clone());
    let period = Period::new(0, 1_000).expect("a period");
    for _ in 0..6 {
        store
            .activity(
                &[vec![Address::repeat_byte(0xA6)]],
                period,
                &Deadline::after(CAMPAIGN_DEADLINE),
            )
            .await
            .expect("the activity");
    }
    let mut conn = one.acquire().await.expect("the store's connection");
    let mut planned = Vec::new();
    for (name, statement) in [
        ("paid", sql::CAMPAIGN_PAID),
        ("received", sql::CAMPAIGN_RECEIVED),
        ("referrals", sql::CAMPAIGN_REFERRALS),
        ("acts", sql::CAMPAIGN_ACTS),
    ] {
        let runs: Planned = sqlx::query_as(PREPARED_PLANS)
            .bind(statement)
            .fetch_one(&mut *conn)
            .await
            .unwrap_or_else(|e| panic!("{name}'s plans: {e}"));
        planned.push((name, runs));
    }
    let each = |name| {
        (
            name,
            Planned {
                generic_plans: 0,
                custom_plans: 6,
            },
        )
    };
    assert_eq!(planned, ["paid", "received", "referrals", "acts"].map(each));
}
