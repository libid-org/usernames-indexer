//! Referrals and what waits for a holder, end to end: decoded events go
//! through the apply path the indexer uses, and every assertion goes through
//! the axum handlers a caller hits.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.
//! The suite's chains and handles are its own.

use alloy::primitives::{
    address,
    b256,
    keccak256,
    Address,
    B256,
    U256,
};
use tokio::sync::Mutex;
use usernames_core::{
    api::model::{
        AddressAmounts,
        AddressHistory,
        AddressReferrals,
        AddressTotals,
        Delivery,
        HandleReferrals,
        HistoryEvent,
        Outcome,
        Referral,
        Status,
    },
    db::ApplyError,
    events::{
        EscrowEvent,
        LogPosition,
        NamesEvent,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainId,
    Events,
    Reads,
    TwoChains,
    Writes,
    SPLITTER,
};

const CHAIN: i64 = ChainId::ReferralsChain.row();
const OTHER_CHAIN: i64 = ChainId::ReferralsOtherChain.row();

static SUITE: Mutex<()> = Mutex::const_new(());

const X: KnownPlatform = KnownPlatform::X;
const NATIVE: Address = address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE");

// No other suite's: what an address holds is read across every chain, those
// that another suite left rows on too.
const ALICE: Address = Address::repeat_byte(0x91);
const BOB: Address = Address::repeat_byte(0x92);
const CAROL: Address = Address::repeat_byte(0x93);
const DAVE: Address = Address::repeat_byte(0x94);
const ERIN: Address = Address::repeat_byte(0x95);

/// What the suite's binds pay, and the referrer's share of it at the rate:
/// the splitter reports the share whatever became of it.
const FEE: u64 = 1_000;
const SHARE: u64 = 300;

fn node(handle: &str) -> B256 {
    X.handle_node(handle).expect("an X handle")
}

/// The decimal user id the suite binds `handle`'s account under.
fn id(handle: &str) -> String {
    let head: [u8; 4] = node(handle)[..4].try_into().expect("four bytes");
    u32::from_be_bytes(head).to_string()
}

/// A bind that names a referrer, as the suite writes it.
struct Referred<'a> {
    binder: Address,
    handle: &'a str,
    referrer: &'a str,
    outcome: Outcome,
    delivery: Option<Delivery>,
}

impl<'a> Referred<'a> {
    /// A bind whose share the escrow took, delivering it as `delivery`.
    fn paid(
        binder: Address,
        handle: &'a str,
        referrer: &'a str,
        delivery: Delivery,
    ) -> Self {
        Self {
            binder,
            handle,
            referrer,
            outcome: Outcome::Paid,
            delivery: Some(delivery),
        }
    }

    /// A bind whose share went to the treasury.
    fn unpaid(
        binder: Address,
        handle: &'a str,
        referrer: &'a str,
        outcome: Outcome,
    ) -> Self {
        Self {
            binder,
            handle,
            referrer,
            outcome,
            delivery: None,
        }
    }

    /// Its events in the order the splitter's transaction emits them: the
    /// bind, the escrow's answer to the splitter's deposit when one was
    /// paid, and the `Referred`.
    fn events(&self) -> Vec<NamesEvent> {
        let Self {
            binder,
            handle,
            referrer,
            outcome,
            delivery,
        } = *self;
        let mut events =
            NamesEvent::bind(binder, Account(X, &id(handle), handle), 1, true);
        events.extend(
            delivery.map(|delivery| NamesEvent::splitter_deposit(referrer, delivery)),
        );
        events.push(NamesEvent::referred(referrer, binder, handle, outcome));
        events
    }
}

/// What the suite writes to its chains and reads of them.
trait Referrals {
    /// `holder` binds `handle` on `chain` at `block`, disclosing it as its
    /// name, with nobody referring it.
    async fn bind(&self, chain: i64, block: u64, handle: &str, holder: Address);

    /// `bind`, in its own transaction on `chain` at `block`.
    async fn referred(&self, chain: i64, block: u64, bind: Referred<'_>);

    /// The referrals of `holder`, across every chain.
    async fn referrals(&self, holder: Address) -> AddressReferrals;

    /// Every page of `path`, a handle's referrals, one referral a page: the
    /// first page's handle, and the binders in the order the pages came.
    async fn handle_pages(&self, path: &str) -> (HandleReferrals, Vec<Address>);

    /// What waits for `holder`, across every chain.
    async fn awaiting(&self, holder: Address) -> AddressAmounts;

    /// Per chain of this suite, the coin `holder` may claim and that awaits
    /// it, then the referral shares inside each, as `(chain, claimable,
    /// awaiting, referred claimable, referred awaiting)`: the answer spans
    /// every chain, and other suites' chains may hold slots for the same
    /// address.
    async fn totals(&self, holder: Address) -> Vec<(i64, u64, u64, u64, u64)>;

    /// What `holder` may claim, across every chain.
    async fn claimable(&self, holder: Address) -> AddressAmounts;
}

impl Referrals for TwoChains {
    async fn bind(&self, chain: i64, block: u64, handle: &str, holder: Address) {
        self.on(chain)
            .apply_tx(
                block,
                NamesEvent::bind(holder, Account(X, &id(handle), handle), 1, true),
            )
            .await;
    }

    async fn referred(&self, chain: i64, block: u64, bind: Referred<'_>) {
        self.on(chain).apply_tx(block, bind.events()).await;
    }

    async fn referrals(&self, holder: Address) -> AddressReferrals {
        self.suite
            .pool
            .get(&format!("/v1/referrals/address/{holder}"))
            .await
            .answer()
    }

    async fn handle_pages(&self, path: &str) -> (HandleReferrals, Vec<Address>) {
        let first: HandleReferrals = self.suite.pool.get(path).await.answer();
        let mut binders = Vec::new();
        let mut page = first.clone();
        loop {
            binders.extend(page.referrals.iter().map(|r| r.binder));
            let Some(next) = page.next else {
                break;
            };
            page = self
                .suite
                .pool
                .get(&format!("{path}&before={next}"))
                .await
                .answer();
        }
        (first, binders)
    }

    async fn awaiting(&self, holder: Address) -> AddressAmounts {
        self.suite
            .pool
            .get(&format!("/v1/escrow/awaiting/{holder}"))
            .await
            .answer()
    }

    async fn totals(&self, holder: Address) -> Vec<(i64, u64, u64, u64, u64)> {
        let totals: AddressTotals = self
            .suite
            .pool
            .get(&format!("/v1/escrow/totals/{holder}"))
            .await
            .answer();
        totals
            .chains
            .iter()
            .filter(|chain| [CHAIN, OTHER_CHAIN].contains(&chain.chain_id))
            .flat_map(|chain| {
                chain.tokens.iter().map(|token| {
                    let (referred_claimable, referred_awaiting) =
                        token.referrals.as_ref().map_or((0, 0), |referred| {
                            (
                                referred.claimable.amount.to::<u64>(),
                                referred.awaiting.amount.to::<u64>(),
                            )
                        });
                    (
                        chain.chain_id,
                        token.claimable.amount.to::<u64>(),
                        token.awaiting.amount.to::<u64>(),
                        referred_claimable,
                        referred_awaiting,
                    )
                })
            })
            .collect()
    }

    async fn claimable(&self, holder: Address) -> AddressAmounts {
        self.suite
            .pool
            .get(&format!("/v1/escrow/claimable/{holder}"))
            .await
            .answer()
    }
}

/// The splitter's events, as the suite writes them.
trait SplitterEvents {
    /// The escrow's answer to the splitter's deposit of the share to
    /// `referrer`: forwarded to Alice, its holder there, or held for its
    /// claim.
    fn splitter_deposit(referrer: &str, delivery: Delivery) -> Self;

    /// An escrow deposit to `handle` by `sender`.
    fn deposit_by(handle: &str, sender: Address, amount: u64) -> Self;

    /// `sender`'s share-sized deposit to `handle`, forwarded to Alice.
    fn forwarded_by(handle: &str, sender: Address) -> Self;

    /// Alice's claim of what `handle`'s round 0 holds in `token`.
    fn claimed(handle: &str, token: Address) -> Self;

    /// `sender`'s refund of its round 0 deposit to `handle`.
    fn refunded(handle: &str, sender: Address) -> Self;

    /// The splitter's `Referred` for `binder`'s bind of `handle`.
    fn referred(referrer: &str, binder: Address, handle: &str, outcome: Outcome) -> Self;
}

impl SplitterEvents for NamesEvent {
    fn splitter_deposit(referrer: &str, delivery: Delivery) -> Self {
        match delivery {
            Delivery::Forwarded => Self::forwarded_by(referrer, SPLITTER),
            Delivery::Held => Self::deposit_by(referrer, SPLITTER, SHARE),
            Delivery::Claimed => {
                unreachable!("the escrow answers a deposit by forwarding or holding it")
            }
        }
    }

    fn forwarded_by(handle: &str, sender: Address) -> Self {
        Self::Escrow(EscrowEvent::Forwarded {
            handle_node: node(handle),
            token: NATIVE,
            sender,
            holder: ALICE,
            amount: U256::from(SHARE),
            received: U256::from(SHARE),
            source: None,
        })
    }

    fn claimed(handle: &str, token: Address) -> Self {
        Self::Escrow(EscrowEvent::Claimed {
            handle_node: node(handle),
            token,
            claimer: ALICE,
            recipient: ALICE,
            round: U256::ZERO,
            released: U256::from(SHARE),
            received: U256::from(SHARE),
        })
    }

    fn refunded(handle: &str, sender: Address) -> Self {
        Self::Escrow(EscrowEvent::Refunded {
            handle_node: node(handle),
            token: NATIVE,
            sender,
            recipient: sender,
            round: U256::ZERO,
            released: U256::from(SHARE),
            received: U256::from(SHARE),
        })
    }

    fn deposit_by(handle: &str, sender: Address, amount: u64) -> Self {
        Self::Escrow(EscrowEvent::Deposited {
            handle_node: node(handle),
            token: NATIVE,
            sender,
            round: U256::ZERO,
            amount: U256::from(amount),
            refundable_at: 1_800_000_000,
            source: None,
            source_fee: U256::ZERO,
        })
    }

    fn referred(referrer: &str, binder: Address, handle: &str, outcome: Outcome) -> Self {
        Self::Referred {
            referrer_node: node(referrer),
            binder,
            session_id: B256::repeat_byte(0x5E),
            referrer_platform_id: X.id(),
            platform_id: X.id(),
            handle_node: node(handle),
            paid: None,
            fee: U256::from(FEE),
            share: U256::from(SHARE),
            outcome,
        }
    }
}

/// One referral as the suite compares it: chain, binder, the binder's
/// handle, outcome and delivery.
type Seen<'a> = (i64, Address, Option<&'a str>, Outcome, Option<Delivery>);

/// What the suite compares of a list of referrals.
trait Shape {
    /// Each referral, in the order served.
    fn shape(&self) -> Vec<Seen<'_>>;
}

impl Shape for [Referral] {
    fn shape(&self) -> Vec<Seen<'_>> {
        self.iter()
            .map(|r| {
                (
                    r.chain_id,
                    r.binder,
                    r.binder_handle.as_deref(),
                    r.outcome,
                    r.delivery,
                )
            })
            .collect()
    }
}

#[tokio::test]
async fn a_paid_share_is_listed_as_forwarded_or_held_where_it_went() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_r", ALICE).await;
    // On this chain Alice holds her handle, so her share is forwarded; on
    // the other nobody does, so it is held for whoever binds it there.
    let (forwarded, held) = (Delivery::Forwarded, Delivery::Held);
    suite
        .referred(CHAIN, 2, Referred::paid(BOB, "bob_r", "alice_r", forwarded))
        .await;
    suite
        .referred(
            OTHER_CHAIN,
            3,
            Referred::paid(CAROL, "carol_r", "alice_r", held),
        )
        .await;

    let referrals = suite.referrals(ALICE).await;
    assert_eq!(
        referrals.referrals.shape(),
        [
            (
                OTHER_CHAIN,
                CAROL,
                Some("carol_r"),
                Outcome::Paid,
                Some(held)
            ),
            (CHAIN, BOB, Some("bob_r"), Outcome::Paid, Some(forwarded)),
        ]
    );
    assert!(referrals
        .referrals
        .iter()
        .all(|r| r.fee == U256::from(FEE) && r.share == U256::from(SHARE)));
    let first = &referrals.referrals[0];
    assert_eq!(first.referrer.handle_node, node("alice_r"));
    assert_eq!(first.referrer.platform, Some(X));
    assert_eq!(first.referrer.handle.as_deref(), Some("alice_r"));
    assert_eq!(referrals.next, None);

    // The held share waits for Alice on the chain where nobody holds her
    // handle; the forwarded one left the escrow.
    let awaiting = suite.awaiting(ALICE).await;
    assert_eq!(
        awaiting
            .amounts
            .iter()
            .map(|a| (
                a.chain_id,
                a.handle.handle_node,
                a.holder,
                a.amount.to::<u64>()
            ))
            .collect::<Vec<_>>(),
        [(OTHER_CHAIN, node("alice_r"), None, SHARE)]
    );
    assert_eq!(suite.claimable(ALICE).await.amounts, []);

    // Nobody else's referrals are Alice's, and the status names the splitter.
    assert_eq!(suite.referrals(BOB).await.referrals, []);
    let status: Status = suite.suite.pool.get("/v1/status").await.answer();
    assert!(status
        .chains
        .iter()
        .filter(|c| [CHAIN, OTHER_CHAIN].contains(&c.chain_id))
        .all(|c| c.referral_splitter == Some(SPLITTER)));
    suite.done();
}

#[tokio::test]
async fn a_self_referral_and_a_refused_share_are_listed_without_a_delivery() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_s", ALICE).await;
    let own = Referred::unpaid(ALICE, "alice_s2", "alice_s", Outcome::SelfReferral);
    suite.referred(CHAIN, 2, own).await;
    let refused = Referred::unpaid(DAVE, "dave_s", "alice_s", Outcome::Refused);
    suite.referred(CHAIN, 3, refused).await;

    assert_eq!(
        suite.referrals(ALICE).await.referrals.shape(),
        [
            (CHAIN, DAVE, Some("dave_s"), Outcome::Refused, None),
            (CHAIN, ALICE, Some("alice_s2"), Outcome::SelfReferral, None),
        ]
    );
    suite.done();
}

/// A `BindFee` share of zero, at a share rate of zero, is paid with no
/// escrow deposit: it is listed paid with no delivery. Break: pair every
/// paid referral with a deposit, and the window fails as unpaired.
#[tokio::test]
async fn a_paid_share_of_zero_is_listed_without_a_delivery() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_z", ALICE).await;
    let mut events = Referred::unpaid(BOB, "bob_z", "alice_z", Outcome::Paid).events();
    for event in &mut events {
        if let NamesEvent::Referred { share, paid, .. } = event {
            *share = U256::ZERO;
            *paid = Some(U256::from(FEE));
        }
    }
    suite.suite.apply_tx(2, events).await;

    assert_eq!(
        suite.referrals(ALICE).await.referrals.shape(),
        [(CHAIN, BOB, Some("bob_z"), Outcome::Paid, None)]
    );
    suite.done();
}

/// A referral shows the platform the referrer's node is bound on, whatever
/// platform its `Referred` names.
#[tokio::test]
async fn a_referral_shows_the_platform_its_referrers_node_is_bound_on() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_p", ALICE).await;
    let mut events =
        Referred::paid(BOB, "bob_p", "alice_p", Delivery::Forwarded).events();
    let Some(NamesEvent::Referred {
        referrer_platform_id,
        ..
    }) = events.last_mut()
    else {
        panic!("a referred bind ends with its Referred");
    };
    *referrer_platform_id = KnownPlatform::GitHub.id();
    suite.suite.apply_tx(2, events).await;

    let referrals = suite.referrals(ALICE).await.referrals;
    let [referral] = referrals.as_slice() else {
        panic!("one referral, not {referrals:?}");
    };
    assert_eq!(referral.referrer.platform, Some(X));
    assert_eq!(referral.referrer.platform_id, Some(X.id()));
    assert_eq!(referral.referrer.handle.as_deref(), Some("alice_p"));
    suite.done();
}

/// A held share settles with its slot's round: claimed once the node's
/// holder claims it. A claim in another token, or a refund, leaves it held.
#[tokio::test]
async fn a_held_share_reads_claimed_once_its_holder_claims_the_round() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_w", ALICE).await;
    suite.bind(CHAIN, 2, "erin_w", ERIN).await;
    // Nobody holds either handle on the other chain, so both shares are held.
    let held = Delivery::Held;
    let bob = Referred::paid(BOB, "bob_w", "alice_w", held);
    suite.referred(OTHER_CHAIN, 3, bob).await;
    let carol = Referred::paid(CAROL, "carol_w", "erin_w", held);
    suite.referred(OTHER_CHAIN, 4, carol).await;
    let delivery = |referrals: AddressReferrals| {
        referrals
            .referrals
            .iter()
            .map(|r| (r.binder, r.delivery))
            .collect::<Vec<_>>()
    };

    let unrelated = vec![
        NamesEvent::claimed("alice_w", Address::repeat_byte(0x70)),
        NamesEvent::refunded("erin_w", DAVE),
    ];
    suite.on(OTHER_CHAIN).apply_tx(5, unrelated).await;
    assert_eq!(delivery(suite.referrals(ALICE).await), [(BOB, Some(held))]);
    assert_eq!(delivery(suite.referrals(ERIN).await), [(CAROL, Some(held))]);

    suite.bind(OTHER_CHAIN, 6, "alice_w", ALICE).await;
    let settling = NamesEvent::claimed("alice_w", NATIVE);
    suite.on(OTHER_CHAIN).apply(7, settling).await;
    assert_eq!(
        delivery(suite.referrals(ALICE).await),
        [(BOB, Some(Delivery::Claimed))]
    );
    assert_eq!(delivery(suite.referrals(ERIN).await), [(CAROL, Some(held))]);
    suite.done();
}

/// A held share counts in its referrer's totals, as the part of the slot
/// the share paid: awaiting where nobody holds the referrer's handle,
/// claimable once its holder binds it there, and gone once the holder
/// claims the round.
#[tokio::test]
async fn a_held_share_counts_in_its_referrers_totals_until_claimed() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    let payer = Address::repeat_byte(0xF1);
    suite.bind(CHAIN, 1, "alice_g3", ALICE).await;
    let bob = Referred::paid(BOB, "bob_g3", "alice_g3", Delivery::Held);
    suite.referred(OTHER_CHAIN, 2, bob).await;
    // A plain deposit beside the share: the slot is more than its referral
    // part.
    suite
        .other
        .apply(3, NamesEvent::deposit_by("alice_g3", payer, 7))
        .await;
    assert_eq!(
        suite.totals(ALICE).await,
        [(OTHER_CHAIN, 0, SHARE + 7, 0, SHARE)]
    );

    suite.bind(OTHER_CHAIN, 4, "alice_g3", ALICE).await;
    assert_eq!(
        suite.totals(ALICE).await,
        [(OTHER_CHAIN, SHARE + 7, 0, SHARE, 0)]
    );

    let settling = NamesEvent::claimed("alice_g3", NATIVE);
    suite.on(OTHER_CHAIN).apply(5, settling).await;
    assert_eq!(suite.totals(ALICE).await, []);
    suite.done();
}

/// Two referred binds in one transaction: each `Referred` takes the
/// splitter's deposit just before it, for its own referrer.
#[tokio::test]
async fn two_referred_binds_in_one_transaction_pair_each_with_its_own_deposit() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_t", ALICE).await;
    suite.bind(OTHER_CHAIN, 2, "dave_t", DAVE).await;
    let (forwarded, held) = (Delivery::Forwarded, Delivery::Held);
    let mut events = Referred::paid(BOB, "bob_t", "alice_t", forwarded).events();
    events.extend(Referred::paid(CAROL, "carol_t", "dave_t", held).events());
    suite.suite.apply_tx(3, events).await;

    assert_eq!(
        suite.referrals(ALICE).await.referrals.shape(),
        [(CHAIN, BOB, Some("bob_t"), Outcome::Paid, Some(forwarded))]
    );
    assert_eq!(
        suite.referrals(DAVE).await.referrals.shape(),
        [(CHAIN, CAROL, Some("carol_t"), Outcome::Paid, Some(held))]
    );
    suite.done();
}

/// In a holder's history, the splitter's payment links to the bind it paid
/// for; another sender's payment to the same handle, earlier in the same
/// transaction, links to none.
#[tokio::test]
async fn only_the_splitters_payment_links_to_the_referral_after_it() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_l", ALICE).await;
    let mut events = vec![NamesEvent::forwarded_by("alice_l", ERIN)];
    events.extend(Referred::paid(BOB, "bob_l", "alice_l", Delivery::Forwarded).events());
    suite.suite.apply_tx(2, events).await;

    let history: AddressHistory = suite
        .suite
        .pool
        .get(&format!("/v1/history/address/{ALICE}"))
        .await
        .answer();
    let payments: Vec<_> = history
        .entries
        .iter()
        .filter_map(|entry| match entry.event {
            HistoryEvent::Forwarded { sender, .. } => {
                Some((sender, entry.referral.as_ref().map(|link| link.binder)))
            }
            _ => None,
        })
        .collect();
    assert_eq!(payments, [(SPLITTER, Some(BOB)), (ERIN, None)]);
    suite.done();
}

/// A paid share pairs only with the splitter's own deposit, in its
/// transaction and for its referrer; without one the window fails and
/// nothing of it is written.
#[tokio::test]
async fn a_paid_share_without_the_splitters_deposit_fails_the_window() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_u", ALICE).await;
    let at = |block: u64, log_index: u64, tx: u8| LogPosition {
        block_number: block,
        log_index,
        tx_hash: B256::repeat_byte(tx),
        block_time: 1_700_000_000 + block,
    };
    let paid = NamesEvent::referred("alice_u", BOB, "bob_u", Outcome::Paid);
    let unpaired = |result: Result<bool, ApplyError>| {
        matches!(result, Err(ApplyError::UnpairedReferral { .. }))
    };

    // A deposit by any other sender is not the splitter's.
    let mut window = suite.suite.writer.begin_window().await.expect("a window");
    let by_another = NamesEvent::deposit_by("alice_u", ERIN, SHARE);
    window
        .apply(&by_another, &at(2, 0, 0x02))
        .await
        .expect("a deposit");
    assert!(unpaired(window.apply(&paid, &at(2, 1, 0x02)).await));
    drop(window);

    // The splitter's deposit for another node is not this share's.
    let mut window = suite.suite.writer.begin_window().await.expect("a window");
    let other_node = NamesEvent::splitter_deposit("dave_u", Delivery::Held);
    window
        .apply(&other_node, &at(2, 0, 0x02))
        .await
        .expect("a deposit");
    assert!(unpaired(window.apply(&paid, &at(2, 1, 0x02)).await));
    drop(window);

    // Nor is one from an earlier transaction.
    let mut window = suite.suite.writer.begin_window().await.expect("a window");
    let earlier = NamesEvent::splitter_deposit("alice_u", Delivery::Held);
    window
        .apply(&earlier, &at(2, 0, 0x02))
        .await
        .expect("a deposit");
    assert!(unpaired(window.apply(&paid, &at(2, 1, 0x03)).await));
    drop(window);

    assert_eq!(suite.referrals(ALICE).await.referrals, []);
    suite.done();
}

/// Awaiting lists a slot only on a chain where nobody holds the node: once
/// someone binds it there, the slot is that holder's claim.
#[tokio::test]
async fn a_slot_awaits_the_holder_only_where_nobody_holds_its_handle() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    let payer = Address::repeat_byte(0xF0);
    suite.bind(CHAIN, 1, "alice_w", ALICE).await;
    suite
        .suite
        .apply(2, NamesEvent::deposit_by("alice_w", payer, 7))
        .await;
    suite
        .other
        .apply(3, NamesEvent::deposit_by("alice_w", payer, 11))
        .await;
    suite
        .other
        .apply(4, NamesEvent::deposit_by("nobody_w", payer, 13))
        .await;

    let amounts = |answer: AddressAmounts| {
        answer
            .amounts
            .iter()
            .map(|a| (a.chain_id, a.amount.to::<u64>()))
            .collect::<Vec<_>>()
    };
    assert_eq!(amounts(suite.awaiting(ALICE).await), [(OTHER_CHAIN, 11)]);
    assert_eq!(amounts(suite.claimable(ALICE).await), [(CHAIN, 7)]);
    assert_eq!(
        suite.totals(ALICE).await,
        [(CHAIN, 7, 0, 0, 0), (OTHER_CHAIN, 0, 11, 0, 0)]
    );

    // Erin binds the handle on the other chain: the slot is Erin's claim,
    // and waits for Alice no longer.
    suite.bind(OTHER_CHAIN, 5, "alice_w", ERIN).await;
    assert_eq!(suite.awaiting(ALICE).await.amounts, []);
    assert_eq!(amounts(suite.claimable(ERIN).await), [(OTHER_CHAIN, 11)]);
    // Alice's totals leave the other chain out: nothing there is hers.
    assert_eq!(suite.totals(ALICE).await, [(CHAIN, 7, 0, 0, 0)]);
    assert_eq!(suite.totals(ERIN).await, [(OTHER_CHAIN, 11, 0, 0, 0)]);
    suite.done();
}

/// A holder of the same handle on two chains sees each referral once, and
/// every page of one row follows the full list's order.
#[tokio::test]
async fn referrals_are_listed_once_per_node_and_page_in_order() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_p", ALICE).await;
    suite.bind(OTHER_CHAIN, 2, "alice_p", ALICE).await;
    suite.bind(CHAIN, 3, "alice_p2", ALICE).await;
    // Alice holds @alice_p on both chains and @alice_p2 only on this one.
    let (forwarded, held) = (Delivery::Forwarded, Delivery::Held);
    let binds = [
        (CHAIN, Referred::paid(BOB, "bob_p", "alice_p", forwarded)),
        (
            OTHER_CHAIN,
            Referred::paid(CAROL, "carol_p", "alice_p", forwarded),
        ),
        (CHAIN, Referred::paid(DAVE, "dave_p", "alice_p2", forwarded)),
        (
            OTHER_CHAIN,
            Referred::paid(ERIN, "erin_p", "alice_p2", held),
        ),
    ];
    for (block, (chain, bind)) in (4u64..).zip(binds) {
        suite.referred(chain, block, bind).await;
    }

    let all = suite.referrals(ALICE).await;
    let binders =
        |referrals: &[Referral]| referrals.iter().map(|r| r.binder).collect::<Vec<_>>();
    assert_eq!(binders(&all.referrals), [ERIN, DAVE, CAROL, BOB]);

    let mut paged = Vec::new();
    let mut before: Option<String> = None;
    loop {
        let path = match &before {
            Some(cursor) => {
                format!("/v1/referrals/address/{ALICE}?limit=1&before={cursor}")
            }
            None => format!("/v1/referrals/address/{ALICE}?limit=1"),
        };
        let page: AddressReferrals = suite.suite.pool.get(&path).await.answer();
        paged.extend(binders(&page.referrals));
        match page.next {
            Some(next) => before = Some(next),
            None => break,
        }
    }
    assert_eq!(paged, [ERIN, DAVE, CAROL, BOB]);

    let on_other: AddressReferrals = suite
        .suite
        .pool
        .get_on(OTHER_CHAIN, &format!("/v1/referrals/address/{ALICE}"))
        .await
        .answer();
    assert_eq!(binders(&on_other.referrals), [ERIN, CAROL]);
    suite.done();
}

/// A handle's referrals are its node's on every chain, each once, naming
/// the handle as their referrer, the same rows its holder's list holds for
/// that node, and they page in order.
#[tokio::test]
async fn a_handles_referrals_are_its_nodes_on_every_chain() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_h", ALICE).await;
    suite.bind(OTHER_CHAIN, 2, "alice_h", ALICE).await;
    suite.bind(CHAIN, 3, "alice_h2", ALICE).await;
    let (forwarded, held) = (Delivery::Forwarded, Delivery::Held);
    let binds = [
        (CHAIN, Referred::paid(BOB, "bob_h", "alice_h", forwarded)),
        (
            OTHER_CHAIN,
            Referred::paid(CAROL, "carol_h", "alice_h", forwarded),
        ),
        (CHAIN, Referred::paid(DAVE, "dave_h", "alice_h2", forwarded)),
        (
            OTHER_CHAIN,
            Referred::unpaid(ERIN, "erin_h", "alice_h", Outcome::Refused),
        ),
        (
            OTHER_CHAIN,
            Referred::paid(ERIN, "erin_h2", "alice_h2", held),
        ),
    ];
    for (block, (chain, bind)) in (4u64..).zip(binds) {
        suite.referred(chain, block, bind).await;
    }

    let (by_text, paged) = suite
        .handle_pages("/v1/referrals/handle/x/alice_h?limit=1")
        .await;
    assert_eq!(paged, [ERIN, CAROL, BOB]);
    let handle = by_text.handle;
    assert_eq!(handle.handle_node, node("alice_h"));
    assert_eq!(handle.platform, Some(X));
    assert_eq!(handle.platform_id, Some(X.id()));
    assert_eq!(handle.handle.as_deref(), Some("alice_h"));

    let by_text: HandleReferrals = suite
        .suite
        .pool
        .get("/v1/referrals/handle/x/alice_h")
        .await
        .answer();
    let holders = suite.referrals(ALICE).await.referrals;
    let holders_for = |handle_node: B256| -> Vec<Referral> {
        holders
            .iter()
            .filter(|r| r.referrer.handle_node == handle_node)
            .cloned()
            .collect()
    };
    assert_eq!(by_text.referrals, holders_for(node("alice_h")));
    assert!(by_text.referrals.iter().all(|r| r.referrer == handle));
    assert_eq!(by_text.next, None);

    let by_node: HandleReferrals = suite
        .suite
        .pool
        .get(&format!("/v1/referrals/node/{}", node("alice_h")))
        .await
        .answer();
    assert_eq!(by_node, by_text);

    let on_other: HandleReferrals = suite
        .suite
        .pool
        .get_on(OTHER_CHAIN, "/v1/referrals/handle/x/alice_h")
        .await
        .answer();
    let holders_on_other: AddressReferrals = suite
        .suite
        .pool
        .get_on(OTHER_CHAIN, &format!("/v1/referrals/address/{ALICE}"))
        .await
        .answer();
    assert_eq!(
        on_other.referrals,
        holders_on_other
            .referrals
            .into_iter()
            .filter(|r| r.referrer.handle_node == node("alice_h"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        on_other
            .referrals
            .iter()
            .map(|r| r.binder)
            .collect::<Vec<_>>(),
        [ERIN, CAROL]
    );

    // @alice_h2 is bound on this chain alone; read on the other, its
    // referral there still names it as every chain knows it.
    let bound_elsewhere: HandleReferrals = suite
        .suite
        .pool
        .get_on(
            OTHER_CHAIN,
            &format!("/v1/referrals/node/{}", node("alice_h2")),
        )
        .await
        .answer();
    assert_eq!(bound_elsewhere.handle.platform, Some(X));
    assert_eq!(bound_elsewhere.handle.handle.as_deref(), Some("alice_h2"));
    assert_eq!(
        bound_elsewhere
            .referrals
            .iter()
            .map(|r| r.binder)
            .collect::<Vec<_>>(),
        [ERIN]
    );
    suite.done();
}

/// A handle's referrals name it on the platform its node is bound on,
/// whatever platform a `Referred` names.
#[tokio::test]
async fn a_handles_referrals_name_the_platform_its_node_is_bound_on() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_n", ALICE).await;
    let mut events =
        Referred::paid(BOB, "bob_n", "alice_n", Delivery::Forwarded).events();
    let Some(NamesEvent::Referred {
        referrer_platform_id,
        ..
    }) = events.last_mut()
    else {
        panic!("a referred bind ends with its Referred");
    };
    *referrer_platform_id = KnownPlatform::GitHub.id();
    suite.suite.apply_tx(2, events).await;

    let by_node: HandleReferrals = suite
        .suite
        .pool
        .get(&format!("/v1/referrals/node/{}", node("alice_n")))
        .await
        .answer();
    assert_eq!(by_node.handle.platform, Some(X));
    assert_eq!(by_node.handle.platform_id, Some(X.id()));
    assert_eq!(by_node.handle.handle.as_deref(), Some("alice_n"));
    let [referral] = by_node.referrals.as_slice() else {
        panic!("one referral, not {:?}", by_node.referrals);
    };
    assert_eq!(referral.referrer, by_node.handle);
    suite.done();
}

/// A handle nobody holds keeps its referrals: a retired one's, and the
/// shares held for one no bind ever filed.
#[tokio::test]
async fn a_handle_nobody_holds_lists_its_referrals() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "alice_t", ALICE).await;
    let forwarded = Referred::paid(BOB, "bob_t", "alice_t", Delivery::Forwarded);
    suite.referred(CHAIN, 2, forwarded).await;
    suite
        .suite
        .apply(3, NamesEvent::retire(X, "alice_t", ALICE))
        .await;
    let held = Referred::paid(CAROL, "carol_t", "ghost_t", Delivery::Held);
    suite.referred(CHAIN, 4, held).await;

    // Alice holds nothing now, so her list is empty; the handle's is not.
    assert_eq!(suite.referrals(ALICE).await.referrals, []);
    let retired: HandleReferrals = suite
        .suite
        .pool
        .get("/v1/referrals/handle/x/alice_t")
        .await
        .answer();
    assert_eq!(
        retired
            .referrals
            .iter()
            .map(|r| r.binder)
            .collect::<Vec<_>>(),
        [BOB]
    );
    assert_eq!(retired.handle.handle_node, node("alice_t"));

    let ghost: HandleReferrals = suite
        .suite
        .pool
        .get(&format!("/v1/referrals/node/{}", node("ghost_t")))
        .await
        .answer();
    assert_eq!(ghost.handle.handle_node, node("ghost_t"));
    assert_eq!(ghost.handle.platform_id, None);
    assert_eq!(ghost.handle.handle, None);
    assert_eq!(
        ghost
            .referrals
            .iter()
            .map(|r| (r.binder, r.delivery))
            .collect::<Vec<_>>(),
        [(CAROL, Some(Delivery::Held))]
    );
    assert!(ghost.referrals.iter().all(|r| r.referrer == ghost.handle));
    let by_text: HandleReferrals = suite
        .suite
        .pool
        .get("/v1/referrals/handle/x/ghost_t")
        .await
        .answer();
    assert_eq!(by_text.handle.platform, Some(X));
    assert_eq!(by_text.referrals.len(), 1);
    suite.done();
}

/// A handle nobody ever referred answers an empty list with no next page.
#[tokio::test]
async fn an_unknown_handle_has_no_referrals() {
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    // A first window, so the store answers at all.
    suite.bind(CHAIN, 1, "alice_u", ALICE).await;
    let unknown: HandleReferrals = suite
        .suite
        .pool
        .get("/v1/referrals/handle/x/nobody_u")
        .await
        .answer();
    assert_eq!(unknown.handle.handle_node, node("nobody_u"));
    assert_eq!(unknown.referrals, []);
    assert_eq!(unknown.next, None);
    suite.done();
}

/// A holder's referrals answer pinned wire bytes: a holder of a handle on
/// two chains, with a forwarded, a held, a refused and a self-referred bind.
/// A field's name or order changes them; re-take the hashes only with a
/// wire change the clients take.
#[tokio::test]
async fn a_holders_referrals_answer_pinned_bytes() {
    const KIM: Address = Address::repeat_byte(0x6B);
    // The binders the hashes were taken with; none is read by its address.
    const BOB: Address = Address::repeat_byte(0xB2);
    const CAROL: Address = Address::repeat_byte(0xC3);
    const DAVE: Address = Address::repeat_byte(0xD4);
    let suite = TwoChains::open(&SUITE, CHAIN, OTHER_CHAIN).await;
    suite.bind(CHAIN, 1, "kim_b", KIM).await;
    suite.bind(OTHER_CHAIN, 2, "kim_b", KIM).await;
    let binds = [
        (
            CHAIN,
            Referred::paid(BOB, "bob_b", "kim_b", Delivery::Forwarded),
        ),
        (
            OTHER_CHAIN,
            Referred::paid(CAROL, "carol_b", "kim_b", Delivery::Held),
        ),
        (
            CHAIN,
            Referred::unpaid(DAVE, "dave_b", "kim_b", Outcome::Refused),
        ),
        (
            OTHER_CHAIN,
            Referred::unpaid(KIM, "kim_b2", "kim_b", Outcome::SelfReferral),
        ),
    ];
    for (block, (chain, bind)) in (3u64..).zip(binds) {
        suite.referred(chain, block, bind).await;
    }

    for (path, pinned) in [
        (
            format!("/v1/referrals/address/{KIM}"),
            b256!("a871ea76f9bda779c9097af13e2ca5fe0f0e138ecbd1a56f31e301737b52142d"),
        ),
        (
            format!("/v1/referrals/address/{KIM}?limit=2"),
            b256!("32178b8b1d9e2bcce308e2ba4939424dfc2c2b282f884109ea7cff793b24d65d"),
        ),
    ] {
        let (status, body) = suite.suite.pool.served(&path).await;
        assert!(status.is_success(), "{path}: {status}");
        assert_eq!(
            keccak256(&body),
            pinned,
            "{path}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    suite.done();
}
