//! `GET /v1/stats`, `GET /v1/stats/days` and `GET /v1/history/chain/{chain}`
//! over a journal written through the indexer's apply path: users, links,
//! fees and escrow movements counted per chain, in total and per UTC day,
//! the same whether folded window by window or whole, users counted once
//! across chains in whatever order the chains fold, tokens without a price
//! and fee receivers nobody listed counted together, the fees collected and
//! the referrers' shares of them, 30 days to a page, one answer served until
//! it expires, and one day's events listed page by page. Nothing here is
//! priced: `stats_prices.rs` values tokens.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.
//! The suite's chain is its own; the answer lists every chain the
//! database holds, so it reads only its own. Each test forgets its chain
//! when it ends: the index-plan test plans over what the database holds,
//! and escrow rows left here can tip its plans.

use std::ops::Range;

use alloy::primitives::{
    address,
    Address,
    B256,
    U256,
    U512,
};
use axum::Router;
use sqlx::PgPool;
use tokio::{
    sync::Mutex,
    task::JoinSet,
};
use usernames_core::{
    api::{
        model::{
            Activity,
            AllChainsDay,
            Amount,
            ChainHistory,
            ChainStats,
            DayActivity,
            EscrowActivity,
            FeeIncome,
            FeeSum,
            FeesPaid,
            OtherFees,
            OtherTokens,
            PlatformHandles,
            PlatformLinks,
            RegistrationFees,
            Stats,
            StatsDays,
            TokenFlow,
            TokenFlows,
            TokenValue,
            Usd,
        },
        AppState,
    },
    chain::{
        Splitter,
        Splitters,
    },
    db::{
        sql,
        ChainStore,
        ListedAddress,
        Measure,
        Store,
    },
    events::{
        Delivery,
        EscrowEvent,
        NamesEvent,
        Outcome,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainEntry,
    ChainId,
    Events,
    Seed,
    Sessions,
    StatsRoute,
    Suite,
    Writes,
    SPLITTER,
};

const CHAIN: i64 = ChainId::StatsChain.row();
/// The second chain of the case across chains.
const OTHER_CHAIN: i64 = ChainId::StatsOtherChain.row();

static SUITE: Mutex<()> = Mutex::const_new(());

/// What a build before the fold rule check counts of a journal row.
const EARLIER_FACTS: &str =
    include_str!("fixtures/before_stats_rule/stats_fold_facts.sql");

/// The writes of a build before the fold rule check, which folds by its own
/// rule and claims a chain without the check.
trait EarlierBuild {
    /// Claim `chain` as its start does.
    async fn claim_as_earlier(&self, chain: i64);
    /// Clear the rollups of `chains` and fold each one's whole journal by
    /// its rule, as rollups it folded hold them.
    async fn fold_as_earlier(&self, chains: &[i64]);
    /// Fold the row of `chain` at (`block`, 0) by its rule, as its window
    /// does.
    async fn fold_row_as_earlier(&self, chain: i64, block: i64);
}

impl EarlierBuild for PgPool {
    async fn claim_as_earlier(&self, chain: i64) {
        sqlx::query(include_str!("fixtures/before_stats_rule/claim_chain.sql"))
            .bind(chain)
            .execute(self)
            .await
            .expect("an earlier build's claim");
    }

    async fn fold_as_earlier(&self, chains: &[i64]) {
        let measures: Vec<&str> = Measure::ALL.iter().map(|m| m.as_str()).collect();
        let fold = [sql::STATS_FOLD_PAGE, EARLIER_FACTS, sql::STATS_FOLD].concat();
        let mut tx = self.begin().await.expect("a transaction");
        for &chain in chains {
            sqlx::query(sql::STATS_CLEAR)
                .bind(chain)
                .execute(&mut *tx)
                .await
                .expect("the rollups are cleared");
        }
        for &chain in chains {
            sqlx::query(&fold)
                .bind(chain)
                .bind(&measures)
                .bind(-1i64)
                .bind(-1i64)
                .bind(i64::MAX)
                .bind(i64::MAX)
                .execute(&mut *tx)
                .await
                .expect("an earlier build's fold");
        }
        tx.commit().await.expect("the fold commits");
    }

    async fn fold_row_as_earlier(&self, chain: i64, block: i64) {
        let measures: Vec<&str> = Measure::ALL.iter().map(|m| m.as_str()).collect();
        let fold = [sql::STATS_FOLD_WINDOW, EARLIER_FACTS, sql::STATS_FOLD].concat();
        sqlx::query(&fold)
            .bind(chain)
            .bind(&measures)
            .bind(vec![block])
            .bind(vec![0i64])
            .execute(self)
            .await
            .expect("an earlier build's window fold");
    }
}

const X: KnownPlatform = KnownPlatform::X;
const GITHUB: KnownPlatform = KnownPlatform::GitHub;

/// The chain's own coin, as the escrow names it (EIP-7528).
const NATIVE: Address = address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE");
const USDC: Address = Address::repeat_byte(0x05);

const ALICE: Address = Address::repeat_byte(0xA1);
const BOB: Address = Address::repeat_byte(0xB0);
const DAVE: Address = Address::repeat_byte(0xDA);
const EVE: Address = Address::repeat_byte(0xE0);
const FRANK: Address = Address::repeat_byte(0xF1);
const GRACE: Address = Address::repeat_byte(0x6A);
const SENDER: Address = Address::repeat_byte(0x51);
const PAYER: Address = Address::repeat_byte(0x52);
const SAFE: Address = Address::repeat_byte(0xFE);
/// Wallets on both of the suite's chains, and on no other suite's.
const ROAMER: Address = Address::repeat_byte(0x7C);
const NOMAD: Address = Address::repeat_byte(0x7D);
/// A wallet on no other suite's chains: the users across chains count it
/// once, whatever other suites left behind.
const REFERRER: Address = Address::repeat_byte(0x7B);

const ETHER: u64 = 1_000_000_000_000_000_000;
const FEE: u64 = 3_700_000_000_000_000;
/// The referrer's share of a fee the splitter took.
const SHARE: u64 = FEE / 10 * 3;

/// The suite writes block `n` at unix second `1_700_000_000 + n`: blocks
/// from `IN_A` fall on 2023-11-14 UTC, starting at `DAY_A`, and blocks from
/// `IN_B` on 2023-11-20 UTC, starting at `DAY_B`.
const IN_A: u64 = 10;
const IN_B: u64 = 500_000;
const DAY_A: i64 = 1_699_920_000;
const DAY_B: i64 = 1_700_438_400;

fn node(handle: &str) -> B256 {
    X.handle_node(handle).expect("an X handle")
}

/// The events of the suite's journey, as the contracts emit them.
trait Journey: Sized {
    /// A bind on X and the service fee its transaction paid.
    fn paid_bind(holder: Address, id: &str, handle: &str) -> Vec<Self>;
    /// A bind on X paying its fee to `receiver`.
    fn paid_to(holder: Address, id: &str, handle: &str, receiver: Address) -> Vec<Self>;
    /// A deposit to an X handle nobody holds, in round 0.
    fn deposited(handle: &str, token: Address, sender: Address, amount: u64) -> Self;
    /// The holder's claim of round 0 in one token.
    fn claimed(handle: &str, token: Address, claimer: Address, released: u64) -> Self;
}

impl Journey for NamesEvent {
    fn paid_bind(holder: Address, id: &str, handle: &str) -> Vec<Self> {
        Self::paid_to(holder, id, handle, SAFE)
    }

    fn paid_to(holder: Address, id: &str, handle: &str, receiver: Address) -> Vec<Self> {
        let mut tx = Self::bind(holder, Account(X, id, handle), 1, false);
        tx.push(Self::BindFeePaid {
            authorization_digest: node(handle),
            receiver,
            amount: U256::from(FEE),
        });
        tx
    }

    fn deposited(handle: &str, token: Address, sender: Address, amount: u64) -> Self {
        Self::Escrow(EscrowEvent::Deposited {
            handle_node: node(handle),
            token,
            sender,
            round: U256::ZERO,
            amount: U256::from(amount),
            refundable_at: 1_800_000_000,
            source: None,
            source_fee: U256::ZERO,
        })
    }

    fn claimed(handle: &str, token: Address, claimer: Address, released: u64) -> Self {
        Self::Escrow(EscrowEvent::Claimed {
            handle_node: node(handle),
            token,
            claimer,
            recipient: claimer,
            round: U256::ZERO,
            released: U256::from(released),
            received: U256::from(released),
        })
    }
}

/// A bind on X through the referral splitter that names a referrer.
struct ReferredBind<'a> {
    holder: Address,
    id: &'a str,
    handle: &'a str,
    referrer: &'a str,
    /// Where the escrow put the paid share; none when the binder referred
    /// itself.
    delivery: Option<Delivery>,
}

impl ReferredBind<'_> {
    /// Its events as the transaction logs them: the bind and its fee to the
    /// splitter, then, for a paid share, the escrow's answer to the
    /// splitter's deposit of it, and the `Referred`.
    fn events(&self) -> Vec<NamesEvent> {
        let Self {
            holder,
            id,
            handle,
            referrer,
            delivery,
        } = *self;
        let mut tx = NamesEvent::paid_to(holder, id, handle, SPLITTER);
        let outcome = match delivery {
            Some(Delivery::Forwarded) => {
                tx.push(NamesEvent::Escrow(EscrowEvent::Forwarded {
                    handle_node: node(referrer),
                    token: NATIVE,
                    sender: SPLITTER,
                    holder: REFERRER,
                    amount: U256::from(SHARE),
                    received: U256::from(SHARE),
                    source: None,
                }));
                Outcome::Paid
            }
            Some(_) => {
                tx.push(NamesEvent::deposited(referrer, NATIVE, SPLITTER, SHARE));
                Outcome::Paid
            }
            None => Outcome::SelfReferral,
        };
        tx.push(NamesEvent::Referred {
            referrer_node: node(referrer),
            binder: holder,
            session_id: B256::repeat_byte(0x5E),
            referrer_platform_id: X.id(),
            platform_id: X.id(),
            handle_node: node(handle),
            paid: None,
            fee: U256::from(FEE),
            share: U256::from(SHARE),
            outcome,
        });
        tx
    }
}

fn links(platform: KnownPlatform, count: i64, holders: i64) -> PlatformLinks {
    PlatformLinks {
        platform: Some(platform),
        platform_id: platform.id(),
        count,
        holders,
    }
}

fn flow(token: Address, count: i64, amount: u128, wallets: i64) -> TokenFlow {
    TokenFlow {
        token,
        count,
        amount: U512::from(amount),
        wallets,
        priced: TokenValue::default(),
    }
}

/// `count` fees paid to the listed receiver, none to any other.
fn fees(count: i64) -> RegistrationFees {
    RegistrationFees {
        receivers: vec![FeesPaid {
            receiver: SAFE,
            count,
            amount: U512::from(FEE) * U512::from(count),
        }],
        other: None,
    }
}

/// `count` fees or shares of the chain's coin summing to `amount`,
/// unpriced.
fn fee_sum(count: i64, amount: u64) -> FeeSum {
    FeeSum {
        count,
        amount: Amount {
            amount: U512::from(amount),
            value: None,
            usd: None,
        },
    }
}

/// `count` fees collected, none shared.
fn collected(count: i64) -> FeeIncome {
    FeeIncome {
        collected: fee_sum(count, FEE * count as u64),
        ..FeeIncome::default()
    }
}

/// The suite's listed fee receiver: the fee Safe on its chain.
fn fee_receivers() -> Vec<ListedAddress> {
    vec![ListedAddress {
        chain_id: CHAIN,
        address: SAFE,
    }]
}

/// Per-platform rows in the order the answer lists them: by platform id.
trait ByPlatform {
    fn by_platform(self) -> Self;
}

impl ByPlatform for Vec<PlatformLinks> {
    fn by_platform(mut self) -> Self {
        self.sort_by_key(|links| links.platform_id);
        self
    }
}

impl ByPlatform for Vec<PlatformHandles> {
    fn by_platform(mut self) -> Self {
        self.sort_by_key(|handles| handles.platform_id);
        self
    }
}

/// Flows of unpriced tokens: named ones, and those under `other`.
trait Named {
    fn named(self) -> TokenFlows;
    fn and_other(self, count: i64) -> TokenFlows;
}

impl Named for Vec<TokenFlow> {
    fn named(self) -> TokenFlows {
        TokenFlows {
            tokens: self,
            usd: Usd::default(),
            other: None,
        }
    }

    fn and_other(self, count: i64) -> TokenFlows {
        TokenFlows {
            other: Some(OtherTokens { count }),
            ..self.named()
        }
    }
}

/// One day of an answer across every chain; nothing counted when the day
/// is absent.
trait AllChainsEntry {
    fn on(&self, day: i64) -> AllChainsDay;
}

impl AllChainsEntry for [AllChainsDay] {
    fn on(&self, day: i64) -> AllChainsDay {
        self.iter()
            .find(|entry| entry.day == day)
            .cloned()
            .unwrap_or(AllChainsDay {
                day,
                users: 0,
                new_users: 0,
            })
    }
}

/// Where each entry of a chain history sits: block and log index.
trait Positions {
    fn positions(&self) -> Vec<(i64, i64)>;
}

impl Positions for ChainHistory {
    fn positions(&self) -> Vec<(i64, i64)> {
        self.entries
            .iter()
            .map(|entry| (entry.block_number, entry.log_index))
            .collect()
    }
}

/// A suite's API.
trait Serves {
    /// An API over the suite's database, with its own cache.
    fn api(&self) -> Router;
}

impl Serves for Suite {
    fn api(&self) -> Router {
        AppState::new(Store::new(self.pool.clone())).router()
    }
}

/// Users, links, live handles, fees and every escrow movement add up per
/// chain, over the whole journal and per UTC day: the chain's coin by name,
/// a token without a price under `other`. A deposit to a handle nobody held, claimed by the holder who bound
/// it after, is an onboarding claim; a claim of deposits made before the
/// index's first block is not. A journal written before the rollups adds up
/// the same once its indexer folds it, also when the fold stopped after its
/// first page and a restart folded the rest.
#[tokio::test]
async fn the_journal_adds_up_per_chain_and_day() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    // Day A: a paid link and a free one, then three deposits for dave, who has none.
    suite
        .apply_tx(IN_A, NamesEvent::paid_bind(ALICE, "1", "alice"))
        .await;
    suite
        .apply_tx(
            IN_A + 1,
            NamesEvent::bind(BOB, Account(X, "2", "bob"), 1, false),
        )
        .await;
    for (block, token, sender, amount) in [
        (IN_A + 2, NATIVE, SENDER, ETHER),
        (IN_A + 3, NATIVE, PAYER, 2 * ETHER),
        (IN_A + 4, USDC, SENDER, 1_000),
    ] {
        let deposit = NamesEvent::deposited("dave", token, sender, amount);
        suite.apply(block, deposit).await;
    }
    // Day B: dave links and claims the coin, a send to alice is forwarded,
    // the token deposit is refunded, alice links GitHub and bob's handle is
    // retired; eve links and claims what came before the index started.
    suite
        .apply_tx(IN_B, NamesEvent::paid_bind(DAVE, "4", "dave"))
        .await;
    suite
        .apply(
            IN_B + 1,
            NamesEvent::claimed("dave", NATIVE, DAVE, 3 * ETHER),
        )
        .await;
    let forward = NamesEvent::Escrow(EscrowEvent::Forwarded {
        handle_node: node("alice"),
        token: NATIVE,
        sender: SENDER,
        holder: ALICE,
        amount: U256::from(5u64),
        received: U256::from(5u64),
        source: None,
    });
    suite.apply(IN_B + 2, forward).await;
    let refund = NamesEvent::Escrow(EscrowEvent::Refunded {
        handle_node: node("dave"),
        token: USDC,
        sender: SENDER,
        recipient: SENDER,
        round: U256::ZERO,
        released: U256::from(1_000u64),
        received: U256::from(1_000u64),
    });
    suite.apply(IN_B + 3, refund).await;
    let mut tx = NamesEvent::bind(ALICE, Account(GITHUB, "3", "carol"), 1, false);
    tx.push(NamesEvent::retire(X, "bob", BOB));
    suite.apply_tx(IN_B + 4, tx).await;
    suite
        .apply_tx(
            IN_B + 5,
            NamesEvent::bind(EVE, Account(X, "5", "eve"), 1, false),
        )
        .await;
    suite
        .apply(IN_B + 6, NamesEvent::claimed("eve", NATIVE, EVE, 7))
        .await;

    let api = AppState::new(Store::new(suite.pool.clone()))
        .fee_receivers(fee_receivers())
        .router();
    let stats = api.stats().await;
    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    let ether = u128::from(ETHER);
    let handles = vec![
        PlatformHandles {
            platform: Some(X),
            platform_id: X.id(),
            live: 3,
            holders: 3,
        },
        PlatformHandles {
            platform: Some(GITHUB),
            platform_id: GITHUB.id(),
            live: 1,
            holders: 1,
        },
    ];
    let expected = ChainStats {
        chain_id: CHAIN,
        handles: handles.by_platform(),
        total: Activity {
            users: 6,
            links: vec![links(X, 4, 4), links(GITHUB, 1, 1)].by_platform(),
            registration_fees: fees(2),
            escrow: EscrowActivity {
                deposits: vec![flow(NATIVE, 2, 3 * ether, 2)].and_other(1),
                forwards: vec![flow(NATIVE, 1, 5, 1)].named(),
                claims: vec![flow(NATIVE, 2, 3 * ether + 7, 2)].named(),
                refunds: Vec::new().and_other(1),
            },
            onboarding_claims: vec![flow(NATIVE, 1, 3 * ether, 1)].named(),
            fee_income: collected(2),
        },
        awaiting_claim: FeeSum::default(),
    };
    // Other suites bind on other chains of the shared database, so the
    // accounts over every chain hold at least this chain's: alice, bob, dave
    // and eve on X, alice on GitHub.
    let accounts = |platform: KnownPlatform| {
        stats
            .total
            .accounts
            .iter()
            .find(|row| row.platform_id == platform.id())
            .map(|row| (row.platform, row.accounts))
    };
    assert!(
        matches!(accounts(X), Some((Some(X), n)) if n >= 4),
        "{:?}",
        accounts(X)
    );
    assert!(
        matches!(accounts(GITHUB), Some((Some(GITHUB), n)) if n >= 1),
        "{:?}",
        accounts(GITHUB)
    );
    assert_eq!(stats.chain(CHAIN), expected);
    assert_eq!(
        days,
        [
            DayActivity {
                day: DAY_A,
                new_users: 4,
                activity: Activity {
                    users: 4,
                    links: vec![links(X, 2, 2)],
                    registration_fees: fees(1),
                    escrow: EscrowActivity {
                        deposits: vec![flow(NATIVE, 2, 3 * ether, 2)].and_other(1),
                        ..EscrowActivity::default()
                    },
                    onboarding_claims: TokenFlows::default(),
                    fee_income: collected(1),
                },
            },
            DayActivity {
                day: DAY_B,
                new_users: 2,
                activity: Activity {
                    users: 4,
                    links: vec![links(X, 2, 2), links(GITHUB, 1, 1)].by_platform(),
                    registration_fees: fees(1),
                    escrow: EscrowActivity {
                        deposits: TokenFlows::default(),
                        forwards: vec![flow(NATIVE, 1, 5, 1)].named(),
                        claims: vec![flow(NATIVE, 2, 3 * ether + 7, 2)].named(),
                        refunds: Vec::new().and_other(1),
                    },
                    onboarding_claims: vec![flow(NATIVE, 1, 3 * ether, 1)].named(),
                    fee_income: collected(1),
                },
            },
        ]
    );

    let folded = || {
        AppState::new(Store::new(suite.pool.clone()))
            .fee_receivers(fee_receivers())
            .router()
    };
    suite.store().unfold().await;
    suite.store().fold_one_page(5).await;
    let one_page = folded().stats().await.chain(CHAIN);
    assert_eq!(
        (one_page.total.users, one_page.total.escrow.deposits),
        (4, vec![flow(NATIVE, 2, 3 * ether, 2)].named()),
        "five rows: alice's paid bind, bob's bind and two coin deposits"
    );
    suite.store().writer().await;
    let restarted = folded();
    assert_eq!(restarted.stats().await.chain(CHAIN), expected);
    let days_restarted: Vec<DayActivity> = restarted.days(Some(CHAIN)).await;
    assert_eq!(days_restarted, days);
    suite.store().forget().await;
    suite.done();
}

/// A handle bound once, freed and then sent several deposits is an
/// onboarding when its next holder claims them: the bind before the first
/// deposit counts for nothing, the one after it brought the holder in.
#[tokio::test]
async fn a_freed_handle_onboards_its_next_holder() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    // Day A: frank links "frank", then moves his account to another handle,
    // which frees it; two deposits follow.
    suite
        .apply_tx(
            IN_A,
            NamesEvent::bind(FRANK, Account(X, "7", "frank"), 1, false),
        )
        .await;
    let mut moved = NamesEvent::bind(FRANK, Account(X, "7", "frankie"), 1, false);
    moved.push(NamesEvent::retire(X, "frank", FRANK));
    suite.apply_tx(IN_A + 1, moved).await;
    suite
        .apply(
            IN_A + 2,
            NamesEvent::deposited("frank", NATIVE, SENDER, ETHER),
        )
        .await;
    suite
        .apply(
            IN_A + 3,
            NamesEvent::deposited("frank", NATIVE, PAYER, 2 * ETHER),
        )
        .await;
    // Day B: grace's account takes the handle and claims both.
    suite
        .apply_tx(
            IN_B,
            NamesEvent::bind(GRACE, Account(X, "8", "frank"), 1, false),
        )
        .await;
    suite
        .apply(
            IN_B + 1,
            NamesEvent::claimed("frank", NATIVE, GRACE, 3 * ETHER),
        )
        .await;

    let api = suite.api();
    let chain = api.stats().await.chain(CHAIN);
    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    let grace = || vec![flow(NATIVE, 1, 3 * u128::from(ETHER), 1)].named();
    assert_eq!(chain.total.onboarding_claims, grace());
    let onboarding_on = |day: i64| {
        days.iter()
            .find(|entry| entry.day == day)
            .map(|entry| entry.activity.onboarding_claims.clone())
            .unwrap_or_else(|| panic!("day {day} listed"))
    };
    assert_eq!(onboarding_on(DAY_A), TokenFlows::default());
    assert_eq!(onboarding_on(DAY_B), grace());
    suite.store().forget().await;
    suite.done();
}

/// Anybody can deposit a token they wrote. A thousand of them, and a token
/// without a price, count together under one `other` per kind and day,
/// without an amount, so the answer does not grow with them.
#[tokio::test]
async fn unpriced_tokens_count_together() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let spam = |tokens: Range<u64>| -> Vec<NamesEvent> {
        tokens
            .map(|i| Address::from_word(U256::from(i + 1).into()))
            .map(|token| NamesEvent::deposited("dave", token, SENDER, 1))
            .collect()
    };
    let mut day_a = spam(0..500);
    day_a.push(NamesEvent::deposited("dave", USDC, PAYER, 1_000));
    day_a.push(NamesEvent::deposited("dave", NATIVE, PAYER, ETHER));
    suite.apply_tx(IN_A, day_a).await;
    suite.apply_tx(IN_B, spam(500..1_000)).await;

    let api = suite.api();
    let chain = api.stats().await.chain(CHAIN);
    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    let deposits_on = |day: i64| {
        days.iter()
            .find(|entry| entry.day == day)
            .map(|entry| entry.activity.escrow.deposits.clone())
            .unwrap_or_else(|| panic!("day {day} listed"))
    };
    let coin = || vec![flow(NATIVE, 1, u128::from(ETHER), 1)];
    let other = |count| Some(OtherTokens { count });
    assert_eq!(
        chain.total.escrow.deposits,
        TokenFlows {
            tokens: coin(),
            usd: Usd::default(),
            other: other(1_001),
        }
    );
    assert_eq!(
        deposits_on(DAY_A),
        TokenFlows {
            tokens: coin(),
            usd: Usd::default(),
            other: other(501),
        }
    );
    assert_eq!(
        deposits_on(DAY_B),
        TokenFlows {
            tokens: Vec::new(),
            usd: Usd::default(),
            other: other(500),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A bind may name any fee receiver. A thousand of them count together
/// under one `other` per day and in total, with their amount, beside the
/// receiver the deployment listed, so the answer does not grow with them.
#[tokio::test]
async fn unlisted_fee_receivers_count_together() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let paid = |receivers: Range<u64>| -> Vec<NamesEvent> {
        receivers
            .map(|i| NamesEvent::BindFeePaid {
                authorization_digest: U256::from(i).into(),
                receiver: Address::from_word(U256::from(i + 1).into()),
                amount: U256::from(1u64),
            })
            .collect()
    };
    suite
        .apply_tx(IN_A, NamesEvent::paid_bind(ALICE, "1", "alice"))
        .await;
    suite.apply_tx(IN_A + 1, paid(0..500)).await;
    suite.apply_tx(IN_B, paid(500..1_000)).await;

    let api = AppState::new(Store::new(suite.pool.clone()))
        .fee_receivers(fee_receivers())
        .router();
    let chain = api.stats().await.chain(CHAIN);
    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    let fees_on = |day: i64| {
        days.iter()
            .find(|entry| entry.day == day)
            .map(|entry| entry.activity.registration_fees.clone())
            .unwrap_or_else(|| panic!("day {day} listed"))
    };
    let other = |count: i64| {
        Some(OtherFees {
            count,
            amount: U512::from(count),
        })
    };
    assert_eq!(
        chain.total.registration_fees,
        RegistrationFees {
            other: other(1_000),
            ..fees(1)
        }
    );
    assert_eq!(
        fees_on(DAY_A),
        RegistrationFees {
            other: other(500),
            ..fees(1)
        }
    );
    assert_eq!(
        fees_on(DAY_B),
        RegistrationFees {
            receivers: Vec::new(),
            other: other(500),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A wallet that used two chains counts once across them: in the total, and
/// as new only on the first day it used either, also when the chain that
/// saw it first is folded last. Each chain still counts it as new on its
/// own first day there. Forgetting the chain that saw both first leaves
/// them counted from the other chain's journal, new on its day. The numbers
/// across chains span every chain the database holds, so the test counts
/// what its writes add.
#[tokio::test]
async fn a_wallet_on_two_chains_counts_once_across_them() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = ChainStore::new(suite.pool.clone(), OTHER_CHAIN);
    other.forget().await;
    let other = other.writer().await;
    let then = suite.api();
    let before = then.stats().await;
    let days_before: Vec<AllChainsDay> = then.days(None).await;

    // Roamer is folded in day order, nomad's later day first.
    other
        .apply_tx(
            IN_A,
            NamesEvent::bind(ROAMER, Account(X, "6", "roamer"), 1, false),
        )
        .await;
    suite
        .apply_tx(
            IN_B,
            NamesEvent::bind(ROAMER, Account(X, "6", "roamer"), 1, false),
        )
        .await;
    suite
        .apply_tx(
            IN_B + 1,
            NamesEvent::bind(NOMAD, Account(X, "9", "nomad"), 1, false),
        )
        .await;
    other
        .apply_tx(
            IN_A + 1,
            NamesEvent::bind(NOMAD, Account(X, "9", "nomad"), 1, false),
        )
        .await;
    let now = suite.api();
    let after = now.stats().await;
    let days_after: Vec<AllChainsDay> = now.days(None).await;

    assert_eq!(after.total.users - before.total.users, 2);
    let added = |days: &[AllChainsDay], day: i64| {
        let (added, had) = (days.on(day), days_before.on(day));
        AllChainsDay {
            day,
            users: added.users - had.users,
            new_users: added.new_users - had.new_users,
        }
    };
    assert_eq!(
        added(&days_after, DAY_A),
        AllChainsDay {
            day: DAY_A,
            users: 2,
            new_users: 2,
        }
    );
    assert_eq!(
        added(&days_after, DAY_B),
        AllChainsDay {
            day: DAY_B,
            users: 2,
            new_users: 0,
        }
    );
    let chain = after.chain(CHAIN);
    assert_eq!(chain.total.users, 2);
    let chain_days: Vec<DayActivity> = now.days(Some(CHAIN)).await;
    let day_b = chain_days
        .iter()
        .find(|entry| entry.day == DAY_B)
        .expect("day B listed");
    assert_eq!(day_b.new_users, 2);

    ChainStore::new(suite.pool.clone(), OTHER_CHAIN)
        .forget()
        .await;
    let cleared = suite.api();
    assert_eq!(cleared.stats().await.total.users - before.total.users, 2);
    let days_cleared: Vec<AllChainsDay> = cleared.days(None).await;
    assert_eq!(
        [added(&days_cleared, DAY_A), added(&days_cleared, DAY_B)],
        [
            AllChainsDay {
                day: DAY_A,
                users: 0,
                new_users: 0,
            },
            AllChainsDay {
                day: DAY_B,
                users: 2,
                new_users: 2,
            },
        ]
    );
    suite.store().forget().await;
    suite.done();
}

/// Two chains' windows that bring the same new wallets fold at once: the
/// second waits on the rows the first wrote across chains, then both
/// commit, and each wallet counts once across chains, new on the first
/// chain's day. The numbers across chains span every chain the database
/// holds, so the test counts what its writes add.
#[tokio::test]
async fn two_chains_fold_the_same_new_wallets_at_once() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    // Each chain writes on sessions of its own name, so a wait below is that
    // chain's wait and no other session's.
    const FIRST: &str = "stats: the first chain's window";
    const SECOND: &str = "stats: the second chain's window";
    const HOLD: &str = "stats: the hold of the first chain's users total";
    let first = ChainStore::new(suite.pool.named(FIRST).await, CHAIN)
        .writer()
        .await;
    let other = ChainStore::new(suite.pool.named(SECOND).await, OTHER_CHAIN);
    other.forget().await;
    let second = other.writer().await;
    first
        .apply_tx(
            IN_A,
            NamesEvent::bind(ALICE, Account(X, "1", "alice"), 1, false),
        )
        .await;
    let then = suite.api();
    let before = then.stats().await;
    let days_before: Vec<AllChainsDay> = then.days(None).await;
    let both = || {
        let mut binds = NamesEvent::bind(ROAMER, Account(X, "6", "roamer"), 1, false);
        binds.extend(NamesEvent::bind(NOMAD, Account(X, "9", "nomad"), 1, false));
        binds
    };

    // The first window stops at the chain's users total, which the test
    // holds, after it wrote the wallets across chains; the second waits on
    // those.
    let holding = suite.pool.named(HOLD).await;
    let mut hold = holding.begin().await.expect("a transaction");
    sqlx::query(include_str!("sql/hold_chain_users.sql"))
        .bind(CHAIN)
        .fetch_one(&mut *hold)
        .await
        .expect("the chain's users total is held");
    let first = tokio::spawn(async move { first.apply_tx(IN_B, both()).await });
    suite.pool.waits_on(FIRST, HOLD).await;
    let second = tokio::spawn(async move { second.apply_tx(IN_B, both()).await });
    suite.pool.waits_on(SECOND, FIRST).await;
    hold.rollback().await.expect("the hold ends");
    first.await.expect("the first window commits");
    second.await.expect("the second window commits");

    let now = suite.api();
    let after = now.stats().await;
    let days_after: Vec<AllChainsDay> = now.days(None).await;
    assert_eq!(after.total.users - before.total.users, 2);
    let (added, had) = (days_after.on(DAY_B), days_before.on(DAY_B));
    assert_eq!(
        AllChainsDay {
            day: DAY_B,
            users: added.users - had.users,
            new_users: added.new_users - had.new_users,
        },
        AllChainsDay {
            day: DAY_B,
            users: 2,
            new_users: 2,
        }
    );
    assert_eq!(after.clone().chain(CHAIN).total.users, 3);
    assert_eq!(after.chain(OTHER_CHAIN).total.users, 2);
    ChainStore::new(suite.pool.clone(), OTHER_CHAIN)
        .forget()
        .await;
    suite.store().forget().await;
    suite.done();
}

/// A page of days holds the last 30 unless asked for more, newest first,
/// and hands out where the next one starts while older days remain.
#[tokio::test]
async fn days_come_thirty_to_a_page() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    // One bind a day for 31 days from day A, each by its own account.
    let starts: Vec<i64> = (0..31).map(|day| DAY_A + day * 86_400).collect();
    for day in 0..31u64 {
        let (id, handle) = ((100 + day).to_string(), format!("alice{day}"));
        let bind = NamesEvent::bind(ALICE, Account(X, &id, &handle), 1, false);
        suite.apply_tx(IN_A + day * 86_400, bind).await;
    }

    let api = suite.api();
    let first: StatsDays<DayActivity> =
        api.answer(&format!("/v1/stats/days?chain={CHAIN}")).await;
    let served = |page: &StatsDays<DayActivity>| -> Vec<i64> {
        page.days.iter().map(|entry| entry.day).collect()
    };
    let newest: Vec<i64> = starts.iter().rev().take(30).copied().collect();
    assert_eq!(served(&first), newest);
    let next = first.next.clone().expect("an older day remains");
    let last: StatsDays<DayActivity> = api
        .answer(&format!("/v1/stats/days?chain={CHAIN}&before={next}"))
        .await;
    assert_eq!(served(&last), [DAY_A]);
    assert_eq!(last.next, None);
    suite.store().forget().await;
    suite.done();
}

/// The referral splitter sends every paid share through the escrow: its
/// deposits and forwards count as such, and it counts as no user and among
/// no movement's wallets. A referral and a fee's setting count nowhere: the
/// bind's own fee counts once, as `BindFeePaid`.
#[tokio::test]
async fn the_referral_splitter_is_no_user() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let before = suite.api().stats().await;
    suite
        .apply_tx(
            IN_A,
            NamesEvent::bind(REFERRER, Account(X, "9", "referrer"), 1, false),
        )
        .await;
    let forward = NamesEvent::Escrow(EscrowEvent::Forwarded {
        handle_node: node("referrer"),
        token: NATIVE,
        sender: SPLITTER,
        holder: REFERRER,
        amount: U256::from(5u64),
        received: U256::from(5u64),
        source: None,
    });
    suite.apply(IN_A + 1, forward).await;
    let held = NamesEvent::deposited("dave", NATIVE, SPLITTER, 7);
    suite.apply(IN_A + 2, held).await;
    let own = NamesEvent::Referred {
        referrer_node: node("referrer"),
        binder: REFERRER,
        session_id: B256::repeat_byte(0x5E),
        referrer_platform_id: X.id(),
        platform_id: X.id(),
        handle_node: node("referrer"),
        paid: None,
        fee: U256::from(FEE),
        share: U256::from(3u64),
        outcome: Outcome::SelfReferral,
    };
    suite.apply(IN_B, own).await;
    let price = NamesEvent::BindFeeSet {
        fee: U256::from(FEE),
    };
    suite.apply(IN_B + 1, price).await;
    let source_fee = NamesEvent::SourceFeeSet {
        platform_id: X.id(),
        fee: U256::from(FEE),
    };
    suite.apply(IN_B + 2, source_fee).await;
    let recipient = NamesEvent::SourceFeeRecipientSet {
        recipient: Address::repeat_byte(0x5F),
    };
    suite.apply(IN_B + 3, recipient).await;
    let api = suite.api();
    let after = api.stats().await;
    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;

    assert_eq!(after.total.users - before.total.users, 1);
    let chain = after.chain(CHAIN);
    assert_eq!(chain.total.users, 1);
    assert_eq!(
        chain.total.escrow.deposits,
        vec![flow(NATIVE, 1, 7, 0)].named()
    );
    assert_eq!(
        chain.total.escrow.forwards,
        vec![flow(NATIVE, 1, 5, 0)].named()
    );
    let [day] = days.as_slice() else {
        panic!("one day listed, not {days:?}");
    };
    assert_eq!((day.day, day.activity.users, day.new_users), (DAY_A, 1, 1));
    suite.store().forget().await;
    suite.done();
}

/// A splitter added to one chain's list stays a user on another chain: its
/// sends there are its own, and that chain's rollups read as a fresh fold of
/// its journal reads them.
#[tokio::test]
async fn a_splitter_on_one_chain_is_a_user_on_another() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = ChainStore::new(suite.pool.clone(), OTHER_CHAIN);
    other.forget().await;
    other.writer().await;
    suite
        .apply(IN_A, NamesEvent::deposited("dave", NATIVE, SAFE, 7))
        .await;
    assert_eq!(suite.api().stats().await.chain(CHAIN).total.users, 1);

    let safe = Splitter {
        address: SAFE,
        from_block: 1,
    };
    let added =
        Splitters::try_from(vec![Splitter::from(SPLITTER), safe]).expect("two splitters");
    other.listing(added).await;
    let api = suite.api();
    let listed = api.stats().await.chain(CHAIN);
    let listed_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    suite.store().unfold().await;
    suite.store().writer().await;
    let api = suite.api();
    let fresh = api.stats().await.chain(CHAIN);
    let fresh_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;

    assert_eq!(
        (listed.total.users, &listed.total.escrow.deposits),
        (1, &vec![flow(NATIVE, 1, 7, 1)].named()),
        "the deposit counts, and its sender is a user on this chain"
    );
    assert_eq!(
        listed_days
            .iter()
            .map(|day| day.activity.users)
            .sum::<i64>(),
        1
    );
    assert_eq!(listed, fresh);
    assert_eq!(listed_days, fresh_days);
    other.forget().await;
    suite.store().forget().await;
    suite.done();
}

/// Rollups an earlier fold rule wrote are folded again from the journal at
/// the chain's next start, with no replay: the cursor stays.
#[tokio::test]
async fn an_earlier_fold_rule_folds_again_at_the_next_start() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply(IN_A, NamesEvent::deposited("dave", NATIVE, SAFE, 7))
        .await;
    let api = suite.api();
    let folded = api.stats().await.chain(CHAIN);
    let folded_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    sqlx::query(include_str!("sql/earlier_fold_rule.sql"))
        .bind(CHAIN)
        .execute(&suite.pool)
        .await
        .expect("an earlier rule's rollups");
    assert_eq!(
        suite.api().stats().await.chain(CHAIN).total.users,
        folded.total.users + 1
    );
    let cursor = suite.store().cursor().await.expect("the cursor");

    suite.store().writer().await;
    let api = suite.api();
    let refolded_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    assert_eq!(api.stats().await.chain(CHAIN), folded);
    assert_eq!(refolded_days, folded_days);
    assert_eq!(suite.store().cursor().await.expect("the cursor"), cursor);
    suite.store().forget().await;
    suite.done();
}

/// A restart of a build whose rule the rollups already hold keeps them: it
/// folds nothing again, so a marker the journal lacks stays.
#[tokio::test]
async fn a_restart_under_the_same_rule_keeps_the_rollups() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply(IN_A, NamesEvent::deposited("dave", NATIVE, SAFE, 7))
        .await;
    suite.store().writer().await;
    sqlx::query(include_str!("sql/extra_user.sql"))
        .bind(CHAIN)
        .execute(&suite.pool)
        .await
        .expect("a marker in the rollups");

    suite.store().writer().await;
    suite.store().writer().await;
    assert_eq!(suite.api().stats().await.chain(CHAIN).total.users, 2);
    suite.store().forget().await;
    suite.done();
}

/// After a build that folds by an earlier rule claimed the chain and folded
/// it, the next start folds the journal again, though the chain still names
/// this build's rule: a rollback and a return count as a fresh fold.
#[tokio::test]
async fn a_start_after_an_earlier_build_folds_again() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = ChainStore::new(suite.pool.clone(), OTHER_CHAIN);
    other.forget().await;
    let safe = Splitter {
        address: SAFE,
        from_block: 1,
    };
    other
        .listing(
            Splitters::try_from(vec![Splitter::from(SPLITTER), safe])
                .expect("two splitters"),
        )
        .await;
    suite
        .apply(IN_A, NamesEvent::deposited("dave", NATIVE, SAFE, 7))
        .await;
    assert_eq!(suite.api().stats().await.chain(CHAIN).total.users, 1);

    suite.pool.claim_as_earlier(CHAIN).await;
    suite.pool.fold_as_earlier(&[CHAIN]).await;
    assert_eq!(
        suite.api().stats().await.chain(CHAIN).total.users,
        0,
        "the earlier rule leaves out another chain's splitter"
    );
    suite.store().writer().await;
    let api = suite.api();
    let restarted = api.stats().await.chain(CHAIN);
    let restarted_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    suite.store().unfold().await;
    suite.store().writer().await;
    let api = suite.api();
    let fresh_days: Vec<DayActivity> = api.days(Some(CHAIN)).await;

    assert_eq!(restarted.total.users, 1);
    assert_eq!(restarted, api.stats().await.chain(CHAIN));
    assert_eq!(restarted_days, fresh_days);
    other.forget().await;
    suite.store().forget().await;
    suite.done();
}

/// Chains upgrade one at a time: a row an earlier build folds on a chain not
/// yet upgraded, after another chain was, counts across every chain as a
/// fresh fold counts it once that chain is upgraded too.
#[tokio::test]
async fn chains_upgraded_one_at_a_time_count_as_a_fresh_fold() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let other = ChainStore::new(suite.pool.clone(), OTHER_CHAIN);
    other.forget().await;
    // SAFE is a splitter of this chain and a wallet on the other.
    let listed = || {
        let safe = Splitter {
            address: SAFE,
            from_block: 1,
        };
        Splitters::try_from(vec![Splitter::from(SPLITTER), safe]).expect("two splitters")
    };
    suite
        .store()
        .listing(listed())
        .await
        .apply(IN_A, NamesEvent::deposited("dave", NATIVE, DAVE, 7))
        .await;
    other
        .writer()
        .await
        .apply(IN_A, NamesEvent::deposited("erin", NATIVE, SAFE, 3))
        .await;
    let (on_a, on_b) = (IN_A as i64, IN_B as i64);
    for chain in [CHAIN, OTHER_CHAIN] {
        suite.pool.claim_as_earlier(chain).await;
    }
    suite.pool.fold_as_earlier(&[CHAIN, OTHER_CHAIN]).await;

    suite.store().listing(listed()).await;
    sqlx::query(include_str!("sql/copy_journal_row.sql"))
        .bind(OTHER_CHAIN)
        .bind(on_a)
        .bind(on_b)
        .execute(&suite.pool)
        .await
        .expect("an earlier build's journal row");
    suite.pool.fold_row_as_earlier(OTHER_CHAIN, on_b).await;
    let api = suite.api();
    let behind: Vec<AllChainsDay> = api.days(None).await;
    other.writer().await;
    let api = suite.api();
    let upgraded = api.stats().await.total.users;
    let upgraded_days: Vec<AllChainsDay> = api.days(None).await;
    suite.store().unfold().await;
    other.unfold().await;
    suite.store().listing(listed()).await;
    other.writer().await;
    let api = suite.api();
    let fresh_days: Vec<AllChainsDay> = api.days(None).await;

    assert_eq!(
        upgraded_days.on(DAY_B).users,
        behind.on(DAY_B).users + 1,
        "the earlier rule left SAFE out"
    );
    assert_eq!(upgraded, api.stats().await.total.users);
    assert_eq!(upgraded_days, fresh_days);
    other.forget().await;
    suite.store().forget().await;
    suite.done();
}

/// The fees collected are those paid to a listed receiver or to the chain's
/// referral splitter, gross and counted once, whether the splitter is listed
/// or not; a fee to a receiver nobody listed is not collected. The shares
/// paid on are the paid referrals', on the `Referred`'s day: forwarded to
/// the referrer's holder or escrowed for its node, as the escrow put them at
/// the bind, so a claim later leaves the day as it was. A self-referral's
/// share stays in what was collected. The shares awaiting a claim are the
/// escrowed ones still held now.
#[tokio::test]
async fn fees_collected_and_shares_paid_add_up() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let api = |receivers| {
        AppState::new(Store::new(suite.pool.clone()))
            .fee_receivers(receivers)
            .router()
    };
    let before = api(fee_receivers()).stats().await.total.fee_income;
    // Day A: alice pays the listed Safe; bob binds through the splitter,
    // and his share is forwarded to the referrer's holder.
    suite
        .apply_tx(IN_A, NamesEvent::paid_bind(ALICE, "1", "alice"))
        .await;
    let bob = ReferredBind {
        holder: BOB,
        id: "2",
        handle: "bob",
        referrer: "referrer",
        delivery: Some(Delivery::Forwarded),
    };
    suite.apply_tx(IN_A + 1, bob.events()).await;
    // Day B: dave's and eve's shares are held for nodes nobody holds, and
    // eve's is claimed; frank refers himself; grace pays a receiver nobody
    // listed.
    let dave = ReferredBind {
        holder: DAVE,
        id: "4",
        handle: "dave",
        referrer: "unheld",
        delivery: Some(Delivery::Held),
    };
    suite.apply_tx(IN_B, dave.events()).await;
    let eve = ReferredBind {
        holder: EVE,
        id: "5",
        handle: "eve",
        referrer: "claimed",
        ..dave
    };
    suite.apply_tx(IN_B + 1, eve.events()).await;
    suite
        .apply(
            IN_B + 2,
            NamesEvent::claimed("claimed", NATIVE, GRACE, SHARE),
        )
        .await;
    let frank = ReferredBind {
        holder: FRANK,
        id: "7",
        handle: "frank",
        referrer: "frank",
        delivery: None,
    };
    suite.apply_tx(IN_B + 3, frank.events()).await;
    let stranger = Address::repeat_byte(0x0B);
    let grace = NamesEvent::paid_to(GRACE, "6", "grace", stranger);
    suite.apply_tx(IN_B + 4, grace).await;

    let listed = api(fee_receivers());
    let stats = listed.stats().await;
    let chain = stats.clone().chain(CHAIN);
    let income = FeeIncome {
        collected: fee_sum(5, 5 * FEE),
        forwarded: fee_sum(1, SHARE),
        escrowed: fee_sum(2, 2 * SHARE),
    };
    assert_eq!(chain.total.fee_income, income);
    assert_eq!(chain.awaiting_claim, fee_sum(1, SHARE));
    assert_eq!(
        chain.total.registration_fees,
        RegistrationFees {
            other: Some(OtherFees {
                count: 5,
                amount: U512::from(5 * FEE),
            }),
            ..fees(1)
        },
        "the splitter is named only when listed"
    );
    let across = stats.total.fee_income;
    assert_eq!(across.collected.unpriced - before.collected.unpriced, 5);
    assert_eq!(across.shared.unpriced - before.shared.unpriced, 3);
    let days: Vec<DayActivity> = listed.days(Some(CHAIN)).await;
    let by_day: Vec<_> = days
        .iter()
        .map(|day| (day.day, day.activity.fee_income.clone()))
        .collect();
    assert_eq!(
        by_day,
        [
            (
                DAY_A,
                FeeIncome {
                    collected: fee_sum(2, 2 * FEE),
                    forwarded: fee_sum(1, SHARE),
                    escrowed: FeeSum::default(),
                }
            ),
            (
                DAY_B,
                FeeIncome {
                    collected: fee_sum(3, 3 * FEE),
                    forwarded: FeeSum::default(),
                    escrowed: fee_sum(2, 2 * SHARE),
                }
            ),
        ]
    );

    let splitter = ListedAddress {
        chain_id: CHAIN,
        address: SPLITTER,
    };
    let chain = api(vec![fee_receivers()[0], splitter])
        .stats()
        .await
        .chain(CHAIN);
    assert_eq!(chain.total.fee_income, income);
    assert_eq!(
        chain.total.registration_fees.other,
        Some(OtherFees {
            count: 1,
            amount: U512::from(FEE),
        })
    );
    suite.store().forget().await;
    suite.done();
}

/// A running API serves its answer again, to requests arriving together
/// too, while one started after the journal changed counts the change.
#[tokio::test]
async fn an_answer_is_served_again_until_it_expires() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite
        .apply_tx(
            IN_A,
            NamesEvent::bind(ALICE, Account(X, "1", "alice"), 1, false),
        )
        .await;
    let api = suite.api();
    let first = api.stats().await;
    assert_eq!(first.clone().chain(CHAIN).total.links, [links(X, 1, 1)]);

    suite
        .apply_tx(
            IN_A + 1,
            NamesEvent::bind(BOB, Account(X, "2", "bob"), 1, false),
        )
        .await;
    let mut requests = JoinSet::new();
    for _ in 0..10 {
        let api = api.clone();
        requests.spawn(async move { api.stats().await });
    }
    while let Some(served) = requests.join_next().await {
        assert_eq!(served.expect("a request"), first);
    }

    let restarted: Stats = suite.get("/v1/stats").await.answer();
    assert_eq!(restarted.chain(CHAIN).total.links, [links(X, 2, 2)]);
    suite.store().forget().await;
    suite.done();
}

/// A day's events come newest first, a page at a time, narrowed to a kind, a
/// token or both; the journal's other days and a day with nothing stay out.
#[tokio::test]
async fn a_day_lists_its_events_page_by_page() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mut day_a = Vec::new();
    let bind = NamesEvent::paid_bind(ALICE, "1", "alice");
    day_a.extend((0..bind.len()).map(|log| (IN_A, log)));
    suite.apply_tx(IN_A, bind).await;
    for (block, token) in [(IN_A + 1, NATIVE), (IN_A + 2, USDC)] {
        suite
            .apply(block, NamesEvent::deposited("dave", token, SENDER, 1_000))
            .await;
        day_a.push((block, 0));
    }
    suite
        .apply_tx(IN_B, NamesEvent::paid_bind(DAVE, "4", "dave"))
        .await;
    suite
        .apply(IN_B + 1, NamesEvent::claimed("dave", NATIVE, DAVE, 1_000))
        .await;
    let newest_first = |positions: &[(u64, usize)]| -> Vec<(i64, i64)> {
        positions
            .iter()
            .rev()
            .map(|&(block, log)| (block as i64, log as i64))
            .collect()
    };

    let api = suite.api();
    let history = |query: String| {
        let api = api.clone();
        async move {
            let page: ChainHistory = api
                .answer(&format!("/v1/history/chain/{CHAIN}?{query}"))
                .await;
            page
        }
    };
    let whole = history(format!("day={DAY_A}&limit=100")).await;
    assert_eq!(whole.chain_id, CHAIN);
    assert_eq!(whole.day, Some(DAY_A));
    assert_eq!(whole.positions(), newest_first(&day_a));
    assert_eq!(whole.next, None);

    let mut paged = Vec::new();
    let mut before = String::new();
    loop {
        let page = history(format!("day={DAY_A}&limit=2{before}")).await;
        assert!(page.entries.len() <= 2);
        paged.extend(page.positions());
        match page.next {
            Some(next) => before = format!("&before={next}"),
            None => break,
        }
    }
    assert_eq!(paged, whole.positions());

    let deposits = history(format!("day={DAY_A}&kind=deposited")).await;
    assert_eq!(
        deposits.positions(),
        newest_first(&[(IN_A + 1, 0), (IN_A + 2, 0)])
    );
    let usdc = history(format!("token={USDC}")).await;
    assert_eq!(usdc.positions(), newest_first(&[(IN_A + 2, 0)]));
    let claims = history(format!("day={DAY_B}&kind=claimed&token={NATIVE}")).await;
    assert_eq!(claims.positions(), newest_first(&[(IN_B + 1, 0)]));
    let quiet = history(format!("day={}", DAY_A + 86_400)).await;
    assert_eq!(quiet.positions(), []);
    assert_eq!(quiet.next, None);
    suite.store().forget().await;
    suite.done();
}

/// A fee paid to a referral splitter counts as collected only from the
/// splitter's start: one paid the block before is no income, one paid at
/// the start is.
#[tokio::test]
async fn a_splitters_fees_are_collected_from_its_start() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    suite.store().forget().await;
    let start = Splitter {
        address: SPLITTER,
        from_block: IN_B,
    };
    let writer = suite.store().listing(Splitters::from(start)).await;
    writer
        .apply_tx(IN_B - 1, NamesEvent::paid_to(ALICE, "1", "alice", SPLITTER))
        .await;
    writer
        .apply_tx(IN_B, NamesEvent::paid_to(BOB, "2", "bob", SPLITTER))
        .await;

    let chain = suite.api().stats().await.chain(CHAIN);
    assert_eq!(
        chain.total.fee_income.collected,
        fee_sum(1, FEE),
        "bob's fee, at the start, alone"
    );
    assert_eq!(
        chain.total.registration_fees.other,
        Some(OtherFees {
            count: 2,
            amount: U512::from(2 * FEE),
        }),
        "both fees were paid"
    );
    suite.store().forget().await;
    suite.done();
}
