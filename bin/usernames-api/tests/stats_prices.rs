//! `GET /v1/stats` valued in USD, against a price source on this machine
//! that answers as DefiLlama does, `prices/current/<coins>` and
//! `v2/chains`: a token priced with confidence is named and valued, every
//! other one counts under `other`, each day valued at the same prices, a
//! failed request keeps the last prices and chain list, a chain the list
//! leaves out is not priced, a token priced once keeps its place among
//! the coins asked, fee income is valued at the chain coin's price, and
//! escrow amounts are valued at the prices served, or answer unpriced when
//! the computation fails. A coin with a twin is priced as its twin, on a
//! chain the source does not list. `GET /v1/prices` lists the prices served, and
//! refuses uncached while the computation fails.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.
//! The suite's chain is its own, listed by the source as
//! `TestChain`; each test forgets it when it ends.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        Mutex as StdMutex,
    },
    time::{
        Duration,
        Instant,
        SystemTime,
        UNIX_EPOCH,
    },
};

use alloy::primitives::{
    address,
    Address,
    B256,
    U256,
    U512,
};
use axum::{
    extract::{
        Path,
        State,
    },
    http::StatusCode,
    routing::get,
    Json,
    Router,
};
use serde::Serialize;
use tokio::{
    net::TcpListener,
    sync::Mutex,
    task::JoinHandle,
};
use url::Url;
use usernames_core::{
    api::{
        model::{
            AddressAmounts,
            AddressTotals,
            Amount,
            ChainTotals,
            DayActivity,
            ErrorCode,
            FeeIncome,
            FeeSum,
            HandleAmounts,
            OtherTokens,
            PriceList,
            Stats,
            StatsDays,
            TokenFlow,
            TokenFlows,
            TokenPrice,
            TokenTotals,
            TokenValue,
            Totals,
            Usd,
        },
        AppState,
        PriceSource,
        PriceTwin,
        PriceTwins,
        Prices,
        KEPT_PER_CHAIN,
        STATS_DEADLINE,
        STATS_TTL,
    },
    db::{
        ListedAddress,
        Store,
        CANDIDATES_PER_CHAIN,
    },
    events::{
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
    Log,
    StatsRoute,
    Suite,
    SPLITTER,
};

const CHAIN: i64 = ChainId::StatsPricesChain.row();
/// The suite chain's entry in the source's chain list.
const LISTED_NAME: &str = "TestChain";
/// The suite chain's name in the source's coin ids: the listed name,
/// lowercased.
const CHAIN_NAME: &str = "testchain";

static SUITE: Mutex<()> = Mutex::const_new(());

/// A mainnet chain the source lists, whose coins the suite chain's coins
/// may be priced as.
const MAINNET: i64 = 1;
/// The mainnet chain's entry in the source's chain list.
const MAINNET_LISTED_NAME: &str = "Ethereum";
/// The mainnet chain's name in the source's coin ids.
const MAINNET_NAME: &str = "ethereum";
/// USDC on the mainnet chain, the suite chain's `USDC` twin.
const MAINNET_USDC: Address = Address::repeat_byte(0x15);

/// The chain's own coin, as the escrow names it (EIP-7528).
const NATIVE: Address = address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE");
const USDC: Address = Address::repeat_byte(0x05);
/// Priced, and sorted between `USDC` and `SPAM`.
const DAI: Address = Address::repeat_byte(0x07);
const SPAM: Address = Address::repeat_byte(0x0B);
/// Listed by the deployment, and never moved through the escrow.
const USDT: Address = Address::repeat_byte(0x0D);

const SENDER: Address = Address::repeat_byte(0x51);
const PAYER: Address = Address::repeat_byte(0x52);
/// Owned by this suite alone: totals read every chain.
const HOLDER: Address = Address::repeat_byte(0xA5);

const ETHER: u64 = 1_000_000_000_000_000_000;
const DAY: i64 = 24 * 60 * 60;

/// Unix seconds now.
fn now() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after 1970");
    i64::try_from(since.as_secs()).expect("a unix second")
}

/// A coin as the source answers it.
#[derive(Clone, Serialize)]
struct Coin {
    price: f64,
    decimals: u64,
    symbol: String,
    confidence: f64,
    timestamp: i64,
}

impl Coin {
    /// A coin priced a minute ago, with confidence.
    fn priced(price: f64, decimals: u64, symbol: &str) -> Self {
        Self {
            price,
            decimals,
            symbol: symbol.to_string(),
            confidence: 0.99,
            timestamp: now() - 60,
        }
    }
}

/// The source's answer.
#[derive(Serialize)]
struct Answer {
    coins: BTreeMap<String, Coin>,
}

/// An entry of the source's chain list.
#[derive(Clone, Serialize)]
struct ListedChain {
    #[serde(rename = "chainId")]
    chain_id: i64,
    name: String,
}

/// What the source prices and lists and whether it answers, and the coin
/// ids it was asked for.
#[derive(Default)]
struct Book {
    coins: BTreeMap<String, Coin>,
    chains: Vec<ListedChain>,
    failing: bool,
    chains_failing: bool,
    asked: Vec<String>,
    /// Answered beside the coins asked, whatever was asked.
    unasked: BTreeMap<String, Coin>,
}

/// The source's id of a token on the suite's chain.
fn coin_id(token: Address) -> String {
    coin_id_on(CHAIN_NAME, token)
}

/// The source's id of a token on the chain it names `chain`.
fn coin_id_on(chain: &str, token: Address) -> String {
    let token = if token == NATIVE {
        Address::ZERO
    } else {
        token
    };
    format!("{chain}:{token:#x}")
}

/// `GET /prices/current/<coins>`: the coins the book prices, or a 503
/// while it fails.
async fn answer(
    State(book): State<Arc<StdMutex<Book>>>,
    Path(coins): Path<String>,
) -> Result<Json<Answer>, StatusCode> {
    let mut book = book.lock().expect("the book");
    book.asked.extend(coins.split(',').map(str::to_string));
    let answer = (!book.failing).then(|| Answer {
        coins: coins
            .split(',')
            .filter_map(|id| Some((id.to_string(), book.coins.get(id)?.clone())))
            .chain(book.unasked.clone())
            .collect(),
    });
    drop(book);
    answer.map(Json).ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

/// `GET /v2/chains`: the chains the book lists, or a 503 while the list
/// fails.
async fn chains(
    State(book): State<Arc<StdMutex<Book>>>,
) -> Result<Json<Vec<ListedChain>>, StatusCode> {
    let book = book.lock().expect("the book");
    let chains = (!book.chains_failing).then(|| book.chains.clone());
    drop(book);
    chains.map(Json).ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

/// A price source serving on a port of its own until dropped.
struct MockSource {
    base: Url,
    book: Arc<StdMutex<Book>>,
    server: JoinHandle<()>,
}

impl MockSource {
    /// A source listing the suite's chain.
    async fn start() -> Self {
        let book = Arc::new(StdMutex::new(Book {
            chains: vec![ListedChain {
                chain_id: CHAIN,
                name: LISTED_NAME.to_string(),
            }],
            ..Book::default()
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let addr = listener.local_addr().expect("its address");
        let base = format!("http://{addr}").parse().expect("a URL");
        let app = Router::new()
            .route("/prices/current/{coins}", get(answer))
            .route("/v2/chains", get(chains))
            .with_state(Arc::clone(&book));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serving");
        });
        Self { base, book, server }
    }

    /// The source prices `token` at `coin` from now on.
    fn price(&self, token: Address, coin: Coin) {
        let mut book = self.book.lock().expect("the book");
        book.coins.insert(coin_id(token), coin);
        drop(book);
    }

    /// The source prices `token` on the chain it names `chain` at `coin`
    /// from now on.
    fn price_on(&self, chain: &str, token: Address, coin: Coin) {
        let mut book = self.book.lock().expect("the book");
        book.coins.insert(coin_id_on(chain, token), coin);
        drop(book);
    }

    /// The source answers `coin` under `id` in every answer from now on,
    /// asked or not.
    fn answer_unasked(&self, id: &str, coin: Coin) {
        let mut book = self.book.lock().expect("the book");
        book.unasked.insert(id.to_string(), coin);
        drop(book);
    }

    /// The source answers 503 from now on.
    fn fail(&self) {
        let mut book = self.book.lock().expect("the book");
        book.failing = true;
        drop(book);
    }

    /// The chain list answers 503 from now on.
    fn fail_chains(&self) {
        let mut book = self.book.lock().expect("the book");
        book.chains_failing = true;
        drop(book);
    }

    /// The chain list also names `chain_id` as `name` from now on.
    fn list(&self, chain_id: i64, name: &str) {
        let mut book = self.book.lock().expect("the book");
        book.chains.push(ListedChain {
            chain_id,
            name: name.to_string(),
        });
        drop(book);
    }

    /// The chain list leaves the suite's chain out from now on.
    fn unlist(&self) {
        let mut book = self.book.lock().expect("the book");
        book.chains.clear();
        drop(book);
    }

    /// The coin ids asked since the last call.
    fn asked(&self) -> Vec<String> {
        let mut book = self.book.lock().expect("the book");
        let asked = std::mem::take(&mut book.asked);
        drop(book);
        asked
    }

    /// Prices from this source.
    fn source(&self) -> Arc<Prices> {
        Arc::new(Prices::mock(PriceSource::DefiLlama, &self.base))
    }

    /// Prices from this source, each coin of `twins` asked as its twin.
    fn source_twinned(&self, twins: PriceTwins) -> Arc<Prices> {
        Arc::new(Prices::mock(PriceSource::DefiLlama, &self.base).twins(twins))
    }
}

impl Drop for MockSource {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// The escrow's movements, as the contract emits them.
trait Payment: Sized {
    /// A deposit of `amount` to a handle nobody holds, in round 0.
    fn deposited(token: Address, sender: Address, amount: U256) -> Self;
    /// A send of `amount` straight to the holder.
    fn forwarded(token: Address, sender: Address, amount: U256) -> Self;
}

impl Payment for NamesEvent {
    fn deposited(token: Address, sender: Address, amount: U256) -> Self {
        Self::Escrow(EscrowEvent::Deposited {
            handle_node: KnownPlatform::X.handle_node("dave").expect("a handle"),
            token,
            sender,
            round: U256::ZERO,
            amount,
            refundable_at: 1_800_000_000,
            source: None,
            source_fee: U256::ZERO,
        })
    }

    fn forwarded(token: Address, sender: Address, amount: U256) -> Self {
        Self::Escrow(EscrowEvent::Forwarded {
            handle_node: KnownPlatform::X.handle_node("alice").expect("a handle"),
            token,
            sender,
            holder: HOLDER,
            amount,
            received: amount,
            source: None,
        })
    }
}

fn usd(text: &str) -> Usd {
    text.parse().expect("a USD amount")
}

/// One token's deposits or forwards, one movement by one wallet.
trait Flow {
    /// `amount` of `token`, without a price.
    fn unpriced(token: Address, amount: U512) -> Self;
    /// The same flow valued as `symbol` at `decimals`: `value` after them,
    /// `usd` in USD.
    fn valued(self, symbol: (&str, u8), value: &str, usd: &str) -> Self;
}

impl Flow for TokenFlow {
    fn unpriced(token: Address, amount: U512) -> Self {
        Self {
            token,
            count: 1,
            amount,
            wallets: 1,
            priced: TokenValue::default(),
        }
    }

    fn valued(
        self,
        (symbol, decimals): (&str, u8),
        value: &str,
        usd_value: &str,
    ) -> Self {
        Self {
            priced: TokenValue::of((symbol, decimals), value, usd_value),
            ..self
        }
    }
}

/// A token amount as the source values it.
trait Valued {
    /// `symbol` at `decimals`: `value` after them, `usd` in USD.
    fn of(symbol: (&str, u8), value: &str, usd: &str) -> Self;
}

impl Valued for TokenValue {
    fn of((symbol, decimals): (&str, u8), value: &str, usd_value: &str) -> Self {
        Self {
            symbol: Some(symbol.to_string()),
            decimals: Some(decimals),
            value: Some(value.to_string()),
            usd: Some(usd(usd_value)),
        }
    }
}

/// An escrow answer's amounts, by token.
trait PricedAmounts {
    /// Each token's valuation.
    fn priced(&self) -> BTreeMap<Address, TokenValue>;
}

impl PricedAmounts for HandleAmounts {
    fn priced(&self) -> BTreeMap<Address, TokenValue> {
        self.amounts
            .iter()
            .map(|amount| (amount.token, amount.priced.clone()))
            .collect()
    }
}

impl PricedAmounts for AddressAmounts {
    fn priced(&self) -> BTreeMap<Address, TokenValue> {
        self.amounts
            .iter()
            .map(|amount| (amount.token, amount.priced.clone()))
            .collect()
    }
}

/// The deployment's listed `tokens` on the suite's chain.
fn listed(tokens: &[Address]) -> Vec<ListedAddress> {
    tokens
        .iter()
        .map(|&address| ListedAddress {
            chain_id: CHAIN,
            address,
        })
        .collect()
}

fn ether(tenths: u64) -> U256 {
    U256::from(ETHER / 10 * tenths)
}

/// A token the source prices with confidence is named, its amount after
/// its decimals and in USD, truncated to the cent; each list sums its
/// priced tokens, and the payments across chains sum deposits and
/// forwards. `pricedAt` is the oldest price used.
#[tokio::test]
async fn priced_tokens_are_valued_in_usd() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let ether_price = Coin {
        timestamp: now() - 100,
        ..Coin::priced(2000.5, 18, "ETH")
    };
    let oldest = ether_price.timestamp;
    mock.price(NATIVE, ether_price);
    mock.price(USDC, Coin::priced(0.9998, 6, "USDC"));
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(mock.source())
            .listed_tokens(listed(&[USDC]))
            .router()
    };
    let before = api().stats().await;

    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;
    suite
        .apply(11, NamesEvent::forwarded(NATIVE, SENDER, ether(5)))
        .await;
    let after = api().stats().await;

    let chain = after.clone().chain(CHAIN);
    let usdc = ("USDC", 6);
    let eth = ("ETH", 18);
    assert_eq!(
        chain.total.escrow.deposits,
        TokenFlows {
            tokens: vec![
                TokenFlow::unpriced(USDC, U512::from(1_234_567u64))
                    .valued(usdc, "1.234567", "1.23"),
                TokenFlow::unpriced(NATIVE, ether(15).to()).valued(eth, "1.5", "3000.75"),
            ],
            usd: usd("3001.98"),
            other: Some(OtherTokens { count: 1 }),
        }
    );
    assert_eq!(
        chain.total.escrow.forwards,
        TokenFlows {
            tokens: vec![
                TokenFlow::unpriced(NATIVE, ether(5).to()).valued(eth, "0.5", "1000.25")
            ],
            usd: usd("1000.25"),
            other: None,
        }
    );
    assert_eq!(after.priced_at, Some(oldest));
    assert_eq!(before.total.payments.usd, Usd::default());
    assert_eq!(after.total.payments.usd, usd("4002.23"));
    assert_eq!(
        after.total.payments.unpriced - before.total.payments.unpriced,
        1
    );
    suite.store().forget().await;
    suite.done();
}

/// The fees collected, the shares paid on and those awaiting a claim are
/// valued at the chain coin's price, a sum of none at zero, and the fee
/// income across chains sums them in USD.
#[tokio::test]
async fn fee_income_is_valued_at_the_coins_price() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(mock.source())
            .router()
    };
    let before = api().stats().await.total.fee_income;

    // A bind through the splitter pays it 0.5; the escrow holds the 0.1
    // share for the referrer's node, which nobody holds.
    let x = KnownPlatform::X;
    let bind = vec![
        NamesEvent::BindFeePaid {
            authorization_digest: B256::repeat_byte(0xB1),
            receiver: SPLITTER,
            amount: ether(5),
        },
        NamesEvent::deposited(NATIVE, SPLITTER, ether(1)),
        NamesEvent::Referred {
            referrer_node: x.handle_node("dave").expect("a handle"),
            binder: SENDER,
            session_id: B256::repeat_byte(0x5E),
            referrer_platform_id: x.id(),
            platform_id: x.id(),
            handle_node: x.handle_node("sender").expect("a handle"),
            paid: None,
            fee: ether(5),
            share: ether(1),
            outcome: Outcome::Paid,
        },
    ];
    suite.apply_tx(10, bind).await;
    let after = api().stats().await;

    let valued = |count, amount: U256, value: &str, usd_value: &str| FeeSum {
        count,
        amount: Amount {
            amount: amount.to(),
            value: Some(value.to_string()),
            usd: Some(usd(usd_value)),
        },
    };
    let chain = after.clone().chain(CHAIN);
    assert_eq!(
        chain.total.fee_income,
        FeeIncome {
            collected: valued(1, ether(5), "0.5", "1000.25"),
            forwarded: valued(0, U256::ZERO, "0", "0.00"),
            escrowed: valued(1, ether(1), "0.1", "200.05"),
        }
    );
    assert_eq!(chain.awaiting_claim, valued(1, ether(1), "0.1", "200.05"));
    assert_eq!(
        (before.collected.usd, before.shared.usd),
        (Usd::default(), Usd::default())
    );
    assert_eq!(after.total.fee_income.collected.usd, usd("1000.25"));
    assert_eq!(after.total.fee_income.shared.usd, usd("200.05"));
    suite.store().forget().await;
    suite.done();
}

/// A chain's coin is asked for and priced though the escrow never moved
/// it: the fees collected in it are valued at its price.
#[tokio::test]
async fn a_coin_the_escrow_never_moved_is_priced() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let ether_price = Coin {
        timestamp: now() - 100,
        ..Coin::priced(1680.34, 18, "ETH")
    };
    let priced_at = ether_price.timestamp;
    mock.price(NATIVE, ether_price);
    let fee = U256::from(3_700_000_000_000_000u64);
    for (block, digest) in [(10, 0xB1), (11, 0xB2)] {
        let paid = NamesEvent::BindFeePaid {
            authorization_digest: B256::repeat_byte(digest),
            receiver: SPLITTER,
            amount: fee,
        };
        suite.apply(block, paid).await;
    }

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;

    assert!(mock.asked().contains(&coin_id(NATIVE)));
    assert_eq!(stats.priced_at, Some(priced_at));
    assert_eq!(
        stats.chain(CHAIN).total.fee_income.collected,
        FeeSum {
            count: 2,
            amount: Amount {
                amount: (fee * U256::from(2u64)).to(),
                value: Some("0.0074".to_string()),
                usd: Some(usd("12.43")),
            },
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// `GET /v1/stats/days` names and values each day's tokens as the
/// `/v1/stats` answer being served does, at its prices, and gives its
/// `pricedAt`; asked first, it computes that answer.
#[tokio::test]
async fn days_are_valued_at_the_answers_prices() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    mock.price(USDC, Coin::priced(0.9998, 6, "USDC"));
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router();
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let days: Vec<DayActivity> = api.days(Some(CHAIN)).await;
    let page: StatsDays<DayActivity> =
        api.answer(&format!("/v1/stats/days?chain={CHAIN}")).await;
    let stats = api.stats().await;
    let deposits = TokenFlows {
        tokens: vec![
            TokenFlow::unpriced(USDC, U512::from(1_234_567u64)).valued(
                ("USDC", 6),
                "1.234567",
                "1.23",
            ),
            TokenFlow::unpriced(NATIVE, ether(15).to()).valued(
                ("ETH", 18),
                "1.5",
                "3000.75",
            ),
        ],
        usd: usd("3001.98"),
        other: None,
    };
    assert_eq!(stats.clone().chain(CHAIN).total.escrow.deposits, deposits);
    let [day] = days.as_slice() else {
        panic!("one day recorded: {days:?}");
    };
    assert_eq!(day.activity.escrow.deposits, deposits);
    assert!(stats.priced_at.is_some());
    assert_eq!(page.priced_at, stats.priced_at);
    suite.store().forget().await;
    suite.done();
}

/// A token the source does not know, and one it prices with confidence
/// under 0.9, count under `other`; both were asked, beside the chain's
/// coin.
#[tokio::test]
async fn a_token_without_a_confident_price_counts_under_other() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(
        USDC,
        Coin {
            confidence: 0.5,
            ..Coin::priced(1.0, 6, "USDC")
        },
    );
    let deposits = vec![
        NamesEvent::deposited(USDC, PAYER, U256::from(1_000u64)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;
    let mut asked = mock.asked();
    asked.sort();
    assert_eq!(asked, [coin_id(NATIVE), coin_id(USDC), coin_id(SPAM)]);
    assert_eq!(
        stats.clone().chain(CHAIN).total.escrow.deposits,
        TokenFlows {
            tokens: Vec::new(),
            usd: Usd::default(),
            other: Some(OtherTokens { count: 2 }),
        }
    );
    assert_eq!(stats.priced_at, None);
    suite.store().forget().await;
    suite.done();
}

/// A request that fails keeps the prices the source gave before, and
/// `pricedAt` stays their time.
#[tokio::test]
async fn a_failed_request_keeps_the_last_prices() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let ether_price = Coin::priced(2000.0, 18, "ETH");
    let priced_at = ether_price.timestamp;
    mock.price(NATIVE, ether_price);
    let source = mock.source();
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(10)))
        .await;
    let first = api().stats().await;
    assert_eq!(first.chain(CHAIN).total.escrow.deposits.usd, usd("2000.00"));

    mock.fail();
    suite
        .apply(11, NamesEvent::deposited(NATIVE, PAYER, ether(10)))
        .await;
    let second = api().stats().await;
    assert_eq!(second.priced_at, Some(priced_at));
    assert_eq!(
        second.chain(CHAIN).total.escrow.deposits.usd,
        usd("4000.00")
    );
    suite.store().forget().await;
    suite.done();
}

/// With no price ever given, nothing is valued: the chain's coin is named
/// without a price, every other token counts under `other`, and the answer
/// is still served.
#[tokio::test]
async fn a_failed_first_request_prices_nothing() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    mock.fail();
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(10)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_000u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;
    assert_eq!(stats.priced_at, None);
    assert_eq!(
        stats.chain(CHAIN).total.escrow.deposits,
        TokenFlows {
            tokens: vec![TokenFlow::unpriced(NATIVE, ether(10).to())],
            usd: Usd::default(),
            other: Some(OtherTokens { count: 1 }),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// An escrow amount of a priced token carries its decimals, value and USD,
/// and a listed token or the chain's coin its symbol, at the prices
/// `/v1/stats` serves, and the answer their `pricedAt`; any other token
/// answers raw units.
#[tokio::test]
async fn escrow_amounts_are_valued_at_the_served_prices() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let ether_price = Coin {
        timestamp: now() - 100,
        ..Coin::priced(2000.5, 18, "ETH")
    };
    let oldest = ether_price.timestamp;
    mock.price(NATIVE, ether_price);
    mock.price(USDC, Coin::priced(0.9998, 6, "USDC"));
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router();
    let held: HandleAmounts = api
        .answer(&format!("/v1/escrow/handle/x/dave?chain={CHAIN}"))
        .await;
    assert_eq!(held.priced_at, Some(oldest));
    assert_eq!(
        held.priced(),
        BTreeMap::from([
            (NATIVE, TokenValue::of(("ETH", 18), "1.5", "3000.75")),
            (USDC, TokenValue::of(("USDC", 6), "1.234567", "1.23")),
            (SPAM, TokenValue::default()),
        ])
    );
    // Bound, the same slots are the holder's claim, valued the same way.
    suite
        .apply_tx(
            11,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "901", "dave"),
                5_000,
                false,
            ),
        )
        .await;
    let claimable: AddressAmounts = api
        .answer(&format!("/v1/escrow/claimable/{HOLDER}?chain={CHAIN}"))
        .await;
    assert_eq!(claimable.priced_at, Some(oldest));
    assert_eq!(claimable.priced(), held.priced());
    suite.store().forget().await;
    suite.done();
}

/// An address's totals value each named token at the served prices, the
/// chain's coin first, and sum its USD per chain and across chains; a token
/// nobody prices is not summed.
#[tokio::test]
async fn totals_are_valued_at_the_served_prices() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let ether_price = Coin {
        timestamp: now() - 100,
        ..Coin::priced(2000.5, 18, "ETH")
    };
    let oldest = ether_price.timestamp;
    mock.price(NATIVE, ether_price);
    mock.price(USDC, Coin::priced(0.9998, 6, "USDC"));
    mock.price(DAI, Coin::priced(1.0, 18, "DAI"));
    // DAI is priced but held in no slot: its seek finds nothing, not the
    // spam token above it.
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
        NamesEvent::forwarded(DAI, PAYER, U256::from(3u64)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;
    suite
        .apply_tx(
            11,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "901", "dave"),
                5_000,
                false,
            ),
        )
        .await;

    let totals: AddressTotals = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router()
        .answer(&format!("/v1/escrow/totals/{HOLDER}"))
        .await;
    let held = |amount: U512, value: &str, usd_value: &str| Amount {
        amount,
        value: Some(value.to_string()),
        usd: Some(usd(usd_value)),
    };
    let token =
        |token, (symbol, decimals): (&str, u8), claimable, awaiting| TokenTotals {
            token,
            symbol: Some(symbol.to_string()),
            decimals: Some(decimals),
            claimable,
            awaiting,
            referrals: (token == NATIVE).then(|| Totals {
                claimable: held(U512::ZERO, "0", "0.00"),
                awaiting: held(U512::ZERO, "0", "0.00"),
            }),
        };
    let chain_usd = Totals {
        claimable: usd("3001.98"),
        awaiting: usd("0.00"),
    };
    assert_eq!(
        totals,
        AddressTotals {
            address: HOLDER,
            priced_at: Some(oldest),
            // Other suites leave chains in this database.
            behind: totals.behind.clone(),
            chains: vec![ChainTotals {
                chain_id: CHAIN,
                tokens: vec![
                    token(
                        NATIVE,
                        ("ETH", 18),
                        held(ether(15).to(), "1.5", "3000.75"),
                        held(U512::ZERO, "0", "0.00"),
                    ),
                    token(
                        USDC,
                        ("USDC", 6),
                        held(U512::from(1_234_567u64), "1.234567", "1.23"),
                        held(U512::ZERO, "0", "0.00"),
                    ),
                ],
                usd: chain_usd.clone(),
            }],
            usd: chain_usd,
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A listed token without a price stays in an address's totals: its amount
/// in raw units, no USD, and nothing in the sums. A token the deployment
/// does not list is left out.
#[tokio::test]
async fn a_listed_token_without_a_price_stays_in_the_totals() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.fail();
    let deposits = vec![
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;
    suite
        .apply_tx(
            11,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "901", "dave"),
                5_000,
                false,
            ),
        )
        .await;

    let totals: AddressTotals = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router()
        .answer(&format!("/v1/escrow/totals/{HOLDER}"))
        .await;
    let unpriced = |amount: u64| Amount {
        amount: U512::from(amount),
        value: None,
        usd: None,
    };
    assert_eq!(
        totals,
        AddressTotals {
            address: HOLDER,
            priced_at: None,
            // Other suites leave chains in this database.
            behind: totals.behind.clone(),
            chains: vec![ChainTotals {
                chain_id: CHAIN,
                tokens: vec![TokenTotals {
                    token: USDC,
                    symbol: None,
                    decimals: None,
                    claimable: unpriced(1_234_567),
                    awaiting: unpriced(0),
                    referrals: None,
                }],
                usd: Totals::default(),
            }],
            usd: Totals::default(),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// When the first `/v1/stats` computation fails, no price is held: escrow
/// amounts still answer, in raw units and with no `pricedAt`.
#[tokio::test]
async fn a_failed_stats_computation_leaves_escrow_amounts_unpriced() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(15)))
        .await;
    let mut lock = suite.pool.begin().await.expect("a transaction");
    sqlx::query("LOCK TABLE names.stats_totals IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("the stats rollups locked");

    let held: HandleAmounts = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .stats_timing(Duration::ZERO, Duration::ZERO)
        .router()
        .answer(&format!("/v1/escrow/handle/x/dave?chain={CHAIN}"))
        .await;
    lock.rollback().await.expect("the lock released");
    assert_eq!(held.priced_at, None);
    assert_eq!(
        held.priced(),
        BTreeMap::from([(NATIVE, TokenValue::default())])
    );
    suite.store().forget().await;
    suite.done();
}

/// When a later `/v1/stats` computation fails, the last prices stay in use:
/// the totals answer as before, and `/v1/prices` lists the same prices,
/// which no client keeps.
#[tokio::test]
async fn a_failed_computation_keeps_the_last_prices() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    mock.price(USDC, Coin::priced(0.9998, 6, "USDC"));
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
    ];
    suite.apply_tx(10, deposits).await;
    suite
        .apply_tx(
            11,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "901", "dave"),
                5_000,
                false,
            ),
        )
        .await;
    // No answer is kept, so every request computes. A token both listed and
    // priced counts once.
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .stats_timing(Duration::ZERO, Duration::from_secs(2))
        .router();
    let path = format!("/v1/escrow/totals/{HOLDER}");
    let before: AddressTotals = api.answer(&path).await;
    assert_eq!(before.usd.claimable, usd("3001.98"));
    let (priced, _) = api.cached::<PriceList>("/v1/prices").await;

    let mut lock = suite.pool.begin().await.expect("a transaction");
    sqlx::query("LOCK TABLE names.stats_totals IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("the stats rollups locked");
    let after: AddressTotals = api.answer(&path).await;
    let (held, held_cache) = api.cached::<PriceList>("/v1/prices").await;
    let stats = api.refusal("/v1/stats").await;
    lock.rollback().await.expect("the lock released");
    assert_eq!(
        stats,
        (StatusCode::SERVICE_UNAVAILABLE, ErrorCode::StatsBackingOff)
    );
    assert_eq!(after, before);
    assert_eq!(held.answer(), priced.answer());
    assert_eq!(held_cache.as_deref(), Some("no-store"));
    suite.store().forget().await;
    suite.done();
}

/// While the `/v1/stats` computation fails, a burst of escrow requests
/// waits on one computation, not one each: the requests after it answer
/// unpriced at once.
#[tokio::test]
async fn escrow_requests_wait_on_one_failing_computation() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(15)))
        .await;
    let mut lock = suite.pool.begin().await.expect("a transaction");
    sqlx::query("LOCK TABLE names.stats_totals IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("the stats rollups locked");
    let deadline = Duration::from_secs(1);
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .stats_timing(STATS_TTL, deadline)
        .router();

    let started = Instant::now();
    let path = format!("/v1/escrow/handle/x/dave?chain={CHAIN}");
    let (first, second): (HandleAmounts, HandleAmounts) =
        tokio::join!(api.answer(&path), api.answer(&path));
    let waited = started.elapsed();
    lock.rollback().await.expect("the lock released");
    assert_eq!((first.priced_at, second.priced_at), (None, None));
    assert!(
        waited >= deadline && waited < 2 * deadline,
        "two requests waited {waited:?}"
    );
    // `/v1/stats` and its days read the same backoff, with a code a client
    // retries on.
    for path in ["/v1/stats", "/v1/stats/days"] {
        assert_eq!(
            api.refusal(path).await,
            (StatusCode::SERVICE_UNAVAILABLE, ErrorCode::StatsBackingOff),
            "{path}"
        );
    }
    suite.store().forget().await;
    suite.done();
}

/// A chain list that fails after a good one keeps the chains it named:
/// the chain's tokens are still asked and valued.
#[tokio::test]
async fn a_failed_chain_list_keeps_the_last_one() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.0, 18, "ETH"));
    let source = mock.source();
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(10)))
        .await;
    let first = api().stats().await;
    assert_eq!(first.chain(CHAIN).total.escrow.deposits.usd, usd("2000.00"));

    mock.fail_chains();
    mock.asked();
    suite
        .apply(11, NamesEvent::deposited(NATIVE, PAYER, ether(10)))
        .await;
    let second = api().stats().await;
    assert_eq!(mock.asked(), vec![coin_id(NATIVE)]);
    assert_eq!(
        second.chain(CHAIN).total.escrow.deposits.usd,
        usd("4000.00")
    );
    suite.store().forget().await;
    suite.done();
}

/// A chain the source's list stops naming is not priced: nothing of it is
/// asked, and its coin and tokens priced before read unpriced.
#[tokio::test]
async fn a_chain_the_list_leaves_out_is_not_priced() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.0, 18, "ETH"));
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    let source = mock.source();
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(10)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_000_000u64)),
    ];
    suite.apply_tx(10, deposits).await;
    let listed = api().stats().await;
    assert_eq!(
        listed.chain(CHAIN).total.escrow.deposits.usd,
        usd("2001.00")
    );

    mock.unlist();
    mock.asked();
    let unlisted = api().stats().await;
    assert_eq!(mock.asked(), Vec::<String>::new());
    assert_eq!(unlisted.priced_at, None);
    assert_eq!(
        unlisted.chain(CHAIN).total.escrow.deposits,
        TokenFlows {
            tokens: vec![TokenFlow::unpriced(NATIVE, ether(10).to())],
            usd: Usd::default(),
            other: Some(OtherTokens { count: 1 }),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A price older than a day values nothing: the token reads unpriced
/// rather than stale.
#[tokio::test]
async fn a_price_older_than_a_day_is_not_used() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(
        NATIVE,
        Coin {
            timestamp: now() - DAY - 60,
            ..Coin::priced(2000.0, 18, "ETH")
        },
    );
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(10)))
        .await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;
    assert_eq!(stats.priced_at, None);
    assert_eq!(
        stats.chain(CHAIN).total.escrow.deposits.tokens,
        [TokenFlow::unpriced(NATIVE, ether(10).to())]
    );
    suite.store().forget().await;
    suite.done();
}

/// A price dated more than five minutes past the API's clock values
/// nothing and logs a warning naming the coin, and one a minute ahead still
/// values: the two clocks differ by seconds. A coin the source answers
/// unasked is never logged, so its key writes nothing of its own. No other
/// test here dates a price ahead, so this one alone reaches the warning's
/// callsite.
#[tokio::test]
async fn a_price_dated_ahead_of_the_clock_is_not_used() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let log = Log::default();
    let logging = tracing::subscriber::set_default(log.subscriber(tracing::Level::WARN));
    let mock = MockSource::start().await;
    mock.price(
        NATIVE,
        Coin {
            timestamp: now() + 10 * 60,
            ..Coin::priced(2000.0, 18, "ETH")
        },
    );
    mock.answer_unasked(
        "unasked\nFORGED ERROR a line of the source's own",
        Coin {
            timestamp: now() + 10 * 60,
            ..Coin::priced(1.0, 18, "X")
        },
    );
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(10)))
        .await;
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(mock.source())
            .router()
    };

    let ahead = api().stats().await;
    assert_eq!(ahead.priced_at, None);
    assert_eq!(
        ahead.chain(CHAIN).total.escrow.deposits.tokens,
        [TokenFlow::unpriced(NATIVE, ether(10).to())]
    );

    mock.price(
        NATIVE,
        Coin {
            timestamp: now() + 60,
            ..Coin::priced(2000.0, 18, "ETH")
        },
    );
    let close = api().stats().await;
    assert_eq!(close.chain(CHAIN).total.escrow.deposits.usd, usd("2000.00"));
    drop(logging);
    let log = log.text();
    let native: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("price dated past the clock"))
        .filter(|line| line.contains(&coin_id(NATIVE)))
        .collect();
    assert_eq!(native.len(), 1, "{log}");
    assert!(!log.contains("FORGED"), "{log}");
    suite.store().forget().await;
    suite.done();
}

/// A chain name the source's list gives two chain ids prices neither: the
/// source answers it as one chain, so nothing is asked under it.
#[tokio::test]
async fn a_name_two_chains_share_prices_neither() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.0, 18, "ETH"));
    mock.list(CHAIN + 1, CHAIN_NAME);
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(10)))
        .await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;
    assert_eq!(mock.asked(), Vec::<String>::new());
    assert_eq!(stats.priced_at, None);
    assert_eq!(
        stats.chain(CHAIN).total.escrow.deposits.tokens,
        [TokenFlow::unpriced(NATIVE, ether(10).to())]
    );
    suite.store().forget().await;
    suite.done();
}

/// Each chain asks prices for its coin, the tokens it kept, and at most
/// [`CANDIDATES_PER_CHAIN`] others, the most moved first. A token priced
/// once stays asked: tokens anybody writes and moves more cannot push it
/// out.
#[tokio::test]
async fn a_token_priced_before_keeps_its_place() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    let source = mock.source();
    let api = |source: &Arc<Prices>| {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(source))
            .router()
    };
    suite
        .apply(10, NamesEvent::deposited(USDC, PAYER, U256::from(1_000u64)))
        .await;
    let first = api(&source).stats().await;
    assert_eq!(first.chain(CHAIN).total.escrow.deposits.usd, usd("0.00"));
    assert_eq!(mock.asked(), [coin_id(NATIVE), coin_id(USDC)]);

    let spam = (0..=CANDIDATES_PER_CHAIN as u64)
        .map(|i| Address::from_word(U256::from(1_000 + i).into()))
        .flat_map(|token| {
            [
                NamesEvent::deposited(token, SENDER, U256::from(1u64)),
                NamesEvent::deposited(token, SENDER, U256::from(1u64)),
            ]
        })
        .collect();
    suite.apply_tx(11, spam).await;

    let kept = api(&source).stats().await;
    let asked = mock.asked();
    assert!(asked.contains(&coin_id(USDC)), "{asked:?}");
    assert_eq!(asked.len() as i64, 1 + 1 + CANDIDATES_PER_CHAIN);
    let named: Vec<Address> = kept
        .chain(CHAIN)
        .total
        .escrow
        .deposits
        .tokens
        .iter()
        .map(|flow| flow.token)
        .collect();
    assert_eq!(named, [USDC]);

    let fresh = api(&mock.source()).stats().await;
    let asked = mock.asked();
    assert!(!asked.contains(&coin_id(USDC)), "{asked:?}");
    assert_eq!(asked.len() as i64, 1 + CANDIDATES_PER_CHAIN);
    assert!(fresh.chain(CHAIN).total.escrow.deposits.tokens.is_empty());
    suite.store().forget().await;
    suite.done();
}

/// A token's value past the arithmetic, or decimals past it, leaves the
/// token unpriced under `other` and the answer served: anybody chooses an amount, and the
/// source chooses a price and decimals.
#[tokio::test]
async fn a_value_past_the_arithmetic_leaves_its_token_unpriced() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1e60, 0, "HUGE"));
    mock.price(SPAM, Coin::priced(1.0, 255, "WIDE"));
    let deposits = vec![
        NamesEvent::deposited(USDC, PAYER, U256::MAX),
        NamesEvent::deposited(SPAM, SENDER, U256::from(1u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .router()
        .stats()
        .await;
    assert_eq!(
        stats.chain(CHAIN).total.escrow.deposits,
        TokenFlows {
            tokens: Vec::new(),
            usd: Usd::default(),
            other: Some(OtherTokens { count: 2 }),
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A symbol is its creator's text: a listed token's one past 32 characters
/// is not served, and the token is still valued.
#[tokio::test]
async fn a_long_symbol_is_not_served() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1.0, 6, &"U".repeat(33)));
    suite
        .apply(
            10,
            NamesEvent::deposited(USDC, PAYER, U256::from(2_500_000u64)),
        )
        .await;

    let stats = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router()
        .stats()
        .await;
    let flows = stats.chain(CHAIN).total.escrow.deposits;
    assert_eq!(flows.tokens[0].priced.symbol, None);
    assert_eq!(flows.tokens[0].priced.usd, Some(usd("2.50")));
    suite.store().forget().await;
    suite.done();
}

/// Spam tokens, which anyone can deposit, moved more each round, n per round.
fn spam(from: u64, count: u64) -> Vec<NamesEvent> {
    (from..from + count)
        .map(|i| Address::from_word(U256::from(i).into()))
        .flat_map(|token| {
            [
                NamesEvent::deposited(token, SENDER, U256::from(1u64)),
                NamesEvent::deposited(token, SENDER, U256::from(1u64)),
            ]
        })
        .collect()
}

/// Dust of tokens the source prices joins the kept tokens 40 per
/// computation, but each chain keeps only the [`KEPT_PER_CHAIN`] that moved
/// the most USD: a token with real volume stays named, and the coins asked
/// stop growing at the chain's coin, the kept and the new.
#[tokio::test]
async fn priced_dust_cannot_grow_the_tokens_asked() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    let dust = 2_000..2_000 + 3 * CANDIDATES_PER_CHAIN as u64 + 30;
    for i in dust.clone() {
        let token = Address::from_word(U256::from(i).into());
        mock.price(token, Coin::priced(1.0, 6, "DUST"));
    }
    let source = mock.source();
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    let paid = NamesEvent::deposited(USDC, PAYER, U256::from(1_000_000_000u64));
    suite.apply(10, paid).await;
    api().stats().await;
    mock.asked();
    suite
        .apply_tx(11, spam(dust.start, dust.end - dust.start))
        .await;

    let mut asked = Vec::new();
    let mut named = Vec::new();
    for _ in 0..5 {
        let stats = api().stats().await;
        asked.push(mock.asked().len());
        named = stats
            .chain(CHAIN)
            .total
            .escrow
            .deposits
            .tokens
            .iter()
            .map(|flow| flow.token)
            .collect();
    }
    let (coin, new) = (1, CANDIDATES_PER_CHAIN as usize);
    assert_eq!(
        asked,
        [
            coin + 1 + new,
            coin + 1 + 2 * new,
            coin + 1 + 3 * new,
            coin + KEPT_PER_CHAIN + new,
            coin + KEPT_PER_CHAIN + new
        ]
    );
    assert_eq!(named.len(), KEPT_PER_CHAIN);
    assert!(named.contains(&USDC), "{named:?}");
    suite.store().forget().await;
    suite.done();
}

/// A kept token answered once without confidence is not valued that
/// round, stays asked, and is valued again once the source is confident.
#[tokio::test]
async fn a_confidence_dip_keeps_a_token_asked() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    let source = mock.source();
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    let usdc_named = |stats: Stats| {
        stats
            .chain(CHAIN)
            .total
            .escrow
            .deposits
            .tokens
            .iter()
            .any(|flow| flow.token == USDC)
    };
    suite
        .apply(10, NamesEvent::deposited(USDC, PAYER, U256::from(1_000u64)))
        .await;
    assert!(usdc_named(api().stats().await));
    suite
        .apply_tx(11, spam(3_000, CANDIDATES_PER_CHAIN as u64 + 1))
        .await;
    mock.asked();

    mock.price(
        USDC,
        Coin {
            confidence: 0.5,
            ..Coin::priced(1.0, 6, "USDC")
        },
    );
    assert!(!usdc_named(api().stats().await));
    assert!(mock.asked().contains(&coin_id(USDC)));

    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    assert!(usdc_named(api().stats().await));
    assert!(mock.asked().contains(&coin_id(USDC)));
    suite.store().forget().await;
    suite.done();
}

/// `GET /v1/prices` lists each coin the served totals are valued at, by
/// token, at its USD price per whole token; a token without a confident
/// price is absent, and one the deployment does not list carries no
/// symbol. Clients may keep the answer for the stats' time to live.
#[tokio::test]
async fn prices_list_the_coins_the_totals_are_valued_at() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let priced_at = now() - 60;
    let at = |coin: Coin| Coin {
        timestamp: priced_at,
        ..coin
    };
    mock.price(NATIVE, at(Coin::priced(2000.5, 18, "ETH")));
    mock.price(USDC, at(Coin::priced(0.9998, 6, "USDC")));
    mock.price(DAI, at(Coin::priced(1.2e-5, 18, "DAI")));
    mock.price(
        SPAM,
        Coin {
            confidence: 0.5,
            ..Coin::priced(3.0, 18, "SPAM")
        },
    );
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(15)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_234_567u64)),
        NamesEvent::deposited(DAI, PAYER, ether(10)),
        NamesEvent::deposited(SPAM, SENDER, U256::from(5u64)),
    ];
    suite.apply_tx(10, deposits).await;

    let (reply, cache_control) = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router()
        .cached::<PriceList>("/v1/prices")
        .await;
    let price = |token, symbol: Option<&str>, decimals, usd: &str| TokenPrice {
        chain_id: CHAIN,
        token,
        symbol: symbol.map(str::to_string),
        decimals,
        price_usd: usd.parse().expect("a price"),
        priced_at,
    };
    assert_eq!(
        reply.answer(),
        PriceList {
            prices: vec![
                price(USDC, Some("USDC"), 6, "0.9998"),
                price(DAI, None, 18, "0.000012"),
                price(NATIVE, Some("ETH"), 18, "2000.5"),
            ],
        }
    );
    assert_eq!(cache_control.as_deref(), Some("public, max-age=300"));
    suite.store().forget().await;
    suite.done();
}

/// The source's symbol is served for a listed token and a chain's own coin
/// alone: a token the deployment does not list carries none in
/// `/v1/prices`, `/v1/stats`, `/v1/escrow/totals` or a paged escrow list,
/// whatever its creator named it, and is valued all the same.
#[tokio::test]
async fn a_symbol_names_only_a_listed_token_or_a_chains_own_coin() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.0, 18, "ETH"));
    mock.price(USDC, Coin::priced(1.0, 6, "USDC"));
    mock.price(
        DAI,
        Coin::priced(1.0, 6, "\u{FF35}\u{FF33}\u{FF24}\u{FF23}"),
    );
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(10)),
        NamesEvent::deposited(USDC, PAYER, U256::from(2_000_000u64)),
        NamesEvent::deposited(DAI, PAYER, U256::from(3_000_000u64)),
    ];
    suite.apply_tx(10, deposits).await;
    suite
        .apply_tx(
            11,
            NamesEvent::bind(
                HOLDER,
                Account(KnownPlatform::X, "901", "dave"),
                5_000,
                false,
            ),
        )
        .await;
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(listed(&[USDC]))
        .router();

    let stats = api.stats().await;
    let (prices, _) = api.cached::<PriceList>("/v1/prices").await;
    let totals: AddressTotals = api.answer(&format!("/v1/escrow/totals/{HOLDER}")).await;
    let handle: HandleAmounts = api
        .answer(&format!("/v1/escrow/handle/x/dave?chain={CHAIN}"))
        .await;

    let named = BTreeMap::from([
        (USDC, Some("USDC".to_string())),
        (DAI, None),
        (NATIVE, Some("ETH".to_string())),
    ]);
    let flows: BTreeMap<Address, Option<String>> = stats
        .chain(CHAIN)
        .total
        .escrow
        .deposits
        .tokens
        .into_iter()
        .map(|flow| (flow.token, flow.priced.symbol))
        .collect();
    assert_eq!(flows, named);
    let priced: BTreeMap<Address, Option<String>> = prices
        .answer()
        .prices
        .into_iter()
        .map(|price| (price.token, price.symbol))
        .collect();
    assert_eq!(priced, named);
    let held: BTreeMap<Address, Option<String>> = totals
        .chains
        .into_iter()
        .flat_map(|chain| chain.tokens)
        .map(|token| (token.token, token.symbol))
        .collect();
    assert_eq!(held, named);
    let paged: BTreeMap<Address, Option<String>> = handle
        .priced()
        .into_iter()
        .map(|(token, value)| (token, value.symbol))
        .collect();
    assert_eq!(paged, named);
    assert_eq!(
        totals.usd.claimable,
        usd("2005.00"),
        "the unlisted token is valued without a symbol"
    );
    suite.store().forget().await;
    suite.done();
}

/// A token the deployment lists is asked a price for and served by
/// `GET /v1/prices` though the escrow never moved it; `/v1/stats` names no
/// flow of it, since there is none.
#[tokio::test]
async fn a_listed_token_the_escrow_never_moved_is_priced() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    let priced_at = now() - 60;
    mock.price(
        USDT,
        Coin {
            timestamp: priced_at,
            ..Coin::priced(0.9997, 6, "USDT")
        },
    );
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .listed_tokens(vec![ListedAddress {
            chain_id: CHAIN,
            address: USDT,
        }])
        .router();

    let (reply, _) = api.cached::<PriceList>("/v1/prices").await;
    let stats = api.stats().await;

    assert!(mock.asked().contains(&coin_id(USDT)));
    assert_eq!(
        reply.answer(),
        PriceList {
            prices: vec![TokenPrice {
                chain_id: CHAIN,
                token: USDT,
                symbol: Some("USDT".to_string()),
                decimals: 6,
                price_usd: "0.9997".parse().expect("a price"),
                priced_at,
            }],
        }
    );
    assert!(stats.chain(CHAIN).total.escrow.deposits.tokens.is_empty());
    suite.store().forget().await;
    suite.done();
}

/// Without a price source the list is empty, and clients keep it for the
/// time to live the API runs with.
#[tokio::test]
async fn prices_are_kept_for_the_stats_time_to_live() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let (reply, cache_control) = AppState::new(Store::new(suite.pool.clone()))
        .stats_timing(Duration::from_secs(90), STATS_DEADLINE)
        .router()
        .cached::<PriceList>("/v1/prices")
        .await;
    assert_eq!(reply.answer(), PriceList { prices: vec![] });
    assert_eq!(cache_control.as_deref(), Some("public, max-age=90"));
    suite.done();
}

/// While the stats computation fails and no price is held, `GET /v1/prices`
/// refuses in the error envelope, never with an empty list, and no client
/// keeps the refusal.
#[tokio::test]
async fn a_failed_computation_refuses_prices_uncached() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.price(NATIVE, Coin::priced(2000.5, 18, "ETH"));
    suite
        .apply(10, NamesEvent::deposited(NATIVE, SENDER, ether(15)))
        .await;
    let mut lock = suite.pool.begin().await.expect("a transaction");
    sqlx::query("LOCK TABLE names.stats_totals IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("the stats rollups locked");
    let api = AppState::new(Store::new(suite.pool.clone()))
        .pricing(mock.source())
        .stats_timing(STATS_TTL, Duration::from_secs(1))
        .router();

    let (failed, failed_cache) = api.cached::<PriceList>("/v1/prices").await;
    let (backing_off, backing_off_cache) = api.cached::<PriceList>("/v1/prices").await;
    lock.rollback().await.expect("the lock released");
    assert_eq!(
        failed.refusal(),
        (StatusCode::SERVICE_UNAVAILABLE, ErrorCode::Busy)
    );
    assert_eq!(
        backing_off.refusal(),
        (StatusCode::SERVICE_UNAVAILABLE, ErrorCode::StatsBackingOff)
    );
    assert_eq!(failed_cache.as_deref(), Some("no-store"));
    assert_eq!(backing_off_cache.as_deref(), Some("no-store"));
    suite.store().forget().await;
    suite.done();
}

/// A coin with a twin is priced as its twin on a chain the source does not
/// list: the source is asked for the twin's id, and `/v1/prices` and
/// `/v1/stats` serve the price under the coin's own key, with the coin's
/// symbol rule. A coin without a twin on that chain is not priced, though
/// the source prices the same address on the twin's chain.
#[tokio::test]
async fn a_twinned_coin_is_priced_as_its_twin() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.unlist();
    mock.list(MAINNET, MAINNET_LISTED_NAME);
    let priced_at = now() - 60;
    let at = |coin: Coin| Coin {
        timestamp: priced_at,
        ..coin
    };
    mock.price_on(MAINNET_NAME, NATIVE, at(Coin::priced(2000.0, 18, "ETH")));
    mock.price_on(MAINNET_NAME, MAINNET_USDC, at(Coin::priced(1.0, 6, "USDC")));
    mock.price_on(MAINNET_NAME, DAI, at(Coin::priced(1.0, 18, "DAI")));
    let twin = |coin, twin| PriceTwin {
        coin: ListedAddress {
            chain_id: CHAIN,
            address: coin,
        },
        twin: ListedAddress {
            chain_id: MAINNET,
            address: twin,
        },
    };
    let twins =
        PriceTwins::of([twin(NATIVE, NATIVE), twin(USDC, MAINNET_USDC)]).expect("twins");
    let source = mock.source_twinned(twins);
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .listed_tokens(listed(&[USDC]))
            .router()
    };
    let deposits = vec![
        NamesEvent::deposited(NATIVE, SENDER, ether(10)),
        NamesEvent::deposited(USDC, PAYER, U256::from(1_000_000u64)),
        NamesEvent::deposited(DAI, PAYER, ether(10)),
    ];
    suite.apply_tx(10, deposits).await;

    let stats = api().stats().await;
    let mut asked = mock.asked();
    asked.sort();
    assert_eq!(
        asked,
        [
            coin_id_on(MAINNET_NAME, NATIVE),
            coin_id_on(MAINNET_NAME, MAINNET_USDC),
        ]
    );
    let deposits = &stats.chain(CHAIN).total.escrow.deposits;
    assert_eq!(deposits.usd, usd("2001.00"));
    assert_eq!(deposits.other, Some(OtherTokens { count: 1 }));

    let (reply, _) = api().cached::<PriceList>("/v1/prices").await;
    let price = |token, symbol: &str, decimals, usd: &str| TokenPrice {
        chain_id: CHAIN,
        token,
        symbol: Some(symbol.to_string()),
        decimals,
        price_usd: usd.parse().expect("a price"),
        priced_at,
    };
    assert_eq!(
        reply.answer(),
        PriceList {
            prices: vec![
                price(USDC, "USDC", 6, "1"),
                price(NATIVE, "ETH", 18, "2000"),
            ],
        }
    );
    suite.store().forget().await;
    suite.done();
}

/// A twinned coin is priced only while the source lists its twin's chain:
/// once the list leaves it out, the coin is forgotten and unpriced at once,
/// as a coin on any unlisted chain is.
#[tokio::test]
async fn a_twin_whose_chain_leaves_the_list_prices_nothing() {
    let suite = Suite::open(&SUITE, CHAIN).await;
    let mock = MockSource::start().await;
    mock.unlist();
    mock.list(MAINNET, MAINNET_LISTED_NAME);
    mock.price_on(MAINNET_NAME, NATIVE, Coin::priced(2000.0, 18, "ETH"));
    let twins = PriceTwins::of([PriceTwin {
        coin: ListedAddress {
            chain_id: CHAIN,
            address: NATIVE,
        },
        twin: ListedAddress {
            chain_id: MAINNET,
            address: NATIVE,
        },
    }])
    .expect("twins");
    let source = mock.source_twinned(twins);
    let api = || {
        AppState::new(Store::new(suite.pool.clone()))
            .pricing(Arc::clone(&source))
            .router()
    };
    suite
        .apply_tx(10, vec![NamesEvent::deposited(NATIVE, SENDER, ether(10))])
        .await;
    let listed = api().stats().await;
    assert_eq!(
        listed.chain(CHAIN).total.escrow.deposits.usd,
        usd("2000.00")
    );

    mock.unlist();
    mock.asked();
    let unlisted = api().stats().await;
    assert_eq!(mock.asked(), Vec::<String>::new());
    assert_eq!(unlisted.priced_at, None);
    assert_eq!(
        unlisted.chain(CHAIN).total.escrow.deposits,
        TokenFlows {
            tokens: vec![TokenFlow::unpriced(NATIVE, ether(10).to())],
            usd: Usd::default(),
            other: None,
        }
    );
    suite.store().forget().await;
    suite.done();
}
