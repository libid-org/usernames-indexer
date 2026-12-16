//! `GET /v1/balances/{address}` against a server on this machine that
//! answers as Alchemy's Token Balances By Wallet and as DefiLlama's prices
//! do: a covered chain lists its coin and the tokens `/v1/stats` prices, a
//! chain without a network is `notCovered`, a failed network or call is
//! `failed` and served uncached, no key or a spent budget is `unavailable`
//! with no call, pages stop at their limit and at the answer's deadline,
//! each client spends its own share, and the outgoing call carries none of
//! the visitor's headers.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it.

use std::{
    collections::{
        BTreeMap,
        HashMap,
    },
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
    U512,
};
use axum::{
    body::Body,
    extract::{
        Path,
        State,
    },
    http::{
        header::CACHE_CONTROL,
        HeaderMap,
        Request,
        StatusCode,
    },
    routing::{
        get,
        post,
    },
    Json,
    Router,
};
use clap::Parser;
use http_body_util::BodyExt;
use prometheus_client::registry::Registry;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::{
    net::TcpListener,
    sync::Mutex,
    task::JoinHandle,
};
use tower::ServiceExt;
use url::Url;
use usernames_api::{
    Config,
    Exporter,
};
use usernames_core::{
    api::{
        balances::{
            alchemy::{
                Alchemy,
                NetworkPair,
                Networks,
            },
            Balances,
            Limits,
        },
        model::{
            AddressBalances,
            Amount,
            BalanceStatus,
            ChainBalances,
            ErrorBody,
            ErrorCode,
            TokenBalance,
        },
        AppState,
        PriceSource,
        Prices,
    },
    db::{
        ChainStore,
        ListedAddress,
        Store,
    },
};
use usernames_fixtures::{
    Seed,
    Suite,
};

/// Covered: Alchemy reads it as [`NETWORK`].
const CHAIN: i64 = 31801;
/// Indexed, with no Alchemy network.
const UNCOVERED: i64 = 31802;
const NETWORK: &str = "test-mainnet";
/// The suite chain's entry in the price source's chain list.
const LISTED_NAME: &str = "BalanceChain";
/// The suite chain's name in the source's coin ids: the listed name,
/// lowercased.
const CHAIN_NAME: &str = "balancechain";
const KEY: &str = "suite-key_0123456789";
const USER_AGENT: &str = "usernames-api/suite";

static SUITE: Mutex<()> = Mutex::const_new(());

/// The chain's own coin, as the route names it (EIP-7528).
const NATIVE: Address = address!("EeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE");
/// Listed by the deployment and priced.
const USDT: Address = Address::repeat_byte(0x0D);
/// Neither listed nor priced.
const SPAM: Address = Address::repeat_byte(0x0B);

/// The suite's wallets: a fresh one per answer that must not come from the
/// cache.
const fn wallet(byte: u8) -> Address {
    Address::repeat_byte(byte)
}

/// Unix seconds now.
fn now() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after 1970");
    i64::try_from(since.as_secs()).expect("a unix second")
}

/// One token on one network, as Alchemy answers it.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Holding {
    network: String,
    address: String,
    token_address: Option<String>,
    token_balance: String,
}

impl Holding {
    /// `balance` units of `token` on the suite's network; the coin has no
    /// contract.
    fn of(token: Address, balance: u64) -> Self {
        Self {
            network: NETWORK.to_string(),
            address: format!("{:#x}", wallet(0)),
            token_address: (token != NATIVE).then(|| format!("{token:#x}")),
            token_balance: format!("{balance:#x}"),
        }
    }
}

/// A network the page could not read.
#[derive(Clone, Serialize)]
struct NetworkFailure {
    network: String,
    message: String,
}

/// The page's failures.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PageFailure {
    message: String,
    partial_errors: Vec<NetworkFailure>,
}

/// One page's balances, and the key to the next.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PageData {
    tokens: Vec<Holding>,
    page_key: Option<String>,
}

/// One page, as Alchemy answers it.
#[derive(Clone, Serialize)]
struct Page {
    data: PageData,
    error: Option<PageFailure>,
}

impl Page {
    /// The last page, holding `tokens`.
    fn last(tokens: Vec<Holding>) -> Self {
        Self {
            data: PageData {
                tokens,
                page_key: None,
            },
            error: None,
        }
    }

    /// The same page, with a page after it.
    fn then(self, page_key: &str) -> Self {
        Self {
            data: PageData {
                page_key: Some(page_key.to_string()),
                ..self.data
            },
            ..self
        }
    }

    /// The same page, the suite's network unread.
    fn failing(self) -> Self {
        Self {
            error: Some(PageFailure {
                message: "partial failure".to_string(),
                partial_errors: vec![NetworkFailure {
                    network: NETWORK.to_string(),
                    message: "upstream timeout".to_string(),
                }],
            }),
            ..self
        }
    }

    /// The same page, with an error that names no network.
    fn erring(self) -> Self {
        Self {
            error: Some(PageFailure {
                message: "internal error".to_string(),
                partial_errors: vec![],
            }),
            ..self
        }
    }
}

/// One wallet the route asked about.
#[derive(Debug, Deserialize)]
struct AskedWallet {
    address: String,
    networks: Vec<String>,
}

/// The body the route sent.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Asked {
    addresses: Vec<AskedWallet>,
    include_native_tokens: bool,
    include_erc20_tokens: bool,
    page_key: Option<String>,
}

/// One call the route made: the key in its path, its headers and body.
#[derive(Debug)]
struct Call {
    key: String,
    headers: HeaderMap,
    asked: Asked,
}

/// A coin as the price source answers it.
#[derive(Clone, Serialize)]
struct Coin {
    price: f64,
    decimals: u64,
    symbol: String,
    confidence: f64,
    timestamp: i64,
}

/// The price source's answer.
#[derive(Serialize)]
struct PriceAnswer {
    coins: BTreeMap<String, Coin>,
}

/// An entry of the price source's chain list.
#[derive(Clone, Serialize)]
struct ListedChain {
    #[serde(rename = "chainId")]
    chain_id: i64,
    name: String,
}

/// What the server answers: Alchemy's pages by key (the first under
/// `None`), whether Alchemy fails, how long a page waits, and the calls
/// made.
#[derive(Default)]
struct Book {
    pages: HashMap<Option<String>, Page>,
    failing: bool,
    prices_down: bool,
    waits: HashMap<Option<String>, Duration>,
    calls: Vec<Call>,
}

/// The book a server shares between its requests.
trait Shared {
    /// Records `call`; its page's wait and the page, or none while failing.
    fn answer(&self, call: Call) -> (Option<Duration>, Option<Page>);

    /// Whether the price source answers errors.
    fn prices_down(&self) -> bool;
}

impl Shared for StdMutex<Book> {
    fn answer(&self, call: Call) -> (Option<Duration>, Option<Page>) {
        let mut book = self.lock().expect("the book");
        let page_key = call.asked.page_key.clone();
        book.calls.push(call);
        let wait = book.waits.get(&page_key).copied();
        let page = (!book.failing)
            .then(|| book.pages.get(&page_key).cloned())
            .flatten();
        drop(book);
        (wait, page)
    }

    fn prices_down(&self) -> bool {
        let book = self.lock().expect("the book");
        let down = book.prices_down;
        drop(book);
        down
    }
}

/// `POST /{key}/assets/tokens/balances/by-address`: the page the body's
/// key names, after its wait.
async fn balances(
    State(book): State<Arc<StdMutex<Book>>>,
    Path(key): Path<String>,
    headers: HeaderMap,
    Json(asked): Json<Asked>,
) -> Result<Json<Page>, StatusCode> {
    let (wait, page) = book.answer(Call {
        key,
        headers,
        asked,
    });
    if let Some(wait) = wait {
        tokio::time::sleep(wait).await;
    }
    page.map(Json).ok_or(StatusCode::INTERNAL_SERVER_ERROR)
}

/// `GET /prices/current/<coins>`: the suite chain's coin at 2000 USD and
/// USDT at 1, or 503 while the source is down.
async fn prices(
    State(shared): State<Arc<StdMutex<Book>>>,
    Path(coins): Path<String>,
) -> Result<Json<PriceAnswer>, StatusCode> {
    if shared.prices_down() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let priced = |price, decimals, symbol: &str| Coin {
        price,
        decimals,
        symbol: symbol.to_string(),
        confidence: 0.99,
        timestamp: now() - 60,
    };
    let book = BTreeMap::from([
        (coin_id(Address::ZERO), priced(2000.0, 18, "ETH")),
        (coin_id(USDT), priced(1.0, 6, "USDT")),
    ]);
    Ok(Json(PriceAnswer {
        coins: coins
            .split(',')
            .filter_map(|id| Some((id.to_string(), book.get(id)?.clone())))
            .collect(),
    }))
}

/// `GET /v2/chains`: the suite's chain.
async fn chains() -> Json<Vec<ListedChain>> {
    Json(vec![ListedChain {
        chain_id: CHAIN,
        name: LISTED_NAME.to_string(),
    }])
}

/// The price source's id of a token on the suite's chain.
fn coin_id(token: Address) -> String {
    format!("{CHAIN_NAME}:{token:#x}")
}

/// A server answering as Alchemy and the price source do, on a port of its
/// own until dropped.
struct Upstream {
    base: Url,
    book: Arc<StdMutex<Book>>,
    server: JoinHandle<()>,
}

impl Upstream {
    /// A server holding no balances.
    async fn start() -> Self {
        let book = Arc::new(StdMutex::new(Book::default()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let addr = listener.local_addr().expect("its address");
        let base = format!("http://{addr}/").parse().expect("a URL");
        let app = Router::new()
            .route("/{key}/assets/tokens/balances/by-address", post(balances))
            .route("/prices/current/{coins}", get(prices))
            .route("/v2/chains", get(chains))
            .with_state(Arc::clone(&book));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serving");
        });
        Self { base, book, server }
    }

    /// The server answers `page` for `page_key` from now on.
    fn page(&self, page_key: Option<&str>, page: Page) {
        let mut book = self.book.lock().expect("the book");
        book.pages.insert(page_key.map(str::to_string), page);
        drop(book);
    }

    /// The page under `page_key` is answered after `wait`.
    fn wait(&self, page_key: Option<&str>, wait: Duration) {
        let mut book = self.book.lock().expect("the book");
        book.waits.insert(page_key.map(str::to_string), wait);
        drop(book);
    }

    /// Alchemy answers 500 from now on.
    fn fail(&self) {
        let mut book = self.book.lock().expect("the book");
        book.failing = true;
        drop(book);
    }

    /// The price source answers 503 from now on.
    fn prices_down(&self) {
        let mut book = self.book.lock().expect("the book");
        book.prices_down = true;
        drop(book);
    }

    /// The calls made since the last read.
    fn calls(&self) -> Vec<Call> {
        let mut book = self.book.lock().expect("the book");
        let calls = std::mem::take(&mut book.calls);
        drop(book);
        calls
    }

    /// A client of this server's Alchemy.
    fn alchemy(&self) -> Alchemy {
        Alchemy::mock(
            KEY.parse().expect("a key"),
            USER_AGENT.to_string(),
            self.base.clone(),
        )
        .expect("a client")
    }

    /// Prices from this server.
    fn prices(&self) -> Arc<Prices> {
        Arc::new(Prices::mock(PriceSource::DefiLlama, &self.base))
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// What one GET came back with.
struct Reply {
    status: StatusCode,
    cache: String,
    body: Result<AddressBalances, ErrorBody>,
}

impl Reply {
    /// The answer; a refusal fails the test.
    fn answer(self) -> AddressBalances {
        match self.body {
            Ok(answer) => answer,
            Err(refusal) => panic!("{}: {:?}", self.status, refusal.error.code),
        }
    }

    /// The suite chain's balances.
    fn chain(self) -> ChainBalances {
        self.answer()
            .chains
            .into_iter()
            .find(|chain| chain.chain_id == CHAIN)
            .expect("the suite's chain")
    }
}

/// The counters `/metrics` lists, by their name and labels.
struct Counters(HashMap<String, u64>);

impl Counters {
    /// The counter `name`, zero when not listed.
    fn of(&self, name: &str) -> u64 {
        self.0.get(name).copied().unwrap_or_default()
    }
}

/// The API over the suite's database, its prices and balances from one
/// upstream, and its `/metrics`.
struct Api {
    router: Router,
    metrics: Router,
}

impl Api {
    /// The route reading `upstream` with a key, within `limits`.
    fn keyed(chains: &Chains, upstream: &Upstream, limits: Limits) -> Self {
        Self::of(
            chains,
            upstream,
            Some(upstream.alchemy()),
            limits,
            &[(CHAIN, NETWORK)],
        )
    }

    /// The route over `pairs`, each a chain and the Alchemy network it reads.
    fn of(
        chains: &Chains,
        upstream: &Upstream,
        alchemy: Option<Alchemy>,
        limits: Limits,
        pairs: &[(i64, &str)],
    ) -> Self {
        let pairs: Vec<NetworkPair> = pairs
            .iter()
            .map(|(chain_id, network)| {
                format!("{chain_id}={network}").parse().expect("a pair")
            })
            .collect();
        let networks = Networks::try_from(pairs).expect("networks");
        let balances = Arc::new(Balances::new(alchemy, networks, limits));
        let mut registry = Registry::default();
        balances.register(&mut registry);
        let router = AppState::new(Store::new(chains.suite.pool.clone()))
            .pricing(upstream.prices())
            .listed_tokens(vec![
                ListedAddress {
                    chain_id: CHAIN,
                    address: NATIVE,
                },
                ListedAddress {
                    chain_id: CHAIN,
                    address: USDT,
                },
            ])
            .balances(balances)
            .router();
        Self {
            router,
            metrics: Exporter::new(registry).router(),
        }
    }

    /// `GET /v1/balances/{address}` with `headers`.
    async fn get(&self, address: &str, headers: &[(&str, &str)]) -> Reply {
        let mut request = Request::builder().uri(format!("/v1/balances/{address}"));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .router
            .clone()
            .oneshot(request.body(Body::empty()).expect("a request"))
            .await
            .expect("an answer");
        let status = response.status();
        let cache = response
            .headers()
            .get(CACHE_CONTROL)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        let body = match status.is_success() {
            true => Ok(serde_json::from_slice(&bytes).expect("the answer's shape")),
            false => Err(serde_json::from_slice(&bytes).expect("the error's shape")),
        };
        Reply {
            status,
            cache,
            body,
        }
    }

    /// The balances of `address`, asked without headers.
    async fn of_wallet(&self, address: Address) -> Reply {
        self.get(&format!("{address:#x}"), &[]).await
    }

    /// The counters `/metrics` lists now.
    async fn counters(&self) -> Counters {
        let request = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .expect("a request");
        let response = self
            .metrics
            .clone()
            .oneshot(request)
            .await
            .expect("an answer");
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
        Counters(
            text.lines()
                .filter(|line| !line.starts_with('#'))
                .filter_map(|line| {
                    let (name, value) = line.rsplit_once(' ')?;
                    Some((name.to_string(), value.parse().ok()?))
                })
                .collect(),
        )
    }
}

/// The suite's database: its chain, and [`UNCOVERED`] indexed beside it.
struct Chains {
    suite: Suite,
    uncovered: ChainStore,
}

impl Chains {
    /// Both chains, emptied.
    async fn open() -> Self {
        let suite = Suite::open(&SUITE, CHAIN).await;
        let uncovered = ChainStore::new(suite.pool.clone(), UNCOVERED);
        uncovered.forget().await;
        uncovered.writer().await;
        Self { suite, uncovered }
    }

    /// Both chains forgotten, and the database free for the next test.
    async fn close(self) {
        self.uncovered.forget().await;
        self.suite.store().forget().await;
        self.suite.done();
    }
}

/// A priced token as the answer lists it: its units, symbol and decimals,
/// the units after the decimals and in USD.
struct Priced {
    token: Address,
    units: u64,
    symbol: &'static str,
    decimals: u8,
    value: &'static str,
    usd: &'static str,
}

impl From<Priced> for TokenBalance {
    fn from(priced: Priced) -> Self {
        Self {
            token: priced.token,
            symbol: Some(priced.symbol.to_string()),
            decimals: Some(priced.decimals),
            balance: Amount {
                amount: U512::from(priced.units),
                value: Some(priced.value.to_string()),
                usd: Some(priced.usd.parse().expect("a USD amount")),
            },
        }
    }
}

const ETHER: u64 = 1_000_000_000_000_000_000;

/// The suite chain lists its coin first, then the tokens `/v1/stats`
/// prices, each valued; a token nobody lists and a zero balance are left
/// out, and a chain with no network is `notCovered`. The answer is served
/// again for its lifetime.
#[tokio::test]
async fn a_covered_chain_lists_its_coin_and_priced_tokens() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![
            Holding::of(SPAM, 7),
            Holding::of(USDT, 2_500_000),
            Holding::of(NATIVE, ETHER / 2),
            Holding::of(Address::repeat_byte(0x0E), 0),
        ]),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xA1)).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.cache, "public, max-age=60");
    let answer = reply.answer();
    assert_eq!(answer.address, wallet(0xA1));
    assert!(answer.complete);
    assert!(answer.priced_at.is_some());
    let suite_chain = answer
        .chains
        .iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(
        suite_chain,
        &ChainBalances {
            chain_id: CHAIN,
            status: BalanceStatus::Ok,
            tokens: vec![
                Priced {
                    token: NATIVE,
                    units: ETHER / 2,
                    symbol: "ETH",
                    decimals: 18,
                    value: "0.5",
                    usd: "1000.00",
                }
                .into(),
                Priced {
                    token: USDT,
                    units: 2_500_000,
                    symbol: "USDT",
                    decimals: 6,
                    value: "2.5",
                    usd: "2.50",
                }
                .into(),
            ],
        }
    );
    let other = answer
        .chains
        .iter()
        .find(|chain| chain.chain_id == UNCOVERED)
        .expect("the uncovered chain");
    assert_eq!(other.status, BalanceStatus::NotCovered);
    assert!(other.tokens.is_empty());
    assert_eq!(upstream.calls().len(), 1);

    let again = api.of_wallet(wallet(0xA1)).await;
    assert_eq!(again.answer(), answer);
    assert!(upstream.calls().is_empty(), "served from the cache");
    chains.close().await;
}

/// While the price source is down, a listed token keeps its place in the
/// answer without `value` and `usd`, so a whole answer still holds every
/// listed token; a token nobody lists stays out.
#[tokio::test]
async fn a_listed_token_is_kept_while_prices_are_down() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.prices_down();
    upstream.page(
        None,
        Page::last(vec![
            Holding::of(SPAM, 7),
            Holding::of(USDT, 9_000_000),
            Holding::of(NATIVE, ETHER),
        ]),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let answer = api.of_wallet(wallet(0xA2)).await.answer();
    assert!(answer.complete);
    assert_eq!(answer.priced_at, None);
    let unpriced = |token, units| TokenBalance {
        token,
        symbol: None,
        decimals: None,
        balance: Amount {
            amount: U512::from(units),
            value: None,
            usd: None,
        },
    };
    let suite_chain = answer
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(
        suite_chain,
        ChainBalances {
            chain_id: CHAIN,
            status: BalanceStatus::Ok,
            tokens: vec![unpriced(NATIVE, ETHER), unpriced(USDT, 9_000_000)],
        }
    );
    chains.close().await;
}

/// The call carries the key in its path, the route's own `User-Agent`,
/// the address in lowercase hex and the covered networks, and none of the
/// visitor's headers or values.
#[tokio::test]
async fn the_call_carries_none_of_the_visitors_headers() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![]));
    let api = Api::keyed(&chains, &upstream, Limits::default());
    let visitor = [
        ("cookie", "session=visitor-cookie"),
        ("authorization", "Bearer visitor-token"),
        ("x-forwarded-for", "192.0.2.44"),
        ("cf-connecting-ip", "192.0.2.45"),
        ("referer", "https://visitor.example/page"),
        ("origin", "https://visitor.example"),
        ("user-agent", "visitor-agent/1"),
        ("accept-language", "uk-UA"),
    ];

    api.get(&format!("{:#x}", wallet(0xA2)), &visitor)
        .await
        .answer();
    let calls = upstream.calls();
    let [call] = calls.as_slice() else {
        panic!("one call, not {}", calls.len());
    };
    assert_eq!(call.key, KEY);
    assert_eq!(call.headers["user-agent"], USER_AGENT);
    let names: Vec<&str> = call.headers.keys().map(|name| name.as_str()).collect();
    for name in &names {
        assert!(
            [
                "host",
                "content-type",
                "content-length",
                "user-agent",
                "accept"
            ]
            .contains(name),
            "sent {name}"
        );
    }
    for value in call.headers.values() {
        let value = value.to_str().expect("text");
        assert!(
            visitor.iter().all(|(_, sent)| !value.contains(sent)),
            "sent {value}"
        );
    }
    let [asked] = call.asked.addresses.as_slice() else {
        panic!("one address");
    };
    assert_eq!(asked.address, format!("{:#x}", wallet(0xA2)));
    assert_eq!(asked.networks, [NETWORK]);
    assert!(call.asked.include_native_tokens && call.asked.include_erc20_tokens);
    assert_eq!(call.asked.page_key, None);
    chains.close().await;
}

/// Only `0x` and 40 hex digits is an address: anything else is refused in
/// the error envelope with no call. Two spellings of one address are one
/// answer.
#[tokio::test]
async fn only_0x_and_40_hex_digits_is_an_address() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![]));
    let api = Api::keyed(&chains, &upstream, Limits::default());
    let hex = "a3".repeat(20);
    let refused = [
        hex.clone(),
        format!("0X{hex}"),
        format!("0x{}", &hex[1..]),
        format!("0x{hex}0"),
        format!("0x{}zz", &hex[2..]),
        format!("%200x{hex}"),
        "0x".to_string(),
    ];
    for spelling in &refused {
        let reply = api.get(spelling, &[]).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{spelling}");
        let refusal = reply.body.expect_err("a refusal");
        assert_eq!(refusal.error.code, ErrorCode::InvalidAddress, "{spelling}");
    }
    assert!(upstream.calls().is_empty());

    let lower = api.get(&format!("0x{hex}"), &[]).await.answer();
    let checksummed = api.get(&wallet(0xA3).to_checksum(None), &[]).await.answer();
    assert_eq!(lower, checksummed);
    assert_eq!(upstream.calls().len(), 1);
    chains.close().await;
}

/// A network the page could not read is `failed`, and the answer is served
/// uncached: the next request calls again. `complete` still says every page
/// was read.
#[tokio::test]
async fn a_failed_network_is_failed_and_not_cached() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![Holding::of(NATIVE, ETHER)]).failing());
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xA4)).await;
    assert_eq!(reply.cache, "no-store");
    let chain = reply.chain();
    assert_eq!(chain.status, BalanceStatus::Failed);
    assert!(chain.tokens.is_empty());
    let again = api.of_wallet(wallet(0xA4)).await.answer();
    assert!(
        again.complete,
        "every page was read, so the answer is complete"
    );
    assert_eq!(upstream.calls().len(), 2);
    chains.close().await;
}

/// A page error that names no network fails every covered network: the
/// answer is not cached, and the next request calls again.
#[tokio::test]
async fn a_page_error_naming_no_network_fails_every_covered_one() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![Holding::of(NATIVE, ETHER)]).erring());
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xAA)).await;
    assert_eq!(reply.cache, "no-store");
    assert_eq!(reply.chain().status, BalanceStatus::Failed);
    api.of_wallet(wallet(0xAA)).await;
    assert_eq!(upstream.calls().len(), 2);
    chains.close().await;
}

/// A row labelled with a network no configured one has, as Alchemy labels
/// Polygon's `matic-mainnet` when asked for `polygon-mainnet`, fails the
/// covered network no row named instead of answering it `ok` and empty.
#[tokio::test]
async fn a_row_under_an_unconfigured_label_fails_the_network_no_row_named() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let stray = Holding {
        network: "matic-mainnet".to_string(),
        ..Holding::of(NATIVE, ETHER)
    };
    upstream.page(None, Page::last(vec![stray]));
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xAB)).await;
    assert_eq!(reply.cache, "no-store");
    assert_eq!(reply.chain().status, BalanceStatus::Failed);
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_failures_total{kind=\"label\"}"), 1);
    chains.close().await;
}

/// A page error naming a covered network and a label no configured network
/// has, as Alchemy names Polygon `matic-mainnet`, fails the other covered
/// network too: the failure under that label may be its own.
#[tokio::test]
async fn a_page_error_under_an_unconfigured_label_fails_the_network_it_did_not_name() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let failure = |network: &str| NetworkFailure {
        network: network.to_string(),
        message: "upstream timeout".to_string(),
    };
    upstream.page(
        None,
        Page {
            error: Some(PageFailure {
                message: "partial failure".to_string(),
                partial_errors: vec![failure(NETWORK), failure("matic-mainnet")],
            }),
            ..Page::last(vec![])
        },
    );
    let api = Api::of(
        &chains,
        &upstream,
        Some(upstream.alchemy()),
        Limits::default(),
        &[(CHAIN, NETWORK), (UNCOVERED, "polygon-mainnet")],
    );

    let reply = api.of_wallet(wallet(0xAC)).await;
    assert_eq!(reply.cache, "no-store");
    let statuses: BTreeMap<i64, BalanceStatus> = reply
        .answer()
        .chains
        .into_iter()
        .map(|chain| (chain.chain_id, chain.status))
        .collect();
    assert_eq!(statuses[&CHAIN], BalanceStatus::Failed);
    assert_eq!(statuses[&UNCOVERED], BalanceStatus::Failed);
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_failures_total{kind=\"label\"}"), 1);
    chains.close().await;
}

/// A token two rows give different balances fails its chain, counted once
/// as a balance failure, and the answer is not held.
#[tokio::test]
async fn a_token_given_two_balances_fails_its_chain() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(NATIVE, 2 * ETHER)]),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xAD)).await;
    assert_eq!(reply.cache, "no-store");
    assert_eq!(reply.chain().status, BalanceStatus::Failed);
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_failures_total{kind=\"balance\"}"), 1);
    chains.close().await;
}

/// A token two rows give the same balance is read once.
#[tokio::test]
async fn a_token_given_the_same_balance_twice_is_read() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(Some("page-1"), Page::last(vec![Holding::of(NATIVE, ETHER)]));
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xAE)).await;
    assert_eq!(reply.cache, "public, max-age=60");
    let chain = reply.chain();
    assert_eq!(chain.status, BalanceStatus::Ok);
    assert_eq!(chain.tokens.len(), 1);
    chains.close().await;
}

/// A call that fails leaves the chain `failed`, still answered 200.
#[tokio::test]
async fn a_failed_call_is_failed() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.fail();
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xA5)).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.cache, "no-store");
    assert_eq!(reply.chain().status, BalanceStatus::Failed);
    chains.close().await;
}

/// Before any call every refusal bucket and failure kind is listed at 0,
/// and no other: a series first listed at 1 shows a rule no rise.
#[tokio::test]
async fn every_series_is_listed_at_zero_before_a_call() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let counters = api.counters().await;
    let listed: BTreeMap<&str, u64> = counters
        .0
        .iter()
        .filter(|(name, _)| {
            name.starts_with("balances_failures_total")
                || name.starts_with("balances_budget")
        })
        .map(|(name, count)| (name.as_str(), *count))
        .collect();
    let zero = [
        "balances_budget_refusals_total{bucket=\"client\"}",
        "balances_budget_refusals_total{bucket=\"shared\"}",
        "balances_failures_total{kind=\"balance\"}",
        "balances_failures_total{kind=\"http\"}",
        "balances_failures_total{kind=\"label\"}",
        "balances_failures_total{kind=\"partial\"}",
        "balances_failures_total{kind=\"shape\"}",
        "balances_failures_total{kind=\"stopped\"}",
        "balances_failures_total{kind=\"too_large\"}",
        "balances_failures_total{kind=\"url\"}",
    ];
    assert_eq!(listed, zero.into_iter().map(|name| (name, 0)).collect());
    chains.close().await;
}

/// A failed page is counted by its kind, which an alert reads.
#[tokio::test]
async fn a_failed_page_is_counted_by_its_kind() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.fail();
    let api = Api::keyed(&chains, &upstream, Limits::default());

    assert_eq!(
        api.of_wallet(wallet(0xD1)).await.chain().status,
        BalanceStatus::Failed
    );
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_calls_total"), 1);
    assert_eq!(counters.of("balances_failures_total{kind=\"http\"}"), 1);
    chains.close().await;
}

/// Each kind of failure counts once per read, however many networks,
/// balances or pages met it: the alert on it is sized in failed reads.
#[tokio::test]
async fn each_kind_is_counted_once_per_read() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let unread = || Holding {
        token_balance: "not a number".to_string(),
        ..Holding::of(NATIVE, 0)
    };
    let failure = |network: &str| NetworkFailure {
        network: network.to_string(),
        message: "upstream timeout".to_string(),
    };
    let failing = |holdings| Page {
        error: Some(PageFailure {
            message: "partial failure".to_string(),
            partial_errors: vec![
                failure(NETWORK),
                failure(NETWORK),
                failure("nowhere-mainnet"),
            ],
        }),
        ..Page::last(holdings)
    };
    let stray = || Holding {
        network: "matic-mainnet".to_string(),
        ..Holding::of(NATIVE, ETHER)
    };
    upstream.page(
        None,
        Page::last(vec![stray(), stray(), Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(
        Some("page-1"),
        failing(vec![stray(), unread(), unread(), unread()]),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    assert_eq!(
        api.of_wallet(wallet(0xD3)).await.chain().status,
        BalanceStatus::Failed
    );
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_calls_total"), 2);
    assert_eq!(counters.of("balances_failures_total{kind=\"label\"}"), 1);
    assert_eq!(counters.of("balances_failures_total{kind=\"partial\"}"), 1);
    assert_eq!(counters.of("balances_failures_total{kind=\"balance\"}"), 1);
    chains.close().await;
}

/// A network a page could not read and a balance that does not parse each
/// fail the chain and are counted by their kind.
#[tokio::test]
async fn a_failed_network_and_an_unread_balance_are_counted() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let unread = Holding {
        token_balance: "not a number".to_string(),
        ..Holding::of(NATIVE, 0)
    };
    upstream.page(None, Page::last(vec![unread]).failing());
    let api = Api::keyed(&chains, &upstream, Limits::default());

    assert_eq!(
        api.of_wallet(wallet(0xD2)).await.chain().status,
        BalanceStatus::Failed
    );
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_failures_total{kind=\"partial\"}"), 1);
    assert_eq!(counters.of("balances_failures_total{kind=\"balance\"}"), 1);
    chains.close().await;
}

/// Without a key every covered chain is `unavailable`, and nothing is
/// called.
#[tokio::test]
async fn without_a_key_a_covered_chain_is_unavailable() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let api = Api::of(
        &chains,
        &upstream,
        None,
        Limits::default(),
        &[(CHAIN, NETWORK)],
    );

    let reply = api.of_wallet(wallet(0xA6)).await;
    assert_eq!(reply.cache, "no-store");
    let answer = reply.answer();
    assert!(!answer.complete);
    let status = |chain_id| {
        answer
            .chains
            .iter()
            .find(|chain| chain.chain_id == chain_id)
            .map(|chain| chain.status)
    };
    assert_eq!(status(CHAIN), Some(BalanceStatus::Unavailable));
    assert_eq!(status(UNCOVERED), Some(BalanceStatus::NotCovered));
    assert!(upstream.calls().is_empty());
    chains.close().await;
}

/// A process whose bucket is spent answers `unavailable` with no call,
/// and counts the refusal against the shared bucket.
#[tokio::test]
async fn a_spent_budget_is_unavailable_without_a_call() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![Holding::of(NATIVE, ETHER)]));
    let limits = Limits {
        calls_per_month: 1,
        burst: 1,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);

    assert_eq!(
        api.of_wallet(wallet(0xA7)).await.chain().status,
        BalanceStatus::Ok
    );
    let refused = api.of_wallet(wallet(0xA8)).await;
    assert_eq!(refused.cache, "no-store");
    assert_eq!(refused.chain().status, BalanceStatus::Unavailable);
    assert_eq!(upstream.calls().len(), 1);
    let counters = api.counters().await;
    assert_eq!(counters.of("balances_calls_total"), 1);
    assert_eq!(
        counters.of("balances_budget_refusals_total{bucket=\"shared\"}"),
        1
    );
    chains.close().await;
}

/// A page past the bucket ends the answer: what was read is served,
/// marked incomplete.
#[tokio::test]
async fn a_page_past_the_budget_ends_the_answer() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(USDT, 1_000_000)]),
    );
    let limits = Limits {
        calls_per_month: 1,
        burst: 1,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);

    let reply = api.of_wallet(wallet(0xA9)).await;
    assert_eq!(reply.cache, "no-store");
    let answer = reply.answer();
    assert!(!answer.complete);
    let chain = answer
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(chain.status, BalanceStatus::Ok);
    let tokens: Vec<Address> = chain.tokens.iter().map(|token| token.token).collect();
    assert_eq!(tokens, [NATIVE]);
    assert_eq!(upstream.calls().len(), 1);
    chains.close().await;
}

/// Each client is Cloudflare's address for it: forwarded addresses do not
/// make a new one, an IPv6 client is its /48, and requests without one
/// share one share. A spent share answers `unavailable`, counted against
/// the client's bucket.
#[tokio::test]
async fn each_client_spends_its_own_share() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![]));
    let limits = Limits {
        client_calls_per_hour: 1,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);
    let status = |reply: Reply| reply.chain().status;
    let from = |client, forwarded| {
        [("cf-connecting-ip", client), ("x-forwarded-for", forwarded)]
    };

    let first = api
        .get(
            &format!("{:#x}", wallet(0xB1)),
            &from("203.0.113.7", "198.18.0.1"),
        )
        .await;
    assert_eq!(status(first), BalanceStatus::Ok);
    let forwarded = api
        .get(
            &format!("{:#x}", wallet(0xB2)),
            &from("203.0.113.7", "198.18.0.2"),
        )
        .await;
    assert_eq!(status(forwarded), BalanceStatus::Unavailable);
    let another = api
        .get(
            &format!("{:#x}", wallet(0xB3)),
            &from("203.0.113.8", "198.18.0.1"),
        )
        .await;
    assert_eq!(status(another), BalanceStatus::Ok);

    let v6 = api
        .get(
            &format!("{:#x}", wallet(0xB4)),
            &[("cf-connecting-ip", "2001:db8:1:aaaa::1")],
        )
        .await;
    assert_eq!(status(v6), BalanceStatus::Ok);
    let same_48 = api
        .get(
            &format!("{:#x}", wallet(0xB5)),
            &[("cf-connecting-ip", "2001:db8:1:bbbb::2")],
        )
        .await;
    assert_eq!(status(same_48), BalanceStatus::Unavailable);

    assert_eq!(status(api.of_wallet(wallet(0xB6)).await), BalanceStatus::Ok);
    assert_eq!(
        status(api.of_wallet(wallet(0xB7)).await),
        BalanceStatus::Unavailable
    );
    assert_eq!(upstream.calls().len(), 4);
    let counters = api.counters().await;
    assert_eq!(
        counters.of("balances_budget_refusals_total{bucket=\"client\"}"),
        3
    );
    chains.close().await;
}

/// Each page is a paid call on the client's share: a client with one call
/// an hour reads one page of a three-page wallet, served incomplete, and
/// the refusal is the client's bucket.
#[tokio::test]
async fn each_page_is_charged_to_the_clients_share() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(USDT, 1_000_000)]).then("page-2"),
    );
    upstream.page(Some("page-2"), Page::last(vec![]));
    let limits = Limits {
        client_calls_per_hour: 1,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);

    let reply = api.of_wallet(wallet(0xB8)).await;
    assert_eq!(reply.cache, "no-store");
    assert!(!reply.answer().complete);
    assert_eq!(upstream.calls().len(), 1);
    let counters = api.counters().await;
    assert_eq!(
        counters.of("balances_budget_refusals_total{bucket=\"client\"}"),
        1
    );
    chains.close().await;
}

/// A request that joins a read is served that read as it ended, cut short by
/// the starter's share or not: the chains it found stay in the answer, which
/// is not held.
#[tokio::test]
async fn a_joiner_whose_share_is_spent_keeps_the_cut_read() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    let limits = Limits {
        client_calls_per_hour: 1,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);
    let starter = [("cf-connecting-ip", "192.0.2.30")];
    let joiner = [("cf-connecting-ip", "192.0.2.40")];
    upstream.page(None, Page::last(vec![]));
    api.get(&format!("{:#x}", wallet(0xD3)), &joiner).await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.wait(None, Duration::from_millis(300));

    let held = format!("{:#x}", wallet(0xD4));
    let (cut, joined) = tokio::join!(api.get(&held, &starter), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        api.get(&held, &joiner).await
    });
    assert!(!cut.answer().complete);
    assert_eq!(joined.cache, "no-store");
    let answer = joined.answer();
    assert!(!answer.complete);
    let found = answer
        .chains
        .iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(found.status, BalanceStatus::Ok);
    assert_eq!(found.tokens.len(), 1);
    assert_eq!(upstream.calls().len(), 2);
    chains.close().await;
}

/// Once a page fails every covered network, no later page is bought.
#[tokio::test]
async fn a_page_failing_every_network_stops_the_reading() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![]).then("page-1").erring());
    upstream.page(Some("page-1"), Page::last(vec![]));
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xD4)).await;
    assert_eq!(reply.chain().status, BalanceStatus::Failed);
    assert_eq!(upstream.calls().len(), 1);
    chains.close().await;
}

/// A wallet of airdropped tokens: once the pages named the coin and every
/// kept token, a zero balance included, no later page is bought and the
/// answer is complete, though the server still hands out a key.
#[tokio::test]
async fn pages_stop_once_every_kept_token_is_named() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER), Holding::of(SPAM, 7)]).then("page-1"),
    );
    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(SPAM, 7), Holding::of(USDT, 0)]).then("page-2"),
    );
    upstream.page(
        Some("page-2"),
        Page::last(vec![Holding::of(SPAM, 7)]).then("page-3"),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xC4)).await;
    assert_eq!(reply.cache, "public, max-age=60");
    let answer = reply.answer();
    assert!(answer.complete, "every kept token was named");
    let keys: Vec<Option<String>> = upstream
        .calls()
        .into_iter()
        .map(|call| call.asked.page_key)
        .collect();
    assert_eq!(keys, [None, Some("page-1".to_string())]);
    let chain = answer
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(chain.status, BalanceStatus::Ok);
    let held: Vec<Address> = chain.tokens.iter().map(|token| token.token).collect();
    assert_eq!(held, [NATIVE], "a zero balance is left out");
    chains.close().await;
}

/// An answer reads pages while the server hands out a key, up to its
/// limit: each call names the key the last page gave, and pages left
/// unread while a kept token is not yet named mark the answer incomplete.
#[tokio::test]
async fn pages_are_read_up_to_their_limit() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![Holding::of(SPAM, 7)]).then("page-1"));
    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-2"),
    );
    let limits = Limits {
        max_pages: 2,
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);

    let reply = api.of_wallet(wallet(0xC1)).await;
    assert_eq!(
        reply.cache, "public, max-age=60",
        "the page limit is the answer"
    );
    let answer = reply.answer();
    assert!(!answer.complete);
    let keys: Vec<Option<String>> = upstream
        .calls()
        .into_iter()
        .map(|call| call.asked.page_key)
        .collect();
    assert_eq!(keys, [None, Some("page-1".to_string())]);
    let chain = answer
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    let tokens: Vec<Address> = chain.tokens.iter().map(|token| token.token).collect();
    assert_eq!(tokens, [NATIVE]);

    upstream.page(
        Some("page-1"),
        Page::last(vec![Holding::of(USDT, 1_000_000)]),
    );
    assert!(api.of_wallet(wallet(0xC2)).await.answer().complete);
    chains.close().await;
}

/// A later page that fails ends the answer: what was read is served,
/// incomplete and uncached, and the next request reads again.
#[tokio::test]
async fn a_failed_later_page_is_served_uncached() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let reply = api.of_wallet(wallet(0xC6)).await;
    assert_eq!(reply.cache, "no-store");
    let answer = reply.answer();
    assert!(!answer.complete);
    api.of_wallet(wallet(0xC6)).await;
    assert_eq!(upstream.calls().len(), 4);
    chains.close().await;
}

/// The answer's calls share one deadline: a page past it is not waited
/// for, and the pages read are served, incomplete and uncached: the next
/// request reads again. A first page past it
/// leaves the chain `failed`.
#[tokio::test]
async fn the_deadline_ends_the_answer() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(
        None,
        Page::last(vec![Holding::of(NATIVE, ETHER)]).then("page-1"),
    );
    upstream.page(Some("page-1"), Page::last(vec![]));
    upstream.wait(Some("page-1"), Duration::from_secs(30));
    let limits = Limits {
        timeout: Duration::from_millis(500),
        ..Limits::default()
    };
    let api = Api::keyed(&chains, &upstream, limits);

    let started = Instant::now();
    let reply = api.of_wallet(wallet(0xC3)).await;
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(reply.cache, "no-store");
    let answer = reply.answer();
    assert!(!answer.complete);
    let chain = answer
        .chains
        .into_iter()
        .find(|chain| chain.chain_id == CHAIN)
        .expect("the suite's chain");
    assert_eq!(chain.status, BalanceStatus::Ok);
    assert_eq!(chain.tokens.len(), 1);
    assert_eq!(upstream.calls().len(), 2);
    api.of_wallet(wallet(0xC3)).await;
    assert_eq!(upstream.calls().len(), 2, "read again, not served held");

    upstream.wait(None, Duration::from_secs(30));
    let late = api.of_wallet(wallet(0xC4)).await;
    assert_eq!(late.cache, "no-store");
    assert_eq!(late.chain().status, BalanceStatus::Failed);
    chains.close().await;
}

/// Requests for one address while it is read share that read: one call.
#[tokio::test]
async fn one_address_is_read_once_however_many_ask() {
    let chains = Chains::open().await;
    let upstream = Upstream::start().await;
    upstream.page(None, Page::last(vec![Holding::of(NATIVE, ETHER)]));
    upstream.wait(None, Duration::from_millis(300));
    let api = Api::keyed(&chains, &upstream, Limits::default());

    let (first, second) =
        tokio::join!(api.of_wallet(wallet(0xC5)), api.of_wallet(wallet(0xC5)));
    assert_eq!(first.answer(), second.answer());
    assert_eq!(upstream.calls().len(), 1);
    chains.close().await;
}

/// `BALANCES_NETWORKS` takes `<chain id>=<network>` pairs; a chain or a
/// network named twice, more than one call takes, or a malformed pair is
/// refused.
#[test]
fn networks_are_pairs_one_call_reads() {
    let config = |networks: &str| {
        Config::try_parse_from([
            "usernames-api",
            "--database-url",
            "postgres://u:p@127.0.0.1:5432/db",
            "--balances-networks",
            networks,
        ])
    };
    config("1=eth-mainnet,8453=base-mainnet")
        .expect("parse")
        .balances()
        .expect("networks");
    assert!(config("1=eth-mainnet,1=eth-sepolia")
        .expect("parse")
        .balances()
        .is_err());
    assert!(config("1=eth-mainnet,10=eth-mainnet")
        .expect("parse")
        .balances()
        .is_err());
    let many: Vec<String> = (1..=21)
        .map(|chain| format!("{chain}=net-{chain}"))
        .collect();
    assert!(config(&many.join(",")).expect("parse").balances().is_err());
    for malformed in [
        "eth-mainnet",
        "1=",
        "x=eth-mainnet",
        "1=Eth Mainnet",
        "1=eth/mainnet",
    ] {
        assert!(config(malformed).is_err(), "{malformed}");
    }
}
