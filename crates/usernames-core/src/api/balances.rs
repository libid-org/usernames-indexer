//! `GET /v1/balances/{address}`: what an address holds on every chain the
//! API indexes, read from Alchemy's Token Balances By Wallet, kept to each
//! chain's coin and the tokens `/v1/stats` prices, and valued at that
//! answer's prices.
//!
//! Each answer read is paid for. A process spends from its own [`budget`],
//! reads one address once at a time however many ask, and serves an answer
//! whose every chain was read from its cache for [`Limits::cache_ttl`].

pub mod alchemy;
pub mod budget;

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
        HashSet,
    },
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
    time::{
        Duration,
        Instant,
    },
};

use alloy::primitives::{
    Address,
    U256,
    U512,
};
use axum::{
    extract::State,
    http::{
        header::CACHE_CONTROL,
        HeaderMap,
    },
    response::{
        IntoResponse,
        Response,
    },
    Json,
};
use futures_util::{
    future::{
        BoxFuture,
        Shared,
    },
    FutureExt,
};
use prometheus_client::{
    metrics::{
        counter::Counter,
        family::Family,
    },
    registry::Registry,
};

use self::{
    alchemy::{
        Alchemy,
        AlchemyError,
        Networks,
        Page,
        Slug,
    },
    budget::{
        Budget,
        Client,
        Spent,
    },
};
use super::{
    model::{
        AddressBalances,
        Amount,
        BalanceStatus,
        ChainBalances,
        TokenBalance,
        TokenValue,
    },
    prices::{
        Quote,
        Quotes,
    },
    ApiError,
    ApiPath,
    AppState,
    Param,
};
use crate::{
    chain::NATIVE_COIN,
    db::{
        ListedAddress,
        NamedTokens,
    },
};

/// The calls one process may make in 30 days, by default.
pub const CALLS_PER_MONTH: u32 = 125_000;
/// The calls one process may make back to back, by default.
pub const BURST: u32 = 15;
/// The paid calls one client may cause in an hour, each page counted, by
/// default.
pub const CLIENT_CALLS_PER_HOUR: u32 = 5;
/// The pages one answer may read, by default.
pub const MAX_PAGES: u32 = 3;
/// How long an answer is served from the cache, by default.
pub const CACHE_TTL: Duration = Duration::from_secs(60);
/// How long one answer's calls may take together, by default.
pub const TIMEOUT: Duration = Duration::from_secs(12);

/// How the route spends calls and holds answers.
#[derive(Debug, Clone)]
pub struct Limits {
    /// The calls this process may make in 30 days.
    pub calls_per_month: u32,
    /// The calls it may make back to back.
    pub burst: u32,
    /// The paid calls one client may cause in an hour, each page counted,
    /// back to back.
    pub client_calls_per_hour: u32,
    /// The pages one answer may read.
    pub max_pages: u32,
    /// How long an answer is served from the cache.
    pub cache_ttl: Duration,
    /// How long one answer's calls may take together.
    pub timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            calls_per_month: CALLS_PER_MONTH,
            burst: BURST,
            client_calls_per_hour: CLIENT_CALLS_PER_HOUR,
            max_pages: MAX_PAGES,
            cache_ttl: CACHE_TTL,
            timeout: TIMEOUT,
        }
    }
}

/// The route's client, networks, budget and cache, shared by every clone of
/// the state.
pub struct Balances {
    alchemy: Option<Alchemy>,
    networks: Networks,
    limits: Limits,
    budget: Mutex<Budget>,
    held: Mutex<HashMap<Address, Slot>>,
    metrics: Metrics,
}

/// One address's answer: held until a moment, or being read.
enum Slot {
    Held {
        answer: Arc<AddressBalances>,
        until: Instant,
    },
    Reading(Reading),
}

/// An answer being read, which every request for its address awaits.
type Reading = Shared<BoxFuture<'static, Answered>>;

/// An answer, and whether it may be served again: every chain read or not
/// covered, and its pages read to the last or to the page limit.
#[derive(Clone)]
struct Answered {
    balances: Arc<AddressBalances>,
    settled: bool,
}

impl Answered {
    /// `balances`, settled when every chain was read and `whole`.
    fn of(balances: AddressBalances, whole: bool) -> Self {
        let settled = whole && balances.every_chain_read();
        Self {
            balances: Arc::new(balances),
            settled,
        }
    }
}

/// One answer to read: the address, the chains the store holds, the
/// networks covering them, the tokens it keeps and the quotes that value
/// them.
struct Ask {
    address: Address,
    chains: Vec<i64>,
    covered: Vec<Slug>,
    kept: HashSet<ListedAddress>,
    quotes: Arc<Quotes>,
}

/// An answer, and how long a cache may keep it.
struct Served {
    answer: Arc<AddressBalances>,
    fresh_for: Option<Duration>,
}

/// The route's counters.
#[derive(Debug, Default)]
struct Metrics {
    calls: Counter,
    refusals: Family<[(&'static str, &'static str); 1], Counter>,
    failures: Family<[(&'static str, &'static str); 1], Counter>,
}

/// A failure a balance read met, as `balances_failures_total` labels it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Failure {
    /// A page's request or response failed.
    Http,
    /// A page's response passed the size cap.
    TooLarge,
    /// A page's request body was not written or its response did not
    /// parse.
    Shape,
    /// A page's request URL was not built.
    Url,
    /// A network a page reported it could not read.
    Partial,
    /// A balance that did not parse, or a token two rows gave different
    /// balances.
    Balance,
    /// A row or a page error labelled with a network no configured one has.
    Label,
    /// A read task that ended without an answer.
    Stopped,
}

impl Failure {
    /// Every kind, each listed at 0 before its first count.
    const ALL: [Self; 8] = [
        Self::Http,
        Self::TooLarge,
        Self::Shape,
        Self::Url,
        Self::Partial,
        Self::Balance,
        Self::Label,
        Self::Stopped,
    ];

    /// The `kind` label.
    fn name(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::TooLarge => "too_large",
            Self::Shape => "shape",
            Self::Url => "url",
            Self::Partial => "partial",
            Self::Balance => "balance",
            Self::Label => "label",
            Self::Stopped => "stopped",
        }
    }
}

impl From<&AlchemyError> for Failure {
    fn from(error: &AlchemyError) -> Self {
        match error {
            AlchemyError::Http(_) => Self::Http,
            AlchemyError::TooLarge => Self::TooLarge,
            AlchemyError::Shape(_) => Self::Shape,
            AlchemyError::Url(_) => Self::Url,
        }
    }
}

impl Metrics {
    /// Every labelled series at 0, so the first refusal or failure is a rise
    /// a rule's `increase` sees.
    fn start(&self) {
        for spent in Spent::ALL {
            let refused = self.refusals.get_or_create(&[("bucket", spent.name())]);
            drop(refused);
        }
        for kind in Failure::ALL {
            let failed = self.failures.get_or_create(&[("kind", kind.name())]);
            drop(failed);
        }
    }

    fn refused(&self, spent: Spent) {
        self.refusals
            .get_or_create(&[("bucket", spent.name())])
            .inc();
    }

    fn failed(&self, kind: Failure) {
        self.failures.get_or_create(&[("kind", kind.name())]).inc();
    }
}

impl Default for Balances {
    /// No key and no networks: every chain is `notCovered`.
    fn default() -> Self {
        Self::new(None, Networks::default(), Limits::default())
    }
}

/// `GET /v1/balances/{address}` — the address's balances on every chain the
/// API indexes. Always 200 for an address: each chain's status says whether
/// it was read.
pub(crate) async fn balances(
    State(state): State<AppState>,
    headers: HeaderMap,
    ApiPath(address): ApiPath<String>,
) -> Result<Response, ApiError> {
    let address = address.parse_wallet()?;
    let balances = Arc::clone(&state.balances);
    let served = match balances.held(address, Instant::now()) {
        Some(served) => served,
        None => {
            let chains = state.store.chains().await?;
            let quotes = state.quotes().await;
            // The listed tokens stay without their prices, so an answer
            // read while the price source is down still lists them.
            let kept = state
                .listed_tokens
                .iter()
                .copied()
                .chain(quotes.named())
                .collect();
            let ask = Ask {
                address,
                covered: balances.networks.covered(&chains),
                chains,
                kept,
                quotes,
            };
            balances.read(ask, Client::of(&headers)).await
        }
    };
    let cache = served
        .fresh_for
        .map(|fresh| format!("public, max-age={}", fresh.as_secs()))
        .unwrap_or_else(|| "no-store".to_string());
    Ok(([(CACHE_CONTROL, cache)], Json(served.answer.as_ref())).into_response())
}

impl Balances {
    /// Balances read with `alchemy` on `networks`, within `limits`; without a
    /// client every covered chain is `unavailable`.
    pub fn new(alchemy: Option<Alchemy>, networks: Networks, limits: Limits) -> Self {
        let budget = Budget::new(
            limits.calls_per_month,
            limits.burst,
            limits.client_calls_per_hour,
            Instant::now(),
        );
        Self {
            alchemy,
            networks,
            limits,
            budget: Mutex::new(budget),
            held: Mutex::default(),
            metrics: Metrics::default(),
        }
    }

    /// Adds the route's counters to `registry`: `balances_calls_total`, the
    /// paid calls made, `balances_budget_refusals_total`, the calls the
    /// budget refused, by the `bucket` that refused, and
    /// `balances_failures_total`, the failures balance reads met, by their
    /// `kind`.
    pub fn register(&self, registry: &mut Registry) {
        self.metrics.start();
        registry.register(
            "balances_calls",
            "Paid calls the balances route made",
            self.metrics.calls.clone(),
        );
        registry.register(
            "balances_budget_refusals",
            "Balance calls the budget refused, by the bucket that refused",
            self.metrics.refusals.clone(),
        );
        registry.register(
            "balances_failures",
            "Balance reads that met each kind of failure, once per read: a failed page, an unread network or balance, a row or error under an unconfigured network, a stopped read",
            self.metrics.failures.clone(),
        );
    }

    /// The answer held for `address` at `now`, when one is fresh.
    fn held(&self, address: Address, now: Instant) -> Option<Served> {
        let held = self.held_answers();
        let served = match held.get(&address) {
            Some(Slot::Held { answer, until }) if *until > now => Some(Served {
                answer: Arc::clone(answer),
                fresh_for: Some(until.saturating_duration_since(now)),
            }),
            _ => None,
        };
        drop(held);
        served
    }

    /// The answer `ask` wants: the one held or being read, or a new read
    /// charged to `client`.
    async fn read(self: Arc<Self>, ask: Ask, client: Client) -> Served {
        match self.begin(ask, client) {
            Ok(served) => served,
            Err(reading) => self.served(reading.await),
        }
    }

    /// The answer `read` serves at once, or the read to await: the one
    /// running for `address`, or one started now. Every lock is taken and
    /// released here, so none is held across an await.
    fn begin(self: &Arc<Self>, ask: Ask, client: Client) -> Result<Served, Reading> {
        let address = ask.address;
        let now = Instant::now();
        let mut held = self.held_answers();
        match held.get(&address) {
            Some(Slot::Held { answer, until }) if *until > now => {
                let served = Served {
                    answer: Arc::clone(answer),
                    fresh_for: Some(until.saturating_duration_since(now)),
                };
                drop(held);
                return Ok(served);
            }
            Some(Slot::Reading(reading)) => {
                let reading = reading.clone();
                drop(held);
                return Err(reading);
            }
            _ => {}
        }
        let unread = |status| {
            Answered::of(AddressBalances::unread(&ask, &self.networks, status), true)
        };
        let charged = match (&self.alchemy, ask.covered.is_empty()) {
            (_, true) => Err(BalanceStatus::NotCovered),
            (None, false) => Err(BalanceStatus::Unavailable),
            (Some(alchemy), false) => match self.budget().charge(client, now) {
                Ok(()) => Ok(alchemy.clone()),
                Err(spent) => {
                    self.metrics.refused(spent);
                    Err(BalanceStatus::Unavailable)
                }
            },
        };
        let alchemy = match charged {
            Ok(alchemy) => alchemy,
            Err(status) => {
                drop(held);
                return Ok(self.served(unread(status)));
            }
        };
        let failed = unread(BalanceStatus::Failed);
        let reader = Arc::clone(self);
        let task = tokio::spawn(async move {
            let answer = reader.fetch(&alchemy, &ask, client).await;
            reader.settle(address, &answer);
            answer
        });
        let settler = Arc::clone(self);
        let reading: Reading = async move {
            match task.await {
                Ok(answer) => answer,
                Err(stopped) => {
                    tracing::warn!(%stopped, "a balances read stopped");
                    settler.metrics.failed(Failure::Stopped);
                    settler.settle(address, &failed);
                    failed
                }
            }
        }
        .boxed()
        .shared();
        held.insert(address, Slot::Reading(reading.clone()));
        drop(held);
        Err(reading)
    }

    /// Reads `ask` on its covered networks, page by page while `client`'s
    /// share, the shared budget and the time allow.
    async fn fetch(&self, alchemy: &Alchemy, ask: &Ask, client: Client) -> Answered {
        let deadline = Instant::now() + self.limits.timeout;
        let mut read = Read::default();
        let mut page_key: Option<String> = None;
        for page in 0..self.limits.max_pages {
            let within = deadline.saturating_duration_since(Instant::now());
            if within.is_zero() {
                break;
            }
            if page > 0 {
                if let Err(spent) = self.budget().charge(client, Instant::now()) {
                    self.metrics.refused(spent);
                    break;
                }
            }
            self.metrics.calls.inc();
            match alchemy
                .page(ask.address, &ask.covered, page_key.as_deref(), within)
                .await
            {
                Ok(answered) => {
                    match read.add(answered, &self.networks, ask, &self.metrics) {
                        // Every covered network failed: later pages buy nothing.
                        Some(_) if read.fails_all(&self.networks, ask) => break,
                        // Later pages hold only tokens the answer leaves out.
                        Some(_) if read.names_every_kept(&self.networks, ask) => {
                            read.complete = true;
                            break;
                        }
                        Some(next) => {
                            read.capped = page + 1 == self.limits.max_pages;
                            page_key = Some(next);
                        }
                        None => {
                            read.complete = true;
                            break;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, page, "a balances page failed");
                    read.meet(Failure::from(&error), &self.metrics);
                    if page == 0 {
                        read.failed.extend(
                            ask.covered
                                .iter()
                                .filter_map(|slug| self.networks.chain(slug)),
                        );
                    }
                    break;
                }
            }
        }
        read.unlabelled(&self.networks, ask);
        let whole = read.complete || read.capped;
        Answered::of(AddressBalances::of(ask, &self.networks, read), whole)
    }

    /// Holds `answer` for `address` when settled, and forgets it otherwise;
    /// answers past their time go.
    fn settle(&self, address: Address, answer: &Answered) {
        let now = Instant::now();
        let mut held = self.held_answers();
        held.retain(|_, slot| !matches!(slot, Slot::Held { until, .. } if *until <= now));
        match answer.settled {
            true => held.insert(
                address,
                Slot::Held {
                    answer: Arc::clone(&answer.balances),
                    until: now + self.limits.cache_ttl,
                },
            ),
            false => held.remove(&address),
        };
        drop(held);
    }

    /// `answer` as served now: kept for the cache's lifetime when settled.
    fn served(&self, answer: Answered) -> Served {
        let fresh_for = answer.settled.then_some(self.limits.cache_ttl);
        Served {
            answer: answer.balances,
            fresh_for,
        }
    }

    fn held_answers(&self) -> MutexGuard<'_, HashMap<Address, Slot>> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn budget(&self) -> MutexGuard<'_, Budget> {
        self.budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// What an answer's pages read: the kept balances by chain, the chains that
/// failed, the chains any row named, the coins and kept tokens any row
/// named, whether the reading has every kept token, and whether the page
/// limit stopped the reading.
#[derive(Debug, Default)]
struct Read {
    tokens: BTreeMap<i64, BTreeMap<Address, U256>>,
    failed: BTreeSet<i64>,
    rowed: BTreeSet<i64>,
    named: HashSet<ListedAddress>,
    // Each kind of failure the read met, counted once per read: the alert on
    // `balances_failures_total` is sized in failed reads.
    met: BTreeSet<Failure>,
    complete: bool,
    capped: bool,
}

impl Read {
    /// Counts `kind` in `metrics` the first time this read meets it, and
    /// says whether it was the first.
    fn meet(&mut self, kind: Failure, metrics: &Metrics) -> bool {
        let first = self.met.insert(kind);
        if first {
            metrics.failed(kind);
        }
        first
    }

    /// Whether every network `ask` covers has failed.
    fn fails_all(&self, networks: &Networks, ask: &Ask) -> bool {
        ask.covered
            .iter()
            .filter_map(|slug| networks.chain(slug))
            .all(|chain_id| self.failed.contains(&chain_id))
    }

    /// Whether the rows named the coin of every network `ask` covers and
    /// every token it keeps there, a zero balance included.
    fn names_every_kept(&self, networks: &Networks, ask: &Ask) -> bool {
        let covered: BTreeSet<i64> = ask
            .covered
            .iter()
            .filter_map(|slug| networks.chain(slug))
            .collect();
        let coins = covered.iter().map(|&chain_id| ListedAddress {
            chain_id,
            address: NATIVE_COIN,
        });
        let tokens = ask
            .kept
            .iter()
            .filter(|token| covered.contains(&token.chain_id))
            .copied();
        coins.chain(tokens).all(|token| self.named.contains(&token))
    }

    /// After a row or a page error labelled with no configured network, fails
    /// each covered network no row named: its rows may be the ones under that
    /// label.
    fn unlabelled(&mut self, networks: &Networks, ask: &Ask) {
        if !self.met.contains(&Failure::Label) {
            return;
        }
        let unrowed = ask
            .covered
            .iter()
            .filter_map(|slug| networks.chain(slug))
            .filter(|chain_id| !self.rowed.contains(chain_id));
        self.failed.extend(unrowed);
    }

    /// Adds `page`'s coins and `ask`'s kept tokens, and the networks it
    /// failed, each kind of failure counted once per read; the key to the
    /// next page, when there is one. A page error naming no network `ask`
    /// covers fails every covered network; a token two rows give different
    /// balances fails its network.
    fn add(
        &mut self,
        page: Page,
        networks: &Networks,
        ask: &Ask,
        metrics: &Metrics,
    ) -> Option<String> {
        if let Some(error) = page.error {
            let named: BTreeSet<i64> = error
                .partial_errors
                .iter()
                .filter(|failure| ask.covered.contains(&failure.network))
                .filter_map(|failure| networks.chain(&failure.network))
                .collect();
            match named.is_empty() {
                true => self
                    .failed
                    .extend(ask.covered.iter().filter_map(|slug| networks.chain(slug))),
                false => self.failed.extend(named),
            }
            self.meet(Failure::Partial, metrics);
            for failure in &error.partial_errors {
                if networks.chain(&failure.network).is_none()
                    && self.meet(Failure::Label, metrics)
                {
                    tracing::warn!(
                        network = %failure.network,
                        "a balances page error names no configured network"
                    );
                }
            }
        }
        for holding in page.data.tokens {
            let Some(chain_id) = networks.chain(&holding.network) else {
                if self.meet(Failure::Label, metrics) {
                    tracing::warn!(
                        network = %holding.network,
                        "a balances row names no configured network"
                    );
                }
                continue;
            };
            self.rowed.insert(chain_id);
            let Some(token) = holding.token() else {
                continue;
            };
            let listed = ListedAddress {
                chain_id,
                address: token,
            };
            if token != NATIVE_COIN && !ask.kept.contains(&listed) {
                continue;
            }
            self.named.insert(listed);
            match holding.balance() {
                Some(balance) => {
                    let held = self.tokens.entry(chain_id).or_default();
                    if *held.entry(token).or_insert(balance) != balance {
                        self.meet(Failure::Balance, metrics);
                        self.failed.insert(chain_id);
                    }
                }
                None => {
                    self.meet(Failure::Balance, metrics);
                    self.failed.insert(chain_id);
                }
            }
        }
        page.data.page_key
    }
}

impl AddressBalances {
    /// `read` on the chains `ask` names, valued at its quotes.
    fn of(ask: &Ask, networks: &Networks, mut read: Read) -> Self {
        let quotes = &ask.quotes;
        let chains = ask
            .chains
            .iter()
            .map(|&chain_id| match networks.slug(chain_id) {
                None => ChainBalances::unread(chain_id, BalanceStatus::NotCovered),
                Some(_) if read.failed.contains(&chain_id) => {
                    ChainBalances::unread(chain_id, BalanceStatus::Failed)
                }
                Some(_) => ChainBalances::read(
                    chain_id,
                    read.tokens.remove(&chain_id).unwrap_or_default(),
                    quotes,
                ),
            })
            .collect();
        Self {
            address: ask.address,
            priced_at: quotes.taken_at(),
            complete: read.complete,
            chains,
        }
    }

    /// No call made: each covered chain `ask` names is `status`.
    fn unread(ask: &Ask, networks: &Networks, status: BalanceStatus) -> Self {
        let chains: Vec<ChainBalances> = ask
            .chains
            .iter()
            .map(|&chain_id| match networks.slug(chain_id) {
                Some(_) => ChainBalances::unread(chain_id, status),
                None => ChainBalances::unread(chain_id, BalanceStatus::NotCovered),
            })
            .collect();
        let complete = chains
            .iter()
            .all(|chain| chain.status == BalanceStatus::NotCovered);
        Self {
            address: ask.address,
            priced_at: None,
            complete,
            chains,
        }
    }

    /// Whether every chain was read or is not covered.
    fn every_chain_read(&self) -> bool {
        self.chains.iter().all(|chain| {
            matches!(chain.status, BalanceStatus::Ok | BalanceStatus::NotCovered)
        })
    }
}

impl ChainBalances {
    /// A chain read: its coin first, then by token, valued at `quotes`;
    /// a zero balance is left out.
    fn read(chain_id: i64, tokens: BTreeMap<Address, U256>, quotes: &Quotes) -> Self {
        let mut tokens: Vec<TokenBalance> = tokens
            .into_iter()
            .filter(|(_, balance)| !balance.is_zero())
            .map(|(token, balance)| {
                TokenBalance::of(token, U512::from(balance), quotes.of(chain_id, token))
            })
            .collect();
        tokens.sort_by_key(|token| (token.token != NATIVE_COIN, token.token));
        Self {
            chain_id,
            status: BalanceStatus::Ok,
            tokens,
        }
    }

    /// A chain not read, for the reason `status` gives.
    fn unread(chain_id: i64, status: BalanceStatus) -> Self {
        Self {
            chain_id,
            status,
            tokens: Vec::new(),
        }
    }
}

impl TokenBalance {
    /// `balance` units of `token`, with the worth `quote` gives them.
    fn of(token: Address, balance: U512, quote: Option<&Quote>) -> Self {
        let TokenValue {
            symbol,
            decimals,
            value,
            usd,
        } = TokenValue::of(balance, quote);
        Self {
            token,
            symbol,
            decimals,
            balance: Amount {
                amount: balance,
                value,
                usd,
            },
        }
    }
}
