//! USD prices for `/v1/stats`, from a [`PriceSource`]: each coin's price,
//! decimals, symbol, confidence and the time it was priced, and the chains
//! the source names. The store keeps token units; these prices value them
//! when the answer is computed.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
        HashSet,
    },
    fmt,
    future::Future,
    str::FromStr,
    sync::{
        Mutex,
        MutexGuard,
    },
    time::{
        Duration,
        SystemTime,
        UNIX_EPOCH,
    },
};

use alloy::primitives::{
    Address,
    U512,
};
use icu_properties::{
    props::{
        DefaultIgnorableCodePoint,
        GeneralCategory,
        GeneralCategoryGroup,
    },
    CodePointMapData,
    CodePointSetData,
};
use serde::{
    de::{
        DeserializeOwned,
        IgnoredAny,
    },
    Deserialize,
};
use serde_json::value::RawValue;
use tokio::task::JoinSet;
use url::Url;

use super::model::{
    PriceList,
    TokenPrice,
    TokenValue,
    Usd,
};
use crate::{
    chain::NATIVE_COIN,
    db::{
        Candidate,
        ListedAddress,
        ListedAddressError,
        NamedTokens,
    },
};

/// How the source names a chain's own coin.
const SOURCE_COIN: Address = Address::ZERO;

/// The least confidence a price is used at. The source scores a price by
/// the liquidity of the markets it reads; real tokens score 0.99 and above.
const CONFIDENCE: f64 = 0.9;

/// Coins per request, about 5 KB of path.
const BATCH: usize = 100;

/// How long one request may take.
const TIMEOUT: Duration = Duration::from_secs(5);

/// The largest answer read, against a source that keeps sending.
const MAX_BODY: usize = 1 << 20;

/// How old a held price may be and still value a token.
const MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// How far past the computation's clock a quote's time may be: the clocks
/// of the source and the API differ by seconds, and a quote dated later
/// than this values nothing.
const MAX_AHEAD: Duration = Duration::from_secs(5 * 60);

/// The most decimals a token may have and be priced: `10^(decimals + 16)`
/// must fit the arithmetic.
const MAX_DECIMALS: u32 = 77;

/// The priced tokens a chain names and keeps asking for beside its coin:
/// those valued now first, then those that moved the most USD at their last
/// confident prices. A deposit of dust cannot buy a place, and a token that
/// lost its price cannot hold one against a token that has one. With
/// [`CANDIDATES_PER_CHAIN`](crate::db::CANDIDATES_PER_CHAIN) new ones, a computation asks at most 141 coins
/// per chain, and the deployment's listed tokens beside them, which take
/// none of these places.
pub const KEPT_PER_CHAIN: usize = 100;

/// The places of a [`Price`]: it counts units of 10^-18 USD.
const PRICE_DECIMALS: u8 = 18;

/// The longest symbol served; a token's creator writes it.
const MAX_SYMBOL: usize = 32;

/// The general categories a symbol may not hold beside the default
/// ignorable code points: format characters (Cf), which reorder, join or
/// tag text without width; the space, line and paragraph separators (Zs,
/// Zl, Zp), the plain space aside; and private-use and unassigned code
/// points (Co, Cn), which render as each font chooses. Unassigned follows
/// the compiled `icu_properties` data, so a character newer than it is
/// refused until the crate is upgraded.
const HIDDEN: GeneralCategoryGroup = GeneralCategoryGroup::Format
    .union(GeneralCategoryGroup::SpaceSeparator)
    .union(GeneralCategoryGroup::LineSeparator)
    .union(GeneralCategoryGroup::ParagraphSeparator)
    .union(GeneralCategoryGroup::PrivateUse)
    .union(GeneralCategoryGroup::Unassigned);

/// The blank Braille pattern: a symbol (So) that renders as an empty cell.
const BLANK: char = '\u{2800}';

/// Where `/v1/stats` reads USD prices and the chains they are for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PriceSource {
    /// DefiLlama, with no key: prices from `coins.llama.fi`, chains from
    /// `api.llama.fi/v2/chains`, each named by its entry's `name`,
    /// lowercased.
    #[default]
    DefiLlama,
}

/// Why a price source does not parse.
#[derive(Debug, thiserror::Error)]
#[error("not a price source; the one known is `defillama`: {0:?}")]
pub struct PriceSourceError(String);

impl FromStr for PriceSource {
    type Err = PriceSourceError;

    fn from_str(text: &str) -> Result<Self, PriceSourceError> {
        match text {
            "defillama" => Ok(Self::DefiLlama),
            _ => Err(PriceSourceError(text.to_string())),
        }
    }
}

impl fmt::Display for PriceSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DefiLlama => f.write_str("defillama"),
        }
    }
}

impl PriceSource {
    /// Where a server on `base` answering as this source does answers.
    #[cfg(feature = "test-helpers")]
    fn endpoints_under(self, base: &Url) -> Endpoints {
        let base = base.as_str().trim_end_matches('/');
        match self {
            Self::DefiLlama => Endpoints {
                prices: base.to_string(),
                chains: format!("{base}/v2/chains"),
            },
        }
    }

    /// Where the source answers.
    fn endpoints(self) -> Endpoints {
        match self {
            Self::DefiLlama => Endpoints {
                prices: "https://coins.llama.fi".to_string(),
                chains: "https://api.llama.fi/v2/chains".to_string(),
            },
        }
    }

    /// The chains the source lists at `endpoint`, named as it names them
    /// in coin ids.
    async fn chain_names(
        self,
        client: &reqwest::Client,
        endpoint: &str,
    ) -> Result<ChainNames, PriceFetchError> {
        let url = Url::parse(endpoint)?;
        match self {
            Self::DefiLlama => Ok(ListedChain::names(client.fetch(url).await?)),
        }
    }

    /// The source's id of `coin` among `chains`: `<chain>:0x…`, the
    /// chain's own coin as the zero address; `None` on a chain the source
    /// does not name.
    pub fn coin_id(self, chains: &ChainNames, coin: &ListedAddress) -> Option<String> {
        match self {
            Self::DefiLlama => {
                let chain = chains.name(coin.chain_id)?;
                let token = if coin.address == NATIVE_COIN {
                    SOURCE_COIN
                } else {
                    coin.address
                };
                Some(format!("{chain}:{token:#x}"))
            }
        }
    }

    /// The request under `endpoint` for one batch of coin ids.
    fn price_url(self, endpoint: &str, ids: &[&String]) -> Result<Url, PriceFetchError> {
        let ids: Vec<&str> = ids.iter().map(|id| id.as_str()).collect();
        let mut url = Url::parse(endpoint)?;
        match self {
            Self::DefiLlama => {
                url.path_segments_mut()
                    .map_err(|()| PriceFetchError::Base(endpoint.to_string()))?
                    .pop_if_empty()
                    .extend(["prices", "current", &ids.join(",")]);
            }
        }
        Ok(url)
    }

    /// What the source answers at `url` for the coin ids `asked`: each
    /// coin's quote at unix second `now`, or `None` where the answer is not
    /// confident or does not hold. A coin the source answers unasked is
    /// dropped before anything reads it.
    async fn prices(
        self,
        client: reqwest::Client,
        url: Url,
        asked: &BTreeSet<String>,
        now: i64,
    ) -> Result<HashMap<String, Option<Quote>>, PriceFetchError> {
        match self {
            Self::DefiLlama => {
                let answer: Answer = client.fetch(url).await?;
                Ok(answer
                    .coins
                    .into_iter()
                    .filter(|(id, _)| asked.contains(id))
                    .map(|(id, priced)| {
                        if priced.ahead_of(now) {
                            tracing::warn!(
                                coin = ?id,
                                timestamp = priced.timestamp,
                                now,
                                "price dated past the clock: not used"
                            );
                        }
                        (id, priced.quote(now))
                    })
                    .collect())
            }
        }
    }
}

/// Where a source answers: its prices under `prices`, its chain list at
/// `chains`.
#[derive(Clone, Debug)]
struct Endpoints {
    prices: String,
    chains: String,
}

/// A chain id as a source lists it: a number, a decimal string, or none.
#[derive(Deserialize)]
#[serde(untagged)]
enum ListedChainId {
    Number(i64),
    Text(String),
    Other(IgnoredAny),
}

impl ListedChainId {
    fn chain_id(&self) -> Option<i64> {
        match self {
            Self::Number(chain_id) => Some(*chain_id),
            Self::Text(text) => text.parse().ok(),
            Self::Other(_) => None,
        }
    }
}

/// One entry of DefiLlama's chain list.
#[derive(Deserialize)]
pub struct ListedChain {
    #[serde(rename = "chainId")]
    chain_id: Option<ListedChainId>,
    name: String,
}

impl ListedChain {
    /// Each listed chain with an id, named by its entry's `name`,
    /// lowercased.
    pub fn names(listed: Vec<Self>) -> ChainNames {
        ChainNames::of(listed.into_iter().filter_map(|entry| {
            let chain_id = entry.chain_id.as_ref().and_then(ListedChainId::chain_id)?;
            Some((chain_id, entry.name.to_lowercase()))
        }))
    }
}

/// The name the source gives each chain it prices, by chain id. A chain
/// missing here, a testnet, is never priced.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChainNames(pub BTreeMap<i64, String>);

impl ChainNames {
    /// The `named` chains whose names fit a price request's path: ASCII
    /// letters, digits, spaces, `-`, `_` and `.`. A name two ids share names
    /// neither, since the source prices it as one chain. Where names share
    /// an id (56 is `bsc` and `binance`), the least is kept, so a reordered
    /// list names the chain the same way.
    fn of(named: impl IntoIterator<Item = (i64, String)>) -> Self {
        let named: BTreeSet<(i64, String)> = named
            .into_iter()
            .filter(|(_, name)| Self::fits(name))
            .collect();
        let mut ids: BTreeMap<&str, BTreeSet<i64>> = BTreeMap::new();
        for (chain_id, name) in &named {
            ids.entry(name).or_default().insert(*chain_id);
        }
        for (name, ids) in ids.iter().filter(|(_, ids)| ids.len() > 1) {
            tracing::warn!(
                name,
                ?ids,
                "chain name given to several chain ids: none is priced"
            );
        }
        let mut chains = BTreeMap::new();
        for (chain_id, name) in &named {
            if ids.get(name.as_str()).is_some_and(|ids| ids.len() == 1) {
                chains.entry(*chain_id).or_insert_with(|| name.clone());
            }
        }
        Self(chains)
    }

    /// Whether `name` fits a price request's path.
    fn fits(name: &str) -> bool {
        !name.is_empty()
            && name.bytes().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b' ' | b'-' | b'_' | b'.')
            })
    }

    /// The source's name for `chain_id`.
    pub fn name(&self, chain_id: i64) -> Option<&str> {
        self.0.get(&chain_id).map(String::as_str)
    }
}

/// A coin priced as another, its twin: a testnet coin, which no source
/// names, takes the price of the mainnet coin it stands for, decimals
/// included, so the two share decimals. Written
/// `<chain id>:<address> <chain id>:<address>`, the coin first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PriceTwin {
    /// The coin served.
    pub coin: ListedAddress,
    /// The coin the source is asked for in its place.
    pub twin: ListedAddress,
}

/// Why a price twin does not parse.
#[derive(Debug, thiserror::Error)]
pub enum PriceTwinError {
    /// Not two coins apart.
    #[error("not `<chain id>:<address> <chain id>:<address>`: {0:?}")]
    Shape(String),
    /// A coin that does not parse.
    #[error(transparent)]
    Coin(#[from] ListedAddressError),
}

impl FromStr for PriceTwin {
    type Err = PriceTwinError;

    fn from_str(text: &str) -> Result<Self, PriceTwinError> {
        let mut coins = text.split_whitespace();
        match (coins.next(), coins.next(), coins.next()) {
            (Some(coin), Some(twin), None) => Ok(Self {
                coin: coin.parse()?,
                twin: twin.parse()?,
            }),
            _ => Err(PriceTwinError::Shape(text.to_string())),
        }
    }
}

impl fmt::Display for PriceTwin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.coin, self.twin)
    }
}

/// Each coin priced as its twin, by coin.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PriceTwins(HashMap<ListedAddress, ListedAddress>);

/// Why a set of price twins is refused.
#[derive(Debug, thiserror::Error)]
pub enum PriceTwinsError {
    /// A coin given two twins.
    #[error("{0} is given a twin twice")]
    Twice(ListedAddress),
    /// A twin that is itself priced as a twin, which would serve its coin
    /// at another coin's price.
    #[error("{0} is a twin and has a twin of its own")]
    Chained(ListedAddress),
}

impl PriceTwins {
    /// The `twins`, each coin at most once, and no twin a coin with a twin
    /// of its own.
    pub fn of(
        twins: impl IntoIterator<Item = PriceTwin>,
    ) -> Result<Self, PriceTwinsError> {
        let mut by_coin = HashMap::new();
        for PriceTwin { coin, twin } in twins {
            if by_coin.insert(coin, twin).is_some() {
                return Err(PriceTwinsError::Twice(coin));
            }
        }
        if let Some(twin) = by_coin.values().find(|twin| by_coin.contains_key(twin)) {
            return Err(PriceTwinsError::Chained(*twin));
        }
        Ok(Self(by_coin))
    }

    /// The coin the source is asked for in place of `coin`: its twin, or
    /// itself.
    fn asked_as<'a>(&'a self, coin: &'a ListedAddress) -> &'a ListedAddress {
        self.0.get(coin).unwrap_or(coin)
    }
}

/// A price in units of 10^-18 USD.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Price(pub U512);

/// Why a price does not parse.
#[derive(Debug, thiserror::Error)]
#[error("not a price: {0}")]
pub struct PriceError(String);

impl FromStr for Price {
    type Err = PriceError;

    /// A non-negative JSON number, `3412.53`, `1` or `1.2e-5`, exactly;
    /// digits past 10^-18 are dropped.
    fn from_str(text: &str) -> Result<Self, PriceError> {
        let refused = || PriceError(text.to_string());
        let (mantissa, exponent) = match text.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => {
                (mantissa, exponent.parse::<i32>().map_err(|_| refused())?)
            }
            None => (text, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{fraction}");
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(refused());
        }
        let fraction_len = i32::try_from(fraction.len()).map_err(|_| refused())?;
        let shift = exponent
            .checked_add(i32::from(PRICE_DECIMALS))
            .and_then(|shift| shift.checked_sub(fraction_len))
            .ok_or_else(refused)?;
        let digits = U512::from_str_radix(&digits, 10).map_err(|_| refused())?;
        let scaled = if shift >= 0 {
            digits.checked_mul(ten_to(shift.unsigned_abs()).ok_or_else(refused)?)
        } else {
            ten_to(shift.unsigned_abs()).map(|divisor| digits / divisor)
        };
        scaled.map(Self).ok_or_else(refused)
    }
}

impl fmt::Display for Price {
    /// USD per whole token, at up to 18 places: `3412.53`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Decimal {
            units: self.0,
            decimals: PRICE_DECIMALS,
        }
        .fmt(f)
    }
}

/// `units` after `decimals` places, trailing zeros dropped: `1500000` at 6
/// decimals is `1.5`.
struct Decimal {
    units: U512,
    decimals: u8,
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let digits = self.units.to_string();
        let decimals = usize::from(self.decimals);
        if decimals == 0 {
            return f.write_str(&digits);
        }
        let padded = format!("{digits:0>width$}", width = decimals + 1);
        let (whole, fraction) = padded.split_at(padded.len() - decimals);
        match fraction.trim_end_matches('0') {
            "" => f.write_str(whole),
            fraction => write!(f, "{whole}.{fraction}"),
        }
    }
}

/// 10^`power`, when it fits.
fn ten_to(power: u32) -> Option<U512> {
    U512::from(10u8).checked_pow(U512::from(power))
}

/// A coin as the source knows it: what it is called, its decimals and its
/// price, with the unix second it was priced at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quote {
    /// What the coin is called, as the source names it: kept for a listed
    /// coin or a chain's own coin only, none for any other.
    pub symbol: Option<String>,
    /// Its decimals.
    pub decimals: u8,
    /// Its price.
    pub price: Price,
    /// The unix second it was priced at.
    pub at: i64,
}

impl Quote {
    /// This quote with its symbol only when `kept`: for a listed token or a
    /// chain's own coin, whose symbol names that one coin.
    fn keeping_symbol(self, kept: bool) -> Self {
        Self {
            symbol: self.symbol.filter(|_| kept),
            ..self
        }
    }

    /// `amount` token units after the decimals, as a decimal string:
    /// `1500000` at 6 decimals is `1.5`.
    pub(crate) fn value(&self, amount: U512) -> String {
        Decimal {
            units: amount,
            decimals: self.decimals,
        }
        .to_string()
    }

    /// `amount` token units in USD, truncated to the cent; `None` when the
    /// arithmetic overflows.
    pub(crate) fn usd(&self, amount: U512) -> Option<Usd> {
        let divisor = ten_to(u32::from(self.decimals) + 16)?;
        amount
            .checked_mul(self.price.0)
            .map(|product| Usd::from_cents(product / divisor))
    }

    /// `amount` token units valued at this quote; unpriced when the
    /// arithmetic overflows.
    fn token_value(&self, amount: U512) -> TokenValue {
        match self.usd(amount) {
            Some(usd) => TokenValue {
                symbol: self.symbol.clone(),
                decimals: Some(self.decimals),
                value: Some(self.value(amount)),
                usd: Some(usd),
            },
            None => TokenValue::default(),
        }
    }

    /// `amount` token units in units of 10^-18 USD, a rank finer than
    /// cents; `None` when the arithmetic overflows.
    fn worth(&self, amount: U512) -> Option<U512> {
        let divisor = ten_to(u32::from(self.decimals))?;
        amount
            .checked_mul(self.price.0)
            .map(|product| product / divisor)
    }
}

/// One coin of a source's answer.
#[derive(Deserialize)]
pub struct Priced {
    /// The price, as the source writes the number.
    pub price: Box<RawValue>,
    /// The coin's decimals.
    pub decimals: Option<u64>,
    /// What the coin is called.
    pub symbol: Option<String>,
    /// How sure the source is of the price.
    pub confidence: Option<f64>,
    /// The unix second it was priced at.
    pub timestamp: i64,
}

/// A source's answer: the coins it knows, by the id asked.
#[derive(Deserialize)]
struct Answer {
    coins: HashMap<String, Priced>,
}

impl Priced {
    /// The symbol as served: at most [`MAX_SYMBOL`] characters, none of
    /// them a control character, a default ignorable code point, [`BLANK`]
    /// or one in [`HIDDEN`] other than the plain space, which a symbol
    /// could use to pass for another. A plain space stands only between
    /// two other characters, never at an edge or beside another, and an
    /// empty symbol is none.
    pub fn symbol(&self) -> Option<String> {
        let ignorable = CodePointSetData::new::<DefaultIgnorableCodePoint>();
        let category = CodePointMapData::<GeneralCategory>::new();
        self.symbol
            .as_deref()
            .filter(|symbol| {
                !symbol.is_empty()
                    && symbol.chars().count() <= MAX_SYMBOL
                    && !symbol.starts_with(' ')
                    && !symbol.ends_with(' ')
                    && !symbol.contains("  ")
                    && !symbol.chars().any(|c| {
                        c.is_control()
                            || ignorable.contains(c)
                            || c == BLANK
                            || c != ' ' && HIDDEN.contains(category.get(c))
                    })
            })
            .map(str::to_string)
    }

    /// Whether this answer is dated more than [`MAX_AHEAD`] past unix
    /// second `now`.
    fn ahead_of(&self, now: i64) -> bool {
        self.timestamp > now.saturating_add(MAX_AHEAD.as_secs() as i64)
    }

    /// The quote this answer gives at unix second `now`, when it is
    /// confident, dated no later than [`MAX_AHEAD`] past `now`, and every
    /// field holds.
    fn quote(&self, now: i64) -> Option<Quote> {
        let decimals = self.decimals.filter(|d| *d <= u64::from(MAX_DECIMALS))?;
        if self.confidence? < CONFIDENCE || self.ahead_of(now) {
            return None;
        }
        Some(Quote {
            symbol: self.symbol(),
            decimals: u8::try_from(decimals).ok()?,
            price: self.price.get().parse().ok()?,
            at: self.timestamp,
        })
    }
}

/// The prices one computation values its tokens at, by coin.
#[derive(Debug, Default)]
pub struct Quotes(pub HashMap<ListedAddress, Quote>);

impl NamedTokens for Quotes {
    /// The priced tokens; each chain's coin is named whether priced or not.
    fn named(&self) -> Vec<ListedAddress> {
        self.0
            .keys()
            .filter(|coin| coin.address != NATIVE_COIN)
            .copied()
            .collect()
    }
}

impl Quotes {
    /// The quote of `token` on `chain_id`, when it is priced.
    pub(crate) fn of(&self, chain_id: i64, token: Address) -> Option<&Quote> {
        self.0.get(&ListedAddress {
            chain_id,
            address: token,
        })
    }

    /// The unix second of the oldest price held.
    pub(crate) fn taken_at(&self) -> Option<i64> {
        self.0.values().map(|quote| quote.at).min()
    }
}

/// A coin priced with confidence at least once: its last confident quote,
/// and whether the source's latest answer for it was confident too.
#[derive(Clone, Debug)]
pub struct Known {
    /// Its last confident quote.
    pub quote: Quote,
    /// Whether the source's latest answer for it was confident.
    pub current: bool,
}

impl Known {
    /// Whether the quote values its coin: the source's latest answer was
    /// confident, and the price is from `oldest` on.
    fn values(&self, oldest: i64) -> bool {
        self.current && self.quote.at >= oldest
    }
}

/// The coins a source priced with confidence, by coin: the tokens each
/// computation asks again, and the quotes it may value them at.
#[derive(Debug, Default)]
pub struct Book(pub HashMap<ListedAddress, Known>);

impl Book {
    /// What the source answered for `coin`: a confident quote replaces the
    /// last one, and any other answer leaves it unable to value the coin
    /// while keeping the coin known.
    fn learn(&mut self, coin: ListedAddress, quote: Option<Quote>) {
        match quote {
            Some(quote) => {
                self.0.insert(
                    coin,
                    Known {
                        quote,
                        current: true,
                    },
                );
            }
            None => {
                if let Some(known) = self.0.get_mut(&coin) {
                    known.current = false;
                }
            }
        }
    }

    /// Keep each chain's own coin, each known `listed` coin, moved or not,
    /// and, per chain, the [`KEPT_PER_CHAIN`] other known `candidates`
    /// ranked by whether they value now, then by the USD they moved at their
    /// last confident quote, ties by token; forget the rest. A coin that lost
    /// its price never outranks one that has one, and a listed coin takes
    /// none of those places.
    pub fn keep<'a>(
        &mut self,
        candidates: impl IntoIterator<Item = &'a Candidate>,
        listed: &[ListedAddress],
    ) {
        let oldest = Self::oldest();
        let mut chains: HashMap<i64, Vec<(bool, U512, ListedAddress)>> = HashMap::new();
        let mut kept: HashMap<ListedAddress, Known> = listed
            .iter()
            .filter_map(|coin| Some((*coin, self.0.get(coin)?.clone())))
            .collect();
        for candidate in candidates {
            let Some(known) = self.0.get(&candidate.coin) else {
                continue;
            };
            if kept.contains_key(&candidate.coin) {
                continue;
            }
            if candidate.coin.address == NATIVE_COIN {
                kept.insert(candidate.coin, known.clone());
                continue;
            }
            let worth = candidate.moved().and_then(|moved| known.quote.worth(moved));
            if let Some(worth) = worth {
                let chain = chains.entry(candidate.coin.chain_id).or_default();
                chain.push((known.values(oldest), worth, candidate.coin));
            }
        }
        for mut ranked in chains.into_values() {
            ranked.sort_by(|(now_a, a, x), (now_b, b, y)| {
                now_b
                    .cmp(now_a)
                    .then(b.cmp(a))
                    .then(x.address.cmp(&y.address))
            });
            for (_, _, coin) in ranked.into_iter().take(KEPT_PER_CHAIN) {
                if let Some(known) = self.0.get(&coin) {
                    kept.insert(coin, known.clone());
                }
            }
        }
        self.0 = kept;
    }

    /// The oldest unix second a quote may be from and still value its coin.
    fn oldest() -> i64 {
        unix_now().saturating_sub(MAX_AGE.as_secs() as i64)
    }

    /// The quotes that value their coins now: the source's latest answer
    /// was confident, and the price is under a day old.
    pub fn quotes(&self) -> Quotes {
        let oldest = Self::oldest();
        Quotes(
            self.0
                .iter()
                .filter(|(_, known)| known.values(oldest))
                .map(|(coin, known)| (*coin, known.quote.clone()))
                .collect(),
        )
    }
}

/// A price source, the chains it last listed, the coins it prices as
/// their twins, and the coins it priced with confidence. The one stats
/// computation running at a time asks it, so it has one writer.
pub struct Prices {
    source: PriceSource,
    endpoints: Endpoints,
    client: reqwest::Client,
    twins: PriceTwins,
    chains: Mutex<ChainNames>,
    book: Mutex<Book>,
}

impl Prices {
    /// Prices from `source`, at its own endpoints.
    pub fn new(source: PriceSource) -> Self {
        Self::at(source, source.endpoints())
    }

    /// Prices from a server on `base` that answers as `source` does.
    #[cfg(feature = "test-helpers")]
    pub fn mock(source: PriceSource, base: &Url) -> Self {
        Self::at(source, source.endpoints_under(base))
    }

    fn at(source: PriceSource, endpoints: Endpoints) -> Self {
        Self {
            source,
            endpoints,
            client: reqwest::Client::new(),
            twins: PriceTwins::default(),
            chains: Mutex::default(),
            book: Mutex::default(),
        }
    }

    /// The same prices, each coin of `twins` asked as its twin and served
    /// under its own key.
    pub fn twins(self, twins: PriceTwins) -> Self {
        Self { twins, ..self }
    }

    /// Whether `coin` is priced: the source names the chain of the coin it
    /// is asked as, its twin's or its own.
    fn prices(&self, chains: &ChainNames, coin: &ListedAddress) -> bool {
        chains.name(self.twins.asked_as(coin).chain_id).is_some()
    }

    /// The coins priced with confidence before and kept, which stay among
    /// those asked whatever their latest answer: a token anybody wrote
    /// cannot push them out.
    pub(crate) fn priced_before(&self) -> Vec<ListedAddress> {
        let book = self.book();
        let coins = book.0.keys().copied().collect();
        drop(book);
        coins
    }

    /// The quotes held from the computations before, those that value their
    /// coins now, without asking the source.
    pub(crate) fn held(&self) -> Quotes {
        self.book().quotes()
    }

    /// The chains the source lists now; when the list fails, the last list
    /// it gave, and before any, none.
    async fn chains(&self) -> ChainNames {
        let listed = self
            .source
            .chain_names(&self.client, &self.endpoints.chains)
            .await;
        let mut chains = self.held_chains();
        match listed {
            Ok(listed) => *chains = listed,
            Err(error) => {
                tracing::warn!(%error, "the chain list failed; the last one names the chains")
            }
        }
        let names = chains.clone();
        drop(chains);
        names
    }

    /// Prices for `candidates` and the deployment's `listed` coins, asked
    /// now on the chains the source lists, a coin with a twin asked as its
    /// twin and served under its own key. A quote keeps the source's
    /// symbol only for a `listed` coin or a chain's own coin. A coin the
    /// source prices with confidence takes the new quote, and one it answers
    /// otherwise is not valued until it is again; a request that fails
    /// keeps the quotes of its coins. A quote older than a day, or dated
    /// more than [`MAX_AHEAD`] past now, values nothing. Each listed chain
    /// keeps its priced `listed` coins and the [`KEPT_PER_CHAIN`] other
    /// priced coins that moved the most USD; the rest, and every coin of a
    /// chain the list no longer names, are forgotten and not valued.
    pub(crate) async fn quotes(
        &self,
        candidates: &[Candidate],
        listed: &[ListedAddress],
    ) -> Quotes {
        let chains = self.chains().await;
        let mut ids: HashMap<String, HashSet<ListedAddress>> = HashMap::new();
        for coin in candidates
            .iter()
            .map(|candidate| &candidate.coin)
            .chain(listed)
        {
            if let Some(id) = self.source.coin_id(&chains, self.twins.asked_as(coin)) {
                ids.entry(id).or_default().insert(*coin);
            }
        }
        let mut asked: Vec<&String> = ids.keys().collect();
        asked.sort();
        let now = unix_now();
        let mut requests = JoinSet::new();
        for batch in asked.chunks(BATCH) {
            let url = self.source.price_url(&self.endpoints.prices, batch);
            let batch: BTreeSet<String> = batch.iter().map(|id| id.to_string()).collect();
            let (source, client) = (self.source, self.client.clone());
            requests.spawn(async move { source.prices(client, url?, &batch, now).await });
        }
        let mut fresh = HashMap::new();
        while let Some(answer) = requests.join_next().await {
            match answer {
                Ok(Ok(answer)) => fresh.extend(answer),
                Ok(Err(error)) => {
                    tracing::warn!(%error, "a price request failed; its coins keep their last prices")
                }
                Err(stopped) => {
                    tracing::warn!(%stopped, "a price request stopped; its coins keep their last prices")
                }
            }
        }
        let listed_coins: HashSet<&ListedAddress> = listed.iter().collect();
        let mut book = self.book();
        for (id, quote) in fresh {
            for coin in ids.get(&id).into_iter().flatten() {
                let kept = coin.address == NATIVE_COIN || listed_coins.contains(coin);
                let quote = quote.clone().map(|quote| quote.keeping_symbol(kept));
                book.learn(*coin, quote);
            }
        }
        let listed: Vec<ListedAddress> = listed
            .iter()
            .filter(|coin| self.prices(&chains, coin))
            .copied()
            .collect();
        book.keep(
            candidates
                .iter()
                .filter(|candidate| self.prices(&chains, &candidate.coin)),
            &listed,
        );
        let quotes = book.quotes();
        drop(book);
        quotes
    }

    fn held_chains(&self) -> MutexGuard<'_, ChainNames> {
        self.chains
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn book(&self) -> MutexGuard<'_, Book> {
        self.book
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A client asking a price source.
trait Fetch {
    /// One request, its answer read up to [`MAX_BODY`] and parsed.
    fn fetch<T: DeserializeOwned>(
        &self,
        url: Url,
    ) -> impl Future<Output = Result<T, PriceFetchError>> + Send;
}

impl Fetch for reqwest::Client {
    async fn fetch<T: DeserializeOwned>(&self, url: Url) -> Result<T, PriceFetchError> {
        let mut response = self
            .get(url)
            .timeout(TIMEOUT)
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > MAX_BODY {
                return Err(PriceFetchError::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&body)?)
    }
}

/// Why a request to the price source gave nothing.
#[derive(Debug, thiserror::Error)]
enum PriceFetchError {
    #[error("an endpoint is not a URL: {0}")]
    Url(#[from] url::ParseError),
    #[error("{0} cannot hold a path")]
    Base(String),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("the answer is past {MAX_BODY} bytes")]
    TooLarge,
    #[error("the answer does not parse: {0}")]
    Shape(#[from] serde_json::Error),
}

/// Unix seconds now.
pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or_default()
}

impl TokenValue {
    /// `amount` token units valued at `quote`; unpriced without one, or
    /// when the arithmetic overflows.
    pub(crate) fn of(amount: U512, quote: Option<&Quote>) -> Self {
        quote.map_or_else(Self::default, |quote| quote.token_value(amount))
    }
}

impl From<&Quotes> for PriceList {
    /// One entry per quote, by chain, then token.
    fn from(quotes: &Quotes) -> Self {
        let mut prices: Vec<TokenPrice> = quotes
            .0
            .iter()
            .map(|(coin, quote)| TokenPrice {
                chain_id: coin.chain_id,
                token: coin.address,
                symbol: quote.symbol.clone(),
                decimals: quote.decimals,
                price_usd: quote.price,
                priced_at: quote.at,
            })
            .collect();
        prices.sort_by_key(|price| (price.chain_id, price.token));
        Self { prices }
    }
}
