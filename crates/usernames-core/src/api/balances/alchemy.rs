//! Alchemy's Token Balances By Wallet, `POST {base}/{key}/assets/tokens/
//! balances/by-address`: one page of one address's balances on several
//! networks at once.
//!
//! The key travels in the path, so the URL is built per call and never
//! kept, every error drops it (`without_url`), and the client follows no
//! redirect. The request carries the client's own headers only.

use std::{
    collections::BTreeMap,
    fmt,
    str::FromStr,
    time::Duration,
};

use alloy::primitives::{
    Address,
    U256,
};
use reqwest::{
    header::{
        CONTENT_TYPE,
        USER_AGENT,
    },
    redirect::Policy,
};
use serde::{
    Deserialize,
    Serialize,
};
use url::Url;

use crate::chain::NATIVE_COIN;

/// Where Alchemy's data APIs live.
const BASE: &str = "https://api.g.alchemy.com/data/v1/";

/// The most networks one call may name.
pub const MAX_NETWORKS: usize = 20;

/// The largest answer read: a page of balances is a few kilobytes.
const MAX_BODY: usize = 4 << 20;

/// An Alchemy app's API key: letters, digits, `-` and `_`, so it can only
/// ever be one path segment.
#[derive(Clone)]
pub struct AlchemyKey(String);

/// Why a key is refused.
#[derive(Debug, thiserror::Error)]
#[error("an Alchemy key is letters, digits, '-' and '_' only")]
pub struct AlchemyKeyError;

impl FromStr for AlchemyKey {
    type Err = AlchemyKeyError;

    fn from_str(key: &str) -> Result<Self, AlchemyKeyError> {
        let plain = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
        match !key.is_empty() && key.chars().all(plain) {
            true => Ok(Self(key.to_string())),
            false => Err(AlchemyKeyError),
        }
    }
}

impl fmt::Debug for AlchemyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AlchemyKey(..)")
    }
}

/// An Alchemy network id, such as `eth-mainnet`: lowercase letters, digits
/// and `-`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Slug(String);

impl fmt::Display for Slug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A chain and the Alchemy network that holds it, written
/// `<chain id>=<network>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkPair {
    /// The chain.
    pub chain_id: i64,
    /// Its Alchemy network.
    pub slug: Slug,
}

/// Why a network pair is refused.
#[derive(Debug, thiserror::Error)]
pub enum NetworkPairError {
    /// No `=` between the chain id and the network.
    #[error("{0:?} is not <chain id>=<network>")]
    Shape(String),
    /// The chain id is not a number.
    #[error("chain id {0:?} is not a number")]
    Chain(String),
    /// The network is not a plain id.
    #[error("network {0:?} is not lowercase letters, digits and '-'")]
    Slug(String),
}

impl FromStr for NetworkPair {
    type Err = NetworkPairError;

    fn from_str(pair: &str) -> Result<Self, NetworkPairError> {
        let (chain, slug) = pair
            .split_once('=')
            .ok_or_else(|| NetworkPairError::Shape(pair.to_string()))?;
        let chain_id = chain
            .trim()
            .parse()
            .map_err(|_| NetworkPairError::Chain(chain.to_string()))?;
        let slug = slug.trim();
        let plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
        if slug.is_empty() || !slug.chars().all(plain) {
            return Err(NetworkPairError::Slug(slug.to_string()));
        }
        Ok(Self {
            chain_id,
            slug: Slug(slug.to_string()),
        })
    }
}

impl fmt::Display for NetworkPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.chain_id, self.slug)
    }
}

/// The deployment's networks, by chain.
#[derive(Debug, Clone, Default)]
pub struct Networks(BTreeMap<i64, Slug>);

/// Why a deployment's networks are refused.
#[derive(Debug, thiserror::Error)]
pub enum NetworksError {
    /// A chain is named twice.
    #[error("chain {0} is named twice")]
    Chain(i64),
    /// A network is named twice.
    #[error("network {0} is named twice")]
    Slug(Slug),
    /// More networks than one call may name.
    #[error("{0} networks; one call names at most {MAX_NETWORKS}")]
    TooMany(usize),
}

impl TryFrom<Vec<NetworkPair>> for Networks {
    type Error = NetworksError;

    fn try_from(pairs: Vec<NetworkPair>) -> Result<Self, NetworksError> {
        if pairs.len() > MAX_NETWORKS {
            return Err(NetworksError::TooMany(pairs.len()));
        }
        let mut networks = BTreeMap::new();
        for pair in pairs {
            if networks.values().any(|slug| *slug == pair.slug) {
                return Err(NetworksError::Slug(pair.slug));
            }
            if networks.insert(pair.chain_id, pair.slug).is_some() {
                return Err(NetworksError::Chain(pair.chain_id));
            }
        }
        Ok(Self(networks))
    }
}

impl Networks {
    /// The network that holds `chain_id`, when one does.
    pub(crate) fn slug(&self, chain_id: i64) -> Option<&Slug> {
        self.0.get(&chain_id)
    }

    /// The chain `slug` holds, when it is one of these.
    pub(crate) fn chain(&self, slug: &Slug) -> Option<i64> {
        self.0
            .iter()
            .find_map(|(chain_id, held)| (held == slug).then_some(*chain_id))
    }

    /// The networks of those of `chains` that have one.
    pub(crate) fn covered(&self, chains: &[i64]) -> Vec<Slug> {
        chains
            .iter()
            .filter_map(|chain_id| self.slug(*chain_id).cloned())
            .collect()
    }
}

/// The client asking Alchemy.
#[derive(Debug, Clone)]
pub struct Alchemy {
    client: reqwest::Client,
    base: Url,
    key: AlchemyKey,
    user_agent: String,
}

/// The request body.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a> {
    addresses: [Wallet<'a>; 1],
    include_native_tokens: bool,
    include_erc20_tokens: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    page_key: Option<&'a str>,
}

/// One address and the networks to read it on.
#[derive(Debug, Serialize)]
struct Wallet<'a> {
    address: Address,
    networks: &'a [Slug],
}

/// One page of balances.
#[derive(Debug, Deserialize)]
pub(crate) struct Page {
    pub(crate) data: PageData,
    #[serde(default)]
    pub(crate) error: Option<PartialFailure>,
}

/// The balances a page holds, and the key to the next page.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PageData {
    pub(crate) tokens: Vec<Holding>,
    #[serde(default)]
    pub(crate) page_key: Option<String>,
}

/// One token one address holds on one network.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Holding {
    pub(crate) network: Slug,
    /// The token's contract; `None` is the network's own coin.
    token_address: Option<String>,
    /// A hex amount, as Alchemy writes it.
    token_balance: String,
}

impl Holding {
    /// The token, the network's coin as EIP-7528's address; `None` when
    /// the contract is not an EVM address.
    pub(crate) fn token(&self) -> Option<Address> {
        match &self.token_address {
            None => Some(NATIVE_COIN),
            Some(contract) => Address::from_str(contract).ok(),
        }
    }

    /// The balance, when it is a hex amount that fits.
    pub(crate) fn balance(&self) -> Option<U256> {
        U256::from_str(&self.token_balance).ok()
    }
}

/// The networks a page could not read.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PartialFailure {
    #[serde(default)]
    pub(crate) partial_errors: Vec<NetworkFailure>,
}

/// One network a page could not read.
#[derive(Debug, Deserialize)]
pub(crate) struct NetworkFailure {
    pub(crate) network: Slug,
}

/// Why a page gave nothing. No variant holds the URL.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AlchemyError {
    #[error(transparent)]
    Http(reqwest::Error),
    #[error("the answer is past {MAX_BODY} bytes")]
    TooLarge,
    #[error("the answer does not parse: {0}")]
    Shape(#[from] serde_json::Error),
    #[error("the key does not make a URL: {0}")]
    Url(#[from] url::ParseError),
}

impl From<reqwest::Error> for AlchemyError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

impl AlchemyError {
    /// Every name `name` gives.
    pub(crate) const NAMES: [&'static str; 4] = ["http", "too_large", "shape", "url"];

    /// The failure's name, as `balances_failures_total` labels it.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Http(_) => "http",
            Self::TooLarge => "too_large",
            Self::Shape(_) => "shape",
            Self::Url(_) => "url",
        }
    }
}

/// Why a client was not built.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The HTTP client did not build.
    #[error("the HTTP client did not build: {0}")]
    Http(#[from] reqwest::Error),
    /// The endpoint is not a URL.
    #[error("the endpoint is not a URL: {0}")]
    Base(#[from] url::ParseError),
}

impl Alchemy {
    /// A client of Alchemy's own endpoint, sending `user_agent`.
    pub fn new(key: AlchemyKey, user_agent: String) -> Result<Self, ClientError> {
        Self::at(key, user_agent, Url::parse(BASE)?)
    }

    /// A client of a server on `base` that answers as Alchemy does.
    #[cfg(feature = "test-helpers")]
    pub fn mock(
        key: AlchemyKey,
        user_agent: String,
        base: Url,
    ) -> Result<Self, ClientError> {
        Self::at(key, user_agent, base)
    }

    fn at(key: AlchemyKey, user_agent: String, base: Url) -> Result<Self, ClientError> {
        let client = reqwest::Client::builder()
            .redirect(Policy::none())
            .build()?;
        Ok(Self {
            client,
            base,
            key,
            user_agent,
        })
    }

    /// One page of `address`'s balances on `networks`, the one after
    /// `page_key` when given, within `within`.
    pub(crate) async fn page(
        &self,
        address: Address,
        networks: &[Slug],
        page_key: Option<&str>,
        within: Duration,
    ) -> Result<Page, AlchemyError> {
        let body = serde_json::to_vec(&Request {
            addresses: [Wallet { address, networks }],
            include_native_tokens: true,
            include_erc20_tokens: true,
            page_key,
        })?;
        let url = self
            .base
            .join(&format!("{}/assets/tokens/balances/by-address", self.key.0))?;
        let mut response = self
            .client
            .post(url)
            .header(CONTENT_TYPE, "application/json")
            .header(USER_AGENT, &self.user_agent)
            .body(body)
            .timeout(within)
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > MAX_BODY {
                return Err(AlchemyError::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&body)?)
    }
}
