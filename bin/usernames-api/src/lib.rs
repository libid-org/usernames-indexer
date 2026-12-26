//! The read API: resolution, search, histories, escrow balances and the ENS
//! gateway over the indexed read model.
//!
//! Stateless and horizontal: it reads the database the indexer writes and
//! nothing else, so several of these may serve one database. The `/v1` routes
//! and the gateway serve every chain the store holds, read per request: `/v1`
//! takes an optional `?chain=`, the ENS gateway is asked by coin type.
//!
//! It answers `503 not_synced` for a chain until its first window is
//! committed, which is why readiness must gate on `/v1/status` rather than
//! `/health`.

#![deny(missing_docs)]
#![deny(dead_code)]

pub mod ens;

use std::{
    fmt,
    fs,
    io,
    net::SocketAddr,
    path::{
        Path,
        PathBuf,
    },
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::{
        JoinError,
        JoinHandle,
    },
    time::timeout,
};

use alloy::primitives::Address;
use axum::{
    error_handling::HandleErrorLayer,
    extract::State,
    http::{
        header::CONTENT_TYPE,
        Method,
        StatusCode,
    },
    response::{
        IntoResponse,
        Response,
    },
    routing::get,
    BoxError,
    Router,
};
use clap::Parser;
use libid_signer::{
    ManagedSigner,
    SignerSource,
};
use prometheus_client::{
    encoding::text,
    registry::Registry,
};
use tokio_util::sync::CancellationToken;
use tower::{
    timeout::TimeoutLayer,
    ServiceBuilder,
};
use tower_http::cors::{
    Any,
    CorsLayer,
};
use usernames_core::{
    api::{
        self,
        balances::{
            self,
            alchemy::{
                Alchemy,
                AlchemyKey,
                NetworkPair,
                Networks,
            },
            Balances,
            Limits,
        },
        campaign::{
            self,
            Access,
            PartnerKey,
            PersonSecret,
        },
        error::ApiError,
        PriceSource,
        PriceTwin,
        PriceTwins,
        Prices,
        REQUEST_TIMEOUT,
        STATS_DEADLINE,
        STATS_TTL,
    },
    db::{
        self,
        ListedAddress,
        Store,
        DEFAULT_API_CONNECTIONS,
        DEFAULT_API_STATEMENT_TIMEOUT,
    },
    ens::{
        Domain,
        DEFAULT_DOMAIN,
    },
    lag::DEFAULT_MAX_LAG_BLOCKS,
    stop::StopSignals,
};

/// Everything comes from flags or the environment; a `.env` file is read
/// first so local runs need no exports.
///
/// No `RPC_URL`: this process never talks to a chain. No `CONFIRMATIONS`,
/// `FINALITY`, `FINALITY_MAX_AGE`, `POLL_INTERVAL`, `MAX_BLOCK_RANGE`,
/// `MAX_LOG_ADDRESSES` or `START_BLOCK` either — those are the indexer's,
/// and accepting them here would suggest they did something.
#[derive(Debug, Parser)]
#[command(name = "usernames-api", about)]
pub struct Config {
    /// Postgres connection string.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: String,

    /// The most connections the API holds to the database. A request runs
    /// up to two queries at once, and `/v1/stats` one more while it
    /// computes; past this many, requests wait for a free connection.
    #[arg(
        long,
        env = "DATABASE_MAX_CONNECTIONS",
        default_value_t = DEFAULT_API_CONNECTIONS,
        value_parser = clap::value_parser!(u32).range(1..),
    )]
    pub database_max_connections: u32,

    /// How long one statement may run before the database stops it and frees
    /// its connection: `10s`, `500ms`. Shorter than `STATS_DEADLINE`; the
    /// stats and campaign reads set their own deadline per statement.
    #[arg(
        long,
        env = "DATABASE_STATEMENT_TIMEOUT",
        default_value_t = DEFAULT_API_STATEMENT_TIMEOUT.into(),
    )]
    pub database_statement_timeout: humantime::Duration,

    /// How long a `/v1` or gateway request may take before it is answered
    /// 503 `busy` in the error envelope: `45s`. Longer than `STATS_DEADLINE`,
    /// which requests behind a stats computation wait.
    #[arg(long, env = "REQUEST_TIMEOUT", default_value_t = REQUEST_TIMEOUT.into())]
    pub request_timeout: humantime::Duration,

    /// Address the read API listens on.
    #[arg(long, env = "LISTEN_ADDR", default_value = "127.0.0.1:8080")]
    pub listen_addr: SocketAddr,

    /// Address `GET /metrics` listens on, apart from the read API so no
    /// route to the API reaches it. A cluster sets `0.0.0.0:9090` for its
    /// scraper.
    #[arg(long, env = "METRICS_ADDR", default_value = "127.0.0.1:9090")]
    pub metrics_addr: SocketAddr,

    /// The Alchemy Data API key `/v1/balances` reads with: the key alone,
    /// never a URL. Unset, every chain the route covers answers
    /// `unavailable`, and the API still starts.
    #[arg(long, env = "ALCHEMY_DATA_KEY", hide_env_values = true)]
    pub alchemy_data_key: Option<AlchemyKey>,

    /// The Alchemy network of each chain `/v1/balances` reads,
    /// comma-separated `<chain id>=<network>` pairs such as
    /// `1=eth-mainnet`, at most 20. A chain without one answers
    /// `notCovered`; a pair whose chain the store does not hold is not
    /// asked.
    #[arg(long, env = "BALANCES_NETWORKS", value_delimiter = ',')]
    pub balances_networks: Vec<NetworkPair>,

    /// The paid calls `/v1/balances` may make in 30 days, per process: the
    /// refill of its bucket. A deployment sets it beside its replicas.
    #[arg(
        long,
        env = "BALANCES_CALLS_PER_MONTH",
        default_value_t = balances::CALLS_PER_MONTH,
        value_parser = clap::value_parser!(u32).range(1..),
    )]
    pub balances_calls_per_month: u32,

    /// The paid calls `/v1/balances` may make back to back, per process.
    #[arg(
        long,
        env = "BALANCES_BURST",
        default_value_t = balances::BURST,
        value_parser = clap::value_parser!(u32).range(1..),
    )]
    pub balances_burst: u32,

    /// The paid calls one client may cause in an hour, each page counted,
    /// back to back, before the shared bucket: a client is the address Cloudflare names
    /// (`CF-Connecting-IP`), an IPv6 one by its /48.
    #[arg(
        long,
        env = "BALANCES_CLIENT_CALLS_PER_HOUR",
        default_value_t = balances::CLIENT_CALLS_PER_HOUR,
        value_parser = clap::value_parser!(u32).range(1..),
    )]
    pub balances_client_calls_per_hour: u32,

    /// The pages one `/v1/balances` answer may read; each is a paid call.
    #[arg(
        long,
        env = "BALANCES_MAX_PAGES",
        default_value_t = balances::MAX_PAGES,
        value_parser = clap::value_parser!(u32).range(1..),
    )]
    pub balances_max_pages: u32,

    /// How long a `/v1/balances` answer whose every chain was read, to its
    /// last page or to `BALANCES_MAX_PAGES`, is served again: `60s`.
    #[arg(long, env = "BALANCES_CACHE_TTL", default_value_t = balances::CACHE_TTL.into())]
    pub balances_cache_ttl: humantime::Duration,

    /// How long one `/v1/balances` answer's calls may take together:
    /// `12s`. Shorter than `REQUEST_TIMEOUT`.
    #[arg(long, env = "BALANCES_TIMEOUT", default_value_t = balances::TIMEOUT.into())]
    pub balances_timeout: humantime::Duration,

    /// The ENS gateway's signing key: a hex secp256k1 key, or an AWS KMS key
    /// id, alias or ARN, told apart by shape the way the notary's
    /// `SIGNING_KEY` is. With KMS the private material never enters the
    /// process; region and credentials come from the ambient AWS chain.
    /// Setting it is what turns the CCIP-Read route on: unset, the route is
    /// not mounted at all rather than mounted and failing, so a deployment
    /// that has not been given a key serves 404 there instead of 500.
    #[arg(long, env = "ENS_SIGNER_KEY", hide_env_values = true)]
    pub ens_signer_key: Option<String>,

    /// The resolver this gateway answers for: the `HandleResolver` of its
    /// domain. It serves every chain the store holds, because the request's
    /// coin type picks the chain, not the resolver. Nothing the indexer
    /// watches names it, so it cannot come from the store.
    ///
    /// Required with a signing key: the signature binds an answer to one
    /// resolver, and signing for a caller-supplied one would lend this key
    /// to any contract that asked.
    #[arg(long, env = "ENS_RESOLVER_ADDRESS")]
    pub ens_resolver_address: Option<Address>,

    /// The chain whose ENS registry the resolver is set in: 1 for Ethereum,
    /// 11155111 for Sepolia. A bare `addr(node)` asks for that chain: coin
    /// type 60 is the registry's own coin, and a wallet sends what it is
    /// given on the network whose registry it asked.
    #[arg(long, env = "ENS_CHAIN_ID", default_value_t = 1)]
    pub ens_chain_id: u64,

    /// The domain this gateway's names sit under: `handles.link`, or
    /// `testnet.handles.link` for a deployment that answers under a subname.
    /// A name outside it is refused.
    #[arg(long, env = "ENS_DOMAIN", default_value = DEFAULT_DOMAIN)]
    pub ens_domain: Domain,

    /// How long a signed answer stays good: `5m`, `300s`. The resolver
    /// enforces it on chain.
    #[arg(long, env = "ENS_TTL", default_value = "5m", value_parser = humantime::parse_duration)]
    pub ens_ttl: Duration,

    /// How far behind the chain the index may be and still assert anything.
    /// Past it the gateway refuses UNSIGNED rather than signing a null: a
    /// signed null is an authoritative "nobody holds this", and a stale
    /// index has not earned the right to say that. A read route asked for
    /// one chain (`?chain=` or a chain in its path) answers 503 `stale` past
    /// the same limit.
    #[arg(long, env = "ENS_MAX_LAG_BLOCKS", default_value_t = DEFAULT_MAX_LAG_BLOCKS)]
    pub ens_max_lag_blocks: u64,

    /// The source `/v1/stats` prices tokens from: `defillama`. A token it
    /// prices with confidence is named and valued in USD; every other one,
    /// and every token of a chain the source does not list, counts under
    /// `other`.
    #[arg(long, env = "PRICE_SOURCE", default_value_t = PriceSource::default())]
    pub price_source: PriceSource,

    /// How long `/v1/stats` serves one computation. Each computation reads
    /// whole tables; a longer time spares a large database.
    #[arg(long, env = "STATS_TTL", default_value_t = STATS_TTL.into())]
    pub stats_ttl: humantime::Duration,

    /// How long one `/v1/stats` computation may take. Requests wait behind
    /// it; past it the computation fails and the next request tries again.
    #[arg(long, env = "STATS_DEADLINE", default_value_t = STATS_DEADLINE.into())]
    pub stats_deadline: humantime::Duration,

    /// The registration fee receivers `/v1/stats` names by address,
    /// comma-separated `<chain id>:<address>` pairs. Every other receiver's
    /// fees count together under `other`, with their amount: a bind may
    /// name any receiver, and naming each would let anybody grow every
    /// answer.
    #[arg(long, env = "STATS_FEE_RECEIVERS", value_delimiter = ',')]
    pub stats_fee_receivers: Vec<ListedAddress>,

    /// A file of the tokens the deployment's site lists, one
    /// `<chain id>:<address>` per line, read at start; blank lines and lines
    /// starting with `#` are skipped. Each is asked a price for whether the
    /// escrow moved it or not, and kept beside the most moved, so
    /// `/v1/prices` serves every one the source prices with confidence.
    /// These tokens and each chain's own coin are the only ones served with
    /// the source's symbol. Unset, only the tokens the escrow moved are
    /// asked.
    #[arg(long, env = "STATS_LISTED_TOKENS")]
    pub stats_listed_tokens: Option<PathBuf>,

    /// A file of coins priced as another coin, one
    /// `<chain id>:<address> <chain id>:<address>` per line, read at start;
    /// blank lines and lines starting with `#` are skipped. The source is
    /// asked for the second coin, such as a testnet coin's mainnet twin,
    /// and `/v1/prices` serves its price and decimals under the first, with
    /// the first coin's symbol rule, so the two share decimals. A twinned
    /// coin is priced while the source names its twin's chain, whether or
    /// not it names the coin's own. Unset, each coin is asked as itself.
    #[arg(long, env = "STATS_PRICE_TWINS")]
    pub stats_price_twins: Option<PathBuf>,

    /// The partners the campaign route answers, comma-separated
    /// `<partner>:<hex SHA-256 of its API key>`, each partner and hash
    /// once. With `CAMPAIGN_PERSON_SECRET` it turns the route on; unset,
    /// the route is not mounted.
    #[arg(long, env = "CAMPAIGN_KEY_SHA256", value_delimiter = ',')]
    pub campaign_key_sha256: Vec<PartnerKey>,

    /// The secret each answer's person keys are an HMAC under, at least 32
    /// bytes. A new campaign takes a new secret, so its person keys match
    /// no earlier campaign's.
    #[arg(long, env = "CAMPAIGN_PERSON_SECRET", hide_env_values = true)]
    pub campaign_person_secret: Option<PersonSecret>,
}

/// A setting that names a file of one value per line, and the file it
/// names, when it is set.
struct SettingFile<'a> {
    setting: &'static str,
    path: Option<&'a Path>,
}

impl<'a> SettingFile<'a> {
    fn of(setting: &'static str, path: Option<&'a Path>) -> Self {
        Self { setting, path }
    }

    /// The file's values, one per line, blank lines and lines starting with
    /// `#` skipped; none when the setting is unset. A file that cannot be
    /// read, or a line that does not parse, is refused, naming the setting,
    /// the file and the line.
    fn values<T>(&self) -> anyhow::Result<Vec<T>>
    where
        T: FromStr,
        T::Err: fmt::Display,
    {
        let Some(path) = self.path else {
            return Ok(Vec::new());
        };
        let setting = self.setting;
        let text = fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("{setting} {}: {e}", path.display()))?;
        text.lines()
            .enumerate()
            .map(|(index, line)| (index + 1, line.trim()))
            .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'))
            .map(|(number, line)| {
                line.parse().map_err(|e| {
                    anyhow::anyhow!("{setting} {} line {number}: {e}", path.display())
                })
            })
            .collect()
    }
}

/// The API serving as a task, and the token that stops it.
pub struct Serving {
    /// The token that stops it.
    pub cancel: CancellationToken,
    /// The serving task.
    pub task: JoinHandle<io::Result<()>>,
}

impl Serving {
    /// Serve `app` on `listener` until stopped.
    pub fn start(listener: TcpListener, app: Router) -> Self {
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { shutdown.cancelled().await })
                .await
        });
        Self { cancel, task }
    }

    /// Why a serving task named `what` ended while it should still serve.
    fn ended(what: &str, ended: Result<io::Result<()>, JoinError>) -> anyhow::Error {
        match ended {
            Ok(Ok(())) => anyhow::anyhow!("{what} task exited unexpectedly"),
            Ok(Err(e)) => anyhow::anyhow!("{what} server failed: {e}"),
            Err(e) => anyhow::anyhow!("{what} task died: {e}"),
        }
    }

    /// Stop accepting, and give the requests in flight `within` to be
    /// answered; the ones still open then are dropped.
    pub async fn stop(&mut self, within: Duration) {
        self.cancel.cancel();
        if timeout(within, &mut self.task).await.is_err() {
            tracing::warn!(?within, "requests still in flight; dropping them");
            self.task.abort();
        }
    }
}

/// How long a stopping API keeps answering the requests in flight: well
/// inside the grace period a supervisor gives before it kills the process.
const DRAIN: Duration = Duration::from_secs(10);

/// Everything the binary serves: the read API, and the ENS gateway when one
/// is configured.
pub struct Service {
    /// The read API's state.
    pub api: api::AppState,
    /// The gateway's configuration, when this deployment runs one.
    pub gateway: Option<ens::Config>,
    /// The campaign route's keys and secret, when this deployment serves it.
    pub campaign: Option<campaign::Config>,
    /// How long a `/v1` or gateway request may take before it is refused.
    pub request_timeout: Duration,
}

impl Service {
    /// Every route, with the middleware over the whole of it: what a test
    /// exercises to see what is actually served, the merge and the layering
    /// included.
    pub fn router(self) -> Router {
        let campaign = self
            .campaign
            .map(|campaign| self.api.clone().campaign_router(campaign));
        let mut app = self.api.router();
        if let Some(gateway) = self.gateway {
            app = app.nest(ens::ROUTE_PREFIX, ens::GatewayState::new(gateway).router());
        }
        // One layer over the whole router, after every route is on it: a
        // `layer` wraps only what is already mounted. The timeout sits inside
        // CORS, so a browser can read its refusal too. Any origin may GET, so
        // a browser UI or ERC-3668 client calls the API cross-origin.
        let app = app
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(|_: BoxError| async {
                        ApiError::timed_out()
                    }))
                    .layer(TimeoutLayer::new(self.request_timeout)),
            )
            .layer(
                CorsLayer::new()
                    .allow_origin(Any)
                    .allow_methods([Method::GET]),
            );
        // Merged after the layer, so no browser may call it cross-origin: its
        // caller is a server holding a key.
        match campaign {
            Some(campaign) => app.merge(campaign),
            None => app,
        }
    }
}

/// The resolver's `MAX_LIFETIME`. It rejects any `expires` further out than
/// this, so a longer TTL here would have the gateway sign answers the contract
/// reverts — every one of them, and only in production, since nothing off
/// chain looks at the deadline.
pub const RESOLVER_MAX_LIFETIME: Duration = Duration::from_secs(3600);

/// How far a block timestamp may trail the wall clock this process reads.
///
/// The gateway dates an answer `now + ttl`, and the resolver compares it to
/// `block.timestamp + MAX_LIFETIME` at whatever block the client's `eth_call`
/// lands on. That block is always at least a little behind now, so a TTL equal
/// to `MAX_LIFETIME` puts `expires` past the ceiling by exactly the amount the
/// chain trails — and every answer reverts, in production only, with nothing
/// off chain the wiser. The room is generous: shortening a TTL costs a caller
/// nothing, and guessing this too small costs every answer.
const BLOCK_TIMESTAMP_SLACK: Duration = Duration::from_secs(300);

/// The longest TTL a gateway may be configured with.
pub const MAX_TTL: Duration = RESOLVER_MAX_LIFETIME.saturating_sub(BLOCK_TIMESTAMP_SLACK);

/// What `usernames-api` sends Alchemy as its `User-Agent`.
const USER_AGENT: &str = concat!("usernames-api/", env!("CARGO_PKG_VERSION"));

/// `GET /metrics`: the process's counters, in the OpenMetrics text format.
pub struct Exporter(Arc<Registry>);

impl Exporter {
    /// Serves `registry`.
    pub fn new(registry: Registry) -> Self {
        Self(Arc::new(registry))
    }

    /// The one route.
    pub fn router(self) -> Router {
        Router::new()
            .route("/metrics", get(exported))
            .with_state(self.0)
    }
}

/// The registry's counters as Prometheus scrapes them.
async fn exported(State(registry): State<Arc<Registry>>) -> Response {
    let mut body = String::new();
    match text::encode(&mut body, &registry) {
        Ok(()) => (
            [(
                CONTENT_TYPE,
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(error) => {
            tracing::error!(%error, "the metrics did not encode");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// The two sockets a started API serves, each with its routes.
struct Started {
    api: (TcpListener, Router),
    metrics: (TcpListener, Router),
}

impl Config {
    /// The sockets and the routes this configuration serves: the store
    /// connected, the gateway configured, the ports bound.
    async fn start(self) -> anyhow::Result<Started> {
        self.check_limits()?;
        let pool = self.connect().await?;
        let store = Store::new(pool.clone());

        // Configured BEFORE the port opens: it can refuse to start, and binding
        // first would accept connections the process is not yet able to serve.
        let gateway = self.gateway(pool).await?;
        match &gateway {
            Some(g) => tracing::info!(
                domain = %g.domain,
                resolver = %g.resolver,
                ens_chain = g.ens_chain,
                route = %format!("{}/{{sender}}/{{data}}", ens::ROUTE_PREFIX),
                "ENS gateway configured"
            ),
            None => {
                tracing::info!(
                    "ENS gateway not configured; the CCIP-Read route is absent"
                )
            }
        }
        let listed_tokens = self.listed_tokens()?;
        tracing::info!(tokens = listed_tokens.len(), "listed tokens read");
        let twins = self.price_twins()?;
        let campaign = self.campaign()?;
        match &campaign {
            Some(campaign) => tracing::info!(
                access = ?campaign.access,
                route = campaign::ROUTE,
                "campaign route on"
            ),
            None => tracing::info!("campaign not configured; its route is absent"),
        }
        let balances = Arc::new(self.balances()?);
        tracing::info!(
            networks = self.balances_networks.len(),
            keyed = self.alchemy_data_key.is_some(),
            "balances route configured"
        );
        let mut registry = Registry::default();
        balances.register(&mut registry);
        let app = Service {
            campaign,
            api: api::AppState::new(store)
                .pricing(Arc::new(Prices::new(self.price_source).twins(twins)))
                .listed_tokens(listed_tokens)
                .fee_receivers(self.stats_fee_receivers)
                .stats_timing(self.stats_ttl.into(), self.stats_deadline.into())
                .max_lag_blocks(self.ens_max_lag_blocks)
                .balances(balances),
            gateway,
            request_timeout: self.request_timeout.into(),
        }
        .router();

        let listener = TcpListener::bind(self.listen_addr).await?;
        tracing::info!(addr = %self.listen_addr, "read API listening");
        let metrics = TcpListener::bind(self.metrics_addr).await?;
        tracing::info!(addr = %self.metrics_addr, "metrics listening");
        Ok(Started {
            api: (listener, app),
            metrics: (metrics, Exporter::new(registry).router()),
        })
    }

    /// The balances route this configuration describes: a client when a key
    /// is set, on the networks it names. Networks that name a chain or a
    /// network twice, or more than one call takes, are refused.
    pub fn balances(&self) -> anyhow::Result<Balances> {
        let networks = Networks::try_from(self.balances_networks.clone())
            .map_err(|e| anyhow::anyhow!("BALANCES_NETWORKS: {e}"))?;
        let alchemy = self
            .alchemy_data_key
            .clone()
            .map(|key| Alchemy::new(key, USER_AGENT.to_string()))
            .transpose()?;
        Ok(Balances::new(
            alchemy,
            networks,
            Limits {
                calls_per_month: self.balances_calls_per_month,
                burst: self.balances_burst,
                client_calls_per_hour: self.balances_client_calls_per_hour,
                max_pages: self.balances_max_pages,
                cache_ttl: self.balances_cache_ttl.into(),
                timeout: self.balances_timeout.into(),
            },
        ))
    }

    /// Where the gateway's key lives, and the resolver it signs for.
    ///
    /// `None` when no gateway runs: the key is what turns the route on. A key
    /// without a resolver is a usage error rather than a default, because
    /// there is no safe resolver to guess — signing for whatever address asked
    /// would make this a signing oracle. Pure: nothing here reaches KMS, so a
    /// misconfiguration is refused before any network is touched.
    fn signing_identity(&self) -> anyhow::Result<Option<(SignerSource, Address)>> {
        let Some(spec) = self.ens_signer_key.as_deref() else {
            return Ok(None);
        };
        let resolver = self.ens_resolver_address.ok_or_else(|| {
            anyhow::anyhow!("ENS_SIGNER_KEY is set but ENS_RESOLVER_ADDRESS is not")
        })?;
        let source = SignerSource::from_spec(spec)
            .map_err(|e| anyhow::anyhow!("ENS_SIGNER_KEY: {e}"))?;
        Ok(Some((source, resolver)))
    }

    /// The campaign route's keys and secret, or `None` when this deployment
    /// serves none. The route needs both settings; one alone is refused, so
    /// a deployment that meant to turn the route on does not start without
    /// it.
    pub fn campaign(&self) -> anyhow::Result<Option<campaign::Config>> {
        let settings = [
            ("CAMPAIGN_KEY_SHA256", !self.campaign_key_sha256.is_empty()),
            (
                "CAMPAIGN_PERSON_SECRET",
                self.campaign_person_secret.is_some(),
            ),
        ];
        let missing: Vec<&str> = settings
            .iter()
            .filter_map(|&(name, set)| (!set).then_some(name))
            .collect();
        match (&self.campaign_person_secret, missing.len()) {
            (_, n) if n == settings.len() => Ok(None),
            (Some(secret), 0) => Ok(Some(campaign::Config {
                access: Access::new(self.campaign_key_sha256.clone(), secret.clone())?,
                batches: campaign::BATCHES,
            })),
            _ => anyhow::bail!(
                "the campaign route needs both of its settings; {} is not set",
                missing.join(" and ")
            ),
        }
    }

    /// The tokens `STATS_LISTED_TOKENS` lists, or none when it is unset. A
    /// file that cannot be read, or a line that is not `<chain id>:<address>`,
    /// is refused, so a deployment that meant to list tokens does not start
    /// without them.
    pub fn listed_tokens(&self) -> anyhow::Result<Vec<ListedAddress>> {
        SettingFile::of("STATS_LISTED_TOKENS", self.stats_listed_tokens.as_deref())
            .values()
    }

    /// The coins `STATS_PRICE_TWINS` prices as their twins, or none when it
    /// is unset. A file that cannot be read, a line that is not two coins,
    /// a coin given two twins, or a twin with a twin of its own is refused,
    /// so a deployment that meant to price its coins does not start without
    /// them.
    pub fn price_twins(&self) -> anyhow::Result<PriceTwins> {
        const SETTING: &str = "STATS_PRICE_TWINS";
        let twins: Vec<PriceTwin> =
            SettingFile::of(SETTING, self.stats_price_twins.as_deref()).values()?;
        let coins = twins.len();
        let twins =
            PriceTwins::of(twins).map_err(|e| anyhow::anyhow!("{SETTING}: {e}"))?;
        tracing::info!(coins, "price twins read");
        Ok(twins)
    }

    /// The read pool, connected: `connect`, not `connect_and_migrate`, since
    /// the schema belongs to the writer.
    pub async fn connect(&self) -> Result<sqlx::PgPool, sqlx::Error> {
        db::connect(
            &self.database_url,
            self.database_max_connections,
            self.database_statement_timeout.into(),
        )
        .await
    }

    /// The time limits, refused unless each is shorter than the next: a
    /// statement than a stats computation, and that than a request. A request
    /// that times out then leaves no statement running on its connection
    /// for longer than the statement limit.
    pub fn check_limits(&self) -> anyhow::Result<()> {
        let statement: Duration = self.database_statement_timeout.into();
        let stats: Duration = self.stats_deadline.into();
        let request: Duration = self.request_timeout.into();
        if statement >= stats || stats >= request {
            anyhow::bail!(
                "DATABASE_STATEMENT_TIMEOUT ({}) must be shorter than STATS_DEADLINE ({}), \
                 and that shorter than REQUEST_TIMEOUT ({})",
                self.database_statement_timeout,
                self.stats_deadline,
                self.request_timeout
            );
        }
        let balances: Duration = self.balances_timeout.into();
        if balances >= request {
            anyhow::bail!(
                "BALANCES_TIMEOUT ({}) must be shorter than REQUEST_TIMEOUT ({})",
                self.balances_timeout,
                self.request_timeout
            );
        }
        Ok(())
    }

    /// The gateway this configuration describes, or `None` when this
    /// deployment runs none. Every pure check runs before the signer is
    /// built, because building the KMS one is a network call.
    pub async fn gateway(
        &self,
        pool: sqlx::PgPool,
    ) -> anyhow::Result<Option<ens::Config>> {
        let Some((source, resolver)) = self.signing_identity()? else {
            return Ok(None);
        };

        // The resolver enforces this on chain; refuse at startup rather than
        // let a deployment sign answers that always revert.
        if self.ens_ttl > MAX_TTL {
            anyhow::bail!(
                "ENS_TTL is {}, but the resolver's MAX_LIFETIME is {} and it \
                 measures from the block's timestamp, not from now — leave {} for \
                 the chain to trail, so at most {}",
                humantime::format_duration(self.ens_ttl),
                humantime::format_duration(RESOLVER_MAX_LIFETIME),
                humantime::format_duration(BLOCK_TIMESTAMP_SLACK),
                humantime::format_duration(MAX_TTL)
            );
        }

        let signer: ManagedSigner = source
            .build_managed(None)
            .await
            .map_err(|e| anyhow::anyhow!("ENS_SIGNER_KEY: {e}"))?;
        // The address is what the resolver's signer set must hold, and with
        // KMS nothing but this line tells an operator what it is.
        tracing::info!(
            signer = %signer.address(),
            via = %signer.describe(),
            %resolver,
            "ens gateway signer ready"
        );
        Ok(Some(ens::Config {
            domain: self.ens_domain.clone(),
            resolver,
            ens_chain: self.ens_chain_id,
            store: Store::new(pool),
            ttl: self.ens_ttl,
            max_lag_blocks: self.ens_max_lag_blocks,
            signer: Arc::new(signer),
        }))
    }

    /// Connect, and serve until ctrl-c or SIGTERM.
    pub async fn run(self) -> anyhow::Result<()> {
        // From the start, so a stop request during startup ends the process.
        let mut signals = StopSignals::listen()?;
        let started = tokio::select! {
            started = self.start() => started?,
            () = signals.received() => {
                tracing::info!("stopped before serving");
                return Ok(());
            }
        };

        let (listener, app) = started.api;
        let mut serving = Serving::start(listener, app);
        let (listener, app) = started.metrics;
        let mut exporting = Serving::start(listener, app);
        let ended = tokio::select! {
            () = signals.received() => {
                tracing::info!("shutting down");
                Ok(())
            }
            r = &mut serving.task => Err(Serving::ended("API", r)),
            r = &mut exporting.task => Err(Serving::ended("metrics", r)),
        };
        serving.stop(DRAIN).await;
        exporting.stop(DRAIN).await;
        ended
    }
}
