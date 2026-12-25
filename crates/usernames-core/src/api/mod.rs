//! The read API. Resolution answers exactly what the contract's resolvers
//! answer, from the projections; search, the histories, the escrow's
//! waiting amounts, the statistics, referral codes and the referrals they
//! earned are what the chain cannot list, and the escrow payments of one
//! transaction what a payment page verifies. The answers' shapes live in
//! [`model`]; the handlers here and in the history, escrow, stats, referral,
//! referrals and tx modules only translate HTTP to store calls and rows to
//! those shapes.

pub mod balances;
pub mod campaign;
pub mod error;
mod escrow;
mod history;
pub mod model;
pub mod params;
pub mod prices;
mod referral;
mod referrals;
pub mod stats;
mod totals;
mod tx;

use std::{
    sync::Arc,
    time::Duration,
};

use alloy::primitives::B256;
use axum::{
    extract::State,
    routing::get,
    Json,
    Router,
};
use serde::Deserialize;

pub use self::{
    balances::Balances,
    prices::{
        PriceSource,
        PriceSourceError,
        PriceTwin,
        PriceTwinError,
        PriceTwins,
        PriceTwinsError,
        Prices,
        KEPT_PER_CHAIN,
    },
    stats::{
        REQUEST_TIMEOUT,
        STATS_DEADLINE,
        STATS_TTL,
    },
};
use self::{
    error::{
        ApiError,
        ApiPath,
        ApiQuery,
    },
    model::{
        AddressIdentity,
        AddressResolution,
        ChainStatus,
        ErrorCode,
        HandleBinding,
        HandleRef,
        HandleResolution,
        IdBinding,
        IdResolution,
        PlatformStatus,
        SearchHit,
        SearchResults,
        Status,
    },
    params::{
        ChainFilter,
        ChainHistoryParams,
        HandleKey,
        PageParams,
        Param,
        ViewFilter,
        SEARCH_PAGE,
    },
    stats::StatsCache,
};
use crate::{
    db::{
        self,
        ChainStatusRow,
        HandleNodeRow,
        InvalidCursor,
        ListedAddress,
        Search,
        SearchCursor,
        Store,
        View,
    },
    lag::{
        Lag,
        DEFAULT_MAX_LAG_BLOCKS,
    },
    nodes,
};

/// What every handler needs: the store. Which chains it holds, and which
/// contract each was indexed from, is read from what the indexers wrote.
/// Beside it, the source `/v1/stats` prices tokens from, the tokens the
/// deployment lists, the fee receivers it names and its latest answer, and
/// the balances route's client, budget and cache, shared by every clone.
#[derive(Clone)]
pub struct AppState {
    store: Store,
    prices: Option<Arc<Prices>>,
    listed_tokens: Arc<[ListedAddress]>,
    fee_receivers: Arc<[ListedAddress]>,
    stats: StatsCache,
    max_lag_blocks: u64,
    balances: Arc<Balances>,
}

impl AppState {
    /// State over one database, however many chains it holds. `/v1/stats`
    /// prices nothing and names each chain's own coin, and no other token
    /// and no fee receiver; `/v1/balances` covers no chain.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            prices: None,
            listed_tokens: Arc::new([]),
            fee_receivers: Arc::new([]),
            stats: StatsCache::default(),
            max_lag_blocks: DEFAULT_MAX_LAG_BLOCKS,
            balances: Arc::default(),
        }
    }

    /// The same state, with `/v1/balances` read through `balances`.
    pub fn balances(self, balances: Arc<Balances>) -> Self {
        Self { balances, ..self }
    }

    /// The same state, with `/v1/stats` valuing tokens at `prices` and
    /// naming each token they price.
    pub fn pricing(self, prices: Arc<Prices>) -> Self {
        Self {
            prices: Some(prices),
            ..self
        }
    }

    /// The same state, with `tokens` asked a price for whether the escrow
    /// moved them or not, each kept beside the [`KEPT_PER_CHAIN`] most moved,
    /// so `/v1/prices` serves each one the source prices with confidence.
    /// These and each chain's own coin alone carry the source's symbol.
    pub fn listed_tokens(self, tokens: Vec<ListedAddress>) -> Self {
        Self {
            listed_tokens: tokens.into(),
            ..self
        }
    }

    /// The same state, with `/v1/stats` also naming the fee `receivers`.
    pub fn fee_receivers(self, receivers: Vec<ListedAddress>) -> Self {
        Self {
            fee_receivers: receivers.into(),
            ..self
        }
    }

    /// The same state, serving each `/v1/stats` answer for `ttl` and giving
    /// each computation `deadline`.
    pub fn stats_timing(self, ttl: Duration, deadline: Duration) -> Self {
        Self {
            stats: StatsCache::new(ttl, deadline),
            ..self
        }
    }

    /// The same state, refusing a chain whose index trails its indexer's
    /// target by more than `blocks`, as the ENS gateway does.
    pub fn max_lag_blocks(self, blocks: u64) -> Self {
        Self {
            max_lag_blocks: blocks,
            ..self
        }
    }

    /// The chains a request reads from — the one `?chain=` names, or all —
    /// once an indexer has committed a first window there. One chain must
    /// also be current by the gateway's rule ([`Lag`]); a request across
    /// chains reads every chain however current, and each entry names its
    /// chain. Asked per request: the indexer may wipe and replay a chain at
    /// any moment, and a cached answer would then be served over an empty
    /// read model as authoritative-looking 404s.
    async fn synced(&self, chain: Option<i64>) -> Result<(), ApiError> {
        let Some(chain_id) = chain else {
            return match self.store.synced(None).await? {
                true => Ok(()),
                false => Err(ApiError::not_synced(None)),
            };
        };
        let state = self.store.chain(chain_id).state().await?;
        if state.cursor.is_none() {
            return Err(ApiError::not_synced(chain));
        }
        match Lag::of(Some(state.position())).staleness(self.max_lag_blocks) {
            Some(why) => Err(ApiError::stale(chain_id, &why)),
            None => Ok(()),
        }
    }

    /// The chains whose index a request naming one of them would be refused
    /// for, in chain order, once any chain has a first window: a read across
    /// chains may answer older for these.
    async fn behind(&self) -> Result<Vec<i64>, ApiError> {
        let chains = self.store.chain_statuses().await?;
        if chains.iter().all(|chain| chain.state.cursor.is_none()) {
            return Err(ApiError::not_synced(None));
        }
        let stale = |chain: &ChainStatusRow| {
            Lag::of(Some(chain.state.position()))
                .staleness(self.max_lag_blocks)
                .is_some()
        };
        Ok(chains
            .into_iter()
            .filter(stale)
            .map(|chain| chain.state.chain_id)
            .collect())
    }

    /// The routes, without middleware.
    ///
    /// No CORS layer here: a `layer` wraps only the routes already on
    /// the router it is called on, so one applied inside this function cannot
    /// cover anything a caller merges afterwards. The binary mounts every route
    /// first and applies CORS once over the whole thing.
    pub fn router(self) -> Router {
        Router::new()
            .route("/health", get(health))
            .route("/v1/status", get(status))
            .route(
                "/v1/resolve/handle/{platform}/{handle}",
                get(resolve_handle),
            )
            .route(
                "/v1/resolve/handle-node/{handle_node}",
                get(resolve_handle_node),
            )
            .route("/v1/resolve/id-node/{id_node}", get(resolve_id_node))
            .route("/v1/resolve/address/{address}", get(resolve_address))
            .route("/v1/search", get(search))
            .route("/v1/history/address/{address}", get(history::address))
            .route(
                "/v1/history/handle/{platform}/{handle}",
                get(history::handle),
            )
            .route("/v1/history/node/{node}", get(history::node))
            .route("/v1/history/chain/{chain}", get(history::chain))
            .route("/v1/escrow/claimable/{address}", get(escrow::claimable))
            .route("/v1/escrow/awaiting/{address}", get(escrow::awaiting))
            .route("/v1/escrow/refundable/{address}", get(escrow::refundable))
            .route("/v1/escrow/handle/{platform}/{handle}", get(escrow::handle))
            .route("/v1/escrow/node/{node}", get(escrow::node))
            .route("/v1/escrow/unclaimed", get(escrow::unclaimed))
            .route("/v1/escrow/totals/{address}", get(totals::totals))
            .route("/v1/balances/{address}", get(balances::balances))
            .route("/v1/tx/{chain}/{hash}", get(tx::escrow))
            .route("/v1/stats", get(stats::stats))
            .route("/v1/prices", get(stats::prices))
            .route("/v1/stats/days", get(stats::days))
            .route("/v1/referral/code/{code}", get(referral::code))
            .route("/v1/referral/node/{node}/code", get(referral::node_code))
            .route("/v1/referrals/address/{address}", get(referrals::address))
            .route(
                "/v1/referrals/handle/{platform}/{handle}",
                get(referrals::handle),
            )
            .route("/v1/referrals/node/{node}", get(referrals::node))
            .with_state(self)
    }

    async fn handle_resolution(
        &self,
        chain: Option<i64>,
        handle_node: B256,
        view: View,
    ) -> Result<Json<HandleResolution>, ApiError> {
        let (rows, withheld) = self
            .store
            .resolve_handle_in(view, chain, handle_node)
            .await?;
        let Some(first) = rows.first() else {
            return Err(match withheld.is_empty() {
                false => ApiError::handle_not_final(),
                true => ApiError::not_found(
                    ErrorCode::HandleNotBound,
                    "nothing is bound under this node",
                ),
            });
        };
        let platform_id = first.platform_id;
        let bindings: Vec<HandleBinding> = rows
            .into_iter()
            .filter_map(|row| {
                Some(HandleBinding {
                    chain_id: row.chain_id,
                    owner: row.owner?,
                    observed_at: row.observed_at,
                    ceremony_version: row.ceremony_version,
                    id_node: row.id_node,
                    handle: row.handle,
                    block: row.block,
                })
            })
            .collect();
        if bindings.is_empty() {
            return Err(match withheld.is_empty() {
                false => ApiError::handle_not_final(),
                true => ApiError::not_found(
                    ErrorCode::HandleRetired,
                    "the handle was retired: its account proved a different handle",
                ),
            });
        }
        Ok(Json(HandleResolution {
            platform: nodes::Platform::known_of(platform_id),
            platform_id,
            handle_node,
            bindings,
            withheld,
        }))
    }

    /// `resolveId` takes no platform and never reverts, so a miss is
    /// `id_not_bound` whatever the platform.
    async fn id_resolution(
        &self,
        chain: Option<i64>,
        id_node: B256,
    ) -> Result<Json<IdResolution>, ApiError> {
        let rows = self.store.resolve_id(chain, id_node).await?;
        let Some(first) = rows.first() else {
            return Err(ApiError::not_found(
                ErrorCode::IdNotBound,
                "nothing is bound under this node",
            ));
        };
        let platform_id = first.platform_id;
        Ok(Json(IdResolution {
            platform: nodes::Platform::known_of(platform_id),
            platform_id,
            id_node,
            bindings: rows
                .iter()
                .map(|row| IdBinding {
                    chain_id: row.chain_id,
                    owner: row.owner,
                    observed_at: row.observed_at,
                    ceremony_version: row.ceremony_version,
                    handle: row.presentable_handle().map(str::to_string),
                    handle_node: row.handle_node,
                    published: row.displayed(),
                })
                .collect(),
        }))
    }
}

impl HandleRef {
    /// The handle a request named, completed from what the store knows of
    /// its node: the platform a row named, and its text once disclosed.
    fn asked(key: &HandleKey, known: Option<HandleNodeRow>) -> Self {
        let handle_node = key.node();
        match (key, known) {
            (HandleKey::Text { platform, .. }, known) => Self {
                platform: Some(*platform),
                platform_id: Some(platform.id()),
                handle_node,
                handle: known.and_then(|row| row.handle),
            },
            (HandleKey::Node(_), Some(row)) => {
                Self::of(Some(row.platform_id), handle_node, row.handle)
            }
            (HandleKey::Node(_), None) => Self::of(None, handle_node, None),
        }
    }

    /// A stored node with its platform, when known, and its disclosed text.
    fn of(platform_id: Option<B256>, handle_node: B256, handle: Option<String>) -> Self {
        Self {
            platform: platform_id.and_then(nodes::Platform::known_of),
            platform_id,
            handle_node,
            handle,
        }
    }
}

async fn health() -> &'static str {
    "ok"
}

impl ChainStatus {
    /// A chain's status from its row and names.
    fn of(row: ChainStatusRow) -> Self {
        let ChainStatusRow { state, names } = row;
        let position = state.position();
        let protocol = state.protocol();
        let protocol_block = protocol.as_ref().map(|protocol| protocol.block);
        let protocol = protocol.unwrap_or_default();
        Self {
            chain_id: state.chain_id,
            names,
            contract: state.contract,
            escrow: state.escrow,
            referral_splitter: state.referral_splitter,
            last_indexed_block: position.cursor,
            chain_head_block: state.head(),
            final_block: state.final_block(),
            lag_blocks: position.lag_blocks(),
            indexer_reported_at: position.reported_at,
            report_valid_for: position.valid_for_seconds(),
            last_window_error: state.window_error,
            proof_verifier: protocol.proof_verifier,
            bind_fee: protocol.bind_fee,
            protocol_block,
            operation_domain: protocol.operation_domain,
            node_keyed: protocol.node_keyed,
            share_bps: protocol.share_bps,
            source_fee_recipient: protocol.source_fee_recipient,
            platforms: protocol
                .platforms
                .into_iter()
                .map(PlatformStatus::from)
                .collect(),
        }
    }
}

/// `GET /v1/status` — every chain in the store, as its indexer last left it.
async fn status(State(state): State<AppState>) -> Result<Json<Status>, ApiError> {
    let chains = state
        .store
        .chain_statuses()
        .await?
        .into_iter()
        .map(ChainStatus::of)
        .collect();
    Ok(Json(Status {
        chains,
        indexer_version: db::INDEXER_VERSION.to_string(),
    }))
}

/// `GET /v1/resolve/handle/{platform}/{handle}?chain=&view=` — the wallet a
/// handle resolves to, the way `resolveHandle` would answer it, on every
/// chain it is bound on or the one named; under `view=final`, only where that
/// binding is final. The text is hashed here, by the platform's rules, into
/// the node the chain keys.
async fn resolve_handle(
    State(state): State<AppState>,
    ApiPath((platform, handle)): ApiPath<(String, String)>,
    ApiQuery(filter): ApiQuery<ChainFilter>,
    ApiQuery(viewed): ApiQuery<ViewFilter>,
) -> Result<Json<HandleResolution>, ApiError> {
    let platform = platform.parse_known_platform()?;
    let chain = filter.chain_id()?;
    let view = viewed.view()?;
    state.synced(chain).await?;
    let handle_node = platform.handle_node(&handle)?;
    state.handle_resolution(chain, handle_node, view).await
}

/// `GET /v1/resolve/handle-node/{handleNode}?chain=&view=` — the same, by
/// node.
async fn resolve_handle_node(
    State(state): State<AppState>,
    ApiPath(handle_node): ApiPath<String>,
    ApiQuery(filter): ApiQuery<ChainFilter>,
    ApiQuery(viewed): ApiQuery<ViewFilter>,
) -> Result<Json<HandleResolution>, ApiError> {
    let handle_node = handle_node.parse_node()?;
    let chain = filter.chain_id()?;
    let view = viewed.view()?;
    state.synced(chain).await?;
    state.handle_resolution(chain, handle_node, view).await
}

/// `GET /v1/resolve/id-node/{idNode}?chain=` — the wallet an id node resolves
/// to, the way `resolveId` would answer it, on every chain it is bound on or
/// the one named. The client hashes the id and sends its node.
async fn resolve_id_node(
    State(state): State<AppState>,
    ApiPath(id_node): ApiPath<String>,
    ApiQuery(filter): ApiQuery<ChainFilter>,
) -> Result<Json<IdResolution>, ApiError> {
    let id_node = id_node.parse_node()?;
    let chain = filter.chain_id()?;
    state.synced(chain).await?;
    state.id_resolution(chain, id_node).await
}

/// `GET /v1/resolve/address/{address}?chain=` — every identity a wallet
/// proved, on every chain the store holds or the one named, with the
/// published flag that marks the one whose handle `primaryHandleOf` answers.
async fn resolve_address(
    State(state): State<AppState>,
    ApiPath(address): ApiPath<String>,
    ApiQuery(filter): ApiQuery<ChainFilter>,
) -> Result<Json<AddressResolution>, ApiError> {
    let address = address.parse_address()?;
    let chain = filter.chain_id()?;
    state.synced(chain).await?;

    let rows = state.store.identities_of(chain, address).await?;
    let identities = rows
        .iter()
        .map(|row| AddressIdentity {
            chain_id: row.chain_id,
            platform: nodes::Platform::known_of(row.platform_id),
            platform_id: row.platform_id,
            id_node: row.id_node,
            handle: row.presentable_handle().map(str::to_string),
            handle_node: row.handle_node,
            observed_at: row.observed_at,
            ceremony_version: row.ceremony_version,
            resolves: row.handle_still_owned(),
            published: row.displayed(),
        })
        .collect();

    Ok(Json(AddressResolution {
        address,
        identities,
    }))
}

#[derive(Deserialize)]
struct SearchParams {
    q: Option<String>,
    platform: Option<String>,
    owner: Option<String>,
    chain: Option<String>,
    limit: Option<String>,
    offset: Option<String>,
    after: Option<String>,
}

/// The fewest letters and digits a search by text alone takes: a trigram
/// index is built from those alone and cannot narrow fewer, so the match
/// would read every disclosed handle. A search by owner reads that wallet's
/// handles first.
const SEARCH_MIN_QUERY: usize = 3;
/// The most characters a folded `q` holds: the longest handle a platform
/// gives, Google's, is 62. The trigram match's work grows with the query, so
/// a longer one is refused before the store is read.
pub const SEARCH_MAX_QUERY: usize = 64;
/// The most bytes a raw `q` holds before folding, so folding reads a bounded
/// text whatever spaces or `@` a client sends.
pub const SEARCH_MAX_QUERY_BYTES: usize = 256;

/// `GET /v1/search?q=gre&platform=x&owner=0x…&chain=8453&limit=10&offset=0&after=<next>`
/// — live, disclosed handles matching a partial query (exact first, then prefix,
/// substring and fuzzy), linked to a wallet, or both, across every chain
/// the store holds or the one named. One of `q` and `owner` is required.
/// A page resumes after the cursor `after`, which the previous page handed
/// out as `next`, and skips `offset` hits past it. Each skipped hit costs an
/// index entry read; a cursor costs nothing per page already served.
async fn search(
    State(state): State<AppState>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> Result<Json<SearchResults>, ApiError> {
    let SearchParams {
        q,
        platform,
        owner,
        chain,
        limit,
        offset,
        after,
    } = params;
    let page = PageParams {
        chain,
        before: after,
        limit,
    }
    .page_within::<SearchCursor>(SEARCH_PAGE)?;
    let owner = owner.as_deref().map(str::parse_address).transpose()?;
    let query = match q.as_deref() {
        Some(raw) => {
            raw.refuse_nul("q")?;
            if raw.len() > SEARCH_MAX_QUERY_BYTES {
                return Err(ApiError::bad_request(
                    ErrorCode::InvalidArgument,
                    format!("q must be at most {SEARCH_MAX_QUERY_BYTES} bytes"),
                ));
            }
            let folded = nodes::fold_search_query(raw);
            if folded.chars().count() > SEARCH_MAX_QUERY {
                return Err(ApiError::bad_request(
                    ErrorCode::InvalidArgument,
                    format!("q must be at most {SEARCH_MAX_QUERY} characters"),
                ));
            }
            let indexed = folded.chars().filter(char::is_ascii_alphanumeric).count();
            if owner.is_none() && indexed < SEARCH_MIN_QUERY {
                return Err(ApiError::bad_request(
                    ErrorCode::InvalidArgument,
                    format!(
                        "q must have at least {SEARCH_MIN_QUERY} letters or digits, unless owner narrows the search"
                    ),
                ));
            }
            Some(folded)
        }
        None => None,
    };
    if query.is_none() && owner.is_none() {
        return Err(ApiError::bad_request(
            ErrorCode::InvalidArgument,
            "q or owner is required",
        ));
    }
    if let Some(cursor) = &page.before {
        if !cursor.fits(query.is_some()) {
            return Err(InvalidCursor.into());
        }
    }
    let offset = offset
        .as_deref()
        .map(|offset| offset.parse_count("offset"))
        .transpose()?
        .unwrap_or(0);
    if offset < 0 {
        return Err(ApiError::bad_request(
            ErrorCode::InvalidArgument,
            "offset must not be negative",
        ));
    }
    let platform_id = platform
        .as_deref()
        .map(str::parse_platform)
        .transpose()?
        .map(|p| p.id());
    state.synced(page.chain).await?;

    let limit = page.limit;
    let (hits, next) = state
        .store
        .search_handles(&Search {
            page,
            platform_id,
            owner,
            folded_query: query.as_deref(),
            offset,
        })
        .await?
        .served(|row| {
            Ok(SearchHit {
                chain_id: row.chain_id,
                platform: nodes::Platform::known_of(row.platform_id),
                platform_id: row.platform_id,
                handle: row.handle,
                handle_node: row.handle_node,
                owner: row.owner,
                id_node: row.id_node,
                published: row.published,
            })
        })?;

    Ok(Json(SearchResults {
        query,
        owner,
        limit,
        offset,
        hits,
        next,
    }))
}
