//! An HTTP relay between the indexer and anvil: it records the JSON-RPC
//! methods the indexer calls and when, and on demand stops answering,
//! refuses every call, answers `eth_getLogs` without the logs' block times,
//! answers `latest` with an older block, answers the `safe` and
//! `finalized` tags with an older block, answers one block as absent,
//! answers one block's logs with another fork's block hash, leaves one
//! address's logs of some blocks out,
//! or holds the calls that follow the `eth_getLogs` answers of the window
//! holding a given block, so the chain can move between that window's logs
//! and the read after them, or holds the `eth_getLogs` request for a window
//! holding a given block, so a run of windows stops part way, or holds
//! the `eth_getLogs` requests naming one address up to a block while the
//! rest relay, or refuses those requests alone, or falls behind from the
//! answer to one address's logs within some blocks on.
//!
//! On the same address it serves `eth_subscribe` to logs over a WebSocket,
//! fed by the node's own subscription: on demand it refuses the socket or
//! leaves it unanswered, withholds the node's logs, pushes ones the test
//! names, or closes every socket.

use std::{
    net::SocketAddr,
    ops::RangeInclusive,
    sync::Arc,
    time::Instant,
};

use alloy::{
    eips::BlockNumberOrTag,
    primitives::{
        Address,
        B256,
        U64,
    },
    providers::{
        Provider,
        ProviderBuilder,
    },
    rpc::types::{
        Filter,
        Log,
    },
    transports::{
        http::reqwest,
        ws::WsConnect,
    },
};
use axum::{
    body::Bytes,
    extract::{
        ws::{
            Message,
            WebSocket,
            WebSocketUpgrade,
        },
        State,
    },
    http::{
        header::CONTENT_TYPE,
        StatusCode,
    },
    response::{
        IntoResponse,
        Response,
    },
    routing::post,
    Router,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::{
    net::TcpListener,
    sync::{
        broadcast,
        watch,
    },
};
use url::Url;
use usernames_core::indexer::RpcUrl;

/// The relay's listening end, its switches, and what it saw.
pub struct Relay {
    addr: SocketAddr,
    shared: Arc<Shared>,
}

/// What every relayed call reads and writes.
struct Shared {
    /// Where calls are relayed to.
    upstream: Url,
    client: reqwest::Client,
    /// Every call the indexer made, in order.
    calls: watch::Sender<Vec<Called>>,
    /// Whether `eth_getLogs` answers lose their `blockTimestamp`, as an
    /// endpoint that does not serve the field answers.
    timeless: watch::Sender<bool>,
    /// Whether calls go unanswered, held open until the relay hears again.
    deaf: watch::Sender<bool>,
    /// Whether every call is answered `503 Service Unavailable`.
    refused: watch::Sender<bool>,
    /// Where the hold after an `eth_getLogs` answer stands.
    hold: watch::Sender<Hold>,
    /// The block `latest` is answered with, as a node behind answers.
    latest: watch::Sender<Option<u64>>,
    /// The block `safe` and `finalized` are answered with, as a node whose
    /// finality trails another's answers.
    tagged: watch::Sender<Option<u64>>,
    /// The block answered as absent, as a node that lost it answers.
    forgotten: watch::Sender<Option<u64>>,
    /// The block whose logs carry another fork's hash, as a backend on that
    /// fork answers them.
    forked: watch::Sender<Option<u64>>,
    /// The head of an endpoint behind the chain: `latest` answers it, and
    /// `eth_getLogs` answers no log above it.
    lagging: watch::Sender<Option<u64>>,
    /// The `eth_getLogs` answer after which the relay answers as an endpoint
    /// behind the chain.
    lag_after: watch::Sender<Option<LagAfter>>,
    /// How many `latest` requests were answered with a pinned block.
    latest_pinned: watch::Sender<usize>,
    /// The address whose `eth_getLogs` requests ending at or below the block
    /// wait, every other call relaying, as an endpoint slow on one
    /// contract's past logs answers.
    slow: watch::Sender<Option<(Address, u64)>>,
    /// The address and the blocks whose logs `eth_getLogs` answers leave out,
    /// as a node that misses them answers.
    omitted: watch::Sender<Option<(Address, RangeInclusive<u64>)>>,
    /// The address whose `eth_getLogs` requests ending at or below the block
    /// are answered with each log one block past the request's last, as an
    /// endpoint answering outside the filter does.
    misplaced: watch::Sender<Option<(Address, u64)>>,
    /// The first `eth_getLogs` request naming the address within the blocks
    /// waits, every other call relaying.
    slow_once: watch::Sender<SlowOnce>,
    /// The address whose `eth_getLogs` requests ending at or below the block
    /// are answered `503`, every other call relaying.
    refused_logs: watch::Sender<Option<(Address, u64)>>,
    /// The block at or below which no `eth_getLogs` request may begin: one
    /// that does is answered `503`, as an endpoint that limits an answer's
    /// logs refuses a full range.
    refused_from: watch::Sender<Option<u64>>,
    /// Each address an `eth_getLogs` request waited on.
    slowed: watch::Sender<Vec<Address>>,
    /// The filter of every `eth_getLogs` request, in order.
    filters: watch::Sender<Vec<LogsRange>>,
    /// When the indexer asked for each WebSocket, in order.
    sockets: watch::Sender<Vec<Instant>>,
    /// Whether a subscription's socket closes once it stood.
    short_lived: watch::Sender<bool>,
    /// Whether a request for a WebSocket is answered `503`.
    sockets_refused: watch::Sender<bool>,
    /// Whether a request for a WebSocket goes unanswered.
    sockets_held: watch::Sender<bool>,
    /// The addresses of every subscription that stood, its head answered too,
    /// in order.
    subscriptions: watch::Sender<Vec<Vec<Address>>>,
    /// Whether the node's logs are withheld from the subscriptions.
    silent: watch::Sender<bool>,
    /// What the test pushes to every standing subscription.
    pushed: broadcast::Sender<Pushed>,
}

/// What a test pushes to the standing subscriptions.
#[derive(Clone, Debug)]
enum Pushed {
    /// A log, as the node would push it.
    Log(Box<Log>),
    /// A push whose result is no log.
    Unreadable,
    /// Nothing: the socket closes.
    Close,
}

/// An `eth_subscribe` request for logs.
#[derive(Deserialize)]
struct Subscribe {
    id: u64,
    params: (String, Filter),
}

/// The request that follows on a subscribed socket: `eth_blockNumber`.
#[derive(Deserialize)]
struct HeadCall {
    id: u64,
    method: String,
}

/// The answer to a request on a WebSocket.
#[derive(Serialize)]
struct Answered {
    jsonrpc: &'static str,
    id: u64,
    result: U64,
}

/// A push to a subscription.
#[derive(Serialize)]
struct Push<T> {
    jsonrpc: &'static str,
    method: &'static str,
    params: PushParams<T>,
}

#[derive(Serialize)]
struct PushParams<T> {
    subscription: U64,
    result: T,
}

impl<T: Serialize> Push<T> {
    /// The message that pushes `result` to [`SUBSCRIPTION`].
    fn message(result: T) -> Message {
        let push = Self {
            jsonrpc: "2.0",
            method: "eth_subscription",
            params: PushParams {
                subscription: SUBSCRIPTION,
                result,
            },
        };
        let text = serde_json::to_string(&push).expect("a push serializes");
        Message::Text(text.into())
    }
}

/// The id of the one subscription of each socket.
const SUBSCRIPTION: U64 = U64::from_limbs([1]);

/// Where a hold of one address's first logs request within some blocks
/// stands.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SlowOnce {
    /// Every call relays.
    Off,
    /// Waiting for a request naming the address within the blocks.
    Armed(Address, RangeInclusive<u64>),
    /// That request waits; every later one relays.
    Holding,
}

/// An endpoint that falls behind once it answered one address's logs
/// within some blocks.
#[derive(Clone, Debug)]
struct LagAfter {
    address: Address,
    blocks: RangeInclusive<u64>,
    /// The head it answers from then on.
    head: u64,
}

/// Where a hold the test armed stands: after a window's `eth_getLogs`
/// answers, which a window asks once per address batch, so the hold starts
/// at the first other call after them, or at a request for one block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    /// Every call relays.
    Off,
    /// Waiting for an `eth_getLogs` answer for a range holding this block.
    Armed(u64),
    /// Waiting for an `eth_getBlockByNumber` request for this block.
    BlockArmed(u64),
    /// Waiting for an `eth_getLogs` request for a range holding this block.
    LogsCallArmed(u64),
    /// An `eth_getLogs` answer went out: the next other call holds.
    LogsRead,
    /// Every call waits until the test releases it.
    Holding,
}

/// One call the indexer made, and when the relay took it.
#[derive(Clone, Debug)]
pub struct Called {
    /// The JSON-RPC method.
    pub method: String,
    /// When the relay took the call.
    pub at: Instant,
}

/// A JSON-RPC answer carrying logs.
#[derive(Deserialize, Serialize)]
struct LogsAnswer {
    jsonrpc: String,
    id: u64,
    result: Vec<Log>,
}

/// The part of a JSON-RPC request the relay reads.
#[derive(Deserialize)]
struct Call {
    method: String,
}

/// An `eth_getBlockByNumber` request, which the relay may point at another
/// block.
#[derive(Deserialize, Serialize)]
struct BlockCall {
    jsonrpc: String,
    id: u64,
    method: String,
    params: (BlockNumberOrTag, bool),
}

/// A block request as the switches leave it.
enum Repointed {
    /// The call to relay.
    Relay(Bytes),
    /// The answer that the block is absent.
    Absent(Bytes),
}

/// A JSON-RPC answer naming no block.
#[derive(Serialize)]
struct NoBlock {
    jsonrpc: &'static str,
    id: u64,
    result: Option<()>,
}

/// The part of an `eth_getLogs` request the relay reads: its one filter.
#[derive(Deserialize)]
struct LogsCall {
    params: (LogsRange,),
}

/// The blocks an `eth_getLogs` filter spans, inclusive, and the addresses
/// it names.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LogsRange {
    from_block: U64,
    to_block: U64,
    #[serde(default)]
    address: Option<Emitters>,
}

/// The addresses a filter names: one, or a list.
#[derive(Clone, Deserialize)]
#[serde(untagged)]
enum Emitters {
    One(Address),
    Many(Vec<Address>),
}

impl Emitters {
    /// Whether `address` is among them.
    fn name(&self, address: Address) -> bool {
        match self {
            Self::One(one) => *one == address,
            Self::Many(many) => many.contains(&address),
        }
    }
}

impl LogsCall {
    /// Whether the filter spans `block`.
    fn spans(&self, block: u64) -> bool {
        let (range,) = &self.params;
        (range.from_block.to::<u64>()..=range.to_block.to::<u64>()).contains(&block)
    }

    /// Whether the filter names `address` and lies within `blocks`.
    fn names_within(&self, address: Address, blocks: &RangeInclusive<u64>) -> bool {
        let (range,) = &self.params;
        blocks.contains(&range.from_block.to::<u64>())
            && blocks.contains(&range.to_block.to::<u64>())
            && range
                .address
                .as_ref()
                .is_some_and(|emitters| emitters.name(address))
    }

    /// Whether the filter names `address` and ends at or below `through`.
    fn names_through(&self, address: Address, through: u64) -> bool {
        let (range,) = &self.params;
        range.to_block.to::<u64>() <= through
            && range
                .address
                .as_ref()
                .is_some_and(|emitters| emitters.name(address))
    }
}

impl Relay {
    /// Listen on a free local port, relaying every call to `upstream`.
    pub async fn start(upstream: Url) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local port");
        let addr = listener.local_addr().expect("the bound address");
        let shared = Arc::new(Shared {
            upstream,
            client: reqwest::Client::new(),
            calls: watch::Sender::new(Vec::new()),
            timeless: watch::Sender::new(false),
            deaf: watch::Sender::new(false),
            refused: watch::Sender::new(false),
            hold: watch::Sender::new(Hold::Off),
            latest: watch::Sender::new(None),
            tagged: watch::Sender::new(None),
            forgotten: watch::Sender::new(None),
            forked: watch::Sender::new(None),
            lagging: watch::Sender::new(None),
            lag_after: watch::Sender::new(None),
            latest_pinned: watch::Sender::new(0),
            omitted: watch::Sender::new(None),
            misplaced: watch::Sender::new(None),
            slow: watch::Sender::new(None),
            slowed: watch::Sender::new(Vec::new()),
            slow_once: watch::Sender::new(SlowOnce::Off),
            refused_logs: watch::Sender::new(None),
            refused_from: watch::Sender::new(None),
            filters: watch::Sender::new(Vec::new()),
            sockets: watch::Sender::new(Vec::new()),
            short_lived: watch::Sender::new(false),
            sockets_refused: watch::Sender::new(false),
            sockets_held: watch::Sender::new(false),
            subscriptions: watch::Sender::new(Vec::new()),
            silent: watch::Sender::new(false),
            pushed: broadcast::Sender::new(16),
        });
        let app = Router::new()
            .route("/", post(Shared::relay).get(Shared::socket))
            // An endpoint whose path holds a key.
            .route("/v2/{key}", post(Shared::relay).get(Shared::socket))
            .with_state(shared.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { addr, shared }
    }

    /// The endpoint the indexer is given.
    pub fn url(&self) -> RpcUrl {
        format!("http://{}", self.addr)
            .parse()
            .expect("an http URL")
    }

    /// The endpoint as `url` names one, with a user and a key in its path.
    pub fn keyed_url(&self, user: &str, key: &str) -> Url {
        format!("http://{user}@{}/v2/{key}", self.addr)
            .parse()
            .expect("an http URL")
    }

    /// Leave every call unanswered from now on, or answer again.
    pub fn deafen(&self, deaf: bool) {
        self.shared.deaf.send_replace(deaf);
    }

    /// Answer every call `503 Service Unavailable` from now on, or relay
    /// again.
    pub fn refuse(&self, refused: bool) {
        self.shared.refused.send_replace(refused);
    }

    /// Answer `eth_getLogs` without `blockTimestamp` from now on, or with
    /// it again.
    pub fn strip_block_times(&self, strip: bool) {
        self.shared.timeless.send_replace(strip);
    }

    /// Hold the first call other than `eth_getLogs` that comes after the
    /// `eth_getLogs` answers of the window holding `block`, and every call
    /// after it, until [`Relay::release`].
    pub fn hold_after_logs_of(&self, block: u64) {
        self.shared.hold.send_replace(Hold::Armed(block));
    }

    /// Hold the first `eth_getBlockByNumber` request for `block`, and every
    /// call after it, until [`Relay::release`].
    pub fn hold_block(&self, block: u64) {
        self.shared.hold.send_replace(Hold::BlockArmed(block));
    }

    /// Hold the first `eth_getLogs` request for a range holding `block`, and
    /// every call after it, until [`Relay::release`].
    pub fn hold_logs_of(&self, block: u64) {
        self.shared.hold.send_replace(Hold::LogsCallArmed(block));
    }

    /// Return once the call a hold waits for came and is held.
    pub async fn holding(&self) {
        self.shared
            .hold
            .subscribe()
            .wait_for(|hold| *hold == Hold::Holding)
            .await
            .map(drop)
            .expect("the relay outlives its calls");
    }

    /// Relay every held call and every call after it.
    pub fn release(&self) {
        self.shared.hold.send_replace(Hold::Off);
    }

    /// Hold every `eth_getLogs` request naming `address` and ending at or
    /// below `through` from now on, each other call relaying; relay them
    /// again with `None`.
    pub fn slow_logs_of(&self, held: Option<(Address, u64)>) {
        self.shared.slow.send_replace(held);
    }

    /// Answer every `eth_getLogs` request naming `address` and ending at or
    /// below `through` with each log one block past the request's last from
    /// now on, or as the chain again with `None`.
    pub fn misplace_logs_of(&self, misplaced: Option<(Address, u64)>) {
        self.shared.misplaced.send_replace(misplaced);
    }

    /// Hold the first `eth_getLogs` request from now on naming `address`
    /// within `blocks`, every other call relaying, until
    /// [`Relay::release_slow_once`].
    pub fn slow_once_within(&self, address: Address, blocks: RangeInclusive<u64>) {
        self.shared
            .slow_once
            .send_replace(SlowOnce::Armed(address, blocks));
    }

    /// Relay the request [`Relay::slow_once_within`] holds, or disarm it.
    pub fn release_slow_once(&self) {
        self.shared.slow_once.send_replace(SlowOnce::Off);
    }

    /// Answer every `eth_getLogs` request naming `address` and ending at or
    /// below `through` `503 Service Unavailable` from now on, each other call
    /// relaying; relay them again with `None`.
    pub fn refuse_logs_of(&self, refused: Option<(Address, u64)>) {
        self.shared.refused_logs.send_replace(refused);
    }

    /// Answer every `eth_getLogs` request that begins at or below `block`
    /// `503 Service Unavailable` from now on, or relay them again with `None`.
    pub fn refuse_logs_from(&self, block: Option<u64>) {
        self.shared.refused_from.send_replace(block);
    }

    /// Return once an `eth_getLogs` request naming `address` waits on
    /// [`Relay::slow_logs_of`] or [`Relay::slow_once_within`].
    pub async fn slowed(&self, address: Address) {
        self.shared
            .slowed
            .subscribe()
            .wait_for(|slowed| slowed.contains(&address))
            .await
            .map(drop)
            .expect("the relay outlives its calls");
    }

    /// Answer `latest` with `block` from now on, or with the chain's head
    /// again.
    pub fn pin_latest(&self, block: Option<u64>) {
        self.shared.latest.send_replace(block);
    }

    /// Answer `safe` and `finalized` with `block` from now on, or as the
    /// chain tags them again.
    pub fn pin_tagged(&self, block: Option<u64>) {
        self.shared.tagged.send_replace(block);
    }

    /// Answer `block` as absent from now on, or as the chain holds it again.
    pub fn forget(&self, block: Option<u64>) {
        self.shared.forgotten.send_replace(block);
    }

    /// Answer the logs of `block` with another fork's block hash from now
    /// on, or with the chain's again.
    pub fn fork_logs(&self, block: Option<u64>) {
        self.shared.forked.send_replace(block);
    }

    /// Leave the logs an address emitted within some blocks out of every
    /// `eth_getLogs` answer from now on, or answer them again.
    pub fn omit_logs_of(&self, omitted: Option<(Address, RangeInclusive<u64>)>) {
        self.shared.omitted.send_replace(omitted);
    }

    /// Answer as an endpoint whose head is `head` from now on: `latest` is
    /// that block and `eth_getLogs` answers no log above it; or as the
    /// chain again.
    pub fn lag(&self, head: Option<u64>) {
        self.shared.latest.send_replace(head);
        self.shared.lagging.send_replace(head);
    }

    /// Answer as [`Relay::lag`] with `head` once the first `eth_getLogs`
    /// request from now on naming `address` within `blocks` is answered,
    /// every call before that answer relaying as the chain.
    pub fn lag_after_logs_of(
        &self,
        address: Address,
        blocks: RangeInclusive<u64>,
        head: u64,
    ) {
        self.shared.lag_after.send_replace(Some(LagAfter {
            address,
            blocks,
            head,
        }));
    }

    /// Return once `times` `latest` requests were answered with the block
    /// [`Relay::pin_latest`] or a lag set.
    pub async fn latest_pinned(&self, times: usize) {
        self.shared
            .latest_pinned
            .subscribe()
            .wait_for(|pinned| *pinned >= times)
            .await
            .map(drop)
            .expect("the relay outlives its calls");
    }

    /// The first block of each `eth_getLogs` request naming `address`, in
    /// order.
    pub fn logs_from(&self, address: Address) -> Vec<u64> {
        self.logs_ranges(address)
            .iter()
            .map(|range| *range.start())
            .collect()
    }

    /// The blocks of each `eth_getLogs` request naming `address`, in order.
    pub fn logs_ranges(&self, address: Address) -> Vec<RangeInclusive<u64>> {
        self.shared
            .filters
            .borrow()
            .iter()
            .filter(|range| {
                range
                    .address
                    .as_ref()
                    .is_some_and(|emitters| emitters.name(address))
            })
            .map(|range| range.from_block.to::<u64>()..=range.to_block.to::<u64>())
            .collect()
    }

    /// Answer every request for a WebSocket `503` from now on, or open it
    /// again.
    pub fn refuse_sockets(&self, refused: bool) {
        self.shared.sockets_refused.send_replace(refused);
    }

    /// Leave every request for a WebSocket unanswered from now on, or answer
    /// them again.
    pub fn hold_sockets(&self, held: bool) {
        self.shared.sockets_held.send_replace(held);
    }

    /// Close each subscription's socket once it stood from now on, or let it
    /// stand on again.
    pub fn close_each_socket(&self, short_lived: bool) {
        self.shared.short_lived.send_replace(short_lived);
    }

    /// When the indexer asked for each WebSocket, in order.
    pub fn sockets(&self) -> Vec<Instant> {
        self.shared.sockets.borrow().clone()
    }

    /// Return once the indexer asked for `times` WebSockets.
    pub async fn socket_asked(&self, times: usize) {
        self.shared
            .sockets
            .subscribe()
            .wait_for(|sockets| sockets.len() >= times)
            .await
            .map(drop)
            .expect("the relay outlives its sockets");
    }

    /// The addresses of every subscription that stood, in order.
    pub fn subscriptions(&self) -> Vec<Vec<Address>> {
        self.shared.subscriptions.borrow().clone()
    }

    /// Return once `times` subscriptions stood: each was answered, and the
    /// head asked for after it.
    pub async fn subscribed(&self, times: usize) {
        self.shared
            .subscriptions
            .subscribe()
            .wait_for(|subscriptions| subscriptions.len() >= times)
            .await
            .map(drop)
            .expect("the relay outlives its sockets");
    }

    /// Withhold the node's logs from every subscription from now on, or push
    /// them again.
    pub fn silence(&self, silent: bool) {
        self.shared.silent.send_replace(silent);
    }

    /// Push `log` to every standing subscription.
    pub fn push(&self, log: Log) {
        self.shared.tell(Pushed::Log(Box::new(log)));
    }

    /// Push something that is no log to every standing subscription.
    pub fn push_unreadable(&self) {
        self.shared.tell(Pushed::Unreadable);
    }

    /// Close every standing subscription's socket.
    pub fn close_sockets(&self) {
        self.shared.tell(Pushed::Close);
    }

    /// How many times the indexer has called `method` through the relay.
    pub fn count(&self, method: &str) -> usize {
        self.times(method).len()
    }

    /// When the relay took each call of `method`, in order.
    pub fn times(&self, method: &str) -> Vec<Instant> {
        self.shared
            .calls
            .borrow()
            .iter()
            .filter(|called| called.method == method)
            .map(|called| called.at)
            .collect()
    }

    /// Return once the indexer has called `method` `times` times.
    pub async fn called(&self, method: &str, times: usize) {
        self.shared
            .calls
            .subscribe()
            .wait_for(|calls| {
                calls
                    .iter()
                    .filter(|called| called.method == method)
                    .count()
                    >= times
            })
            .await
            .map(drop)
            .expect("the relay outlives its calls");
    }
}

impl Shared {
    /// Hand `pushed` to every standing subscription.
    fn tell(&self, pushed: Pushed) {
        self.pushed.send(pushed).expect("a subscription stands");
    }

    /// Open a WebSocket for one subscription, unless the switches say
    /// otherwise.
    async fn socket(
        State(shared): State<Arc<Self>>,
        upgrade: WebSocketUpgrade,
    ) -> Response {
        shared
            .sockets
            .send_modify(|sockets| sockets.push(Instant::now()));
        shared
            .sockets_held
            .subscribe()
            .wait_for(|held| !*held)
            .await
            .map(drop)
            .expect("the relay outlives its sockets");
        if *shared.sockets_refused.borrow() {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        upgrade.on_upgrade(move |socket| async move { shared.subscribe(socket).await })
    }

    /// Serve `socket`'s one subscription until either side closes it. The
    /// answer goes out twice, as a public node was seen to send it.
    async fn subscribe(self: Arc<Self>, mut socket: WebSocket) {
        let Some(Ok(Message::Text(request))) = socket.recv().await else {
            return;
        };
        let Subscribe {
            id,
            params: (kind, filter),
        } = serde_json::from_str(&request).expect("an eth_subscribe request");
        assert_eq!(kind, "logs");
        let mut node = self.upstream.clone();
        node.set_scheme("ws").expect("an http URL takes ws");
        let node = ProviderBuilder::new()
            .connect_ws(WsConnect::new(node))
            .await
            .expect("anvil serves a WebSocket");
        let mut logs = node
            .subscribe_logs(&filter)
            .await
            .expect("anvil subscribes");
        let mut pushed = self.pushed.subscribe();
        let answer = serde_json::to_string(&Answered {
            jsonrpc: "2.0",
            id,
            result: SUBSCRIPTION,
        })
        .expect("an answer serializes");
        for _ in 0..2 {
            if socket
                .send(Message::Text(answer.clone().into()))
                .await
                .is_err()
            {
                return;
            }
        }
        let HeadCall { id, method } = loop {
            match socket.recv().await {
                Some(Ok(Message::Text(request))) => {
                    break serde_json::from_str(&request).expect("a request")
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return,
            }
        };
        assert_eq!(method, "eth_blockNumber");
        let head = node.get_block_number().await.expect("anvil's head");
        let answer = serde_json::to_string(&Answered {
            jsonrpc: "2.0",
            id,
            result: U64::from(head),
        })
        .expect("an answer serializes");
        if socket.send(Message::Text(answer.into())).await.is_err() {
            return;
        }
        // Closed before this answer, the subscription never stood.
        let addresses = filter.address.iter().copied().collect();
        self.subscriptions
            .send_modify(|subscriptions| subscriptions.push(addresses));
        if *self.short_lived.borrow() {
            return;
        }
        loop {
            let push = tokio::select! {
                message = socket.recv() => match message {
                    Some(Ok(_)) => continue,
                    Some(Err(_)) | None => return,
                },
                log = logs.recv() => {
                    if *self.silent.borrow() {
                        continue;
                    }
                    Push::message(log.expect("anvil's subscription stands"))
                }
                pushed = pushed.recv() => match pushed.expect("the relay stands") {
                    Pushed::Log(log) => Push::message(log),
                    Pushed::Unreadable => Push::message("no log"),
                    Pushed::Close => return,
                },
            };
            if socket.send(push).await.is_err() {
                return;
            }
        }
    }

    /// Relay one call, recording its method. A deaf relay holds the call
    /// until it hears again, and the caller gives up first.
    async fn relay(State(shared): State<Arc<Self>>, call: Bytes) -> Response {
        let method = serde_json::from_slice(&call).map(|Call { method }| method);
        let logs = method.as_ref().is_ok_and(|method| method == "eth_getLogs");
        let window = serde_json::from_slice::<LogsCall>(&call).ok();
        let requested = serde_json::from_slice::<BlockCall>(&call)
            .ok()
            .and_then(|BlockCall { params, .. }| params.0.as_number());
        if !logs {
            shared.hold.send_if_modified(|hold| match hold {
                Hold::LogsRead => {
                    *hold = Hold::Holding;
                    true
                }
                Hold::BlockArmed(block) if requested == Some(*block) => {
                    *hold = Hold::Holding;
                    true
                }
                Hold::Off
                | Hold::Armed(_)
                | Hold::BlockArmed(_)
                | Hold::LogsCallArmed(_)
                | Hold::Holding => false,
            });
        }
        if let Some(logs_call) = window.as_ref().filter(|_| logs) {
            let (range,) = &logs_call.params;
            shared
                .filters
                .send_modify(|filters| filters.push(range.clone()));
            shared.hold.send_if_modified(|hold| match hold {
                Hold::LogsCallArmed(block) if logs_call.spans(*block) => {
                    *hold = Hold::Holding;
                    true
                }
                Hold::Off
                | Hold::Armed(_)
                | Hold::BlockArmed(_)
                | Hold::LogsCallArmed(_)
                | Hold::LogsRead
                | Hold::Holding => false,
            });
        }
        shared
            .hold
            .subscribe()
            .wait_for(|hold| *hold != Hold::Holding)
            .await
            .map(drop)
            .expect("the relay outlives its calls");
        let slowed = *shared.slow.borrow();
        if let (Some((address, through)), Some(logs_call)) =
            (slowed, window.as_ref().filter(|_| logs))
        {
            if logs_call.names_through(address, through) {
                shared.slowed.send_modify(|slowed| slowed.push(address));
                shared
                    .slow
                    .subscribe()
                    .wait_for(|slow| *slow != Some((address, through)))
                    .await
                    .map(drop)
                    .expect("the relay outlives its calls");
            }
        }
        if let Some(logs_call) = window.as_ref().filter(|_| logs) {
            let mut held = None;
            shared.slow_once.send_if_modified(|slow| match slow {
                SlowOnce::Armed(address, blocks)
                    if logs_call.names_within(*address, blocks) =>
                {
                    held = Some(*address);
                    *slow = SlowOnce::Holding;
                    true
                }
                SlowOnce::Off | SlowOnce::Armed(..) | SlowOnce::Holding => false,
            });
            if let Some(address) = held {
                shared.slowed.send_modify(|slowed| slowed.push(address));
                shared
                    .slow_once
                    .subscribe()
                    .wait_for(|slow| *slow != SlowOnce::Holding)
                    .await
                    .map(drop)
                    .expect("the relay outlives its calls");
            }
        }
        if let Ok(method) = &method {
            let at = Instant::now();
            let method = method.clone();
            shared
                .calls
                .send_modify(|calls| calls.push(Called { method, at }));
        }
        let refused_logs = *shared.refused_logs.borrow();
        if let (Some((address, through)), Some(logs_call)) =
            (refused_logs, window.as_ref().filter(|_| logs))
        {
            if logs_call.names_through(address, through) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        let refused_from = *shared.refused_from.borrow();
        if let (Some(block), Some(logs_call)) =
            (refused_from, window.as_ref().filter(|_| logs))
        {
            let (range,) = &logs_call.params;
            if range.from_block.to::<u64>() <= block {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        if *shared.refused.borrow() {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if *shared.deaf.borrow() {
            shared
                .deaf
                .subscribe()
                .wait_for(|deaf| !*deaf)
                .await
                .map(drop)
                .expect("the relay outlives its calls");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let call = match serde_json::from_slice::<BlockCall>(&call) {
            Ok(block_call) => match shared.repoint(block_call) {
                Repointed::Relay(call) => call,
                Repointed::Absent(answer) => {
                    return ([(CONTENT_TYPE, "application/json")], answer).into_response()
                }
            },
            Err(_) => call,
        };
        let answered = shared
            .client
            .post(shared.upstream.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(call)
            .send()
            .await;
        let answer = match answered {
            Ok(answer) => answer.bytes().await,
            Err(error) => Err(error),
        };
        if let Some(logs_call) = &window {
            shared.hold.send_if_modified(|hold| match hold {
                Hold::Armed(block) if logs_call.spans(*block) => {
                    *hold = Hold::LogsRead;
                    true
                }
                Hold::Off
                | Hold::Armed(_)
                | Hold::BlockArmed(_)
                | Hold::LogsCallArmed(_)
                | Hold::LogsRead
                | Hold::Holding => false,
            });
        }
        let forked = *shared.forked.borrow();
        let answer = match (answer, forked) {
            (Ok(answer), Some(block)) => Ok(Self::forked(answer, block)),
            (answer, _) => answer,
        };
        let omitted = shared.omitted.borrow().clone();
        let answer = match (answer, omitted) {
            (Ok(answer), Some(omitted)) => Ok(Self::omitting(answer, &omitted)),
            (answer, _) => answer,
        };
        let lagging = *shared.lagging.borrow();
        let answer = match (answer, lagging, window.as_ref().filter(|_| logs)) {
            (Ok(answer), Some(head), Some(_)) => Ok(Self::lagging(answer, head)),
            (answer, ..) => answer,
        };
        let misplaced = *shared.misplaced.borrow();
        let answer = match (answer, misplaced, window.as_ref().filter(|_| logs)) {
            (Ok(answer), Some((address, through)), Some(logs_call))
                if logs_call.names_through(address, through) =>
            {
                let (range,) = &logs_call.params;
                Ok(Self::misplaced(answer, range.to_block.to::<u64>() + 1))
            }
            (answer, ..) => answer,
        };
        if let (Ok(_), Some(logs_call)) = (&answer, window.as_ref().filter(|_| logs)) {
            let mut lagged = None;
            shared
                .lag_after
                .send_if_modified(|lag_after| match lag_after {
                    Some(LagAfter {
                        address,
                        blocks,
                        head,
                    }) if logs_call.names_within(*address, blocks) => {
                        lagged = Some(*head);
                        *lag_after = None;
                        true
                    }
                    Some(_) | None => false,
                });
            if let Some(head) = lagged {
                shared.latest.send_replace(Some(head));
                shared.lagging.send_replace(Some(head));
            }
        }
        match answer {
            Ok(answer) if *shared.timeless.borrow() => {
                ([(CONTENT_TYPE, "application/json")], Self::timeless(answer))
                    .into_response()
            }
            Ok(answer) => ([(CONTENT_TYPE, "application/json")], answer).into_response(),
            Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
        }
    }

    /// A block request as the switches answer it.
    fn repoint(&self, mut call: BlockCall) -> Repointed {
        let (block, _) = &mut call.params;
        if let (BlockNumberOrTag::Latest, Some(pinned)) = (*block, *self.latest.borrow())
        {
            *block = BlockNumberOrTag::Number(pinned);
            self.latest_pinned.send_modify(|pinned| *pinned += 1);
        }
        if let (BlockNumberOrTag::Safe | BlockNumberOrTag::Finalized, Some(pinned)) =
            (*block, *self.tagged.borrow())
        {
            *block = BlockNumberOrTag::Number(pinned);
        }
        if let (BlockNumberOrTag::Number(number), Some(forgotten)) =
            (*block, *self.forgotten.borrow())
        {
            if number == forgotten {
                let absent = NoBlock {
                    jsonrpc: "2.0",
                    id: call.id,
                    result: None,
                };
                let answer = serde_json::to_vec(&absent).expect("an answer serializes");
                return Repointed::Absent(answer.into());
            }
        }
        Repointed::Relay(serde_json::to_vec(&call).expect("a call serializes").into())
    }

    /// `answer` with the logs of `block` filed under another block hash.
    fn forked(answer: Bytes, block: u64) -> Bytes {
        let Ok(mut logs) = serde_json::from_slice::<LogsAnswer>(&answer) else {
            return answer;
        };
        for log in &mut logs.result {
            if log.block_number == Some(block) {
                log.block_hash = Some(B256::repeat_byte(0xf0));
            }
        }
        serde_json::to_vec(&logs).expect("logs serialize").into()
    }

    /// `answer` without the logs `address` emitted within `blocks`.
    fn omitting(
        answer: Bytes,
        (address, blocks): &(Address, RangeInclusive<u64>),
    ) -> Bytes {
        let Ok(mut logs) = serde_json::from_slice::<LogsAnswer>(&answer) else {
            return answer;
        };
        logs.result.retain(|log| {
            log.address() != *address
                || !log
                    .block_number
                    .is_some_and(|block| blocks.contains(&block))
        });
        serde_json::to_vec(&logs).expect("logs serialize").into()
    }

    /// `answer` without the logs above `head`.
    fn lagging(answer: Bytes, head: u64) -> Bytes {
        let Ok(mut logs) = serde_json::from_slice::<LogsAnswer>(&answer) else {
            return answer;
        };
        logs.result
            .retain(|log| log.block_number.is_some_and(|block| block <= head));
        serde_json::to_vec(&logs).expect("logs serialize").into()
    }

    /// `answer` with each log it carries at `block`.
    fn misplaced(answer: Bytes, block: u64) -> Bytes {
        let Ok(mut logs) = serde_json::from_slice::<LogsAnswer>(&answer) else {
            return answer;
        };
        for log in &mut logs.result {
            log.block_number = Some(block);
        }
        serde_json::to_vec(&logs).expect("logs serialize").into()
    }

    /// `answer` without the block times of the logs it carries.
    fn timeless(answer: Bytes) -> Bytes {
        let Ok(mut logs) = serde_json::from_slice::<LogsAnswer>(&answer) else {
            return answer;
        };
        for log in &mut logs.result {
            log.block_timestamp = None;
        }
        serde_json::to_vec(&logs).expect("logs serialize").into()
    }
}
