//! An HTTP relay between the indexer and anvil: it records the JSON-RPC
//! methods the indexer calls and when, and on demand stops answering,
//! refuses every call, answers `eth_getLogs` without the logs' block times,
//! answers `latest` with an older block, answers one block as absent,
//! answers one block's logs with another fork's block hash,
//! or holds the calls that follow the `eth_getLogs` answers of the window
//! holding a given block, so the chain can move between that window's logs
//! and the read after them.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::Instant,
};

use alloy::{
    eips::BlockNumberOrTag,
    primitives::{
        B256,
        U64,
    },
    rpc::types::{
        Block,
        Log,
    },
    transports::http::reqwest,
};
use axum::{
    body::Bytes,
    extract::State,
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
    sync::watch,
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
    /// The block answered as absent, as a node that lost it answers.
    forgotten: watch::Sender<Option<u64>>,
    /// The block whose logs carry another fork's hash, as a backend on that
    /// fork answers them.
    forked: watch::Sender<Option<u64>>,
    /// A block and how its next answers go, one each: under another fork's
    /// hash, as a backend of a load-balanced endpoint on that fork answers
    /// it, or, for `None`, as the chain holds it.
    misanswered: watch::Sender<Option<(u64, Vec<Option<B256>>)>>,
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

/// A JSON-RPC answer carrying one block.
#[derive(Deserialize, Serialize)]
struct BlockAnswer {
    jsonrpc: String,
    id: u64,
    result: Option<Block>,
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

/// The blocks an `eth_getLogs` filter spans, inclusive.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LogsRange {
    from_block: U64,
    to_block: U64,
}

impl LogsCall {
    /// Whether the filter spans `block`.
    fn spans(&self, block: u64) -> bool {
        let (range,) = &self.params;
        (range.from_block.to::<u64>()..=range.to_block.to::<u64>()).contains(&block)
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
            forgotten: watch::Sender::new(None),
            forked: watch::Sender::new(None),
            misanswered: watch::Sender::new(None),
        });
        let app = Router::new()
            .route("/", post(Shared::relay))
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

    /// Answer `latest` with `block` from now on, or with the chain's head
    /// again.
    pub fn pin_latest(&self, block: Option<u64>) {
        self.shared.latest.send_replace(block);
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

    /// Answer the next requests for `block` under `hashes`, one each, `None`
    /// as the chain holds it, then as the chain holds it.
    pub fn misanswer(&self, block: u64, hashes: &[Option<B256>]) {
        let mut hashes = hashes.to_vec();
        hashes.reverse();
        self.shared.misanswered.send_replace(Some((block, hashes)));
    }

    /// Return once every answer armed with [`Relay::misanswer`] went out.
    pub async fn misanswered(&self) {
        self.shared
            .misanswered
            .subscribe()
            .wait_for(Option::is_none)
            .await
            .map(drop)
            .expect("the relay outlives the test");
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
                Hold::Off | Hold::Armed(_) | Hold::BlockArmed(_) | Hold::Holding => false,
            });
        }
        shared
            .hold
            .subscribe()
            .wait_for(|hold| *hold != Hold::Holding)
            .await
            .map(drop)
            .expect("the relay outlives its calls");
        if let Ok(method) = &method {
            let at = Instant::now();
            let method = method.clone();
            shared
                .calls
                .send_modify(|calls| calls.push(Called { method, at }));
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
                | Hold::LogsRead
                | Hold::Holding => false,
            });
        }
        let forked = *shared.forked.borrow();
        let answer = match (answer, forked) {
            (Ok(answer), Some(block)) => Ok(Self::forked(answer, block)),
            (answer, _) => answer,
        };
        let mut misanswer = None;
        shared.misanswered.send_if_modified(|armed| {
            let Some((block, hashes)) = armed else {
                return false;
            };
            if requested != Some(*block) {
                return false;
            }
            misanswer = hashes.pop().flatten();
            if hashes.is_empty() {
                *armed = None;
            }
            true
        });
        let answer = match (answer, misanswer) {
            (Ok(answer), Some(hash)) => Ok(Self::misanswered(answer, hash)),
            (answer, _) => answer,
        };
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

    /// `answer`, one block, under another fork's `hash`.
    fn misanswered(answer: Bytes, hash: B256) -> Bytes {
        let Ok(mut block) = serde_json::from_slice::<BlockAnswer>(&answer) else {
            return answer;
        };
        if let Some(block) = &mut block.result {
            block.header.hash = hash;
        }
        serde_json::to_vec(&block)
            .expect("a block serializes")
            .into()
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
