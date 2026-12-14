//! What a failed startup reports.

use axum::{
    extract::State,
    response::{
        IntoResponse,
        Response,
    },
    routing::post,
    Json,
    Router,
};
use clap::Parser;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::net::TcpListener;
use usernames_indexer::Config;

/// The part of a JSON-RPC call the stub endpoint reads.
#[derive(Deserialize)]
struct Call {
    id: u64,
    method: String,
}

/// A JSON-RPC answer.
#[derive(Serialize)]
struct Answer<T> {
    jsonrpc: &'static str,
    id: u64,
    result: T,
}

/// A JSON-RPC error answer.
#[derive(Serialize)]
struct Refusal {
    jsonrpc: &'static str,
    id: u64,
    error: RpcError,
}

/// The error a JSON-RPC refusal carries.
#[derive(Serialize)]
struct RpcError {
    code: i64,
    message: &'static str,
}

/// How a stub endpoint on chain 1 answers every call but `eth_chainId`, as
/// a node that names no block by a tag answers.
#[derive(Clone, Copy, Debug)]
enum Untagged {
    /// A null result.
    Null,
    /// An error, as Polygon PoS nodes answer `safe`.
    Refused,
}

impl Untagged {
    /// Serve on a free local port; the endpoint's URL.
    async fn serve(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local port");
        let addr = listener.local_addr().expect("the bound address");
        let app = Router::new()
            .route("/", post(Self::answer))
            .with_state(self);
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    /// The answer to one call.
    async fn answer(State(untagged): State<Self>, Json(call): Json<Call>) -> Response {
        let id = call.id;
        let result = |result: Option<&'static str>| {
            Json(Answer {
                jsonrpc: "2.0",
                id,
                result,
            })
            .into_response()
        };
        match (call.method.as_str(), untagged) {
            ("eth_chainId", _) => result(Some("0x1")),
            (_, Self::Null) => result(None),
            (_, Self::Refused) => Json(Refusal {
                jsonrpc: "2.0",
                id,
                error: RpcError {
                    code: -32000,
                    message: "safe block not found",
                },
            })
            .into_response(),
        }
    }
}

/// The indexer started on `rpc` with `finality`, refused: what it reports.
async fn refusal(rpc: &str, finality: &str) -> String {
    let config = Config::try_parse_from([
        "usernames-indexer",
        "--database-url",
        "postgres://localhost/usernames",
        "--rpc-url",
        rpc,
        "--identity-registry-address",
        "0x0000000000000000000000000000000000000001",
        "--chain-names",
        "eden",
        "--finality",
        finality,
    ])
    .expect("parses");
    let Err(refused) = config.start().await else {
        panic!("the endpoint answers no registry");
    };
    format!("{refused:#}")
}

/// A tag rule on a chain whose node names no such block, by a null answer
/// or by an error, refuses the start by its setting before any poll; the
/// count rule asks no tag and gets on to the registry check.
#[tokio::test]
async fn a_tag_the_endpoint_does_not_name_refuses_the_start() {
    for untagged in [Untagged::Null, Untagged::Refused] {
        let rpc = untagged.serve().await;
        for finality in ["safe", "finalized"] {
            let shown = refusal(&rpc, finality).await;
            assert!(shown.starts_with("FINALITY: "), "{untagged:?}: {shown}");
            let names = match untagged {
                Untagged::Null => format!("no {finality} block"),
                Untagged::Refused => format!("eth_getBlockByNumber({finality})"),
            };
            assert!(shown.contains(&names), "{untagged:?}: {shown}");
        }
        let shown = refusal(&rpc, "count").await;
        assert!(shown.starts_with("IDENTITY_REGISTRY_ADDRESS"), "{shown}");
    }
}

/// A finality the setting does not list is refused as it is parsed.
#[test]
fn an_unknown_finality_is_refused() {
    let parsed = Config::try_parse_from([
        "usernames-indexer",
        "--database-url",
        "postgres://localhost/usernames",
        "--rpc-url",
        "http://127.0.0.1:1",
        "--identity-registry-address",
        "0x0000000000000000000000000000000000000001",
        "--chain-names",
        "eden",
        "--finality",
        "latest",
    ]);
    let Err(refused) = parsed else {
        panic!("latest is no finality rule");
    };
    assert!(
        refused.to_string().contains("unknown finality"),
        "{refused}"
    );
}

/// An endpoint's URL often holds its API key, and an HTTP client's error
/// names the URL it called: a startup that fails on its endpoint names
/// the endpoint by its setting.
#[tokio::test]
async fn a_failed_startup_names_the_endpoint_by_its_setting() {
    let config = Config::try_parse_from([
        "usernames-indexer",
        "--database-url",
        "postgres://localhost/usernames",
        "--rpc-url",
        "http://127.0.0.1:1/v2/api-key-marker",
        "--identity-registry-address",
        "0x0000000000000000000000000000000000000001",
        "--chain-names",
        "eden",
    ])
    .expect("parses");
    let Err(refused) = config.start().await else {
        panic!("nothing answers on port 1");
    };
    let shown = format!("{refused:#}");
    assert!(!shown.contains("api-key-marker"), "{shown}");
    assert!(shown.contains("<RPC_URL>"), "{shown}");
}

/// The loop polls over HTTP, so an RPC URL of another scheme, or no URL at
/// all, stops the start before anything connects, named by its setting
/// and quoting none of it.
#[tokio::test]
async fn an_unpollable_rpc_url_is_refused_by_its_setting_alone() {
    for rpc in [
        "wss://u:MARKER-A@node.example/v2/MARKER-B",
        "ws://127.0.0.1:8546/MARKER-B",
        "MARKER-C, not a URL",
    ] {
        let config = Config::try_parse_from([
            "usernames-indexer",
            "--database-url",
            "postgres://localhost/usernames",
            "--rpc-url",
            rpc,
            "--identity-registry-address",
            "0x0000000000000000000000000000000000000001",
            "--chain-names",
            "eden",
        ])
        .expect("parses");
        let Err(refused) = config.start().await else {
            panic!("{rpc} is refused");
        };
        let shown = format!("{refused:#} {refused:?}");
        assert!(shown.starts_with("RPC_URL: "), "{shown}");
        assert!(!shown.contains("MARKER"), "{shown}");
    }
}
