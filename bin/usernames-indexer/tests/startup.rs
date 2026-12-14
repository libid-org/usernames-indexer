//! What a failed startup reports.

use axum::{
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

/// An endpoint on chain 1 that names no block by any tag, as a node of a
/// chain without `safe` or `finalized` blocks answers: every call but
/// `eth_chainId` gets a null result. Its URL.
async fn untagged_endpoint() -> String {
    async fn answer(Json(call): Json<Call>) -> Json<Answer<Option<&'static str>>> {
        let result = (call.method == "eth_chainId").then_some("0x1");
        Json(Answer {
            jsonrpc: "2.0",
            id: call.id,
            result,
        })
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a local port");
    let addr = listener.local_addr().expect("the bound address");
    let app = Router::new().route("/", post(answer));
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{addr}")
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

/// A tag rule on a chain whose node names no such block refuses the start,
/// by its setting, before any poll; the count rule asks no tag and gets on
/// to the registry check.
#[tokio::test]
async fn a_tag_the_endpoint_does_not_name_refuses_the_start() {
    let rpc = untagged_endpoint().await;
    for finality in ["safe", "finalized"] {
        let shown = refusal(&rpc, finality).await;
        assert!(shown.starts_with("FINALITY: "), "{shown}");
        assert!(shown.contains(&format!("no {finality} block")), "{shown}");
    }
    let shown = refusal(&rpc, "count").await;
    assert!(shown.starts_with("IDENTITY_REGISTRY_ADDRESS"), "{shown}");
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
