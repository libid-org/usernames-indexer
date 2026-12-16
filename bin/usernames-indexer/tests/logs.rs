//! What the indexer process writes while it calls its endpoint, at the log
//! levels an operator turns up to debug it.

use std::process::Output;

use tokio::process::Command;
use usernames_fixtures::{
    libid::Node,
    ChainId,
};

/// The filters an operator may set: everything at debug, the HTTP
/// transport's own module at trace, and its span by name at trace.
const RUST_LOGS: [&str; 3] = [
    "debug",
    "alloy_transport_http::reqwest_transport=trace,info",
    "[ReqwestTransport]=trace,info",
];

/// One indexer process, started on `rpc` with `rust_log`, until it stops:
/// the registry address holds no contract, so the start is refused once
/// the endpoint has been called. Nothing but the settings named here
/// reaches it, `.env` files included.
struct Started {
    rpc: String,
    rust_log: &'static str,
}

impl Started {
    /// Everything the process wrote, standard output and error.
    async fn written(&self) -> String {
        let Output { stdout, stderr, .. } =
            Command::new(env!("CARGO_BIN_EXE_usernames-indexer"))
                .env_clear()
                .current_dir(std::env::temp_dir())
                .env("RUST_LOG", self.rust_log)
                .env("RPC_URL", &self.rpc)
                .env("DATABASE_URL", "postgres://127.0.0.1:1/usernames")
                .env(
                    "IDENTITY_REGISTRY_ADDRESS",
                    "0x0000000000000000000000000000000000000001",
                )
                .env("CHAIN_NAMES", "eden")
                .output()
                .await
                .expect("the indexer runs");
        format!(
            "{}{}",
            String::from_utf8_lossy(&stdout),
            String::from_utf8_lossy(&stderr)
        )
    }
}

/// An endpoint's URL often holds its API key, in its userinfo, path or
/// query, and the HTTP transport records the URL it calls on its span.
#[tokio::test]
async fn an_answered_call_writes_none_of_the_endpoint_at_any_level() {
    let node =
        Node::spawn(ChainId::LogsAnAnsweredCallWritesNoneOfTheEndpointAtAnyLevel.id());
    let endpoint = node.rpc();
    let rpc = format!(
        "http://u:MARKER-A@{}:{}/?key=MARKER-B",
        endpoint.host_str().expect("a host"),
        endpoint.port().expect("a port"),
    );
    for rust_log in RUST_LOGS {
        let written = Started {
            rpc: rpc.clone(),
            rust_log,
        }
        .written()
        .await;
        assert!(written.contains("IDENTITY_REGISTRY_ADDRESS"), "{written}");
        assert!(!written.contains("MARKER"), "{rust_log}: {written}");
        if rust_log == "debug" {
            assert!(written.contains("DEBUG"), "{written}");
        }
    }
}

/// A refused connection is retried and logged at every try, and its error
/// names the URL it called.
#[tokio::test]
async fn a_refused_call_writes_none_of_the_endpoint_at_any_level() {
    for rust_log in RUST_LOGS {
        let written = Started {
            rpc: "http://u:MARKER-A@127.0.0.1:1/v2/MARKER-B".to_string(),
            rust_log,
        }
        .written()
        .await;
        assert!(!written.contains("MARKER"), "{rust_log}: {written}");
        assert!(written.contains("<RPC_URL>"), "{written}");
        if rust_log == "debug" {
            assert!(written.contains("DEBUG"), "{written}");
        }
    }
}
