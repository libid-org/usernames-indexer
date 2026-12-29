//! What the indexer process writes while it calls its endpoint, at the log
//! levels an operator turns up to debug it.

use std::process::{
    Output,
    Stdio,
};

use tokio::{
    io::AsyncReadExt,
    process::Command,
    time::timeout,
};
use usernames_core::db::{
    self,
    ChainStore,
};
use usernames_fixtures::{
    database_url,
    libid::{
        Libid,
        Node,
    },
    relay::Relay,
    ChainId,
    PATIENCE,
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

/// The request that opens a WebSocket holds the endpoint's path and, for a
/// URL with a user, its password; the client logs it whole at trace.
#[tokio::test]
async fn a_subscription_writes_none_of_the_endpoint() {
    const CHAIN: ChainId = ChainId::LogsASubscriptionWritesNoneOfTheEndpoint;
    let database = database_url();
    let pool = db::connect_and_migrate(&database).await.expect("database");
    ChainStore::new(pool, CHAIN.row()).forget().await;
    let node = Node::spawn(CHAIN.id());
    let libid = Libid::deploy(&node.provider, node.accounts()[0]).await;
    let relay = Relay::start(node.rpc()).await;
    relay.refuse_sockets(true);

    let mut indexer = Command::new(env!("CARGO_BIN_EXE_usernames-indexer"))
        .env_clear()
        .current_dir(std::env::temp_dir())
        .env("RUST_LOG", "trace")
        .env(
            "RPC_URL",
            relay.keyed_url("u:MARKER-A", "MARKER-B").as_str(),
        )
        .env("DATABASE_URL", &database)
        .env(
            "IDENTITY_REGISTRY_ADDRESS",
            libid.registry.address().to_string(),
        )
        .env("CHAIN_NAMES", format!("logs-{}", CHAIN.id()))
        .env("CONFIRMATIONS", "0")
        .env("POLL_INTERVAL", "100ms")
        .env("SUBSCRIPTION_RENEWAL", "500ms")
        .env("START_BLOCK", "0")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("the indexer starts");
    let mut log = indexer.stdout.take().expect("its log");
    let reading = tokio::spawn(async move {
        let mut written = String::new();
        log.read_to_string(&mut written).await.expect("its log");
        written
    });
    timeout(PATIENCE, relay.socket_asked(2))
        .await
        .expect("a refused WebSocket is asked for again");
    relay.refuse_sockets(false);
    timeout(PATIENCE, relay.subscribed(2))
        .await
        .expect("the indexer subscribed");
    indexer.kill().await.expect("the indexer ends");

    let written = reading.await.expect("the log is read");
    assert!(written.contains("TRACE"), "{written}");
    for hidden in ["MARKER", "Basic "] {
        let line = written.lines().find(|line| line.contains(hidden));
        assert_eq!(line, None);
    }
}
