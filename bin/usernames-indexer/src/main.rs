//! Indexes the chain the environment configures until stopped.

use clap::Parser;
use tracing_subscriber::{
    filter::filter_fn,
    fmt,
    prelude::*,
    EnvFilter,
};
use usernames_indexer::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::registry()
        .with(
            fmt::layer()
                .with_filter(
                    EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
                )
                // alloy's HTTP transport records the URL it calls on its span,
                // and tungstenite the request that opens a WebSocket, with
                // its path and Authorization header; an endpoint's URL often
                // holds its API key: nothing of these targets is written,
                // whatever RUST_LOG names.
                .with_filter(filter_fn(|meta| {
                    !["alloy_transport_http", "tungstenite"]
                        .iter()
                        .any(|client| meta.target().starts_with(client))
                })),
        )
        .init();
    Config::parse().run().await
}
