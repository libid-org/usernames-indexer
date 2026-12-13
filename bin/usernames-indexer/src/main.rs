//! Indexes the chain the environment configures until stopped.

use clap::Parser;
use tracing_subscriber::{
    filter::filter_fn,
    prelude::*,
    EnvFilter,
};
use usernames_indexer::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_filter(
                    EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
                )
                // alloy's HTTP transport records the URL it calls on its span,
                // and an endpoint's URL often holds its API key: nothing of
                // that target is written, whatever RUST_LOG names.
                .with_filter(filter_fn(|meta| {
                    !meta.target().starts_with("alloy_transport_http")
                })),
        )
        .init();
    Config::parse().run().await
}
