//! A configuration the server refuses before it serves.

use std::io::Write;

use alloy::primitives::address;
use clap::Parser;

use sqlx::postgres::PgPoolOptions;
use usernames_api::*;
use usernames_core::{
    api::{
        PriceTwin,
        PriceTwins,
    },
    chain::NATIVE_COIN,
    db::{
        ListedAddress,
        DEFAULT_API_CONNECTIONS,
    },
};
use usernames_fixtures::database_url;

/// A pool that never dials. Every case below is refused before any query
/// runs, which is the point: these are startup checks, so they must not
/// need a database to reject a configuration that cannot work. It still
/// wants a runtime to be built in, which is why the cases are async.
fn lazy_pool() -> sqlx::PgPool {
    PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("lazy pool")
}

/// A signer key is what turns the route on, so every case supplies one.
fn config(extra: &[&str]) -> Config {
    let mut argv = vec![
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
        "--ens-signer-key",
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
        "--ens-resolver-address",
        "0x0000000000000000000000000000000000000001",
    ];
    argv.extend_from_slice(extra);
    Config::try_parse_from(argv).expect("parse")
}

/// `ens::Config` holds a signer and so is not `Debug`; match rather than
/// `expect_err`.
async fn refusal(extra: &[&str]) -> String {
    match config(extra).gateway(lazy_pool()).await {
        Ok(_) => panic!("this configuration must be refused"),
        Err(e) => e.to_string(),
    }
}

#[tokio::test]
async fn without_a_signer_key_there_is_no_gateway() {
    let config = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
    ])
    .expect("parse");
    let mounted = config
        .gateway(lazy_pool())
        .await
        .expect("no key is not an error")
        .is_some();
    assert!(!mounted, "the route must not be mounted without a key");
}

/// A hex value of the wrong length is a mangled key, not a KMS id; it
/// must be refused here, before anything is handed to AWS.
#[tokio::test]
async fn a_mangled_hex_key_is_refused_before_kms_is_asked() {
    let config = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
        "--ens-signer-key",
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff",
        "--ens-resolver-address",
        "0x0000000000000000000000000000000000000001",
    ])
    .expect("parse");
    let message = match config.gateway(lazy_pool()).await {
        Ok(_) => panic!("a 63-digit key must be refused"),
        Err(e) => e.to_string(),
    };
    assert!(message.contains("ENS_SIGNER_KEY"), "{message}");
    assert!(message.contains("64"), "{message}");
}

#[tokio::test]
async fn a_ttl_the_resolver_would_reject_is_refused() {
    let message = refusal(&["--ens-ttl", "2h"]).await;
    assert!(message.contains("MAX_LIFETIME"), "{message}");
}

/// The ceiling leaves room for the chain to trail. A TTL equal to the
/// resolver's `MAX_LIFETIME` is refused, because it dates every answer past
/// what the contract accepts at any block older than this instant — which
/// is every block.
#[tokio::test]
async fn the_ttl_ceiling_leaves_the_chain_room_to_trail() {
    let at_ceiling = config(&[
        "--ens-ttl",
        &humantime::format_duration(MAX_TTL).to_string(),
    ]);
    assert!(at_ceiling.gateway(lazy_pool()).await.is_ok());

    let ceiling = humantime::format_duration(RESOLVER_MAX_LIFETIME).to_string();
    let message = refusal(&["--ens-ttl", &ceiling]).await;
    assert!(message.contains("trail"), "{message}");
}

/// The read pool opens `DATABASE_MAX_CONNECTIONS` at most, and the default
/// unless it is set.
#[tokio::test]
async fn the_read_pool_opens_at_most_database_max_connections() {
    let url = database_url();
    for (extra, max) in [
        (&[][..], DEFAULT_API_CONNECTIONS),
        (&["--database-max-connections", "4"][..], 4),
    ] {
        let mut argv = vec!["usernames-api", "--database-url", url.as_str()];
        argv.extend_from_slice(extra);
        let pool = Config::try_parse_from(argv)
            .expect("parse")
            .connect()
            .await
            .expect("DATABASE_URL is set but connecting failed");
        assert_eq!(pool.options().get_max_connections(), max, "{extra:?}");
        pool.close().await;
    }
}

/// A pool of no connections could serve nothing.
#[test]
fn no_connections_is_refused() {
    let Err(refused) = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
        "--database-max-connections",
        "0",
    ]) else {
        panic!("0 must be refused");
    };
    assert!(
        refused.to_string().contains("--database-max-connections"),
        "{refused}"
    );
}

/// A file a setting names, removed when dropped.
struct SettingFile {
    file: tempfile::NamedTempFile,
    flag: &'static str,
}

impl SettingFile {
    /// A `STATS_LISTED_TOKENS` file holding `text`.
    fn listed(text: &str) -> Self {
        Self::holding("--stats-listed-tokens", text)
    }

    /// A `STATS_PRICE_TWINS` file holding `text`.
    fn twins(text: &str) -> Self {
        Self::holding("--stats-price-twins", text)
    }

    fn holding(flag: &'static str, text: &str) -> Self {
        let mut file = tempfile::NamedTempFile::new().expect("a temporary file");
        file.write_all(text.as_bytes()).expect("written");
        Self { file, flag }
    }

    /// A configuration naming this file as its setting.
    fn config(&self) -> Config {
        Config::try_parse_from([
            "usernames-api",
            "--database-url",
            "postgres://u:p@127.0.0.1:5432/db",
            self.flag,
            self.file.path().to_str().expect("a UTF-8 path"),
        ])
        .expect("parse")
    }
}

/// The listed tokens are the file's lines, comments and blank lines
/// skipped; unset, there are none.
#[test]
fn listed_tokens_are_read_from_their_file() {
    let file = SettingFile::listed(
        "# from the site's token list\n\
         1:0xdAC17F958D2ee523a2206206994597C13D831ec7\n\
         \n\
         10:0x94b008aA00579c1307B0EF2c499aD98a8ce58e58\n",
    );
    assert_eq!(
        file.config().listed_tokens().expect("read"),
        [
            ListedAddress {
                chain_id: 1,
                address: address!("dAC17F958D2ee523a2206206994597C13D831ec7"),
            },
            ListedAddress {
                chain_id: 10,
                address: address!("94b008aA00579c1307B0EF2c499aD98a8ce58e58"),
            },
        ]
    );
    let unset = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
    ])
    .expect("parse");
    assert_eq!(unset.listed_tokens().expect("none"), []);
}

/// A line that is not `<chain id>:<address>` refuses the start, naming its
/// line, and so does a file that cannot be read.
#[test]
fn a_listed_tokens_file_that_does_not_parse_is_refused() {
    let file =
        SettingFile::listed("1:0xdAC17F958D2ee523a2206206994597C13D831ec7\n1:USDT\n");
    let refused = file
        .config()
        .listed_tokens()
        .expect_err("a bad line")
        .to_string();
    assert!(refused.contains("line 2"), "{refused}");

    let config = file.config();
    let path = file.file.path().to_path_buf();
    drop(file);
    assert!(!path.exists());
    let refused = config.listed_tokens().expect_err("no file").to_string();
    assert!(refused.contains("STATS_LISTED_TOKENS"), "{refused}");
}

/// The price twins are the file's lines, comments and blank lines skipped;
/// unset, there are none.
#[test]
fn price_twins_are_read_from_their_file() {
    let file = SettingFile::twins(
        "# Sepolia's coin as Ethereum's\n\
         11155111:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE 1:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE\n\
         \n\
         11155111:0x1c7D4B196Cb0C7B01d743Fbc6116a902379C7238\t1:0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48\n",
    );
    let coin = |chain_id, address| ListedAddress { chain_id, address };
    assert_eq!(
        file.config().price_twins().expect("read"),
        PriceTwins::of([
            PriceTwin {
                coin: coin(11155111, NATIVE_COIN),
                twin: coin(1, NATIVE_COIN),
            },
            PriceTwin {
                coin: coin(
                    11155111,
                    address!("1c7D4B196Cb0C7B01d743Fbc6116a902379C7238")
                ),
                twin: coin(1, address!("A0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")),
            },
        ])
        .expect("twins")
    );
    let unset = Config::try_parse_from([
        "usernames-api",
        "--database-url",
        "postgres://u:p@127.0.0.1:5432/db",
    ])
    .expect("parse");
    assert_eq!(unset.price_twins().expect("none"), PriceTwins::default());
}

/// A line that is not two coins refuses the start, naming its line; so do a
/// twin with a twin of its own, a coin given two twins and a file that
/// cannot be read.
#[test]
fn a_price_twins_file_that_does_not_parse_is_refused() {
    let twin = "11155111:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE 1:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE";
    for (text, line) in [
        (
            format!("{twin}\n11155111:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE\n"),
            "line 2",
        ),
        (
            format!("{twin} 1:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE\n"),
            "line 1",
        ),
        (format!("{twin}\n\n11155111:ETH 1:ETH\n"), "line 3"),
    ] {
        let refused = SettingFile::twins(&text)
            .config()
            .price_twins()
            .expect_err("a bad line")
            .to_string();
        assert!(refused.contains("STATS_PRICE_TWINS"), "{refused}");
        assert!(refused.contains(line), "{line}: {refused}");
    }

    let chained = SettingFile::twins(&format!(
        "{twin}\n1:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE 10:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE\n"
    ));
    let refused = chained
        .config()
        .price_twins()
        .expect_err("a twin with a twin")
        .to_string();
    assert!(refused.contains("a twin of its own"), "{refused}");

    let twice = SettingFile::twins(&format!(
        "{twin}\n11155111:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE 10:0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE\n"
    ));
    let refused = twice
        .config()
        .price_twins()
        .expect_err("twinned twice")
        .to_string();
    assert!(refused.contains("twice"), "{refused}");

    let file = SettingFile::twins(twin);
    let config = file.config();
    drop(file);
    let refused = config.price_twins().expect_err("no file").to_string();
    assert!(refused.contains("STATS_PRICE_TWINS"), "{refused}");
}

/// The time limits start only in order: a statement shorter than a stats
/// computation, and that shorter than a request.
#[test]
fn the_time_limits_start_only_in_order() {
    let parse = |extra: &[&str]| {
        let mut argv = vec![
            "usernames-api",
            "--database-url",
            "postgres://u:p@127.0.0.1:5432/db",
        ];
        argv.extend_from_slice(extra);
        Config::try_parse_from(argv).expect("parse")
    };
    parse(&[])
        .check_limits()
        .expect("the defaults are in order");
    for out_of_order in [
        &["--database-statement-timeout", "30s"][..],
        &["--database-statement-timeout", "40s"],
        &["--stats-deadline", "45s"],
        &["--request-timeout", "30s"],
        &["--request-timeout", "5s"],
    ] {
        let refused = parse(out_of_order)
            .check_limits()
            .expect_err("out of order")
            .to_string();
        assert!(refused.contains("must be shorter than"), "{refused}");
    }
}
