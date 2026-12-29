//! The indexer's help, and the settings it refuses at parse.

use std::time::Duration;

use clap::{
    error::ErrorKind,
    CommandFactory,
    Parser,
};

use usernames_indexer::Config;

/// clap renders `[env: NAME=value]` in `--help` for every argument bound
/// to a variable, and `.env` is read before parsing, so without
/// `hide_env_values` a secret is one `--help` away from a CI log.
#[test]
fn help_never_prints_a_secret() {
    let command = Config::command();
    for secret in ["database_url", "rpc_url"] {
        let arg = command
            .get_arguments()
            .find(|a| a.get_id() == secret)
            .unwrap_or_else(|| panic!("{secret} is an argument"));
        assert!(
            arg.is_hide_env_values_set(),
            "{secret} shows its value in --help"
        );
    }
}

/// The chain names are parsed by clap into their type, so a platform key
/// or a malformed label stops the process before anything connects.
#[test]
fn chain_names_are_refused_at_parse() {
    let args = |names: &str| {
        Config::try_parse_from([
            "usernames-indexer",
            "--database-url",
            "postgres://localhost/usernames",
            "--rpc-url",
            "http://127.0.0.1:8545",
            "--identity-registry-address",
            "0x0000000000000000000000000000000000000001",
            "--chain-names",
            names,
        ])
    };
    let names: Vec<String> = args("eden,base")
        .expect("two labels")
        .chain_names
        .iter()
        .map(|name| name.as_str().to_string())
        .collect();
    assert_eq!(names, ["eden", "base"]);
    for bad in ["eden,x", "Eden", "eden,"] {
        assert!(args(bad).is_err(), "{bad:?}");
    }
}

/// The configuration of `rpc` and `poll_interval`, as clap reads it.
fn polling(rpc: &str, poll_interval: &str) -> Result<Config, clap::Error> {
    Config::try_parse_from([
        "usernames-indexer",
        "--database-url",
        "postgres://localhost/usernames",
        "--rpc-url",
        rpc,
        "--identity-registry-address",
        "0x0000000000000000000000000000000000000001",
        "--chain-names",
        "eden",
        "--poll-interval",
        poll_interval,
    ])
}

/// A parser's refusal quotes the value it refused, and an endpoint's URL
/// often holds its API key: any RPC URL parses, and the configuration
/// prints none of it.
#[test]
fn an_rpc_url_parses_whatever_it_holds_and_prints_none_of_it() {
    for rpc in [
        "https://u:MARKER-A@node.example/v2/MARKER-B",
        "wss://node.example/v2/MARKER-B",
        "MARKER-C, not a URL",
    ] {
        let config = polling(rpc, "5s").expect(rpc);
        let shown = format!("{config:?}");
        assert!(!shown.contains("MARKER"), "{shown}");
    }
}

/// The store keeps report times in whole seconds, so a sub-second
/// report would expire as it is written.
#[test]
fn a_sub_second_stale_after_is_refused() {
    let config = |stale_after| {
        Config::try_parse_from([
            "usernames-indexer",
            "--database-url",
            "postgres://localhost/usernames",
            "--rpc-url",
            "http://127.0.0.1:8545",
            "--identity-registry-address",
            "0x0000000000000000000000000000000000000001",
            "--chain-names",
            "eden",
            "--poll-interval",
            "100ms",
            "--stale-after",
            stale_after,
        ])
        .expect("parses")
    };
    assert!(config("500ms").report_validity().is_err());
    assert_eq!(
        config("1s").report_validity().ok(),
        Some(Duration::from_secs(1))
    );
}

/// A zero limit would panic splitting the watched set, so it is refused
/// at parse time, by its setting's name, and is 10 when unset.
#[test]
fn a_zero_log_address_limit_is_refused() {
    let config = |limit: Option<&str>| {
        let mut args = vec![
            "usernames-indexer",
            "--database-url",
            "postgres://localhost/usernames",
            "--rpc-url",
            "http://127.0.0.1:8545",
            "--identity-registry-address",
            "0x0000000000000000000000000000000000000001",
            "--chain-names",
            "eden",
        ];
        args.extend(
            limit
                .iter()
                .flat_map(|limit| ["--max-log-addresses", limit]),
        );
        Config::try_parse_from(args)
    };
    let refused = config(Some("0")).expect_err("a zero limit");
    assert_eq!(refused.kind(), ErrorKind::ValueValidation);
    assert!(
        refused.to_string().contains("MAX_LOG_ADDRESSES"),
        "{refused}"
    );
    assert_eq!(
        config(None).expect("the default").max_log_addresses.get(),
        10
    );
}

/// A tag limit under a second would find every tagged block stale.
#[test]
fn a_sub_second_finality_max_age_is_refused() {
    let config = |age| {
        Config::try_parse_from([
            "usernames-indexer",
            "--database-url",
            "postgres://localhost/usernames",
            "--rpc-url",
            "http://127.0.0.1:8545",
            "--identity-registry-address",
            "0x0000000000000000000000000000000000000001",
            "--chain-names",
            "eden",
            "--finality-max-age",
            age,
        ])
        .expect("parses")
    };
    assert!(config("0s").finality_max_age().is_err());
    assert!(config("500ms").finality_max_age().is_err());
    assert_eq!(
        config("1s").finality_max_age().ok(),
        Some(Duration::from_secs(1))
    );
}

/// A zero interval would poll and retry back to back.
#[test]
fn a_zero_poll_interval_is_refused() {
    let config = |interval| polling("http://127.0.0.1:8545", interval).expect("parses");
    assert!(config("0s").poll_interval().is_err());
    assert_eq!(
        config("1s").poll_interval().ok(),
        Some(Duration::from_secs(1))
    );
}

/// A renewal as often as the polls would add a subscription to them and
/// save none. Unset, nothing is subscribed to.
#[test]
fn a_subscription_renewal_within_a_poll_interval_is_refused() {
    let config = |renewal: Option<&str>| {
        let mut config = polling("http://127.0.0.1:8545", "5s").expect("parses");
        config.subscription_renewal = renewal
            .map(|renewal| humantime::parse_duration(renewal).expect("a duration"));
        config
    };
    assert!(config(Some("5s")).subscription_renewal().is_err());
    assert_eq!(
        config(Some("2m")).subscription_renewal().ok(),
        Some(Some(Duration::from_secs(120)))
    );
    assert_eq!(config(None).subscription_renewal().ok(), Some(None));
}
