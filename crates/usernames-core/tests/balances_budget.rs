//! The balances route's budget: the shared bucket's burst and refill, each
//! client's share, and whose share a request is charged to.

use std::{
    net::Ipv4Addr,
    time::{
        Duration,
        Instant,
    },
};

use axum::http::HeaderMap;
use usernames_core::api::balances::budget::{
    Budget,
    Client,
    Spent,
    HOUR,
};

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.insert(*name, value.parse().expect("a header value"));
    }
    headers
}

#[test]
fn the_shared_bucket_serves_its_burst_then_one_each_interval() {
    let now = Instant::now();
    // 43,200 a month is one a minute.
    let mut budget = Budget::new(43_200, 3, 1_000, now);
    for _ in 0..3 {
        assert_eq!(budget.charge(Client::Unnamed, now), Ok(()));
    }
    assert_eq!(budget.charge(Client::Unnamed, now), Err(Spent::Shared));
    let later = now + Duration::from_secs(59);
    assert_eq!(budget.charge(Client::Unnamed, later), Err(Spent::Shared));
    let later = now + Duration::from_secs(60);
    assert_eq!(budget.charge(Client::Unnamed, later), Ok(()));
    assert_eq!(budget.charge(Client::Unnamed, later), Err(Spent::Shared));
}

#[test]
fn a_client_spends_its_share_and_not_another_clients() {
    let now = Instant::now();
    let mut budget = Budget::new(43_200 * 60, 100, 2, now);
    let alice = Client::V4(Ipv4Addr::new(192, 0, 2, 1));
    let bob = Client::V4(Ipv4Addr::new(192, 0, 2, 2));
    assert_eq!(budget.charge(alice, now), Ok(()));
    assert_eq!(budget.charge(alice, now), Ok(()));
    assert_eq!(budget.charge(alice, now), Err(Spent::Client));
    assert_eq!(budget.charge(bob, now), Ok(()));
    // Half an hour refills one of alice's two an hour.
    let later = now + HOUR / 2;
    assert_eq!(budget.charge(alice, later), Ok(()));
    assert_eq!(budget.charge(alice, later), Err(Spent::Client));
}

#[test]
fn a_refused_call_charges_neither_bucket() {
    let now = Instant::now();
    let mut budget = Budget::new(43_200, 1, 1, now);
    let alice = Client::V4(Ipv4Addr::new(192, 0, 2, 1));
    let bob = Client::V4(Ipv4Addr::new(192, 0, 2, 2));
    assert_eq!(budget.charge(alice, now), Ok(()));
    // The shared bucket is empty: bob's share stays whole.
    assert_eq!(budget.charge(bob, now), Err(Spent::Shared));
    let later = now + Duration::from_secs(60);
    assert_eq!(budget.charge(bob, later), Ok(()));
    // alice's share is empty: the shared call refilled since stays.
    let later = later + Duration::from_secs(60);
    assert_eq!(budget.charge(alice, later), Err(Spent::Client));
    let carol = Client::V4(Ipv4Addr::new(192, 0, 2, 3));
    assert_eq!(budget.charge(carol, later), Ok(()));
}

#[test]
fn a_full_share_is_forgotten() {
    let now = Instant::now();
    let mut budget = Budget::new(43_200 * 60, 100, 5, now);
    for host in 1..=3 {
        let client = Client::V4(Ipv4Addr::new(192, 0, 2, host));
        assert_eq!(budget.charge(client, now), Ok(()));
    }
    assert_eq!(budget.shares(), 3);
    // A fifth of an hour refills each share's one call.
    let later = now + HOUR / 5;
    let client = Client::V4(Ipv4Addr::new(192, 0, 2, 9));
    assert_eq!(budget.charge(client, later), Ok(()));
    assert_eq!(budget.shares(), 1);
}

#[test]
fn the_client_is_cloudflares_address_and_never_a_forwarded_one() {
    let one = headers(&[
        ("cf-connecting-ip", "198.51.100.7"),
        ("x-forwarded-for", "203.0.113.1, 198.51.100.7"),
    ]);
    let other = headers(&[
        ("cf-connecting-ip", "198.51.100.7"),
        ("x-forwarded-for", "203.0.113.2, 198.51.100.7"),
    ]);
    assert_eq!(Client::of(&one), Client::V4(Ipv4Addr::new(198, 51, 100, 7)));
    assert_eq!(Client::of(&one), Client::of(&other));
    let unnamed = headers(&[("x-forwarded-for", "203.0.113.1")]);
    let unnamed_other = headers(&[("x-forwarded-for", "203.0.113.2")]);
    assert_eq!(Client::of(&unnamed), Client::Unnamed);
    assert_eq!(Client::of(&unnamed_other), Client::Unnamed);
    assert_eq!(
        Client::of(&headers(&[("cf-connecting-ip", "not an address")])),
        Client::Unnamed
    );
}

#[test]
fn an_ipv6_client_is_its_48_bit_prefix() {
    let one = headers(&[("cf-connecting-ip", "2001:db8:1:aaaa::1")]);
    let same = headers(&[("cf-connecting-ip", "2001:db8:1:bbbb::2")]);
    let other = headers(&[("cf-connecting-ip", "2001:db8:2::1")]);
    assert_eq!(Client::of(&one), Client::of(&same));
    assert_ne!(Client::of(&one), Client::of(&other));
    let mapped = headers(&[("cf-connecting-ip", "::ffff:198.51.100.7")]);
    assert_eq!(
        Client::of(&mapped),
        Client::V4(Ipv4Addr::new(198, 51, 100, 7))
    );
}
