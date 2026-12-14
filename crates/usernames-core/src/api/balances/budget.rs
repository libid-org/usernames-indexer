//! The paid calls one API process may make: a shared bucket whose refill is
//! the month's cap, and before it a small share per client, so one caller
//! cannot spend the bucket for every visitor.
//!
//! Each bucket is held as the moment it is next full (the generic cell rate
//! algorithm): `burst` calls back to back, then one each `interval`.

use std::{
    collections::HashMap,
    net::{
        IpAddr,
        Ipv4Addr,
    },
    time::{
        Duration,
        Instant,
    },
};

use axum::http::HeaderMap;

/// The header Cloudflare sets to the visitor's address, overwriting any a
/// client wrote. The load balancers admit Cloudflare's ranges only.
const CLIENT_IP: &str = "cf-connecting-ip";

/// How long a month is, for the refill.
const MONTH: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// An hour: a client's share refills per hour.
pub const HOUR: Duration = Duration::from_secs(60 * 60);

/// A token bucket, as the moment it is next full.
#[derive(Debug, Clone, Copy)]
struct Bucket {
    interval: Duration,
    span: Duration,
    full_at: Instant,
}

impl Bucket {
    /// Full at `now`: `burst` calls, then one each `interval`.
    fn new(interval: Duration, burst: u32, now: Instant) -> Self {
        Self {
            interval,
            span: interval.saturating_mul(burst),
            full_at: now,
        }
    }

    /// The bucket after one call at `now`, or `None` when it is empty.
    fn take(&self, now: Instant) -> Option<Self> {
        let full_at = self.full_at.max(now) + self.interval;
        (full_at.saturating_duration_since(now) <= self.span)
            .then_some(Self { full_at, ..*self })
    }

    /// Whether it holds its whole burst again at `now`.
    fn full(&self, now: Instant) -> bool {
        self.full_at <= now
    }
}

/// Whose share a call is charged to: the visitor's address, an IPv6 one by
/// its /48, or one share for every request that names none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Client {
    /// An IPv4 address.
    V4(Ipv4Addr),
    /// An IPv6 address's first 48 bits.
    V6([u16; 3]),
    /// No address named.
    Unnamed,
}

impl Client {
    /// The client Cloudflare names on a request.
    pub fn of(headers: &HeaderMap) -> Self {
        let named = headers
            .get(CLIENT_IP)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<IpAddr>().ok());
        match named {
            Some(IpAddr::V4(ip)) => Self::V4(ip),
            Some(IpAddr::V6(ip)) => match ip.to_ipv4_mapped() {
                Some(ip) => Self::V4(ip),
                None => {
                    let [a, b, c, ..] = ip.segments();
                    Self::V6([a, b, c])
                }
            },
            None => Self::Unnamed,
        }
    }
}

/// The bucket that refused a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spent {
    /// The client's share.
    Client,
    /// The process's shared bucket.
    Shared,
}

impl Spent {
    /// Every bucket.
    pub const ALL: [Self; 2] = [Self::Client, Self::Shared];

    /// The bucket's name, as a metric labels it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Shared => "shared",
        }
    }
}

/// The process's paid calls.
#[derive(Debug)]
pub struct Budget {
    shared: Bucket,
    share_interval: Duration,
    share_burst: u32,
    /// The shares charged within the last hour: a share that is full again
    /// is dropped, so the map holds what the shared bucket allowed in an
    /// hour at most.
    clients: HashMap<Client, Bucket>,
}

impl Budget {
    /// `calls_per_month` refilling a bucket of `burst`, and
    /// `client_calls_per_hour` per client, all full at `now`.
    pub fn new(
        calls_per_month: u32,
        burst: u32,
        client_calls_per_hour: u32,
        now: Instant,
    ) -> Self {
        let share_interval = HOUR / client_calls_per_hour.max(1);
        Self {
            shared: Bucket::new(MONTH / calls_per_month.max(1), burst.max(1), now),
            share_interval,
            share_burst: client_calls_per_hour.max(1),
            clients: HashMap::new(),
        }
    }

    /// An answer's first call at `now`, charged to `client`'s share and the
    /// shared bucket; neither is charged when either is empty.
    pub fn answer(&mut self, client: Client, now: Instant) -> Result<(), Spent> {
        let share =
            self.clients.get(&client).copied().unwrap_or_else(|| {
                Bucket::new(self.share_interval, self.share_burst, now)
            });
        let share = share.take(now).ok_or(Spent::Client)?;
        let shared = self.shared.take(now).ok_or(Spent::Shared)?;
        self.clients.retain(|_, bucket| !bucket.full(now));
        self.clients.insert(client, share);
        self.shared = shared;
        Ok(())
    }

    /// A later page's call at `now`, charged to the shared bucket alone.
    pub fn page(&mut self, now: Instant) -> Result<(), Spent> {
        self.shared = self.shared.take(now).ok_or(Spent::Shared)?;
        Ok(())
    }

    /// How many shares are held.
    #[cfg(feature = "test-helpers")]
    pub fn shares(&self) -> usize {
        self.clients.len()
    }
}
