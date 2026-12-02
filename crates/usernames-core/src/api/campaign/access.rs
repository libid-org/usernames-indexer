//! Who may call the campaign route, and how often: a bearer key checked
//! against its configured SHA-256, a token bucket per key, and the secret
//! that turns a wallet into an opaque person key.

use std::{
    collections::HashMap,
    fmt,
    str::FromStr,
    sync::Mutex,
    time::Duration,
};

use alloy::primitives::{
    Address,
    B256,
};
use axum::http::{
    header::AUTHORIZATION,
    HeaderMap,
};
use hmac::{
    Hmac,
    Mac,
};
use sha2::{
    Digest,
    Sha256,
};
use subtle::ConstantTimeEq;
use tokio::time::Instant;

/// The fewest bytes a person secret may have: HMAC-SHA256's own block of
/// strength.
const MIN_SECRET_BYTES: usize = 32;

/// The most key hashes a deployment lists: the key in use and the next.
const MAX_KEYS: usize = 2;

/// Requests a key may make per minute, and its burst: fifty batches of a
/// thousand per hourly poll fit with room for retries.
const REQUESTS_PER_MINUTE: u32 = 120;

/// The SHA-256 of an API key, as configured: 64 hex digits. The key itself
/// never reaches this process's configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyHash(B256);

impl FromStr for KeyHash {
    type Err = AccessError;

    fn from_str(hex: &str) -> Result<Self, AccessError> {
        hex.parse().map(Self).map_err(|_| AccessError::KeyHash)
    }
}

impl KeyHash {
    /// The hash of the key an `Authorization: Bearer <key>` header
    /// presents; none without one.
    fn presented(headers: &HeaderMap) -> Option<Self> {
        let value = headers.get(AUTHORIZATION)?.as_bytes();
        let (scheme, key) = value.split_at_checked(7)?;
        (scheme.eq_ignore_ascii_case(b"bearer ") && !key.is_empty())
            .then(|| Self(B256::from(<[u8; 32]>::from(Sha256::digest(key)))))
    }
}

/// The secret person keys are an HMAC under, held as the keyed HMAC and
/// its length. Never printed: its length is checked by [`Access::new`],
/// not while parsing, since a parser's error quotes the value it refused.
#[derive(Clone)]
pub struct PersonSecret {
    mac: Hmac<Sha256>,
    bytes: usize,
}

impl FromStr for PersonSecret {
    type Err = AccessError;

    fn from_str(secret: &str) -> Result<Self, AccessError> {
        // HMAC takes a key of any length; the error is never reached.
        let mac = Hmac::new_from_slice(secret.as_bytes())
            .map_err(|_| AccessError::ShortSecret)?;
        Ok(Self {
            mac,
            bytes: secret.len(),
        })
    }
}

impl fmt::Debug for PersonSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PersonSecret(..)")
    }
}

impl PersonSecret {
    /// `HMAC-SHA256(secret, wallet)`: the same wallet gives the same key
    /// for as long as the secret lives, and nothing gives the wallet back.
    fn person_key(&self, wallet: Address) -> B256 {
        let mac = self.mac.clone().chain_update(wallet.as_slice());
        B256::from(<[u8; 32]>::from(mac.finalize().into_bytes()))
    }
}

/// A campaign configuration the route refuses to start with.
#[derive(Debug, thiserror::Error)]
pub enum AccessError {
    /// A key hash that is not 64 hex digits.
    #[error("a campaign key hash is the key's SHA-256 as 64 hex digits")]
    KeyHash,
    /// No key hash, or more than the key in use and the next.
    #[error("list one or two campaign key hashes")]
    KeyCount,
    /// A person secret too short to key an HMAC.
    #[error("the campaign person secret needs at least {MIN_SECRET_BYTES} bytes")]
    ShortSecret,
}

/// Why a request does not reach the route.
pub(crate) enum Refusal {
    /// No key, or one no listed hash matches.
    Unauthorized,
    /// The key spent its budget; it may call again after this long.
    Limited(Duration),
}

/// The keys the route answers, each key's budget, and the person secret.
pub struct Access {
    keys: Vec<KeyHash>,
    person: PersonSecret,
    buckets: Mutex<HashMap<KeyHash, Bucket>>,
}

impl Access {
    /// Access for one or two key hashes and a secret of at least
    /// [`MIN_SECRET_BYTES`].
    pub fn new(keys: Vec<KeyHash>, person: PersonSecret) -> Result<Self, AccessError> {
        if keys.is_empty() || keys.len() > MAX_KEYS {
            return Err(AccessError::KeyCount);
        }
        if person.bytes < MIN_SECRET_BYTES {
            return Err(AccessError::ShortSecret);
        }
        Ok(Self {
            keys,
            person,
            buckets: Mutex::default(),
        })
    }

    /// Let a request through when its bearer key hashes to a listed hash
    /// and that key has budget left. Every listed hash is compared, in
    /// constant time, so the answer's timing names neither.
    pub(crate) fn admit(&self, headers: &HeaderMap) -> Result<(), Refusal> {
        let presented = KeyHash::presented(headers).ok_or(Refusal::Unauthorized)?;
        let listed = self
            .keys
            .iter()
            .fold(subtle::Choice::from(0), |found, key| {
                found | key.0.as_slice().ct_eq(presented.0.as_slice())
            });
        if !bool::from(listed) {
            return Err(Refusal::Unauthorized);
        }
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let taken = buckets.entry(presented).or_insert_with(Bucket::full).take();
        drop(buckets);
        taken.map_err(Refusal::Limited)
    }

    /// The sorted person key of each wallet.
    pub(crate) fn person_keys(&self, wallets: &[Address]) -> Vec<B256> {
        let mut keys: Vec<B256> =
            wallets.iter().map(|&w| self.person.person_key(w)).collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

impl fmt::Debug for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Access")
            .field("keys", &self.keys.len())
            .finish_non_exhaustive()
    }
}

/// One key's budget: up to a minute's requests, refilled evenly.
struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn full() -> Self {
        Self {
            tokens: f64::from(REQUESTS_PER_MINUTE),
            at: Instant::now(),
        }
    }

    /// Spend one request, or say how long until one is free.
    fn take(&mut self) -> Result<(), Duration> {
        let per_second = f64::from(REQUESTS_PER_MINUTE) / 60.0;
        let now = Instant::now();
        let refilled =
            self.tokens + now.duration_since(self.at).as_secs_f64() * per_second;
        self.tokens = refilled.min(f64::from(REQUESTS_PER_MINUTE));
        self.at = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            return Ok(());
        }
        Err(Duration::from_secs_f64((1.0 - self.tokens) / per_second))
    }
}
