//! Who may call the campaign route: a bearer key checked against its
//! configured SHA-256, and the secret that turns a wallet into an opaque
//! person key.

use std::{
    fmt,
    str::FromStr,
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

/// The fewest bytes a person secret may have: HMAC-SHA256's own block of
/// strength.
const MIN_SECRET_BYTES: usize = 32;

/// The most key hashes a deployment lists: the key in use and the next.
const MAX_KEYS: usize = 2;

/// The SHA-256 of an API key, as configured: 64 hex digits. The key itself
/// never reaches this process's configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// The keys the route answers, and the person secret.
pub struct Access {
    keys: Vec<KeyHash>,
    person: PersonSecret,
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
        Ok(Self { keys, person })
    }

    /// Whether the request's bearer key hashes to a listed hash. Every
    /// listed hash is compared, in constant time, so the answer's timing
    /// names neither.
    pub(crate) fn admits(&self, headers: &HeaderMap) -> bool {
        KeyHash::presented(headers).is_some_and(|presented| {
            let listed = self
                .keys
                .iter()
                .fold(subtle::Choice::from(0), |found, key| {
                    found | key.0.as_slice().ct_eq(presented.0.as_slice())
                });
            bool::from(listed)
        })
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
