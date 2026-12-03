//! Who may call the campaign route: a bearer key checked against each
//! partner's configured SHA-256, and the secret that turns a wallet into an
//! opaque person key.

use std::{
    collections::HashSet,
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
use subtle::{
    Choice,
    ConditionallySelectable,
    ConstantTimeEq,
};

/// The fewest bytes a person secret may have: HMAC-SHA256's own block of
/// strength.
const MIN_SECRET_BYTES: usize = 32;

/// The SHA-256 of an API key: 64 hex digits. The key itself never reaches
/// this process's configuration.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct KeyHash(B256);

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

/// One partner's key, as configured: `<partner>:<hex SHA-256>`. The name
/// is what the route's log lines carry for its requests; the hash is never
/// printed.
#[derive(Clone, PartialEq, Eq)]
pub struct PartnerKey {
    partner: String,
    hash: KeyHash,
}

impl FromStr for PartnerKey {
    type Err = AccessError;

    fn from_str(entry: &str) -> Result<Self, AccessError> {
        let (partner, hex) = entry.split_once(':').ok_or(AccessError::PartnerKey)?;
        let named = !partner.is_empty()
            && partner
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        let hash = hex.parse().map_err(|_| AccessError::PartnerKey)?;
        named
            .then(|| Self {
                partner: partner.to_owned(),
                hash: KeyHash(hash),
            })
            .ok_or(AccessError::PartnerKey)
    }
}

impl fmt::Debug for PartnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PartnerKey").field(&self.partner).finish()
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
    /// An entry that is not a name and the key's SHA-256.
    #[error(
        "a campaign partner key is `<partner>:<the key's SHA-256 as 64 hex digits>`, \
         the partner named by letters, digits, `-` and `_`"
    )]
    PartnerKey,
    /// No partner key.
    #[error("list at least one campaign partner key")]
    NoKey,
    /// A partner, or a key hash, listed twice.
    #[error("each campaign partner and each key hash is listed once")]
    Duplicate,
    /// A person secret too short to key an HMAC.
    #[error("the campaign person secret needs at least {MIN_SECRET_BYTES} bytes")]
    ShortSecret,
}

/// The partners' keys the route answers, and the person secret.
pub struct Access {
    keys: Vec<PartnerKey>,
    person: PersonSecret,
}

impl Access {
    /// Access for partners each named and hashed once, and a secret of at
    /// least [`MIN_SECRET_BYTES`].
    pub fn new(keys: Vec<PartnerKey>, person: PersonSecret) -> Result<Self, AccessError> {
        if keys.is_empty() {
            return Err(AccessError::NoKey);
        }
        let mut partners = HashSet::new();
        let mut hashes = HashSet::new();
        if !keys
            .iter()
            .all(|key| partners.insert(&key.partner) && hashes.insert(key.hash))
        {
            return Err(AccessError::Duplicate);
        }
        if person.bytes < MIN_SECRET_BYTES {
            return Err(AccessError::ShortSecret);
        }
        Ok(Self { keys, person })
    }

    /// The partner whose key the request's bearer key is. Every listed hash
    /// is compared, in constant time, so the answer's timing tells nothing
    /// of any hash.
    pub(crate) fn admit(&self, headers: &HeaderMap) -> Option<&str> {
        let presented = KeyHash::presented(headers)?;
        let (found, at) = (0u32..).zip(&self.keys).fold(
            (Choice::from(0), 0u32),
            |(found, at), (index, key)| {
                let same = key.hash.0.as_slice().ct_eq(presented.0.as_slice());
                (found | same, u32::conditional_select(&at, &index, same))
            },
        );
        let key = self.keys.get(usize::try_from(at).ok()?)?;
        bool::from(found).then_some(key.partner.as_str())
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
        let partners: Vec<&str> =
            self.keys.iter().map(|key| key.partner.as_str()).collect();
        f.debug_struct("Access")
            .field("partners", &partners)
            .finish_non_exhaustive()
    }
}
