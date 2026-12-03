//! The campaign read: the wallets a batch of identifiers reaches now, and
//! what each set of wallets did in a period. A person is a holder wallet,
//! and every act is credited to the one wallet its event names at its block,
//! so a set of wallets counts each act once.

use std::{
    collections::BTreeMap,
    fmt,
    str::FromStr,
    time::Duration,
};

use alloy::primitives::{
    ruint::ParseError,
    Address,
    B256,
    U256,
};
use serde::{
    Deserialize,
    Serialize,
};
use sqlx::{
    postgres::PgRow,
    FromRow,
    PgConnection,
};

use super::{
    sql,
    stats::Deadline,
    ListedAddress,
    ListedAddressError,
    Store,
};
use crate::events::EventKind;

/// A token the campaign counts on one chain, the chain's coin named by
/// `NATIVE_COIN`, and the least payment that counts as one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedToken {
    /// The chain and the token's address there.
    pub token: ListedAddress,
    /// A payment under it adds to amounts, but not to counts or
    /// counterparties: anyone can send dust for gas alone.
    pub minimum: U256,
}

/// How long one batch's statements may take together. The partner's client
/// gives up after 30 s, and a statement it abandoned holds a connection of
/// the pool `/v1` and the ENS gateway read through until the deadline.
pub const CAMPAIGN_DEADLINE: Duration = Duration::from_secs(20);

/// Postgres' code for a statement its `statement_timeout` cancelled.
const QUERY_CANCELED: &str = "57014";

/// Why a batch's activity has no answer.
#[derive(Debug, thiserror::Error)]
pub enum ActivityError {
    /// The batch's statements ran past [`CAMPAIGN_DEADLINE`].
    #[error("the batch ran past its deadline of {CAMPAIGN_DEADLINE:?}")]
    Deadline,
    /// The database failed otherwise.
    #[error(transparent)]
    Database(sqlx::Error),
}

impl From<sqlx::Error> for ActivityError {
    fn from(error: sqlx::Error) -> Self {
        match error.as_database_error().and_then(|e| e.code()) {
            Some(code) if code == QUERY_CANCELED => Self::Deadline,
            _ => Self::Database(error),
        }
    }
}

/// Why a listed token does not parse.
#[derive(Debug, thiserror::Error)]
pub enum ListedTokenError {
    /// No `:` before the minimum.
    #[error("{0:?} is not <chain id>:<address>:<minimum>")]
    Shape(String),
    /// The chain id or the address is not one.
    #[error(transparent)]
    Token(#[from] ListedAddressError),
    /// The minimum is not a decimal amount.
    #[error("minimum {0:?}: {1}")]
    Minimum(String, ParseError),
}

impl FromStr for ListedToken {
    type Err = ListedTokenError;

    /// `<chain id>:<address>:<minimum>`, the minimum in the token's smallest
    /// unit.
    fn from_str(listed: &str) -> Result<Self, ListedTokenError> {
        let (token, minimum) = listed
            .rsplit_once(':')
            .ok_or_else(|| ListedTokenError::Shape(listed.to_string()))?;
        Ok(Self {
            token: token.parse()?,
            minimum: U256::from_str_radix(minimum, 10)
                .map_err(|e| ListedTokenError::Minimum(minimum.to_string(), e))?,
        })
    }
}

impl fmt::Display for ListedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.token, self.minimum)
    }
}

impl ListedToken {
    /// The list as a statement's chain, token and minimum columns.
    fn columns(listed: &[Self]) -> (Vec<i64>, Vec<Vec<u8>>, Vec<String>) {
        let (tokens, minimums): (Vec<ListedAddress>, Vec<String>) = listed
            .iter()
            .map(|listed| (listed.token, listed.minimum.to_string()))
            .unzip();
        let (chains, tokens) = ListedAddress::columns(&tokens);
        (chains, tokens, minimums)
    }
}

/// What one identifier names: a wallet, or the node an X ID, a username or
/// an email hashes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Identifier {
    /// The wallet itself, once any event named it.
    Wallet(Address),
    /// An identity's id node: its holder on each chain.
    IdNode(B256),
    /// A handle's node: its holder on each chain, none once retired.
    HandleNode(B256),
}

impl Identifier {
    /// The name `campaign_reach.sql` reads the key under.
    fn kind(&self) -> &'static str {
        match self {
            Self::Wallet(_) => "wallet",
            Self::IdNode(_) => "id_node",
            Self::HandleNode(_) => "handle_node",
        }
    }

    /// The key's bytes.
    fn key(&self) -> Vec<u8> {
        match self {
            Self::Wallet(wallet) => wallet.to_vec(),
            Self::IdNode(node) | Self::HandleNode(node) => node.to_vec(),
        }
    }
}

/// A period `[from, to)` in unix seconds, compared with each event's block
/// time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Period {
    from: i64,
    to: i64,
}

/// Why a period is refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PeriodError {
    /// It ends where it starts or before.
    #[error("the period [{from}, {to}) is empty")]
    Empty {
        /// Its start.
        from: u64,
        /// Its end.
        to: u64,
    },
    /// It ends past what a block time can be stored as.
    #[error("{0} is past the last second a block time can hold")]
    Late(u64),
}

impl Period {
    /// `[from, to)`, in unix seconds.
    pub fn new(from: u64, to: u64) -> Result<Self, PeriodError> {
        if from >= to {
            return Err(PeriodError::Empty { from, to });
        }
        let to = i64::try_from(to).map_err(|_| PeriodError::Late(to))?;
        let from = i64::try_from(from).map_err(|_| PeriodError::Late(from))?;
        Ok(Self { from, to })
    }
}

/// A count and the amount it moved in one token, in token units as Postgres
/// prints a `numeric` sum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenAmount {
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// The payments or refunds.
    pub count: i64,
    /// What they moved.
    pub amount: String,
}

/// Payments one way on one chain.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Payments {
    /// Per listed token.
    pub tokens: Vec<TokenAmount>,
    /// The distinct wallets on the other side, over every token.
    pub counterparties: i64,
}

/// A count and the amount it moved in the chain's coin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tally {
    /// How many.
    pub count: i64,
    /// What they moved, in the chain's coin.
    pub amount: String,
}

impl Default for Tally {
    fn default() -> Self {
        Self {
            count: 0,
            amount: "0".to_string(),
        }
    }
}

/// What one set of wallets did on one chain in a period.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainActivity {
    /// The chain.
    pub chain_id: i64,
    /// Forwards it sent, and its deposits a claim delivered, at the claim.
    pub sent: Payments,
    /// Forwards paid to it as holder, and what its claims delivered.
    pub received: Payments,
    /// Identities bound on this chain, once per wallet and id node.
    pub links: i64,
    /// Paid referral shares: forwarded to it as the referrer node's holder at
    /// the bind, or held and then claimed by it, at the claim.
    pub referrals: Tally,
    /// Refunds it took back, per token.
    pub refunds: Vec<TokenAmount>,
    /// The bind fees it paid.
    pub bind_fees: Tally,
    /// The names it published on this chain, once per wallet and handle
    /// node.
    pub published: i64,
}

/// What one set of wallets did in a period, by chain; no chain where it did
/// nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// By chain id.
    pub chains: Vec<ChainActivity>,
    /// Identities bound on any chain, once per wallet and id node: one
    /// identity bound on several chains is one link.
    pub links: i64,
    /// Names published on any chain, once per wallet and handle node.
    pub published: i64,
}

/// A wallet an identifier reaches.
#[derive(FromRow)]
struct ReachRow {
    identifier: i32,
    wallet: Address,
}

/// One entry's payments on a chain in a token, or with no token, the
/// distinct wallets on the other side.
#[derive(FromRow)]
struct PaymentRow {
    entry: i32,
    chain_id: i64,
    token: Option<Address>,
    count: i64,
    amount: String,
    counterparties: i64,
}

/// One entry's paid referrals on a chain.
#[derive(FromRow)]
struct ReferralRow {
    entry: i32,
    chain_id: i64,
    count: i64,
    share: String,
}

/// One entry's acts of one kind on a chain, in a token where it moved one;
/// with no chain, its links or published names across chains.
#[derive(FromRow)]
struct ActRow {
    entry: i32,
    chain_id: Option<i64>,
    kind: String,
    token: Option<Address>,
    count: i64,
    amount: String,
}

/// What a batch found for one entry: by chain, and across chains.
#[derive(Default)]
struct Found {
    chains: BTreeMap<i64, ChainActivity>,
    links: i64,
    published: i64,
}

/// The entries of a batch as one statement's arrays, and the activity
/// gathered for each.
struct Batch {
    entries: Vec<i32>,
    wallets: Vec<Vec<u8>>,
    chains: Vec<i64>,
    tokens: Vec<Vec<u8>>,
    minimums: Vec<String>,
    period: Period,
    found: Vec<Found>,
}

impl Batch {
    fn new(entries: &[Vec<Address>], period: Period, tokens: &[ListedToken]) -> Self {
        let (numbers, wallets) = (0..)
            .zip(entries)
            .flat_map(|(n, wallets)| {
                wallets.iter().map(move |wallet| (n, wallet.to_vec()))
            })
            .unzip();
        let (chains, tokens, minimums) = ListedToken::columns(tokens);
        Self {
            entries: numbers,
            wallets,
            chains,
            tokens,
            minimums,
            period,
            found: (0..entries.len()).map(|_| Found::default()).collect(),
        }
    }

    /// `statement` over the batch, with its parameters in the order every
    /// campaign activity statement takes them.
    async fn rows<T>(
        &self,
        conn: &mut PgConnection,
        statement: &str,
    ) -> Result<Vec<T>, sqlx::Error>
    where
        T: for<'r> FromRow<'r, PgRow> + Send + Unpin,
    {
        sqlx::query_as(statement)
            .bind(&self.entries)
            .bind(&self.wallets)
            .bind(self.period.from)
            .bind(self.period.to)
            .bind(&self.chains)
            .bind(&self.tokens)
            .bind(&self.minimums)
            .fetch_all(conn)
            .await
    }

    /// What the batch found for `entry`.
    fn entry(&mut self, entry: i32) -> Option<&mut Found> {
        self.found.get_mut(usize::try_from(entry).ok()?)
    }

    /// The chain's activity of `entry`, started when the first row names it.
    fn chain(&mut self, entry: i32, chain_id: i64) -> Option<&mut ChainActivity> {
        let found = self.entry(entry)?;
        Some(
            found
                .chains
                .entry(chain_id)
                .or_insert_with(|| ChainActivity {
                    chain_id,
                    ..ChainActivity::default()
                }),
        )
    }

    fn payments(
        &mut self,
        rows: Vec<PaymentRow>,
        way: fn(&mut ChainActivity) -> &mut Payments,
    ) {
        for row in rows {
            let Some(chain) = self.chain(row.entry, row.chain_id) else {
                continue;
            };
            let payments = way(chain);
            match row.token {
                Some(token) => payments.tokens.push(TokenAmount {
                    token,
                    count: row.count,
                    amount: row.amount,
                }),
                None => payments.counterparties = row.counterparties,
            }
        }
    }

    fn referrals(&mut self, rows: Vec<ReferralRow>) {
        for row in rows {
            if let Some(chain) = self.chain(row.entry, row.chain_id) {
                chain.referrals = Tally {
                    count: row.count,
                    amount: row.share,
                };
            }
        }
    }

    fn acts(&mut self, rows: Vec<ActRow>) -> Result<(), sqlx::Error> {
        for row in rows {
            let kind = EventKind::from_str(&row.kind)
                .map_err(|e| sqlx::Error::Decode(e.into()))?;
            let Some(chain_id) = row.chain_id else {
                let Some(found) = self.entry(row.entry) else {
                    continue;
                };
                match kind {
                    EventKind::IdentityBound => found.links = row.count,
                    EventKind::HandlePublished => found.published = row.count,
                    _ => {}
                }
                continue;
            };
            let Some(chain) = self.chain(row.entry, chain_id) else {
                continue;
            };
            match (kind, row.token) {
                (EventKind::IdentityBound, _) => chain.links += row.count,
                (EventKind::HandlePublished, _) => chain.published += row.count,
                (EventKind::BindFeePaid, _) => {
                    chain.bind_fees = Tally {
                        count: row.count,
                        amount: row.amount,
                    }
                }
                (EventKind::Refunded, Some(token)) => chain.refunds.push(TokenAmount {
                    token,
                    count: row.count,
                    amount: row.amount,
                }),
                _ => {}
            }
        }
        Ok(())
    }

    fn activity(self) -> Vec<Activity> {
        self.found
            .into_iter()
            .map(|found| Activity {
                chains: found.chains.into_values().collect(),
                links: found.links,
                published: found.published,
            })
            .collect()
    }
}

impl Store {
    /// The wallets each identifier reaches now, in the identifiers' order:
    /// none where it reaches nobody.
    pub async fn reach(
        &self,
        identifiers: &[Identifier],
    ) -> Result<Vec<Vec<Address>>, sqlx::Error> {
        let numbers: Vec<i32> = (0..).take(identifiers.len()).collect();
        let kinds: Vec<&str> = identifiers.iter().map(Identifier::kind).collect();
        let keys: Vec<Vec<u8>> = identifiers.iter().map(Identifier::key).collect();
        let rows: Vec<ReachRow> = sqlx::query_as(sql::CAMPAIGN_REACH)
            .bind(numbers)
            .bind(kinds)
            .bind(keys)
            .fetch_all(&self.pool)
            .await?;
        let mut reached = vec![Vec::new(); identifiers.len()];
        for row in rows {
            if let Some(wallets) = usize::try_from(row.identifier)
                .ok()
                .and_then(|n| reached.get_mut(n))
            {
                wallets.push(row.wallet);
            }
        }
        Ok(reached)
    }

    /// What each entry's wallets did in `period`, in the entries' order:
    /// each act credited to the one wallet its event names at its block, a
    /// payment between two wallets of one entry not at all, amounts in
    /// `tokens` only, and payments under a token's minimum in no count.
    /// The statements read one snapshot and share [`CAMPAIGN_DEADLINE`].
    pub async fn activity(
        &self,
        entries: &[Vec<Address>],
        period: Period,
        tokens: &[ListedToken],
    ) -> Result<Vec<Activity>, ActivityError> {
        let mut batch = Batch::new(entries, period, tokens);
        let deadline = Deadline::after(CAMPAIGN_DEADLINE);
        // One connection for the batch's statements, run in turn: the API's
        // pool is small, and a poll is not worth starving its other reads.
        let mut tx = self.pool.begin_with(sql::STATS_SNAPSHOT).await?;
        let sent = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_SENT)
            .await?;
        let received = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_RECEIVED)
            .await?;
        let referrals = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_REFERRALS)
            .await?;
        let acts = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_ACTS)
            .await?;
        tx.commit().await?;
        batch.payments(sent, |chain| &mut chain.sent);
        batch.payments(received, |chain| &mut chain.received);
        batch.referrals(referrals);
        batch.acts(acts)?;
        Ok(batch.activity())
    }
}
