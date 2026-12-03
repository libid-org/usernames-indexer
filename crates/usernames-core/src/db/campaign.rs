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
    Address,
    B256,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_with::{
    DeserializeFromStr,
    SerializeDisplay,
};
use sqlx::{
    postgres::{
        PgArguments,
        PgRow,
    },
    query::QueryAs,
    FromRow,
    PgConnection,
    Postgres,
};

use super::{
    sql,
    stats::Deadline,
    Store,
};
use crate::events::EventKind;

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

/// A token on a chain, as a request names it: `<chain id>:<address>`, the
/// address in any case; it prints in lowercase.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    SerializeDisplay,
    DeserializeFromStr,
)]
pub struct TokenId {
    /// The chain.
    pub chain_id: i64,
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
}

/// Why a token id is refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("a token id is `<chain id>:<address>`, not {0:?}")]
pub struct TokenIdError(String);

impl FromStr for TokenId {
    type Err = TokenIdError;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        let refused = || TokenIdError(id.to_string());
        let (chain_id, token) = id.split_once(':').ok_or_else(refused)?;
        let chain_id = chain_id
            .parse::<u64>()
            .ok()
            .and_then(|chain_id| i64::try_from(chain_id).ok())
            .ok_or_else(refused)?;
        let token = Address::from_str(token).map_err(|_| refused())?;
        Ok(Self { chain_id, token })
    }
}

impl fmt::Display for TokenId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:#x}", self.chain_id, self.token)
    }
}

/// The amount one listed token moved, in token units as Postgres prints a
/// `numeric` sum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenAmount {
    /// The token; EIP-7528 `0xEeee…EEeE` is the chain's own coin.
    pub token: Address,
    /// What it moved.
    pub amount: String,
}

/// Payments one way on one chain.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Payments {
    /// Every payment, whatever its token and amount.
    pub count: i64,
    /// What each token the request listed moved; none where it moved
    /// nothing.
    pub amounts: Vec<TokenAmount>,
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
    /// The distinct wallets it paid, over every chain and token.
    pub sent_counterparties: i64,
    /// The distinct wallets that paid it over every chain and token, each
    /// once it held an identity before paying.
    pub received_counterparties: i64,
}

/// Which way a payment row runs.
#[derive(Clone, Copy)]
enum Way {
    Sent,
    Received,
}

impl Way {
    /// The statement that reads payments this way.
    fn statement(self) -> &'static str {
        match self {
            Self::Sent => sql::CAMPAIGN_SENT,
            Self::Received => sql::CAMPAIGN_RECEIVED,
        }
    }

    /// The chain's payments this way.
    fn payments(self, chain: &mut ChainActivity) -> &mut Payments {
        match self {
            Self::Sent => &mut chain.sent,
            Self::Received => &mut chain.received,
        }
    }

    /// The entry's counterparties this way, over every chain.
    fn counterparties(self, activity: &mut Activity) -> &mut i64 {
        match self {
            Self::Sent => &mut activity.sent_counterparties,
            Self::Received => &mut activity.received_counterparties,
        }
    }
}

/// A wallet an identifier reaches.
#[derive(FromRow)]
struct ReachRow {
    identifier: i32,
    wallet: Address,
}

/// One entry's payments on a chain in a listed token, or in the chain's
/// other tokens with no token; with neither, the distinct wallets on the
/// other side over every chain.
#[derive(FromRow)]
struct PaymentRow {
    entry: i32,
    chain_id: Option<i64>,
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

/// One entry's links or published names on a chain.
#[derive(FromRow)]
struct ActRow {
    entry: i32,
    chain_id: i64,
    kind: String,
    count: i64,
}

/// What a batch found for one entry, its chains keyed by id.
#[derive(Default)]
struct Found {
    chains: BTreeMap<i64, ChainActivity>,
    activity: Activity,
}

/// The entries of a batch and its listed tokens as one statement's arrays,
/// and the activity gathered for each entry.
struct Batch {
    entries: Vec<i32>,
    wallets: Vec<Vec<u8>>,
    period: Period,
    chain_ids: Vec<i64>,
    tokens: Vec<Vec<u8>>,
    found: Vec<Found>,
}

impl Batch {
    fn new(entries: &[Vec<Address>], period: Period, listed: &[TokenId]) -> Self {
        let (numbers, wallets) = (0..)
            .zip(entries)
            .flat_map(|(n, wallets)| {
                wallets.iter().map(move |wallet| (n, wallet.to_vec()))
            })
            .unzip();
        let (chain_ids, tokens) = listed
            .iter()
            .map(|id| (id.chain_id, id.token.to_vec()))
            .unzip();
        Self {
            entries: numbers,
            wallets,
            period,
            chain_ids,
            tokens,
            found: (0..entries.len()).map(|_| Found::default()).collect(),
        }
    }

    /// `statement` over the batch, with the parameters every campaign
    /// activity statement takes first.
    fn query<'q, T>(&'q self, statement: &'q str) -> QueryAs<'q, Postgres, T, PgArguments>
    where
        T: for<'r> FromRow<'r, PgRow>,
    {
        sqlx::query_as(statement)
            .bind(&self.entries)
            .bind(&self.wallets)
            .bind(self.period.from)
            .bind(self.period.to)
    }

    async fn rows<T>(
        &self,
        conn: &mut PgConnection,
        statement: &str,
    ) -> Result<Vec<T>, sqlx::Error>
    where
        T: for<'r> FromRow<'r, PgRow> + Send + Unpin,
    {
        self.query(statement).fetch_all(conn).await
    }

    /// The payment rows `way`, which also take the listed tokens.
    async fn payment_rows(
        &self,
        conn: &mut PgConnection,
        way: Way,
    ) -> Result<Vec<PaymentRow>, sqlx::Error> {
        self.query(way.statement())
            .bind(&self.chain_ids)
            .bind(&self.tokens)
            .fetch_all(conn)
            .await
    }

    /// The chain's activity of `entry`, started when the first row names it.
    fn entry(&mut self, entry: i32) -> Option<&mut Found> {
        self.found.get_mut(usize::try_from(entry).ok()?)
    }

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

    fn payments(&mut self, rows: Vec<PaymentRow>, way: Way) {
        for row in rows {
            let Some(chain_id) = row.chain_id else {
                if let Some(found) = self.entry(row.entry) {
                    *way.counterparties(&mut found.activity) = row.counterparties;
                }
                continue;
            };
            let Some(chain) = self.chain(row.entry, chain_id) else {
                continue;
            };
            let payments = way.payments(chain);
            payments.count += row.count;
            if let Some(token) = row.token {
                payments.amounts.push(TokenAmount {
                    token,
                    amount: row.amount,
                });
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
            let Some(chain) = self.chain(row.entry, row.chain_id) else {
                continue;
            };
            match kind {
                EventKind::IdentityBound => chain.links = row.count,
                EventKind::HandlePublished => chain.published = row.count,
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
                ..found.activity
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
    /// payment between two wallets of one entry not at all, and every token
    /// and amount counted, with the amounts of the `listed` tokens. The
    /// statements read one snapshot and share [`CAMPAIGN_DEADLINE`].
    pub async fn activity(
        &self,
        entries: &[Vec<Address>],
        period: Period,
        listed: &[TokenId],
    ) -> Result<Vec<Activity>, ActivityError> {
        let mut batch = Batch::new(entries, period, listed);
        let deadline = Deadline::after(CAMPAIGN_DEADLINE);
        // One connection for the batch's statements, run in turn: the API's
        // pool is small, and a poll is not worth starving its other reads.
        let mut tx = self.pool.begin_with(sql::STATS_SNAPSHOT).await?;
        let sent = batch
            .payment_rows(deadline.bound(&mut tx).await?, Way::Sent)
            .await?;
        let received = batch
            .payment_rows(deadline.bound(&mut tx).await?, Way::Received)
            .await?;
        let referrals = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_REFERRALS)
            .await?;
        let acts = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_ACTS)
            .await?;
        tx.commit().await?;
        batch.payments(sent, Way::Sent);
        batch.payments(received, Way::Received);
        batch.referrals(referrals);
        batch.acts(acts)?;
        Ok(batch.activity())
    }
}
