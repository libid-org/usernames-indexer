//! The campaign read: the wallets a batch of identifiers reached at a
//! period's end, and what each set of wallets did in the period. A person is a holder wallet,
//! and every act is credited to the one wallet its event names at its block,
//! so a set of wallets counts each act once.

use std::{
    collections::BTreeMap,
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
use crate::nodes::{
    KnownPlatform,
    Platform,
};

/// How long one batch's statements may take together. The partner's client
/// gives up after 30 s, and a statement it abandoned holds a connection of
/// the pool `/v1` and the ENS gateway read through until the deadline.
pub const CAMPAIGN_DEADLINE: Duration = Duration::from_secs(20);

/// Postgres' code for a statement its `statement_timeout` cancelled.
pub const QUERY_CANCELED: &str = "57014";

/// Why a batch's reach or activity has no answer.
#[derive(Debug, thiserror::Error)]
pub enum ActivityError {
    /// The batch's statements ran past their budget.
    #[error("the batch ran past its deadline")]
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
    /// The wallet itself, once it acted as holder, sender or claimer.
    Wallet(Address),
    /// An identity's id node: the holder of its last bind on each chain.
    IdNode(B256),
    /// A handle's node: the holder of its last bind on each chain, none once
    /// retired.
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

/// What one set of wallets did in a period, as counts over every chain,
/// token and amount.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// Forwards and deposits it sent, each at its block; a later refund
    /// leaves one counted.
    pub transfers: i64,
    /// The distinct handles it deposited to while nobody held them.
    pub new_people: i64,
    /// The distinct identities whose holder claimed the round of one of
    /// those deposits before the period's end; a renamed account is one.
    pub joined: i64,
    /// Of the joined, those whose claimer sent a payment of its own after
    /// its claim and before the period's end.
    pub active: i64,
    /// Forwards paid to it as holder, and the deposits its claims delivered,
    /// at the claim.
    pub received: i64,
    /// Paid referral shares: forwarded to it as the referrer node's holder at
    /// the bind, or held and then claimed by it, at the claim.
    pub referrals: i64,
    /// Of the binds whose shares `referrals` counts, the distinct accounts
    /// (id nodes) bound per platform: one account bound on two chains is one.
    pub referred_accounts: Accounts,
    /// Identities bound, once per wallet, id node and chain.
    pub links: i64,
    /// The distinct accounts (id nodes) it bound per platform, over every
    /// chain: one account bound on two chains is one, and a renamed one stays
    /// one.
    pub accounts: Accounts,
    /// Names published, once per wallet, handle node and chain.
    pub published: i64,
}

/// A count of distinct accounts for each platform this build knows, zero
/// where there were none; on the wire an object keyed by the platform's
/// short key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Accounts(BTreeMap<KnownPlatform, i64>);

impl Accounts {
    /// The accounts of `platform`.
    pub fn of(&self, platform: KnownPlatform) -> i64 {
        self.0.get(&platform).copied().unwrap_or_default()
    }

    /// Sets the accounts of the platform `id` names; an id this build does
    /// not know has no key in the answer.
    fn set(&mut self, id: B256, accounts: i64) {
        if let Some(platform) = Platform::known_of(id) {
            self.0.insert(platform, accounts);
        }
    }
}

/// Every platform this build knows, at the count given or zero.
impl FromIterator<(KnownPlatform, i64)> for Accounts {
    fn from_iter<I: IntoIterator<Item = (KnownPlatform, i64)>>(counts: I) -> Self {
        let mut every: BTreeMap<_, _> = KnownPlatform::ALL
            .iter()
            .map(|&platform| (platform, 0))
            .collect();
        every.extend(counts);
        Self(every)
    }
}

impl Default for Accounts {
    fn default() -> Self {
        [].into_iter().collect()
    }
}

/// A wallet an identifier reaches.
#[derive(FromRow)]
struct ReachRow {
    identifier: i32,
    wallet: Address,
}

/// One entry's payments.
#[derive(FromRow)]
struct PaidRow {
    entry: i32,
    transfers: i64,
    new_people: i64,
    joined: i64,
    active: i64,
}

/// One entry's count of one statement.
#[derive(FromRow)]
struct CountRow {
    entry: i32,
    count: i64,
}

/// One entry's paid referrals whose bound handle is of one platform, and the
/// accounts their binds bound.
#[derive(FromRow)]
struct ReferralsRow {
    entry: i32,
    platform_id: B256,
    referrals: i64,
    accounts: i64,
}

/// One entry's links, published names and accounts bound on one platform.
#[derive(FromRow)]
struct ActsRow {
    entry: i32,
    platform_id: B256,
    links: i64,
    published: i64,
    accounts: i64,
}

/// The entries of a batch as one statement's arrays, and the activity
/// gathered for each.
struct Batch {
    entries: Vec<i32>,
    wallets: Vec<Vec<u8>>,
    period: Period,
    found: Vec<Activity>,
}

impl Batch {
    fn new(entries: &[Vec<Address>], period: Period) -> Self {
        let (numbers, wallets) = (0..)
            .zip(entries)
            .flat_map(|(n, wallets)| {
                wallets.iter().map(move |wallet| (n, wallet.to_vec()))
            })
            .unzip();
        Self {
            entries: numbers,
            wallets,
            period,
            found: vec![Activity::default(); entries.len()],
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
        self.query(statement).fetch_all(conn).await
    }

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

    /// The activity of `entry`.
    fn entry(&mut self, entry: i32) -> Option<&mut Activity> {
        self.found.get_mut(usize::try_from(entry).ok()?)
    }

    fn paid(&mut self, rows: Vec<PaidRow>) {
        for row in rows {
            if let Some(found) = self.entry(row.entry) {
                found.transfers = row.transfers;
                found.new_people = row.new_people;
                found.joined = row.joined;
                found.active = row.active;
            }
        }
    }

    fn counts(&mut self, rows: Vec<CountRow>, field: fn(&mut Activity) -> &mut i64) {
        for row in rows {
            if let Some(found) = self.entry(row.entry) {
                *field(found) = row.count;
            }
        }
    }

    /// Each entry's referrals summed over its platforms, whose rows count
    /// disjoint referrals.
    fn referrals(&mut self, rows: Vec<ReferralsRow>) {
        for row in rows {
            if let Some(found) = self.entry(row.entry) {
                found.referrals += row.referrals;
                found.referred_accounts.set(row.platform_id, row.accounts);
            }
        }
    }

    /// Each entry's links and names summed over its platforms: an id node
    /// and a handle node each belong to one.
    fn acts(&mut self, rows: Vec<ActsRow>) {
        for row in rows {
            if let Some(found) = self.entry(row.entry) {
                found.links += row.links;
                found.published += row.published;
                found.accounts.set(row.platform_id, row.accounts);
            }
        }
    }
}

impl Store {
    /// The wallets each identifier reached before `period`'s end, in the
    /// identifiers' order: none where it reached nobody. A re-link after the
    /// end changes no answer for the period, except that an identity which,
    /// after the end, re-linked away from a username another account had
    /// taken reaches nobody. The read stops at `deadline`,
    /// which a batch's [`Store::activity`] shares.
    pub async fn reach(
        &self,
        identifiers: &[Identifier],
        period: Period,
        deadline: &Deadline,
    ) -> Result<Vec<Vec<Address>>, ActivityError> {
        let numbers: Vec<i32> = (0..).take(identifiers.len()).collect();
        let kinds: Vec<&str> = identifiers.iter().map(Identifier::kind).collect();
        let keys: Vec<Vec<u8>> = identifiers.iter().map(Identifier::key).collect();
        let mut tx = self.pool.begin_with(sql::STATS_SNAPSHOT).await?;
        let rows: Vec<ReachRow> = sqlx::query_as(sql::CAMPAIGN_REACH)
            .bind(numbers)
            .bind(kinds)
            .bind(keys)
            .bind(period.to)
            .fetch_all(deadline.bound(&mut tx).await?)
            .await?;
        tx.commit().await?;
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
    /// payment, invite or claim between two wallets of one entry not at all,
    /// and every token and amount counted. The statements read one snapshot
    /// and stop at `deadline`, [`CAMPAIGN_DEADLINE`] after the handler
    /// starts the batch's reads, shared with its [`Store::reach`]. Each is
    /// planned for the batch it binds.
    pub async fn activity(
        &self,
        entries: &[Vec<Address>],
        period: Period,
        deadline: &Deadline,
    ) -> Result<Vec<Activity>, ActivityError> {
        let mut batch = Batch::new(entries, period);
        // One connection for the batch's statements, run in turn: the API's
        // pool is small, and a poll is not worth starving its other reads.
        let mut tx = self.pool.begin_with(sql::STATS_SNAPSHOT).await?;
        sqlx::query(sql::CAMPAIGN_CUSTOM_PLANS)
            .execute(&mut *tx)
            .await?;
        let paid = batch
            .rows(deadline.bound(&mut tx).await?, sql::CAMPAIGN_PAID)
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
        batch.paid(paid);
        batch.counts(received, |found| &mut found.received);
        batch.referrals(referrals);
        batch.acts(acts);
        Ok(batch.found)
    }
}
