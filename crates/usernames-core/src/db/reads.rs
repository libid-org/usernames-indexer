//! Resolution and search over the chains the store holds, or the one the
//! caller names, each row saying which chain it came from; and the ENS
//! gateway's answer on one chain.

use std::{
    fmt,
    str::FromStr,
};

use alloy::primitives::{
    Address,
    B256,
};
use sqlx::QueryBuilder;

use super::{
    sql,
    ChainState,
    ChainStore,
    IndexPosition,
    Statement,
    Store,
};

/// What the ENS gateway answers from: where the index stands, and who holds
/// the node asked about, read together.
#[derive(Clone, Copy, Debug)]
pub struct EnsAnswer {
    /// Where the index stands; `None` before an indexer prepared the chain.
    pub position: Option<IndexPosition>,
    /// Who holds the node; `None` when nobody does.
    pub holder: Option<Address>,
}

/// The chain's row and the holder, as `ens_answer.sql` reads them.
#[derive(sqlx::FromRow)]
struct EnsRow {
    #[sqlx(flatten)]
    state: ChainState,
    owner: Option<Address>,
}

/// One `names.handles` row and its disclosed text: everything `resolveHandle`
/// answers from.
#[derive(sqlx::FromRow)]
pub struct HandleRow {
    /// The chain the handle is bound on.
    pub chain_id: i64,
    /// The platform the handle lives on.
    pub platform_id: B256,
    /// The holder, or `None` after retirement — the contract's `address(0)`.
    pub owner: Option<Address>,
    /// The proof-freshness watermark, kept even through retirement.
    pub observed_at: i64,
    /// The ceremony version that proved the last binding at this node. Kept
    /// through retirement: the contract never stored it, so the index does.
    pub ceremony_version: i64,
    /// The account id node this handle points back at (`idNodeByHandle`).
    pub id_node: B256,
    /// The handle's text, once the chain disclosed it.
    pub handle: Option<String>,
    /// The block of the last bind or retirement at this node, a re-proof by
    /// the same holder included; `None` on a row a 0.17 writer added that its
    /// chain's indexer has not filled yet, which is never final; an earlier
    /// block on one a 0.17 writer rebound or retired, until then.
    pub block: Option<i64>,
    /// Whether the chain has indexed through its `final_block` and `block` is
    /// at or below it.
    pub is_final: bool,
}

/// Which bindings a handle read answers from: each chain's newest, or only
/// those of chains indexed through their `final_block` and at or below it,
/// which no reorg undoes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum View {
    /// Each chain's binding as the index holds it now.
    #[default]
    Latest,
    /// Each chain's binding only when the chain has indexed through its
    /// `final_block` and the binding's block is at or below it; a chain whose
    /// newest binding is above it, whose index has not reached it, or with
    /// no final block yet, answers nothing.
    Final,
}

impl View {
    /// The rows this view answers from, and the chains it leaves out, both in
    /// chain order: those whose newest write at the node is not final yet,
    /// and the `lagging` chains, whose index has not reached their final
    /// block, row or no row.
    pub fn split(
        self,
        rows: Vec<HandleRow>,
        lagging: Vec<i64>,
    ) -> (Vec<HandleRow>, Vec<i64>) {
        match self {
            Self::Latest => (rows, Vec::new()),
            Self::Final => {
                let (answered, unfinal): (Vec<_>, Vec<_>) =
                    rows.into_iter().partition(|row| row.is_final);
                let mut withheld: Vec<i64> = unfinal
                    .iter()
                    .map(|row| row.chain_id)
                    .chain(lagging)
                    .collect();
                withheld.sort_unstable();
                withheld.dedup();
                (answered, withheld)
            }
        }
    }
}

/// A `view` that is neither `latest` nor `final`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not a view: latest or final")]
pub struct UnknownView(pub String);

impl FromStr for View {
    type Err = UnknownView;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "latest" => Ok(Self::Latest),
            "final" => Ok(Self::Final),
            _ => Err(UnknownView(raw.to_string())),
        }
    }
}

impl fmt::Display for View {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Latest => "latest",
            Self::Final => "final",
        })
    }
}

/// One `names.ids` row joined with the handle node it points at and the
/// holder's name: everything `resolveId` and the reverse display answer
/// from.
#[derive(sqlx::FromRow)]
pub struct IdentityRow {
    /// The chain the account is bound on.
    pub chain_id: i64,
    /// The platform the account lives on.
    pub platform_id: B256,
    /// The storage key the chain filed this account under.
    pub id_node: B256,
    /// The holder that proved the account.
    pub owner: Address,
    /// The proof-freshness watermark.
    pub observed_at: i64,
    /// The ceremony version that proved the binding.
    pub ceremony_version: i64,
    /// The handle node this account last proved (`handleNodeById`).
    pub handle_node: B256,
    /// That handle's text, once the chain disclosed it.
    pub handle: Option<String>,
    /// The holder the handle node currently resolves to.
    pub handle_owner: Option<Address>,
    /// The id node the handle currently points back at.
    pub handle_id_node: Option<B256>,
    /// Whether the owner's name is this handle, on this platform.
    pub published: bool,
}

impl IdentityRow {
    /// The `handleNodeById`/`idNodeByHandle` round trip, written once: the
    /// handle is presentable only while the node still points back at this
    /// id and still resolves to this wallet. Otherwise the account renamed
    /// or was overtaken, and showing the stale handle would mis-route a
    /// payment.
    pub fn handle_still_owned(&self) -> bool {
        self.handle_owner == Some(self.owner) && self.handle_id_node == Some(self.id_node)
    }

    /// The handle's text to present: disclosed, and still this account's.
    pub fn presentable_handle(&self) -> Option<&str> {
        if self.handle_still_owned() {
            self.handle.as_deref()
        } else {
            None
        }
    }

    /// Whether this is the wallet's name — only while the handle is still
    /// the account's, as `primaryHandleOf` answers.
    pub fn displayed(&self) -> bool {
        self.published && self.handle_still_owned()
    }
}

/// What the store knows of a handle node: the platform a bind, disclosure,
/// publish or retire named, and the text a disclosure carried.
#[derive(sqlx::FromRow)]
pub struct HandleNodeRow {
    /// The platform the node is a handle on.
    pub platform_id: B256,
    /// Its text, once the chain disclosed it.
    pub handle: Option<String>,
}

impl Store {
    /// The chain a name belongs to, if any chain's indexer declared it.
    pub async fn chain_named(&self, name: &str) -> Result<Option<i64>, sqlx::Error> {
        sqlx::query_scalar(sql::CHAIN_NAMED)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
    }

    /// Whether an indexer has committed a first window — on the chain named,
    /// or on any chain when none is. Before that there is nothing to answer
    /// from, and a 404 would claim more than the store knows.
    pub async fn synced(&self, chain: Option<i64>) -> Result<bool, sqlx::Error> {
        let mut statement = QueryBuilder::new(sql::SYNCED);
        statement.scoped("chain_id", chain);
        statement.push(" LIMIT 1");
        let found: Option<bool> = statement
            .build_query_scalar()
            .fetch_optional(&self.pool)
            .await?;
        Ok(found.is_some())
    }

    /// The rows `resolveHandle` answers in `view`, and the chains it
    /// withholds, both in chain order.
    pub async fn resolve_handle_in(
        &self,
        view: View,
        chain: Option<i64>,
        handle_node: B256,
    ) -> Result<(Vec<HandleRow>, Vec<i64>), sqlx::Error> {
        let (rows, lagging) = match view {
            View::Latest => (self.resolve_handle(chain, handle_node).await?, Vec::new()),
            View::Final => {
                // One snapshot for both: a fold committed between two reads
                // could add a bind and move the cursor past it, and the chain
                // would be in neither list.
                let mut snapshot = self.pool.begin_with(sql::STATS_SNAPSHOT).await?;
                let rows = Scope(chain)
                    .handle_lookup("", handle_node)
                    .build_query_as()
                    .fetch_all(&mut *snapshot)
                    .await?;
                let lagging = Scope(chain)
                    .lagging()
                    .build_query_scalar()
                    .fetch_all(&mut *snapshot)
                    .await?;
                snapshot.commit().await?;
                (rows, lagging)
            }
        };
        Ok(view.split(rows, lagging))
    }

    /// The rows `resolveHandle` answers from, one per chain the handle node
    /// is bound on.
    pub async fn resolve_handle(
        &self,
        chain: Option<i64>,
        handle_node: B256,
    ) -> Result<Vec<HandleRow>, sqlx::Error> {
        Scope(chain)
            .handle_lookup("", handle_node)
            .build_query_as()
            .fetch_all(&self.pool)
            .await
    }

    /// The rows `resolveId` answers from, one per chain the id node is bound
    /// on.
    pub async fn resolve_id(
        &self,
        chain: Option<i64>,
        id_node: B256,
    ) -> Result<Vec<IdentityRow>, sqlx::Error> {
        Scope(chain)
            .id_lookup("", id_node)
            .build_query_as()
            .fetch_all(&self.pool)
            .await
    }

    /// Every identity a wallet proved, chain by chain and platform by
    /// platform, each saying whether its handle is the wallet's name
    /// (`primaryHandleOf`).
    pub async fn identities_of(
        &self,
        chain: Option<i64>,
        owner: Address,
    ) -> Result<Vec<IdentityRow>, sqlx::Error> {
        Scope(chain)
            .identities_lookup("", owner)
            .build_query_as()
            .fetch_all(&self.pool)
            .await
    }

    /// What the chains in scope know of `handle_node`: its platform, and its
    /// text where any of them disclosed it.
    pub async fn handle_node(
        &self,
        handle_node: B256,
        chain: Option<i64>,
    ) -> Result<Option<HandleNodeRow>, sqlx::Error> {
        Scope(chain)
            .handle_node_lookup("", handle_node)
            .build_query_as()
            .fetch_optional(&self.pool)
            .await
    }
}

impl ChainStore {
    /// What the ENS gateway answers for a handle node on this chain: where
    /// the index stands and who holds the node, from one snapshot, so a
    /// replay clearing the chain between the two cannot be signed for.
    /// `ens_answer.sql` says which bindings it answers for.
    pub async fn ens_answer(&self, handle_node: B256) -> Result<EnsAnswer, sqlx::Error> {
        let row: Option<EnsRow> = sqlx::query_as(sql::ENS_ANSWER)
            .bind(self.chain_id)
            .bind(handle_node)
            .fetch_optional(&self.pool)
            .await?;
        Ok(match row {
            Some(row) => EnsAnswer {
                position: Some(row.state.position()),
                holder: row.owner,
            },
            None => EnsAnswer {
                position: None,
                holder: None,
            },
        })
    }
}

/// A lookup narrowed, or not, to one chain.
pub(crate) trait Scoped {
    /// `AND column = chain`, when a chain is named.
    fn scoped(&mut self, column: &'static str, chain: Option<i64>);

    /// Rows a holder lookup answers: the chain named, or with none every
    /// chain but those stopped for a replay, whose rows hold a replaced fork.
    fn served(&mut self, column: &'static str, chain: Option<i64>);
}

impl Scoped for Statement {
    fn scoped(&mut self, column: &'static str, chain: Option<i64>) {
        if let Some(chain) = chain {
            self.push(" AND ").push(column).push(" = ").push_bind(chain);
        }
    }

    fn served(&mut self, column: &'static str, chain: Option<i64>) {
        match chain {
            Some(_) => self.scoped(column, chain),
            None => {
                self.push(sql::SERVING_CHAINS.replace("{column}", column));
            }
        }
    }
}

/// The text any chain disclosed for a handle node, read from the lowest chain
/// id that disclosed it and joined laterally as `alias.handle`: the [`sql::HANDLE_TEXT`] fragment, written
/// for one read's node column.
pub struct HandleText {
    /// The column holding the node.
    pub(crate) node: &'static str,
    /// The name the read gives the join.
    pub(crate) alias: &'static str,
}

impl fmt::Display for HandleText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            &sql::HANDLE_TEXT
                .replace("{node}", self.node)
                .replace("{alias}", self.alias),
        )
    }
}

/// The chains a read covers: the one named, or every chain the store holds.
#[derive(Clone, Copy, Debug)]
pub struct Scope(pub Option<i64>);

impl Scope {
    /// `resolveHandle`'s rows, behind `prefix`.
    pub fn handle_lookup(self, prefix: &str, handle_node: B256) -> Statement {
        let mut statement = QueryBuilder::new(format!(
            "{prefix}{} WHERE h.handle_node = ",
            sql::HANDLE_PROJECTION
        ));
        statement.push_bind(handle_node);
        statement.served("h.chain_id", self.0);
        statement.push(" ORDER BY h.chain_id");
        statement
    }

    /// The chains whose index has not reached their final block.
    pub fn lagging(self) -> Statement {
        let mut statement = QueryBuilder::new(sql::LAGGING_CHAINS);
        statement.scoped("c.chain_id", self.0);
        statement.push(" ORDER BY c.chain_id");
        statement
    }

    /// What the store knows of a handle node, behind `prefix`: the row with
    /// text first, since a node's text is one string on every chain.
    pub fn handle_node_lookup(self, prefix: &str, handle_node: B256) -> Statement {
        let mut statement = QueryBuilder::new(format!(
            "{prefix}{} WHERE v.handle_node = ",
            sql::HANDLE_NODE_PROJECTION
        ));
        statement.push_bind(handle_node);
        statement.served("v.chain_id", self.0);
        statement.push(" ORDER BY (v.handle IS NULL), v.chain_id LIMIT 1");
        statement
    }

    /// `resolveId`'s rows, behind `prefix`.
    pub fn id_lookup(self, prefix: &str, id_node: B256) -> Statement {
        let mut statement = QueryBuilder::new(format!(
            "{prefix}{} WHERE i.id_node = ",
            sql::IDENTITY_PROJECTION
        ));
        statement.push_bind(id_node);
        statement.served("i.chain_id", self.0);
        statement.push(" ORDER BY i.chain_id");
        statement
    }

    /// The identities `owner` proved, behind `prefix`.
    pub fn identities_lookup(self, prefix: &str, owner: Address) -> Statement {
        let mut statement = QueryBuilder::new(format!(
            "{prefix}{} WHERE i.owner = ",
            sql::IDENTITY_PROJECTION
        ));
        statement.push_bind(owner);
        statement.served("i.chain_id", self.0);
        statement.push(" ORDER BY i.chain_id, i.platform_id, i.id_node");
        statement
    }
}
