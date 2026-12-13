//! Search over live, disclosed handles: by text, by holder, or both, ranked
//! in groups and paged by offset or by cursor.
//!
//! A text search ranks exact matches first, then prefix matches, then
//! substring matches, each shortest first, then fuzzy matches by trigram
//! similarity. Each group is its own branch of one `UNION ALL`, read in rank
//! order and cut by one `LIMIT`, so a page that fills from the earlier groups
//! never reads the later ones. Within the exact and prefix groups a page
//! seeks one length at a time, so a cursor resumes in constant time at any
//! depth, and an offset skips index entries without reading the table.

use std::{
    fmt,
    str::FromStr,
};

use alloy::{
    hex,
    primitives::{
        Address,
        B256,
    },
};
use sqlx::QueryBuilder;

use super::{
    page::{
        Cursor,
        CursorText,
        InvalidCursor,
        Page,
        Rows,
    },
    reads::Scoped,
    sql,
    Statement,
    Store,
};

/// One search hit: a live, disclosed handle, its owner, and the id node it
/// pairs with.
#[derive(sqlx::FromRow)]
pub struct SearchRow {
    /// The group the hit ranks in.
    #[sqlx(rename = "grp")]
    pub group: SearchGroup,
    /// The chain the handle is bound on.
    pub chain_id: i64,
    /// The platform the handle lives on.
    pub platform_id: B256,
    /// The storage key the chain filed the handle under.
    pub handle_node: B256,
    /// The account id node behind it (`idNodeByHandle`).
    pub id_node: B256,
    /// The handle's text.
    pub handle: String,
    /// The holder it resolves to (retired handles never match).
    pub owner: Address,
    /// Whether this handle is the owner's name.
    pub published: bool,
}

/// The group a hit ranks in, in rank order. A text search lists the first
/// four; a search by holder alone lists [`SearchGroup::Held`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, sqlx::Type)]
#[repr(i16)]
pub enum SearchGroup {
    /// The handle is the text: by chain, then node.
    Exact = 0,
    /// The handle starts with the text: shortest first, then by handle,
    /// chain and node.
    Prefix = 1,
    /// The handle holds the text elsewhere: shortest first, then by handle,
    /// chain and node.
    Substring = 2,
    /// The handle is close to the text: most similar first, then by handle,
    /// chain and node.
    Fuzzy = 3,
    /// A holder's handle, with no text asked: by handle, chain and node.
    Held = 4,
}

impl SearchGroup {
    /// Its name in a cursor.
    fn key(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Prefix => "prefix",
            Self::Substring => "substring",
            Self::Fuzzy => "fuzzy",
            Self::Held => "held",
        }
    }
}

impl FromStr for SearchGroup {
    type Err = InvalidCursor;

    fn from_str(raw: &str) -> Result<Self, InvalidCursor> {
        [
            Self::Exact,
            Self::Prefix,
            Self::Substring,
            Self::Fuzzy,
            Self::Held,
        ]
        .into_iter()
        .find(|group| group.key() == raw)
        .ok_or(InvalidCursor)
    }
}

impl fmt::Display for SearchGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.key())
    }
}

/// Where a search page ends: the last hit it served. Its text is
/// `group-handleHex-chainId-handleNode`, which a client passes back without
/// reading; the handle is hex because a handle may hold `-`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchCursor {
    /// The hit's group.
    pub group: SearchGroup,
    /// The hit's handle.
    pub handle: String,
    /// The hit's chain.
    pub chain_id: i64,
    /// The hit's node.
    pub handle_node: B256,
}

impl SearchCursor {
    /// Whether a search of this shape hands out this cursor: a text search
    /// ranks in the text groups, a search by holder alone in
    /// [`SearchGroup::Held`].
    pub fn fits(&self, text: bool) -> bool {
        (self.group == SearchGroup::Held) != text
    }
}

impl FromStr for SearchCursor {
    type Err = InvalidCursor;

    fn from_str(raw: &str) -> Result<Self, InvalidCursor> {
        let mut parts = CursorText::of(raw);
        let group = parts.next()?;
        let handle: String = parts.next()?;
        // No stored handle holds a NUL, and Postgres refuses one in TEXT.
        let handle = hex::decode(handle)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .filter(|handle| !handle.contains('\0'))
            .ok_or(InvalidCursor)?;
        let cursor = Self {
            group,
            handle,
            chain_id: parts.next()?,
            handle_node: parts.next()?,
        };
        parts.end(cursor)
    }
}

impl fmt::Display for SearchCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{}-{}-{}",
            self.group,
            hex::encode(&self.handle),
            self.chain_id,
            self.handle_node
        )
    }
}

impl Cursor<SearchRow> for SearchCursor {
    fn after(row: &SearchRow) -> Option<Self> {
        Some(Self {
            group: row.group,
            handle: row.handle.clone(),
            chain_id: row.chain_id,
            handle_node: row.handle_node,
        })
    }
}

/// A search: live, disclosed handles in the chains in scope, narrowed by
/// whatever the caller named, past a cursor or an offset.
#[derive(Clone, Debug)]
pub struct Search<'a> {
    /// The chains searched, the cursor resumed from, and the page size.
    pub page: Page<SearchCursor>,
    /// The platform searched, or every platform.
    pub platform_id: Option<B256>,
    /// The holder whose handles are listed, or anyone's.
    pub owner: Option<Address>,
    /// Folded partial text: hits rank exact first, then prefix, then
    /// substring, then trigram similarity.
    pub folded_query: Option<&'a str>,
    /// How many hits to skip past the cursor, or from the top.
    pub offset: i64,
}

impl Search<'_> {
    /// The search's statement behind `prefix`: its groups, from the cursor's
    /// on, cut to the page.
    pub fn lookup(&self, prefix: &str) -> Statement {
        let mut statement = QueryBuilder::new(format!("{prefix}{}", sql::SEARCH_PAGE));
        let from = self.page.before.as_ref();
        statement.push("SELECT * FROM (");
        let mut branches = Branches::new(self);
        match self.folded_query {
            Some(query) => {
                let text = Text::of(query);
                let from_group = from.map_or(SearchGroup::Exact, |cursor| cursor.group);
                if from_group <= SearchGroup::Exact {
                    branches.exact(&mut statement, &text, from);
                }
                if from_group <= SearchGroup::Prefix {
                    branches.prefix(&mut statement, &text, from);
                }
                if from_group <= SearchGroup::Substring {
                    branches.substring(&mut statement, &text, from);
                }
                if from_group <= SearchGroup::Fuzzy {
                    branches.fuzzy(&mut statement, &text, from);
                }
            }
            None => branches.held(&mut statement, from),
        }
        if branches.count == 0 {
            // A cursor past every group: an empty page.
            statement.push("SELECT NULL::smallint AS grp, NULL::float8 AS o, NULL::text AS handle, NULL::bigint AS chain_id, NULL::bytea AS handle_node WHERE false");
        }
        statement
            .push(") u LIMIT ")
            .push_bind(self.page.fetch())
            .push(" OFFSET ")
            .push_bind(self.offset);
        statement.push(sql::SEARCH_PAGE_END);
        statement
    }
}

/// The text a search ranks against, in the forms its groups match it by.
struct Text {
    /// The folded text.
    query: String,
    /// The text with LIKE's metacharacters escaped, so it matches itself.
    like: String,
    /// The least text past every text that starts with the query, when one
    /// exists: a prefix match is the byte range from the query up to it.
    prefix_end: Option<String>,
}

impl Text {
    fn of(query: &str) -> Self {
        let like = query
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        Self {
            query: query.to_owned(),
            like,
            prefix_end: Self::successor(query),
        }
    }

    /// The query with its last character stepped to the next one, dropping
    /// trailing characters that have none. UTF-8 orders bytes as it orders
    /// characters, so under `COLLATE "C"` every text starting with the query
    /// sorts below it.
    fn successor(query: &str) -> Option<String> {
        let mut chars: Vec<char> = query.chars().collect();
        while let Some(last) = chars.pop() {
            let next =
                (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
            if let Some(next) = next {
                chars.push(next);
                return Some(chars.into_iter().collect());
            }
        }
        None
    }
}

/// The branches of a search's `UNION ALL`, each cut to the rows a page can
/// reach: the offset and one page past it. Each selects the group, a value
/// that orders the group's hits ahead of their handle, chain and node, and
/// the hit's key.
struct Branches<'s> {
    search: &'s Search<'s>,
    window: i64,
    count: usize,
}

impl<'s> Branches<'s> {
    fn new(search: &'s Search<'s>) -> Self {
        Self {
            search,
            window: search.offset.saturating_add(search.page.fetch()),
            count: 0,
        }
    }

    /// Opens a branch of `group` whose hits `order` orders, over the
    /// subquery the caller pushes next.
    fn open(&mut self, statement: &mut Statement, group: SearchGroup, order: &str) {
        self.separate(statement);
        statement.push(format!(
            "(SELECT {}::smallint AS grp, {order} AS o, handle, chain_id, handle_node FROM (",
            group as i16
        ));
    }

    /// ` UNION ALL ` before every branch but the first.
    fn separate(&mut self, statement: &mut Statement) {
        if self.count > 0 {
            statement.push(" UNION ALL ");
        }
        self.count += 1;
    }

    /// The live, disclosed handles the search's filters allow.
    fn live(&self, statement: &mut Statement) {
        statement.push(sql::SEARCH_LIVE);
        statement.scoped("chain_id", self.search.page.chain);
        if let Some(platform_id) = self.search.platform_id {
            statement.push(" AND platform_id = ").push_bind(platform_id);
        }
        if let Some(owner) = self.search.owner {
            statement.push(" AND owner = ").push_bind(owner);
        }
    }

    /// `AND (handle, chain_id, handle_node) > (the cursor's)`, after a plain
    /// `handle >=` the cursor: the planner estimates a row comparison by its
    /// first column's operator alone and far too low, and would sort every
    /// hit past the cursor rather than read the index in order.
    fn past(&self, statement: &mut Statement, cursor: &SearchCursor) {
        statement
            .push(" AND handle >= ")
            .push_bind(cursor.handle.clone())
            .push(" AND (handle, chain_id, handle_node) > (")
            .push_bind(cursor.handle.clone())
            .push(", ")
            .push_bind(cursor.chain_id)
            .push(", ")
            .push_bind(cursor.handle_node)
            .push(")");
    }

    /// Closes a branch opened by [`Branches::open`]: its order and its cut.
    fn close(&self, statement: &mut Statement, order: &str) {
        statement
            .push(format!(") b ORDER BY {order} LIMIT "))
            .push_bind(self.window)
            .push(")");
    }

    /// The handle's text is the query.
    fn exact(
        &mut self,
        statement: &mut Statement,
        text: &Text,
        from: Option<&SearchCursor>,
    ) {
        self.open(statement, SearchGroup::Exact, "length(handle)::float8");
        self.live(statement);
        statement
            .push(" AND length(handle) = length(")
            .push_bind(text.query.clone())
            .push(") AND handle = ")
            .push_bind(text.query.clone());
        if let Some(cursor) = from.filter(|cursor| cursor.group == SearchGroup::Exact) {
            self.past(statement, cursor);
        }
        self.close(statement, "chain_id, handle_node");
    }

    /// The handle starts with the query: one length at a time, from the
    /// cursor's length when it stopped in this group, so each length is a
    /// range of the search index read in its order. The walk over lengths
    /// takes no `ORDER BY`: its lengths come in ascending order and each
    /// length's hits in the order its subquery sorts them.
    fn prefix(
        &mut self,
        statement: &mut Statement,
        text: &Text,
        from: Option<&SearchCursor>,
    ) {
        let resumed = from.filter(|cursor| cursor.group == SearchGroup::Prefix);
        if let Some(cursor) = resumed {
            // The rest of the cursor's length, past it.
            self.open(statement, SearchGroup::Prefix, "length(handle)::float8");
            self.live(statement);
            statement
                .push(" AND length(handle) = length(")
                .push_bind(cursor.handle.clone())
                .push(")");
            self.range(statement, text);
            self.past(statement, cursor);
            self.close(statement, "handle, chain_id, handle_node");
        }
        self.separate(statement);
        statement.push(format!(
            "(SELECT {}::smallint AS grp, n.len::float8 AS o, s.handle, s.chain_id, s.handle_node FROM generate_series(length(",
            SearchGroup::Prefix as i16
        ));
        let shortest = resumed.map_or(&text.query, |cursor| &cursor.handle);
        statement.push_bind(shortest.clone());
        statement.push(") + 1, (");
        statement.push(sql::SEARCH_LONGEST);
        statement.push(")) AS n(len) CROSS JOIN LATERAL (");
        self.live(statement);
        statement.push(" AND length(handle) = n.len");
        self.range(statement, text);
        statement
            .push(" ORDER BY handle, chain_id, handle_node) s LIMIT ")
            .push_bind(self.window)
            .push(")");
    }

    /// The prefix range: from the query up to its successor.
    fn range(&self, statement: &mut Statement, text: &Text) {
        statement
            .push(" AND handle >= ")
            .push_bind(text.query.clone());
        if let Some(end) = &text.prefix_end {
            statement.push(" AND handle < ").push_bind(end.clone());
        }
    }

    /// The handle holds the query past its start: from the trigram index,
    /// or walking the search index when the matches are dense.
    fn substring(
        &mut self,
        statement: &mut Statement,
        text: &Text,
        from: Option<&SearchCursor>,
    ) {
        self.open(statement, SearchGroup::Substring, "length(handle)::float8");
        self.live(statement);
        statement
            .push(" AND handle LIKE '%' || ")
            .push_bind(text.like.clone())
            .push(r" || '%' ESCAPE '\' AND NOT starts_with(handle, ")
            .push_bind(text.query.clone())
            .push(")");
        if let Some(cursor) = from.filter(|cursor| cursor.group == SearchGroup::Substring)
        {
            statement
                .push(" AND (length(handle), handle, chain_id, handle_node) > (length(")
                .push_bind(cursor.handle.clone())
                .push("), ")
                .push_bind(cursor.handle.clone())
                .push(", ")
                .push_bind(cursor.chain_id)
                .push(", ")
                .push_bind(cursor.handle_node)
                .push(")");
        }
        self.close(statement, "length(handle), handle, chain_id, handle_node");
    }

    /// The handle is close to the query by trigram similarity and does not
    /// hold it. Ranked by similarity, so a page reads every candidate.
    fn fuzzy(
        &mut self,
        statement: &mut Statement,
        text: &Text,
        from: Option<&SearchCursor>,
    ) {
        self.separate(statement);
        statement
            .push(format!(
                "(SELECT {}::smallint AS grp, -similarity(handle, ",
                SearchGroup::Fuzzy as i16
            ))
            .push_bind(text.query.clone())
            .push(")::float8 AS o, handle, chain_id, handle_node FROM (");
        self.live(statement);
        statement
            .push(" AND handle % ")
            .push_bind(text.query.clone())
            .push(" AND handle NOT LIKE '%' || ")
            .push_bind(text.like.clone())
            .push(r" || '%' ESCAPE '\'");
        if let Some(cursor) = from.filter(|cursor| cursor.group == SearchGroup::Fuzzy) {
            statement
                .push(" AND (-similarity(handle, ")
                .push_bind(text.query.clone())
                .push("), handle, chain_id, handle_node) > (-similarity(")
                .push_bind(cursor.handle.clone())
                .push(", ")
                .push_bind(text.query.clone())
                .push("), ")
                .push_bind(cursor.handle.clone())
                .push(", ")
                .push_bind(cursor.chain_id)
                .push(", ")
                .push_bind(cursor.handle_node)
                .push(")");
        }
        self.close(statement, "o, handle, chain_id, handle_node");
    }

    /// A holder's handles, with no text asked.
    fn held(&mut self, statement: &mut Statement, from: Option<&SearchCursor>) {
        self.open(statement, SearchGroup::Held, "0::float8");
        self.live(statement);
        if let Some(cursor) = from.filter(|cursor| cursor.group == SearchGroup::Held) {
            self.past(statement, cursor);
        }
        self.close(statement, "handle, chain_id, handle_node");
    }
}

impl Store {
    /// Live, disclosed handles a search lists, across the chains in scope:
    /// those a wallet holds, those matching a folded partial query — exact
    /// first, then prefix, then substring, then trigram-fuzzy — or both;
    /// and the cursor past the last while more remain.
    pub async fn search_handles(
        &self,
        search: &Search<'_>,
    ) -> Result<Rows<SearchRow, SearchCursor>, sqlx::Error> {
        // Not a cached statement: after five runs Postgres may plan a cached
        // one once for any text, and a generic plan cannot tell a rare
        // trigram from a common one or a long prefix from a short one.
        let rows = search
            .lookup("")
            .build_query_as()
            .persistent(false)
            .fetch_all(&self.pool)
            .await?;
        Ok(search.page.split(rows))
    }
}
