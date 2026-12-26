//! The users across every chain after a rollback: a chain takes off what
//! only it counted, reading no other chain's journal, and what is left
//! equals a fresh index of the blocks that remain.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it; each
//! test writes chains of its own in databases of its own.

use alloy::primitives::{
    keccak256,
    Address,
};
use sqlx::PgPool;
use usernames_core::{
    db::{
        ChainStore,
        ChainWriter,
        MIGRATOR,
    },
    events::NamesEvent,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    Account,
    ChainId,
    Derived,
    Events,
    OwnDatabase,
    Seed,
    Sessions,
    Writes,
};

const A: i64 = ChainId::UsersAcrossA.row();
const B: i64 = ChainId::UsersAcrossB.row();
const C: i64 = ChainId::UsersAcrossC.row();

/// The first block of a UTC day: [`Writes`] puts block 0 at 80,000 seconds
/// into one, and a block a second after the last.
const FIRST_BLOCK: u64 = 6_400;
/// The blocks of a day.
const DAY: u64 = 86_400;

/// One block: its number, and the wallets that bind in it.
type Block = (u64, Vec<u8>);

/// What a chain's rollbacks go by.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// The undo its windows recorded.
    Undo,
    /// A replay of its journal: no window recorded.
    Journal,
}

/// A chain's blocks, each window's as it was committed.
struct Chain {
    writer: ChainWriter,
    way: Way,
    blocks: Vec<Block>,
}

impl Chain {
    /// Chain `id` in `pool`, holding nothing.
    async fn empty(pool: &PgPool, id: i64, way: Way) -> Self {
        let store = ChainStore::new(pool.clone(), id);
        store.forget().await;
        Self {
            writer: store.writer().await,
            way,
            blocks: Vec::new(),
        }
    }

    /// Commit the next block, `days` days after the last one, in which
    /// `wallets` bind.
    async fn bind(&mut self, days: u64, wallets: &[u8]) {
        let last = self.blocks.last().map_or(FIRST_BLOCK, |(block, _)| *block);
        let block = last + days * DAY + 1;
        self.write((block, wallets.to_vec())).await;
    }

    async fn write(&mut self, (block, wallets): Block) {
        let binds = wallets
            .iter()
            .flat_map(|wallet| {
                let (id, handle) = (wallet.to_string(), format!("across_{wallet}"));
                let holder = Address::repeat_byte(*wallet);
                NamesEvent::bind(
                    holder,
                    Account(KnownPlatform::X, &id, &handle),
                    block,
                    false,
                )
            })
            .collect();
        match self.way {
            Way::Undo => self.writer.record_tx(block, binds).await,
            Way::Journal => self.writer.apply_tx(block, binds).await,
        }
        self.blocks.push((block, wallets));
    }

    /// Roll the newest `count` blocks back.
    async fn roll_back(&mut self, count: usize) {
        self.blocks.truncate(self.blocks.len() - count);
        self.rolled_back_to_kept(&self.writer).await;
    }

    /// Roll back to the newest of the blocks left, through `writer`.
    async fn rolled_back_to_kept(&self, writer: &ChainWriter) {
        let to = self.blocks.last().map_or(FIRST_BLOCK, |(block, _)| *block);
        let window = writer.begin_window().await.expect("a window");
        window.roll_back(to).await.expect("the rollback");
    }

    /// Fails unless the chain's rollbacks went its way: the undo of the
    /// blocks left outlives one by the undo, and goes with a replay.
    async fn assert_way(&self, pool: &PgPool) {
        let windows: Vec<(i64, i64, i64)> =
            sqlx::query_as(include_str!("sql/undo_windows.sql"))
                .bind(self.writer.store().chain_id())
                .fetch_all(pool)
                .await
                .expect("the recorded windows");
        let recorded = match self.way {
            Way::Undo => self.blocks.len(),
            Way::Journal => 0,
        };
        assert_eq!(windows.len(), recorded, "{windows:?}");
    }
}

/// Two databases of a test's own: the one it rolls back in, and one that
/// indexes only what is left.
struct Compared {
    databases: [OwnDatabase; 2],
    pool: PgPool,
    fresh: PgPool,
}

impl Compared {
    async fn open(names: [&'static str; 2]) -> Self {
        let databases = [
            OwnDatabase::open(names[0]).await,
            OwnDatabase::open(names[1]).await,
        ];
        let (pool, fresh) = (databases[0].pool().await, databases[1].pool().await);
        for pool in [&pool, &fresh] {
            MIGRATOR.run(pool).await.expect("the tables");
        }
        Self {
            databases,
            pool,
            fresh,
        }
    }

    /// What the first database holds.
    async fn held(&self) -> Derived {
        Self::rows(&self.pool).await
    }

    /// What an index of `chains`' blocks alone holds.
    async fn fresh(&self, chains: &[Chain]) -> Derived {
        for chain in chains {
            let id = chain.writer.store().chain_id();
            let mut fresh = Chain::empty(&self.fresh, id, Way::Journal).await;
            for block in &chain.blocks {
                fresh.write(block.clone()).await;
            }
        }
        Self::rows(&self.fresh).await
    }

    /// Every table but the chains' own rows: a rollback withdraws the
    /// protocol values there, and only a poll of a node reads them again.
    async fn rows(pool: &PgPool) -> Derived {
        let mut derived = Derived::of(pool).await;
        derived.tables.remove("chains").expect("the chains' rows");
        derived
    }

    async fn close(self) {
        self.pool.close().await;
        self.fresh.close().await;
        for database in self.databases {
            database.close().await;
        }
    }
}

/// Draws that a run's number alone decides, so a failing run repeats.
struct Draws {
    run: u64,
    drawn: u64,
}

impl Draws {
    /// A number below `bound`.
    fn below(&mut self, bound: u8) -> u8 {
        self.drawn += 1;
        let hash = keccak256([self.run.to_be_bytes(), self.drawn.to_be_bytes()].concat());
        hash[0] % bound
    }
}

/// Three chains fold four wallets over a few days and roll back in any
/// order, by the undo and, where a window recorded none, by a replay; after
/// each run every table equals an index of what is left. Break:
/// leave the `UPDATE` of `moved`, or the `NOT EXISTS` of `gone`, out of
/// `stats_across_correct.sql`.
#[tokio::test]
async fn chains_that_roll_back_in_any_order_equal_a_fresh_index() {
    const RUNS: u64 = 12;
    const STEPS: u8 = 12;
    let compared = Compared::open(["users_across_runs", "users_across_runs_fresh"]).await;
    for run in 0..RUNS {
        let mut draws = Draws { run, drawn: 0 };
        let mut chains = Vec::new();
        for id in [A, B, C] {
            chains.push(Chain::empty(&compared.pool, id, Way::Undo).await);
        }
        for _ in 0..STEPS {
            let chain = &mut chains[usize::from(draws.below(3))];
            let blocks = u8::try_from(chain.blocks.len()).expect("few blocks");
            if blocks > 0 && draws.below(5) < 2 {
                chain.roll_back(usize::from(draws.below(blocks)) + 1).await;
            } else {
                let days = u64::from(draws.below(3));
                let wallets = [draws.below(4) + 1, draws.below(4) + 1];
                // Every window of an even run records.
                chain.way = if run % 2 == 0 || draws.below(4) > 0 {
                    Way::Undo
                } else {
                    Way::Journal
                };
                chain.bind(days, &wallets).await;
            }
        }
        let (held, fresh) = (compared.held().await, compared.fresh(&chains).await);
        assert_eq!(held, fresh, "run {run}");
    }
    compared.close().await;
}

/// Chain B folds a wallet on the day chain A takes the same wallet back: A
/// waits for B's fold to commit, and the wallet stays counted for B. Break:
/// leave `STATS_CLEAR_LOCK` out of `take_back_rollups`.
#[tokio::test]
async fn a_wallet_folded_beside_a_rollback_stays_counted() {
    let names = ["users_across_fold", "users_across_fold_fresh"];
    Way::Journal.beside_a_fold(names).await;
}

/// The same beside a rollback by the undo. Break: leave `STATS_CLEAR_LOCK`
/// out of `undo_to`.
#[tokio::test]
async fn a_wallet_folded_beside_an_undo_stays_counted() {
    let names = ["users_across_undone", "users_across_undone_fresh"];
    Way::Undo.beside_a_fold(names).await;
}

/// Two chains take one wallet of one day back at once: the second waits for
/// the first, and no chain counts the wallet. Break: as above.
#[tokio::test]
async fn a_wallet_two_chains_take_back_at_once_is_counted_nowhere() {
    let names = ["users_across_both", "users_across_both_fresh"];
    Way::Journal.twice_at_once(names).await;
}

/// The same with both rollbacks by the undo. Break: as above.
#[tokio::test]
async fn a_wallet_two_chains_undo_at_once_is_counted_nowhere() {
    let names = ["users_across_undone_both", "users_across_undone_both_fresh"];
    Way::Undo.twice_at_once(names).await;
}

impl Way {
    async fn beside_a_fold(self, names: [&'static str; 2]) {
        const FOLDING: &str = "fold beside a rollback";
        const ROLLING: &str = "rollback beside a fold";
        const HOLDING: &str = "hold of the folding chain's total";
        let compared = Compared::open(names).await;
        let mut chains = [
            Chain::empty(&compared.pool, A, self).await,
            Chain::empty(&compared.pool.named(FOLDING).await, B, self).await,
        ];
        chains[1].bind(0, &[2]).await;
        chains[0].bind(0, &[2]).await;
        chains[0].bind(1, &[1]).await;
        let rolling = ChainStore::new(compared.pool.named(ROLLING).await, A)
            .writer()
            .await;

        let holding = compared.pool.named(HOLDING).await;
        let mut hold = holding.begin().await.expect("a transaction");
        sqlx::query(include_str!("sql/hold_users_total.sql"))
            .bind(B)
            .fetch_one(&mut *hold)
            .await
            .expect("the folding chain's total is held");
        let [a, b] = &mut chains;
        a.blocks.truncate(1);
        tokio::join!(b.bind(1, &[1]), a.rolled_back_to_kept(&rolling), async {
            compared.pool.waits_on(FOLDING, HOLDING).await;
            compared.pool.waits_on(ROLLING, FOLDING).await;
            hold.rollback().await.expect("the hold ends");
        });

        let (held, fresh) = (compared.held().await, compared.fresh(&chains).await);
        held.assert_equals(&fresh);
        chains[0].assert_way(&compared.pool).await;
        compared.close().await;
    }

    async fn twice_at_once(self, names: [&'static str; 2]) {
        const FIRST: &str = "first rollback of two";
        const SECOND: &str = "second rollback of two";
        const HOLDING: &str = "hold of the first chain's rows";
        let compared = Compared::open(names).await;
        let mut chains = [
            Chain::empty(&compared.pool, A, self).await,
            Chain::empty(&compared.pool, B, self).await,
        ];
        for chain in &mut chains {
            chain.bind(0, &[2]).await;
            chain.bind(1, &[1]).await;
            chain.blocks.truncate(1);
        }
        let mut writers = Vec::new();
        for (name, id) in [(FIRST, A), (SECOND, B)] {
            let store = ChainStore::new(compared.pool.named(name).await, id);
            writers.push(store.writer().await);
        }

        let holding = compared.pool.named(HOLDING).await;
        let mut hold = holding.begin().await.expect("a transaction");
        // What each way writes only once it has the clear lock.
        let held = match self {
            Self::Undo => include_str!("sql/hold_newest_event.sql"),
            Self::Journal => include_str!("sql/hold_users_total.sql"),
        };
        sqlx::query(held)
            .bind(A)
            .fetch_one(&mut *hold)
            .await
            .expect("the first chain's row is held");
        tokio::join!(
            chains[0].rolled_back_to_kept(&writers[0]),
            async {
                compared.pool.waits_on(FIRST, HOLDING).await;
                chains[1].rolled_back_to_kept(&writers[1]).await;
            },
            async {
                compared.pool.waits_on(SECOND, FIRST).await;
                hold.rollback().await.expect("the hold ends");
            }
        );

        let (held, fresh) = (compared.held().await, compared.fresh(&chains).await);
        held.assert_equals(&fresh);
        for chain in &chains {
            chain.assert_way(&compared.pool).await;
        }
        compared.close().await;
    }
}

/// A row across the chains that no journal accounts for outlives a rollback,
/// which corrects only its own wallets, and goes when the rollups are folded
/// again under another rule: that builds the rows under chain 0 from the
/// journals alone. Break: `take_back_rollups` in place of `clear_rollups` in
/// `ChainStore::prepare`.
#[tokio::test]
async fn a_stray_row_across_chains_goes_with_another_fold_rule() {
    let compared =
        Compared::open(["users_across_stray", "users_across_stray_fresh"]).await;
    let mut chains = [
        Chain::empty(&compared.pool, A, Way::Journal).await,
        Chain::empty(&compared.pool, B, Way::Journal).await,
    ];
    chains[0].bind(0, &[1, 2]).await;
    chains[1].bind(0, &[2, 3]).await;
    chains[0].bind(1, &[4]).await;
    let day = 1_700_000_000 + i64::try_from(FIRST_BLOCK).expect("a small block");
    sqlx::query(include_str!("sql/stray_shared_user.sql"))
        .bind(A)
        .bind(day - day % i64::try_from(DAY).expect("a day"))
        .execute(&compared.pool)
        .await
        .expect("a stray wallet");
    chains[0].roll_back(1).await;
    let (held, fresh) = (compared.held().await, compared.fresh(&chains).await);
    assert_eq!(held.across.last(), Some(&(None, 4, 0)), "{held:?}");
    assert_eq!(fresh.across.last(), Some(&(None, 3, 0)), "{fresh:?}");

    sqlx::query(include_str!("sql/earlier_fold_rule.sql"))
        .bind(A)
        .execute(&compared.pool)
        .await
        .expect("rollups of an earlier rule");
    chains[0].writer = chains[0].writer.store().writer().await;
    compared.held().await.assert_equals(&fresh);
    compared.close().await;
}
