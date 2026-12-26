//! What each window records of the rows its writes replace, and what drops
//! it.
//!
//! Runs against the Postgres at `DATABASE_URL`, and fails without it. Each
//! test's chain is its own.

use alloy::primitives::{
    Address,
    B256,
    U256,
};
use sqlx::{
    postgres::PgQueryResult,
    PgConnection,
    PgPool,
};
use usernames_core::{
    api::model::Outcome,
    chain::NATIVE_COIN,
    db::{
        self,
        ChainStore,
        ChainWriter,
        Window,
    },
    events::{
        EscrowEvent,
        LogPosition,
        NamesEvent,
    },
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    database_url,
    Account,
    ChainId,
    Events,
    OwnDatabase,
    Reads,
    Seed,
    SPLITTER,
};

const X: KnownPlatform = KnownPlatform::X;
const ALICE: Address = Address::repeat_byte(0xA1);
const BOB: Address = Address::repeat_byte(0xB2);
const CAROL: Address = Address::repeat_byte(0xC3);
const DAY: u64 = 24 * 60 * 60;
const TODAY: u64 = 19_700 * DAY;

fn node(handle: &str) -> B256 {
    X.handle_node(handle).expect("an X handle")
}

fn deposited(handle: &str, sender: Address, amount: U256) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Deposited {
        handle_node: node(handle),
        token: NATIVE_COIN,
        sender,
        round: U256::ZERO,
        amount,
        refundable_at: TODAY + 30 * DAY,
        source: None,
        source_fee: U256::ZERO,
    })
}

fn claimed(handle: &str, amount: U256) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Claimed {
        handle_node: node(handle),
        token: NATIVE_COIN,
        claimer: ALICE,
        recipient: ALICE,
        round: U256::ZERO,
        released: amount,
        received: amount,
    })
}

fn refunded(handle: &str, sender: Address, amount: U256) -> NamesEvent {
    NamesEvent::Escrow(EscrowEvent::Refunded {
        handle_node: node(handle),
        token: NATIVE_COIN,
        sender,
        recipient: sender,
        round: U256::ZERO,
        released: amount,
        received: amount,
    })
}

/// A chain written as the indexer writes it, over the indexer's own pool.
struct Undone {
    pool: PgPool,
    writer: ChainWriter,
}

impl Undone {
    /// The chain, emptied.
    async fn open(chain: ChainId) -> Self {
        let pool = db::connect_and_migrate(&database_url())
            .await
            .expect("database");
        let store = ChainStore::new(pool.clone(), chain.row());
        store.forget().await;
        let writer = store.writer().await;
        Self { pool, writer }
    }

    fn chain(&self) -> i64 {
        self.writer.store().chain_id()
    }

    /// `events` applied to `window` at `block`, on the day at `time`.
    async fn apply(window: &mut Window, block: u64, time: u64, events: Vec<NamesEvent>) {
        for (log_index, event) in (0u64..).zip(events) {
            let position = LogPosition {
                block_number: block,
                log_index,
                tx_hash: B256::left_padding_from(&block.to_be_bytes()),
                block_time: time,
            };
            assert!(window.apply(&event, &position).await.expect("applies"));
        }
    }

    /// The recorded window through `block`, with `handle` bound in it.
    async fn record(&self, block: u64, handle: &str) {
        let mut window = self.writer.begin_recorded(block).await.expect("a window");
        let id = block.to_string();
        let events = NamesEvent::bind(BOB, Account(X, &id, handle), 1_000, true);
        Self::apply(&mut window, block, TODAY, events).await;
        window.commit(block).await.expect("the window commits");
    }

    /// The first and last block of each recorded window, and whether it
    /// recorded a row.
    async fn windows(&self) -> Vec<(i64, i64, bool)> {
        sqlx::query_as::<_, (i64, i64, i64)>(include_str!("sql/undo_windows.sql"))
            .bind(self.chain())
            .fetch_all(&self.pool)
            .await
            .expect("the recorded windows")
            .into_iter()
            .map(|(from, through, rows)| (from, through, rows > 0))
            .collect()
    }

    /// The oldest window an undo row is of.
    async fn oldest(&self) -> Option<i64> {
        sqlx::query_scalar(include_str!("sql/undo_oldest.sql"))
            .bind(self.chain())
            .fetch_one(&self.pool)
            .await
            .expect("the oldest undo")
    }

    /// How many undo rows are of a window above `block`.
    async fn above(&self, block: i64) -> i64 {
        sqlx::query_scalar(include_str!("sql/undo_above.sql"))
            .bind(self.chain())
            .bind(block)
            .fetch_one(&self.pool)
            .await
            .expect("the undo rows")
    }

    /// How many of the chain's rows of `table` differ in any byte from its
    /// snapshot, which `reader`'s session holds.
    async fn differing(&self, reader: &mut PgConnection, table: &str) -> i64 {
        let differing = include_str!("sql/undo_differing.sql").replace("{table}", table);
        sqlx::query_scalar(&differing)
            .bind(self.chain())
            .fetch_one(reader)
            .await
            .expect("the rows compared")
    }

    /// `statement` run on the chain as a build without undo runs it.
    async fn run_unrecorded(&self, statement: &str) {
        let earlier = PgPool::connect(&database_url()).await.expect("connect");
        let written = sqlx::query(statement)
            .bind(self.chain())
            .execute(&earlier)
            .await
            .expect("an earlier build's write")
            .rows_affected();
        assert!(written > 0, "{statement}");
        earlier.close().await;
    }
}

/// A rollback by the undo of a window that inserts, updates and deletes in
/// the derived tables gives back each one's rows to the byte, the largest
/// amount an event can carry included, and leaves nothing of the window. The
/// tables are those with the trigger, so one that joins them joins the
/// blocks here too. Break: drop any table's trigger or its entry in
/// `undo_put_back.sql`, or record NEW as the image of an update.
#[tokio::test]
async fn a_rollback_restores_every_derived_table() {
    let undone = Undone::open(ChainId::UndoEveryTableChain).await;
    let share = U256::from(300);
    let mut first = undone.writer.begin_recorded(1).await.expect("a window");
    let mut events = NamesEvent::bind(ALICE, Account(X, "1", "undo_named"), 1_000, true);
    events.extend(NamesEvent::bind(
        CAROL,
        Account(X, "3", "undo_quiet"),
        1_000,
        false,
    ));
    events.extend([
        deposited("undo_wide", BOB, U256::MAX),
        deposited("undo_open", BOB, U256::from(7)),
    ]);
    events.extend(NamesEvent::bind(
        BOB,
        Account(X, "2", "undo_bound"),
        1_000,
        false,
    ));
    events.extend([
        deposited("undo_referrer", SPLITTER, share),
        NamesEvent::Referred {
            referrer_node: node("undo_referrer"),
            binder: BOB,
            session_id: B256::repeat_byte(0x5E),
            referrer_platform_id: X.id(),
            platform_id: X.id(),
            handle_node: node("undo_bound"),
            paid: None,
            fee: U256::from(1_000),
            share,
            outcome: Outcome::Paid,
        },
    ]);
    Undone::apply(&mut first, 1, TODAY, events).await;
    first.commit(1).await.expect("the first window commits");

    let mut reader = undone.pool.acquire().await.expect("a connection");
    let recorded: Vec<String> =
        sqlx::query_scalar(include_str!("sql/undo_recorded_tables.sql"))
            .fetch_all(&mut *reader)
            .await
            .expect("the tables with the trigger");
    for table in &recorded {
        let snapshot = include_str!("sql/undo_snapshot.sql")
            .replace("{table}", table)
            .replace("{chain}", &undone.chain().to_string());
        sqlx::raw_sql(&snapshot)
            .execute(&mut *reader)
            .await
            .expect("the rows before");
    }
    // A day earlier, so the wallets' first days move.
    let mut second = undone.writer.begin_recorded(2).await.expect("a window");
    let mut events = NamesEvent::bind(ALICE, Account(X, "1", "undo_named"), 2_000, false);
    events.extend([
        NamesEvent::revealed(X, "undo_quiet"),
        NamesEvent::unpublish(ALICE),
        claimed("undo_wide", U256::MAX),
        refunded("undo_open", BOB, U256::from(7)),
        claimed("undo_referrer", share),
        deposited("undo_open", CAROL, U256::from(9)),
        NamesEvent::retire(X, "undo_quiet", CAROL),
    ]);
    Undone::apply(&mut second, 2, TODAY - DAY, events).await;
    second.commit(2).await.expect("the second window commits");

    for table in &recorded {
        let differing = undone.differing(&mut reader, table).await;
        assert!(differing > 0, "the window changed no row of {table}");
    }
    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(1).await.expect("the rollback");
    for table in &recorded {
        let differing = undone.differing(&mut reader, table).await;
        assert_eq!(differing, 0, "rows of {table} the undo does not give back");
    }
    assert_eq!(undone.windows().await, [(0, 1, true)]);
    assert_eq!(undone.above(1).await, 0);
}

/// Several windows are undone at once, newest first: a handle each of them
/// rebound stands as the block rolled back to left it, and the chain goes on
/// from there as if they had never been. Break: put back the newest image
/// of a row in place of the oldest.
#[tokio::test]
async fn a_rollback_undoes_several_windows() {
    let undone = Undone::open(ChainId::UndoSeveralChain).await;
    let holder = |block: u8| Address::repeat_byte(block);
    let bind = |block: u8| {
        NamesEvent::bind(
            holder(block),
            Account(X, &block.to_string(), "undo_several"),
            1,
            true,
        )
    };
    for block in 1..=4u8 {
        let number = u64::from(block);
        let mut window = undone
            .writer
            .begin_recorded(number)
            .await
            .expect("a window");
        Undone::apply(&mut window, number, TODAY, bind(block)).await;
        window.commit(number).await.expect("the window commits");
    }
    let owner = || async {
        sqlx::query_scalar::<_, Vec<u8>>(include_str!("sql/handle_owner.sql"))
            .bind(undone.chain())
            .bind(node("undo_several"))
            .fetch_one(&undone.pool)
            .await
            .expect("the handle's holder")
    };
    assert_eq!(owner().await, holder(4).to_vec());

    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(2).await.expect("the rollback");
    assert_eq!(owner().await, holder(2).to_vec());
    assert_eq!(undone.windows().await, [(0, 1, true), (2, 2, true)]);
    assert_eq!(undone.above(2).await, 0);

    let mut window = undone.writer.begin_recorded(3).await.expect("a window");
    Undone::apply(&mut window, 3, TODAY, bind(5)).await;
    window.commit(3).await.expect("the window commits");
    assert_eq!(owner().await, holder(5).to_vec());
}

/// A rollback the undo doesn't cover replays the journal, which drops the
/// undo, and keeps the texts disclosed by the block it goes to: across a
/// window that recorded nothing, between two that did or the newest, and to a
/// block inside a window that did. Break: leave `follows`, or the cursor,
/// out of `undo_covered.sql`.
#[tokio::test]
async fn a_rollback_the_undo_does_not_cover_replays_the_journal() {
    let undone = Undone::open(ChainId::UndoUncoveredChain).await;
    let bind = |block: u64| {
        let handle = format!("undo_uncovered_{block}");
        NamesEvent::bind(BOB, Account(X, &block.to_string(), &handle), 1, true)
    };
    let chain = undone.chain();
    let texts = || async {
        let mut kept = Vec::new();
        for block in 1..=5 {
            let handle = node(&format!("undo_uncovered_{block}"));
            if undone.pool.disclosed(chain, handle).await.is_some() {
                kept.push(block);
            }
        }
        kept
    };
    undone.record(1, "undo_uncovered_1").await;
    let mut window = undone.writer.begin_window().await.expect("a window");
    Undone::apply(&mut window, 2, TODAY, bind(2)).await;
    window.commit(2).await.expect("the window commits");
    undone.record(3, "undo_uncovered_3").await;
    assert_eq!(undone.windows().await, [(0, 1, true), (3, 3, true)]);

    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(1).await.expect("the rollback");
    assert_eq!(texts().await, [1]);
    assert_eq!(undone.windows().await, []);

    undone.record(2, "undo_uncovered_2").await;
    let mut window = undone.writer.begin_window().await.expect("a window");
    Undone::apply(&mut window, 3, TODAY, bind(3)).await;
    window.commit(3).await.expect("the window commits");
    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(1).await.expect("the rollback");
    assert_eq!(texts().await, [1]);
    assert_eq!(undone.windows().await, []);

    let mut window = undone.writer.begin_recorded(5).await.expect("a window");
    for block in [4, 5] {
        Undone::apply(&mut window, block, TODAY, bind(block)).await;
    }
    window.commit(5).await.expect("the window commits");
    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(4).await.expect("the rollback");
    assert_eq!(texts().await, [1, 4]);
    assert_eq!(undone.windows().await, []);
}

/// On the indexer's connections a write to a derived table is refused unless
/// a window records it: before any window, after one, and on a row or key
/// that is not the window's. A build without undo, whose connections say
/// nothing, writes and records nothing. Break: open the pool without
/// `UNSET`, and the first write passes.
#[tokio::test]
async fn a_write_no_window_records_is_refused() {
    let undone = Undone::open(ChainId::UndoRefusedChain).await;
    let chain = undone.chain();
    undone.record(1, "undo_refused").await;
    let refusal = |written: Result<PgQueryResult, sqlx::Error>| {
        written.expect_err("the write is refused").to_string()
    };
    let retire = include_str!("sql/undo_retire.sql");

    let outside = refusal(sqlx::query(retire).bind(chain).execute(&undone.pool).await);
    assert!(
        outside.contains("outside a window: names.undo is unset"),
        "{outside}"
    );

    while undone.pool.num_idle() > 0 {
        let idle = undone.pool.acquire().await.expect("a connection");
        idle.close().await.expect("the connection closes");
    }
    let reconnected =
        refusal(sqlx::query(retire).bind(chain).execute(&undone.pool).await);
    assert_eq!(reconnected, outside);

    let recording = include_str!("sql/undo_recording.sql");
    for malformed in ["on", "2", "1:2:3", "1:-2", " 1:2"] {
        let mut tx = undone.pool.begin().await.expect("a transaction");
        sqlx::query(recording)
            .bind(malformed)
            .execute(&mut *tx)
            .await
            .expect("set");
        let error = refusal(sqlx::query(retire).bind(chain).execute(&mut *tx).await);
        assert!(
            error.contains(&format!("names.undo is {malformed}")),
            "{error}"
        );
        tx.rollback().await.expect("rollback");
    }

    let mut tx = undone.pool.begin().await.expect("a transaction");
    sqlx::query(recording)
        .bind(format!("{chain}:2"))
        .execute(&mut *tx)
        .await
        .expect("recording");
    let moved = refusal(
        sqlx::query(include_str!("sql/undo_move_key.sql"))
            .bind(chain)
            .bind(ChainId::UndoBesideChain.row())
            .execute(&mut *tx)
            .await,
    );
    assert!(moved.contains("an update moved the key"), "{moved}");
    tx.rollback().await.expect("rollback");

    let mut tx = undone.pool.begin().await.expect("a transaction");
    sqlx::query(recording)
        .bind(format!("{}:2", ChainId::UndoBesideChain.row()))
        .execute(&mut *tx)
        .await
        .expect("recording");
    let other = refusal(sqlx::query(retire).bind(chain).execute(&mut *tx).await);
    assert!(other.contains("wrote a row of chain"), "{other}");
    tx.rollback().await.expect("rollback");

    undone.run_unrecorded(retire).await;
    assert_eq!(undone.windows().await, [(0, 1, true)]);
}

/// A window records whatever its connection says: one of a pool that sets
/// nothing does too. Break: insert the window without
/// `set_config`.
#[tokio::test]
async fn a_window_records_on_a_pool_without_the_setting() {
    let undone = Undone::open(ChainId::UndoPlainPoolChain).await;
    let pool = PgPool::connect(&database_url()).await.expect("connect");
    let writer = ChainStore::new(pool, undone.chain()).writer().await;
    let plain = Undone { writer, ..undone };
    plain.record(1, "undo_plain").await;
    assert_eq!(plain.windows().await, [(0, 1, true)]);
}

/// The undo names a row by the same text whatever the server writes bytes
/// as: a change of that default between two windows would give one row two
/// keys. Break: open the pool without `HEX`.
#[tokio::test]
async fn the_undo_writes_bytes_as_hex_whatever_the_servers_default() {
    let database = OwnDatabase::open("usernames_undo_escape").await;
    let pool = database.pool().await;
    sqlx::query(include_str!("sql/undo_escape_bytes.sql"))
        .execute(&pool)
        .await
        .expect("the server's default");
    pool.close().await;
    let pool = db::connect_and_migrate(&database.url())
        .await
        .expect("database");
    let store = ChainStore::new(pool.clone(), ChainId::UndoPlainPoolChain.row());
    let writer = store.writer().await;
    let undone = Undone { pool, writer };
    undone.record(1, "undo_hex").await;
    let keys: Vec<String> = sqlx::query_scalar(include_str!("sql/undo_handles.sql"))
        .fetch_all(&undone.pool)
        .await
        .expect("the undo's keys");
    assert_eq!(keys, [format!("\\x{:x}", node("undo_hex"))]);
    undone.pool.close().await;
    database.close().await;
}

/// The undo goes with the block hashes: down to the newest kept block at or
/// below the depth under the final block, which a rollback may still reach.
/// A window with no event is recorded too, and one that records nothing
/// leaves a gap. Break: prune at the final block, and window 5 goes.
#[tokio::test]
async fn the_undo_is_kept_as_deep_as_the_hashes() {
    const DEPTH: u64 = 3;
    let undone = Undone::open(ChainId::UndoDepthChain).await;
    for block in 1..=6u64 {
        let mut window = if block == 4 {
            undone.writer.begin_window().await.expect("a window")
        } else {
            undone.writer.begin_recorded(block).await.expect("a window")
        };
        if block != 5 {
            let handle = format!("undo_depth_{block}");
            let events =
                NamesEvent::bind(BOB, Account(X, &block.to_string(), &handle), 1, true);
            Undone::apply(&mut window, block, TODAY, events).await;
        }
        window.set_final(block).await.expect("the final block");
        window
            .record_block(block, B256::repeat_byte(0x11), DEPTH)
            .await
            .expect("the hash");
        window.commit(block).await.expect("the window commits");
    }

    let kept: Vec<i64> = undone
        .writer
        .kept_blocks()
        .await
        .expect("the kept blocks")
        .iter()
        .map(|kept| kept.block_number)
        .collect();
    assert_eq!(kept, [6, 5, 4, 3]);
    assert_eq!(undone.windows().await, [(5, 5, false), (6, 6, true)]);
    assert_eq!(undone.oldest().await, Some(6));
}

/// A chain's next start keeps its undo, unless a build that records none
/// claimed the chain in between: that build's writes are in no image.
/// Another chain's undo stays either way. Break: claim without reading
/// `undo_writer`.
#[tokio::test]
async fn a_claim_after_an_unrecorded_writer_drops_the_undo() {
    let undone = Undone::open(ChainId::UndoClaimedChain).await;
    undone.record(1, "undo_claimed").await;

    undone.writer.store().writer().await;
    assert_eq!(undone.windows().await, [(0, 1, true)]);

    undone
        .run_unrecorded(include_str!("sql/earlier_claim.sql"))
        .await;
    undone
        .run_unrecorded(include_str!("sql/undo_retire.sql"))
        .await;
    undone.writer.store().writer().await;
    assert_eq!(undone.windows().await, []);
    assert_eq!(undone.oldest().await, None);
}

/// A write outside block order drops its chain's undo and no other's: the
/// rollups folded again under another rule or from an unfolded journal, a
/// handle's block filled at a start, a rollback that rebuilds from the
/// journal, and a chain cleared. Break: leave out the `undo_drop`
/// of a journal page, of a filled block or of `rebuild`.
#[tokio::test]
async fn a_write_outside_block_order_drops_its_chains_undo_alone() {
    let beside = Undone::open(ChainId::UndoBesideChain).await;
    beside.record(1, "undo_beside").await;
    let undone = Undone::open(ChainId::UndoUnorderedChain).await;
    let store = undone.writer.store();

    undone.record(1, "undo_rule").await;
    undone
        .run_unrecorded(include_str!("sql/earlier_fold_rule.sql"))
        .await;
    let writer = store.writer().await;
    assert_eq!(undone.windows().await, [], "folded under another rule");

    let undone = Undone { writer, ..undone };
    undone.record(2, "undo_unfolded").await;
    store.unfold().await;
    let writer = store.writer().await;
    assert_eq!(undone.windows().await, [], "the journal folded");

    let undone = Undone { writer, ..undone };
    undone.record(3, "undo_filled").await;
    undone
        .run_unrecorded(include_str!("sql/unset_handle_blocks.sql"))
        .await;
    let writer = store.writer().await;
    assert_eq!(undone.windows().await, [], "a handle's block filled");

    let undone = Undone { writer, ..undone };
    let window = undone.writer.begin_window().await.expect("a window");
    window.commit(4).await.expect("the window commits");
    undone.record(5, "undo_replayed").await;
    let window = undone.writer.begin_window().await.expect("a window");
    window.roll_back(3).await.expect("the rollback");
    assert_eq!(undone.windows().await, [], "rebuilt from the journal");

    undone.record(4, "undo_cleared").await;
    store.forget().await;
    assert_eq!(undone.windows().await, [], "the chain cleared");
    assert_eq!(beside.windows().await, [(0, 1, true)]);
}
