//! The released 0.20.1 and this build on one database, each as its own
//! process on a chain of its own: this build applies `007` while 0.20.1
//! writes, takes a chain over, gives it back and takes it again, with no
//! replay, and every table holds what a fresh index holds.
//!
//! Needs the Postgres at `DATABASE_URL`, `anvil` and `docker` with the
//! host's network.

use std::{
    io::Write,
    process::Stdio,
    time::{
        Duration,
        Instant,
    },
};

use alloy::{
    primitives::{
        Address,
        B256,
        U256,
    },
    providers::{
        ext::AnvilApi,
        Provider,
    },
};
use sqlx::PgPool;
use tokio::{
    io::{
        AsyncBufReadExt,
        BufReader,
    },
    process::{
        Child,
        Command,
    },
    sync::watch,
};
use tokio_util::sync::CancellationToken;
use usernames_core::{
    db::ChainStore,
    nodes::KnownPlatform,
};
use usernames_fixtures::{
    libid::{
        Disclose,
        Handle,
        Libid,
        Node,
        Proof,
        BIND_FEE,
    },
    ChainWatch,
    Derived,
    OwnDatabase,
};

const RELEASED_IMAGE: &str = "ghcr.io/libid-org/usernames-indexer:0.20.1";
const MOVED: u64 = 43901;
const STAYS: u64 = 43902;
const EXIT_WITHIN: Duration = Duration::from_secs(20);
const LOGGED_WITHIN: Duration = Duration::from_secs(120);
const STARTED: &str = "usernames indexer starting";
const REPLAYED: &str = "replay armed";
/// The version a chain no indexer ran before replays from.
const UNINDEXED: &str = "<none>";

/// Which program indexes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Program {
    Released,
    Built,
}

/// An anvil chain with the contracts on it.
struct Chain {
    id: u64,
    node: Node,
    libid: Libid,
}

/// An indexer process and what it logged so far.
struct Running {
    program: Program,
    name: String,
    child: Child,
    log: watch::Receiver<Vec<String>>,
}

/// A line on the test's own standard error, which cargo does not capture.
fn say(line: String) {
    writeln!(std::io::stderr(), "two_releases: {line}").expect("standard error");
}

fn text(value: String) -> &'static str {
    Box::leak(value.into_boxed_str())
}

fn x(handle: String) -> Handle {
    Handle(KnownPlatform::X, text(handle))
}

impl Chain {
    async fn start(id: u64) -> Self {
        let node = Node::spawn_seeded(id, MOVED);
        let libid = Libid::deploy(&node.provider, node.accounts()[0]).await;
        Self { id, node, libid }
    }

    fn store(&self, pool: &PgPool) -> ChainStore {
        ChainStore::new(pool.clone(), self.id as i64)
    }

    async fn head(&self) -> u64 {
        self.node.provider.get_block_number().await.expect("head")
    }

    async fn mine(&self, blocks: u64) {
        let provider = &self.node.provider;
        provider.anvil_mine(Some(blocks), None).await.expect("mine");
    }

    /// `program` indexing this chain into the database at `url`.
    fn index(&self, program: Program, url: &str) -> Running {
        let name = format!("two-releases-{}-{:?}", self.id, Instant::now())
            .replace(|c: char| !c.is_ascii_alphanumeric(), "-");
        let settings = [
            ("DATABASE_URL", url.to_string()),
            ("RPC_URL", self.node.rpc().to_string()),
            (
                "IDENTITY_REGISTRY_ADDRESS",
                self.libid.registry.address().to_string(),
            ),
            (
                "HANDLE_ESCROW_ADDRESS",
                self.libid.escrow.address().to_string(),
            ),
            (
                "REFERRAL_SPLITTER_ADDRESS",
                self.libid.splitter.address().to_string(),
            ),
            ("CHAIN_NAMES", format!("two-{}", self.id)),
            ("CONFIRMATIONS", "1".to_string()),
            ("REORG_DEPTH", "100000".to_string()),
            ("POLL_INTERVAL", "20ms".to_string()),
            ("MAX_BLOCK_RANGE", "100".to_string()),
            ("NO_COLOR", "1".to_string()),
        ];
        let mut command = match program {
            Program::Released => {
                let mut docker = Command::new("docker");
                docker.args(["run", "--rm", "--network", "host", "--name", &name]);
                for (key, value) in &settings {
                    docker.arg("--env").arg(format!("{key}={value}"));
                }
                docker.arg(RELEASED_IMAGE);
                docker
            }
            Program::Built => {
                let mut built = Command::new(env!("CARGO_BIN_EXE_usernames-indexer"));
                built.envs(settings);
                built
            }
        };
        let mut child = command
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("the indexer starts");
        let mut lines = BufReader::new(child.stdout.take().expect("its log")).lines();
        let (logged, log) = watch::channel(Vec::new());
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                logged.send_modify(|log| log.push(line));
            }
        });
        Running {
            program,
            name,
            child,
            log,
        }
    }

    /// Return once every block but the newest is indexed into `pool`.
    async fn caught_up(&self, pool: &PgPool) {
        self.mine(1).await;
        let through = self.head().await - 1;
        let mut watch = ChainWatch::new(pool, &self.store(pool)).await;
        watch.cursor_at(through).await;
        let error: Option<String> = sqlx::query_scalar(
            "SELECT window_error FROM names.chains WHERE chain_id = $1",
        )
        .bind(self.id as i64)
        .fetch_one(pool)
        .await
        .expect("the chain's row");
        assert_eq!(error, None, "chain {}", self.id);
    }

    /// Binds, a referral, a claim, a rename and payments that wait: the
    /// events of round `round`, by accounts no other round uses.
    async fn round(&mut self, round: usize) {
        let accounts = self.node.accounts().to_vec();
        let (first, second) = (accounts[1 + 2 * round], accounts[2 + 2 * round]);
        let payer = accounts[9];
        let named = |what: &str| x(format!("two_{what}_{round}"));
        let id = |which: usize| text(format!("9{round}{which}"));
        let proof = |handle, id, observed_at| Proof {
            handle,
            id,
            observed_at,
        };
        self.libid.deposit(payer, named("first"), 30).await;
        self.libid
            .bind(
                first,
                proof(named("first"), id(1), 1000),
                Disclose::Name,
                U256::ZERO,
            )
            .await;
        self.libid.claim(first, named("first")).await;
        self.libid
            .bind_referred(
                second,
                proof(named("second"), id(2), 1000),
                named("first"),
                U256::from(BIND_FEE),
            )
            .await;
        self.libid.deposit(payer, named("waiting"), 40).await;
        self.libid.deposit(payer, named("second"), 5).await;
        self.libid
            .bind(
                first,
                proof(named("renamed"), id(1), 2000),
                Disclose::Text,
                U256::ZERO,
            )
            .await;
    }

    /// Pay `to` once, without waiting for the block anvil mines for it.
    async fn pay(&self, payer: Address, platform: B256, to: B256) {
        let amount = U256::from(3u64);
        let pending = self
            .libid
            .escrow
            .deposit(platform, to, self.libid.native, amount)
            .from(payer)
            .value(amount)
            .send()
            .await
            .expect("the payment is accepted");
        drop(pending);
    }

    /// Pay a waiting handle again and again until `stop`; how many times.
    async fn pay_until(&self, stop: &CancellationToken) -> u64 {
        let handle = x("two_paid".to_string());
        let (platform, to) = (handle.0.id(), self.libid.node(handle).await);
        let payer = self.node.accounts()[9];
        let mut paid = 0;
        while !stop.is_cancelled() {
            self.pay(payer, platform, to).await;
            paid += 1;
        }
        paid
    }
}

impl Running {
    async fn logged(&mut self, text: &str) {
        let name = &self.name;
        tokio::time::timeout(
            LOGGED_WITHIN,
            self.log
                .wait_for(|log| log.iter().any(|line| line.contains(text))),
        )
        .await
        .unwrap_or_else(|_| panic!("{name} did not log {text:?} in time"))
        .map(drop)
        .unwrap_or_else(|_| panic!("{name} exited without logging {text:?}"));
    }

    fn has_logged(&self, text: &str) -> bool {
        self.log.borrow().iter().any(|line| line.contains(text))
    }

    /// Stop it as a supervisor does. It replayed no chain another indexer ran
    /// before, and what it warned of is said.
    async fn stop(mut self) {
        assert!(
            self.child.try_wait().expect("its state").is_none(),
            "{} ended by itself",
            self.name
        );
        let mut kill = match self.program {
            Program::Released => {
                let mut kill = Command::new("docker");
                kill.args(["kill", "--signal", "TERM", &self.name]);
                kill
            }
            Program::Built => {
                let mut kill = Command::new("kill");
                kill.args([
                    "-TERM",
                    &self.child.id().expect("a running indexer").to_string(),
                ]);
                kill
            }
        };
        let sent = kill
            .stdout(Stdio::null())
            .status()
            .await
            .expect("kill runs");
        assert!(sent.success());
        let status = tokio::time::timeout(EXIT_WITHIN, self.child.wait())
            .await
            .expect("the indexer stops in time")
            .expect("its exit status");
        assert!(status.success(), "{}: {status}", self.name);
        assert!(
            !self.has_logged(REPLAYED) || self.has_logged(UNINDEXED),
            "{} replayed",
            self.name
        );
        for line in self.log.borrow().iter() {
            if line.contains(" WARN ") || line.contains(" ERROR ") {
                say(format!("{:?} logged: {line}", self.program));
            }
        }
    }
}

/// Every table of `pool` equals an index of the same chains made by this
/// build alone in a new database.
async fn equals_a_fresh_index(pool: &PgPool, chains: [&Chain; 2], when: &str) {
    for chain in chains {
        chain.caught_up(pool).await;
    }
    let fresh = OwnDatabase::open("two_releases_fresh").await;
    let fresh_pool = fresh.pool().await;
    for chain in chains {
        let mut index = chain.index(Program::Built, &fresh.url());
        index.logged(STARTED).await;
        let through = chain.head().await - 1;
        ChainWatch::new(&fresh_pool, &chain.store(&fresh_pool))
            .await
            .cursor_at(through)
            .await;
        index.stop().await;
    }
    Derived::of(pool)
        .await
        .assert_equals(&Derived::of(&fresh_pool).await);
    fresh_pool.close().await;
    fresh.close().await;
    say(format!("{when}: equals a fresh index"));
}

/// How long `007` took to apply, its waits included, as sqlx recorded it.
async fn migration_took(pool: &PgPool) -> Duration {
    let nanoseconds: i64 = sqlx::query_scalar(
        "SELECT execution_time FROM _sqlx_migrations WHERE version = 7 AND success",
    )
    .fetch_one(pool)
    .await
    .expect("007 is applied");
    Duration::from_nanos(nanoseconds as u64)
}

/// The blocks `chain`'s undo covers, from the first.
async fn undo_from(pool: &PgPool, chain: &Chain) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT min(from_block) FROM names.undo_windows WHERE chain_id = $1",
    )
    .bind(chain.id as i64)
    .fetch_one(pool)
    .await
    .expect("the undo's windows")
}

/// The longest time between two commits of `chain` until `stop`.
async fn longest_gap(chain: &Chain, pool: &PgPool, stop: &CancellationToken) -> Duration {
    let mut watch = ChainWatch::new(pool, &chain.store(pool)).await;
    let (mut last, mut longest) = (Instant::now(), Duration::ZERO);
    loop {
        tokio::select! {
            () = stop.cancelled() => return longest,
            _ = watch.next() => {
                longest = longest.max(last.elapsed());
                last = Instant::now();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_releases_share_a_database_forward_and_back() {
    let mut moved = Chain::start(MOVED).await;
    let mut stays = Chain::start(STAYS).await;
    let database = OwnDatabase::open("two_releases").await;
    let (url, pool) = (database.url(), database.pool().await);

    // Both on 0.20.1.
    let mut old = moved.index(Program::Released, &url);
    old.logged(STARTED).await;
    let mut beside = stays.index(Program::Released, &url);
    beside.logged(STARTED).await;
    moved.round(0).await;
    stays.round(0).await;
    moved.caught_up(&pool).await;
    stays.caught_up(&pool).await;

    // One moves to this build while the other writes.
    old.stop().await;
    let written = CancellationToken::new();
    let (paid, gap, mut new) = tokio::join!(
        stays.pay_until(&written),
        longest_gap(&stays, &pool, &written),
        async {
            let mut new = moved.index(Program::Built, &url);
            new.logged(STARTED).await;
            moved.round(1).await;
            moved.caught_up(&pool).await;
            written.cancel();
            new
        }
    );
    say(format!(
        "007 took {:?} while the other chain took {paid} payments, its longest gap {gap:?}",
        migration_took(&pool).await
    ));
    equals_a_fresh_index(&pool, [&moved, &stays], "0.21.0 beside 0.20.1").await;
    assert!(undo_from(&pool, &moved).await.is_some());
    assert_eq!(undo_from(&pool, &stays).await, None);

    // A reorg of the moved chain goes by the undo, beside 0.20.1.
    let fork = moved.head().await + 1;
    let payer = moved.node.accounts()[9];
    for amount in [11, 12, 13] {
        moved
            .libid
            .deposit(payer, x("two_removed".to_string()), amount)
            .await;
    }
    moved.caught_up(&pool).await;
    let removed = moved.head().await - fork + 1;
    let provider = &moved.node.provider;
    provider
        .anvil_rollback(Some(removed))
        .await
        .expect("the blocks go");
    moved.mine(removed + 2).await;
    new.logged("rolling back by the undo").await;
    equals_a_fresh_index(&pool, [&moved, &stays], "after a reorg of the moved chain")
        .await;

    // Back to 0.20.1.
    new.stop().await;
    let mut old = moved.index(Program::Released, &url);
    old.logged(STARTED).await;
    moved.round(2).await;
    stays.round(1).await;
    equals_a_fresh_index(&pool, [&moved, &stays], "back on 0.20.1").await;
    old.stop().await;
    let left_at = moved.head().await as i64 - 1;

    // And to this build again, which drops the undo recorded before.
    let mut new = moved.index(Program::Built, &url);
    new.logged(STARTED).await;
    moved.round(3).await;
    equals_a_fresh_index(&pool, [&moved, &stays], "on 0.21.0 again").await;
    let from = undo_from(&pool, &moved).await.expect("an undo");
    assert!(
        from > left_at,
        "the undo starts at {from}, not above {left_at}"
    );

    // The other chain follows.
    beside.stop().await;
    let mut beside = stays.index(Program::Built, &url);
    beside.logged(STARTED).await;
    stays.round(2).await;
    equals_a_fresh_index(&pool, [&moved, &stays], "both on 0.21.0").await;
    new.stop().await;
    beside.stop().await;

    pool.close().await;
    database.close().await;
}

/// `007` against 0.20.1 catching up over 3,000 payments, 100 a window.
#[tokio::test(flavor = "multi_thread")]
async fn the_migration_waits_for_a_window_of_the_released_indexer() {
    let moved = Chain::start(MOVED + 10).await;
    let stays = Chain::start(STAYS + 10).await;
    let handle = x("two_paid".to_string());
    let (platform, to) = (handle.0.id(), stays.libid.node(handle).await);
    let payer = stays.node.accounts()[9];
    for _ in 0..3000 {
        stays.pay(payer, platform, to).await;
    }

    for run in 1..=5 {
        let database = OwnDatabase::open("two_releases_wait").await;
        let (url, pool) = (database.url(), database.pool().await);
        let mut old = moved.index(Program::Released, &url);
        old.logged(STARTED).await;
        moved.caught_up(&pool).await;
        old.stop().await;

        let beside = stays.index(Program::Released, &url);
        let mut watch = ChainWatch::new(&pool, &stays.store(&pool)).await;
        watch.cursor_at(200).await;
        let done = CancellationToken::new();
        let (gap, (new, at)) = tokio::join!(longest_gap(&stays, &pool, &done), async {
            let mut new = moved.index(Program::Built, &url);
            new.logged(STARTED).await;
            let state = stays.store(&pool).state().await.expect("the chain's row");
            stays.caught_up(&pool).await;
            done.cancel();
            (new, state.position().cursor)
        });
        say(format!(
            "run {run}: 007 took {:?} with the other chain at block {at:?} of {}, its longest gap {gap:?}",
            migration_took(&pool).await,
            stays.head().await
        ));
        if run == 5 {
            equals_a_fresh_index(&pool, [&moved, &stays], "after the catch-up").await;
        }
        new.stop().await;
        beside.stop().await;
        pool.close().await;
        database.close().await;
    }
}
