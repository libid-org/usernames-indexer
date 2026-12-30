//! When the loop polls next. Without a renewal time that is one poll
//! interval after the last poll. With one, a subscription to the watched
//! contracts' logs stands on the endpoint's WebSocket: a log wakes the loop,
//! which polls every interval until the log's block is indexed, and each
//! renewal of the subscription is followed by a poll. The subscription says
//! only when to poll: every event is read by the poll's `eth_getLogs`.

use std::{
    future::pending,
    time::Duration,
};

use alloy::{
    primitives::Address,
    providers::{
        Provider,
        RootProvider,
    },
    pubsub::{
        ConnectionHandle,
        PubSubConnect,
        Subscription,
    },
    rpc::{
        client::ClientBuilder,
        types::{
            Filter,
            Log,
        },
    },
    transports::{
        ws::WsConnect,
        TransportErrorKind,
        TransportResult,
    },
};
use anyhow::Context;
use tokio::{
    sync::broadcast::error::TryRecvError,
    task::{
        JoinError,
        JoinSet,
    },
    time::{
        sleep_until,
        timeout,
        Instant,
    },
};
use tokio_util::sync::CancellationToken;

use super::{
    deadline::Unanswered,
    IndexerConfig,
    RpcUrl,
};
use crate::db::ChainWriter;

/// Logs the subscription holds while a poll runs. Past it the stream reports
/// an overflow, which ends the subscription as a lost connection does.
const STREAM_CAPACITY: usize = 1024;

/// What decides when the loop polls next. It outlives a session, so a poll
/// that failed keeps the subscription and the block it waits for.
pub(super) struct LogWatch<'a> {
    writer: &'a ChainWriter,
    rpc: &'a RpcUrl,
    config: &'a IndexerConfig,
    link: Link,
    /// The subscription being opened, at most one, beside the polls.
    opening: JoinSet<anyhow::Result<Standing>>,
    /// When the last opening started.
    tried: Option<Instant>,
    awaited: Option<Awaited>,
    /// When the loop stops polling for the rollback of a reorg that a log told
    /// of; the endpoint polled may trail the one that told.
    reorg_until: Option<Instant>,
    /// The head the socket named once its subscription stood, awaited with the
    /// next poll's own: what stood before that subscription did not tell of
    /// every log until then, so events may lie between that poll's target and
    /// either head.
    awaits_head: Option<u64>,
}

/// Where the subscription stands.
enum Link {
    /// None was opened yet.
    Down,
    /// The last opening failed.
    Refused,
    /// The one that stood ended by itself.
    Lost,
    /// One stands.
    Up(Standing),
}

/// A standing subscription and the connection that carries it.
struct Standing {
    logs: Subscription<Log>,
    connection: RootProvider,
    /// The contracts it names.
    watched: Vec<Address>,
    /// The chain's head as the socket named it after subscribing.
    head: u64,
}

/// The newest block that is known to matter and not indexed: past the indexed
/// ones, or one of theirs that a reorg replaced.
struct Awaited {
    block: u64,
    /// When the loop stops polling for it: a log may name a block the chain
    /// never confirms.
    until: Instant,
}

/// How a poll ended.
#[derive(Clone, Copy)]
pub(super) struct Polled {
    /// The block the index stands at, after a rollback too.
    pub(super) through: u64,
    /// The head it read.
    pub(super) head: u64,
    /// Whether the poll did all it had to; the next one follows after a poll
    /// interval otherwise.
    pub(super) settled: bool,
    /// Whether it rolled the chain back.
    pub(super) rolled_back: bool,
}

impl<'a> LogWatch<'a> {
    /// The watch of `config`'s contracts on `rpc`, with no subscription yet.
    pub(super) fn new(
        writer: &'a ChainWriter,
        rpc: &'a RpcUrl,
        config: &'a IndexerConfig,
    ) -> Self {
        Self {
            writer,
            rpc,
            config,
            link: Link::Down,
            opening: JoinSet::new(),
            tried: None,
            awaited: None,
            reorg_until: None,
            awaits_head: None,
        }
    }

    /// Wait for the next poll after one that ended as `polled`, with a
    /// subscription to the logs of `watched` opened, and renewed when due.
    /// With no poll due while a subscription stands, the report of the last
    /// one is renewed: the socket answers its pings, or the subscription
    /// ends. `false` when cancelled first.
    pub(super) async fn wait(
        &mut self,
        polled: Polled,
        watched: &[Address],
        cancel: &CancellationToken,
    ) -> bool {
        let now = Instant::now();
        let interval = now + self.config.poll_interval;
        self.reorg_until = self
            .reorg_until
            .filter(|until| !polled.rolled_back && *until > now);
        // Until the rollback the index stands on the old fork: a block it
        // reached there says nothing of the new fork's.
        let replaced = self.reorg_until.is_some();
        self.awaited = self.awaited.take().filter(|awaited| {
            (replaced || awaited.block > polled.through) && awaited.until > now
        });
        if let Some(head) = self.awaits_head.take() {
            let head = head.max(polled.head);
            if head > polled.through {
                self.wait_for(head);
            }
        }
        let polls = !polled.settled
            || self.awaited.is_some()
            || self.reorg_until.is_some()
            || !matches!(self.link, Link::Up(_));
        let mut next = polls.then_some(interval);
        loop {
            let renewal = self.renewal(watched);
            let report = next
                .is_none()
                .then(|| Instant::now() + self.config.stale_after / 3);
            // Logs before the timers: one that came is never left for the
            // next poll.
            tokio::select! {
                biased;
                () = cancel.cancelled() => return false,
                Some(opened) = self.opening.join_next() => {
                    self.opened(opened, polled.through).await;
                    next = Some(interval);
                }
                log = self.link.next() => match log {
                    Ok(log) => {
                        let at = self.note(&log, polled.through, interval).await;
                        next = Some(next.map_or(at, |next| next.min(at)));
                    }
                    Err(error) => {
                        self.lost(&error);
                        next = Some(interval);
                    }
                },
                () = Self::at(next) => return true,
                () = Self::at(renewal) => self.open(watched),
                () = Self::at(report) => {
                    self.writer.touch_chain_target(self.config.stale_after).await;
                }
            }
        }
    }

    /// `at`, or never.
    async fn at(at: Option<Instant>) {
        match at {
            Some(at) => sleep_until(at).await,
            None => pending().await,
        }
    }

    /// When the next subscription is to be opened: a renewal time after the
    /// last opening started, or a poll interval after it when the connection
    /// was lost or the watched contracts changed. `None` while one is being
    /// opened, and without a renewal time.
    fn renewal(&self, watched: &[Address]) -> Option<Instant> {
        let renewal = self.config.subscription_renewal?;
        if !self.opening.is_empty() {
            return None;
        }
        let Some(tried) = self.tried else {
            return Some(Instant::now());
        };
        let after = match &self.link {
            Link::Lost => self.config.poll_interval,
            Link::Up(standing) if standing.watched != watched => {
                self.config.poll_interval
            }
            Link::Up(_) | Link::Down | Link::Refused => renewal,
        };
        Some(tried + after)
    }

    /// Open a subscription to the logs of `watched` beside the loop.
    fn open(&mut self, watched: &[Address]) {
        self.tried = Some(Instant::now());
        let opening = Standing::open(self.rpc.clone(), watched.to_vec());
        let patience = self.config.patience();
        self.opening.spawn(async move {
            timeout(patience, opening)
                .await
                .map_err(|_| Unanswered(patience))?
        });
    }

    /// Take over an opened subscription in place of the one that stood,
    /// whose unread logs are noted first; or, when the opening failed, stand
    /// without one. The next head is awaited unless the one that stood named
    /// the same contracts and was read to its end unbroken.
    async fn opened(
        &mut self,
        opened: Result<anyhow::Result<Standing>, JoinError>,
        through: u64,
    ) {
        let link = match opened.context("the opening ended").flatten() {
            Ok(standing) => Link::Up(standing),
            Err(error) => {
                // Said once: an endpoint without subscriptions refuses each.
                if !matches!(self.link, Link::Refused) {
                    let error = self.rpc.redact(&error);
                    tracing::warn!(%error, "no log subscription; polling every POLL_INTERVAL");
                }
                Link::Refused
            }
        };
        let told = match std::mem::replace(&mut self.link, link) {
            Link::Up(old) => {
                let same =
                    matches!(&self.link, Link::Up(new) if new.watched == old.watched);
                self.drain(old, through).await && same
            }
            Link::Down | Link::Refused | Link::Lost => false,
        };
        self.awaits_head = (!told).then_some(match &self.link {
            Link::Up(standing) => standing.head,
            Link::Down | Link::Refused | Link::Lost => through,
        });
    }

    /// Note the unread logs of `old` and close its connection, which ends
    /// its subscription. Whether it told of every log until now: a stream
    /// that closed, overflowed or pushed something unreadable may lack some.
    async fn drain(&mut self, old: Standing, through: u64) -> bool {
        let Standing {
            mut logs,
            connection,
            ..
        } = old;
        let now = Instant::now();
        let told = loop {
            match logs.try_recv_result() {
                Ok(Ok(log)) => {
                    self.note(&log, through, now).await;
                }
                Err(TryRecvError::Empty) => break true,
                Ok(Err(_)) | Err(TryRecvError::Closed | TryRecvError::Lagged(_)) => {
                    break false
                }
            }
        };
        drop(connection);
        told
    }

    /// The subscription ended by itself, with `error`.
    fn lost(&mut self, error: &anyhow::Error) {
        let error = self.rpc.redact(error);
        tracing::warn!(%error, "the log subscription ended; opening another");
        self.link = Link::Lost;
    }

    /// Take up `log` over an index that stands at `through`, and when to
    /// poll for it. One past `through` is awaited, from a poll interval from
    /// now on, since its block is yet to be confirmed. One at or below it, or
    /// one its chain removed, may tell of a reorg: polled for at `interval`,
    /// which has passed unless the last poll just ended, and where it tells
    /// against the indexed blocks, every interval until they are rolled back.
    /// The block of the new fork that such a log stands in is awaited too.
    async fn note(&mut self, log: &Log, through: u64, interval: Instant) -> Instant {
        let Some(block) = log
            .block_number
            .filter(|block| *block > through && !log.removed)
        else {
            if self.tells_of_reorg(log, through).await {
                self.reorg_until = Some(Instant::now() + self.renewal_time());
                if let Some(block) = log.block_number.filter(|_| !log.removed) {
                    self.wait_for(block);
                }
            }
            return interval;
        };
        self.wait_for(block);
        Instant::now() + self.config.poll_interval
    }

    /// Whether `log` tells against the blocks indexed through `through`: it
    /// left a block they still hold, or stands in one of another hash than
    /// theirs. One in a block whose hash is not kept, or whose kept hash does
    /// not read, may.
    async fn tells_of_reorg(&self, log: &Log, through: u64) -> bool {
        let Some(block) = log.block_number.filter(|block| *block <= through) else {
            return false;
        };
        let kept = match self.writer.kept_blocks().await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::warn!(%error, "the kept block hashes unread; a log counts as a reorg's");
                return true;
            }
        };
        let kept = kept.iter().find(|kept| kept.number() == Ok(block));
        kept.is_none_or(|kept| (Some(kept.block_hash) == log.block_hash) == log.removed)
    }

    /// How long the loop polls for what a log told of.
    fn renewal_time(&self) -> Duration {
        self.config.subscription_renewal.unwrap_or_default()
    }

    /// Poll every interval until `block` is indexed, for one renewal time
    /// from now at most.
    fn wait_for(&mut self, block: u64) {
        let renewal = self.renewal_time();
        self.awaited = Some(Awaited {
            block: self
                .awaited
                .as_ref()
                .map_or(block, |awaited| awaited.block.max(block)),
            until: Instant::now() + renewal,
        });
    }
}

impl Link {
    /// The next log of the standing subscription; without one, never. A
    /// stream that closed, overflowed or pushed something unreadable is an
    /// error: logs may be missing from it.
    async fn next(&mut self) -> anyhow::Result<Log> {
        let Self::Up(standing) = self else {
            return pending().await;
        };
        standing
            .logs
            .recv_result()
            .await
            .context("the stream of logs ended")?
            .context("the stream pushed something that is not a log")
    }
}

impl Standing {
    /// Subscribe to the logs of `watched` on a connection of its own to
    /// `rpc`'s WebSocket. The endpoint pushes every log from here on.
    async fn open(rpc: RpcUrl, watched: Vec<Address>) -> anyhow::Result<Self> {
        let socket = WsConnect::new(rpc.websocket()).with_max_retries(1);
        let client = ClientBuilder::default()
            .pubsub(Unretried(socket))
            .await
            .context("the WebSocket")?;
        let connection = RootProvider::new(client);
        let logs = connection
            .subscribe_logs(&Filter::new().address(watched.clone()))
            .channel_size(STREAM_CAPACITY)
            .await
            .context("eth_subscribe")?;
        // After subscribing: a log of a later block is pushed, and one up to
        // this block may lie past what the polled endpoint holds.
        let head = connection
            .get_block_number()
            .await
            .context("the head over the WebSocket")?;
        Ok(Self {
            logs,
            connection,
            watched,
            head,
        })
    }
}

/// A WebSocket that stays down once it drops. alloy opens a dropped socket
/// again and subscribes on it without telling the subscriber; refused, it
/// closes the stream, and the loop opens another and polls.
#[derive(Clone)]
struct Unretried(WsConnect);

impl PubSubConnect for Unretried {
    fn is_local(&self) -> bool {
        self.0.is_local()
    }

    async fn connect(&self) -> TransportResult<ConnectionHandle> {
        self.0.connect().await
    }

    async fn try_reconnect(&self) -> TransportResult<ConnectionHandle> {
        Err(TransportErrorKind::backend_gone())
    }
}
