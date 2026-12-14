//! Central market-data topic hub.
//!
//! A single actor owns topic sequence numbers, fixed rings, snapshot state,
//! refcounted upstream interests, bar builders, and status fan-out. Keeping
//! this state in one task avoids data races and makes live/backfill ordering
//! deterministic.

use crate::bar_builder::{BarBuilder, BarBuilderEvent};
use crate::metrics::{Metrics, now_unix_ms};
use crate::nats::{FirehoseInput, NatsPublisher};
use crate::upstream::{MarketEvent, SubscriptionMatrix, UpstreamChannel};
use digitrade_proto::{
    Bar, BarStatus, DeltaPayload, DepthLevel, DepthSnapshot, Envelope, FeedState, Quote,
    ServerMessage, SnapshotPayload, Topic, TopicKind, Trade, parse_topic,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, RwLock};
use tokio::sync::{broadcast, mpsc, oneshot};

const TRADE_SNAPSHOT_LIMIT: usize = 128;
const CLOSED_BAR_SNAPSHOT_LIMIT: usize = 512;
const DEPTH_SIDE_LIMIT: usize = 200;
const DEPTH_SNAPSHOT_LIMIT: usize = 40;
const INTERNAL_CLIENT_ID: u64 = 0;

pub trait SubscriptionControl: Send + Sync {
    fn set_desired(&self, desired: SubscriptionMatrix);
}

impl SubscriptionControl for crate::upstream::UpstreamHandle {
    fn set_desired(&self, desired: SubscriptionMatrix) {
        crate::upstream::UpstreamHandle::set_desired(self, desired);
    }
}

#[derive(Clone, Debug)]
pub struct BackfillRequest {
    pub symbol: String,
    pub timeframe: String,
    pub generation: u64,
    pub lookback_minutes: u32,
    pub end_ms: i64,
    pub page_limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillOutcome {
    pub generation: u64,
    pub result: Result<usize, String>,
}

#[derive(Debug)]
pub struct SubscriptionPlan {
    pub snapshot: Option<Arc<ServerMessage>>,
    pub missed: Vec<Arc<ServerMessage>>,
    pub receiver: broadcast::Receiver<Arc<ServerMessage>>,
    pub baseline_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribeStartOutcome {
    pub backfill_generation: Option<u64>,
    pub already_subscribed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HubError {
    InvalidTopic(String),
    Unsupported(String),
    NotSubscribed,
    QueueClosed,
}

impl fmt::Display for HubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HubError::InvalidTopic(message) => write!(f, "invalid topic: {message}"),
            HubError::Unsupported(message) => write!(f, "unsupported topic: {message}"),
            HubError::NotSubscribed => f.write_str("client is not subscribed to topic"),
            HubError::QueueClosed => f.write_str("hub queue closed"),
        }
    }
}

impl std::error::Error for HubError {}

type HubResult<T> = Result<T, HubError>;

enum HubCommand {
    SubscribeStart {
        client_id: u64,
        topic: Topic,
        reply: oneshot::Sender<HubResult<SubscribeStartOutcome>>,
    },
    AwaitBackfill {
        topic: Topic,
        generation: u64,
        reply: oneshot::Sender<BackfillOutcome>,
    },
    SubscribeFinish {
        client_id: u64,
        topic: Topic,
        resume_from: Option<u64>,
        reply: oneshot::Sender<HubResult<SubscriptionPlan>>,
    },
    Resnapshot {
        topic: Topic,
        reply: oneshot::Sender<HubResult<Arc<ServerMessage>>>,
    },
    Unsubscribe {
        client_id: u64,
        topic: Topic,
        reply: oneshot::Sender<HubResult<()>>,
    },
    Disconnect {
        client_id: u64,
        reply: oneshot::Sender<()>,
    },
    BackfillComplete {
        topic: Topic,
        outcome: BackfillOutcome,
        bars: Vec<Bar>,
    },
    PublishStatus {
        feed: String,
        state: FeedState,
        detail: String,
    },
    RepublishFeedStatuses,
    Shutdown,
}

#[derive(Clone)]
pub struct HubHandle {
    commands: mpsc::Sender<HubCommand>,
    status_tx: broadcast::Sender<Arc<ServerMessage>>,
}

impl HubHandle {
    async fn send_command<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<T>) -> HubCommand,
    ) -> HubResult<T> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(build(tx))
            .await
            .map_err(|_| HubError::QueueClosed)?;
        rx.await.map_err(|_| HubError::QueueClosed)
    }

    pub async fn subscribe_start(
        &self,
        client_id: u64,
        topic: Topic,
    ) -> HubResult<SubscribeStartOutcome> {
        self.send_command(|reply| HubCommand::SubscribeStart {
            client_id,
            topic,
            reply,
        })
        .await?
    }

    pub async fn await_backfill(&self, topic: Topic, generation: u64) -> BackfillOutcome {
        let (tx, rx) = oneshot::channel();
        if self
            .commands
            .send(HubCommand::AwaitBackfill {
                topic,
                generation,
                reply: tx,
            })
            .await
            .is_err()
        {
            return BackfillOutcome {
                generation,
                result: Err("hub closed".into()),
            };
        }
        rx.await.unwrap_or(BackfillOutcome {
            generation,
            result: Err("hub closed".into()),
        })
    }

    pub async fn subscribe_finish(
        &self,
        client_id: u64,
        topic: Topic,
        resume_from: Option<u64>,
    ) -> HubResult<SubscriptionPlan> {
        self.send_command(|reply| HubCommand::SubscribeFinish {
            client_id,
            topic,
            resume_from,
            reply,
        })
        .await?
    }

    pub async fn resnapshot(&self, topic: Topic) -> HubResult<Arc<ServerMessage>> {
        self.send_command(|reply| HubCommand::Resnapshot { topic, reply })
            .await?
    }

    pub async fn unsubscribe(&self, client_id: u64, topic: Topic) -> HubResult<()> {
        self.send_command(|reply| HubCommand::Unsubscribe {
            client_id,
            topic,
            reply,
        })
        .await?
    }

    pub async fn disconnect(&self, client_id: u64) {
        let (tx, rx) = oneshot::channel();
        if self
            .commands
            .send(HubCommand::Disconnect {
                client_id,
                reply: tx,
            })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    pub async fn backfill_complete(&self, topic: Topic, outcome: BackfillOutcome, bars: Vec<Bar>) {
        let _ = self
            .commands
            .send(HubCommand::BackfillComplete {
                topic,
                outcome,
                bars,
            })
            .await;
    }

    pub async fn publish_status(&self, feed: String, state: FeedState, detail: String) {
        let _ = self
            .commands
            .send(HubCommand::PublishStatus {
                feed,
                state,
                detail,
            })
            .await;
    }

    pub async fn republish_feed_statuses(&self) {
        let _ = self.commands.send(HubCommand::RepublishFeedStatuses).await;
    }

    pub async fn shutdown(&self) {
        let _ = self.commands.send(HubCommand::Shutdown).await;
    }

    pub fn subscribe_status(&self) -> broadcast::Receiver<Arc<ServerMessage>> {
        self.status_tx.subscribe()
    }
}

#[derive(Clone, Debug, Default)]
pub struct FeedHealth {
    pub state: Option<FeedState>,
    pub detail: String,
    pub last_data_ms: i64,
    pub last_status_ms: i64,
}

pub type FeedHealthRegistry = Arc<RwLock<HashMap<String, FeedHealth>>>;

pub fn new_feed_health_registry() -> FeedHealthRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

pub struct Hub {
    handle: HubHandle,
    event_tx: mpsc::Sender<MarketEvent>,
}

impl Hub {
    pub fn spawn(
        ring_capacity: usize,
        broadcast_capacity: usize,
        backfill_minutes: u32,
        backfill_page_limit: usize,
        bar_grace_ms: u64,
        control: Arc<dyn SubscriptionControl>,
        firehose: Option<Arc<NatsPublisher>>,
        recorder: Option<mpsc::Sender<MarketEvent>>,
        backfill_tx: Option<mpsc::Sender<BackfillRequest>>,
        feed_health: FeedHealthRegistry,
        metrics: Arc<Metrics>,
    ) -> Self {
        let (command_tx, command_rx) = mpsc::channel(1024);
        let (event_tx, event_rx) = mpsc::channel(8192);
        let (status_tx, _) = broadcast::channel(256);
        let handle = HubHandle {
            commands: command_tx,
            status_tx,
        };
        let actor = HubActor {
            topics: HashMap::new(),
            interest: HashMap::new(),
            builders: HashMap::new(),
            backfills: HashMap::new(),
            next_backfill_generation: 1,
            ring_capacity: ring_capacity.max(8),
            broadcast_capacity: broadcast_capacity.max(8),
            backfill_minutes,
            backfill_page_limit,
            bar_grace_ms,
            control,
            firehose,
            recorder,
            backfill_tx,
            feed_health,
            metrics,
            status_seq: HashMap::new(),
            status_tx: handle.status_tx.clone(),
        };
        let handle_clone = handle.clone();
        tokio::spawn(async move {
            actor.run(command_rx, event_rx).await;
        });
        let _ = handle_clone;
        Self { handle, event_tx }
    }

    pub fn handle(&self) -> HubHandle {
        self.handle.clone()
    }

    pub fn upstream_sender(&self) -> mpsc::Sender<MarketEvent> {
        self.event_tx.clone()
    }
}

struct TopicState {
    topic: Topic,
    seq: u64,
    ring: VecDeque<Arc<ServerMessage>>,
    broadcast: broadcast::Sender<Arc<ServerMessage>>,
    snapshot: SnapshotState,
    clients: HashSet<u64>,
}

impl TopicState {
    fn new(topic: Topic, broadcast_capacity: usize) -> Self {
        let (broadcast, _) = broadcast::channel(broadcast_capacity);
        Self {
            topic,
            seq: 0,
            ring: VecDeque::new(),
            broadcast,
            snapshot: SnapshotState::default(),
            clients: HashSet::new(),
        }
    }
}

#[derive(Default)]
struct SnapshotState {
    bars: BTreeMap<i64, Bar>,
    forming_bar: Option<Bar>,
    trades: VecDeque<Trade>,
    quote: Option<Quote>,
    depth: DepthBook,
}

impl SnapshotState {
    fn payload(&self, kind: TopicKind) -> SnapshotPayload {
        let mut payload = SnapshotPayload::default();
        match kind {
            TopicKind::Bars => {
                payload.bars = self.bars.values().copied().collect();
                payload.forming_bar = self.forming_bar;
            }
            TopicKind::Trades => {
                payload.trades = self.trades.iter().cloned().collect();
            }
            TopicKind::Quotes => {
                payload.quote = self.quote.clone();
            }
            TopicKind::Depth => {
                payload.depth = Some(self.depth.snapshot(DEPTH_SNAPSHOT_LIMIT));
            }
        }
        payload
    }
}

#[derive(Default)]
struct DepthBook {
    bids: Vec<DepthLevel>,
    asks: Vec<DepthLevel>,
}

impl DepthBook {
    fn apply(&mut self, bids: &[DepthLevel], asks: &[DepthLevel], reset: bool) {
        if reset {
            self.bids.clear();
            self.asks.clear();
        }
        apply_side(&mut self.bids, bids, true);
        apply_side(&mut self.asks, asks, false);
    }

    fn snapshot(&self, limit: usize) -> DepthSnapshot {
        DepthSnapshot {
            bids: self.bids.iter().take(limit).cloned().collect(),
            asks: self.asks.iter().take(limit).cloned().collect(),
        }
    }
}

fn apply_side(side: &mut Vec<DepthLevel>, updates: &[DepthLevel], descending: bool) {
    for update in updates {
        if !update.price.is_finite()
            || update.price <= 0.0
            || !update.size.is_finite()
            || update.size < 0.0
        {
            continue;
        }
        if let Some(existing) = side
            .iter_mut()
            .find(|level| level.price.total_cmp(&update.price).is_eq())
        {
            if update.size == 0.0 {
                existing.size = 0.0;
            } else {
                *existing = update.clone();
            }
        } else if update.size > 0.0 {
            side.push(update.clone());
        }
        side.retain(|level| level.size > 0.0);
    }
    side.sort_by(|a, b| {
        if descending {
            b.price.total_cmp(&a.price)
        } else {
            a.price.total_cmp(&b.price)
        }
    });
    side.truncate(DEPTH_SIDE_LIMIT);
}

#[derive(PartialEq, Eq)]
enum BackfillStatus {
    Running,
    Done,
    Failed,
}

struct BackfillEntry {
    status: BackfillStatus,
    generation: u64,
    result: Result<usize, String>,
    waiters: Vec<oneshot::Sender<BackfillOutcome>>,
}

struct HubActor {
    topics: HashMap<Topic, TopicState>,
    interest: HashMap<(UpstreamChannel, String), usize>,
    builders: HashMap<(String, String), BarBuilder>,
    backfills: HashMap<Topic, BackfillEntry>,
    next_backfill_generation: u64,
    ring_capacity: usize,
    broadcast_capacity: usize,
    backfill_minutes: u32,
    backfill_page_limit: usize,
    bar_grace_ms: u64,
    control: Arc<dyn SubscriptionControl>,
    firehose: Option<Arc<NatsPublisher>>,
    recorder: Option<mpsc::Sender<MarketEvent>>,
    backfill_tx: Option<mpsc::Sender<BackfillRequest>>,
    feed_health: FeedHealthRegistry,
    metrics: Arc<Metrics>,
    status_seq: HashMap<String, u64>,
    status_tx: broadcast::Sender<Arc<ServerMessage>>,
}

impl HubActor {
    async fn run(
        mut self,
        mut commands: mpsc::Receiver<HubCommand>,
        mut events: mpsc::Receiver<MarketEvent>,
    ) {
        loop {
            tokio::select! {
                biased;
                command = commands.recv() => {
                    match command {
                        Some(HubCommand::Shutdown) | None => break,
                        Some(command) => self.handle_command(command),
                    }
                }
                event = events.recv() => {
                    match event {
                        Some(event) => self.handle_event(event),
                        None => {
                            // Upstream producers may come and go; commands own shutdown.
                        }
                    }
                }
            }
        }
        tracing::info!("market-data hub stopped");
    }

    fn handle_command(&mut self, command: HubCommand) {
        match command {
            HubCommand::SubscribeStart {
                client_id,
                topic,
                reply,
            } => {
                let _ = reply.send(self.subscribe_start(client_id, topic));
            }
            HubCommand::AwaitBackfill {
                topic,
                generation,
                reply,
            } => {
                self.await_backfill(topic, generation, reply);
            }
            HubCommand::SubscribeFinish {
                client_id,
                topic,
                resume_from,
                reply,
            } => {
                let _ = reply.send(self.subscribe_finish(client_id, &topic, resume_from));
            }
            HubCommand::Resnapshot { topic, reply } => {
                let _ = reply.send(self.resnapshot(&topic));
            }
            HubCommand::Unsubscribe {
                client_id,
                topic,
                reply,
            } => {
                let _ = reply.send(self.unsubscribe(client_id, &topic));
            }
            HubCommand::Disconnect { client_id, reply } => {
                self.disconnect(client_id);
                let _ = reply.send(());
            }
            HubCommand::BackfillComplete {
                topic,
                outcome,
                bars,
            } => {
                self.backfill_complete(topic, outcome, bars);
            }
            HubCommand::PublishStatus {
                feed,
                state,
                detail,
            } => {
                self.publish_status(&feed, state, &detail);
            }
            HubCommand::RepublishFeedStatuses => {
                self.republish_feed_statuses();
            }
            HubCommand::Shutdown => {}
        }
    }

    fn subscribe_start(
        &mut self,
        client_id: u64,
        topic: Topic,
    ) -> HubResult<SubscribeStartOutcome> {
        self.validate_topic(&topic)?;
        let state = self
            .topics
            .entry(topic.clone())
            .or_insert_with(|| TopicState::new(topic.clone(), self.broadcast_capacity));
        let already = !state.clients.insert(client_id);
        if !already {
            self.increment_interest(&topic);
        }
        if topic.kind == TopicKind::Bars {
            self.ensure_builder(&topic);
        }
        let backfill_generation = if topic.kind == TopicKind::Bars {
            Some(self.start_backfill(&topic))
        } else {
            None
        };
        Ok(SubscribeStartOutcome {
            backfill_generation,
            already_subscribed: already,
        })
    }

    fn validate_topic(&self, topic: &Topic) -> HubResult<()> {
        if topic.kind == TopicKind::Depth && !digitrade_core::model::is_crypto_symbol(&topic.symbol)
        {
            return Err(HubError::Unsupported(
                "equity depth is unavailable until the IBKR adapter (GW-08)".into(),
            ));
        }
        if topic.kind == TopicKind::Bars {
            let tf = topic.timeframe.as_deref().unwrap_or_default();
            if digitrade_proto::timeframe_seconds(tf).is_none() {
                return Err(HubError::InvalidTopic(format!("invalid timeframe {tf}")));
            }
        }
        Ok(())
    }

    fn await_backfill(
        &mut self,
        topic: Topic,
        generation: u64,
        reply: oneshot::Sender<BackfillOutcome>,
    ) {
        match self.backfills.get_mut(&topic) {
            Some(entry)
                if entry.generation == generation && entry.status == BackfillStatus::Running =>
            {
                entry.waiters.push(reply);
            }
            Some(entry) if entry.generation == generation => {
                let _ = reply.send(BackfillOutcome {
                    generation,
                    result: entry.result.clone(),
                });
            }
            _ => {
                let _ = reply.send(BackfillOutcome {
                    generation,
                    result: Ok(0),
                });
            }
        }
    }

    fn subscribe_finish(
        &mut self,
        client_id: u64,
        topic: &Topic,
        resume_from: Option<u64>,
    ) -> HubResult<SubscriptionPlan> {
        let Some(state) = self.topics.get_mut(topic) else {
            return Err(HubError::NotSubscribed);
        };
        if !state.clients.contains(&client_id) {
            return Err(HubError::NotSubscribed);
        }
        let receiver = state.broadcast.subscribe();
        let current_seq = state.seq;
        let snapshot_needed = match resume_from {
            None => true,
            Some(0) => true,
            Some(resume) if resume > current_seq => true,
            Some(resume) if resume == current_seq => false,
            Some(resume) => {
                let oldest = state.ring.front().map(|message| message.envelope().seq);
                !matches!(oldest, Some(oldest) if resume + 1 >= oldest)
            }
        };

        if snapshot_needed {
            let snapshot = Self::snapshot_message(state);
            return Ok(SubscriptionPlan {
                snapshot: Some(snapshot),
                missed: Vec::new(),
                receiver,
                baseline_seq: current_seq,
            });
        }

        let resume = resume_from.unwrap_or(0);
        let missed: Vec<_> = state
            .ring
            .iter()
            .filter(|message| message.envelope().seq > resume)
            .cloned()
            .collect();
        Ok(SubscriptionPlan {
            snapshot: None,
            missed,
            receiver,
            baseline_seq: current_seq.max(resume),
        })
    }

    fn resnapshot(&mut self, topic: &Topic) -> HubResult<Arc<ServerMessage>> {
        let Some(state) = self.topics.get_mut(topic) else {
            return Err(HubError::InvalidTopic("topic does not exist".into()));
        };
        Ok(Self::snapshot_message(state))
    }

    fn unsubscribe(&mut self, client_id: u64, topic: &Topic) -> HubResult<()> {
        let Some(state) = self.topics.get_mut(topic) else {
            return Err(HubError::NotSubscribed);
        };
        if !state.clients.remove(&client_id) {
            return Err(HubError::NotSubscribed);
        }
        self.decrement_interest(topic);
        Ok(())
    }

    fn disconnect(&mut self, client_id: u64) {
        let topics: Vec<Topic> = self
            .topics
            .iter()
            .filter(|(_, state)| state.clients.contains(&client_id))
            .map(|(topic, _)| topic.clone())
            .collect();
        for topic in topics {
            if let Some(state) = self.topics.get_mut(&topic) {
                state.clients.remove(&client_id);
            }
            self.decrement_interest(&topic);
        }
    }

    fn increment_interest(&mut self, topic: &Topic) {
        let Some(channel) = upstream_channel(topic.kind) else {
            return;
        };
        *self
            .interest
            .entry((channel, topic.symbol.clone()))
            .or_insert(0) += 1;
        self.publish_interest();
    }

    fn decrement_interest(&mut self, topic: &Topic) {
        let Some(channel) = upstream_channel(topic.kind) else {
            return;
        };
        let key = (channel, topic.symbol.clone());
        if let Some(count) = self.interest.get_mut(&key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.interest.remove(&key);
            }
        }
        self.publish_interest();
    }

    fn publish_interest(&self) {
        let mut matrix = SubscriptionMatrix::new();
        for ((channel, symbol), count) in &self.interest {
            if *count == 0 {
                continue;
            }
            matrix.entry(*channel).or_default().insert(symbol.clone());
        }
        self.control.set_desired(matrix);
    }

    fn ensure_builder(&mut self, topic: &Topic) {
        let Some(tf) = topic.timeframe.as_ref() else {
            return;
        };
        let Some(seconds) = digitrade_proto::timeframe_seconds(tf) else {
            return;
        };
        self.builders
            .entry((topic.symbol.clone(), tf.clone()))
            .or_insert_with(|| BarBuilder::new(seconds, self.bar_grace_ms));
    }

    fn start_backfill(&mut self, topic: &Topic) -> u64 {
        let generation = self.next_backfill_generation;
        self.next_backfill_generation += 1;
        let entry = self
            .backfills
            .entry(topic.clone())
            .or_insert(BackfillEntry {
                status: BackfillStatus::Running,
                generation,
                result: Ok(0),
                waiters: Vec::new(),
            });
        entry.status = BackfillStatus::Running;
        entry.generation = generation;
        entry.result = Ok(0);
        entry.waiters.clear();

        if let Some(backfill_tx) = &self.backfill_tx {
            let timeframe = topic.timeframe.clone().unwrap_or_default();
            let width = digitrade_proto::timeframe_seconds(&timeframe).unwrap_or(60) as i64;
            let now = now_unix_ms();
            let end_ms = (now / 1000).div_euclid(width) * width * 1000;
            let request = BackfillRequest {
                symbol: topic.symbol.clone(),
                timeframe,
                generation,
                lookback_minutes: self.backfill_minutes,
                end_ms,
                page_limit: self.backfill_page_limit,
            };
            if backfill_tx.try_send(request).is_err() {
                entry.status = BackfillStatus::Failed;
                entry.result = Err("backfill queue full".into());
            }
        } else {
            entry.status = BackfillStatus::Failed;
            entry.result = Err("backfill unavailable".into());
        }
        generation
    }

    fn backfill_complete(&mut self, topic: Topic, outcome: BackfillOutcome, bars: Vec<Bar>) {
        let Some(entry) = self.backfills.get_mut(&topic) else {
            return;
        };
        if entry.generation != outcome.generation {
            return;
        }
        entry.status = if outcome.result.is_ok() {
            BackfillStatus::Done
        } else {
            BackfillStatus::Failed
        };
        entry.result = outcome.result.clone();
        let waiters = std::mem::take(&mut entry.waiters);
        for waiter in waiters {
            let _ = waiter.send(outcome.clone());
        }

        if outcome.result.is_ok()
            && let Some(state) = self.topics.get_mut(&topic)
        {
            let mut merged = 0usize;
            for bar in bars {
                if !bar.valid() {
                    continue;
                }
                // Live handoff wins overlaps: the live builder may already
                // have a more current amended/forming bar for the edge.
                if state
                    .snapshot
                    .forming_bar
                    .is_some_and(|forming| forming.ts == bar.ts)
                {
                    continue;
                }
                state.snapshot.bars.entry(bar.ts).or_insert_with(|| {
                    merged += 1;
                    bar
                });
            }
            while state.snapshot.bars.len() > CLOSED_BAR_SNAPSHOT_LIMIT {
                state.snapshot.bars.pop_first();
            }
            self.metrics.add(
                "digigateway_backfill_bars_total",
                &[
                    ("symbol", &topic.symbol),
                    ("tf", topic.timeframe.as_deref().unwrap_or_default()),
                ],
                merged as u64,
            );
        }
    }

    fn handle_event(&mut self, event: MarketEvent) {
        if event.is_market_data() {
            self.record_market_data(event.feed());
        }
        if let Some(recorder) = &self.recorder
            && recorder.try_send(event.clone()).is_err()
        {
            self.metrics.inc("digigateway_recorder_drop_total", &[]);
        }
        match event {
            MarketEvent::Clock { feed, ts_ms } => self.handle_clock(feed, ts_ms),
            MarketEvent::Trade {
                symbol,
                price,
                size,
                ts_exchange,
                ts_recv,
                ..
            } => self.handle_trade(&symbol, price, size, ts_exchange, ts_recv),
            MarketEvent::Quote {
                symbol,
                bid,
                ask,
                bid_size,
                ask_size,
                ts_exchange,
                ts_recv,
                ..
            } => self.handle_quote(&symbol, bid, ask, bid_size, ask_size, ts_exchange, ts_recv),
            MarketEvent::Depth {
                symbol,
                update,
                ts_exchange,
                ts_recv,
                ..
            } => self.handle_depth(
                &symbol,
                &update.bids,
                &update.asks,
                update.reset,
                ts_exchange,
                ts_recv,
            ),
            MarketEvent::Status {
                feed,
                state,
                detail,
                ..
            } => self.publish_status(feed, state, &detail),
        }
    }

    fn record_market_data(&mut self, feed: &str) {
        let now = now_unix_ms();
        // Flowing market data is the definitive proof of feed health, so any
        // non-healthy state (Degraded, Stale, or Disconnected) transitions to
        // Recovered exactly once here. This must not depend on how the
        // degradation arose: the connection-limit path reports Degraded rather
        // than Stale, and consumers otherwise never learn that the feed is
        // healthy again.
        let was_unhealthy = if let Ok(mut health) = self.feed_health.write() {
            let entry = health.entry(feed.to_owned()).or_default();
            let was_unhealthy = matches!(
                entry.state,
                Some(FeedState::Degraded) | Some(FeedState::Stale) | Some(FeedState::Disconnected)
            );
            entry.last_data_ms = now;
            if was_unhealthy {
                entry.state = Some(FeedState::Recovered);
                entry.detail = "market data resumed".into();
                entry.last_status_ms = now;
            }
            was_unhealthy
        } else {
            false
        };
        if was_unhealthy {
            self.publish_status(feed, FeedState::Recovered, "market data resumed");
        }
    }

    fn handle_clock(&mut self, _feed: &str, ts_ms: i64) {
        let keys: Vec<_> = self.builders.keys().cloned().collect();
        for (symbol, tf) in keys {
            let events = {
                let Some(builder) = self.builders.get_mut(&(symbol.clone(), tf.clone())) else {
                    continue;
                };
                builder.advance_clock(ts_ms)
            };
            for event in events {
                self.emit_bar_event(&symbol, &tf, event, Some(ts_ms), now_unix_ms());
            }
        }
    }

    fn handle_trade(
        &mut self,
        symbol: &str,
        price: f64,
        size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) {
        if !price.is_finite() || price <= 0.0 || !size.is_finite() || size < 0.0 {
            self.metrics
                .inc("digigateway_invalid_trade_total", &[("symbol", symbol)]);
            return;
        }
        let topic_key = Topic {
            kind: TopicKind::Trades,
            symbol: symbol.to_owned(),
            timeframe: None,
        };
        {
            let state = self.ensure_topic(&topic_key);
            state.snapshot.trades.push_back(Trade { price, size });
            while state.snapshot.trades.len() > TRADE_SNAPSHOT_LIMIT {
                state.snapshot.trades.pop_front();
            }
        }
        self.publish_delta(
            &topic_key,
            DeltaPayload::Trade { price, size },
            ts_exchange,
            ts_recv,
        );
        self.publish_firehose(FirehoseInput::Trade {
            symbol: symbol.to_owned(),
            price,
            size,
            ts_exchange,
            ts_recv,
        });

        let tfs: Vec<String> = self
            .builders
            .keys()
            .filter(|(builder_symbol, _)| builder_symbol == symbol)
            .map(|(_, tf)| tf.clone())
            .collect();
        let Some(exchange_ms) = ts_exchange else {
            return;
        };
        for tf in tfs {
            let events = {
                let Some(builder) = self.builders.get_mut(&(symbol.to_owned(), tf.clone())) else {
                    continue;
                };
                builder.on_trade(exchange_ms, price, size)
            };
            for event in events {
                self.emit_bar_event(symbol, &tf, event, ts_exchange, ts_recv);
            }
        }
    }

    fn handle_quote(
        &mut self,
        symbol: &str,
        bid: f64,
        ask: f64,
        bid_size: f64,
        ask_size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) {
        let topic_key = Topic {
            kind: TopicKind::Quotes,
            symbol: symbol.to_owned(),
            timeframe: None,
        };
        {
            let state = self.ensure_topic(&topic_key);
            state.snapshot.quote = Some(Quote {
                bid,
                ask,
                bid_size,
                ask_size,
            });
        }
        self.publish_delta(
            &topic_key,
            DeltaPayload::Quote {
                bid,
                ask,
                bid_size,
                ask_size,
            },
            ts_exchange,
            ts_recv,
        );
        self.publish_firehose(FirehoseInput::Quote {
            symbol: symbol.to_owned(),
            bid,
            ask,
            bid_size,
            ask_size,
            ts_exchange,
            ts_recv,
        });
    }

    fn handle_depth(
        &mut self,
        symbol: &str,
        bids: &[DepthLevel],
        asks: &[DepthLevel],
        reset: bool,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) {
        let topic_key = Topic {
            kind: TopicKind::Depth,
            symbol: symbol.to_owned(),
            timeframe: None,
        };
        {
            let state = self.ensure_topic(&topic_key);
            state.snapshot.depth.apply(bids, asks, reset);
        }
        self.publish_delta(
            &topic_key,
            DeltaPayload::Depth {
                reset,
                bids: bids.to_vec(),
                asks: asks.to_vec(),
            },
            ts_exchange,
            ts_recv,
        );
    }

    fn emit_bar_event(
        &mut self,
        symbol: &str,
        tf: &str,
        event: BarBuilderEvent,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) {
        let (status, bar) = match event {
            BarBuilderEvent::Forming { bar } => (BarStatus::Forming, bar),
            BarBuilderEvent::Closed { bar, .. } => (BarStatus::Closed, bar),
            BarBuilderEvent::LateIgnored { .. } => {
                self.metrics.inc(
                    "digigateway_bar_late_ignored_total",
                    &[("symbol", symbol), ("tf", tf)],
                );
                return;
            }
        };
        let topic_key = Topic {
            kind: TopicKind::Bars,
            symbol: symbol.to_owned(),
            timeframe: Some(tf.to_owned()),
        };
        {
            let state = self.ensure_topic(&topic_key);
            match status {
                BarStatus::Forming => state.snapshot.forming_bar = Some(bar),
                BarStatus::Closed => {
                    state.snapshot.bars.insert(bar.ts, bar);
                    if state
                        .snapshot
                        .forming_bar
                        .is_some_and(|forming| forming.ts == bar.ts)
                    {
                        state.snapshot.forming_bar = None;
                    }
                    while state.snapshot.bars.len() > CLOSED_BAR_SNAPSHOT_LIMIT {
                        state.snapshot.bars.pop_first();
                    }
                }
            }
        }
        self.publish_delta(
            &topic_key,
            DeltaPayload::Bar { status, bar },
            ts_exchange,
            ts_recv,
        );
        self.publish_firehose(FirehoseInput::Bar {
            symbol: symbol.to_owned(),
            tf: tf.to_owned(),
            status,
            bar,
            ts_exchange,
            ts_recv,
        });
    }

    fn ensure_topic(&mut self, topic: &Topic) -> &mut TopicState {
        self.topics
            .entry(topic.clone())
            .or_insert_with(|| TopicState::new(topic.clone(), self.broadcast_capacity))
    }

    fn publish_delta(
        &mut self,
        topic: &Topic,
        payload: DeltaPayload,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) {
        let topic_text = topic.as_string();
        let ring_capacity = self.ring_capacity;
        let state = self.ensure_topic(topic);
        state.seq = state.seq.saturating_add(1);
        let seq = state.seq;
        let message = Arc::new(ServerMessage::delta(
            topic_text,
            seq,
            ts_exchange,
            ts_recv,
            payload,
        ));
        state.ring.push_back(message.clone());
        while state.ring.len() > ring_capacity {
            state.ring.pop_front();
        }
        let _ = state.broadcast.send(message);
        self.metrics.inc(
            "digigateway_topic_delta_total",
            &[("topic", &topic.as_string())],
        );
    }

    fn snapshot_message(state: &TopicState) -> Arc<ServerMessage> {
        Arc::new(ServerMessage::Snapshot {
            envelope: Envelope {
                topic: state.topic.as_string(),
                seq: state.seq,
                ts_exchange: None,
                ts_recv: now_unix_ms(),
            },
            snapshot: state.snapshot.payload(state.topic.kind),
        })
    }

    fn publish_firehose(&self, input: FirehoseInput) {
        if let Some(firehose) = &self.firehose
            && !firehose.try_publish(input)
        {
            self.metrics.inc("digigateway_firehose_drop_total", &[]);
        }
    }

    /// Periodic heartbeat republish of the current state of every feed that
    /// has one. Plain NATS firehose has no replay, so consumers that joined
    /// late — or that age out feeds whose last status is older than their
    /// staleness window — would otherwise never learn the state of a
    /// long-stable feed. This is a pure republish: the snapshot of registry
    /// state is taken inside the actor step so heartbeat ordering against
    /// transition publishes is deterministic, and the registry transition
    /// logic itself is untouched.
    fn republish_feed_statuses(&mut self) {
        let current: Vec<(String, FeedState, String)> = self
            .feed_health
            .read()
            .map(|health| {
                health
                    .iter()
                    .filter_map(|(feed, entry)| {
                        entry
                            .state
                            .map(|state| (feed.clone(), state, entry.detail.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        for (feed, state, detail) in current {
            self.publish_status(&feed, state, &detail);
        }
    }

    fn publish_status(&mut self, feed: &str, state: FeedState, detail: &str) {
        let now = now_unix_ms();
        if let Ok(mut health) = self.feed_health.write() {
            let entry = health.entry(feed.to_owned()).or_default();
            // Transport authentication alone does not prove that an unhealthy
            // feed has recovered. Preserve any non-healthy state (Degraded,
            // Stale, or Disconnected) across Connected until the first real
            // trade/quote/depth event arrives; record_market_data then emits
            // the contracted Recovered transition. This matters when a vendor
            // websocket reconnects quickly but market data remains absent, and
            // when re-authentication follows a connection-limit Degraded period:
            // without the preservation, Connected would overwrite Degraded
            // before the first data arrives and the recovery would never be
            // published. The raw Connected status is still forwarded to
            // consumers below; only the health-registry transition is deferred.
            let preserve_unhealthy = state == FeedState::Connected
                && matches!(
                    entry.state,
                    Some(FeedState::Degraded)
                        | Some(FeedState::Stale)
                        | Some(FeedState::Disconnected)
                );
            if !preserve_unhealthy {
                entry.state = Some(state);
                entry.detail = detail.to_owned();
                entry.last_status_ms = now;
            }
        }
        let seq_entry = self.status_seq.entry(feed.to_owned()).or_insert(0);
        *seq_entry += 1;
        let seq = *seq_entry;
        let message = Arc::new(ServerMessage::Status {
            envelope: Envelope {
                topic: String::new(),
                seq,
                ts_exchange: None,
                ts_recv: now,
            },
            feed: feed.to_owned(),
            state,
            detail: detail.to_owned(),
        });
        // Status is feed-level rather than topic data, so it does not consume
        // any market-data topic sequence and is not part of resume rings.
        let _ = self.status_tx.send(message);
        self.publish_firehose(FirehoseInput::Status {
            feed: feed.to_owned(),
            state,
            detail: detail.to_owned(),
            ts_recv: now,
        });
        self.metrics.inc(
            "digigateway_feed_status_total",
            &[("feed", feed), ("state", feed_state_name(state))],
        );
    }
}

fn upstream_channel(kind: TopicKind) -> Option<UpstreamChannel> {
    match kind {
        TopicKind::Bars | TopicKind::Trades => Some(UpstreamChannel::Trades),
        TopicKind::Quotes => Some(UpstreamChannel::Quotes),
        TopicKind::Depth => Some(UpstreamChannel::Depth),
    }
}

fn feed_state_name(state: FeedState) -> &'static str {
    match state {
        FeedState::Connected => "connected",
        FeedState::Degraded => "degraded",
        FeedState::Stale => "stale",
        FeedState::Recovered => "recovered",
        FeedState::Disconnected => "disconnected",
    }
}

pub fn parse_client_topic(value: &str) -> HubResult<Topic> {
    parse_topic(value).map_err(|error| HubError::InvalidTopic(error.to_string()))
}

pub fn internal_client_id() -> u64 {
    INTERNAL_CLIENT_ID
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct TestControl {
        desired: std::sync::Mutex<SubscriptionMatrix>,
    }

    impl SubscriptionControl for TestControl {
        fn set_desired(&self, desired: SubscriptionMatrix) {
            *self.desired.lock().unwrap() = desired;
        }
    }

    fn test_hub() -> (Hub, Arc<TestControl>, mpsc::Receiver<BackfillRequest>) {
        let control = Arc::new(TestControl {
            desired: std::sync::Mutex::new(SubscriptionMatrix::new()),
        });
        let (backfill_tx, backfill_rx) = mpsc::channel(8);
        let hub = Hub::spawn(
            32,
            32,
            60,
            2,
            1_000,
            control.clone(),
            None,
            None,
            Some(backfill_tx),
            new_feed_health_registry(),
            Arc::new(Metrics::new()),
        );
        (hub, control, backfill_rx)
    }

    fn bars_topic() -> Topic {
        parse_client_topic("bars.BTC/USD.1m").unwrap()
    }

    #[tokio::test]
    async fn subscription_refcounts_upstream_interest() {
        let (hub, control, _backfill) = test_hub();
        let handle = hub.handle();
        let topic = parse_client_topic("trades.BTC/USD").unwrap();
        handle.subscribe_start(1, topic.clone()).await.unwrap();
        handle.subscribe_start(2, topic.clone()).await.unwrap();
        assert_eq!(
            control.desired.lock().unwrap()[&UpstreamChannel::Trades].len(),
            1
        );
        handle.unsubscribe(1, topic.clone()).await.unwrap();
        assert!(
            control
                .desired
                .lock()
                .unwrap()
                .contains_key(&UpstreamChannel::Trades)
        );
        handle.unsubscribe(2, topic.clone()).await.unwrap();
        assert!(
            !control
                .desired
                .lock()
                .unwrap()
                .contains_key(&UpstreamChannel::Trades)
        );
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn bar_subscription_starts_backfill_once_per_generation() {
        let (hub, _control, mut backfill_rx) = test_hub();
        let handle = hub.handle();
        let topic = bars_topic();
        let first = handle.subscribe_start(1, topic.clone()).await.unwrap();
        let second = handle.subscribe_start(2, topic.clone()).await.unwrap();
        assert!(first.backfill_generation.is_some());
        assert!(second.backfill_generation.is_some());
        let request = tokio::time::timeout(Duration::from_secs(1), backfill_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.symbol, "BTC/USD");
        assert_eq!(request.timeframe, "1m");
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn trade_publishes_delta_and_bar_events_with_monotonic_topic_seq() {
        let (hub, control, mut backfill_rx) = test_hub();
        let handle = hub.handle();
        let bars = bars_topic();
        handle.subscribe_start(1, bars.clone()).await.unwrap();
        let _ = backfill_rx.recv().await;
        let trade_topic = parse_client_topic("trades.BTC/USD").unwrap();
        handle
            .subscribe_start(1, trade_topic.clone())
            .await
            .unwrap();
        assert!(
            control
                .desired
                .lock()
                .unwrap()
                .contains_key(&UpstreamChannel::Trades)
        );
        let trade_plan = handle
            .subscribe_finish(1, trade_topic.clone(), None)
            .await
            .unwrap();
        let bar_plan = handle
            .subscribe_finish(1, bars.clone(), None)
            .await
            .unwrap();
        hub.upstream_sender()
            .send(MarketEvent::Trade {
                feed: crate::upstream::CRYPTO_FEED,
                symbol: "BTC/USD".into(),
                price: 100.0,
                size: 1.0,
                ts_exchange: Some(1_700_000_000_000),
                ts_recv: 1_700_000_000_010,
            })
            .await
            .unwrap();
        let mut trade_rx = trade_plan.receiver;
        let mut bar_rx = bar_plan.receiver;
        let trade_msg = tokio::time::timeout(Duration::from_secs(1), trade_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(trade_msg.envelope().seq, 1);
        let bar_msg = tokio::time::timeout(Duration::from_secs(1), bar_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bar_msg.envelope().seq, 1);
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn resume_inside_ring_replays_exactly_once() {
        let (hub, _control, _backfill_rx) = test_hub();
        let handle = hub.handle();
        let topic = parse_client_topic("trades.BTC/USD").unwrap();
        handle.subscribe_start(1, topic.clone()).await.unwrap();
        let initial = handle
            .subscribe_finish(1, topic.clone(), None)
            .await
            .unwrap();
        drop(initial);
        for index in 0..5 {
            hub.upstream_sender()
                .send(MarketEvent::Trade {
                    feed: crate::upstream::CRYPTO_FEED,
                    symbol: "BTC/USD".into(),
                    price: 100.0 + index as f64,
                    size: 1.0,
                    ts_exchange: Some(1_700_000_000_000 + index * 100),
                    ts_recv: 1_700_000_000_010 + index * 100,
                })
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        let resumed = handle
            .subscribe_finish(1, topic.clone(), Some(2))
            .await
            .unwrap();
        assert!(resumed.snapshot.is_none());
        let seqs: Vec<u64> = resumed
            .missed
            .iter()
            .map(|message| message.envelope().seq)
            .collect();
        assert_eq!(seqs, vec![3, 4, 5]);
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn resume_outside_ring_gets_snapshot_at_current_seq() {
        let (hub, _control, _backfill_rx) = test_hub();
        let handle = hub.handle();
        let topic = parse_client_topic("trades.BTC/USD").unwrap();
        handle.subscribe_start(1, topic.clone()).await.unwrap();
        for index in 0..40 {
            hub.upstream_sender()
                .send(MarketEvent::Trade {
                    feed: crate::upstream::CRYPTO_FEED,
                    symbol: "BTC/USD".into(),
                    price: 100.0 + index as f64,
                    size: 1.0,
                    ts_exchange: Some(1_700_000_000_000 + index * 100),
                    ts_recv: 1_700_000_000_010 + index * 100,
                })
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        let resumed = handle
            .subscribe_finish(1, topic.clone(), Some(2))
            .await
            .unwrap();
        assert!(resumed.snapshot.is_some());
        assert_eq!(resumed.baseline_seq, 40);
        handle.shutdown().await;
    }

    /// Regression test for the connection-limit recovery gap: a feed degraded
    /// by Alpaca's 406 connection-limit cycle must publish exactly one
    /// Recovered status when market data resumes, even though re-authentication
    /// reports Connected before the first data arrives. Previously recovery was
    /// only published from Stale, so consumers mirroring md.status stayed
    /// degraded forever while live data flowed.
    async fn recv_status(rx: &mut broadcast::Receiver<Arc<ServerMessage>>) -> Arc<ServerMessage> {
        loop {
            match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Ok(message)) => return message,
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                other => panic!("expected status message, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn degraded_feed_publishes_exactly_one_recovered_when_data_resumes() {
        let (hub, _control, _backfill_rx) = test_hub();
        let handle = hub.handle();
        let mut status_rx = handle.subscribe_status();
        let feed = crate::upstream::CRYPTO_FEED;
        let upstream = hub.upstream_sender();
        let status_event = |state: FeedState, detail: &str| MarketEvent::Status {
            feed,
            state,
            detail: detail.into(),
            ts_recv: 1,
        };
        let trade_event = |price: f64| MarketEvent::Trade {
            feed,
            symbol: "BTC/USD".into(),
            price,
            size: 1.0,
            ts_exchange: Some(1_700_000_000_000),
            ts_recv: 1_700_000_000_010,
        };

        // Alpaca connection-limit cycle marks the feed degraded.
        upstream
            .send(status_event(
                FeedState::Degraded,
                "connection limit: connection limit exceeded",
            ))
            .await
            .unwrap();
        // Re-authentication reports Connected before any data has flowed.
        upstream
            .send(status_event(FeedState::Connected, "authenticated"))
            .await
            .unwrap();
        // Market data resumes.
        upstream.send(trade_event(100.0)).await.unwrap();
        // Further data must not re-publish recovery.
        upstream.send(trade_event(101.0)).await.unwrap();

        let first = recv_status(&mut status_rx).await;
        match &*first {
            ServerMessage::Status {
                feed: got,
                state,
                detail,
                ..
            } => {
                assert_eq!(got, feed);
                assert_eq!(*state, FeedState::Degraded);
                assert!(detail.contains("connection limit"));
            }
            other => panic!("expected status, got {other:?}"),
        }
        let second = recv_status(&mut status_rx).await;
        match &*second {
            ServerMessage::Status { state, .. } => assert_eq!(*state, FeedState::Connected),
            other => panic!("expected status, got {other:?}"),
        }
        let third = recv_status(&mut status_rx).await;
        match &*third {
            ServerMessage::Status {
                feed: got,
                state,
                detail,
                ..
            } => {
                assert_eq!(got, feed);
                assert_eq!(*state, FeedState::Recovered);
                assert_eq!(detail, "market data resumed");
            }
            other => panic!("expected status, got {other:?}"),
        }
        // The second trade must not produce another recovery publication.
        assert!(
            tokio::time::timeout(Duration::from_millis(250), status_rx.recv())
                .await
                .is_err(),
            "no further status should be published after the single recovery"
        );
        handle.shutdown().await;
    }

    /// Regression guard for the periodic status heartbeat: consumers age out
    /// feeds whose last status is older than their staleness window, and plain
    /// NATS firehose has no replay, so a long-stable feed must republish its
    /// current state periodically even when no transitions occur.
    #[tokio::test]
    async fn status_heartbeat_republishes_current_state_without_transitions() {
        let (hub, _control, _backfill_rx) = test_hub();
        let handle = hub.handle();
        let mut status_rx = handle.subscribe_status();
        let feed = crate::upstream::CRYPTO_FEED;
        hub.upstream_sender()
            .send(MarketEvent::Status {
                feed,
                state: FeedState::Degraded,
                detail: "connection limit: test".into(),
                ts_recv: 1,
            })
            .await
            .unwrap();
        // Consume the one and only transition publish.
        let transition = recv_status(&mut status_rx).await;
        match &*transition {
            ServerMessage::Status { state, .. } => assert_eq!(*state, FeedState::Degraded),
            other => panic!("expected status, got {other:?}"),
        }
        // With no further transitions, the heartbeat at a 40 ms cadence must
        // republish the current state at least twice within ~2.5x the interval.
        let heartbeat =
            crate::watchdog::spawn_status_heartbeat(handle.clone(), Duration::from_millis(40));
        for index in 0..2 {
            let republish = recv_status(&mut status_rx).await;
            match &*republish {
                ServerMessage::Status {
                    feed: got,
                    state,
                    detail,
                    ..
                } => {
                    assert_eq!(got, feed, "heartbeat {index} feed");
                    assert_eq!(*state, FeedState::Degraded, "heartbeat {index} state");
                    assert_eq!(detail, "connection limit: test", "heartbeat {index} detail");
                }
                other => panic!("expected status, got {other:?}"),
            }
        }
        heartbeat.abort();
        handle.shutdown().await;
    }

    /// Transitions must still publish exactly once when the heartbeat task is
    /// running: the periodic republish is additive and never duplicates a
    /// transition within the transition's own instant.
    #[tokio::test]
    async fn transitions_publish_exactly_once_with_heartbeat_running() {
        let (hub, _control, _backfill_rx) = test_hub();
        let handle = hub.handle();
        let mut status_rx = handle.subscribe_status();
        let feed = crate::upstream::CRYPTO_FEED;
        // Effectively silent heartbeat (long interval); its immediate first
        // tick fires before any feed state exists, so nothing is republished.
        let heartbeat =
            crate::watchdog::spawn_status_heartbeat(handle.clone(), Duration::from_secs(30));
        tokio::time::sleep(Duration::from_millis(30)).await;
        hub.upstream_sender()
            .send(MarketEvent::Status {
                feed,
                state: FeedState::Degraded,
                detail: "connection limit: test".into(),
                ts_recv: 1,
            })
            .await
            .unwrap();
        hub.upstream_sender()
            .send(MarketEvent::Trade {
                feed,
                symbol: "BTC/USD".into(),
                price: 100.0,
                size: 1.0,
                ts_exchange: Some(1_700_000_000_000),
                ts_recv: 1_700_000_000_010,
            })
            .await
            .unwrap();
        let degraded = recv_status(&mut status_rx).await;
        match &*degraded {
            ServerMessage::Status { state, .. } => assert_eq!(*state, FeedState::Degraded),
            other => panic!("expected status, got {other:?}"),
        }
        let recovered = recv_status(&mut status_rx).await;
        match &*recovered {
            ServerMessage::Status { state, detail, .. } => {
                assert_eq!(*state, FeedState::Recovered);
                assert_eq!(detail, "market data resumed");
            }
            other => panic!("expected status, got {other:?}"),
        }
        // Exactly one publish per transition: nothing further inside the
        // (heartbeat-silent) window.
        assert!(
            tokio::time::timeout(Duration::from_millis(250), status_rx.recv())
                .await
                .is_err(),
            "no duplicate transition publishes beyond the periodic republish"
        );
        heartbeat.abort();
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn depth_book_applies_reset_and_removals() {
        let mut book = DepthBook::default();
        let level = |price, size| DepthLevel {
            price,
            size,
            venue: "ALPC".into(),
        };
        book.apply(
            &[level(100.0, 1.0), level(99.0, 2.0)],
            &[level(101.0, 1.0)],
            true,
        );
        assert_eq!(book.bids.len(), 2);
        book.apply(&[level(100.0, 0.0)], &[], false);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].price, 99.0);
    }
}
