//! Async Alpaca upstream manager.
//!
//! The manager owns at most one websocket per vendor feed (stocks and crypto),
//! independent of client count. Desired subscriptions are refcounted by the
//! hub and distributed through a `watch` channel; each worker filters the
//! matrix to its asset class, sends incremental subscribe/unsubscribe frames,
//! and resubscribes the full matrix after reconnect.

use crate::config::AlpacaConfig;
use crate::metrics::Metrics;
use digitrade_proto::{DepthLevel, FeedState};
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::interval;
use tokio_util::sync::CancellationToken;

pub const STOCKS_FEED: &str = "alpaca-stocks";
pub const CRYPTO_FEED: &str = "alpaca-crypto";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FeedKind {
    Stocks,
    Crypto,
}

impl FeedKind {
    pub fn name(self) -> &'static str {
        match self {
            FeedKind::Stocks => STOCKS_FEED,
            FeedKind::Crypto => CRYPTO_FEED,
        }
    }

    pub fn crypto(self) -> bool {
        matches!(self, FeedKind::Crypto)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UpstreamChannel {
    Trades,
    Quotes,
    Depth,
}

impl UpstreamChannel {
    fn alpaca_key(self) -> &'static str {
        match self {
            UpstreamChannel::Trades => "trades",
            UpstreamChannel::Quotes => "quotes",
            UpstreamChannel::Depth => "orderbooks",
        }
    }
}

pub type SubscriptionMatrix = BTreeMap<UpstreamChannel, BTreeSet<String>>;

#[derive(Clone, Debug, PartialEq)]
pub struct DepthUpdate {
    pub bids: Vec<DepthLevel>,
    pub asks: Vec<DepthLevel>,
    pub reset: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum MarketEvent {
    /// Vendor/logical-clock heartbeat. Bar finalization uses this clock so
    /// replay can preserve original timestamps deterministically. It is not
    /// counted as market activity by the stale-feed watchdog.
    Clock { feed: &'static str, ts_ms: i64 },
    Trade {
        feed: &'static str,
        symbol: String,
        price: f64,
        size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Quote {
        feed: &'static str,
        symbol: String,
        bid: f64,
        ask: f64,
        bid_size: f64,
        ask_size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Depth {
        feed: &'static str,
        symbol: String,
        update: DepthUpdate,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Status {
        feed: &'static str,
        state: FeedState,
        detail: String,
        ts_recv: i64,
    },
}

impl MarketEvent {
    pub fn feed(&self) -> &'static str {
        match self {
            MarketEvent::Clock { feed, .. }
            | MarketEvent::Trade { feed, .. }
            | MarketEvent::Quote { feed, .. }
            | MarketEvent::Depth { feed, .. }
            | MarketEvent::Status { feed, .. } => feed,
        }
    }

    pub fn symbol(&self) -> Option<&str> {
        match self {
            MarketEvent::Trade { symbol, .. }
            | MarketEvent::Quote { symbol, .. }
            | MarketEvent::Depth { symbol, .. } => Some(symbol),
            _ => None,
        }
    }

    pub fn is_market_data(&self) -> bool {
        matches!(
            self,
            MarketEvent::Trade { .. } | MarketEvent::Quote { .. } | MarketEvent::Depth { .. }
        )
    }
}

pub struct UpstreamHandle {
    desired_tx: watch::Sender<SubscriptionMatrix>,
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl fmt::Debug for UpstreamHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpstreamHandle").finish_non_exhaustive()
    }
}

impl UpstreamHandle {
    pub fn set_desired(&self, desired: SubscriptionMatrix) {
        let _ = self.desired_tx.send_replace(desired);
    }

    pub fn desired(&self) -> SubscriptionMatrix {
        self.desired_tx.borrow().clone()
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

pub fn spawn_alpaca_upstream(
    config: AlpacaConfig,
    events: mpsc::Sender<MarketEvent>,
    metrics: Arc<Metrics>,
) -> UpstreamHandle {
    let (desired_tx, desired_rx) = watch::channel(SubscriptionMatrix::new());
    let cancel = CancellationToken::new();
    let mut tasks: Vec<_> = [FeedKind::Stocks, FeedKind::Crypto]
        .into_iter()
        .map(|feed| {
            let config = config.clone();
            let events = events.clone();
            let desired = desired_rx.clone();
            let cancel = cancel.clone();
            let metrics = metrics.clone();
            tokio::spawn(async move {
                feed_worker(feed, config, desired, events, metrics, cancel).await;
            })
        })
        .collect();
    // Logical clocks must continue during websocket outages so open forming
    // bars still finalize at their boundaries instead of waiting for the next
    // post-reconnect trade. These clock events are deliberately not market
    // activity and therefore do not suppress the stale-feed watchdog.
    for feed in [FeedKind::Stocks, FeedKind::Crypto] {
        let events = events.clone();
        let cancel = cancel.clone();
        tasks.push(tokio::spawn(async move {
            let mut clock = interval(Duration::from_millis(250));
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = clock.tick() => {
                        if events
                            .try_send(MarketEvent::Clock {
                                feed: feed.name(),
                                ts_ms: crate::metrics::now_unix_ms(),
                            })
                            .is_err()
                        {
                            // The hub queue is bounded. Dropped clock events are
                            // safe because a later tick will finalize the same bars.
                        }
                    }
                }
            }
        }));
    }
    UpstreamHandle {
        desired_tx,
        cancel,
        tasks,
    }
}

#[derive(Debug)]
struct ExponentialBackoff {
    min: Duration,
    max: Duration,
    attempt: u32,
    penalty: Option<Duration>,
}

impl ExponentialBackoff {
    fn new() -> Self {
        Self {
            min: Duration::from_millis(250),
            max: Duration::from_secs(30),
            attempt: 0,
            penalty: None,
        }
    }

    fn reset(&mut self) {
        self.attempt = 0;
        self.penalty = None;
    }

    fn penalize(&mut self, delay: Duration) {
        self.penalty = Some(delay);
    }

    fn next_delay(&mut self) -> Duration {
        if let Some(penalty) = self.penalty.take() {
            return penalty;
        }
        let shift = self.attempt.min(7);
        self.attempt = self.attempt.saturating_add(1);
        let base = self.min.saturating_mul(1u32 << shift).min(self.max);
        // +/-20% jitter prevents both workers and reconnecting clients from
        // synchronizing their retry storms.
        let jitter = rand::rng().random_range(0.8f64..=1.2f64);
        Duration::from_secs_f64((base.as_secs_f64() * jitter).max(0.05))
    }
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsWrite = futures_util::stream::SplitSink<WsStream, tokio_tungstenite::tungstenite::Message>;
type WsRead = futures_util::stream::SplitStream<WsStream>;

// Alpaca's official SDKs use a 10 s websocket keepalive. Matching that cadence
// is cheap and avoids marginal keepalive behavior on quiet overnight crypto
// subscriptions. Tungstenite still answers server pings automatically; these
// client-initiated pings additionally exercise half-open TCP detection.
const UPSTREAM_PING_INTERVAL: Duration = Duration::from_secs(10);
// Alpaca documents roughly 90 s before a partially dead websocket releases the
// single per-account stream slot. Retrying every 15 s only produces a noisy
// run of expected 406 responses; wait out the documented expiry window.
const CONNECTION_LIMIT_BACKOFF: Duration = Duration::from_secs(90);

struct Connection {
    write: WsWrite,
    read: WsRead,
    authed: bool,
    subscribed: SubscriptionMatrix,
}

fn socket_url(config: &AlpacaConfig, feed: FeedKind) -> String {
    let base = config.stream_base.trim_end_matches('/');
    if feed.crypto() {
        format!("{base}/v1beta3/crypto/us")
    } else {
        format!("{base}/v2/{}", percent_encode(&config.feed))
    }
}

async fn connect_feed(config: &AlpacaConfig, feed: FeedKind) -> Result<WsStream, String> {
    let url = socket_url(config, feed);
    let request = url
        .clone()
        .into_client_request()
        .map_err(|error| format!("invalid websocket url {url}: {error}"))?;
    let (mut socket, _response) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(request),
    )
    .await
    .map_err(|_| format!("websocket connect timed out: {url}"))?
    .map_err(|error| format!("websocket connect failed: {error}"))?;
    let auth = json!({
        "action": "auth",
        "key": config.key_id,
        "secret": config.secret_key,
    });
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            auth.to_string().into(),
        ))
        .await
        .map_err(|error| format!("websocket auth send failed: {error}"))?;
    Ok(socket)
}

fn feed_symbols(matrix: &SubscriptionMatrix, feed: FeedKind) -> BTreeSet<String> {
    matrix
        .values()
        .flatten()
        .filter(|symbol| digitrade_core::model::is_crypto_symbol(symbol) == feed.crypto())
        .cloned()
        .collect()
}

fn filtered_matrix(matrix: &SubscriptionMatrix, feed: FeedKind) -> SubscriptionMatrix {
    let mut out = SubscriptionMatrix::new();
    for (channel, symbols) in matrix {
        if *channel == UpstreamChannel::Depth && !feed.crypto() {
            continue;
        }
        let filtered: BTreeSet<String> = symbols
            .iter()
            .filter(|symbol| digitrade_core::model::is_crypto_symbol(symbol) == feed.crypto())
            .cloned()
            .collect();
        if !filtered.is_empty() {
            out.insert(*channel, filtered);
        }
    }
    out
}

fn subscription_frame(
    action: &str,
    matrix: &SubscriptionMatrix,
    feed: FeedKind,
) -> Option<tokio_tungstenite::tungstenite::Message> {
    let mut map = serde_json::Map::new();
    let mut any = false;
    for (channel, symbols) in matrix {
        if *channel == UpstreamChannel::Depth && !feed.crypto() {
            continue;
        }
        let values: Vec<serde_json::Value> = symbols.iter().cloned().map(Into::into).collect();
        if !values.is_empty() {
            any = true;
        }
        map.insert(channel.alpaca_key().to_owned(), values.into());
    }
    any.then(|| {
        let mut root = serde_json::Map::new();
        root.insert("action".into(), action.into());
        root.extend(map);
        tokio_tungstenite::tungstenite::Message::Text(
            serde_json::Value::Object(root).to_string().into(),
        )
    })
}

fn subscription_diff(
    old: &SubscriptionMatrix,
    new: &SubscriptionMatrix,
) -> (SubscriptionMatrix, SubscriptionMatrix) {
    let mut removed = SubscriptionMatrix::new();
    let mut added = SubscriptionMatrix::new();
    for channel in [
        UpstreamChannel::Trades,
        UpstreamChannel::Quotes,
        UpstreamChannel::Depth,
    ] {
        let before = old.get(&channel).cloned().unwrap_or_default();
        let after = new.get(&channel).cloned().unwrap_or_default();
        let drop_set: BTreeSet<_> = before.difference(&after).cloned().collect();
        let add_set: BTreeSet<_> = after.difference(&before).cloned().collect();
        if !drop_set.is_empty() {
            removed.insert(channel, drop_set);
        }
        if !add_set.is_empty() {
            added.insert(channel, add_set);
        }
    }
    (removed, added)
}

async fn sync_subscriptions(
    connection: &mut Connection,
    desired: &SubscriptionMatrix,
    feed: FeedKind,
) -> Result<(), String> {
    let desired = filtered_matrix(desired, feed);
    if connection.subscribed == desired {
        return Ok(());
    }
    let (removed, added) = subscription_diff(&connection.subscribed, &desired);
    if let Some(frame) = subscription_frame("unsubscribe", &removed, feed) {
        connection
            .write
            .send(frame)
            .await
            .map_err(|error| format!("unsubscribe send failed: {error}"))?;
    }
    if let Some(frame) = subscription_frame("subscribe", &added, feed) {
        connection
            .write
            .send(frame)
            .await
            .map_err(|error| format!("subscribe send failed: {error}"))?;
    }
    tracing::debug!(feed = feed.name(), desired = ?desired, "upstream subscriptions synchronized");
    connection.subscribed = desired;
    Ok(())
}

async fn send_status(
    events: &mpsc::Sender<MarketEvent>,
    feed: FeedKind,
    state: FeedState,
    detail: impl Into<String>,
) {
    let event = MarketEvent::Status {
        feed: feed.name(),
        state,
        detail: detail.into(),
        ts_recv: crate::metrics::now_unix_ms(),
    };
    if events.try_send(event).is_err() {
        tracing::warn!(
            feed = feed.name(),
            "upstream event queue full while sending status"
        );
    }
}

async fn feed_worker(
    feed: FeedKind,
    config: AlpacaConfig,
    mut desired_rx: watch::Receiver<SubscriptionMatrix>,
    events: mpsc::Sender<MarketEvent>,
    metrics: Arc<Metrics>,
    cancel: CancellationToken,
) {
    let mut backoff = ExponentialBackoff::new();
    let mut connection: Option<Connection> = None;
    let mut ping = interval(UPSTREAM_PING_INTERVAL);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ping_sequence = 0u64;

    loop {
        if cancel.is_cancelled() {
            break;
        }
        let desired = desired_rx.borrow().clone();
        let wanted = !feed_symbols(&desired, feed).is_empty();
        if !wanted {
            if connection.is_some() {
                tracing::info!(feed = feed.name(), "closing idle upstream websocket");
                connection = None;
                send_status(&events, feed, FeedState::Disconnected, "no desired symbols").await;
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                changed = desired_rx.changed() => {
                    if changed.is_err() { break; }
                }
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
            continue;
        }

        if connection.is_none() {
            match connect_feed(&config, feed).await {
                Ok(socket) => {
                    let (write, read) = socket.split();
                    connection = Some(Connection {
                        write,
                        read,
                        authed: false,
                        subscribed: SubscriptionMatrix::new(),
                    });
                    metrics.inc(
                        "digigateway_upstream_connect_total",
                        &[("feed", feed.name())],
                    );
                    // Schedule the first client keepalive one full interval after the
                    // connection is established, matching the stable Python reference
                    // client instead of firing an immediate ping during auth.
                    ping.reset();
                    tracing::info!(feed = feed.name(), url = %socket_url(&config, feed), "upstream websocket connected; auth sent");
                }
                Err(error) => {
                    metrics.inc(
                        "digigateway_upstream_connect_error_total",
                        &[("feed", feed.name())],
                    );
                    tracing::warn!(feed = feed.name(), error = %error, "upstream connect failed");
                    send_status(&events, feed, FeedState::Disconnected, error).await;
                    let delay = backoff.next_delay();
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
            continue;
        }

        let Some(socket) = connection.as_mut() else {
            continue;
        };
        if socket.authed
            && let Err(error) = sync_subscriptions(socket, &desired, feed).await
        {
            tracing::warn!(feed = feed.name(), error = %error, "subscription sync failed; reconnecting");
            send_status(&events, feed, FeedState::Disconnected, error).await;
            connection = None;
            continue;
        }

        let mut disconnect = false;
        tokio::select! {
            _ = cancel.cancelled() => break,
            changed = desired_rx.changed() => {
                if changed.is_err() { break; }
            }
            _ = ping.tick() => {
                ping_sequence = ping_sequence.wrapping_add(1);
                let payload = format!("dgw-keepalive-{ping_sequence}").into_bytes();
                if let Err(error) = socket.write.send(tokio_tungstenite::tungstenite::Message::Ping(payload.into())).await {
                    tracing::warn!(feed = feed.name(), error = %error, "upstream ping failed");
                    disconnect = true;
                } else {
                    metrics.inc("digigateway_upstream_ping_sent_total", &[("feed", feed.name())]);
                }
            }
            frame = socket.read.next() => {
                match frame {
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) => {
                        metrics.inc("digigateway_upstream_messages_total", &[("feed", feed.name())]);
                        let recv_ms = crate::metrics::now_unix_ms();
                        let parsed = parse_alpaca_frame(&text, feed, recv_ms);
                        for event in parsed.events {
                            if events.try_send(event).is_err() {
                                metrics.inc("digigateway_upstream_event_drop_total", &[("feed", feed.name())]);
                            }
                        }
                        for signal in parsed.signals {
                            match signal {
                                AlpacaSignal::Connected => {
                                    tracing::info!(feed = feed.name(), "upstream websocket hello received");
                                }
                                AlpacaSignal::Authenticated => {
                                    socket.authed = true;
                                    socket.subscribed.clear();
                                    backoff.reset();
                                    metrics.inc("digigateway_upstream_auth_total", &[("feed", feed.name())]);
                                    tracing::info!(feed = feed.name(), "upstream websocket authenticated");
                                    send_status(&events, feed, FeedState::Connected, "authenticated").await;
                                }
                                AlpacaSignal::AuthFailed(message) => {
                                    tracing::error!(feed = feed.name(), error = %message, "upstream authentication failed");
                                    send_status(&events, feed, FeedState::Degraded, format!("authentication failed: {message}")).await;
                                    backoff.penalize(Duration::from_secs(300));
                                    disconnect = true;
                                }
                                AlpacaSignal::ConnectionLimit(message) => {
                                    metrics.inc(
                                        "digigateway_upstream_connection_limit_total",
                                        &[("feed", feed.name())],
                                    );
                                    tracing::warn!(feed = feed.name(), error = %message, "upstream connection limit; another stream consumer is using this account's websocket slot");
                                    send_status(&events, feed, FeedState::Degraded, format!("connection limit: {message}")).await;
                                    backoff.penalize(CONNECTION_LIMIT_BACKOFF);
                                    disconnect = true;
                                }
                                AlpacaSignal::ServerError(message) => {
                                    tracing::warn!(feed = feed.name(), error = %message, "upstream server error");
                                    send_status(&events, feed, FeedState::Degraded, message).await;
                                }
                            }
                        }
                    }
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Ping(payload))) => {
                        metrics.inc("digigateway_upstream_ping_received_total", &[("feed", feed.name())]);
                        // tungstenite automatically queues a Pong reply inside its internal
                        // write buffer, but that buffer is only flushed by the next read,
                        // write, or flush call. Without an explicit flush the pong can wait
                        // for the next periodic client ping (up to one keepalive interval),
                        // so flush the write half immediately to minimize server-pong latency.
                        if let Err(error) = socket.write.flush().await {
                            metrics.inc("digigateway_upstream_read_error_total", &[("feed", feed.name())]);
                            tracing::warn!(feed = feed.name(), error = %error, len = payload.len(), "upstream pong flush failed");
                            send_status(&events, feed, FeedState::Disconnected, format!("pong flush failed: {error}")).await;
                            disconnect = true;
                        } else {
                            tracing::debug!(feed = feed.name(), len = payload.len(), "upstream server ping; automatic pong flushed");
                        }
                    }
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Pong(_))) => {
                        metrics.inc("digigateway_upstream_pong_received_total", &[("feed", feed.name())]);
                    }
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(_)))
                    | Some(Ok(tokio_tungstenite::tungstenite::Message::Frame(_))) => {}
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Close(close))) => {
                        tracing::warn!(feed = feed.name(), close = ?close, "upstream websocket closed");
                        send_status(&events, feed, FeedState::Disconnected, "websocket closed").await;
                        disconnect = true;
                    }
                    Some(Err(error)) => {
                        metrics.inc("digigateway_upstream_read_error_total", &[("feed", feed.name())]);
                        tracing::warn!(feed = feed.name(), error = %error, "upstream websocket read failed");
                        send_status(&events, feed, FeedState::Disconnected, format!("read failed: {error}")).await;
                        disconnect = true;
                    }
                    None => {
                        tracing::warn!(feed = feed.name(), "upstream websocket ended");
                        send_status(&events, feed, FeedState::Disconnected, "websocket ended").await;
                        disconnect = true;
                    }
                }
            }
        }

        if disconnect {
            connection = None;
        }
        if connection.is_none() {
            let delay = backoff.next_delay();
            tracing::info!(
                feed = feed.name(),
                delay_ms = delay.as_millis() as u64,
                "upstream reconnect backoff"
            );
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }
    tracing::info!(feed = feed.name(), "upstream worker stopped");
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AlpacaSignal {
    Connected,
    Authenticated,
    AuthFailed(String),
    ConnectionLimit(String),
    ServerError(String),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParsedAlpacaFrame {
    pub events: Vec<MarketEvent>,
    pub signals: Vec<AlpacaSignal>,
}

pub fn parse_alpaca_frame(text: &str, feed: FeedKind, ts_recv: i64) -> ParsedAlpacaFrame {
    let mut parsed = ParsedAlpacaFrame::default();
    let Ok(serde_json::Value::Array(items)) = serde_json::from_str::<serde_json::Value>(text)
    else {
        return parsed;
    };
    for item in items {
        match item.get("T").and_then(|value| value.as_str()) {
            Some("success") => match item.get("msg").and_then(|value| value.as_str()) {
                Some("connected") => parsed.signals.push(AlpacaSignal::Connected),
                Some("authenticated") => parsed.signals.push(AlpacaSignal::Authenticated),
                _ => {}
            },
            Some("error") => {
                let code = item
                    .get("code")
                    .and_then(|value| value.as_i64())
                    .unwrap_or_default();
                let message = item
                    .get("msg")
                    .and_then(|value| value.as_str())
                    .unwrap_or("stream error")
                    .to_owned();
                if code == 406 {
                    parsed.signals.push(AlpacaSignal::ConnectionLimit(message));
                } else if (400..500).contains(&code) {
                    parsed.signals.push(AlpacaSignal::AuthFailed(message));
                } else {
                    parsed.signals.push(AlpacaSignal::ServerError(message));
                }
            }
            Some("t") => {
                let Some(symbol) = item.get("S").and_then(|value| value.as_str()) else {
                    continue;
                };
                let price = item
                    .get("p")
                    .and_then(|value| value.as_f64())
                    .unwrap_or_default();
                let size = item
                    .get("s")
                    .and_then(|value| value.as_f64())
                    .unwrap_or_default();
                if price.is_finite() && price > 0.0 && size.is_finite() && size >= 0.0 {
                    parsed.events.push(MarketEvent::Trade {
                        feed: feed.name(),
                        symbol: symbol.to_owned(),
                        price,
                        size,
                        ts_exchange: parse_ts_ms(item.get("t")),
                        ts_recv,
                    });
                }
            }
            Some("q") => {
                let Some(symbol) = item.get("S").and_then(|value| value.as_str()) else {
                    continue;
                };
                parsed.events.push(MarketEvent::Quote {
                    feed: feed.name(),
                    symbol: symbol.to_owned(),
                    bid: item
                        .get("bp")
                        .and_then(|value| value.as_f64())
                        .unwrap_or_default(),
                    ask: item
                        .get("ap")
                        .and_then(|value| value.as_f64())
                        .unwrap_or_default(),
                    bid_size: item
                        .get("bs")
                        .and_then(|value| value.as_f64())
                        .unwrap_or_default(),
                    ask_size: item
                        .get("as")
                        .and_then(|value| value.as_f64())
                        .unwrap_or_default(),
                    ts_exchange: parse_ts_ms(item.get("t")),
                    ts_recv,
                });
            }
            Some("o") => {
                let Some(symbol) = item.get("S").and_then(|value| value.as_str()) else {
                    continue;
                };
                let ts_exchange = parse_ts_ms(item.get("t"));
                let venue = if feed.crypto() { "ALPC" } else { "MBP" };
                parsed.events.push(MarketEvent::Depth {
                    feed: feed.name(),
                    symbol: symbol.to_owned(),
                    update: DepthUpdate {
                        bids: parse_levels(item.get("b"), venue),
                        asks: parse_levels(item.get("a"), venue),
                        reset: item
                            .get("r")
                            .and_then(|value| value.as_bool())
                            .unwrap_or(false),
                    },
                    ts_exchange,
                    ts_recv,
                });
            }
            // Minute/updated bars, daily bars, subscription acknowledgements,
            // halts and corrections are deliberately ignored. This gateway
            // builds its own bars from trades.
            _ => {}
        }
    }
    parsed
}

fn parse_levels(value: Option<&serde_json::Value>, venue: &str) -> Vec<DepthLevel> {
    value
        .and_then(|value| value.as_array())
        .map(|levels| {
            levels
                .iter()
                .filter_map(|level| {
                    let price = level.get("p")?.as_f64()?;
                    let size = level.get("s")?.as_f64()?;
                    Some(DepthLevel {
                        price,
                        size,
                        venue: venue.to_owned(),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_ts_ms(value: Option<&serde_json::Value>) -> Option<i64> {
    value
        .and_then(|value| value.as_str())
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
        .map(|timestamp| timestamp.timestamp_millis())
        .filter(|timestamp| *timestamp > 0)
}

fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

// `IntoClientRequest` is implemented for strings/URLs by tokio-tungstenite;
// this trait import stays at the bottom to keep the security-sensitive auth
// construction above easy to audit.
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_extracts_trade_quote_depth_and_signals() {
        let parsed = parse_alpaca_frame(
            r#"[{"T":"success","msg":"authenticated"},{"T":"t","S":"BTC/USD","p":100.5,"s":0.25,"t":"2024-01-02T03:04:05.123Z"},{"T":"q","S":"BTC/USD","bp":100.4,"ap":100.6,"bs":2,"as":3,"t":"2024-01-02T03:04:06Z"},{"T":"o","S":"BTC/USD","b":[{"p":100.4,"s":1}],"a":[{"p":100.6,"s":2}],"r":true,"t":"2024-01-02T03:04:07Z"}]"#,
            FeedKind::Crypto,
            99,
        );
        assert_eq!(parsed.signals, vec![AlpacaSignal::Authenticated]);
        assert_eq!(parsed.events.len(), 3);
        assert!(
            matches!(&parsed.events[0], MarketEvent::Trade { symbol, price, size, ts_recv, .. }
            if symbol == "BTC/USD" && *price == 100.5 && *size == 0.25 && *ts_recv == 99)
        );
        assert!(
            matches!(&parsed.events[1], MarketEvent::Quote { bid, ask, .. } if *bid == 100.4 && *ask == 100.6)
        );
        assert!(
            matches!(&parsed.events[2], MarketEvent::Depth { update, .. } if update.reset && update.bids.len() == 1)
        );
    }

    #[test]
    fn parser_classifies_errors_like_reference_client() {
        let auth = parse_alpaca_frame(
            r#"[{"T":"error","code":401,"msg":"auth failed"}]"#,
            FeedKind::Stocks,
            0,
        );
        assert_eq!(
            auth.signals,
            vec![AlpacaSignal::AuthFailed("auth failed".into())]
        );
        let limit = parse_alpaca_frame(
            r#"[{"T":"error","code":406,"msg":"connection limit exceeded"}]"#,
            FeedKind::Stocks,
            0,
        );
        assert_eq!(
            limit.signals,
            vec![AlpacaSignal::ConnectionLimit(
                "connection limit exceeded".into()
            )]
        );
        let server = parse_alpaca_frame(
            r#"[{"T":"error","code":500,"msg":"boom"}]"#,
            FeedKind::Stocks,
            0,
        );
        assert_eq!(
            server.signals,
            vec![AlpacaSignal::ServerError("boom".into())]
        );
    }

    #[test]
    fn subscription_frames_split_asset_classes() {
        let mut matrix = SubscriptionMatrix::new();
        matrix.insert(
            UpstreamChannel::Trades,
            BTreeSet::from(["SPY".to_owned(), "BTC/USD".to_owned()]),
        );
        let filtered_stocks = filtered_matrix(&matrix, FeedKind::Stocks);
        let filtered_crypto = filtered_matrix(&matrix, FeedKind::Crypto);
        assert!(filtered_stocks[&UpstreamChannel::Trades].contains("SPY"));
        assert!(!filtered_stocks[&UpstreamChannel::Trades].contains("BTC/USD"));
        assert!(filtered_crypto[&UpstreamChannel::Trades].contains("BTC/USD"));
        let frame = subscription_frame("subscribe", &filtered_crypto, FeedKind::Crypto).unwrap();
        let tokio_tungstenite::tungstenite::Message::Text(text) = frame else {
            panic!()
        };
        assert!(text.contains(r#""trades":["BTC/USD"]"#));
    }

    #[test]
    fn subscription_diff_is_incremental() {
        let mut before = SubscriptionMatrix::new();
        before.insert(
            UpstreamChannel::Trades,
            BTreeSet::from(["SPY".to_owned(), "AAPL".to_owned()]),
        );
        let mut after = SubscriptionMatrix::new();
        after.insert(
            UpstreamChannel::Trades,
            BTreeSet::from(["SPY".to_owned(), "MSFT".to_owned()]),
        );
        let (removed, added) = subscription_diff(&before, &after);
        assert!(removed[&UpstreamChannel::Trades].contains("AAPL"));
        assert!(added[&UpstreamChannel::Trades].contains("MSFT"));
        assert!(!added[&UpstreamChannel::Trades].contains("SPY"));
    }

    #[test]
    fn backoff_is_bounded() {
        let mut backoff = ExponentialBackoff::new();
        for _ in 0..20 {
            assert!(backoff.next_delay() <= Duration::from_secs(37));
        }
    }

    /// Regression guard for Alpaca's server-initiated keepalive: even when
    /// the client websocket is split and the application is also sending its
    /// own periodic client pings, tungstenite must flush the automatic Pong
    /// reply to a server Ping. Alpaca closes connections whose application
    /// fails that protocol-level heartbeat.
    #[tokio::test]
    async fn split_client_flushes_automatic_pong_while_sending_manual_pings() {
        use tokio_tungstenite::tungstenite::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut server = tokio_tungstenite::accept_async(tcp).await.unwrap();
            server
                .send(Message::Ping(b"alpaca-style-server-ping".as_slice().into()))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match server.next().await {
                        Some(Ok(Message::Pong(payload)))
                            if payload.as_ref() == b"alpaca-style-server-ping" =>
                        {
                            break true;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(error)) => panic!("server read failed: {error}"),
                        None => panic!("client disconnected before pong"),
                    }
                }
            })
            .await
            .unwrap_or(false)
        });

        let url = format!("ws://{addr}");
        let client = tokio_tungstenite::connect_async(url).await.unwrap().0;
        let (mut write, mut read) = client.split();
        let client_task = tokio::spawn(async move {
            let mut manual = tokio::time::interval(Duration::from_millis(25));
            manual.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let stop = tokio::time::Instant::now() + Duration::from_millis(500);
            while tokio::time::Instant::now() < stop {
                tokio::select! {
                    _ = manual.tick() => {
                        write.send(Message::Ping(Vec::new().into())).await.unwrap();
                    }
                    frame = read.next() => {
                        if frame.is_none() { break; }
                    }
                }
            }
        });

        assert!(
            server.await.unwrap(),
            "split client did not flush automatic pong"
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), client_task).await;
    }
}
