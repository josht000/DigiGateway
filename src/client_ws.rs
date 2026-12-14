//! Protocol v1 client websocket server.

use crate::config::{GatewayConfig, token_eq};
use crate::hub::{HubHandle, parse_client_topic};
use crate::metrics::{Metrics, now_unix_ms};
use crate::server::HttpState;
use axum::extract::ws::{Message, WebSocket};
use digitrade_proto::{
    BarStatus, ClientMessage, DeltaPayload, Envelope, FeedState, PROTOCOL_VERSION, ServerMessage,
};
use futures_util::{SinkExt, StreamExt};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub async fn handle_stream_socket(socket: WebSocket, state: HttpState) {
    let Some(hub) = state.hub.clone() else {
        return;
    };
    let client_id = state.next_client_id();
    match run_client(
        socket,
        state.config.clone(),
        state.metrics.clone(),
        hub,
        client_id,
    )
    .await
    {
        Ok(()) => tracing::info!(client_id, "client websocket closed"),
        Err(error) => tracing::info!(client_id, error = %error, "client websocket ended"),
    }
}

async fn run_client(
    mut socket: WebSocket,
    config: Arc<GatewayConfig>,
    metrics: Arc<Metrics>,
    hub: HubHandle,
    client_id: u64,
) -> Result<(), String> {
    metrics.inc("digigateway_client_connect_total", &[]);
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), socket.recv())
        .await
        .map_err(|_| "timed out waiting for hello".to_owned())?
        .ok_or("connection closed before hello".to_owned())
        .and_then(|r| r.map_err(|e| e.to_string()))?;
    let Message::Text(text) = first else {
        return Err("first frame must be hello text".into());
    };
    if text.len() > config.max_frame_bytes {
        return Err("hello frame exceeds size limit".into());
    }
    let hello: ClientMessage =
        serde_json::from_str(&text).map_err(|e| format!("invalid hello JSON: {e}"))?;
    let ClientMessage::Hello {
        protocol,
        token,
        client,
    } = hello
    else {
        return Err("first frame must be hello".into());
    };
    if protocol != PROTOCOL_VERSION {
        return Err(format!("unsupported protocol {protocol}"));
    }
    if !token_eq(&token, &config.token) {
        metrics.inc("digigateway_client_auth_failure_total", &[]);
        return Err("invalid bearer token".into());
    }

    let (mut write, mut read) = socket.split();
    let queue = Arc::new(ClientQueue::new(
        config.client_queue_capacity,
        metrics.clone(),
        client_id,
    ));
    let writer_queue = queue.clone();
    let writer_metrics = metrics.clone();
    let writer = tokio::spawn(async move {
        let mut ping = tokio::time::interval(std::time::Duration::from_secs(15));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // tokio::time::interval fires once immediately. Consume that tick so a
        // control ping cannot race the mandatory hello/snapshot ordering for a
        // newly connected protocol client.
        ping.tick().await;
        loop {
            tokio::select! {
                msg = writer_queue.pop() => {
                    let Some(msg) = msg else { break; };
                    if let ServerMessage::Delta { envelope, .. } = &*msg {
                        writer_metrics.observe_latency_ms("digigateway_tick_to_client_ms", &[], (now_unix_ms() - envelope.ts_recv) as f64);
                    }
                    let text = match serde_json::to_string(&*msg) {
                        Ok(text) => text,
                        Err(_) => continue,
                    };
                    if write.send(Message::Text(text.into())).await.is_err() { break; }
                }
                _ = ping.tick() => {
                    if write.send(Message::Ping(Vec::new().into())).await.is_err() { break; }
                }
            }
        }
    });

    let session = format!("c{client_id}-{}", now_unix_ms());
    queue.push_critical(Arc::new(ServerMessage::Hello {
        envelope: Envelope::control(now_unix_ms()),
        protocol: PROTOCOL_VERSION,
        server: "digitrade-gateway".into(),
        session,
    }));
    tracing::info!(client_id, client = ?client, "client websocket authenticated");

    // Feed-level status forwarder.
    let cancel = CancellationToken::new();
    let mut active: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut status_rx = hub.subscribe_status();
    let status_queue = queue.clone();
    let status_cancel = cancel.clone();
    active.insert(
        "__status".into(),
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = status_cancel.cancelled() => break,
                    item = status_rx.recv() => {
                        match item {
                            Ok(msg) => status_queue.push(msg),
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(_) => break,
                        }
                    }
                }
            }
        }),
    );

    while let Some(frame) = read.next().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                tracing::debug!(client_id, error = %error, "websocket read error");
                break;
            }
        };
        match frame {
            Message::Text(text) => {
                if text.len() > config.max_frame_bytes {
                    push_error(
                        &queue,
                        "frame_too_large",
                        "protocol frame exceeds size limit",
                    );
                    continue;
                }
                let parsed: Result<ClientMessage, _> = serde_json::from_str(&text);
                match parsed {
                    Ok(ClientMessage::Sub { topics }) => {
                        if active.len().saturating_sub(1) + topics.len()
                            > config.max_subscriptions_per_connection
                        {
                            push_error(
                                &queue,
                                "subscription_cap",
                                "per-connection subscription cap exceeded",
                            );
                            continue;
                        }
                        for sub in topics {
                            handle_subscribe(
                                &hub,
                                &queue,
                                &metrics,
                                client_id,
                                sub.topic,
                                sub.resume_from,
                                &mut active,
                                cancel.clone(),
                            )
                            .await;
                        }
                    }
                    Ok(ClientMessage::Unsub { topics }) => {
                        for topic_text in topics {
                            if let Ok(topic) = parse_client_topic(&topic_text) {
                                let _ = hub.unsubscribe(client_id, topic.clone()).await;
                                if let Some(task) = active.remove(&topic_text) {
                                    task.abort();
                                }
                            }
                        }
                    }
                    Ok(ClientMessage::Ping { nonce }) => {
                        queue.push_critical(Arc::new(ServerMessage::Ping {
                            envelope: Envelope::control(now_unix_ms()),
                            nonce,
                        }));
                    }
                    Ok(ClientMessage::Hello { .. }) => {
                        push_error(&queue, "duplicate_hello", "hello already completed")
                    }
                    Err(error) => push_error(&queue, "malformed_json", &error.to_string()),
                }
            }
            Message::Ping(_) => {} // tungstenite/axum handles transport pong
            Message::Pong(_) => {}
            Message::Binary(_) => push_error(
                &queue,
                "unsupported_binary",
                "protocol v1 uses JSON text frames",
            ),
            Message::Close(_) => break,
        }
    }

    cancel.cancel();
    for (_, task) in active.drain() {
        task.abort();
    }
    hub.disconnect(client_id).await;
    queue.close();
    let _ = writer.await;
    metrics.gauge(
        "digigateway_client_queue_depth",
        &[("client", &client_id.to_string())],
        0.0,
    );
    Ok(())
}

async fn handle_subscribe(
    hub: &HubHandle,
    queue: &Arc<ClientQueue>,
    metrics: &Arc<Metrics>,
    client_id: u64,
    topic_text: String,
    resume_from: Option<u64>,
    active: &mut HashMap<String, JoinHandle<()>>,
    cancel: CancellationToken,
) {
    if active.contains_key(&topic_text) {
        push_error(queue, "duplicate_subscription", &topic_text);
        return;
    }
    let topic = match parse_client_topic(&topic_text) {
        Ok(topic) => topic,
        Err(error) => return push_error(queue, "invalid_topic", &error.to_string()),
    };
    let start = match hub.subscribe_start(client_id, topic.clone()).await {
        Ok(start) => start,
        Err(error) => return push_error(queue, "subscribe_start", &error.to_string()),
    };
    // Wait synchronously here for backfill. The read loop is per-client, so a
    // slow REST request cannot block other connections; outbound writing continues.
    if let Some(generation) = start.backfill_generation {
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            hub.await_backfill(topic.clone(), generation),
        )
        .await;
        if outcome.is_err() {
            push_error(
                queue,
                "backfill_timeout",
                "REST backfill timed out; continuing with live data",
            );
        }
    }
    let plan = match hub
        .subscribe_finish(client_id, topic.clone(), resume_from)
        .await
    {
        Ok(plan) => plan,
        Err(error) => {
            let _ = hub.unsubscribe(client_id, topic.clone()).await;
            return push_error(queue, "subscribe_finish", &error.to_string());
        }
    };
    if let Some(snapshot) = plan.snapshot {
        queue.push_critical(snapshot);
    }
    let mut last_seq = plan.baseline_seq;
    for missed in plan.missed {
        last_seq = last_seq.max(missed.envelope().seq);
        queue.push_critical(missed);
    }
    let mut receiver = plan.receiver;
    let forward_queue = queue.clone();
    let forward_hub = hub.clone();
    let forward_topic = topic.clone();
    let metrics = metrics.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                item = receiver.recv() => {
                    match item {
                        Ok(msg) => {
                            let seq = msg.envelope().seq;
                            if seq <= last_seq { continue; }
                            last_seq = seq;
                            forward_queue.push(msg);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                            metrics.add("digigateway_client_broadcast_lagged_total", &[], count);
                            if let Ok(snapshot) = forward_hub.resnapshot(forward_topic.clone()).await {
                                last_seq = snapshot.envelope().seq;
                                forward_queue.push_critical(snapshot);
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        }
    });
    active.insert(topic_text, task);
}

fn push_error(queue: &Arc<ClientQueue>, code: &str, message: &str) {
    queue.push_critical(Arc::new(ServerMessage::Error {
        envelope: Envelope::control(now_unix_ms()),
        code: code.into(),
        message: message.into(),
    }));
}

enum PushResult {
    Queued,
    Coalesced,
    Dropped,
}

pub struct ClientQueue {
    inner: Mutex<QueueInner>,
    notify: Notify,
    capacity: usize,
    metrics: Arc<Metrics>,
    client_id: u64,
}

struct QueueInner {
    queue: VecDeque<Arc<ServerMessage>>,
    closed: bool,
    degraded_pending: bool,
}

impl ClientQueue {
    pub fn new(capacity: usize, metrics: Arc<Metrics>, client_id: u64) -> Self {
        Self {
            inner: Mutex::new(QueueInner {
                queue: VecDeque::new(),
                closed: false,
                degraded_pending: false,
            }),
            notify: Notify::new(),
            capacity: capacity.max(8),
            metrics,
            client_id,
        }
    }

    pub fn push(&self, message: Arc<ServerMessage>) {
        self.push_inner(message, false);
    }

    pub fn push_critical(&self, message: Arc<ServerMessage>) {
        self.push_inner(message, true);
    }

    fn push_inner(&self, message: Arc<ServerMessage>, critical: bool) {
        let result = {
            let mut inner = self.inner.lock().expect("client queue poisoned");
            if inner.closed {
                PushResult::Dropped
            } else if inner.queue.len() < self.capacity {
                inner.queue.push_back(message);
                PushResult::Queued
            } else if coalescable(&message) && replace_coalescable(&mut inner.queue, &message) {
                PushResult::Coalesced
            } else if critical {
                if let Some(index) = inner.queue.iter().rposition(|old| coalescable(old)) {
                    inner.queue.remove(index);
                    inner.queue.push_back(message);
                    PushResult::Coalesced
                } else {
                    inner.degraded_pending = true;
                    PushResult::Dropped
                }
            } else {
                inner.degraded_pending = true;
                PushResult::Dropped
            }
        };
        match result {
            PushResult::Queued => {}
            PushResult::Coalesced => self
                .metrics
                .inc("digigateway_client_queue_coalesced_total", &[]),
            PushResult::Dropped => self.metrics.inc("digigateway_client_queue_drop_total", &[]),
        }
        self.metrics.gauge(
            "digigateway_client_queue_depth",
            &[("client", &self.client_id.to_string())],
            self.depth() as f64,
        );
        self.notify.notify_one();
    }

    pub async fn pop(&self) -> Option<Arc<ServerMessage>> {
        loop {
            {
                let mut inner = self.inner.lock().expect("client queue poisoned");
                if inner.degraded_pending && inner.queue.len() < self.capacity {
                    inner.degraded_pending = false;
                    inner.queue.push_front(Arc::new(ServerMessage::Status {
                        envelope: Envelope::control(now_unix_ms()),
                        feed: "client".into(),
                        state: FeedState::Degraded,
                        detail: "client queue overflow; coalesced or dropped intermediate updates"
                            .into(),
                    }));
                }
                if let Some(message) = inner.queue.pop_front() {
                    return Some(message);
                }
                if inner.closed {
                    return None;
                }
            }
            self.notify.notified().await;
        }
    }

    pub fn close(&self) {
        self.inner.lock().expect("client queue poisoned").closed = true;
        self.notify.notify_one();
    }

    pub fn depth(&self) -> usize {
        self.inner
            .lock()
            .expect("client queue poisoned")
            .queue
            .len()
    }
}

fn coalescable(message: &ServerMessage) -> bool {
    match message {
        ServerMessage::Delta { delta, .. } => delta.coalescable(),
        _ => false,
    }
}

fn replace_coalescable(
    queue: &mut VecDeque<Arc<ServerMessage>>,
    message: &Arc<ServerMessage>,
) -> bool {
    let ServerMessage::Delta {
        envelope, delta, ..
    } = &**message
    else {
        return false;
    };
    for old in queue.iter_mut().rev() {
        let ServerMessage::Delta {
            envelope: old_env,
            delta: old_delta,
            ..
        } = &**old
        else {
            continue;
        };
        if old_env.topic == envelope.topic && same_coalesce_class(delta, old_delta) {
            *old = message.clone();
            return true;
        }
    }
    false
}

fn same_coalesce_class(a: &DeltaPayload, b: &DeltaPayload) -> bool {
    matches!(
        (a, b),
        (DeltaPayload::Quote { .. }, DeltaPayload::Quote { .. })
            | (DeltaPayload::Depth { .. }, DeltaPayload::Depth { .. })
            | (
                DeltaPayload::Bar {
                    status: BarStatus::Forming,
                    ..
                },
                DeltaPayload::Bar {
                    status: BarStatus::Forming,
                    ..
                }
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(topic: &str, seq: u64, price: f64) -> Arc<ServerMessage> {
        Arc::new(ServerMessage::delta(
            topic.into(),
            seq,
            Some(1),
            1,
            DeltaPayload::Quote {
                bid: price,
                ask: price,
                bid_size: 1.0,
                ask_size: 1.0,
            },
        ))
    }

    #[tokio::test]
    async fn full_queue_coalesces_latest_quote_for_same_topic() {
        let queue = ClientQueue::new(8, Arc::new(Metrics::new()), 1);
        for i in 0..8 {
            queue.push(delta("quotes.SPY", i, 100.0));
        }
        queue.push(delta("quotes.SPY", 8, 101.0));
        assert_eq!(queue.depth(), 8);
        let mut saw = false;
        while let Some(msg) = queue.pop().await {
            if msg.envelope().seq == 8 {
                saw = true;
                break;
            }
            if msg.envelope().seq == 7 {
                break;
            }
        }
        assert!(saw);
    }
}
