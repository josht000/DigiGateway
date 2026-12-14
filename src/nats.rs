//! NATS market-data firehose publisher.
//!
//! The publisher owns per-subject sequence numbers. Sequences are assigned
//! only after an input is accepted into the publisher's bounded queue, so inputs
//! dropped because the queue is full never create sequence gaps. A publish
//! failure retries the exact same serialized payload before accepting later
//! messages, preserving ordering per subject as far as the process can.

use crate::metrics::Metrics;
use digitrade_proto::{
    Bar, BarStatus, FeedState, FirehoseMessage, STATUS_SUBJECT, bar_subject, quote_subject,
    trade_subject,
};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq)]
pub enum FirehoseInput {
    Trade {
        symbol: String,
        price: f64,
        size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Quote {
        symbol: String,
        bid: f64,
        ask: f64,
        bid_size: f64,
        ask_size: f64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Bar {
        symbol: String,
        tf: String,
        status: BarStatus,
        bar: Bar,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Status {
        feed: String,
        state: FeedState,
        detail: String,
        ts_recv: i64,
    },
}

impl FirehoseInput {
    fn subject(&self) -> String {
        match self {
            FirehoseInput::Trade { symbol, .. } => trade_subject(symbol),
            FirehoseInput::Quote { symbol, .. } => quote_subject(symbol),
            FirehoseInput::Bar { symbol, tf, .. } => bar_subject(symbol, tf),
            FirehoseInput::Status { .. } => STATUS_SUBJECT.to_owned(),
        }
    }
}

pub struct NatsPublisher {
    tx: mpsc::Sender<FirehoseInput>,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl NatsPublisher {
    pub fn spawn(url: String, metrics: Arc<Metrics>) -> Self {
        Self::spawn_with_capacity(url, metrics, 10_000)
    }

    pub fn spawn_with_capacity(url: String, metrics: Arc<Metrics>, capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity.max(8));
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let task_metrics = metrics.clone();
        let task = tokio::spawn(async move {
            publisher_loop(url, rx, task_metrics, task_cancel).await;
        });
        Self { tx, cancel, task }
    }

    /// Non-blocking enqueue. `false` means the bounded queue is full or the
    /// publisher is shutting down; callers count that as a drop before any
    /// subject sequence is assigned.
    pub fn try_publish(&self, input: FirehoseInput) -> bool {
        self.tx.try_send(input).is_ok()
    }

    pub fn queued(&self) -> usize {
        self.tx.max_capacity().saturating_sub(self.tx.capacity())
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

#[derive(Default)]
struct SubjectSequencer {
    next: HashMap<String, u64>,
}

impl SubjectSequencer {
    fn allocate(&mut self, subject: &str) -> u64 {
        let entry = self.next.entry(subject.to_owned()).or_insert(1);
        let seq = *entry;
        *entry = entry.saturating_add(1);
        seq
    }
}

fn encode_input(input: &FirehoseInput, seq: u64) -> Result<FirehoseMessage, String> {
    Ok(match input {
        FirehoseInput::Trade {
            symbol,
            price,
            size,
            ts_exchange,
            ts_recv,
        } => FirehoseMessage::Trade {
            symbol: digitrade_proto::nats_symbol(symbol),
            price: *price,
            size: *size,
            seq,
            ts_exchange: *ts_exchange,
            ts_recv: *ts_recv,
        },
        FirehoseInput::Quote {
            symbol,
            bid,
            ask,
            bid_size,
            ask_size,
            ts_exchange,
            ts_recv,
        } => FirehoseMessage::Quote {
            symbol: digitrade_proto::nats_symbol(symbol),
            bid: *bid,
            ask: *ask,
            bid_size: *bid_size,
            ask_size: *ask_size,
            seq,
            ts_exchange: *ts_exchange,
            ts_recv: *ts_recv,
        },
        FirehoseInput::Bar {
            symbol,
            tf,
            status,
            bar,
            ts_exchange,
            ts_recv,
        } => FirehoseMessage::Bar {
            symbol: digitrade_proto::nats_symbol(symbol),
            tf: tf.clone(),
            status: *status,
            bar: *bar,
            seq,
            ts_exchange: *ts_exchange,
            ts_recv: *ts_recv,
        },
        FirehoseInput::Status {
            feed,
            state,
            detail,
            ts_recv,
        } => FirehoseMessage::Status {
            feed: feed.clone(),
            state: *state,
            detail: detail.clone(),
            seq,
            ts_recv: *ts_recv,
            symbol: String::new(),
        },
    })
}

async fn connect_with_retry(
    url: &str,
    cancel: &CancellationToken,
    metrics: &Metrics,
) -> Option<async_nats::Client> {
    let mut delay = Duration::from_millis(200);
    loop {
        if cancel.is_cancelled() {
            return None;
        }
        match async_nats::connect(url).await {
            Ok(client) => {
                metrics.inc("digigateway_nats_connect_total", &[]);
                tracing::info!(url = %url, "connected to NATS");
                return Some(client);
            }
            Err(error) => {
                metrics.inc("digigateway_nats_connect_error_total", &[]);
                tracing::warn!(url = %url, error = %error, delay_ms = delay.as_millis() as u64, "NATS connect failed");
                tokio::select! {
                    _ = cancel.cancelled() => return None,
                    _ = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(Duration::from_secs(5));
            }
        }
    }
}

async fn publisher_loop(
    url: String,
    mut rx: mpsc::Receiver<FirehoseInput>,
    metrics: Arc<Metrics>,
    cancel: CancellationToken,
) {
    let mut sequencer = SubjectSequencer::default();
    let mut client: Option<async_nats::Client> = None;
    let mut retry: VecDeque<(String, Vec<u8>)> = VecDeque::new();

    loop {
        if cancel.is_cancelled() {
            break;
        }
        if client.is_none() {
            let Some(connected) = connect_with_retry(&url, &cancel, &metrics).await else {
                break;
            };
            client = Some(connected);
        }

        // Retry ordering-critical in-flight messages before accepting new work.
        while let Some((subject, payload)) = retry.pop_front() {
            let Some(active) = client.as_ref() else {
                retry.push_front((subject, payload));
                break;
            };
            match active
                .publish(subject.clone(), payload.clone().into())
                .await
            {
                Ok(()) => {
                    metrics.inc(
                        "digigateway_nats_publish_total",
                        &[("subject_class", subject_class(&subject))],
                    );
                }
                Err(error) => {
                    metrics.inc("digigateway_nats_publish_error_total", &[]);
                    tracing::warn!(error = %error, subject = %subject, "NATS publish failed; retrying after reconnect");
                    retry.push_front((subject, payload));
                    client = None;
                    break;
                }
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => break,
            input = rx.recv() => {
                let Some(input) = input else {
                    break;
                };
                let subject = input.subject();
                let seq = sequencer.allocate(&subject);
                let message = match encode_input(&input, seq) {
                    Ok(message) => message,
                    Err(error) => {
                        metrics.inc("digigateway_nats_encode_error_total", &[]);
                        tracing::error!(error = %error, subject = %subject, "failed to encode firehose input");
                        continue;
                    }
                };
                let payload = match serde_json::to_vec(&message) {
                    Ok(payload) => payload,
                    Err(error) => {
                        metrics.inc("digigateway_nats_encode_error_total", &[]);
                        tracing::error!(error = %error, subject = %subject, "failed to serialize firehose message");
                        continue;
                    }
                };
                let Some(active) = client.as_ref() else {
                    retry.push_back((subject, payload));
                    continue;
                };
                match active.publish(subject.clone(), payload.clone().into()).await {
                    Ok(()) => {
                        metrics.inc("digigateway_nats_publish_total", &[("subject_class", subject_class(&subject))]);
                    }
                    Err(error) => {
                        metrics.inc("digigateway_nats_publish_error_total", &[]);
                        tracing::warn!(error = %error, subject = %subject, "NATS publish failed; queued for reconnect");
                        retry.push_back((subject, payload));
                        client = None;
                    }
                }
            }
        }
    }
    tracing::info!("NATS publisher stopped");
}

fn subject_class(subject: &str) -> &'static str {
    if subject.starts_with("md.trade.") {
        "trade"
    } else if subject.starts_with("md.quote.") {
        "quote"
    } else if subject.starts_with("md.bar.") {
        "bar"
    } else if subject == STATUS_SUBJECT {
        "status"
    } else {
        "other"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequencer_is_monotonic_per_subject() {
        let mut sequencer = SubjectSequencer::default();
        assert_eq!(sequencer.allocate("md.trade.SPY"), 1);
        assert_eq!(sequencer.allocate("md.trade.SPY"), 2);
        assert_eq!(sequencer.allocate("md.quote.SPY"), 1);
        assert_eq!(sequencer.allocate("md.trade.SPY"), 3);
    }

    #[test]
    fn encoded_trade_uses_nats_normalized_symbol() {
        let input = FirehoseInput::Trade {
            symbol: "BTC/USD".into(),
            price: 1.0,
            size: 2.0,
            ts_exchange: Some(10),
            ts_recv: 11,
        };
        let message = encode_input(&input, 7).unwrap();
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["type"], "trade");
        assert_eq!(json["symbol"], "BTC-USD");
        assert_eq!(json["seq"], 7);
        assert_eq!(json["ts_exchange"], 10);
    }

    #[test]
    fn encoded_status_includes_empty_symbol_common_field() {
        let input = FirehoseInput::Status {
            feed: "alpaca-crypto".into(),
            state: FeedState::Stale,
            detail: "test".into(),
            ts_recv: 11,
        };
        let json = serde_json::to_value(encode_input(&input, 1).unwrap()).unwrap();
        assert_eq!(json["type"], "status");
        assert_eq!(json["symbol"], "");
        assert_eq!(json["state"], "stale");
    }

    #[test]
    fn subject_mapping_matches_contract() {
        assert_eq!(
            FirehoseInput::Trade {
                symbol: "BTC/USD".into(),
                price: 1.0,
                size: 1.0,
                ts_exchange: None,
                ts_recv: 1,
            }
            .subject(),
            "md.trade.BTC-USD"
        );
        assert_eq!(
            FirehoseInput::Bar {
                symbol: "BTC/USD".into(),
                tf: "1m".into(),
                status: BarStatus::Closed,
                bar: Bar::default(),
                ts_exchange: None,
                ts_recv: 1,
            }
            .subject(),
            "md.bar.BTC-USD.1m"
        );
    }
}
