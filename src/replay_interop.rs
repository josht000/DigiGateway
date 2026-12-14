//! Additive interoperability with ScanningServer replay-format v1.
//!
//! DigiGateway recordings intentionally store normalized raw upstream events.
//! ScanningServer replay files store NATS subjects and exact wire-v1 payloads.
//! This module converts the former to the latter without changing either
//! service's canonical runtime format.

use crate::bar_builder::{BarBuilder, BarBuilderEvent};
use crate::upstream::MarketEvent;
use digitrade_proto::{Bar, BarStatus, FirehoseMessage, bar_subject, quote_subject, trade_subject};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InteropStats {
    pub input_events: usize,
    pub output_lines: usize,
    pub skipped_clock_events: usize,
    pub skipped_depth_events: usize,
    pub malformed_events: usize,
}

pub struct Conversion {
    pub lines: Vec<Value>,
    pub stats: InteropStats,
}

pub fn convert_events(events: &[MarketEvent], timeframes: &[String]) -> Result<Conversion, String> {
    for tf in timeframes {
        if digitrade_proto::timeframe_seconds(tf).is_none() {
            return Err(format!("unsupported timeframe {tf}"));
        }
    }
    let mut converter = Converter::new(timeframes.to_vec());
    let mut lines = Vec::new();
    for event in events {
        lines.extend(converter.convert(event));
    }
    converter.stats.input_events = events.len();
    Ok(Conversion {
        lines,
        stats: converter.stats,
    })
}

struct Converter {
    sequences: BTreeMap<String, u64>,
    builders: BTreeMap<(String, String), BarBuilder>,
    timeframes: Vec<String>,
    stats: InteropStats,
}

impl Converter {
    fn new(timeframes: Vec<String>) -> Self {
        Self {
            sequences: BTreeMap::new(),
            builders: BTreeMap::new(),
            timeframes,
            stats: InteropStats::default(),
        }
    }

    fn seq(&mut self, subject: &str) -> u64 {
        let entry = self.sequences.entry(subject.to_owned()).or_insert(1);
        let seq = *entry;
        *entry += 1;
        seq
    }

    fn envelope(
        &mut self,
        subject: String,
        make: impl FnOnce(u64) -> FirehoseMessage,
        recorded_at: i64,
    ) -> Value {
        let seq = self.seq(&subject);
        json!({
            "version": 1,
            "recorded_at": recorded_at,
            "subject": subject,
            "payload": make(seq),
        })
    }

    fn convert(&mut self, event: &MarketEvent) -> Vec<Value> {
        let mut out = Vec::new();
        match event {
            MarketEvent::Clock { ts_ms, .. } => {
                self.stats.skipped_clock_events += 1;
                let keys: Vec<_> = self.builders.keys().cloned().collect();
                for (symbol, tf) in keys {
                    let events = self
                        .builders
                        .get_mut(&(symbol.clone(), tf.clone()))
                        .expect("key copied from builders")
                        .advance_clock(*ts_ms);
                    for builder_event in events {
                        if let Some(line) =
                            self.bar_event_line(&symbol, &tf, builder_event, Some(*ts_ms), *ts_ms)
                        {
                            out.push(line);
                        }
                    }
                }
            }
            MarketEvent::Trade {
                symbol,
                price,
                size,
                ts_exchange,
                ts_recv,
                ..
            } => {
                out.push(self.envelope(
                    trade_subject(symbol),
                    |seq| FirehoseMessage::Trade {
                        symbol: digitrade_proto::nats_symbol(symbol),
                        price: *price,
                        size: *size,
                        seq,
                        ts_exchange: *ts_exchange,
                        ts_recv: *ts_recv,
                    },
                    *ts_recv,
                ));
                if let Some(exchange_ms) = ts_exchange {
                    for tf in self.timeframes.clone() {
                        let key = (symbol.clone(), tf.clone());
                        let width = digitrade_proto::timeframe_seconds(&tf).unwrap_or(60);
                        let builder = self
                            .builders
                            .entry(key)
                            .or_insert_with(|| BarBuilder::new(width, 2_000));
                        let events = builder.on_trade(*exchange_ms, *price, *size);
                        for builder_event in events {
                            if let Some(line) = self.bar_event_line(
                                symbol,
                                &tf,
                                builder_event,
                                *ts_exchange,
                                *ts_recv,
                            ) {
                                out.push(line);
                            }
                        }
                    }
                } else {
                    self.stats.malformed_events += 1;
                }
            }
            MarketEvent::Quote {
                symbol,
                bid,
                ask,
                bid_size,
                ask_size,
                ts_exchange,
                ts_recv,
                ..
            } => {
                out.push(self.envelope(
                    quote_subject(symbol),
                    |seq| FirehoseMessage::Quote {
                        symbol: digitrade_proto::nats_symbol(symbol),
                        bid: *bid,
                        ask: *ask,
                        bid_size: *bid_size,
                        ask_size: *ask_size,
                        seq,
                        ts_exchange: *ts_exchange,
                        ts_recv: *ts_recv,
                    },
                    *ts_recv,
                ));
            }
            MarketEvent::Status {
                feed,
                state,
                detail,
                ts_recv,
            } => {
                out.push(self.envelope(
                    digitrade_proto::STATUS_SUBJECT.to_owned(),
                    |seq| FirehoseMessage::Status {
                        feed: feed.to_string(),
                        state: *state,
                        detail: detail.clone(),
                        seq,
                        ts_recv: *ts_recv,
                        symbol: String::new(),
                    },
                    *ts_recv,
                ));
            }
            MarketEvent::Depth { .. } => self.stats.skipped_depth_events += 1,
        }
        self.stats.output_lines += out.len();
        out
    }

    fn emit_bar(
        &mut self,
        symbol: &str,
        tf: &str,
        status: BarStatus,
        bar: Bar,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) -> Value {
        self.envelope(
            bar_subject(symbol, tf),
            |seq| FirehoseMessage::Bar {
                symbol: digitrade_proto::nats_symbol(symbol),
                tf: tf.to_owned(),
                status,
                bar,
                seq,
                ts_exchange,
                ts_recv,
            },
            ts_recv,
        )
    }

    fn bar_event_line(
        &mut self,
        symbol: &str,
        tf: &str,
        event: BarBuilderEvent,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    ) -> Option<Value> {
        match event {
            BarBuilderEvent::Forming { bar } => {
                Some(self.emit_bar(symbol, tf, BarStatus::Forming, bar, ts_exchange, ts_recv))
            }
            BarBuilderEvent::Closed { bar, .. } => {
                Some(self.emit_bar(symbol, tf, BarStatus::Closed, bar, ts_exchange, ts_recv))
            }
            BarBuilderEvent::LateIgnored { .. } => None,
        }
    }
}

/// Validate the parts of replay_format_v1 that are cheaply checkable in
/// process: version, subject/payload presence, exact common payload keys, and
/// nondecreasing `recorded_at` ordering.
pub fn validate_scanning_lines(lines: &[Value]) -> Result<(), String> {
    let mut last = 0i64;
    let mut sequences: BTreeMap<String, u64> = BTreeMap::new();
    for (index, line) in lines.iter().enumerate() {
        let line_no = index + 1;
        if line.get("version").and_then(Value::as_u64) != Some(1) {
            return Err(format!("line {line_no}: version is not 1"));
        }
        let recorded_at = line
            .get("recorded_at")
            .and_then(Value::as_i64)
            .ok_or_else(|| format!("line {line_no}: missing recorded_at"))?;
        if recorded_at < last {
            return Err(format!("line {line_no}: recorded_at ordering regression"));
        }
        last = recorded_at;
        let subject = line
            .get("subject")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("line {line_no}: missing subject"))?
            .to_owned();
        let payload = line
            .get("payload")
            .ok_or_else(|| format!("line {line_no}: missing payload"))?;
        for key in ["type", "symbol", "seq", "ts_recv"] {
            if payload.get(key).is_none() {
                return Err(format!("line {line_no}: payload missing {key}"));
            }
        }
        let seq = payload
            .get("seq")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        let expected = sequences.entry(subject).or_insert(1);
        if seq != *expected {
            return Err(format!(
                "line {line_no}: subject seq {seq}, expected {expected}"
            ));
        }
        *expected += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream::CRYPTO_FEED;

    #[test]
    fn conversion_is_valid_replay_format_and_sequences_per_subject() {
        let events = vec![
            MarketEvent::Clock {
                feed: CRYPTO_FEED,
                ts_ms: 1_000,
            },
            MarketEvent::Trade {
                feed: CRYPTO_FEED,
                symbol: "BTC/USD".into(),
                price: 10.0,
                size: 1.0,
                ts_exchange: Some(1_000),
                ts_recv: 1_010,
            },
            MarketEvent::Clock {
                feed: CRYPTO_FEED,
                ts_ms: 31_000,
            },
            MarketEvent::Quote {
                feed: CRYPTO_FEED,
                symbol: "BTC/USD".into(),
                bid: 9.0,
                ask: 11.0,
                bid_size: 1.0,
                ask_size: 1.0,
                ts_exchange: Some(31_000),
                ts_recv: 31_010,
            },
        ];
        let conversion = convert_events(&events, &["30s".into(), "1m".into()]).unwrap();
        validate_scanning_lines(&conversion.lines).unwrap();
        assert!(
            conversion
                .lines
                .iter()
                .any(|line| line["subject"] == "md.trade.BTC-USD")
        );
        assert!(
            conversion
                .lines
                .iter()
                .any(|line| line["subject"] == "md.bar.BTC-USD.30s")
        );
        assert!(
            conversion
                .lines
                .iter()
                .any(|line| line["payload"]["type"] == "bar")
        );
    }
}
