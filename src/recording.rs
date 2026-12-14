//! Compressed JSONL session recording and deterministic replay.

use crate::upstream::{CRYPTO_FEED, DepthUpdate, MarketEvent};
use digitrade_proto::{DepthLevel, FeedState};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

pub const RECORDING_FORMAT: &str = "digigateway-recording";
pub const RECORDING_VERSION: u32 = 1;

pub struct RecordingHandle {
    cancel: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<Result<PathBuf, String>>,
}

impl RecordingHandle {
    /// Request shutdown and wait briefly for the zstd frame footer. Without
    /// this footer a compressed recording cannot be decoded by standard zstd
    /// readers, so graceful shutdown is part of the recording format contract.
    pub async fn shutdown(self) -> Option<Result<PathBuf, String>> {
        self.cancel.cancel();
        match tokio::time::timeout(Duration::from_secs(3), self.task).await {
            Ok(result) => {
                Some(result.unwrap_or_else(|e| Err(format!("recorder task failed: {e}"))))
            }
            Err(_) => None,
        }
    }
}

pub fn spawn_recorder(
    mut rx: mpsc::Receiver<MarketEvent>,
    directory: PathBuf,
    flush_interval: Duration,
) -> RecordingHandle {
    let cancel = tokio_util::sync::CancellationToken::new();
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        std::fs::create_dir_all(&directory).map_err(|e| format!("create recording dir: {e}"))?;
        let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
        let path = directory.join(format!("session-{stamp}-{}.jsonl.zst", std::process::id()));
        let file = File::create(&path).map_err(|e| format!("create {}: {e}", path.display()))?;
        let mut encoder = zstd::stream::write::Encoder::new(BufWriter::new(file), 3)
            .map_err(|e| format!("zstd encoder: {e}"))?;
        write_line(
            &mut encoder,
            &json!({"format": RECORDING_FORMAT, "version": RECORDING_VERSION}),
        )?;
        let mut flush = tokio::time::interval(flush_interval.max(Duration::from_millis(100)));
        flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = task_cancel.cancelled() => break,
                event = rx.recv() => {
                    let Some(event) = event else { break };
                    let line = encode_event(&event);
                    write_line(&mut encoder, &line)?;
                }
                _ = flush.tick() => {
                    encoder.flush().map_err(|e| format!("recording flush: {e}"))?;
                }
            }
        }
        encoder
            .flush()
            .map_err(|e| format!("recording flush: {e}"))?;
        let writer = encoder
            .finish()
            .map_err(|e| format!("recording finish: {e}"))?;
        drop(writer);
        tracing::info!(path = %path.display(), "session recording closed");
        Ok(path)
    });
    RecordingHandle { cancel, task }
}

/// Write a complete, footer-finalized recording. Used by snapshot/trim tools
/// when producing bounded regression assets from an actively growing capture.
pub fn write_recording(path: &Path, events: &[MarketEvent]) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    let file = File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
    let mut encoder = zstd::stream::write::Encoder::new(BufWriter::new(file), 3)
        .map_err(|e| format!("zstd encoder: {e}"))?;
    write_line(
        &mut encoder,
        &json!({"format": RECORDING_FORMAT, "version": RECORDING_VERSION}),
    )?;
    for event in events {
        write_line(&mut encoder, &encode_event(event))?;
    }
    encoder
        .finish()
        .map_err(|e| format!("recording finish: {e}"))?;
    Ok(())
}

fn write_line(writer: &mut impl Write, value: &Value) -> Result<(), String> {
    serde_json::to_writer(&mut *writer, value).map_err(|e| format!("recording encode: {e}"))?;
    writer
        .write_all(b"\n")
        .map_err(|e| format!("recording write: {e}"))
}

fn encode_event(event: &MarketEvent) -> Value {
    match event {
        MarketEvent::Clock { feed, ts_ms } => json!({"kind":"clock","feed":feed,"ts_ms":ts_ms}),
        MarketEvent::Trade {
            feed,
            symbol,
            price,
            size,
            ts_exchange,
            ts_recv,
        } => {
            json!({"kind":"trade","feed":feed,"symbol":symbol,"price":price,"size":size,"ts_exchange":ts_exchange,"ts_recv":ts_recv})
        }
        MarketEvent::Quote {
            feed,
            symbol,
            bid,
            ask,
            bid_size,
            ask_size,
            ts_exchange,
            ts_recv,
        } => {
            json!({"kind":"quote","feed":feed,"symbol":symbol,"bid":bid,"ask":ask,"bid_size":bid_size,"ask_size":ask_size,"ts_exchange":ts_exchange,"ts_recv":ts_recv})
        }
        MarketEvent::Depth {
            feed,
            symbol,
            update,
            ts_exchange,
            ts_recv,
        } => {
            json!({"kind":"depth","feed":feed,"symbol":symbol,"reset":update.reset,"bids":update.bids,"asks":update.asks,"ts_exchange":ts_exchange,"ts_recv":ts_recv})
        }
        MarketEvent::Status {
            feed,
            state,
            detail,
            ts_recv,
        } => {
            json!({"kind":"status","feed":feed,"state":feed_state_name(*state),"detail":detail,"ts_recv":ts_recv})
        }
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

fn parse_state(value: &str) -> FeedState {
    match value {
        "connected" => FeedState::Connected,
        "degraded" => FeedState::Degraded,
        "stale" => FeedState::Stale,
        "recovered" => FeedState::Recovered,
        _ => FeedState::Disconnected,
    }
}

fn levels(value: Option<&Value>) -> Vec<DepthLevel> {
    serde_json::from_value(value.cloned().unwrap_or(Value::Null)).unwrap_or_default()
}

fn decode_event(value: &Value) -> Result<MarketEvent, String> {
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .ok_or("missing kind")?;
    let feed: &'static str = match value
        .get("feed")
        .and_then(Value::as_str)
        .unwrap_or(CRYPTO_FEED)
    {
        "alpaca-stocks" => crate::upstream::STOCKS_FEED,
        _ => CRYPTO_FEED,
    };
    let i64v = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_i64)
            .ok_or_else(|| format!("missing {key}"))
    };
    let f64v = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_f64)
            .ok_or_else(|| format!("missing {key}"))
    };
    let symbol = || {
        value
            .get("symbol")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| "missing symbol".to_owned())
    };
    let opt_i64 = |key: &str| value.get(key).and_then(Value::as_i64);
    Ok(match kind {
        "clock" => MarketEvent::Clock {
            feed,
            ts_ms: i64v("ts_ms")?,
        },
        "trade" => MarketEvent::Trade {
            feed,
            symbol: symbol()?,
            price: f64v("price")?,
            size: f64v("size")?,
            ts_exchange: opt_i64("ts_exchange"),
            ts_recv: i64v("ts_recv")?,
        },
        "quote" => MarketEvent::Quote {
            feed,
            symbol: symbol()?,
            bid: f64v("bid")?,
            ask: f64v("ask")?,
            bid_size: f64v("bid_size")?,
            ask_size: f64v("ask_size")?,
            ts_exchange: opt_i64("ts_exchange"),
            ts_recv: i64v("ts_recv")?,
        },
        "depth" => MarketEvent::Depth {
            feed,
            symbol: symbol()?,
            update: DepthUpdate {
                bids: levels(value.get("bids")),
                asks: levels(value.get("asks")),
                reset: value.get("reset").and_then(Value::as_bool).unwrap_or(false),
            },
            ts_exchange: opt_i64("ts_exchange"),
            ts_recv: i64v("ts_recv")?,
        },
        "status" => MarketEvent::Status {
            feed,
            state: parse_state(
                value
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("disconnected"),
            ),
            detail: value
                .get("detail")
                .and_then(Value::as_str)
                .unwrap_or("replay status")
                .to_owned(),
            ts_recv: i64v("ts_recv")?,
        },
        _ => return Err(format!("unknown event kind {kind}")),
    })
}

pub fn read_recording(path: &Path) -> Result<Vec<MarketEvent>, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut decoder =
        zstd::stream::read::Decoder::new(file).map_err(|e| format!("zstd decoder: {e}"))?;
    let mut text = String::new();
    decoder
        .read_to_string(&mut text)
        .map_err(|e| format!("decode recording: {e}"))?;
    let mut lines = text.lines();
    let header = lines.next().ok_or("empty recording")?;
    let header: Value =
        serde_json::from_str(header).map_err(|e| format!("recording header JSON: {e}"))?;
    if header.get("format").and_then(Value::as_str) != Some(RECORDING_FORMAT)
        || header.get("version").and_then(Value::as_u64) != Some(u64::from(RECORDING_VERSION))
    {
        return Err("unsupported recording format/version".into());
    }
    lines
        .enumerate()
        .map(|(index, line)| {
            let value: Value = serde_json::from_str(line)
                .map_err(|e| format!("recording line {} JSON: {e}", index + 2))?;
            decode_event(&value).map_err(|e| format!("recording line {}: {e}", index + 2))
        })
        .collect()
}

#[derive(Clone, Debug)]
pub struct LenientRecordingRead {
    pub events: Vec<MarketEvent>,
    pub complete_event_lines: usize,
    pub truncated_final_line: bool,
    pub decode_error: Option<String>,
}

/// Decode every complete JSON event line available from a recording, tolerating
/// a missing zstd footer/truncated tail. This is intentionally separate from
/// strict `read_recording`: canonical replay and tests must reject incomplete
/// files, while operations need a safe way to snapshot an actively growing
/// coordinator-owned capture without disturbing its process.
pub fn read_recording_lenient(path: &Path) -> Result<LenientRecordingRead, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let decoder =
        zstd::stream::read::Decoder::new(file).map_err(|e| format!("zstd decoder: {e}"))?;
    let mut reader = BufReader::new(decoder);
    let mut line = String::new();
    let mut decode_error = None;
    let header_len = match reader.read_line(&mut line) {
        Ok(len) => len,
        Err(error) => {
            decode_error = Some(error.to_string());
            0
        }
    };
    if header_len == 0 || !line.ends_with('\n') {
        return Err(format!(
            "recording header incomplete{}",
            decode_error
                .as_deref()
                .map(|e| format!(": {e}"))
                .unwrap_or_default()
        ));
    }
    let header: Value =
        serde_json::from_str(line.trim_end()).map_err(|e| format!("recording header JSON: {e}"))?;
    if header.get("format").and_then(Value::as_str) != Some(RECORDING_FORMAT)
        || header.get("version").and_then(Value::as_u64) != Some(u64::from(RECORDING_VERSION))
    {
        return Err("unsupported recording format/version".into());
    }

    let mut events = Vec::new();
    let mut complete_event_lines = 0usize;
    let mut truncated_final_line = false;
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if !line.ends_with('\n') {
                    truncated_final_line = !line.trim().is_empty();
                    break;
                }
                let text = line.trim_end();
                if text.is_empty() {
                    continue;
                }
                let value: Value = serde_json::from_str(text).map_err(|e| {
                    format!("recording line {} JSON: {e}", complete_event_lines + 2)
                })?;
                events
                    .push(decode_event(&value).map_err(|e| {
                        format!("recording line {}: {e}", complete_event_lines + 2)
                    })?);
                complete_event_lines += 1;
            }
            Err(error) => {
                decode_error = Some(error.to_string());
                break;
            }
        }
    }
    Ok(LenientRecordingRead {
        events,
        complete_event_lines,
        truncated_final_line,
        decode_error,
    })
}

fn event_time(event: &MarketEvent) -> i64 {
    match event {
        MarketEvent::Clock { ts_ms, .. } => *ts_ms,
        MarketEvent::Trade { ts_recv, .. }
        | MarketEvent::Quote { ts_recv, .. }
        | MarketEvent::Depth { ts_recv, .. }
        | MarketEvent::Status { ts_recv, .. } => *ts_recv,
    }
}

#[derive(Debug)]
pub struct ReplayControl {
    speed_bits: AtomicU64,
}

impl ReplayControl {
    pub fn new(speed: f64) -> Arc<Self> {
        Arc::new(Self {
            speed_bits: AtomicU64::new(clamp_speed(speed).to_bits()),
        })
    }

    pub fn speed(&self) -> f64 {
        f64::from_bits(self.speed_bits.load(Ordering::Relaxed))
    }

    pub fn set_speed(&self, speed: f64) -> f64 {
        let speed = clamp_speed(speed);
        self.speed_bits.store(speed.to_bits(), Ordering::Relaxed);
        speed
    }
}

fn clamp_speed(speed: f64) -> f64 {
    if speed.is_finite() {
        speed.clamp(0.1, 10.0)
    } else {
        1.0
    }
}

pub async fn replay_file(
    path: PathBuf,
    speed_control: Arc<ReplayControl>,
    events: mpsc::Sender<MarketEvent>,
    loop_forever: bool,
) -> Result<(), String> {
    let recording = read_recording(&path)?;
    if recording.is_empty() {
        return Err("recording contains no events".into());
    }
    loop {
        let mut last = event_time(&recording[0]);
        for event in &recording {
            let ts = event_time(event);
            let gap_ms = ts.saturating_sub(last).max(0) as u64;
            last = ts.max(last);
            if gap_ms > 0 {
                let speed = speed_control.speed();
                tokio::time::sleep(Duration::from_secs_f64(gap_ms as f64 / 1000.0 / speed)).await;
            }
            if events.send(event.clone()).await.is_err() {
                return Err("replay event queue closed".into());
            }
        }
        if !loop_forever {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_round_trip_preserves_trade_clock_and_status() {
        let path =
            std::env::temp_dir().join(format!("dg-rec-test-{}.jsonl.zst", std::process::id()));
        {
            let file = File::create(&path).unwrap();
            let mut enc = zstd::stream::write::Encoder::new(file, 1).unwrap();
            write_line(
                &mut enc,
                &json!({"format":RECORDING_FORMAT,"version":RECORDING_VERSION}),
            )
            .unwrap();
            write_line(
                &mut enc,
                &encode_event(&MarketEvent::Clock {
                    feed: CRYPTO_FEED,
                    ts_ms: 1000,
                }),
            )
            .unwrap();
            write_line(
                &mut enc,
                &encode_event(&MarketEvent::Trade {
                    feed: CRYPTO_FEED,
                    symbol: "BTC/USD".into(),
                    price: 1.0,
                    size: 2.0,
                    ts_exchange: Some(900),
                    ts_recv: 1000,
                }),
            )
            .unwrap();
            write_line(
                &mut enc,
                &encode_event(&MarketEvent::Status {
                    feed: CRYPTO_FEED,
                    state: FeedState::Connected,
                    detail: "ok".into(),
                    ts_recv: 1000,
                }),
            )
            .unwrap();
            enc.finish().unwrap();
        }
        let events = read_recording(&path).unwrap();
        assert_eq!(events.len(), 3);
        assert!(matches!(events[0], MarketEvent::Clock { ts_ms: 1000, .. }));
        assert!(matches!(events[1], MarketEvent::Trade { ref symbol, .. } if symbol == "BTC/USD"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn replay_speed_is_clamped() {
        let control = ReplayControl::new(99.0);
        assert_eq!(control.speed(), 10.0);
        assert_eq!(control.set_speed(0.0), 0.1);
    }
}
