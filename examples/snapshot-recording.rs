//! Snapshot or trim an actively growing recording into a complete zstd artifact.
//!
//! Usage:
//!   cargo run --example snapshot-recording -- active.jsonl.zst out.jsonl.zst [maxSeconds]
//!
//! The input may be incomplete because its owning process is still writing it.
//! Complete event lines are copied semantically into a fresh footer-finalized
//! recording. The original input is never modified or deleted.

use digitrade_gateway::recording::{read_recording, read_recording_lenient, write_recording};
use digitrade_gateway::upstream::MarketEvent;
use serde_json::json;
use std::path::PathBuf;

fn event_time(event: &MarketEvent) -> i64 {
    match event {
        MarketEvent::Clock { ts_ms, .. } => *ts_ms,
        MarketEvent::Trade { ts_recv, .. }
        | MarketEvent::Quote { ts_recv, .. }
        | MarketEvent::Depth { ts_recv, .. }
        | MarketEvent::Status { ts_recv, .. } => *ts_recv,
    }
}

fn main() {
    let input = PathBuf::from(
        std::env::args()
            .nth(1)
            .expect("usage: snapshot-recording <input.jsonl.zst> <output.jsonl.zst> [maxSeconds]"),
    );
    let output = PathBuf::from(std::env::args().nth(2).expect("missing output path"));
    let max_seconds = std::env::args().nth(3).and_then(|v| v.parse::<i64>().ok());
    let read = read_recording_lenient(&input).unwrap_or_else(|e| panic!("{e}"));
    if read.events.is_empty() {
        panic!("input contains no complete events");
    }
    let start = event_time(&read.events[0]);
    let mut events = read.events;
    let input_events = events.len();
    if let Some(seconds) = max_seconds {
        let max_span_ms = seconds.max(0) * 1000;
        events.retain(|event| event_time(event).saturating_sub(start) <= max_span_ms);
    }
    write_recording(&output, &events).unwrap_or_else(|e| panic!("write output: {e}"));
    // Strictly decode the output immediately. A snapshot is only useful as a
    // shared regression asset if canonical readers accept it without leniency.
    let verified = read_recording(&output).unwrap_or_else(|e| panic!("verify output: {e}"));
    let first = verified.first().map(event_time).unwrap_or_default();
    let last = verified.last().map(event_time).unwrap_or_default();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "type":"recording_snapshot",
            "input": input,
            "output": output,
            "inputEvents": input_events,
            "outputEvents": verified.len(),
            "completeInputEventLines": read.complete_event_lines,
            "truncatedFinalLine": read.truncated_final_line,
            "decodeError": read.decode_error,
            "first": first,
            "last": last,
            "spanMs": last.saturating_sub(first),
            "maxSeconds": max_seconds,
            "strictVerify": true,
        }))
        .unwrap()
    );
}
