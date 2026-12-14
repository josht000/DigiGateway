//! Convert DigiGateway raw upstream recordings to ScanningServer replay-format v1.
//!
//! Usage:
//!   cargo run --example convert-recording -- input.jsonl.zst output.jsonl.gz [30s,1m]
//!
//! The converter is additive interop: it never changes DigiGateway's source
//! recording format. Raw trades/quotes/status are mapped one-to-one. Bar
//! messages are regenerated with the same BarBuilder logic because the source
//! recording intentionally stores raw upstream events rather than NATS output.

use digitrade_gateway::recording::read_recording;
use digitrade_gateway::replay_interop::{convert_events, validate_scanning_lines};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let usage = "usage: convert-recording <input.jsonl.zst> <output.jsonl[.gz]> [timeframes]";
    let input = PathBuf::from(args.next().ok_or(usage)?);
    let output = PathBuf::from(args.next().ok_or(usage)?);
    let timeframes = args
        .next()
        .unwrap_or_else(|| "30s,1m".into())
        .split(',')
        .map(str::trim)
        .filter(|tf| !tf.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();

    let events = read_recording(&input)?;
    let conversion = convert_events(&events, &timeframes)?;
    validate_scanning_lines(&conversion.lines)?;

    let file = File::create(&output).map_err(|e| format!("create {}: {e}", output.display()))?;
    let mut writer: Box<dyn Write> = if output.extension().and_then(|v| v.to_str()) == Some("gz") {
        Box::new(GzEncoder::new(BufWriter::new(file), Compression::default()))
    } else {
        Box::new(BufWriter::new(file))
    };
    for line in &conversion.lines {
        serde_json::to_writer(&mut *writer, line).map_err(|e| format!("encode output: {e}"))?;
        writer
            .write_all(b"\n")
            .map_err(|e| format!("write output: {e}"))?;
    }
    writer.flush().map_err(|e| format!("flush output: {e}"))?;
    println!(
        "input_events={} output_lines={} skipped_clock={} skipped_depth={} malformed={} output={}",
        conversion.stats.input_events,
        conversion.stats.output_lines,
        conversion.stats.skipped_clock_events,
        conversion.stats.skipped_depth_events,
        conversion.stats.malformed_events,
        output.display()
    );
    Ok(())
}
