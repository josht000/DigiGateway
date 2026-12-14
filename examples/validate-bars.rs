//! Independent differential validation of trade-built 1m bars against Alpaca REST.
//!
//! Usage:
//!   cargo run --example validate-bars -- recordings/sample-crypto.jsonl.zst BTC/USD
//!
//! Tolerance rules are documented in docs/rest_differential.md. In short:
//! crypto-empty minutes are ignored; volume and volume-weighted average price
//! are strict because they are trade-derived; OHLC is compared as an envelope
//! because Alpaca crypto REST bar OHLC is demonstrably quote-influenced.

use digitrade_gateway::backfill::AlpacaRest;
use digitrade_gateway::config::GatewayConfig;
use digitrade_gateway::recording::read_recording;
use digitrade_gateway::upstream::MarketEvent;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug)]
struct Agg {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    pv: f64,
    count: usize,
}

const VOLUME_REL_TOLERANCE: f64 = 0.02;
const VWAP_REL_TOLERANCE: f64 = 0.0005;
const PRICE_ENVELOPE_REL_TOLERANCE: f64 = 0.002;

fn raw_ts_seconds(value: &serde_json::Value) -> Option<i64> {
    let text = value.get("t")?.as_str()?;
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|ts| ts.timestamp())
}

fn raw_f64(value: &serde_json::Value, key: &str) -> Option<f64> {
    value.get(key)?.as_f64()
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let input = PathBuf::from(
        std::env::args()
            .nth(1)
            .ok_or("usage: validate-bars <recording.jsonl.zst> <symbol>")?,
    );
    let symbol = std::env::args().nth(2).unwrap_or_else(|| "BTC/USD".into());
    let events = read_recording(&input)?;
    let mut minutes: BTreeMap<i64, Agg> = BTreeMap::new();
    for event in &events {
        let MarketEvent::Trade {
            symbol: event_symbol,
            price,
            size,
            ts_exchange: Some(ts_ms),
            ..
        } = event
        else {
            continue;
        };
        if event_symbol != &symbol || *size <= 0.0 || *price <= 0.0 {
            continue;
        }
        let minute = (*ts_ms / 1000).div_euclid(60) * 60;
        minutes
            .entry(minute)
            .and_modify(|bar| {
                bar.high = bar.high.max(*price);
                bar.low = bar.low.min(*price);
                bar.close = *price;
                bar.volume += *size;
                bar.pv += *price * *size;
                bar.count += 1;
            })
            .or_insert(Agg {
                open: *price,
                high: *price,
                low: *price,
                close: *price,
                volume: *size,
                pv: *price * *size,
                count: 1,
            });
    }
    if minutes.is_empty() {
        return Err(format!("recording contains no trades for {symbol}"));
    }
    let start = *minutes.keys().next().unwrap();
    let end = *minutes.keys().next_back().unwrap() + 60;
    let config = GatewayConfig::load().map_err(|e| e.to_string())?;
    let alpaca = config.alpaca.ok_or("Alpaca credentials unavailable")?;
    let rest = AlpacaRest::new(alpaca)?;
    let vendor = rest.bars_raw(&symbol, "1Min", start, end, 5).await?;

    let mut comparisons = Vec::new();
    let mut volume_violations = 0usize;
    let mut vwap_violations = 0usize;
    let mut envelope_violations = 0usize;
    let mut missing_vendor = 0usize;
    for (ts, ours) in &minutes {
        let Some(vendor_bar) = vendor.iter().find(|bar| raw_ts_seconds(bar) == Some(*ts)) else {
            missing_vendor += 1;
            continue;
        };
        let vendor_open = raw_f64(vendor_bar, "o").unwrap_or_default();
        let vendor_high = raw_f64(vendor_bar, "h").unwrap_or_default();
        let vendor_low = raw_f64(vendor_bar, "l").unwrap_or_default();
        let vendor_close = raw_f64(vendor_bar, "c").unwrap_or_default();
        let vendor_volume = raw_f64(vendor_bar, "v").unwrap_or_default();
        let vendor_vwap = raw_f64(vendor_bar, "vw");
        let volume_diff = (ours.volume - vendor_volume).abs();
        let volume_rel = volume_diff / ours.volume.max(vendor_volume).max(f64::EPSILON);
        let our_vwap = ours.pv / ours.volume;
        let vwap_rel =
            vendor_vwap.map(|vendor| (our_vwap - vendor).abs() / vendor.abs().max(f64::EPSILON));
        let envelope_pad = vendor_high.max(vendor_low.abs()).abs() * PRICE_ENVELOPE_REL_TOLERANCE;
        let within_envelope = [ours.open, ours.high, ours.low, ours.close]
            .iter()
            .all(|price| {
                *price >= vendor_low - envelope_pad && *price <= vendor_high + envelope_pad
            });
        if volume_rel > VOLUME_REL_TOLERANCE {
            volume_violations += 1;
        }
        if vwap_rel.is_some_and(|rel| rel > VWAP_REL_TOLERANCE) {
            vwap_violations += 1;
        }
        if !within_envelope {
            envelope_violations += 1;
        }
        comparisons.push(json!({
            "ts": ts,
            "trades": ours.count,
            "our": {"open":ours.open,"high":ours.high,"low":ours.low,"close":ours.close,"volume":ours.volume,"vwap":our_vwap},
            "vendor": {"open":vendor_open,"high":vendor_high,"low":vendor_low,"close":vendor_close,"volume":vendor_volume,"vwap":vendor_vwap},
            "volume_rel_diff": volume_rel,
            "vwap_rel_diff": vwap_rel,
            "within_vendor_price_envelope": within_envelope,
        }));
    }
    let pass = missing_vendor == 0
        && volume_violations == 0
        && vwap_violations == 0
        && envelope_violations == 0;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "type":"bar_differential_summary",
            "input": input,
            "symbol": symbol,
            "window": {"start":start,"end":end},
            "trade_bearing_minutes": minutes.len(),
            "vendor_bars": vendor.len(),
            "compared": comparisons.len(),
            "missing_vendor": missing_vendor,
            "volume_violations": volume_violations,
            "vwap_violations": vwap_violations,
            "envelope_violations": envelope_violations,
            "tolerances": {
                "volume_relative": VOLUME_REL_TOLERANCE,
                "vwap_relative": VWAP_REL_TOLERANCE,
                "price_envelope_relative": PRICE_ENVELOPE_REL_TOLERANCE,
                "empty_minutes": "ignored"
            },
            "comparisons": comparisons,
            "pass": pass
        }))
        .map_err(|e| e.to_string())?
    );
    if pass {
        Ok(())
    } else {
        Err("bar differential validation failed".into())
    }
}
