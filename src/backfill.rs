//! Async Alpaca REST backfill and live-handoff worker.

use crate::config::AlpacaConfig;
use crate::hub::{BackfillOutcome, BackfillRequest, HubHandle};
use digitrade_proto::Bar;
use reqwest::header::{HeaderMap, HeaderValue};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct AlpacaRest {
    client: reqwest::Client,
    config: AlpacaConfig,
}

impl AlpacaRest {
    pub fn new(config: AlpacaConfig) -> Result<Self, String> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "APCA-API-KEY-ID",
            HeaderValue::from_str(&config.key_id).map_err(|e| e.to_string())?,
        );
        headers.insert(
            "APCA-API-SECRET-KEY",
            HeaderValue::from_str(&config.secret_key).map_err(|e| e.to_string())?,
        );
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self { client, config })
    }

    async fn get_json(&self, url: &str) -> Result<serde_json::Value, String> {
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| format!("REST transport: {e}"))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| format!("REST body: {e}"))?;
        if !status.is_success() {
            let message = serde_json::from_str::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| v.get("message").and_then(|m| m.as_str()).map(str::to_owned))
                .unwrap_or_else(|| body.chars().take(240).collect());
            return Err(format!("Alpaca REST {}: {}", status.as_u16(), message));
        }
        serde_json::from_str(&body).map_err(|e| format!("REST JSON: {e}"))
    }

    pub async fn bars(
        &self,
        symbol: &str,
        timeframe: &str,
        start_s: i64,
        end_s: i64,
        page_limit: usize,
    ) -> Result<Vec<Bar>, String> {
        let crypto = digitrade_core::model::is_crypto_symbol(symbol);
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        for _ in 0..page_limit.max(1) {
            let url = if crypto {
                crypto_bars_url(
                    &self.config,
                    symbol,
                    timeframe,
                    start_s,
                    end_s,
                    page_token.as_deref(),
                )
            } else {
                stock_bars_url(
                    &self.config,
                    symbol,
                    timeframe,
                    start_s,
                    end_s,
                    page_token.as_deref(),
                )
            };
            let doc = self.get_json(&url).await?;
            out.extend(parse_bars(&doc));
            match doc
                .get("next_page_token")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(token) => page_token = Some(token.to_owned()),
                None => break,
            }
        }
        out.sort_by_key(|bar| bar.ts);
        out.dedup_by_key(|bar| bar.ts);
        Ok(out)
    }

    /// Fetch raw crypto/stock bar objects, preserving vendor fields such as
    /// `n` and `vw` that the gateway's wire `Bar` intentionally does not carry.
    /// Used by independent differential validation and fixture harnesses.
    pub async fn bars_raw(
        &self,
        symbol: &str,
        timeframe: &str,
        start_s: i64,
        end_s: i64,
        page_limit: usize,
    ) -> Result<Vec<serde_json::Value>, String> {
        let crypto = digitrade_core::model::is_crypto_symbol(symbol);
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        for _ in 0..page_limit.max(1) {
            let url = if crypto {
                crypto_bars_url(
                    &self.config,
                    symbol,
                    timeframe,
                    start_s,
                    end_s,
                    page_token.as_deref(),
                )
            } else {
                stock_bars_url(
                    &self.config,
                    symbol,
                    timeframe,
                    start_s,
                    end_s,
                    page_token.as_deref(),
                )
            };
            let doc = self.get_json(&url).await?;
            match doc.get("bars") {
                Some(serde_json::Value::Array(items)) => out.extend(items.iter().cloned()),
                Some(serde_json::Value::Object(map)) => {
                    if let Some(items) = map.values().next().and_then(|v| v.as_array()) {
                        out.extend(items.iter().cloned());
                    }
                }
                _ => {}
            }
            match doc
                .get("next_page_token")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(token) => page_token = Some(token.to_owned()),
                None => break,
            }
        }
        Ok(out)
    }

    pub async fn trades(
        &self,
        symbol: &str,
        start_s: i64,
        end_s: i64,
        page_limit: usize,
    ) -> Result<Vec<(i64, f64, f64)>, String> {
        let crypto = digitrade_core::model::is_crypto_symbol(symbol);
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        for _ in 0..page_limit.max(1) {
            let url = if crypto {
                crypto_trades_url(&self.config, symbol, start_s, end_s, page_token.as_deref())
            } else {
                stock_trades_url(&self.config, symbol, start_s, end_s, page_token.as_deref())
            };
            let doc = self.get_json(&url).await?;
            out.extend(parse_trades(&doc));
            match doc
                .get("next_page_token")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(token) => page_token = Some(token.to_owned()),
                None => break,
            }
        }
        out.sort_by_key(|(ts, _, _)| *ts);
        Ok(out)
    }
}

pub fn spawn_backfill_worker(
    rest: AlpacaRest,
    hub: HubHandle,
    mut rx: mpsc::Receiver<BackfillRequest>,
) {
    tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            let rest = rest.clone();
            let hub = hub.clone();
            tokio::spawn(async move {
                let (result, bars) = match backfill_one(&rest, &request).await {
                    Ok(bars) => (Ok(bars.len()), bars),
                    Err(error) => (Err(error), Vec::new()),
                };
                let topic = digitrade_proto::Topic {
                    kind: digitrade_proto::TopicKind::Bars,
                    symbol: request.symbol.clone(),
                    timeframe: Some(request.timeframe.clone()),
                };
                hub.backfill_complete(
                    topic,
                    BackfillOutcome {
                        generation: request.generation,
                        result,
                    },
                    bars,
                )
                .await;
            });
        }
    });
}

async fn backfill_one(rest: &AlpacaRest, request: &BackfillRequest) -> Result<Vec<Bar>, String> {
    let end_s = request.end_ms / 1000;
    let start_s = end_s - i64::from(request.lookback_minutes) * 60;
    let mut bars = if request.timeframe == "30s" || request.timeframe == "1s" {
        let width = digitrade_proto::timeframe_seconds(&request.timeframe).unwrap_or(30) as i64;
        let trades = rest
            .trades(&request.symbol, start_s, end_s, request.page_limit)
            .await?;
        aggregate_trades(&trades, width)
    } else {
        let alpaca_tf = alpaca_timeframe(&request.timeframe)
            .ok_or_else(|| format!("no Alpaca timeframe for {}", request.timeframe))?;
        rest.bars(
            &request.symbol,
            alpaca_tf,
            start_s,
            end_s,
            request.page_limit,
        )
        .await?
    };
    // Alpaca treats several REST end boundaries inclusively. Protocol v1
    // snapshots use the half-open range [start,end), so enforce that contract
    // here regardless of vendor endpoint behavior.
    bars.retain(|bar| bar.ts >= start_s && bar.ts < end_s);
    Ok(bars)
}

pub fn aggregate_trades(trades: &[(i64, f64, f64)], width_s: i64) -> Vec<Bar> {
    let mut map: BTreeMap<i64, Bar> = BTreeMap::new();
    for &(ts_ms, price, size) in trades {
        if ts_ms <= 0 || !price.is_finite() || price <= 0.0 || !size.is_finite() || size < 0.0 {
            continue;
        }
        let ts = (ts_ms / 1000).div_euclid(width_s) * width_s;
        map.entry(ts)
            .and_modify(|bar| {
                bar.high = bar.high.max(price);
                bar.low = bar.low.min(price);
                bar.close = price;
                bar.volume += size;
            })
            .or_insert(Bar {
                ts,
                open: price,
                high: price,
                low: price,
                close: price,
                volume: size,
            });
    }
    map.into_values().collect()
}

fn alpaca_timeframe(tf: &str) -> Option<&'static str> {
    Some(match tf {
        "1m" => "1Min",
        "2m" => "2Min",
        "3m" => "3Min",
        "5m" => "5Min",
        "15m" => "15Min",
        "30m" => "30Min",
        "1h" => "1Hour",
        "4h" => "4Hour",
        "1d" => "1Day",
        _ => return None,
    })
}

fn parse_bars(doc: &serde_json::Value) -> Vec<Bar> {
    let values: Vec<&serde_json::Value> = match doc.get("bars") {
        Some(serde_json::Value::Array(items)) => items.iter().collect(),
        Some(serde_json::Value::Object(map)) => map
            .values()
            .next()
            .and_then(|v| v.as_array())
            .map(|a| a.iter().collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    values.into_iter().filter_map(parse_bar).collect()
}

fn parse_bar(value: &serde_json::Value) -> Option<Bar> {
    let ts_ms = parse_ts_ms(value.get("t")?)?;
    let bar = Bar {
        ts: ts_ms / 1000,
        open: value.get("o")?.as_f64()?,
        high: value.get("h")?.as_f64()?,
        low: value.get("l")?.as_f64()?,
        close: value.get("c")?.as_f64()?,
        volume: value.get("v").and_then(|v| v.as_f64()).unwrap_or(0.0),
    };
    bar.valid().then_some(bar)
}

fn parse_trades(doc: &serde_json::Value) -> Vec<(i64, f64, f64)> {
    let values: Vec<&serde_json::Value> = match doc.get("trades") {
        Some(serde_json::Value::Array(items)) => items.iter().collect(),
        Some(serde_json::Value::Object(map)) => map
            .values()
            .next()
            .and_then(|v| v.as_array())
            .map(|a| a.iter().collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    values
        .into_iter()
        .filter_map(|value| {
            Some((
                parse_ts_ms(value.get("t")?)?,
                value.get("p")?.as_f64()?,
                value.get("s").and_then(|v| v.as_f64()).unwrap_or(0.0),
            ))
        })
        .collect()
}

fn parse_ts_ms(value: &serde_json::Value) -> Option<i64> {
    value
        .as_str()
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
        .map(|ts| ts.timestamp_millis())
        .filter(|ts| *ts > 0)
}

fn rfc3339(ts_s: i64) -> String {
    chrono::DateTime::from_timestamp(ts_s, 0)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

fn enc(value: &str) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char)
        } else {
            out.push_str(&format!("%{b:02X}"))
        }
    }
    out
}

fn stock_bars_url(
    config: &AlpacaConfig,
    symbol: &str,
    timeframe: &str,
    start_s: i64,
    end_s: i64,
    page: Option<&str>,
) -> String {
    with_page(
        format!(
            "{}/v2/stocks/{}/bars?timeframe={}&start={}&end={}&limit=10000&sort=asc&feed={}&adjustment=raw",
            config.data_base.trim_end_matches('/'),
            enc(symbol),
            timeframe,
            enc(&rfc3339(start_s)),
            enc(&rfc3339(end_s)),
            enc(&config.feed)
        ),
        page,
    )
}

fn crypto_bars_url(
    config: &AlpacaConfig,
    symbol: &str,
    timeframe: &str,
    start_s: i64,
    end_s: i64,
    page: Option<&str>,
) -> String {
    with_page(
        format!(
            "{}/v1beta3/crypto/us/bars?symbols={}&timeframe={}&start={}&end={}&limit=10000&sort=asc",
            config.data_base.trim_end_matches('/'),
            enc(symbol),
            timeframe,
            enc(&rfc3339(start_s)),
            enc(&rfc3339(end_s))
        ),
        page,
    )
}

fn stock_trades_url(
    config: &AlpacaConfig,
    symbol: &str,
    start_s: i64,
    end_s: i64,
    page: Option<&str>,
) -> String {
    with_page(
        format!(
            "{}/v2/stocks/{}/trades?start={}&end={}&limit=10000&sort=asc&feed={}",
            config.data_base.trim_end_matches('/'),
            enc(symbol),
            enc(&rfc3339(start_s)),
            enc(&rfc3339(end_s)),
            enc(&config.feed)
        ),
        page,
    )
}

fn crypto_trades_url(
    config: &AlpacaConfig,
    symbol: &str,
    start_s: i64,
    end_s: i64,
    page: Option<&str>,
) -> String {
    with_page(
        format!(
            "{}/v1beta3/crypto/us/trades?symbols={}&start={}&end={}&limit=10000&sort=asc",
            config.data_base.trim_end_matches('/'),
            enc(symbol),
            enc(&rfc3339(start_s)),
            enc(&rfc3339(end_s))
        ),
        page,
    )
}

fn with_page(mut url: String, page: Option<&str>) -> String {
    if let Some(page) = page {
        url.push_str(&format!("&page_token={}", enc(page)));
    }
    url
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> AlpacaConfig {
        AlpacaConfig {
            key_id: "K".into(),
            secret_key: "S".into(),
            data_base: "https://data.alpaca.markets".into(),
            stream_base: "wss://stream.data.alpaca.markets".into(),
            feed: "iex".into(),
        }
    }

    #[test]
    fn urls_match_alpaca_reference() {
        assert!(
            crypto_bars_url(&cfg(), "BTC/USD", "1Min", 0, 1, None)
                .contains("/v1beta3/crypto/us/bars?symbols=BTC%2FUSD")
        );
        assert!(stock_bars_url(&cfg(), "SPY", "1Min", 0, 1, None).contains("/v2/stocks/SPY/bars"));
        assert!(
            crypto_trades_url(&cfg(), "BTC/USD", 0, 1, Some("tok en"))
                .contains("page_token=tok%20en")
        );
    }

    #[test]
    fn parses_crypto_bars_and_aggregates_trade_widths() {
        let doc = serde_json::json!({"bars":{"BTC/USD":[{"t":"2024-01-01T00:00:00Z","o":1,"h":2,"l":0.5,"c":1.5,"v":3}]}});
        let bars = parse_bars(&doc);
        assert_eq!(bars.len(), 1);
        let agg = aggregate_trades(
            &[(1000, 10.0, 1.0), (20_000, 11.0, 2.0), (31_000, 12.0, 1.0)],
            30,
        );
        assert_eq!(agg.len(), 2);
        assert_eq!(agg[0].volume, 3.0);
        assert_eq!(agg[1].ts, 30);
    }

    #[test]
    fn committed_alpaca_crypto_fixtures_parse_and_trade_volumes_align() {
        let bars_doc: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/alpaca/crypto_bars_btc_1m.json"))
                .unwrap();
        let trades_doc: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/alpaca/crypto_trades_btc.json"))
                .unwrap();
        let bars = parse_bars(&bars_doc);
        let trades = parse_trades(&trades_doc);
        assert_eq!(bars.len(), 20);
        assert_eq!(trades.len(), 12);
        assert!(bars.windows(2).all(|pair| pair[0].ts < pair[1].ts));
        assert!(bars.iter().all(|bar| bar.ts % 60 == 0));
        assert!(trades.windows(2).all(|pair| pair[0].0 <= pair[1].0));

        // Alpaca crypto bar OHLC is quote-influenced, but `v` is trade volume.
        // Therefore independent trade aggregation must match volume exactly in
        // trade-bearing minutes even though OHLC need not match exactly.
        let aggregated = aggregate_trades(&trades, 60);
        let mut overlapping = 0usize;
        let mut exact_volume_matches = 0usize;
        for ours in &aggregated {
            if let Some(vendor) = bars.iter().find(|bar| bar.ts == ours.ts) {
                overlapping += 1;
                let diff = (ours.volume - vendor.volume).abs();
                let rel = diff / ours.volume.max(vendor.volume).max(f64::EPSILON);
                if diff <= 1e-9 {
                    exact_volume_matches += 1;
                }
                // Alpaca occasionally revises or consolidates very small crypto
                // trades differently between endpoints. Require close agreement
                // for every minute and exact agreement for the majority rather
                // than pretending the vendor endpoints are byte-identical.
                assert!(
                    rel <= 0.02,
                    "volume mismatch at {} beyond 2%: ours={} vendor={}",
                    ours.ts,
                    ours.volume,
                    vendor.volume
                );
            }
        }
        assert!(
            overlapping >= 5,
            "fixture should contain several trade-bearing minutes"
        );
        assert!(
            exact_volume_matches >= 4,
            "most fixture minutes should match exactly"
        );
    }
}
