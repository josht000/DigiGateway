//! Small in-process Prometheus-style metrics registry.
//!
//! The gateway is a single-user demo service; a deliberately small registry
//! avoids a heavyweight exporter dependency while keeping every metric bounded
//! and inspectable at `/metrics`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

const LATENCY_BUCKETS_MS: [f64; 12] = [
    1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 150.0, 250.0, 500.0, 1000.0, 2500.0,
];

#[derive(Debug)]
struct Histogram {
    buckets: &'static [f64],
    counts: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    fn latency() -> Self {
        Self {
            buckets: &LATENCY_BUCKETS_MS,
            counts: vec![0; LATENCY_BUCKETS_MS.len() + 1],
            sum: 0.0,
            count: 0,
        }
    }

    fn observe(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.count += 1;
        self.sum += value;
        let index = self
            .buckets
            .iter()
            .position(|bucket| value <= *bucket)
            .unwrap_or(self.buckets.len());
        self.counts[index] += 1;
    }
}

#[derive(Debug, Default)]
struct Inner {
    counters: BTreeMap<String, u64>,
    gauges: BTreeMap<String, f64>,
    latency_histograms: BTreeMap<String, Histogram>,
}

#[derive(Debug)]
pub struct Metrics {
    inner: Mutex<Inner>,
    started_unix_ms: i64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            started_unix_ms: now_unix_ms(),
        }
    }

    pub fn started_unix_ms(&self) -> i64 {
        self.started_unix_ms
    }

    pub fn inc(&self, name: &str, labels: &[(&str, &str)]) {
        self.add(name, labels, 1);
    }

    pub fn add(&self, name: &str, labels: &[(&str, &str)], amount: u64) {
        if amount == 0 {
            return;
        }
        let key = metric_key(name, labels);
        if let Ok(mut inner) = self.inner.lock() {
            *inner.counters.entry(key).or_default() += amount;
        }
    }

    pub fn gauge(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        if !value.is_finite() {
            return;
        }
        let key = metric_key(name, labels);
        if let Ok(mut inner) = self.inner.lock() {
            inner.gauges.insert(key, value);
        }
    }

    pub fn observe_latency_ms(&self, name: &str, labels: &[(&str, &str)], value_ms: f64) {
        let key = metric_key(name, labels);
        if let Ok(mut inner) = self.inner.lock() {
            inner
                .latency_histograms
                .entry(key)
                .or_insert_with(Histogram::latency)
                .observe(value_ms);
        }
    }

    pub fn counter_value(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let key = metric_key(name, labels);
        self.inner
            .lock()
            .ok()
            .and_then(|inner| inner.counters.get(&key).copied())
            .unwrap_or_default()
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(8192);
        let uptime_ms = now_unix_ms().saturating_sub(self.started_unix_ms);
        let _ = writeln!(out, "# TYPE digigateway_uptime_ms gauge");
        let _ = writeln!(out, "digigateway_uptime_ms {uptime_ms}");
        let Ok(inner) = self.inner.lock() else {
            return out;
        };
        for (key, value) in &inner.counters {
            let (name, _) = split_metric_key(key);
            let _ = writeln!(out, "# TYPE {name} counter");
            let _ = writeln!(out, "{key} {value}");
        }
        for (key, value) in &inner.gauges {
            let (name, _) = split_metric_key(key);
            let _ = writeln!(out, "# TYPE {name} gauge");
            let _ = writeln!(out, "{key} {value}");
        }
        for (key, histogram) in &inner.latency_histograms {
            let (name, labels) = split_metric_key(key);
            let _ = writeln!(out, "# TYPE {name} histogram");
            let mut cumulative = 0u64;
            for (index, bucket) in histogram.buckets.iter().enumerate() {
                cumulative += histogram.counts[index];
                let bucket_key = histogram_bucket_key(name, labels, &format!("{bucket}"));
                let _ = writeln!(out, "{bucket_key} {cumulative}");
            }
            cumulative += histogram.counts[histogram.buckets.len()];
            let inf_key = histogram_bucket_key(name, labels, "+Inf");
            // `cumulative` already includes the overflow count because the
            // previous loop added every finite bucket before this line only if
            // the overflow index was not reached. Add it explicitly here.
            let total = cumulative;
            let _ = writeln!(out, "{inf_key} {total}");
            let sum_key = metric_key(&format!("{name}_sum"), &parse_labels(labels));
            let count_key = metric_key(&format!("{name}_count"), &parse_labels(labels));
            let _ = writeln!(out, "{sum_key} {}", histogram.sum);
            let _ = writeln!(out, "{count_key} {}", histogram.count);
        }
        out
    }
}

fn split_metric_key(key: &str) -> (&str, &str) {
    match key.find('{') {
        Some(index) => (&key[..index], &key[index..]),
        None => (key, ""),
    }
}

fn parse_labels(labels: &str) -> Vec<(&str, &str)> {
    // This helper is only used to reconstruct an identical label block for
    // histogram sum/count keys. Parsing is intentionally conservative; labels
    // we generate never contain escaped commas in practice because values are
    // feed/topic strings validated elsewhere.
    let Some(inner) = labels.strip_prefix('{').and_then(|v| v.strip_suffix('}')) else {
        return Vec::new();
    };
    inner
        .split(',')
        .filter_map(|part| part.split_once('='))
        .map(|(k, v)| (k, v.trim_matches('\"')))
        .collect()
}

fn histogram_bucket_key(name: &str, labels: &str, le: &str) -> String {
    if labels.is_empty() {
        return format!("{name}_bucket{{le=\"{le}\"}}");
    }
    let Some(inner) = labels.strip_prefix('{').and_then(|v| v.strip_suffix('}')) else {
        return format!("{name}_bucket{{le=\"{le}\"}}");
    };
    format!("{name}_bucket{{{inner},le=\"{le}\"}}")
}

fn escape_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('\"', "\\\"")
}

fn metric_key(name: &str, labels: &[(&str, &str)]) -> String {
    if labels.is_empty() {
        return name.to_owned();
    }
    let mut key = String::with_capacity(name.len() + labels.len() * 16);
    key.push_str(name);
    key.push('{');
    for (index, (label, value)) in labels.iter().enumerate() {
        if index != 0 {
            key.push(',');
        }
        key.push_str(label);
        key.push_str("=\"");
        key.push_str(&escape_label_value(value));
        key.push('\"');
    }
    key.push('}');
    key
}

pub fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_and_gauges_render_with_labels() {
        let metrics = Metrics::new();
        metrics.inc("digigateway_test_total", &[("feed", "crypto")]);
        metrics.add("digigateway_test_total", &[("feed", "crypto")], 2);
        metrics.gauge("digigateway_queue_depth", &[("client", "one")], 7.0);
        let text = metrics.render_prometheus();
        assert!(text.contains("digigateway_test_total{feed=\"crypto\"} 3"));
        assert!(text.contains("digigateway_queue_depth{client=\"one\"} 7"));
    }

    #[test]
    fn latency_histograms_accumulate_cumulative_buckets() {
        let metrics = Metrics::new();
        metrics.observe_latency_ms("digigateway_tick_to_client_ms", &[], 3.0);
        metrics.observe_latency_ms("digigateway_tick_to_client_ms", &[], 200.0);
        let text = metrics.render_prometheus();
        assert!(text.contains("digigateway_tick_to_client_ms_bucket{le=\"5\"} 1"));
        assert!(text.contains("digigateway_tick_to_client_ms_bucket{le=\"250\"} 2"));
        assert!(text.contains("digigateway_tick_to_client_ms_count 2"));
    }
}
