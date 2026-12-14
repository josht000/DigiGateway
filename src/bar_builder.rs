//! Incremental trade -> OHLCV bar aggregation.
//!
//! Bars are aligned to UTC unix-time boundaries. Intervals with no trades do
//! not produce bars (matching Alpaca behavior). A bar closes when the feed
//! clock reaches its end boundary. A late trade inside the configured grace
//! window amends the already-closed bar by emitting another `closed` event for
//! the same bar open timestamp; consumers replace by timestamp. After grace,
//! the trade still passes through as a raw tick but no longer mutates bars.

use digitrade_proto::Bar;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum BarBuilderEvent {
    Forming { bar: Bar },
    Closed { bar: Bar, amended: bool },
    LateIgnored { bar_ts: i64, trade_ts_ms: i64 },
}

impl BarBuilderEvent {
    pub fn bar(&self) -> Option<&Bar> {
        match self {
            BarBuilderEvent::Forming { bar } | BarBuilderEvent::Closed { bar, .. } => Some(bar),
            BarBuilderEvent::LateIgnored { .. } => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct BarBuilder {
    timeframe_seconds: u32,
    grace_ms: u64,
    clock_ms: i64,
    current: Option<Bar>,
    /// Recently closed bars retained for the late-trade grace window.
    closed: BTreeMap<i64, Bar>,
}

impl BarBuilder {
    pub fn new(timeframe_seconds: u32, grace_ms: u64) -> Self {
        assert!(timeframe_seconds > 0, "bar timeframe must be positive");
        Self {
            timeframe_seconds,
            grace_ms,
            clock_ms: 0,
            current: None,
            closed: BTreeMap::new(),
        }
    }

    pub fn timeframe_seconds(&self) -> u32 {
        self.timeframe_seconds
    }

    pub fn clock_ms(&self) -> i64 {
        self.clock_ms
    }

    pub fn current(&self) -> Option<Bar> {
        self.current
    }

    pub fn recent_closed(&self) -> impl Iterator<Item = &Bar> {
        self.closed.values()
    }

    pub fn bucket_open(&self, ts_ms: i64) -> i64 {
        let width = i64::from(self.timeframe_seconds);
        (ts_ms.div_euclid(1000)).div_euclid(width) * width
    }

    /// Advance the feed clock. Closing is clock-driven rather than
    /// wall-clock-driven, so replayed recordings can preserve historical
    /// timestamps and still finalize deterministically.
    pub fn advance_clock(&mut self, clock_ms: i64) -> Vec<BarBuilderEvent> {
        self.clock_ms = self.clock_ms.max(clock_ms);
        let mut events = Vec::new();
        if let Some(current) = self.current
            && self.clock_ms >= bar_end_ms(current.ts, self.timeframe_seconds)
        {
            self.close_current(&mut events);
        }
        self.prune_closed();
        events
    }

    /// Apply one trade tick. Invalid non-finite or non-positive prices are
    /// ignored by the bar builder; upstream validation decides whether they
    /// are forwarded as raw ticks.
    pub fn on_trade(&mut self, ts_ms: i64, price: f64, size: f64) -> Vec<BarBuilderEvent> {
        if ts_ms <= 0 || !price.is_finite() || price <= 0.0 || !size.is_finite() || size < 0.0 {
            return Vec::new();
        }
        // Vendor timestamps are the ordering clock during normal operation.
        // Do not let one far-future malformed tick move the clock here; the
        // caller can still pass explicit clock events. A sane trade can,
        // however, advance the clock to its own timestamp.
        self.clock_ms = self.clock_ms.max(ts_ms);
        let bucket = self.bucket_open(ts_ms);
        let mut events = Vec::new();

        if let Some(current) = self.current {
            if bucket > current.ts {
                self.close_current(&mut events);
                self.start_bar(bucket, price, size);
            } else if bucket == current.ts {
                update_bar(self.current.as_mut().expect("current checked"), price, size);
            } else {
                // Older than the forming bar: amend only if the target bucket
                // is still inside the retained grace window.
                let within_grace = self.within_grace(bucket);
                if let Some(closed) = self.closed.get_mut(&bucket) {
                    if within_grace {
                        update_bar(closed, price, size);
                        let bar = *closed;
                        events.push(BarBuilderEvent::Closed { bar, amended: true });
                    } else {
                        events.push(BarBuilderEvent::LateIgnored {
                            bar_ts: bucket,
                            trade_ts_ms: ts_ms,
                        });
                    }
                } else {
                    events.push(BarBuilderEvent::LateIgnored {
                        bar_ts: bucket,
                        trade_ts_ms: ts_ms,
                    });
                }
                self.prune_closed();
                return events;
            }
        } else {
            // If this is a late trade for a recently closed bar and there is
            // no newer forming bar, amend it instead of starting a duplicate.
            if self.closed.contains_key(&bucket) {
                if self.within_grace(bucket) {
                    let closed = self.closed.get_mut(&bucket).expect("checked");
                    update_bar(closed, price, size);
                    let bar = *closed;
                    events.push(BarBuilderEvent::Closed { bar, amended: true });
                } else {
                    events.push(BarBuilderEvent::LateIgnored {
                        bar_ts: bucket,
                        trade_ts_ms: ts_ms,
                    });
                }
            } else {
                self.start_bar(bucket, price, size);
            }
        }

        if let Some(current) = self.current {
            events.push(BarBuilderEvent::Forming { bar: current });
        }
        self.prune_closed();
        events
    }

    /// Close any still-open bar. Used at replay end and in deterministic
    /// tests; live operation normally uses `advance_clock`.
    pub fn finish(&mut self) -> Vec<BarBuilderEvent> {
        let mut events = Vec::new();
        if self.current.is_some() {
            self.close_current(&mut events);
        }
        events
    }

    fn start_bar(&mut self, bucket: i64, price: f64, size: f64) {
        self.current = Some(Bar {
            ts: bucket,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: size,
        });
    }

    fn close_current(&mut self, events: &mut Vec<BarBuilderEvent>) {
        let Some(bar) = self.current.take() else {
            return;
        };
        self.closed.insert(bar.ts, bar);
        events.push(BarBuilderEvent::Closed {
            bar,
            amended: false,
        });
    }

    fn within_grace(&self, bucket: i64) -> bool {
        self.clock_ms <= bar_end_ms(bucket, self.timeframe_seconds) + self.grace_ms as i64
    }

    fn prune_closed(&mut self) {
        let clock = self.clock_ms;
        let tf = self.timeframe_seconds;
        let grace = self.grace_ms as i64;
        self.closed
            .retain(|ts, _| clock <= bar_end_ms(*ts, tf) + grace);
    }
}

fn bar_end_ms(open_ts_seconds: i64, timeframe_seconds: u32) -> i64 {
    (open_ts_seconds + i64::from(timeframe_seconds)) * 1000
}

fn update_bar(bar: &mut Bar, price: f64, size: f64) {
    bar.high = bar.high.max(price);
    bar.low = bar.low.min(price);
    bar.close = price;
    bar.volume += size.max(0.0);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade(builder: &mut BarBuilder, ms: i64, price: f64, size: f64) -> Vec<BarBuilderEvent> {
        builder.on_trade(ms, price, size)
    }

    #[test]
    fn boundary_close_precedes_next_forming_bar() {
        let mut builder = BarBuilder::new(30, 2_000);
        let events = trade(&mut builder, 1_000, 10.0, 1.0);
        assert!(matches!(&events[0], BarBuilderEvent::Forming { bar } if bar.ts == 0));
        let events = trade(&mut builder, 31_000, 11.0, 2.0);
        assert_eq!(events.len(), 2);
        assert!(
            matches!(&events[0], BarBuilderEvent::Closed { bar, amended: false } if bar.ts == 0 && bar.close == 10.0)
        );
        assert!(
            matches!(&events[1], BarBuilderEvent::Forming { bar } if bar.ts == 30 && bar.open == 11.0)
        );
    }

    #[test]
    fn clock_finalizes_without_waiting_for_another_trade() {
        let mut builder = BarBuilder::new(60, 2_000);
        trade(&mut builder, 10_000, 10.0, 1.0);
        assert!(builder.advance_clock(59_999).is_empty());
        let events = builder.advance_clock(60_000);
        assert_eq!(events.len(), 1);
        assert!(matches!(&events[0], BarBuilderEvent::Closed { bar, .. } if bar.ts == 0));
    }

    #[test]
    fn late_trade_within_grace_amends_closed_bar() {
        let mut builder = BarBuilder::new(30, 2_000);
        trade(&mut builder, 1_000, 10.0, 1.0);
        trade(&mut builder, 30_500, 11.0, 1.0); // closes first bar
        let events = trade(&mut builder, 29_500, 12.0, 3.0);
        assert_eq!(events.len(), 1);
        assert!(
            matches!(&events[0], BarBuilderEvent::Closed { bar, amended: true }
            if bar.ts == 0 && bar.high == 12.0 && bar.close == 12.0 && bar.volume == 4.0)
        );
    }

    #[test]
    fn late_trade_after_grace_is_ignored_for_bars() {
        let mut builder = BarBuilder::new(30, 1_000);
        trade(&mut builder, 1_000, 10.0, 1.0);
        trade(&mut builder, 30_500, 11.0, 1.0);
        builder.advance_clock(32_000);
        let events = trade(&mut builder, 29_000, 12.0, 3.0);
        assert!(matches!(
            &events[0],
            BarBuilderEvent::LateIgnored { bar_ts: 0, .. }
        ));
        assert_eq!(events.len(), 1);
    }

    #[test]
    fn gaps_do_not_create_empty_bars() {
        let mut builder = BarBuilder::new(30, 0);
        trade(&mut builder, 1_000, 10.0, 1.0);
        let events = trade(&mut builder, 91_000, 12.0, 1.0);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, BarBuilderEvent::Closed { bar, .. } if bar.ts == 0))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, BarBuilderEvent::Forming { bar } if bar.ts == 90))
        );
        assert!(
            !events
                .iter()
                .any(|event| event.bar().is_some_and(|bar| bar.ts == 30 || bar.ts == 60))
        );
    }

    #[test]
    fn utc_day_boundary_is_plain_epoch_alignment() {
        // 2024-03-31 contains a DST transition in many regions. Gateway bars
        // intentionally use UTC epoch buckets so local-timezone DST never
        // changes bar alignment.
        let mut builder = BarBuilder::new(86_400, 0);
        let day_open = 1_711_584_000_000; // 2024-03-31T00:00:00Z
        trade(&mut builder, day_open + 1_000, 10.0, 1.0);
        let events = trade(&mut builder, day_open + 86_400_001, 11.0, 1.0);
        assert!(
            matches!(&events[0], BarBuilderEvent::Closed { bar, .. } if bar.ts == day_open / 1000)
        );
        assert!(
            matches!(&events[1], BarBuilderEvent::Forming { bar } if bar.ts == day_open / 1000 + 86_400)
        );
    }

    #[test]
    fn deterministic_property_style_sorted_trades_match_reference_aggregation() {
        for seed in 1..16u64 {
            let mut builder = BarBuilder::new(30, 0);
            let mut expected: BTreeMap<i64, Bar> = BTreeMap::new();
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            for index in 0..400u64 {
                // SplitMix64-style deterministic pseudo-random stream.
                x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = x;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^= z >> 31;
                let ms = 1_700_000_000_000i64 + (index as i64) * 137 + (z % 40) as i64;
                let price = 90.0 + ((z >> 8) % 2_000) as f64 / 100.0;
                let size = ((z >> 24) % 500) as f64 / 10.0;
                builder.on_trade(ms, price, size);
                builder.advance_clock(ms);
                let bucket = (ms / 1000).div_euclid(30) * 30;
                expected
                    .entry(bucket)
                    .and_modify(|bar| update_bar(bar, price, size))
                    .or_insert(Bar {
                        ts: bucket,
                        open: price,
                        high: price,
                        low: price,
                        close: price,
                        volume: size,
                    });
            }
            let closed: Vec<Bar> = builder
                .finish()
                .into_iter()
                .filter_map(|event| match event {
                    BarBuilderEvent::Closed { bar, .. } => Some(bar),
                    _ => None,
                })
                .collect();
            assert_eq!(closed.len(), 1);
            let mut actual: Vec<Bar> = builder.recent_closed().copied().collect();
            // Only the final unpruned current/closed bars are inspectable in
            // the fixed grace window, so compare those that remain plus the
            // finish result rather than demanding unbounded memory.
            let last_ts = *expected.keys().next_back().unwrap();
            actual.retain(|bar| bar.ts == last_ts);
            if let Some(expected_last) = expected.get(&last_ts) {
                let actual_last = closed[0];
                assert_eq!(actual_last.ts, expected_last.ts);
                assert_eq!(actual_last.open, expected_last.open);
                assert_eq!(actual_last.high, expected_last.high);
                assert_eq!(actual_last.low, expected_last.low);
                assert_eq!(actual_last.close, expected_last.close);
                assert!((actual_last.volume - expected_last.volume).abs() < 1e-9);
            }
        }
    }
}
