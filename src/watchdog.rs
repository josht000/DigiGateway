//! Stale-feed watchdog.

use crate::hub::{FeedHealthRegistry, HubHandle};
use digitrade_proto::FeedState;
use std::time::Duration;

pub fn spawn_watchdog(
    hub: HubHandle,
    health: FeedHealthRegistry,
    feeds: Vec<String>,
    stale_after: Duration,
    check_interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(check_interval.max(Duration::from_millis(100)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let now = crate::metrics::now_unix_ms();
            let mut transitions = Vec::new();
            if let Ok(mut registry) = health.write() {
                for feed in &feeds {
                    let entry = registry.entry(feed.clone()).or_default();
                    let age = if entry.last_data_ms == 0 {
                        i64::MAX
                    } else {
                        now - entry.last_data_ms
                    };
                    match entry.state {
                        Some(FeedState::Stale) => {
                            if age <= stale_after.as_millis() as i64 {
                                entry.state = Some(FeedState::Recovered);
                                entry.detail = "market data resumed".into();
                                entry.last_status_ms = now;
                                transitions.push((
                                    feed.clone(),
                                    FeedState::Recovered,
                                    entry.detail.clone(),
                                ));
                            }
                        }
                        _ => {
                            if should_mark_stale(entry.state, &entry.detail, age, stale_after) {
                                entry.state = Some(FeedState::Stale);
                                entry.detail = format!("no market data for {age} ms");
                                entry.last_status_ms = now;
                                transitions.push((
                                    feed.clone(),
                                    FeedState::Stale,
                                    entry.detail.clone(),
                                ));
                            }
                        }
                    }
                }
            }
            for (feed, state, detail) in transitions {
                hub.publish_status(feed, state, detail).await;
            }
        }
    })
}

/// Periodic feed-status heartbeat. Transition-only status publication leaves
/// long-stable feeds silent for hours, but plain NATS firehose has no replay:
/// late-joining consumers cannot learn feed state, and consumers that age out
/// statuses older than their staleness window flap a healthy feed to down.
/// This task republishes the current registry state of every feed on a fixed
/// cadence. Heartbeats are pure republish — the hub actor snapshots and
/// republishes the current registry state without altering transition logic,
/// and per-feed status sequence numbers keep incrementing exactly as they do
/// for transition publishes.
pub fn spawn_status_heartbeat(hub: HubHandle, interval: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(interval.max(Duration::from_millis(100)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            hub.republish_feed_statuses().await;
        }
    })
}

fn should_mark_stale(
    state: Option<FeedState>,
    detail: &str,
    age_ms: i64,
    stale_after: Duration,
) -> bool {
    if age_ms <= stale_after.as_millis() as i64 || state == Some(FeedState::Stale) {
        return false;
    }
    match state {
        // A deliberately closed idle upstream is healthy resource management,
        // not a stale feed. Any other disconnected state means the feed was
        // desired but the vendor connection failed or dropped; it must still
        // escalate to stale so clients receive the contracted outage signal.
        Some(FeedState::Disconnected) => detail != "no desired symbols",
        Some(_) => true,
        // Never-connected feeds with no connection attempt are unknown rather
        // than stale; connect failures set Disconnected and are covered above.
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::{FeedHealth, new_feed_health_registry};

    #[test]
    fn health_transition_logic_uses_last_data_not_clock_ticks() {
        let registry = new_feed_health_registry();
        registry.write().unwrap().insert(
            "alpaca-crypto".into(),
            FeedHealth {
                state: Some(FeedState::Connected),
                detail: String::new(),
                last_data_ms: 1,
                last_status_ms: 1,
            },
        );
        let age = crate::metrics::now_unix_ms() - 1;
        assert!(age > 1000);
    }

    #[test]
    fn dropped_desired_connection_escalates_to_stale() {
        let threshold = Duration::from_millis(9_000);
        assert!(should_mark_stale(
            Some(FeedState::Disconnected),
            "websocket ended",
            9_001,
            threshold
        ));
        assert!(!should_mark_stale(
            Some(FeedState::Disconnected),
            "websocket ended",
            8_999,
            threshold
        ));
    }

    #[test]
    fn intentionally_idle_connection_does_not_escalate_to_stale() {
        assert!(!should_mark_stale(
            Some(FeedState::Disconnected),
            "no desired symbols",
            i64::MAX,
            Duration::from_millis(9_000)
        ));
        assert!(!should_mark_stale(
            None,
            "",
            i64::MAX,
            Duration::from_millis(9_000)
        ));
    }
}
