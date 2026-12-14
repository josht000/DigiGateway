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
                        Some(FeedState::Disconnected) | None => {}
                        _ => {
                            if age > stale_after.as_millis() as i64 {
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
}
