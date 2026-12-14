use clap::Parser;
use digitrade_gateway::backfill::{AlpacaRest, spawn_backfill_worker};
use digitrade_gateway::config::GatewayConfig;
use digitrade_gateway::hub::{
    Hub, SubscriptionControl, internal_client_id, new_feed_health_registry,
};
use digitrade_gateway::metrics::Metrics;
use digitrade_gateway::nats::NatsPublisher;
use digitrade_gateway::recording::{ReplayControl, replay_file, spawn_recorder};
use digitrade_gateway::server::{HttpState, router};
use digitrade_gateway::upstream::{
    CRYPTO_FEED, STOCKS_FEED, SubscriptionMatrix, UpstreamHandle, spawn_alpaca_upstream,
};
use digitrade_gateway::watchdog::{spawn_status_heartbeat, spawn_watchdog};
use digitrade_proto::Topic;
use std::error::Error;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "digitrade-gateway",
    version,
    about = "DigiGateway market-data service"
)]
struct Cli {
    /// Replay a recorded .jsonl.zst session instead of connecting to Alpaca.
    #[arg(long)]
    replay: Option<PathBuf>,
    /// Initial replay speed, clamped by the service to [0.1, 10].
    #[arg(long, default_value_t = 1.0)]
    speed: f64,
    /// Loop replay continuously for soak testing.
    #[arg(long)]
    replay_loop: bool,
    /// Optional maximum runtime in seconds, useful for deterministic sample capture and validation harnesses.
    #[arg(long)]
    run_seconds: Option<u64>,
}

fn init_tracing() {
    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(false)
        .compact()
        .init();
}

#[derive(Default)]
struct DeferredUpstreamControl {
    inner: RwLock<(SubscriptionMatrix, Option<UpstreamHandle>)>,
}

impl SubscriptionControl for DeferredUpstreamControl {
    fn set_desired(&self, desired: SubscriptionMatrix) {
        let mut guard = self.inner.write().expect("upstream control poisoned");
        guard.0 = desired.clone();
        if let Some(handle) = &guard.1 {
            handle.set_desired(desired);
        }
    }
}

impl DeferredUpstreamControl {
    fn install(&self, handle: UpstreamHandle) {
        let mut guard = self.inner.write().expect("upstream control poisoned");
        handle.set_desired(guard.0.clone());
        guard.1 = Some(handle);
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    init_tracing();
    let cli = Cli::parse();
    let config = Arc::new(GatewayConfig::load()?);
    let metrics = Arc::new(Metrics::new());
    let replay_mode = cli.replay.is_some();

    let firehose = Arc::new(NatsPublisher::spawn(
        config.nats_url.clone(),
        metrics.clone(),
    ));
    let (recorder_tx, recorder_task) = if config.recording_enabled && !replay_mode {
        let (tx, rx) = mpsc::channel(16_384);
        (
            Some(tx),
            Some(spawn_recorder(
                rx,
                config.recording_dir.clone(),
                config.recording_flush_interval,
            )),
        )
    } else {
        (None, None)
    };

    let control = Arc::new(DeferredUpstreamControl::default());
    let health = new_feed_health_registry();
    let (raw_backfill_tx, raw_backfill_rx) = mpsc::channel(256);
    let (backfill_tx, backfill_rx) = if replay_mode || config.alpaca.is_none() {
        (None, None)
    } else {
        (Some(raw_backfill_tx), Some(raw_backfill_rx))
    };

    let hub = Hub::spawn(
        config.topic_ring_capacity,
        config.broadcast_capacity,
        config.backfill_minutes,
        config.backfill_page_limit,
        config.bar_grace_ms,
        control.clone(),
        Some(firehose.clone()),
        recorder_tx,
        backfill_tx,
        health.clone(),
        metrics.clone(),
    );
    let hub_handle = hub.handle();

    if !replay_mode {
        if let Some(alpaca) = config.alpaca.clone() {
            let rest = AlpacaRest::new(alpaca.clone())?;
            if let Some(backfill_rx) = backfill_rx {
                spawn_backfill_worker(rest, hub_handle.clone(), backfill_rx);
            }
            let upstream = spawn_alpaca_upstream(alpaca, hub.upstream_sender(), metrics.clone());
            control.install(upstream);
        } else {
            tracing::warn!("Alpaca credentials unavailable; live upstream disabled");
            drop(backfill_rx);
        }
    }

    // Seed the always-on crypto topics required by the deployment contract.
    for symbol in &config.seed_symbols {
        for topic_text in [
            format!("trades.{symbol}"),
            format!("quotes.{symbol}"),
            format!("bars.{symbol}.30s"),
            format!("bars.{symbol}.1m"),
        ] {
            if let Ok(topic) = digitrade_proto::parse_topic(&topic_text)
                && let Err(error) = hub_handle
                    .subscribe_start(internal_client_id(), topic)
                    .await
            {
                tracing::warn!(topic = topic_text, error = %error, "failed to seed topic");
            }
        }
    }

    spawn_watchdog(
        hub_handle.clone(),
        health.clone(),
        vec![STOCKS_FEED.to_owned(), CRYPTO_FEED.to_owned()],
        config.stale_after,
        config.stale_check_interval,
    );
    spawn_status_heartbeat(hub_handle.clone(), config.status_heartbeat);

    let mut state = HttpState::new(config.clone(), metrics.clone()).with_hub(hub_handle.clone());
    if let Some(path) = cli.replay.clone() {
        let control_replay = ReplayControl::new(cli.speed);
        state = state.with_replay_control(control_replay.clone());
        let events = hub.upstream_sender();
        let loop_forever = cli.replay_loop;
        tokio::spawn(async move {
            if let Err(error) = replay_file(path, control_replay, events, loop_forever).await {
                tracing::error!(error = %error, "session replay failed");
            }
        });
    }

    let run_seconds = cli.run_seconds;
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    tracing::info!(
        address = %config.bind,
        allowed_origins = ?config.allowed_origins,
        alpaca_configured = config.alpaca.is_some(),
        replay_mode,
        "digitrade gateway listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            if let Some(seconds) = run_seconds {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = tokio::time::sleep(std::time::Duration::from_secs(seconds)) => {},
                }
            } else {
                let _ = tokio::signal::ctrl_c().await;
            }
            tracing::info!("shutdown requested");
        })
        .await?;
    hub_handle.shutdown().await;
    if let Some(recorder) = recorder_task {
        match recorder.shutdown().await {
            Some(Ok(path)) => tracing::info!(path = %path.display(), "recording finalized"),
            Some(Err(error)) => tracing::warn!(error = %error, "recording finalize failed"),
            None => tracing::warn!("timed out finalizing recording"),
        }
    }
    Ok(())
}

// Keep this helper close to startup wiring; it is intentionally tiny because
// tests exercise topic parsing in the protocol and hub modules.
#[allow(dead_code)]
fn topic(kind: digitrade_proto::TopicKind, symbol: &str, timeframe: Option<&str>) -> Topic {
    Topic {
        kind,
        symbol: symbol.to_owned(),
        timeframe: timeframe.map(str::to_owned),
    }
}
