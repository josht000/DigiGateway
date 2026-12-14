use digitrade_gateway::config::GatewayConfig;
use digitrade_gateway::metrics::Metrics;
use digitrade_gateway::server::{HttpState, router};
use std::error::Error;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    init_tracing();
    let config = Arc::new(GatewayConfig::load()?);
    let metrics = Arc::new(Metrics::new());
    let state = HttpState::new(config.clone(), metrics);
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    tracing::info!(
        address = %config.bind,
        allowed_origins = ?config.allowed_origins,
        alpaca_configured = config.alpaca.is_some(),
        "digitrade gateway listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutdown requested");
        })
        .await?;
    Ok(())
}
