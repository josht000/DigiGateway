use digitrade_gateway::config::{ConfigSources, GatewayConfig};
use digitrade_gateway::hub::{Hub, SubscriptionControl, new_feed_health_registry};
use digitrade_gateway::metrics::Metrics;
use digitrade_gateway::server::{HttpState, router};
use digitrade_gateway::upstream::{CRYPTO_FEED, MarketEvent, SubscriptionMatrix};
use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use tokio_tungstenite::tungstenite::Message;

struct Control(Mutex<SubscriptionMatrix>);
impl SubscriptionControl for Control {
    fn set_desired(&self, desired: SubscriptionMatrix) {
        *self.0.lock().unwrap() = desired;
    }
}

fn config() -> Arc<GatewayConfig> {
    Arc::new(
        GatewayConfig::from_sources(&ConfigSources::from_pairs([(
            "DIGITRADE_GATEWAY_TOKEN",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )]))
        .unwrap(),
    )
}

#[tokio::test]
async fn websocket_hello_subscribe_snapshot_delta_and_disconnect_cleanup() {
    let metrics = Arc::new(Metrics::new());
    let control = Arc::new(Control(Mutex::new(SubscriptionMatrix::new())));
    let hub = Hub::spawn(
        32,
        32,
        5,
        1,
        100,
        control.clone(),
        None,
        None,
        None,
        new_feed_health_registry(),
        metrics.clone(),
    );
    let state = HttpState::new(config(), metrics).with_hub(hub.handle());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });

    let url = format!("ws://{addr}/v1/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    ws.send(Message::Text(r#"{"type":"hello","protocol":1,"token":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","client":"integration"}"#.into())).await.unwrap();
    let hello: serde_json::Value =
        serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(hello["type"], "hello");
    ws.send(Message::Text(
        r#"{"type":"sub","topics":[{"topic":"trades.BTC/USD"}]}"#.into(),
    ))
    .await
    .unwrap();
    let snapshot: serde_json::Value =
        serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["topic"], "trades.BTC/USD");

    hub.upstream_sender()
        .send(MarketEvent::Trade {
            feed: CRYPTO_FEED,
            symbol: "BTC/USD".into(),
            price: 100.0,
            size: 1.5,
            ts_exchange: Some(1_700_000_000_000),
            ts_recv: 1_700_000_000_010,
        })
        .await
        .unwrap();
    let mut delta = serde_json::Value::Null;
    for _ in 0..20 {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        if text.is_empty() {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        if value["type"] == "delta" {
            delta = value;
            break;
        }
    }
    assert_eq!(delta["type"], "delta");
    assert_eq!(delta["seq"], 1);
    assert_eq!(delta["delta"]["price"], 100.0);
    assert!(
        control.0.lock().unwrap()[&digitrade_gateway::upstream::UpstreamChannel::Trades]
            .contains("BTC/USD")
    );
    drop(ws);
    let mut cleaned = false;
    for _ in 0..50 {
        if control.0.lock().unwrap().is_empty() {
            cleaned = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(cleaned, "disconnect did not release upstream interest");
    hub.handle().shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_bad_token_before_protocol_messages() {
    let metrics = Arc::new(Metrics::new());
    let control = Arc::new(Control(Mutex::new(SubscriptionMatrix::new())));
    let hub = Hub::spawn(
        32,
        32,
        5,
        1,
        100,
        control,
        None,
        None,
        None,
        new_feed_health_registry(),
        metrics.clone(),
    );
    let state = HttpState::new(config(), metrics).with_hub(hub.handle());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/v1/stream"))
        .await
        .unwrap();
    ws.send(Message::Text(
        r#"{"type":"hello","protocol":1,"token":"bad","client":"integration"}"#.into(),
    ))
    .await
    .unwrap();
    let outcome = ws.next().await.unwrap();
    assert!(outcome.is_err() || matches!(outcome.unwrap(), Message::Close(_)));
    hub.handle().shutdown().await;
}
