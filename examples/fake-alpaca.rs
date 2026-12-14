//! Fake Alpaca websocket used by chaos tests.
//!
//! It implements just enough of the streaming handshake for the gateway:
//! auth success, subscription acceptance, and periodic BTC/USD quote/trade
//! frames. Start/stop this process externally to simulate upstream outages.

use chrono::{SecondsFormat, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[tokio::main]
async fn main() -> Result<(), String> {
    let bind = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:19090".into());
    let listener = TcpListener::bind(&bind)
        .await
        .map_err(|e| format!("bind {bind}: {e}"))?;
    println!("fake-alpaca listening {bind}");
    let mut next_id = 0u64;
    loop {
        let (stream, peer) = listener.accept().await.map_err(|e| e.to_string())?;
        next_id += 1;
        tokio::spawn(async move {
            if let Err(error) = handle(stream, next_id).await {
                eprintln!("fake-alpaca connection {next_id} {peer}: {error}");
            }
        });
    }
}

async fn handle(stream: tokio::net::TcpStream, id: u64) -> Result<(), String> {
    let socket = tokio_tungstenite::accept_async(stream)
        .await
        .map_err(|e| format!("accept: {e}"))?;
    let (mut write, mut read) = socket.split();
    println!("fake-alpaca connection {id} accepted");
    let mut authed = false;
    let mut subscribed = false;
    let mut ticker = tokio::time::interval(std::time::Duration::from_millis(200));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sequence = 0u64;
    loop {
        tokio::select! {
            frame = read.next() => {
                let Some(frame) = frame else { break };
                let frame = frame.map_err(|e| format!("read: {e}"))?;
                match frame {
                    Message::Text(text) => {
                        let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else { continue };
                        match value.get("action").and_then(|v| v.as_str()) {
                            Some("auth") => {
                                write.send(Message::Text(json!([{"T":"success","msg":"connected"}]).to_string().into())).await.map_err(|e| e.to_string())?;
                                write.send(Message::Text(json!([{"T":"success","msg":"authenticated"}]).to_string().into())).await.map_err(|e| e.to_string())?;
                                authed = true;
                                println!("fake-alpaca connection {id} authenticated");
                            }
                            Some("subscribe") => {
                                subscribed = true;
                                write.send(Message::Text(json!([{"T":"subscription","trades":["BTC/USD"],"quotes":["BTC/USD"],"orderbooks":[]}]).to_string().into())).await.map_err(|e| e.to_string())?;
                                println!("fake-alpaca connection {id} subscribed");
                            }
                            _ => {}
                        }
                    }
                    Message::Ping(bytes) => { write.send(Message::Pong(bytes)).await.map_err(|e| e.to_string())?; }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            _ = ticker.tick(), if authed && subscribed => {
                sequence += 1;
                let now = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
                let base = 47_500.0 + (sequence % 20) as f64;
                let frame = json!([
                    {"T":"q","S":"BTC/USD","bp":base-0.5,"bs":0.2,"ap":base+0.5,"as":0.3,"t":now},
                    {"T":"t","S":"BTC/USD","p":base,"s":0.001,"t":now,"i":sequence,"tks":"B"}
                ]);
                write.send(Message::Text(frame.to_string().into())).await.map_err(|e| format!("send market data: {e}"))?;
            }
        }
    }
    println!("fake-alpaca connection {id} closed");
    Ok(())
}
