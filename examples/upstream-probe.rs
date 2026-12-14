//! Controlled live Alpaca upstream stability probe.
//!
//! Usage:
//! upstream-probe <minutes> <ping_ms:0 disables> [key=value ...]
//!
//! Keys:
//!   tls=native|rustls          TLS backend (default native)
//!   shape=split|unsplit        production split read/write or single socket (default split)
//!   payload=empty|nonempty     websocket ping payload (default empty)
//!   first=immediate|delay      production immediate interval tick or delayed first ping
//!   auth=immediate|wait-hello  send auth before or after the server hello
//!   symbols=control|full|fulldepth  two/six symbols, optionally with orderbooks
//!   retry406=seconds           retry connection-limit contention; 0 disables (default 0)
//!   nodelay=off|on             TCP_NODELAY; production uses off (default off)
//!
//! Output is JSONL, one event per line. Secrets are never printed.

use digitrade_gateway::config::GatewayConfig;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

#[derive(Clone, Debug)]
struct Options {
    minutes: u64,
    ping_ms: u64,
    tls: String,
    shape: String,
    payload: String,
    first: String,
    auth: String,
    symbols: String,
    retry406: u64,
    nodelay: String,
}

impl Options {
    fn parse() -> Result<Self, String> {
        let mut args = std::env::args().skip(1);
        let minutes = args
            .next()
            .unwrap_or_else(|| "15".into())
            .parse()
            .map_err(|_| "invalid minutes")?;
        let ping_ms = args
            .next()
            .unwrap_or_else(|| "10000".into())
            .parse()
            .map_err(|_| "invalid ping_ms")?;
        let mut out = Self {
            minutes,
            ping_ms,
            tls: "native".into(),
            shape: "split".into(),
            payload: "empty".into(),
            first: "immediate".into(),
            auth: "immediate".into(),
            symbols: "control".into(),
            retry406: 0,
            nodelay: "off".into(),
        };
        for arg in args {
            let Some((key, value)) = arg.split_once('=') else {
                return Err(format!("expected key=value, got {arg}"));
            };
            match key {
                "tls" => out.tls = value.into(),
                "shape" => out.shape = value.into(),
                "payload" => out.payload = value.into(),
                "first" => out.first = value.into(),
                "auth" => out.auth = value.into(),
                "symbols" => out.symbols = value.into(),
                "retry406" => out.retry406 = value.parse().map_err(|_| "invalid retry406")?,
                "nodelay" => out.nodelay = value.into(),
                _ => return Err(format!("unknown key {key}")),
            }
        }
        for (key, value, allowed) in [
            ("tls", out.tls.as_str(), ["native", "rustls"].as_slice()),
            ("shape", out.shape.as_str(), ["split", "unsplit"].as_slice()),
            (
                "payload",
                out.payload.as_str(),
                ["empty", "nonempty"].as_slice(),
            ),
            (
                "first",
                out.first.as_str(),
                ["immediate", "delay"].as_slice(),
            ),
            (
                "auth",
                out.auth.as_str(),
                ["immediate", "wait-hello"].as_slice(),
            ),
            (
                "symbols",
                out.symbols.as_str(),
                ["control", "full", "fulldepth"].as_slice(),
            ),
            ("nodelay", out.nodelay.as_str(), ["off", "on"].as_slice()),
        ] {
            if !allowed.contains(&value) {
                return Err(format!("invalid {key}={value}"));
            }
        }
        Ok(out)
    }

    fn redacted_json(&self) -> Value {
        json!({
            "minutes": self.minutes,
            "ping_ms": self.ping_ms,
            "tls": self.tls,
            "shape": self.shape,
            "payload": self.payload,
            "first": self.first,
            "auth": self.auth,
            "symbols": self.symbols,
            "retry406": self.retry406,
            "nodelay": self.nodelay,
        })
    }
}

struct Log {
    start: Instant,
}

impl Log {
    fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    fn event(&self, kind: &str, fields: Value) {
        let mut object = serde_json::Map::new();
        object.insert("t".into(), json!(self.start.elapsed().as_secs_f64()));
        object.insert("event".into(), json!(kind));
        if let Value::Object(fields) = fields {
            object.extend(fields);
        }
        println!("{}", Value::Object(object));
    }
}

fn ping_payload(options: &Options) -> Vec<u8> {
    if options.payload == "empty" {
        Vec::new()
    } else {
        // Python's websocket client uses a non-empty random payload. A fixed
        // non-empty payload exercises the same frame shape while keeping the
        // probe deterministic and secret-free.
        b"dgwp-stability!".to_vec()
    }
}

fn subscription(options: &Options) -> Value {
    if options.symbols == "full" || options.symbols == "fulldepth" {
        let mut frame = json!({
            "action":"subscribe",
            "trades":["BTC/USD","ETH/USD","SOL/USD","DOGE/USD","LTC/USD","BCH/USD"],
            "quotes":["BTC/USD","ETH/USD","SOL/USD","DOGE/USD","LTC/USD","BCH/USD"]
        });
        if options.symbols == "fulldepth" {
            frame["orderbooks"] = json!([
                "BTC/USD", "ETH/USD", "SOL/USD", "DOGE/USD", "LTC/USD", "BCH/USD"
            ]);
        }
        frame
    } else {
        json!({
            "action":"subscribe",
            "trades":["BTC/USD","ETH/USD"],
            "quotes":["BTC/USD","ETH/USD"]
        })
    }
}

fn describe_text(text: &str) -> Value {
    let Ok(Value::Array(items)) = serde_json::from_str::<Value>(text) else {
        return json!({"len": text.len(), "prefix": &text[..text.len().min(240)]});
    };
    let types: Vec<&str> = items
        .iter()
        .filter_map(|item| item.get("T").and_then(Value::as_str))
        .collect();
    let control = types.iter().any(|kind| {
        matches!(
            *kind,
            "success" | "error" | "subscription" | "authenticated"
        )
    });
    if control || text.len() < 500 {
        json!({"types": types, "len": text.len(), "text": &text[..text.len().min(700)]})
    } else {
        json!({"types": types, "len": text.len()})
    }
}

fn connector(options: &Options) -> Result<Option<Connector>, String> {
    if options.tls == "native" {
        // tokio-tungstenite intentionally prefers native-tls when both TLS
        // backends are compiled in and no explicit connector is supplied.
        return Ok(None);
    }
    let mut roots = rustls::RootCertStore::empty();
    let certs = rustls_native_certs::load_native_certs()
        .map_err(|error| format!("native root certificate load failed: {error}"))?;
    let (added, ignored) = roots.add_parsable_certificates(certs);
    if added == 0 {
        return Err(format!(
            "no usable native root certificates (ignored {ignored})"
        ));
    }
    #[allow(deprecated)]
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Some(Connector::Rustls(Arc::new(config))))
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(options: &Options, log: &Log) -> Result<Ws, String> {
    let cfg = GatewayConfig::load()
        .map_err(|e| e.to_string())?
        .alpaca
        .ok_or("no alpaca creds")?;
    let url = format!(
        "{}/v1beta3/crypto/us",
        cfg.stream_base.trim_end_matches('/')
    );
    let request = url
        .into_client_request()
        .map_err(|e| format!("invalid websocket url: {e}"))?;
    let connector = connector(options)?;
    let connect = tokio_tungstenite::connect_async_tls_with_config(
        request,
        None,
        options.nodelay == "on",
        connector,
    );
    let (mut ws, response) = tokio::time::timeout(Duration::from_secs(10), connect)
        .await
        .map_err(|_| "websocket connect timed out".to_string())?
        .map_err(|e| format!("websocket connect failed: {e}"))?;
    log.event(
        "connected",
        json!({"status": response.status().as_u16(), "tls": options.tls}),
    );
    if options.auth == "immediate" {
        let auth = json!({"action":"auth","key":cfg.key_id,"secret":cfg.secret_key});
        ws.send(Message::Text(auth.to_string().into()))
            .await
            .map_err(|e| format!("auth send failed: {e}"))?;
        log.event("auth_sent", json!({"ordering": "before_hello"}));
    }
    Ok(ws)
}

fn ping_timer(options: &Options) -> tokio::time::Interval {
    let period = Duration::from_millis(options.ping_ms.max(1000));
    if options.first == "delay" {
        tokio::time::interval_at(tokio::time::Instant::now() + period, period)
    } else {
        tokio::time::interval(period)
    }
}

#[derive(Default)]
struct Stats {
    text_messages: u64,
    market_messages: u64,
    pings_sent: u64,
    pings_received: u64,
    pongs_received: u64,
    authenticated: bool,
    subscribed: bool,
    connection_limit: bool,
    auth_timeout: bool,
}

impl Stats {
    fn json(&self) -> Value {
        json!({
            "text_messages": self.text_messages,
            "market_messages": self.market_messages,
            "pings_sent": self.pings_sent,
            "pings_received": self.pings_received,
            "pongs_received": self.pongs_received,
            "authenticated": self.authenticated,
            "subscribed": self.subscribed,
            "connection_limit": self.connection_limit,
            "auth_timeout": self.auth_timeout,
        })
    }
}

async fn close_split(
    write: &mut futures_util::stream::SplitSink<Ws, Message>,
    read: &mut futures_util::stream::SplitStream<Ws>,
    log: &Log,
) {
    log.event("close_send", json!({}));
    let _ = write.send(Message::Close(None)).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(frame) = read.next().await {
            if matches!(frame, Ok(Message::Close(_))) {
                break;
            }
        }
    })
    .await;
    log.event("close_complete", json!({}));
}

async fn run_split(options: &Options, log: &Log) -> Result<Stats, String> {
    let ws = connect(options, log).await?;
    let (mut write, mut read) = ws.split();
    let mut stats = Stats::default();
    let mut ping = ping_timer(options);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    if options.auth == "wait-hello" {
        // Match the Python control ordering: consume the server hello before
        // authenticating. This happens before the post-handshake split loop,
        // but all subsequent behavior still uses split halves.
        let hello = tokio::time::timeout(Duration::from_secs(5), read.next())
            .await
            .map_err(|_| "timed out waiting for websocket hello".to_string())?
            .ok_or("websocket ended before hello")?
            .map_err(|e| format!("hello read failed: {e}"))?;
        log.event("hello_before_auth", json!({"frame": frame_kind(&hello)}));
        let cfg = GatewayConfig::load()
            .map_err(|e| e.to_string())?
            .alpaca
            .ok_or("no alpaca creds")?;
        let auth = json!({"action":"auth","key":cfg.key_id,"secret":cfg.secret_key});
        write
            .send(Message::Text(auth.to_string().into()))
            .await
            .map_err(|e| format!("auth send failed: {e}"))?;
        log.event("auth_sent", json!({"ordering": "after_hello"}));
    }

    let deadline = Instant::now() + Duration::from_secs(options.minutes * 60);
    while Instant::now() < deadline {
        tokio::select! {
            _ = ping.tick(), if options.ping_ms != 0 => {
                let payload = ping_payload(options);
                let len = payload.len();
                write.send(Message::Ping(payload.into())).await.map_err(|e| format!("ping send: {e}"))?;
                stats.pings_sent += 1;
                log.event("send_ping", json!({"len": len, "count": stats.pings_sent}));
            }
            frame = read.next() => {
                let Some(frame) = frame else {
                    log.event("eof", stats.json());
                    return Ok(stats);
                };
                let frame = frame.map_err(|e| {
                    log.event("read_error", json!({"error": e.to_string(), "stats": stats.json()}));
                    format!("read: {e}")
                })?;
                match frame {
                    Message::Text(text) => {
                        stats.text_messages += 1;
                        let details = describe_text(&text);
                        if text.contains("\"msg\":\"authenticated\"") {
                            stats.authenticated = true;
                        }
                        if text.contains("connection limit exceeded") {
                            stats.connection_limit = true;
                        }
                        if text.contains("auth timeout") {
                            stats.auth_timeout = true;
                        }
                        let market = text.contains("\"T\":\"t\"") || text.contains("\"T\":\"q\"");
                        if market { stats.market_messages += 1; }
                        log.event("text", json!({"count": stats.text_messages, "details": details}));
                        if stats.authenticated && !stats.subscribed {
                            let sub = subscription(options);
                            write.send(Message::Text(sub.to_string().into())).await.map_err(|e| format!("subscribe send: {e}"))?;
                            stats.subscribed = true;
                            log.event("subscribe_sent", json!({"symbols": options.symbols}));
                        }
                    }
                    Message::Ping(payload) => {
                        stats.pings_received += 1;
                        log.event("recv_ping", json!({"len": payload.len(), "count": stats.pings_received}));
                    }
                    Message::Pong(payload) => {
                        stats.pongs_received += 1;
                        log.event("recv_pong", json!({"len": payload.len(), "count": stats.pongs_received}));
                    }
                    Message::Close(close) => {
                        log.event("close_received", json!({"close": format!("{close:?}"), "stats": stats.json()}));
                        return Ok(stats);
                    }
                    other => log.event("other_frame", json!({"frame": frame_kind(&other)})),
                }
            }
        }
    }
    log.event("duration_reached", stats.json());
    close_split(&mut write, &mut read, log).await;
    Ok(stats)
}

fn frame_kind(frame: &Message) -> &'static str {
    match frame {
        Message::Text(_) => "text",
        Message::Binary(_) => "binary",
        Message::Ping(_) => "ping",
        Message::Pong(_) => "pong",
        Message::Close(_) => "close",
        Message::Frame(_) => "frame",
    }
}

async fn run_unsplit(options: &Options, log: &Log) -> Result<Stats, String> {
    let mut ws = connect(options, log).await?;
    let mut stats = Stats::default();
    let mut ping = ping_timer(options);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    if options.auth == "wait-hello" {
        let hello = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .map_err(|_| "timed out waiting for websocket hello".to_string())?
            .ok_or("websocket ended before hello")?
            .map_err(|e| format!("hello read failed: {e}"))?;
        log.event("hello_before_auth", json!({"frame": frame_kind(&hello)}));
        let cfg = GatewayConfig::load()
            .map_err(|e| e.to_string())?
            .alpaca
            .ok_or("no alpaca creds")?;
        let auth = json!({"action":"auth","key":cfg.key_id,"secret":cfg.secret_key});
        ws.send(Message::Text(auth.to_string().into()))
            .await
            .map_err(|e| format!("auth send failed: {e}"))?;
        log.event("auth_sent", json!({"ordering": "after_hello"}));
    }

    let deadline = Instant::now() + Duration::from_secs(options.minutes * 60);
    while Instant::now() < deadline {
        tokio::select! {
            _ = ping.tick(), if options.ping_ms != 0 => {
                let payload = ping_payload(options);
                let len = payload.len();
                ws.send(Message::Ping(payload.into())).await.map_err(|e| format!("ping send: {e}"))?;
                stats.pings_sent += 1;
                log.event("send_ping", json!({"len": len, "count": stats.pings_sent}));
            }
            frame = ws.next() => {
                let Some(frame) = frame else {
                    log.event("eof", stats.json());
                    return Ok(stats);
                };
                let frame = frame.map_err(|e| {
                    log.event("read_error", json!({"error": e.to_string(), "stats": stats.json()}));
                    format!("read: {e}")
                })?;
                match frame {
                    Message::Text(text) => {
                        stats.text_messages += 1;
                        let details = describe_text(&text);
                        if text.contains("\"msg\":\"authenticated\"") { stats.authenticated = true; }
                        if text.contains("connection limit exceeded") { stats.connection_limit = true; }
                        if text.contains("auth timeout") { stats.auth_timeout = true; }
                        let market = text.contains("\"T\":\"t\"") || text.contains("\"T\":\"q\"");
                        if market { stats.market_messages += 1; }
                        log.event("text", json!({"count": stats.text_messages, "details": details}));
                        if stats.authenticated && !stats.subscribed {
                            let sub = subscription(options);
                            ws.send(Message::Text(sub.to_string().into())).await.map_err(|e| format!("subscribe send: {e}"))?;
                            stats.subscribed = true;
                            log.event("subscribe_sent", json!({"symbols": options.symbols}));
                        }
                    }
                    Message::Ping(payload) => {
                        stats.pings_received += 1;
                        log.event("recv_ping", json!({"len": payload.len(), "count": stats.pings_received}));
                    }
                    Message::Pong(payload) => {
                        stats.pongs_received += 1;
                        log.event("recv_pong", json!({"len": payload.len(), "count": stats.pongs_received}));
                    }
                    Message::Close(close) => {
                        log.event("close_received", json!({"close": format!("{close:?}"), "stats": stats.json()}));
                        return Ok(stats);
                    }
                    other => log.event("other_frame", json!({"frame": frame_kind(&other)})),
                }
            }
        }
    }
    log.event("duration_reached", stats.json());
    log.event("close_send", json!({}));
    let _ = ws.send(Message::Close(None)).await;
    log.event("close_complete", json!({}));
    Ok(stats)
}

async fn run_once(options: &Options, attempt: u64) -> Result<Stats, String> {
    let log = Log::new();
    log.event(
        "probe_start",
        json!({"attempt": attempt, "options": options.redacted_json()}),
    );
    let result = if options.shape == "split" {
        run_split(options, &log).await
    } else {
        run_unsplit(options, &log).await
    };
    match result {
        Ok(stats) => {
            log.event(
                "probe_end",
                json!({
                    "attempt": attempt,
                    "ok": true,
                    "duration_sec": log.start.elapsed().as_secs_f64(),
                    "stats": stats.json(),
                }),
            );
            Ok(stats)
        }
        Err(error) => {
            log.event(
                "probe_end",
                json!({
                    "attempt": attempt,
                    "ok": false,
                    "error": error,
                    "duration_sec": log.start.elapsed().as_secs_f64(),
                }),
            );
            Err(error)
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let options = Options::parse()?;
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        match run_once(&options, attempt).await {
            Ok(stats) if stats.connection_limit && options.retry406 != 0 => {
                eprintln!(
                    "attempt {attempt}: Alpaca stream slot occupied; retrying in {}s",
                    options.retry406
                );
                tokio::time::sleep(Duration::from_secs(options.retry406)).await;
            }
            Ok(stats) if !stats.authenticated && options.retry406 != 0 => {
                eprintln!(
                    "attempt {attempt}: not authenticated; retrying in {}s",
                    options.retry406
                );
                tokio::time::sleep(Duration::from_secs(options.retry406)).await;
            }
            Ok(_) => return Ok(()),
            Err(error) => {
                if options.retry406 != 0 && error.contains("Connection reset") {
                    eprintln!("attempt {attempt}: reset before authentication; retrying");
                    tokio::time::sleep(Duration::from_secs(options.retry406)).await;
                } else {
                    return Err(error);
                }
            }
        }
    }
}
