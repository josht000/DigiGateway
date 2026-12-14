//! DigiTrade market-data protocol v1.
//!
//! The crate intentionally has no transport or clock dependencies. It defines
//! the client websocket messages, the server snapshot/delta envelopes, topic
//! parsing helpers, and the NATS firehose payloads pinned in
//! `_infra/contracts/wire_v1.md`.

use serde::{Deserialize, Serialize};
use std::fmt;

pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_PROTOCOL_FRAME_BYTES: usize = 64 * 1024;
pub const DEFAULT_SUBSCRIPTION_CAP: usize = 200;

/// Timeframes pinned by the cross-service wire contract.
pub const TIMEFRAMES: [&str; 11] = [
    "1s", "30s", "1m", "2m", "3m", "5m", "15m", "30m", "1h", "4h", "1d",
];

pub fn valid_timeframe(tf: &str) -> bool {
    TIMEFRAMES.contains(&tf)
}

pub fn timeframe_seconds(tf: &str) -> Option<u32> {
    Some(match tf {
        "1s" => 1,
        "30s" => 30,
        "1m" => 60,
        "2m" => 120,
        "3m" => 180,
        "5m" => 300,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "4h" => 14_400,
        "1d" => 86_400,
        _ => return None,
    })
}

/// Normalize a symbol for a NATS subject exactly as pinned by wire v1:
/// uppercase, with `/` replaced by `-`.
pub fn nats_symbol(symbol: &str) -> String {
    symbol.to_ascii_uppercase().replace('/', "-")
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Bar {
    /// Bar open time in unix seconds.
    pub ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

impl Bar {
    pub fn valid(&self) -> bool {
        self.ts >= 0
            && self.open.is_finite()
            && self.high.is_finite()
            && self.low.is_finite()
            && self.close.is_finite()
            && self.volume.is_finite()
            && self.high >= self.low
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Quote {
    pub bid: f64,
    pub ask: f64,
    #[serde(default)]
    pub bid_size: f64,
    #[serde(default)]
    pub ask_size: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DepthLevel {
    pub price: f64,
    pub size: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub venue: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DepthSnapshot {
    #[serde(default)]
    pub bids: Vec<DepthLevel>,
    #[serde(default)]
    pub asks: Vec<DepthLevel>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarStatus {
    Forming,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedState {
    Connected,
    Degraded,
    Stale,
    Recovered,
    Disconnected,
}

/// The envelope carried by every server protocol frame. Control frames that
/// are not tied to a market-data topic use an empty topic and sequence zero.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub topic: String,
    pub seq: u64,
    /// Unix milliseconds at the upstream exchange/venue, when known.
    pub ts_exchange: Option<i64>,
    /// Unix milliseconds when the gateway accepted the source event.
    pub ts_recv: i64,
}

impl Envelope {
    pub fn control(ts_recv: i64) -> Self {
        Self {
            topic: String::new(),
            seq: 0,
            ts_exchange: None,
            ts_recv,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SubscribeTopic {
    pub topic: String,
    /// Last sequence the client has for this topic. Missing/None means the
    /// client wants a complete snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_from: Option<u64>,
}

/// Client -> gateway websocket messages. The first frame on a connection must
/// be `hello`; all other pre-hello frames are protocol errors.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Hello {
        protocol: u32,
        /// Bearer token. Browser clients cannot set Authorization headers, so
        /// the token deliberately rides in the first protocol frame.
        token: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
    },
    Sub {
        topics: Vec<SubscribeTopic>,
    },
    Unsub {
        topics: Vec<String>,
    },
    Ping {
        #[serde(default)]
        nonce: u64,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPayload {
    /// Closed bars in ascending timestamp order. Present for bar topics.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bars: Vec<Bar>,
    /// The currently forming bar, if there is one. Its `ts` is the open time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forming_bar: Option<Bar>,
    /// Recent trades, oldest first. Present for trade topics.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trades: Vec<Trade>,
    /// Latest top-of-book quote. Present for quote topics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<Quote>,
    /// Latest consolidated book. Present for depth topics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depth: Option<DepthSnapshot>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeltaPayload {
    Trade {
        price: f64,
        size: f64,
    },
    Quote {
        bid: f64,
        ask: f64,
        #[serde(default)]
        bid_size: f64,
        #[serde(default)]
        ask_size: f64,
    },
    Bar {
        status: BarStatus,
        bar: Bar,
    },
    Depth {
        reset: bool,
        bids: Vec<DepthLevel>,
        asks: Vec<DepthLevel>,
    },
}

impl DeltaPayload {
    /// Whether the newest message for the same topic can replace an older
    /// queued message for a slow client without changing final state.
    pub fn coalescable(&self) -> bool {
        match self {
            DeltaPayload::Bar { status, .. } => *status == BarStatus::Forming,
            DeltaPayload::Depth { reset, .. } => !reset,
            DeltaPayload::Quote { .. } => true,
            DeltaPayload::Trade { .. } => false,
        }
    }
}

/// Gateway -> client websocket messages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Hello {
        #[serde(flatten)]
        envelope: Envelope,
        protocol: u32,
        server: String,
        session: String,
    },
    Snapshot {
        #[serde(flatten)]
        envelope: Envelope,
        snapshot: SnapshotPayload,
    },
    Delta {
        #[serde(flatten)]
        envelope: Envelope,
        delta: DeltaPayload,
    },
    Status {
        #[serde(flatten)]
        envelope: Envelope,
        feed: String,
        state: FeedState,
        detail: String,
    },
    /// Application-level keepalive. A client ping is answered by another
    /// `ping` carrying the same nonce; transport-level WS ping/pong also runs.
    Ping {
        #[serde(flatten)]
        envelope: Envelope,
        nonce: u64,
    },
    Error {
        #[serde(flatten)]
        envelope: Envelope,
        code: String,
        message: String,
    },
}

impl ServerMessage {
    pub fn envelope(&self) -> &Envelope {
        match self {
            ServerMessage::Hello { envelope, .. }
            | ServerMessage::Snapshot { envelope, .. }
            | ServerMessage::Delta { envelope, .. }
            | ServerMessage::Status { envelope, .. }
            | ServerMessage::Ping { envelope, .. }
            | ServerMessage::Error { envelope, .. } => envelope,
        }
    }

    pub fn delta(
        topic: String,
        seq: u64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
        delta: DeltaPayload,
    ) -> Self {
        ServerMessage::Delta {
            envelope: Envelope {
                topic,
                seq,
                ts_exchange,
                ts_recv,
            },
            delta,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TopicKind {
    Bars,
    Trades,
    Quotes,
    Depth,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Topic {
    pub kind: TopicKind,
    /// Canonical vendor symbol. Crypto pairs retain their slash (`BTC/USD`).
    pub symbol: String,
    /// Present only for `TopicKind::Bars`.
    pub timeframe: Option<String>,
}

impl Topic {
    pub fn as_string(&self) -> String {
        match self.kind {
            TopicKind::Bars => format!(
                "bars.{}.{}",
                self.symbol,
                self.timeframe.as_deref().unwrap_or_default()
            ),
            TopicKind::Trades => format!("trades.{}", self.symbol),
            TopicKind::Quotes => format!("quotes.{}", self.symbol),
            TopicKind::Depth => format!("depth.{}", self.symbol),
        }
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_string())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopicParseError {
    UnknownKind,
    MissingSymbol,
    MissingTimeframe,
    InvalidTimeframe(String),
    InvalidSymbol(String),
}

impl fmt::Display for TopicParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TopicParseError::UnknownKind => f.write_str("unknown topic kind"),
            TopicParseError::MissingSymbol => f.write_str("topic is missing a symbol"),
            TopicParseError::MissingTimeframe => f.write_str("bars topic is missing a timeframe"),
            TopicParseError::InvalidTimeframe(tf) => write!(f, "invalid timeframe: {tf}"),
            TopicParseError::InvalidSymbol(symbol) => write!(f, "invalid symbol: {symbol}"),
        }
    }
}

impl std::error::Error for TopicParseError {}

pub fn valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.len() <= 24
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'.' | b'_'))
}

/// Parse `bars.{sym}.{tf}`, `trades.{sym}`, `quotes.{sym}`, or `depth.{sym}`.
/// Symbols may contain dots; for bars the timeframe is split from the right.
pub fn parse_topic(value: &str) -> Result<Topic, TopicParseError> {
    if let Some(rest) = value.strip_prefix("bars.") {
        let Some((symbol, tf)) = rest.rsplit_once('.') else {
            return Err(TopicParseError::MissingTimeframe);
        };
        if symbol.is_empty() {
            return Err(TopicParseError::MissingSymbol);
        }
        if !valid_symbol(symbol) {
            return Err(TopicParseError::InvalidSymbol(symbol.to_owned()));
        }
        if tf.is_empty() {
            return Err(TopicParseError::MissingTimeframe);
        }
        if !valid_timeframe(tf) {
            return Err(TopicParseError::InvalidTimeframe(tf.to_owned()));
        }
        return Ok(Topic {
            kind: TopicKind::Bars,
            symbol: symbol.to_ascii_uppercase(),
            timeframe: Some(tf.to_owned()),
        });
    }
    let (kind, prefix) = if value.starts_with("trades.") {
        (TopicKind::Trades, "trades.")
    } else if value.starts_with("quotes.") {
        (TopicKind::Quotes, "quotes.")
    } else if value.starts_with("depth.") {
        (TopicKind::Depth, "depth.")
    } else {
        return Err(TopicParseError::UnknownKind);
    };
    let symbol = &value[prefix.len()..];
    if symbol.is_empty() {
        return Err(TopicParseError::MissingSymbol);
    }
    if !valid_symbol(symbol) {
        return Err(TopicParseError::InvalidSymbol(symbol.to_owned()));
    }
    Ok(Topic {
        kind,
        symbol: symbol.to_ascii_uppercase(),
        timeframe: None,
    })
}

/// NATS firehose messages. Serialization is the exact JSON shape pinned by
/// `_infra/contracts/wire_v1.md`; subjects are built with `nats_symbol`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FirehoseMessage {
    Trade {
        symbol: String,
        price: f64,
        size: f64,
        seq: u64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Quote {
        symbol: String,
        bid: f64,
        ask: f64,
        bid_size: f64,
        ask_size: f64,
        seq: u64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Bar {
        symbol: String,
        tf: String,
        status: BarStatus,
        bar: Bar,
        seq: u64,
        ts_exchange: Option<i64>,
        ts_recv: i64,
    },
    Status {
        feed: String,
        state: FeedState,
        detail: String,
        seq: u64,
        ts_recv: i64,
        /// Feed-level statuses use an empty symbol. The field is serialized so
        /// every payload carries the common envelope keys.
        symbol: String,
    },
}

impl FirehoseMessage {
    pub fn seq(&self) -> u64 {
        match self {
            FirehoseMessage::Trade { seq, .. }
            | FirehoseMessage::Quote { seq, .. }
            | FirehoseMessage::Bar { seq, .. }
            | FirehoseMessage::Status { seq, .. } => *seq,
        }
    }
}

pub fn trade_subject(symbol: &str) -> String {
    format!("md.trade.{}", nats_symbol(symbol))
}

pub fn quote_subject(symbol: &str) -> String {
    format!("md.quote.{}", nats_symbol(symbol))
}

pub fn bar_subject(symbol: &str, tf: &str) -> String {
    format!("md.bar.{}.{}", nats_symbol(symbol), tf)
}

pub const STATUS_SUBJECT: &str = "md.status";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topics_round_trip_and_allow_dotted_symbols() {
        let topic = parse_topic("bars.BRK.B.1m").unwrap();
        assert_eq!(topic.kind, TopicKind::Bars);
        assert_eq!(topic.symbol, "BRK.B");
        assert_eq!(topic.timeframe.as_deref(), Some("1m"));
        assert_eq!(topic.as_string(), "bars.BRK.B.1m");
        assert_eq!(parse_topic("trades.BTC/USD").unwrap().symbol, "BTC/USD");
        assert!(parse_topic("bars.SPY.bad").is_err());
        assert!(parse_topic("other.SPY").is_err());
    }

    #[test]
    fn nats_symbols_follow_wire_contract() {
        assert_eq!(nats_symbol("btc/usd"), "BTC-USD");
        assert_eq!(trade_subject("BTC/USD"), "md.trade.BTC-USD");
        assert_eq!(bar_subject("BTC/USD", "1m"), "md.bar.BTC-USD.1m");
    }

    #[test]
    fn firehose_trade_serializes_exact_contract_shape() {
        let message = FirehoseMessage::Trade {
            symbol: "SPY".into(),
            price: 592.41,
            size: 100.0,
            seq: 101,
            ts_exchange: Some(1_734_200_000_000),
            ts_recv: 1_734_200_000_042,
        };
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"type":"trade","symbol":"SPY","price":592.41,"size":100.0,"seq":101,"ts_exchange":1734200000000i64,"ts_recv":1734200000042i64})
        );
    }

    #[test]
    fn firehose_bar_serializes_exact_contract_shape() {
        let message = FirehoseMessage::Bar {
            symbol: "SPY".into(),
            tf: "1m".into(),
            status: BarStatus::Closed,
            bar: Bar {
                ts: 1_734_199_980,
                open: 592.10,
                high: 592.55,
                low: 592.05,
                close: 592.41,
                volume: 123_456.0,
            },
            seq: 103,
            ts_exchange: Some(1_734_200_000_000),
            ts_recv: 1_734_200_000_050,
        };
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["type"], "bar");
        assert_eq!(json["bar"]["ts"], 1_734_199_980i64);
        assert_eq!(json["status"], "closed");
    }

    #[test]
    fn envelope_is_flattened_into_server_messages() {
        let message = ServerMessage::delta(
            "trades.SPY".into(),
            7,
            Some(100),
            110,
            DeltaPayload::Trade {
                price: 1.0,
                size: 2.0,
            },
        );
        let json = serde_json::to_value(&message).unwrap();
        assert_eq!(json["type"], "delta");
        assert_eq!(json["topic"], "trades.SPY");
        assert_eq!(json["seq"], 7);
        assert_eq!(json["delta"]["kind"], "trade");
    }
}
