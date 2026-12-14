//! Runtime configuration and credential loading.
//!
//! Configuration is explicit and file precedence is deterministic:
//! process environment > local `.env` > configured Alpaca env file. Values are
//! loaded into memory once at startup rather than mutating process-wide
//! environment state (which is unsafe in a threaded Rust program).

use rand::RngCore;
use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const DEFAULT_BIND: &str = "127.0.0.1:8081";
pub const DEFAULT_ORIGINS: &str = "http://localhost:5174,digitrade-desktop://app";
pub const DESKTOP_ORIGIN: &str = "digitrade-desktop://app";
pub const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
pub const DEFAULT_TOKEN_FILE: &str = "config/gateway-token.txt";

#[derive(Clone)]
pub struct AlpacaConfig {
    pub key_id: String,
    pub secret_key: String,
    pub data_base: String,
    pub stream_base: String,
    pub feed: String,
}

impl fmt::Debug for AlpacaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlpacaConfig")
            .field("key_id", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .field("data_base", &self.data_base)
            .field("stream_base", &self.stream_base)
            .field("feed", &self.feed)
            .finish()
    }
}

#[derive(Clone)]
pub struct GatewayConfig {
    pub bind: SocketAddr,
    pub allow_non_loopback: bool,
    pub allowed_origins: Vec<String>,
    pub token: String,
    pub alpaca: Option<AlpacaConfig>,
    pub nats_url: String,
    pub max_subscriptions_per_connection: usize,
    pub max_frame_bytes: usize,
    pub client_queue_capacity: usize,
    pub topic_ring_capacity: usize,
    pub broadcast_capacity: usize,
    pub backfill_minutes: u32,
    pub backfill_page_limit: usize,
    pub bar_grace_ms: u64,
    pub stale_after: Duration,
    pub stale_check_interval: Duration,
    pub status_heartbeat: Duration,
    pub seed_symbols: Vec<String>,
    pub recording_enabled: bool,
    pub recording_dir: PathBuf,
    pub recording_flush_interval: Duration,
    pub public_bind_warning_acknowledged: bool,
}

impl fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayConfig")
            .field("bind", &self.bind)
            .field("allow_non_loopback", &self.allow_non_loopback)
            .field("allowed_origins", &self.allowed_origins)
            .field("token", &"<redacted>")
            .field("alpaca", &self.alpaca)
            .field("nats_url", &self.nats_url)
            .field(
                "max_subscriptions_per_connection",
                &self.max_subscriptions_per_connection,
            )
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("client_queue_capacity", &self.client_queue_capacity)
            .field("topic_ring_capacity", &self.topic_ring_capacity)
            .field("broadcast_capacity", &self.broadcast_capacity)
            .field("backfill_minutes", &self.backfill_minutes)
            .field("backfill_page_limit", &self.backfill_page_limit)
            .field("bar_grace_ms", &self.bar_grace_ms)
            .field("stale_after", &self.stale_after)
            .field("seed_symbols", &self.seed_symbols)
            .field("recording_enabled", &self.recording_enabled)
            .field("recording_dir", &self.recording_dir)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid socket address {value:?}: {message}")]
    InvalidAddress { value: String, message: String },
    #[error(
        "gateway bind {0} is not loopback; set DIGITRADE_GATEWAY_ALLOW_NON_LOOPBACK=1 only behind a TLS reverse proxy"
    )]
    NonLoopback(SocketAddr),
    #[error(
        "invalid allowed origin {0:?}; entries must be exact origins without path/query/userinfo"
    )]
    InvalidOrigin(String),
    #[error("missing Alpaca credential {0}")]
    MissingAlpacaKey(&'static str),
    #[error("invalid numeric configuration {name}={value:?}: {message}")]
    InvalidNumber {
        name: &'static str,
        value: String,
        message: String,
    },
    #[error("token file error at {path}: {message}")]
    TokenFile { path: PathBuf, message: String },
}

#[derive(Clone, Debug, Default)]
pub struct ConfigSources {
    values: HashMap<String, String>,
}

impl ConfigSources {
    pub fn load() -> Self {
        let mut merged = HashMap::new();
        let local = read_env_file(Path::new(".env")).unwrap_or_default();
        let alpaca_path = std::env::var("DIGITRADE_GATEWAY_ALPACA_ENV_FILE")
            .ok()
            .or_else(|| local.get("DIGITRADE_GATEWAY_ALPACA_ENV_FILE").cloned());
        // Lowest precedence: the explicitly configured vendor env file.
        if let Some(path) = alpaca_path {
            let vendor = read_env_file(Path::new(&path)).unwrap_or_default();
            merged.extend(vendor);
        }
        // Local service settings override vendor-file defaults. Blank local
        // placeholders do not mask credentials inherited from the vendor file;
        // this keeps `.env.example` safe to copy verbatim.
        for (key, value) in local {
            if !value.is_empty() || !merged.contains_key(&key) {
                merged.insert(key, value);
            }
        }
        // Process environment wins over every file.
        for (key, value) in std::env::vars() {
            merged.insert(key, value);
        }
        Self { values: merged }
    }

    pub fn from_pairs<const N: usize>(pairs: [(&str, &str); N]) -> Self {
        Self {
            values: pairs
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect(),
        }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }
}

/// Parse a dotenv-style file without evaluating shell syntax. Lines are
/// `KEY=value`, optional `export ` prefix, `#` comments, and optional single
/// or double quotes around the whole value.
pub fn read_env_file(path: &Path) -> io::Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(out),
        Err(error) => return Err(error),
    };
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            continue;
        }
        let mut value = value.trim().to_owned();
        if value.len() >= 2 {
            let bytes = value.as_bytes();
            if (bytes[0] == b'\"' && bytes[value.len() - 1] == b'\"')
                || (bytes[0] == b'\'' && bytes[value.len() - 1] == b'\'')
            {
                value = value[1..value.len() - 1].to_owned();
            }
        }
        out.insert(key.to_owned(), value);
    }
    Ok(out)
}

pub fn is_exact_web_origin(origin: &str) -> bool {
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    matches!(scheme, "http" | "https")
        && !authority.is_empty()
        && !authority
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'?' | b'#' | b'@'))
}

pub fn valid_allowed_origin(origin: &str) -> bool {
    origin == DESKTOP_ORIGIN || is_exact_web_origin(origin)
}

fn parse_usize(
    sources: &ConfigSources,
    name: &'static str,
    default: usize,
    minimum: usize,
) -> Result<usize, ConfigError> {
    let Some(value) = sources.get(name) else {
        return Ok(default.max(minimum));
    };
    value
        .parse::<usize>()
        .map(|parsed| parsed.max(minimum))
        .map_err(|error| ConfigError::InvalidNumber {
            name,
            value: value.to_owned(),
            message: error.to_string(),
        })
}

fn parse_u64(
    sources: &ConfigSources,
    name: &'static str,
    default: u64,
    minimum: u64,
) -> Result<u64, ConfigError> {
    let Some(value) = sources.get(name) else {
        return Ok(default.max(minimum));
    };
    value
        .parse::<u64>()
        .map(|parsed| parsed.max(minimum))
        .map_err(|error| ConfigError::InvalidNumber {
            name,
            value: value.to_owned(),
            message: error.to_string(),
        })
}

fn parse_bool(sources: &ConfigSources, name: &str, default: bool) -> bool {
    match sources.get(name).map(str::trim) {
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("YES") => true,
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("NO") => false,
        _ => default,
    }
}

fn split_csv(value: Option<&str>, default: &str) -> Vec<String> {
    value
        .unwrap_or(default)
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Compare secrets without early-exit timing differences. Length mismatch
/// still returns false immediately; token length is not a useful secret here.
pub fn token_eq(provided: &str, expected: &str) -> bool {
    let a = provided.as_bytes();
    let b = expected.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn load_or_create_token(path: &Path) -> Result<String, ConfigError> {
    if let Ok(existing) = fs::read_to_string(path) {
        let token = existing.trim();
        if token.len() >= 32 && token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(token.to_owned());
        }
    }
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    let token: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| ConfigError::TokenFile {
            path: parent.to_path_buf(),
            message: error.to_string(),
        })?;
    }
    fs::write(path, &token).map_err(|error| ConfigError::TokenFile {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    Ok(token)
}

impl GatewayConfig {
    pub fn load() -> Result<Self, ConfigError> {
        Self::from_sources(&ConfigSources::load())
    }

    pub fn from_sources(sources: &ConfigSources) -> Result<Self, ConfigError> {
        let bind_text = sources
            .get("DIGITRADE_GATEWAY_BIND")
            .unwrap_or(DEFAULT_BIND)
            .to_owned();
        let bind: SocketAddr = bind_text
            .parse()
            .map_err(
                |error: std::net::AddrParseError| ConfigError::InvalidAddress {
                    value: bind_text.clone(),
                    message: error.to_string(),
                },
            )?;
        let allow_non_loopback = parse_bool(sources, "DIGITRADE_GATEWAY_ALLOW_NON_LOOPBACK", false);
        if !bind.ip().is_loopback() && !allow_non_loopback {
            return Err(ConfigError::NonLoopback(bind));
        }

        let allowed_origins = split_csv(
            sources.get("DIGITRADE_GATEWAY_ALLOWED_ORIGINS"),
            DEFAULT_ORIGINS,
        );
        for origin in &allowed_origins {
            if !valid_allowed_origin(origin) {
                return Err(ConfigError::InvalidOrigin(origin.clone()));
            }
        }

        let token = if let Some(token) = sources
            .get("DIGITRADE_GATEWAY_TOKEN")
            .filter(|v| !v.is_empty())
        {
            token.to_owned()
        } else {
            let token_file = sources
                .get("DIGITRADE_GATEWAY_TOKEN_FILE")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_TOKEN_FILE));
            load_or_create_token(&token_file)?
        };

        let alpaca = match (
            sources.get("APCA_API_KEY_ID"),
            sources.get("APCA_API_SECRET_KEY"),
        ) {
            (Some(key_id), Some(secret_key)) if !key_id.is_empty() && !secret_key.is_empty() => {
                Some(AlpacaConfig {
                    key_id: key_id.to_owned(),
                    secret_key: secret_key.to_owned(),
                    data_base: sources
                        .get("APCA_DATA_BASE_URL")
                        .unwrap_or("https://data.alpaca.markets")
                        .trim_end_matches('/')
                        .to_owned(),
                    stream_base: sources
                        .get("APCA_STREAM_BASE_URL")
                        .unwrap_or("wss://stream.data.alpaca.markets")
                        .trim_end_matches('/')
                        .to_owned(),
                    feed: sources.get("APCA_DATA_FEED").unwrap_or("iex").to_owned(),
                })
            }
            _ => None,
        };

        let stale_after_ms = parse_u64(sources, "DIGITRADE_GATEWAY_STALE_AFTER_MS", 9_000, 1_000)?;
        let stale_check_ms = parse_u64(sources, "DIGITRADE_GATEWAY_STALE_CHECK_MS", 500, 100)?;
        let status_heartbeat_ms = parse_u64(
            sources,
            "DIGITRADE_GATEWAY_STATUS_HEARTBEAT_MS",
            10_000,
            1_000,
        )?;
        let recording_flush_ms =
            parse_u64(sources, "DIGITRADE_GATEWAY_RECORDING_FLUSH_MS", 1_000, 100)?;

        Ok(Self {
            bind,
            allow_non_loopback,
            allowed_origins,
            token,
            alpaca,
            nats_url: sources
                .get("DIGITRADE_GATEWAY_NATS_URL")
                .unwrap_or(DEFAULT_NATS_URL)
                .to_owned(),
            max_subscriptions_per_connection: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_MAX_SUBSCRIPTIONS",
                digitrade_proto::DEFAULT_SUBSCRIPTION_CAP,
                1,
            )?,
            max_frame_bytes: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_MAX_FRAME_BYTES",
                digitrade_proto::MAX_PROTOCOL_FRAME_BYTES,
                1024,
            )?,
            client_queue_capacity: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_CLIENT_QUEUE_CAPACITY",
                1024,
                8,
            )?,
            topic_ring_capacity: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_TOPIC_RING_CAPACITY",
                1024,
                8,
            )?,
            broadcast_capacity: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_BROADCAST_CAPACITY",
                1024,
                8,
            )?,
            backfill_minutes: parse_usize(sources, "DIGITRADE_GATEWAY_BACKFILL_MINUTES", 360, 5)?
                as u32,
            backfill_page_limit: parse_usize(
                sources,
                "DIGITRADE_GATEWAY_BACKFILL_PAGE_LIMIT",
                20,
                1,
            )?,
            bar_grace_ms: parse_u64(sources, "DIGITRADE_GATEWAY_BAR_GRACE_MS", 2_000, 0)?,
            stale_after: Duration::from_millis(stale_after_ms),
            stale_check_interval: Duration::from_millis(stale_check_ms),
            status_heartbeat: Duration::from_millis(status_heartbeat_ms),
            seed_symbols: split_csv(
                sources.get("DIGITRADE_GATEWAY_SEED_SYMBOLS"),
                "BTC/USD,ETH/USD",
            )
            .into_iter()
            .map(|symbol| symbol.to_ascii_uppercase())
            .collect(),
            recording_enabled: parse_bool(sources, "DIGITRADE_GATEWAY_RECORD", false),
            recording_dir: sources
                .get("DIGITRADE_GATEWAY_RECORDING_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("recordings")),
            recording_flush_interval: Duration::from_millis(recording_flush_ms),
            public_bind_warning_acknowledged: allow_non_loopback,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_origin_validation_rejects_paths_and_userinfo() {
        assert!(is_exact_web_origin("http://localhost:5174"));
        assert!(is_exact_web_origin("https://demo.example.com"));
        assert!(!is_exact_web_origin("http://localhost:5174/"));
        assert!(!is_exact_web_origin("https://user@example.com"));
        assert!(!is_exact_web_origin("ws://localhost:5174"));
        assert!(valid_allowed_origin(DESKTOP_ORIGIN));
    }

    #[test]
    fn config_defaults_to_loopback_and_redacts_debug() {
        let config = GatewayConfig::from_sources(&ConfigSources::from_pairs([(
            "DIGITRADE_GATEWAY_TOKEN",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )]))
        .unwrap();
        assert_eq!(config.bind.port(), 8081);
        assert!(config.bind.ip().is_loopback());
        let debug = format!("{config:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("0123456789abcdef"));
    }

    #[test]
    fn non_loopback_requires_explicit_opt_in() {
        let err = GatewayConfig::from_sources(&ConfigSources::from_pairs([
            ("DIGITRADE_GATEWAY_BIND", "0.0.0.0:8081"),
            (
                "DIGITRADE_GATEWAY_TOKEN",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ),
        ]))
        .unwrap_err();
        assert!(matches!(err, ConfigError::NonLoopback(_)));
    }

    #[test]
    fn env_file_parser_handles_comments_quotes_and_export() {
        let path = std::env::temp_dir().join(format!(
            "digigateway-config-test-{}-{}.env",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::write(
            &path,
            "# comment\nexport APCA_API_KEY_ID='key'\nAPCA_DATA_FEED=\"iex\"\ninvalid line\n",
        )
        .unwrap();
        let entries = read_env_file(&path).unwrap();
        assert_eq!(entries.get("APCA_API_KEY_ID").unwrap(), "key");
        assert_eq!(entries.get("APCA_DATA_FEED").unwrap(), "iex");
    }

    #[test]
    fn token_comparison_is_exact() {
        assert!(token_eq("abc", "abc"));
        assert!(!token_eq("abc", "abd"));
        assert!(!token_eq("abc", "abcd"));
    }
}
