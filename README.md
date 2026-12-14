# DigiGateway

DigiGateway is the DigiTrade market-data gateway. It owns vendor connections,
fans normalized market data out to local clients over protocol v1 websockets,
and publishes the NATS `md.*` firehose consumed by the scan engine.

## Quickstart (local crypto live)

1. Ensure NATS is running:

   bash C:/data/trading/servers/_infra/start-infra.sh

2. Copy `.env.example` to `.env`. To use the existing local Alpaca keys without
   copying secrets into this repository, keep this line in `.env`:

   DIGITRADE_GATEWAY_ALPACA_ENV_FILE=C:/data/trading/digitrade/.env

3. Run:

   cargo run --release

4. Check the service:

   curl http://127.0.0.1:8081/healthz
   curl http://127.0.0.1:8081/metrics

The bearer token is generated at `config/gateway-token.txt` unless
`DIGITRADE_GATEWAY_TOKEN` is set. Do not commit the token file or `.env`.

## Protocol v1 client sketch

Connect to `ws://127.0.0.1:8081/v1/stream`. Browser clients must use an exact
origin in `DIGITRADE_GATEWAY_ALLOWED_ORIGINS`; non-browser clients may omit an
Origin header. The first websocket text frame must be:

{"type":"hello","protocol":1,"token":"<gateway-token>","client":"my-client"}

Then subscribe:

{"type":"sub","topics":[{"topic":"trades.BTC/USD"},{"topic":"bars.BTC/USD.1m"}]}

Topics are `bars.{sym}.{tf}`, `trades.{sym}`, `quotes.{sym}`, and
`depth.{sym}`. Server market-data frames are snapshots or deltas carrying
`topic`, `seq`, `ts_exchange`, and `ts_recv`. Reconnect with
`resume_from` set to the last sequence seen for each topic.

Canonical examples live in `contracts/protocol_v1_examples.json`. A local
verification client exercises hello, subscriptions, snapshots, live deltas, and
resume:

node examples/verify-client.mjs ws://127.0.0.1:8081/v1/stream "$(cat config/gateway-token.txt)"

Inspect a recording:

cargo run --example inspect-recording -- recordings/sample-crypto.jsonl.zst

Snapshot or trim an actively growing recording into a complete footer-finalized
artifact without stopping the writer (the input is never modified):

cargo run --example snapshot-recording -- recordings/sample-crypto.jsonl.zst target/sample-snapshot.jsonl.zst 30

## Replay a recording

Replay a compressed JSONL/zstd recording without connecting to Alpaca:

cargo run --release -- --replay recordings/sample-crypto.jsonl.zst --speed 4

# deterministic bounded demo/capture run
cargo run --release -- --run-seconds 60

Use `--replay-loop` for soak testing. Replay speed is clamped to `[0.1, 10]`
and can be changed while running:

curl -X POST -H 'content-type: application/json' \
  -d '{"speed":2.0}' http://127.0.0.1:8081/v1/replay/control

The replayer preserves recorded exchange timestamps and relative timing while
serving the normal live protocol and NATS firehose. Recordings are enabled with
`DIGITRADE_GATEWAY_RECORD=1` and written under `recordings/` as
`session-*.jsonl.zst`.

ScanningServer uses a different replay-input representation. Convert a gateway
recording without altering the source format:

cargo run --example convert-recording -- recordings/sample-crypto.jsonl.zst target/scanning-replay.jsonl.gz

See `docs/replay_interop.md` for the exact mapping and limitations.

## Repository layout

- `crates/digitrade-proto` — shared serde-only protocol types.
- `src/config.rs` — environment/config loading and token/origin validation.
- `src/server.rs` — health, metrics, authentication, and websocket surface.
- `contracts/` — cross-service examples copied to `_infra/contracts/`.
- `STATUS.md` — milestone state and verification evidence.

## Validation

Before milestone commits run:

cargo fmt -p digitrade-gateway -p digitrade-proto -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

Do not use `cargo fmt --all` here: because the gateway path-depends on the
read-only DigiTrade checkout, unscoped rustfmt can wander into that external
workspace. The package-scoped command above is mandatory.

Never commit live Alpaca key values. Vendor errors are surfaced as feed status
and protocol errors; the service never substitutes fixture data for failed live
credentials.

## Operations: Alpaca stream slot

Alpaca permits exactly one streaming connection per feed per account and
enforces it first-wins: while the gateway holds the crypto slot, any other
same-credential client (a desktop worktree, a test gateway, or
`examples/upstream-probe.rs`) is rejected with `406 connection limit exceeded`
and cannot displace or reset the gateway. However, whenever the gateway's
connection cycles for any reason, a competing client can win the reconnect
race and lock the gateway out for minutes at a time. Therefore never run a
second stream consumer with the same credentials while the canonical gateway
is live. Contention is visible in the
`digigateway_upstream_connection_limit_total` metric and the upstream warning
logs; the 2026-12-14 stability investigation with full controlled-probe
evidence is in `soak_artifacts/upstream-stability-investigation.md`.
