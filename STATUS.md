# DigiGateway status

Updated continuously by the implementing agent. Times are local host times.

## Milestones

| ID | State | Notes |
|---|---|---|
| GW-01 | In progress | Workspace, redacted config loader, exact-origin helpers, token handling, structured tracing, `/healthz`, `/metrics` scaffolded. Stream auth enforcement arrives with `/v1/stream`. |
| GW-02 | In progress | `crates/digitrade-proto` exists and is serde-only at runtime. Protocol v1 client/server messages, topics, envelopes, and exact NATS firehose types are implemented with serialization tests. Contract examples copied to `_infra/contracts/protocol_v1_examples.json`. |
| GW-03 | Not started | Alpaca async upstream manager planned next. |
| GW-04 | Not started | Bar builder/backfill planned. |
| GW-05 | Not started | Client WS snapshot/delta server planned. |
| GW-06 | Not started | NATS publisher planned immediately after upstream manager; exact types already exist in proto. |
| GW-07 | Not started | Watchdog planned. |
| GW-08 | Blocked(external) | IBKR requires founder session. |
| GW-09 | Not started | Recorder/replayer planned. |
| GW-10 | Blocked(external) | Founder research task. |
| GW-11 | Blocked(external) | Founder/VPS deployment task. |

## Cross-service artifacts

- `crates/digitrade-proto` is available for path dependency now, but treat it as unstable until GW-02 is marked Done.
- `contracts/protocol_v1_examples.json` in this repo is copied to `C:/data/trading/servers/_infra/contracts/protocol_v1_examples.json`.
- NATS firehose subjects and payload shapes are implemented as `digitrade_proto::FirehoseMessage`; serialization tests pin the examples in `wire_v1.md`.

## Verification evidence

- 2026-12-13 scaffold: `cargo test --workspace` passed (14 tests total: 9 gateway + 5 proto) after aligning `serde_json` below 1.0.147 for compatibility with the read-only DigiTrade workspace.
- 2026-12-13 smoke: `cargo run --quiet` served `/healthz` (`status:"ok"`, protocol 1) and `/metrics` on 127.0.0.1:8081.
- 2026-12-13 validation: package-scoped `cargo fmt -p digitrade-gateway -p digitrade-proto -- --check` passed; `cargo clippy --workspace --all-targets -- -D warnings` passed. Important: `cargo fmt --all` must not be used because the path dependency can pull rustfmt into the read-only DigiTrade workspace. An accidental invocation was immediately reverted by timestamp-scoped restore after saving a backup patch under this repo's ignored `target/incident-backups/`; final DigiTrade diff for touched Rust files is empty and pre-existing non-Rust dirty files were not touched.

## Decisions

- The service does not mutate process environment variables. It merges config as process env > local `.env` > explicitly configured Alpaca env file. Blank local placeholders do not mask inherited credentials.
- Metrics use a small in-process Prometheus text registry to avoid an exporter dependency; this is sufficient for the single-process demo target.
- `digitrade-proto` remains transport-independent and serde-only so ScanningServer, desktop, and wasm consumers can depend on it safely.
