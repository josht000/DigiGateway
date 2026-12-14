# DigiGateway status

Updated continuously by the implementing agent. Times are local host times.

## Milestones

| ID | State | Notes |
|---|---|---|
| GW-01 | Done | Workspace, redacted config loader, exact-origin validation, generated/constant-time-compared bearer token, structured tracing, loopback-only default bind, `/healthz`, `/metrics`, and authenticated protocol-v1 websocket surface are implemented. |
| GW-02 | Done | `crates/digitrade-proto` is serde-only at runtime. Protocol v1 client/server messages, topics, envelopes, and exact NATS firehose types are implemented with serialization tests. Contract examples are copied to `_infra/contracts/protocol_v1_examples.json`. |
| GW-03 | Done | Alpaca stock/crypto upstream manager implemented: one websocket per feed, auth/error classification, bounded reconnect backoff, incremental refcounted subscriptions, ping, logical-clock ticks even during outages, and bounded event forwarding. Live Alpaca crypto authentication and quote/trade traffic verified. |
| GW-04 | Implemented/live-verified | Bar builder supports clock-driven close, forming/closed statuses, grace amendments, sparse gaps, UTC epoch alignment, 30s trade aggregation, and 1m REST bars. REST pagination and half-open backfill range implemented; live crypto snapshots verified. Additional adversarial/property integration coverage remains in hardening. |
| GW-05 | Implemented/live-verified | `/v1/stream` implements hello auth, caps, exact protocol JSON, snapshots then monotonic deltas, ring resume, lag resnapshot, per-client bounded queues, quote/forming-bar/depth coalescing, overflow degraded status, transport ping, and disconnect refcount cleanup. Node verification client passed live crypto snapshot/delta/resume. |
| GW-06 | Done | NATS core publisher implements exact `md.*` subjects/payloads, per-subject sequence allocation after queue acceptance, bounded queue, reconnect retry, and metrics. Live `md.quote.BTC-USD` messages verified with the local NATS CLI. |
| GW-07 | Implemented | Watchdog updates feed health and emits `stale`/`recovered`; upstream connected/degraded/disconnected statuses propagate to clients and `md.status`. Chaos/network-partition verification remains in hardening. |
| GW-08 | Blocked(external) | IBKR requires founder session. |
| GW-09 | Implemented | `.jsonl.zst` recording writer, versioned decoder, timestamp-preserving replayer, `--speed`, `--replay-loop`, and `/v1/replay/control` implemented. Committed `recordings/sample-crypto.jsonl.zst` is a gracefully finalized live crypto capture; decoder/replayer integration tests and live replay verification pass. |
| GW-10 | Blocked(external) | Founder research task. |
| GW-11 | Blocked(external) | Founder/VPS deployment task. |

## Cross-service artifacts

- `crates/digitrade-proto` is available for path dependency now.
- `contracts/protocol_v1_examples.json` in this repo is byte-identical to `C:/data/trading/servers/_infra/contracts/protocol_v1_examples.json`.
- NATS firehose subjects and payload shapes are implemented as `digitrade_proto::FirehoseMessage`; serialization tests pin the examples in `wire_v1.md`.
- `examples/verify-client.mjs` is a local dependency-free Node protocol verification client.
- `examples/inspect-recording.rs` summarizes a `.jsonl.zst` recording. `recordings/sample-crypto.jsonl.zst` is a committed 40-second public crypto sample.
- `docs/replay_interop.md` documents the additive ScanningServer replay-format mapping. `examples/convert-recording.rs` converts gateway `.jsonl.zst` raw-upstream recordings into ScanningServer `.jsonl` / `.jsonl.gz` replay_format_v1 without changing either canonical format.

## ScanningServer replay interop status

Interop is **compatible by transformation**. The gateway recording is raw upstream events plus logical clocks; ScanningServer replay input is NATS subject plus exact wire-v1 payload. The converter maps trades/quotes/status one-to-one, uses clock events only to regenerate bar close/formation events through the same `BarBuilder`, omits depth because wire-v1 has no depth subject, and allocates fresh monotonic per-subject sequence numbers because source recordings do not retain the original NATS publisher sequences. It validates replay_format_v1 version/common fields, nondecreasing `recorded_at`, and per-subject sequence continuity before writing.

Evidence: converting the committed sample produced 121 valid output lines from 441 raw events (322 clock events consumed internally, zero malformed). ScanningServer consumed a gzip conversion with `--replay-speed 0 --replay-max-events 20 --exit-after-replay` and exited 0, reporting `replay input finished count=20`, 19 quotes, and 1 status. The ScanningServer test used alternate metrics port configuration and did not intentionally use canonical integration port 8082.

## Verification evidence

- 2026-12-13 scaffold: `cargo test --workspace` passed after aligning `serde_json` below 1.0.147 for compatibility with the read-only DigiTrade workspace.
- 2026-12-13 scaffold smoke: `/healthz` (`status:"ok"`, protocol 1) and `/metrics` served on `127.0.0.1:8081`.
- 2026-12-14 validation: package-scoped `cargo fmt -p digitrade-gateway -p digitrade-proto -- --check` passed; `cargo clippy --workspace --all-targets -- -D warnings` passed; `cargo test --workspace` passed (37 gateway + 5 proto tests).
- 2026-12-14 live crypto smoke: local `.env` pointed only at `C:/data/trading/digitrade/.env` (no copied secrets). Gateway authenticated to Alpaca crypto, REST-backfilled BTC/USD and ETH/USD 30s/1m snapshots, published NATS, and recorded a session.
- 2026-12-14 NATS verification: `_infra/nats/nats.exe sub md.quote.BTC-USD --count=2` received exact JSON quote payloads with normalized `BTC-USD`, monotonic seq 128 then 129, `ts_exchange`, and `ts_recv`.
- 2026-12-14 client verification: `node examples/verify-client.mjs ...` exited 0. First connection received server hello plus snapshots for `bars.BTC/USD.1m`, `quotes.BTC/USD`, and `trades.BTC/USD`; live deltas followed. Reconnect using per-topic `resume_from` received strictly following quote sequence numbers with no protocol errors.
- 2026-12-14 live metrics evidence included `digigateway_upstream_auth_total{feed="alpaca-crypto"} 1`, `digigateway_nats_connect_total 1`, nonzero quote/bar publish counters, nonzero backfill bar counters, and `digigateway_tick_to_client_ms_count 19`.

### 2026-12-14 hardening evidence

- ScanningServer interop was committed in `71a2883`; conversion of the committed sample yields 121 valid replay_format_v1 lines from 441 raw events, and ScanningServer consumed gzip replay successfully.
- Protocol soak/load harnesses are committed in `d95f06e`. Replay load results on loopback: 50/50, 200/200, 500/500, and 1000/1000 clients connected with zero connect failures, zero duplicate deltas, zero sequence gaps, zero queue drops, and zero coalesced overflow. At 1000 clients the replay instance delivered 317426 messages in about 20 measurement seconds plus rampdown at roughly 0.80 process-CPU-seconds per elapsed second; every client received data.
- Live multi-symbol soak is running against the alternate-port instance on 127.0.0.1:18081. Partial evidence at 1248 s: 153 messages, 114 deltas, zero sequence gaps/missing sequences/duplicates, max observed positive latency 1 ms, and RSS approximately 35.5 MB. This is partial, not the completed 2 h result.
- Automated fake-upstream chaos passed using `examples/fake-alpaca.rs` and `examples/chaos-upstream.mjs`: disconnected reached the client in 2 ms, stale in 9069 ms (<10 s SLA), and recovered in 1015 ms after upstream restart, with post-recovery deltas. This exposed and fixed two real bugs: disconnected desired feeds previously never escalated to stale, and transport reconnection previously erased stale state before market-data recovery.
- Automated NATS process restart chaos passed using `examples/chaos-nats.sh`: 5 quotes before restart and 5 after restart, publisher reconnecting through async-nats without gateway restart; publish total reached 267. `natsConnectTotal` counts process-level initial connections, not async-nats internal reconnects.
- Committed Alpaca fixtures and `docs/rest_differential.md` document vendor crypto semantics. `examples/validate-bars.rs` passed on the committed sample: 1 trade-bearing minute compared, zero missing vendor bars, zero volume/VWAP/envelope violations. Alpaca crypto REST OHLC is quote-influenced, so exact trade-OHLC equality is intentionally not required.
- Client queue-depth gauges are reset to zero after disconnect cleanup.

### 2026-12-14 coordinator soak and recording evidence (in progress)

- The coordinator-owned gateway is PID 31088 on 127.0.0.1:8081. It is not owned by this harness and must not be restarted by DigiGateway hardening work.
- A 20 s client-only smoke against 8081 passed before the long run: 24 protocol subscriptions (12 chart-equivalent bar topics + 6 trades + 6 supplemental quotes), 205 messages, 180 deltas, zero malformed frames, zero duplicates, zero sequence gaps, and zero snapshot inconsistencies. Evidence: `soak_artifacts/soak-8081-smoke.jsonl`.
- The main 9000 s durable soak is writing `soak_artifacts/soak-8081-main.jsonl` with fsynced progress every 30 s and full checkpoints every 300 s. At the 901 s checkpoint: 1865 messages, 1719 deltas, one intentional reconnect/resume, zero errors, zero malformed frames, zero duplicates, zero sequence gaps/missing sequences, max positive latency 18 ms, and coordinator RSS growth about 680 KB from the first sample. This is partial evidence, not final 2 h evidence.
- The long soak exposed pre-existing Alpaca single-stream instability. Three orphaned non-integration gateway test processes from old worktrees (PIDs 26724, 20108, 16904) were found listening on noncanonical ports and were stopped after documenting them in `soak_artifacts/orphaned-gateway-process-cleanup.txt`; no files were deleted. Alpaca 406 connection-limit churn still recurs in a roughly 90 s penalty window after unclean websocket loss, so the soak is also measuring stale/recovered behavior. Client-visible protocol sequence integrity has remained clean through those upstream transitions.
- The coordinator gateway itself was already recording because the local config enables `DIGITRADE_GATEWAY_RECORD=1`. Its active capture is `recordings/session-20261214T072000Z-31088.jsonl.zst`; do not modify it while PID 31088 is running.
- A second recording gateway was briefly started on alternate port 18081 as requested, with six-symbol seeds and a blackhole NATS URL to avoid duplicate firehose publication. Alpaca rejected it with `connection limit exceeded` because the coordinator already owns the single crypto stream. It was stopped to protect the integration; its small incomplete original capture is preserved at `recordings/overnight-session/session-20261214T083951Z-38272.jsonl.zst` and must not be deleted.
- `examples/snapshot-recording.rs` now safely snapshots an active/incomplete recording into a footer-finalized artifact without modifying the original. Verification on a live copy decoded 61,029 complete input events despite the expected incomplete zstd tail, wrote a bounded 300 s artifact with 3,391 events, and strictly re-decoded it successfully.
- The 300 s snapshot was converted to ScanningServer replay format: 3,391 input events became 997 valid lines (2,402 clock events consumed internally, zero malformed). ScanningServer consumed the gzip replay with `--replay-max-events 50 --exit-after-replay` and exited 0, reporting 49 quotes and 1 status. A nonfatal metrics bind conflict occurred because test port 18082 was occupied by another Python process; replay ingestion itself passed.
- README quickstart examples for inspecting, snapshotting, and converting the committed sample were executed successfully as written. The live verification client also exited 0 against coordinator 8081 while upstream was in a degraded/stale window.
- The committed overnight checkpoint `recordings/overnight-crypto-20261214.jsonl.zst` strictly decodes 80,737 events spanning 7,143,506 ms: 56,676 clocks, 23,843 quotes, 81 trades, and 137 statuses across BTC/USD, ETH/USD, SOL/USD, DOGE/USD, LTC/USD, and BCH/USD. Replay verification on alternate port 18083 exited 0 with 130 initial deltas plus 35 post-resume deltas and no client errors; NATS was blackholed for that test to avoid duplicate firehose publication.

## Decisions

- The service does not mutate process environment variables. It merges config as process env > local `.env` > explicitly configured Alpaca env file. Blank local placeholders do not mask inherited credentials.
- Metrics use a small in-process Prometheus text registry to avoid an exporter dependency; this is sufficient for the single-process demo target.
- `digitrade-proto` remains transport-independent and serde-only so ScanningServer, desktop, and wasm consumers can depend on it safely.
- The hub is a single actor owning topic state. This trades a small amount of parallelism for deterministic resume/backfill ordering, simple refcounting, and no lock-heavy hot paths. Broadcast fan-out and client writes occur outside the actor.
- Backfilled bar ranges are half-open `[start,end)` even when vendor REST endpoints treat end boundaries inclusively.
- Logical clock ticks are emitted independently of websocket connection state so forming bars close during upstream outages; clocks are explicitly not market activity for stale detection.
- Recording uses zstd-compressed JSON Lines (`.jsonl.zst`) rather than introducing a second binary format before protocol v1 has settled.

## Known limitations / hardening backlog

- Equity depth returns an explicit unsupported-topic error until GW-08/IBKR.
- NATS publish retry preserves process-local ordering on write failure, but core NATS publish is not JetStream acknowledgement; consumers must treat `md.*` as a firehose and use websocket snapshots for recovery.
- Replay mode disables REST backfill, so snapshots initially contain only data observed since replay start. Recorded forming/closed bars are reconstructed from recorded raw ticks.
- The long 2+ hour live soak is still running; partial evidence is below. Full chaos coverage is automated for fake-upstream dropout and NATS process restart, but broader MITM/network-partition scenarios remain. Independent REST validation is implemented with documented Alpaca crypto OHLC semantics; additional dense-market validation would improve coverage.
- Client queue-depth gauges are reset to zero after disconnect cleanup.
- Do not use broad `cargo fmt --all`; use the package-scoped command above because of the external read-only DigiTrade path dependency.

### Post-milestone hardening evidence

- Graceful recorder shutdown now writes the zstd frame footer. `--run-seconds` provides deterministic capture harnesses; a 40 s live capture finalized cleanly and was copied to the committed public sample `recordings/sample-crypto.jsonl.zst`.
- `cargo run --example inspect-recording -- recordings/sample-crypto.jsonl.zst` decoded 441 events over 40009 ms: 322 clocks, 117 quotes, 1 trade, and 1 status for BTC/USD and ETH/USD.
- Replay smoke at speed 10 with `--replay-loop` exited protocol verification successfully: 84 first-connection deltas, monotonic resume from quote seq 176 to 177+, reconstructed forming bars, and nonzero NATS quote/trade/bar publish counters.
- After the half-open backfill fix, live websocket verification showed `bars.BTC/USD.1m` snapshot `bars: 60` with `forming: true`, matching the configured 60-minute lookback plus live forming edge.
- Integration tests added: in-process websocket hello/snapshot/delta/auth/disconnect cleanup (2 tests) and committed-sample recording/replay ordering (2 tests).
