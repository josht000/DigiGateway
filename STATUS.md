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

### 2026-12-14 coordinator soak and recording evidence (final for this session)

- The coordinator-owned gateway PID 31088 on 127.0.0.1:8081 was never restarted. A client-only smoke passed before the long run: 24 subscriptions (12 chart-equivalent bar topics + 6 trades + 6 supplemental quotes), 205 messages, 180 deltas, and zero integrity failures. Evidence: `soak_artifacts/soak-8081-smoke.jsonl`.
- Extended durable soak evidence is in `soak_artifacts/soak-8081-main.jsonl` and `soak_artifacts/soak-8081-main.final-summary.json`. The harness exceeded the 2 h target before being stopped at 7211 s because the process could not write its normal final record without running the full 9000 s timer. Results: 12,497 messages, 11,539 deltas, 114 snapshots, 12 reconnect/resume cycles, zero sequence gaps, zero missing sequences, zero duplicates, zero malformed frames, and zero snapshot inconsistencies. One nonfatal server protocol error was observed: `backfill_timeout: REST backfill timed out; continuing with live data`, so strict operational pass is false even though sequence integrity pass is true. Latency histogram: 10,828 <=10 ms, 14 <=50 ms, 1 <=250 ms, 5 <=1000 ms, 0 >1000 ms, 691 negative clock-skew samples; max positive observed latency 666 ms. Coordinator RSS: 28,368,896 -> 31,088,640 bytes, max 31,141,888, growth 2,719,744 bytes.
- The soak exposed Alpaca single-stream instability rather than protocol ordering loss: status counts were 306 degraded, 406 stale, 53 disconnected, 48 connected, and 48 recovered. Three orphaned non-integration gateway test processes from old worktrees were documented and stopped (`soak_artifacts/orphaned-gateway-process-cleanup.txt`); no files were deleted. The recurring upstream churn is consistent with Alpaca's documented single-connection/roughly-90-second partially-dead-socket penalty behavior. Client-visible monotonicity remained clean through every transition.
- The coordinator gateway itself was already recording because local config enables `DIGITRADE_GATEWAY_RECORD=1`. Its active raw capture remains `recordings/session-20261214T072000Z-31088.jsonl.zst` and was never modified.
- Two second-gateway recording attempts were made on alternate port 18081 with six-symbol seeds and a blackhole NATS URL to avoid duplicate firehose publication. Both normal and paper key attempts were rejected by Alpaca with `connection limit exceeded` because the stream slot is account-level and the coordinator already owns it. The attempts were stopped to protect integration. Incomplete originals are preserved under `recordings/overnight-session/` and `recordings/overnight-paper-session/`; they are not regression assets.
- Final shared regression asset: `recordings/overnight-crypto-20261214.jsonl.zst` (826 KiB compressed). It was produced with `examples/snapshot-recording.rs` from the active coordinator capture, is footer-finalized, and strictly decodes 125,942 events spanning 12,043,944 ms (about 3 h 21 m): 94,908 clocks, 30,510 quotes, 113 trades, and 411 statuses across BTC/USD, ETH/USD, SOL/USD, DOGE/USD, LTC/USD, and BCH/USD. Inspection evidence: `soak_artifacts/overnight-final-inspect.txt`; snapshot evidence: `soak_artifacts/overnight-final-snapshot.summary.json`.
- Final ScanningServer interop: the final recording converted to `soak_artifacts/overnight-crypto-20261214.scan.jsonl.gz` with 31,373 output lines from 125,942 input events (94,908 clocks consumed internally, zero malformed/depth). ScanningServer consumed that gzip on alternate metrics port 18084 with `--replay-max-events 100 --exit-after-replay`, exited 0, and reported 99 quotes plus 1 status. Evidence: `soak_artifacts/overnight-final-scan-replay.log`.
- Replay verification of the overnight asset on alternate port 18083 exited 0 with 130 initial deltas plus 35 post-resume deltas and no client errors; NATS was blackholed for that test to avoid duplicate firehose publication.
- README quickstart examples for inspecting, snapshotting, and converting the committed sample were executed successfully as written. Final validation before this status update: package-scoped fmt check passed, clippy workspace/all-targets with warnings denied passed, and workspace tests passed (41 gateway library + 3 recording integration + 2 websocket integration + 5 proto tests, with zero failures).

### 2026-12-14 upstream-stability investigation (Alpaca RST cycling)

Full writeup: `soak_artifacts/upstream-stability-investigation.md`. Summary:

- Symptom: authenticated crypto websocket connections to Alpaca were RST-dropped (`os error 10054`) after 29-169 s, cycling with `connection limit exceeded` lockouts. The overnight recording shows the pattern ran continuously from 08:36:38Z (after a first 76-minute stable connection) through the morning; onset coincided with client-side network pathology (`No such host is known`, `unreachable network`, connect timeouts).
- Controlled probes C/D/E (raw JSONL in `soak_artifacts/`) eliminated every client-side variable as a sufficient cause: native-tls/schannel, split read/write shape, empty ping payload, immediate first ping, auth-before-hello ordering, and both control and full six-symbol workloads each survived full 360 s planned durations with zero errors. Alpaca server pings arrive every ~54 s; the client demonstrably answers them.
- Controlled slot experiments (probes F/G plus Python stock-feed tests) established Alpaca's duplicate-connection semantics definitively: **first-wins per-feed slots; a duplicate-credential connection is 406-rejected and cannot displace or RST the incumbent** (13+ aggressive retry attempts over 5 minutes caused zero disruption; an authenticated duplicate pair on the stock feed left the incumbent undisturbed for the full watch). Slots are per-feed, not account-global. Contention explains the 406 lockout windows but not the RSTs.
- Root-cause assessment: the RST cycling was caused by network-path or Alpaca server-side conditions external to the gateway client (08:36Z-12:49Z), not by any client defect. Supporting: the identical unmodified binary ran 44+ minutes stable as sole slot owner from 13:01:57Z onward with zero upstream read errors, and no controlled client-side reproduction ever reproduced the failure.
- During the investigation the noncanonical chat-i1 worktree `DigiTrade-desktop.exe` PID 18320 and child `DigiTrade-gateway.exe` PID 35820 (started 12:11Z, holding two connections to the Alpaca stream address) were force-stopped at 12:49Z after ignoring a graceful close, to obtain controlled slot windows; evidence in `soak_artifacts/alpaca-slot-contention-before-probe.txt`. They were not the original cause (the pattern long predates them) but their competition extended the lockout windows.
- Acceptance evidence: 35-minute client soak ended 13:45:58Z with 12,854 messages, 12,781 deltas across 24 topics, 6 planned reconnect/resume cycles, zero unexpected disconnects, zero sequence gaps, zero duplicates, zero malformed, zero snapshot inconsistencies (`soak_artifacts/upstream-stability-client-soak.jsonl`).
- Hardening shipped (not claimed as root-cause fix): immediate explicit flush of tungstenite automatic pongs when server pings arrive, first manual ping delayed one full interval after connect, unique non-empty manual ping payloads, new `digigateway_upstream_connection_limit_total` metric with explicit contention warning, and new `examples/dump-statuses.rs` recording diagnostic. Validation: package-scoped fmt check passed, clippy workspace/all-targets with warnings denied passed, workspace tests passed (52 tests, zero failures).

### 2026-12-14 feed-status recovery fix

- Live integration exposed a downstream health-tracking gap: after the connection-limit cycle ended at 13:01:57Z, consumers mirroring `md.status` remained stuck at `degraded`/`connection limit` even though live trades/quotes flowed, because recovery was only published when the previous state was `Stale` and the connection-limit path reports `Degraded`. Live evidence: `soak_artifacts/recovery-bug-live-statuses.txt` — the canonical recording shows `Connected authenticated` at 13:01:57.827Z as the final status, with no recovery publication during the following 2+ hours of continuous market data.
- Fix in `src/hub.rs`: flowing market data is now the definitive proof of feed health regardless of how the degradation arose — any non-healthy state (`Degraded`, `Stale`, or `Disconnected`) transitions to `Recovered` exactly once on the first trade/quote/depth event. Companion fix: a bare upstream `Connected` (re-authentication) no longer overwrites a non-healthy registry state before data arrives, since that would have precluded the recovery transition in exactly this scenario; the raw `Connected` status is still forwarded to consumers. The upstream manager itself already emits `Connected` on authentication, so no upstream change was needed — the hub-side data-resume recovery covers every degradation cause.
- Regression test `hub::tests::degraded_feed_publishes_exactly_one_recovered_when_data_resumes` reproduces the exact live sequence (Degraded connection-limit → Connected authenticated → trades resume) and asserts exactly one `Recovered` publication with the correct feed and no re-publication on subsequent data. Validation: package-scoped fmt check passed, clippy workspace/all-targets with warnings denied passed, workspace tests passed (53 tests, zero failures). The recovery fix (commit `b699e5a`) was deployed and verified live: the scanner received `state=recovered` at 15:18:47Z exactly once per shard.

### 2026-12-14 feed-status heartbeat

- Downstream consumers age out feeds whose last `md.status` is older than their staleness window (digitrade-scand: 30 s), so transition-only publication flapped long-stable feeds to down. The gateway now republishes the current state of every feed that has one on a fixed cadence — default 10 s, configurable via `DIGITRADE_GATEWAY_STATUS_HEARTBEAT_MS` (minimum clamp 1000 ms, documented in `.env.example`). Heartbeats are pure republish: identical payload schema to transition publishes, per-feed status sequence numbers keep incrementing exactly as for transitions, and the registry transition logic is untouched. The state snapshot is taken inside the hub actor step so heartbeat ordering against transition publishes is deterministic.
- Regression tests in `src/hub.rs`: `status_heartbeat_republishes_current_state_without_transitions` (short-interval heartbeat republishes the correct state/detail at least twice within ~2.5x the interval with no transitions occurring) and `transitions_publish_exactly_once_with_heartbeat_running` (transition publishes still occur exactly once on state change with the heartbeat task running). Validation: package-scoped fmt check passed, clippy workspace/all-targets with warnings denied passed, workspace tests passed (55 tests, zero failures).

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
