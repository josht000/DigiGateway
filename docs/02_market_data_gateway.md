# 02 Market-Data Gateway (`DigiTrade-gateway`)

Language: Rust (tokio, axum, tokio-tungstenite). Bus: NATS. Mode: single-user demo.
Sibling docs: 01 Control Plane, 03 Scan and Alert Engine, 04 Agent Service.

## 1. Purpose

The gateway is the only process that talks to market-data vendors. It fans
real-time bars, ticks, quotes, and depth out to the desktop app and the
browser build, and it feeds the scan engine over the internal bus. One
upstream connection per feed, regardless of how many charts are open.

It evolves the existing loopback-only `DigiTrade-gateway`, which already
keeps Alpaca credentials server-side for the wasm build.

## 2. Scope

In scope:
- Alpaca stock and crypto streams (trades, quotes, bars) and REST history.
- IBKR Level 2 depth via IB Gateway for Level 5D and L2 windows.
- Server-side 30s and 1m bar construction, higher timeframes derived from 1m.
- Snapshot-plus-delta protocol with sequence numbers and resume.
- Record and replay of live sessions for repeatable demos.
- Internal firehose to NATS for service 03.

Out of scope: orders and account data, alert logic, user settings.

## 3. Demo-mode assumptions

- Personal broker data only. Alpaca (IEX feed acceptable) for bars and ticks.
- IBKR for depth. Note: IBKR's API provides market-by-price (MBP) depth, not
  true market-by-order. Level 5D runs in MBP mode on live data. True MBO
  (individual order IDs) would need a different vendor; see GW-10.
- Redistribution licensing is a non-issue while the only viewer is the founder.
  It must be revisited before any outside user connects.
- IB Gateway needs a logged-in session on the host; plan for daily re-login.

## 4. Architecture

```
Alpaca WS/REST --\                         /--> desktop (WS)
IBKR IB Gateway --+--> upstream manager -->+--> browser (WS)
Recorded file ----/     |  bar builder     \--> NATS md.* --> 03
                        |  topic hub
                        +--> ring buffers (snapshots, resume)
```

- Upstream manager: one connection per feed, refcounted symbol subscriptions,
  exponential backoff with jitter, re-subscribe after reconnect.
- Topic hub: tokio broadcast channel per topic; clients hold cursors.
- Bar builder: aggregates trades into 30s and 1m bars, finalizes on boundary,
  emits `forming` and `closed` events. Late trades within a grace window amend.

## 5. Client protocol v1

- WebSocket at `/v1/stream`. JSON envelope first, binary encoding later.
- Messages: `hello`, `sub`, `unsub`, `snapshot`, `delta`, `status`, `ping`, `error`.
- Topics: `bars.{sym}.{tf}`, `trades.{sym}`, `quotes.{sym}`, `depth.{sym}`.
- Every message carries `topic`, `seq`, `ts_exchange`, `ts_recv`.
- Subscribe returns a snapshot (recent bars or top of book) then deltas.
- Reconnect with `resume_from=seq`; if outside the buffer, server resends a snapshot.
- Auth: bearer token in the first message; origin allowlist as today.
- Types live in a shared crate `digitrade-proto` used by gateway, desktop, wasm.

## 6. Performance targets (demo)

- 12 charts at 30s/1m across mixed symbols with p99 tick-to-client under 150 ms.
- Depth topics at up to 20 updates per second per symbol, coalesced for slow clients.
- Memory bounded: fixed ring buffers per topic; no unbounded queues.
- Single process on 2 vCPUs handles the demo workload with headroom.

## 7. Backpressure and failure handling

- Per-client bounded queue. On overflow, coalesce (latest bar or book wins)
  and send a `status: degraded` message; never block other clients.
- Stale-feed watchdog: no upstream message within N seconds during market
  hours raises `status: stale` to clients and a metric for service 03.
- Vendor errors (auth, rate limit, connection limit) are surfaced, never
  masked with fixture data, matching current behavior.
- Crash safety: stateless except buffers; restart rebuilds from REST history.

## 8. Record and replay

- Recorder writes normalized events (with original timestamps and seq) to
  compressed files, one per session.
- Replayer serves a file as if it were a live feed, with speed control.
- Use for investor videos, deterministic demos outside market hours, and
  regression tests for 03. This is the most valuable demo-mode feature here.

## 9. Security

- Binds to loopback by default; public exposure only behind a TLS reverse proxy.
- Vendor keys only in server environment; never sent to clients.
- Per-connection subscription cap (default 200 symbols) and message size limit.

## 10. Testing

- Unit: bar builder boundaries, DST and session edges, late-trade amendment.
- Property tests: seq monotonic per topic; resume never skips or duplicates.
- Integration: fake upstream server; reconnect, auth failure, rate limit.
- Soak: 12-chart client for 8 hours, flat memory, zero seq gaps.
- Replay: recorded day produces identical bars on every run.

## 11. Observability

- Metrics: upstream state, messages per second, client count, queue depth,
  drops, tick-to-client latency histogram, watchdog state.
- Logs: structured, one line per connect, subscribe, degrade, reconnect.

## 12. Open questions

- JSON or MessagePack for v1 depth traffic? Measure first.
- Run IB Gateway in a container (IBC) or on the desktop host?
- Where do extended-hours and 24-hour crypto session rules live (here or client)?

## 13. Phased integration plan

| Slot | ID | Owner | Depends on | Scope | Exit gate | Status |
|---|---|---|---|---|---|---|
| P0 | GW-01 | Agent | none | Harden existing gateway: config, structured logs, health, token auth, keep origin allowlist | Existing wasm flow still works; `/healthz` and metrics live | Not started |
| P0 | GW-02 | Agent | GW-01 | `digitrade-proto` crate and protocol v1 envelope, seq, ping | Desktop and wasm compile against shared types | Not started |
| P1 | GW-03 | Agent | GW-02 | Upstream manager with refcounted subs, single Alpaca stock and crypto connections, backoff | 12 charts open produce exactly 1 upstream socket per feed | Not started |
| P1 | GW-04 | Agent | GW-03 | Server-side 30s/1m bar builder, REST backfill then live handoff | Server bars match Alpaca REST bars in a recorded-day comparison | Not started |
| P1 | GW-05 | Agent | GW-04 | Snapshot plus delta, resume, bounded queues, coalescing | 8-hour 12-chart soak with no gaps and flat memory | Not started |
| P2 | GW-06 | Agent | GW-03 | NATS publisher for `md.>` firehose | Service 03 receives ticks and bars from the bus | Not started |
| P2 | GW-07 | Agent | GW-05 | Stale-feed watchdog, `status` messages, client banner | Killing upstream shows stale banner within 10 s | Not started |
| P2 | GW-08 | Founder + Agent | GW-02 | IBKR adapter (IB Gateway, depth MBP), `depth.{sym}` topic, Level 5D live-MBP source | Level 5D renders live depth for one symbol for 1 hour | Not started |
| P2 | GW-09 | Agent | GW-05 | Recorder and replayer with speed control | Replaying a recorded day reproduces identical bars | Not started |
| P3 | GW-10 | Founder | GW-08 | Spike: true MBO vendor options and cost (for example Databento) | One-page recommendation; no build commitment | Not started |
| P3 | GW-11 | Founder | GW-07 | VPS deploy, TLS reverse proxy, exact-origin config | Browser demo works over HTTPS from a second machine | Not started |
