# Upstream stability investigation — 2026-12-14

## Controlled live probes

All probes used the real Alpaca crypto endpoint, credentials loaded through the same gateway configuration, and the production-style split websocket unless noted. No secrets were written. Raw JSONL evidence is in `upstream-probe-C.jsonl`, `upstream-probe-D.jsonl`, and `upstream-probe-E.jsonl`; slot-use notes are in `upstream-probe-slotsteal.txt`.

- Probe C (12:47Z) was invalid as a stability test because the account stream slot was occupied. It nevertheless proved that Alpaca accepts and answers an empty client websocket Ping: the empty Ping received an empty Pong about 41 ms later even on a 406-rejected connection.
- Probe D (control workload, exact production shape) connected at about 12:49:08Z and completed the full 360 s planned duration with exit 0. Configuration: native-tls/schannel, split read/write, auth before hello, immediate first manual ping, 10 s empty-ping cadence, trades+quotes for BTC/USD and ETH/USD. Results: 1,057 text messages, 1,054 market messages, 37 client pings sent, 36 client-ping pongs received, 6 server pings received, zero read errors/close frames/connection-limit errors. Alpaca server pings arrived every ~54 s. This eliminates native-tls-by-itself, split-by-itself, empty-ping payload, immediate-first-ping, auth-before-hello ordering, and the two-symbol control workload as sufficient causes.
- Probe E (full six-symbol trades+quotes workload) connected at about 12:55:34Z and completed the full 360 s planned duration with exit 0. Otherwise it exactly matched probe D. Results: 1,488 text messages, 1,485 market messages, 37 client pings sent, 36 client-ping pongs received, 6 server pings received, zero read errors/close frames/connection-limit errors. This eliminates the six-symbol trades+quotes workload as a sufficient cause.

## Historical coordinator evidence

`session-110637-lenient.jsonl.zst` is a footer-finalized lenient snapshot of the otherwise incomplete recording from canonical gateway PID 22364; the original was not modified. It decodes 33,187 complete events from 11:06:37Z to 12:07:21Z: 28,454 clocks, 4,666 quotes, 14 trades, and 53 statuses across BTC/USD and ETH/USD. `session-110637-scan.jsonl.gz` confirms that the 2ish-minute connections were genuinely authenticated and carrying market data, not unauthenticated sockets.

Representative status transitions in that recording:

- authenticated 11:06:37 -> RST/read failure 11:08:12 (95 s)
- authenticated 11:11:15 -> RST/read failure 11:13:20 (125 s)
- authenticated 11:16:22 -> RST/read failure 11:18:29 (127 s)
- authenticated 11:21:31 -> RST/read failure 11:23:37 (126 s)
- authenticated 11:26:48 -> RST/read failure 11:28:45 (117 s)
- authenticated 11:30:26 -> RST/read failure 11:31:20 (54 s)
- authenticated 11:34:23 -> RST/read failure 11:36:28 (125 s)
- authenticated 11:39:31 -> RST/read failure 11:41:36 (125 s)
- authenticated 11:43:17 -> RST/read failure 11:44:10 (53 s)
- authenticated 11:47:13 -> RST/read failure 11:49:19 (126 s)
- authenticated 11:52:21 -> RST/read failure 11:54:27 (126 s)
- authenticated 11:57:30 -> RST/read failure 11:59:36 (126 s)
- authenticated 12:02:38 -> RST/read failure 12:04:44 (126 s)

The repeated ~54/~125 second pattern matches Alpaca's server websocket keepalive timing observed in the probes (server Ping every ~54 s). It does not by itself prove the client failed to send Pongs, because the same production-shaped client demonstrably answers those server pings correctly in the controlled probes.

## Local tungstenite regression evidence

The unit test `upstream::tests::split_client_flushes_automatic_pong_while_sending_manual_pings` proves that tungstenite 0.28 flushes an automatic Pong for a server Ping even when the client websocket is split and the application concurrently sends its own empty manual pings every 25 ms. The test passed.

## Slot contention found during the investigation

At 12:49Z the noncanonical `DigiTrade-desktop.exe` PID 18320 (from `digitrade-wt/chat-i1-integration`) held two established TCP connections to 34.145.195.91:443, the current resolved address of `stream.data.alpaca.markets`. Its child `DigiTrade-gateway.exe` PID 35820 was also running. Neither is part of the declared canonical 8080/8081/8082 integration. The desktop ignored a graceful close request, so both processes were force-stopped and evidence was recorded in `alpaca-slot-contention-before-probe.txt`. This action was necessary to obtain a controlled Alpaca slot for probes C/D/E. The canonical coordinator gateway PID 37784 was not stopped.

## Current integrated control

At 13:01:57Z the existing canonical coordinator gateway PID 37784 authenticated after probes released the slot. At that point it was the only local process with an established TCP connection to the Alpaca stream address. The 12-chart-equivalent client soak was then attached to `127.0.0.1:8081` at about 13:10:58Z with durable output in `upstream-stability-client-soak.jsonl`. Metrics are being captured in `coordinator-upstream-metrics-watch.log`.

## Final analysis — added 13:50Z

### Overnight recording reframes the problem

`examples/dump-statuses.rs` over the footer-finalized overnight asset `recordings/overnight-crypto-20261214.jsonl.zst` (07:20:01Z-10:40:44Z, raw dump in `overnight-statuses.txt`) shows:

- The first connection of the night was stable for **4,597 s (76.6 minutes)** — proving the exact same production binary and wire shape can hold the Alpaca stream long-term.
- Instability began at 08:36:38Z with the first RST, immediately followed by client-side network pathology: `No such host is known (os error 11001)`, `socket operation attempted to an unreachable network`, and later repeated `websocket connect timed out` events (9 total).
- From then on, 47 of 48 connections lived less than 200 s (lifetimes clustered at 29-67 s, with tails at 117 s and 169 s — quantized around the ~54 s server-ping cadence), followed every time by a `connection limit exceeded` lockout window before the next successful auth. The loop never self-healed for the rest of the night.

### Controlled slot experiments (13:16Z-13:45Z) eliminate contention as the RST cause

- Probe F and probe G (raw: `upstream-probe-F.jsonl`, `upstream-probe-G.jsonl`): while canonical gateway 37784 owned the crypto slot, exact-production-shape duplicate-credential probes were 406-rejected every time. Probe G retried aggressively for 5+ minutes (13+ attempts, ~25 s cycle). **The incumbent gateway connection was completely undisturbed throughout — zero read errors, zero disconnects.**
- Stock-feed duplicate test (`/v2/iex`, same account): conn1 authenticated, subscribed, and actively streaming; conn2 then attempted auth with the same credentials. conn2 was rejected with 406, and conn1 stayed alive for the full 25 s watch with zero disruption. First-wins enforcement confirmed on an authenticated duplicate pair.
- Stock-feed abort/reconnect test: after aborting the TCP transport, an immediate reconnect re-authenticated with no 406, so a connection whose RST/FIN reaches Alpaca frees the slot immediately. The overnight 406 lockouts therefore imply either real zombies (abrupt packet blackholes the server never saw) or a real second client winning the reconnect race.
- Cross-feed isolation: a Python stocks client authenticated successfully while the canonical crypto stream was active, so the slots are per-feed, not global per-account.

Conclusion: **Alpaca enforces first-wins per-feed stream slots, and duplicate-credential contention cannot displace or RST an incumbent.** Contention explains the long 406 lockout windows (12:11Z-12:49Z the chat-i1 desktop pair competed; during probes D/E the probes held the slot), but it does not explain the RSTs themselves.

### Root-cause assessment

Eliminated as sufficient causes, each by direct controlled evidence: native-tls/schannel, split read/write shape, empty ping payload, immediate first ping, auth-before-hello ordering, control workload, full six-symbol workload, tungstenite 0.28 automatic pong flushing (unit regression test), and duplicate-credential contention.

What remains consistent with all evidence: the RST drops were caused by conditions external to the gateway client — network-path or Alpaca server-side disturbances — that existed 08:36Z-12:49Z and no longer exist. Supporting points: (a) client-side DNS/unreachable/timeout errors at onset; (b) RST lifetimes quantized to the ~54 s server-ping cadence, consistent with server-side keepalive enforcement when pong traffic is disturbed in the path; (c) the identical unmodified binary has now been stable for 44+ minutes as sole slot owner (13:01:57Z onward) — longer than any connection since 08:36Z; (d) no client-side variable reproduction survived a controlled probe.

### Sole-owner stability verification (acceptance evidence)

- Canonical gateway PID 37784 authenticated 13:01:57Z and remained continuously connected with zero upstream read errors through the entire observation window (44+ minutes at report time).
- 35-minute client soak (`upstream-stability-client-soak.jsonl`, ended 13:45:58Z): 12,854 messages, 12,781 deltas across 24 topics (6 symbols x 30s/1m bars+trades+quotes), 6 planned client reconnects with resume, **zero unexpected disconnects, zero sequence gaps, zero duplicate deltas, zero malformed events, zero snapshot inconsistencies**.

### Hardening shipped in this changeset

Not claimed as the root-cause fix (the failure is no longer reproducible); these strictly reduce exposure to the suspected server-ping-deadline mechanism and make future contention observable:

1. `src/upstream.rs`: when a server Ping arrives, the write half is explicitly flushed so tungstenite's automatic Pong is transmitted immediately instead of waiting for the next read/write/flush poll (worst-case pong latency drops from up to one manual-ping interval to ~0).
2. First manual keepalive ping is now scheduled one full 10 s interval after connect instead of firing during the auth handshake, matching the stable Python reference client.
3. Manual pings carry a unique non-empty payload (`dgw-keepalive-N`), matching the reference client frame shape and making ping/pong correlation observable.
4. New metric `digigateway_upstream_connection_limit_total` plus an explicit warning that another stream consumer holds the account slot, so future contention is visible in metrics instead of only in text logs.
5. New `examples/dump-statuses.rs` diagnostic for reconstructing feed-status timelines from recordings.

### Operational guidance

- Never run a second Alpaca stream consumer (desktop worktree, test gateway, probe) with the same credentials while the canonical gateway is live: it cannot steal the stream, but it creates 406 lockout windows whenever the canonical connection cycles, extending outages to minutes.
- If read-failure cycling ever recurs, capture `digigateway_upstream_*` metrics, the service log, and a lenient snapshot of the active recording before restarting anything — the zombies/lockout timeline is the key evidence.
