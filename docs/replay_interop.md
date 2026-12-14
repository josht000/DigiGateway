# Replay recording interoperability

DigiGateway and ScanningServer intentionally use different canonical recording
representations:

- **DigiGateway `.jsonl.zst`** stores normalized raw upstream events (`trade`,
  `quote`, `depth`, `status`, and logical `clock`) before hub fan-out. It is the
  authoritative input for recreating gateway behavior, including bar formation.
- **ScanningServer `.jsonl` / `.jsonl.gz` replay_format_v1** stores one envelope
  per emitted NATS message: `version`, `recorded_at`, `subject`, and the exact
  wire-v1 payload.

These formats are compatible by transformation, not byte identity. Use:

```text
cargo run --example convert-recording -- recordings/sample-crypto.jsonl.zst target/scanning-replay.jsonl.gz [30s,1m]
```

The optional timeframe list defaults to `30s,1m`, matching the gateway's seeded
bar topics. The output is plain JSONL unless the output extension is `.gz`, in
which case gzip is used as recommended by ScanningServer.

## Mapping

| DigiGateway source | ScanningServer output |
|---|---|
| `trade` | `md.trade.{NORMALIZED_SYMBOL}` with exact wire-v1 trade payload |
| `quote` | `md.quote.{NORMALIZED_SYMBOL}` with exact wire-v1 quote payload |
| `status` | `md.status` with exact wire-v1 status payload and empty `symbol` |
| `clock` | no direct output; advances converter bar builders so close events are synthesized |
| `depth` | omitted because wire-v1 has no `md.depth` firehose subject |
| upstream trades | also regenerate `md.bar.{NORMALIZED_SYMBOL}.{tf}` forming/closed messages using the same `BarBuilder` implementation as the gateway |

Additional rules:

- Symbols are normalized exactly as wire-v1 requires: uppercase and `/` becomes `-`.
- Source recordings do not contain the gateway's original NATS per-subject sequences,
  so conversion allocates fresh monotonically increasing sequences per subject beginning at 1.
  This is valid replay input but is not a byte-for-byte reproduction of the original firehose.
- `recorded_at` is the source event `ts_recv`. Clock-derived bar-close outputs use the recorded logical clock timestamp.
- `ts_exchange` is preserved for raw ticks. Synthesized bar messages use the triggering trade timestamp, or the clock timestamp for clock-driven closes.
- Empty-minute crypto bars are not fabricated, matching gateway behavior.
- The converter validates version/common fields/nondecreasing `recorded_at`/per-subject sequence continuity before writing.

## Compatibility evidence

`target/interop-sample.jsonl.gz` generated from the committed 40-second crypto
sample contained 121 replay lines. ScanningServer consumed it with:

```text
SCAND_METRICS_BIND=127.0.0.1:18082 digitrade-scand \
  --replay C:/data/trading/servers/DigiGateway/target/interop-sample.jsonl.gz \
  --replay-speed 0 --replay-max-events 20 --exit-after-replay
```

It exited 0, reported `replay input finished count=20`, and counted 19 quotes
plus 1 status. The metrics bind warning in that run was caused by an already
occupied test port and did not affect replay parsing; use a different alternate
port when running your own validation. Do not use canonical integration ports
8080/8081/8082 while coordinator end-to-end tests may be active.
