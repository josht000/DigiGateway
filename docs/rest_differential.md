# Alpaca REST differential validation

DigiGateway bars are intentionally trade-built. Alpaca crypto REST `bars` are not pure trade aggregations: fixture evidence shows minutes with `n=0,v=0` but non-zero OHLC, and trade-bearing minutes whose high/low include quote-influenced prices while `v`, `n`, and `vw` remain trade-derived. Exact OHLC equality is therefore not a valid vendor invariant.

## Fixture coverage

Committed fixtures live in `fixtures/alpaca/` and contain no credentials:

- `crypto_bars_btc_1m.json`
- `crypto_trades_btc.json`

`backfill::tests::committed_alpaca_crypto_fixtures_parse_and_trade_volumes_align` verifies parser shape, minute alignment, ordering, independent aggregation, and volume consistency. Most fixture minutes match exactly; every overlapping minute must be within 2% relative volume. The small tolerance accounts for occasional vendor consolidation/revision differences between endpoints, observed as a missing micro-trade contribution of about 0.000102 BTC in one minute.

## Independent validator

Run:

```text
cargo run --example validate-bars -- recordings/sample-crypto.jsonl.zst BTC/USD
```

The example independently aggregates raw recorded trades by minute (it does not reuse `BarBuilder`) and fetches raw Alpaca REST bars, including `vw`, for the same window. It validates only trade-bearing minutes present in the recording. Empty minutes are legitimately sparse in overnight crypto and are ignored.

Tolerance rules:

- volume: relative difference must be <= 2%
- VWAP: relative difference must be <= 0.05% when Alpaca provides `vw`
- OHLC: every trade-built open/high/low/close must lie inside the vendor high/low envelope padded by 0.2%; exact equality is not required because vendor OHLC is quote-influenced
- missing vendor bars for trade-bearing recording minutes: failure

The validator prints a JSON report and exits non-zero on failure.
