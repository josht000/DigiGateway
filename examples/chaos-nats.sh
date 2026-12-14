#!/usr/bin/env bash
# Automated NATS restart chaos smoke for the firehose publisher.
# Uses alternate gateway port 18085 and restores local infra before exit.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
INFRA="/c/data/trading/servers/_infra"
NATS_CLI="$INFRA/nats/nats.exe"
OUT="${1:-$ROOT/artifacts/chaos-nats}"
mkdir -p "$OUT"
cd "$ROOT"
export DIGITRADE_GATEWAY_BIND=127.0.0.1:18085

"$ROOT/target-chaos/debug/digitrade-gateway.exe" --replay recordings/sample-crypto.jsonl.zst --speed 10 --replay-loop --run-seconds 45 \
  >"$OUT/gateway.log" 2>&1 &
GATEWAY_PID=$!
cleanup() {
  kill "$GATEWAY_PID" 2>/dev/null || true
  bash "$INFRA/start-infra.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT
sleep 2

"$NATS_CLI" sub md.quote.BTC-USD --count 5 --raw >"$OUT/before.txt" 2>"$OUT/before.err" || true
BEFORE=$(grep -c '"type":"quote"' "$OUT/before.txt" 2>/dev/null || echo 0)
NATS_PID=$(netstat -ano 2>/dev/null | grep LISTENING | grep ':4222 ' | head -1 | awk '{print $NF}')
if [ -z "$NATS_PID" ]; then echo '{"pass":false,"error":"nats pid not found"}' >"$OUT/summary.json"; exit 1; fi
taskkill //PID "$NATS_PID" //F >/dev/null 2>&1 || true
sleep 2
bash "$INFRA/start-infra.sh" >"$OUT/infra-restart.log" 2>&1
sleep 4
"$NATS_CLI" sub md.quote.BTC-USD --count 5 --raw >"$OUT/after.txt" 2>"$OUT/after.err" || true
AFTER=$(grep -c '"type":"quote"' "$OUT/after.txt" 2>/dev/null || echo 0)
CONNECTS=$(curl -fsS -m 2 http://127.0.0.1:18085/metrics 2>/dev/null | awk '/^digigateway_nats_connect_total / {s+=$2} END {print s+0}')
PUBLISH=$(curl -fsS -m 2 http://127.0.0.1:18085/metrics 2>/dev/null | awk '/^digigateway_nats_publish_total/ {s+=$2} END {print s+0}')
PASS=false
if [ "$BEFORE" -ge 1 ] && [ "$AFTER" -ge 1 ] && [ "$CONNECTS" -ge 1 ] && [ "$PUBLISH" -gt 0 ]; then PASS=true; fi
printf '{"pass":%s,"beforeQuotes":%s,"afterQuotes":%s,"natsConnectTotal":%s,"natsPublishTotal":%s}\n' "$PASS" "$BEFORE" "$AFTER" "$CONNECTS" "$PUBLISH" >"$OUT/summary.json"
cat "$OUT/summary.json"
[ "$PASS" = true ]
