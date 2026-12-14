#!/usr/bin/env node
// Multi-symbol protocol-v1 soak harness.
//
// Usage:
//   node examples/soak-client.mjs ws://127.0.0.1:8081/v1/stream <token> <durationSec> <output.jsonl> [serverPid] [reconnectSec]
//
// The harness is client-side-only and therefore can safely attach to the
// coordinator-owned gateway on 8081 when explicitly pointed there. Do not start
// a second server on canonical integration ports 8080/8081/8082.
//
// Subscribes to the 12-chart-equivalent workload (6 crypto symbols x 30s/1m
// bars) plus the six corresponding raw-trade topics. Set SOAK_INCLUDE_QUOTES=1
// to add six quote topics as supplemental high-frequency sequence validation.
// Emits newline-delimited JSON progress/checkpoint events and fsyncs every
// event so evidence survives session termination. Sequence gaps are counted,
// not hidden; reconnects use per-topic resume_from and validate no duplicates.

import fs from 'node:fs';
import path from 'node:path';
import { exec } from 'node:child_process';
import { promisify } from 'node:util';

const execAsync = promisify(exec);
const url = process.argv[2] || 'ws://127.0.0.1:18081/v1/stream';
const token = process.argv[3] || fs.readFileSync('config/gateway-token.txt', 'utf8').trim();
const durationSec = Number(process.argv[4] || 300);
const outputPath = process.argv[5] || `artifacts/soak-${Date.now()}.jsonl`;
let serverPid = process.argv[6] ? Number(process.argv[6]) : null;
const reconnectSec = Number(process.argv[7] || 300);

const symbols = (process.env.SOAK_SYMBOLS || 'BTC/USD,ETH/USD,SOL/USD,DOGE/USD,LTC/USD,BCH/USD')
  .split(',').map(s => s.trim()).filter(Boolean);
const includeQuotes = process.env.SOAK_INCLUDE_QUOTES === '1';
const topics = symbols.flatMap(symbol => [
  `bars.${symbol}.30s`,
  `bars.${symbol}.1m`,
  `trades.${symbol}`,
  ...(includeQuotes ? [`quotes.${symbol}`] : []),
]);
const checkpointSec = Number(process.env.SOAK_CHECKPOINT_SEC || 300);

fs.mkdirSync(path.dirname(outputPath), { recursive: true });
// Synchronous writes + fsync are intentional. This harness exists to preserve
// evidence even if the agent session or terminal disappears unexpectedly.
const outFd = fs.openSync(outputPath, 'a');
const started = Date.now();
const state = {
  messages: 0,
  snapshots: 0,
  deltas: 0,
  statuses: 0,
  errors: [],
  reconnects: 0,
  unexpectedDisconnects: 0,
  topicCounts: {},
  topicLastSeq: {},
  topicSawSnapshot: {},
  sequenceGapEvents: 0,
  sequenceGapMissing: 0,
  duplicateDeltas: 0,
  outOfOrderDeltas: 0,
  latencyCount: 0,
  latencyMaxMs: 0,
  latencyBuckets: { le10: 0, le50: 0, le250: 0, le1000: 0, gt1000: 0, negative: 0 },
  rssSamples: [],
  malformed: 0,
  snapshotInconsistencies: 0,
};

function write(event) {
  fs.writeSync(outFd, JSON.stringify({ ts: Date.now(), ...event }) + '\n');
  fs.fsyncSync(outFd);
}

function latency(ms) {
  state.latencyCount++;
  state.latencyMaxMs = Math.max(state.latencyMaxMs, ms);
  if (ms < 0) state.latencyBuckets.negative++;
  else if (ms <= 10) state.latencyBuckets.le10++;
  else if (ms <= 50) state.latencyBuckets.le50++;
  else if (ms <= 250) state.latencyBuckets.le250++;
  else if (ms <= 1000) state.latencyBuckets.le1000++;
  else state.latencyBuckets.gt1000++;
}

async function discoverGatewayPid() {
  if (process.platform !== "win32") return null;
  try {
    const { stdout } = await execAsync(`tasklist /FI "IMAGENAME eq digitrade-gateway.exe" /FO CSV /NH`);
    const rows = stdout.trim().split(/\r?\n/).filter(line => line.includes("digitrade-gateway.exe"));
    const pids = rows.map(line => Number(line.split(/","/)[1])).filter(Number.isFinite);
    return pids.at(-1) || null;
  } catch { return null; }
}

async function rssBytes(pid) {
  if (!pid) return null;
  try {
    if (process.platform === 'win32') {
      const { stdout } = await execAsync(`tasklist /FI "PID eq ${pid}" /FO CSV /NH`);
      const parts = stdout.trim().split('","');
      const memKb = parts[parts.length - 1]?.replace(/[^\d]/g, '');
      return memKb ? Number(memKb) * 1024 : null;
    }
    const text = fs.readFileSync(`/proc/${pid}/status`, 'utf8');
    const kb = Number(text.match(/VmRSS:\s*(\d+) kB/)?.[1]);
    return Number.isFinite(kb) ? kb * 1024 : null;
  } catch {
    return null;
  }
}

function openOnce(resumeMap = null) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const local = { ws, opened: false, closed: false, lastSeq: { ...state.topicLastSeq } };
    ws.addEventListener('open', () => {
      local.opened = true;
      ws.send(JSON.stringify({ type: 'hello', protocol: 1, token, client: 'soak-client' }));
      ws.send(JSON.stringify({
        type: 'sub',
        topics: topics.map(topic => {
          const item = { topic };
          if (resumeMap?.[topic] > 0) item.resume_from = resumeMap[topic];
          return item;
        }),
      }));
      resolve(local);
    });
    ws.addEventListener('error', event => reject(new Error(`websocket error: ${event.message || 'unknown'}`)));
    ws.addEventListener('close', () => { local.closed = true; });
    ws.addEventListener('message', event => {
      state.messages++;
      let msg;
      try { msg = JSON.parse(event.data); } catch { state.malformed++; return; }
      if (msg.type === 'snapshot') {
        const prior = state.topicLastSeq[msg.topic] || 0;
        if (prior && Number(msg.seq || 0) < prior) {
          state.snapshotInconsistencies++;
          write({ type: "snapshot_regression", topic: msg.topic, seq: msg.seq, prior });
        }
        state.topicLastSeq[msg.topic] = Math.max(prior, Number(msg.seq || 0));
        const snap = msg.snapshot || {};
        const consistent = msg.topic?.startsWith("bars.") ? Array.isArray(snap.bars) || Object.keys(snap).length === 0
          : msg.topic?.startsWith("trades.") ? Array.isArray(snap.trades) || Object.keys(snap).length === 0
          : msg.topic?.startsWith("quotes.") ? ("quote" in snap) || Object.keys(snap).length === 0
          : true;
        if (!consistent) {
          state.snapshotInconsistencies++;
          write({ type: "snapshot_shape_mismatch", topic: msg.topic, snapshot: snap });
        }
        state.snapshots++;
        state.topicSawSnapshot[msg.topic] = true;
      } else if (msg.type === 'delta') {
        state.deltas++;
        const topic = msg.topic;
        const seq = Number(msg.seq || 0);
        const prior = state.topicLastSeq[topic] || 0;
        if (seq <= prior) {
          state.duplicateDeltas++;
          write({ type: 'duplicate_delta', topic, seq, prior });
        } else if (prior && seq !== prior + 1) {
          state.sequenceGapEvents++;
          state.sequenceGapMissing += seq - prior - 1;
          write({ type: 'sequence_gap', topic, prior, seq, missing: seq - prior - 1 });
        } else if (!prior && seq > 1 && !state.topicSawSnapshot[topic]) {
          state.outOfOrderDeltas++;
        }
        state.topicLastSeq[topic] = Math.max(prior, seq);
        state.topicCounts[topic] = (state.topicCounts[topic] || 0) + 1;
        if (typeof msg.ts_recv === 'number') latency(Date.now() - msg.ts_recv);
      } else if (msg.type === 'status') {
        state.statuses++;
        write({ type: 'feed_status', feed: msg.feed, state: msg.state, detail: msg.detail, seq: msg.seq });
      } else if (msg.type === 'error') {
        state.errors.push(msg);
        write({ type: 'protocol_error', code: msg.code, message: msg.message });
      }
    });
  });
}

async function closeWs(local) {
  try { local.ws.close(); } catch {}
  await new Promise(resolve => setTimeout(resolve, 150));
}

if (!serverPid) serverPid = await discoverGatewayPid();

write({
  type: 'start',
  serverPid,
  url,
  durationSec,
  reconnectSec,
  checkpointSec,
  includeQuotes,
  symbols,
  topics,
  note: 'client-only harness; safe for coordinator gateway only because it starts no server process',
});

async function openResilient(resume = null) {
  let lastError = null;
  for (let attempt = 1; attempt <= 12; attempt++) {
    try {
      return await openOnce(resume);
    } catch (error) {
      lastError = error;
      write({ type: 'connect_retry', attempt, error: String(error) });
      await new Promise(resolve => setTimeout(resolve, Math.min(5000, attempt * 500)));
    }
  }
  throw lastError || new Error('connect retry exhausted');
}

let local = await openResilient();
let lastProgress = Date.now();
let lastReconnect = Date.now();
let lastCheckpoint = Date.now();
const end = started + durationSec * 1000;

while (Date.now() < end) {
  await new Promise(resolve => setTimeout(resolve, 1000));
  const now = Date.now();
  if (local.closed) {
    const resume = { ...state.topicLastSeq };
    state.unexpectedDisconnects++;
    state.reconnects++;
    write({ type: 'unexpected_disconnect_reconnect', resume });
    local = await openResilient(resume);
    lastReconnect = now;
  } else if (reconnectSec > 0 && now - lastReconnect >= reconnectSec * 1000) {
    const resume = { ...state.topicLastSeq };
    await closeWs(local);
    state.reconnects++;
    write({ type: 'reconnect_begin', resume });
    local = await openResilient(resume);
    lastReconnect = now;
    write({ type: 'reconnect_complete', resume });
  }
  if (now - lastProgress >= 30_000) {
    const rss = await rssBytes(serverPid);
    if (rss) state.rssSamples.push({ ts: now, rss });
    write({
      type: 'progress',
      elapsedSec: Math.floor((now - started) / 1000),
      messages: state.messages,
      snapshots: state.snapshots,
      deltas: state.deltas,
      sequenceGapEvents: state.sequenceGapEvents,
      sequenceGapMissing: state.sequenceGapMissing,
      duplicateDeltas: state.duplicateDeltas,
      latencyMaxMs: state.latencyMaxMs,
      rssBytes: rss,
      topicCounts: state.topicCounts,
    });
    lastProgress = now;
  }
  if (now - lastCheckpoint >= checkpointSec * 1000) {
    const rssValues = state.rssSamples.map(s => s.rss);
    write({
      type: 'checkpoint',
      elapsedSec: Math.floor((now - started) / 1000),
      messages: state.messages,
      snapshots: state.snapshots,
      deltas: state.deltas,
      statuses: state.statuses,
      reconnects: state.reconnects,
      errors: state.errors.length,
      malformed: state.malformed,
      snapshotInconsistencies: state.snapshotInconsistencies,
      sequenceGapEvents: state.sequenceGapEvents,
      sequenceGapMissing: state.sequenceGapMissing,
      duplicateDeltas: state.duplicateDeltas,
      outOfOrderDeltas: state.outOfOrderDeltas,
      latencyCount: state.latencyCount,
      latencyMaxMs: state.latencyMaxMs,
      latencyBuckets: state.latencyBuckets,
      rssStartBytes: rssValues[0] || null,
      rssLatestBytes: rssValues.at(-1) || null,
      rssMaxBytes: rssValues.length ? Math.max(...rssValues) : null,
      rssGrowthBytes: rssValues.length > 1 ? rssValues.at(-1) - rssValues[0] : null,
      topicCounts: state.topicCounts,
      topicLastSeq: state.topicLastSeq,
    });
    lastCheckpoint = now;
  }
}
await closeWs(local);

const rss = await rssBytes(serverPid);
if (rss) state.rssSamples.push({ ts: Date.now(), rss });
const rssValues = state.rssSamples.map(s => s.rss);
const final = {
  type: 'final',
  elapsedSec: Math.floor((Date.now() - started) / 1000),
  topics,
  messages: state.messages,
  snapshots: state.snapshots,
  deltas: state.deltas,
  statuses: state.statuses,
  reconnects: state.reconnects,
  unexpectedDisconnects: state.unexpectedDisconnects,
  errors: state.errors,
  malformed: state.malformed,
  snapshotInconsistencies: state.snapshotInconsistencies,
  sequenceGapEvents: state.sequenceGapEvents,
  sequenceGapMissing: state.sequenceGapMissing,
  duplicateDeltas: state.duplicateDeltas,
  outOfOrderDeltas: state.outOfOrderDeltas,
  topicCounts: state.topicCounts,
  topicLastSeq: state.topicLastSeq,
  latencyCount: state.latencyCount,
  latencyMaxMs: state.latencyMaxMs,
  latencyBuckets: state.latencyBuckets,
  rssStartBytes: rssValues[0] || null,
  rssEndBytes: rssValues.at(-1) || null,
  rssMaxBytes: rssValues.length ? Math.max(...rssValues) : null,
  rssGrowthBytes: rssValues.length > 1 ? rssValues.at(-1) - rssValues[0] : null,
  pass: state.errors.length === 0
    && state.malformed === 0
    && state.duplicateDeltas === 0
    && state.snapshotInconsistencies === 0
    && state.sequenceGapEvents === 0
    && state.sequenceGapMissing === 0
    && state.outOfOrderDeltas === 0,
};
write(final);
fs.closeSync(outFd);
console.log(JSON.stringify(final, null, 2));
process.exitCode = final.pass ? 0 : 2;
