#!/usr/bin/env node
// Automated upstream chaos test using examples/fake-alpaca.rs.
//
// Usage:
//   cargo build --example fake-alpaca
//   node examples/chaos-upstream.mjs artifacts/chaos-upstream.json
//
// Uses alternate test ports 18084 (gateway) and 19090 (fake upstream).

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const outputPath = process.argv[2] || `artifacts/chaos-upstream-${Date.now()}.json`;
const gatewayPort = 18084;
const fakePort = 19090;
const gatewayUrl = `ws://127.0.0.1:${gatewayPort}/v1/stream`;
const healthUrl = `http://127.0.0.1:${gatewayPort}/healthz`;
const token = fs.readFileSync('config/gateway-token.txt', 'utf8').trim();
const events = [];
const children = [];
let ws;
let fake = null;

function now() { return Date.now(); }
function log(type, data = {}) { events.push({ ts: now(), type, ...data }); }
function spawnLogged(name, command, args, options = {}) {
  const child = spawn(command, args, { stdio: ['ignore', 'pipe', 'pipe'], ...options });
  child.stdout.on('data', data => log(`${name}_stdout`, { line: data.toString().trim() }));
  child.stderr.on('data', data => log(`${name}_stderr`, { line: data.toString().trim() }));
  child.on('exit', (code, signal) => log(`${name}_exit`, { code, signal }));
  children.push(child);
  return child;
}
function startFake() {
  fake = spawnLogged('fake_upstream', 'target/debug/examples/fake-alpaca.exe', [`127.0.0.1:${fakePort}`]);
  log('fake_upstream_started', { pid: fake.pid });
}
function stopFake() {
  if (fake && !fake.killed) {
    log('fake_upstream_kill_requested', { pid: fake.pid });
    fake.kill();
  }
}
async function sleep(ms) { await new Promise(resolve => setTimeout(resolve, ms)); }
async function waitFor(predicate, timeoutMs, label) {
  const start = now();
  while (now() - start < timeoutMs) {
    const value = predicate();
    if (value) return { value, elapsedMs: now() - start };
    await sleep(50);
  }
  throw new Error(`timeout waiting for ${label}`);
}
async function waitHealth() {
  const start = now();
  while (now() - start < 10000) {
    try {
      const response = await fetch(healthUrl);
      if (response.ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error('gateway health timeout');
}

async function main() {
  fs.mkdirSync(path.dirname(outputPath), { recursive: true });
  startFake();
  const gatewayEnv = {
    ...process.env,
    APCA_STREAM_BASE_URL: `ws://127.0.0.1:${fakePort}`,
    DIGITRADE_GATEWAY_BIND: `127.0.0.1:${gatewayPort}`,
    DIGITRADE_GATEWAY_STALE_AFTER_MS: '9000',
    DIGITRADE_GATEWAY_STALE_CHECK_MS: '500',
    RUST_LOG: 'warn',
  };
  const gatewayBin = process.env.CHAOS_GATEWAY_BIN || 'target-chaos/debug/digitrade-gateway.exe';
  spawnLogged('gateway', gatewayBin, [], { env: gatewayEnv });
  await waitHealth();
  log('gateway_healthy');

  const statuses = [];
  const deltas = [];
  ws = new WebSocket(gatewayUrl);
  await new Promise((resolve, reject) => {
    ws.addEventListener('open', resolve, { once: true });
    ws.addEventListener('error', reject, { once: true });
  });
  ws.addEventListener('message', event => {
    let msg;
    try { msg = JSON.parse(event.data); } catch { return; }
    if (msg.type === 'status') {
      const item = { ts: now(), feed: msg.feed, state: msg.state, detail: msg.detail };
      statuses.push(item);
      log('client_status', item);
    } else if (msg.type === 'delta') {
      deltas.push({ ts: now(), topic: msg.topic, seq: msg.seq });
    }
  });
  ws.send(JSON.stringify({ type: 'hello', protocol: 1, token, client: 'chaos-upstream' }));
  ws.send(JSON.stringify({ type: 'sub', topics: [
    { topic: 'trades.BTC/USD' }, { topic: 'quotes.BTC/USD' }, { topic: 'bars.BTC/USD.1m' },
  ] }));

  // Seed topics connect the upstream before this chaos client attaches, so
  // the initial connected status is legitimately not replayed. Live synthetic
  // deltas are the baseline proof; disconnect/stale/recovered transitions are
  // the client-visible statuses under test.
  await waitFor(() => deltas.length >= 5, 10000, 'initial synthetic market data');
  log('baseline_live', { deltas: deltas.length });

  const outageStart = now();
  stopFake();
  const disconnected = await waitFor(
    () => statuses.find(s => s.ts >= outageStart && s.feed === 'alpaca-crypto' && s.state === 'disconnected'),
    10000,
    'client-visible disconnected status'
  );
  const stale = await waitFor(
    () => statuses.find(s => s.ts >= outageStart && s.feed === 'alpaca-crypto' && s.state === 'stale'),
    12000,
    'client-visible stale status'
  );
  const disconnectedLatency = disconnected.value.ts - outageStart;
  const staleLatency = stale.value.ts - outageStart;
  log('outage_detection', { disconnectedLatency, staleLatency });

  startFake();
  const recoveryStart = now();
  const recovered = await waitFor(
    () => statuses.find(s => s.ts >= recoveryStart && s.feed === 'alpaca-crypto' && s.state === 'recovered'),
    30000,
    'client-visible recovered status'
  );
  const recoveryLatency = recovered.value.ts - recoveryStart;
  await waitFor(() => deltas.length >= 10, 10000, 'post-recovery synthetic market data');
  log('recovery', { recoveryLatency, finalDeltas: deltas.length });

  const pass = disconnectedLatency <= 3000 && staleLatency <= 10000 && recoveryLatency <= 30000;
  const summary = {
    type: 'chaos_upstream_summary',
    pass,
    disconnectedLatencyMs: disconnectedLatency,
    staleLatencyMs: staleLatency,
    staleSlaMs: 10000,
    recoveryLatencyMs: recoveryLatency,
    statuses,
    deltaCount: deltas.length,
    events,
  };
  fs.writeFileSync(outputPath, JSON.stringify(summary, null, 2));
  console.log(JSON.stringify({ pass, disconnectedLatencyMs: disconnectedLatency, staleLatencyMs: staleLatency, recoveryLatencyMs: recoveryLatency, deltaCount: deltas.length, outputPath }, null, 2));
  if (!pass) process.exitCode = 2;
}

try {
  await main();
} catch (error) {
  log('fatal', { error: String(error), stack: error?.stack });
  fs.mkdirSync(path.dirname(outputPath), { recursive: true });
  fs.writeFileSync(outputPath, JSON.stringify({ type: 'chaos_upstream_summary', pass: false, error: String(error), events }, null, 2));
  console.error(error);
  process.exitCode = 1;
} finally {
  try { ws?.close(); } catch {}
  for (const child of children) {
    try { if (!child.killed) child.kill(); } catch {}
  }
  await sleep(500);
}
