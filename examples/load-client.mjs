#!/usr/bin/env node
// Concurrent websocket load harness.
//
// Usage:
//   node examples/load-client.mjs ws://127.0.0.1:18083/v1/stream <token> <clients> <durationSec> <output.json>
//
// IMPORTANT: use an alternate test gateway port (for example 18083), never the
// coordinator integration ports 8080/8081/8082 while integration may be active.

import fs from 'node:fs';
import path from 'node:path';
import { exec } from 'node:child_process';
import { promisify } from 'node:util';

const execAsync = promisify(exec);
const url = process.argv[2] || 'ws://127.0.0.1:18083/v1/stream';
const token = process.argv[3] || fs.readFileSync('config/gateway-token.txt', 'utf8').trim();
const targetClients = Number(process.argv[4] || 100);
const durationSec = Number(process.argv[5] || 30);
const outputPath = process.argv[6] || `artifacts/load-${Date.now()}.json`;
const topics = (process.env.LOAD_TOPICS || 'quotes.BTC/USD,trades.BTC/USD,bars.BTC/USD.1m')
  .split(',').map(s => s.trim()).filter(Boolean);

function parseMetric(text, name) {
  let sum = 0;
  for (const line of text.split(/\r?\n/)) {
    if (line.startsWith(name) && !line.startsWith('#')) {
      const value = Number(line.trim().split(/\s+/).pop());
      if (Number.isFinite(value)) sum += value;
    }
  }
  return sum;
}

async function scrapeMetrics() {
  try {
    const http = url.replace(/^ws:\/\//, 'http://').replace(/^wss:\/\//, 'https://').replace(/\/v1\/stream$/, '');
    const response = await fetch(`${http}/metrics`);
    const text = await response.text();
    return {
      queueDrops: parseMetric(text, 'digigateway_client_queue_drop_total'),
      queueCoalesced: parseMetric(text, 'digigateway_client_queue_coalesced_total'),
      broadcastLagged: parseMetric(text, 'digigateway_client_broadcast_lagged_total'),
      clients: parseMetric(text, 'digigateway_client_connect_total'),
    };
  } catch (error) {
    return { error: String(error) };
  }
}

async function processStats() {
  if (process.platform !== 'win32') return {};
  try {
    const { stdout } = await execAsync('tasklist /FI "IMAGENAME eq digitrade-gateway.exe" /FO CSV /NH');
    const rows = stdout.trim().split(/\r?\n/).filter(line => line.includes('digitrade-gateway.exe'));
    if (!rows.length) return {};
    const parts = rows.at(-1).split('","');
    const pid = Number(parts[1]);
    const rssKb = Number((parts.at(-1) || '').replace(/[^\d]/g, ''));
    let cpuSeconds = null;
    try {
      const cpu = await execAsync(`powershell -NoProfile -Command "(Get-Process -Id ${pid}).CPU"`);
      cpuSeconds = Number(cpu.stdout.trim());
    } catch {}
    return { pid, rssBytes: rssKb * 1024, cpuSeconds };
  } catch {
    return {};
  }
}

const started = Date.now();
const clients = [];
const aggregate = {
  targetClients,
  connected: 0,
  connectFailures: 0,
  messages: 0,
  snapshots: 0,
  deltas: 0,
  errors: 0,
  sequenceGapEvents: 0,
  sequenceGapMissing: 0,
  duplicateDeltas: 0,
  perClientMinMessages: Infinity,
  perClientMaxMessages: 0,
  noMessageClients: 0,
};

async function openClient(id) {
  return new Promise(resolve => {
    const c = {
      id,
      ws: new WebSocket(url),
      open: false,
      messages: 0,
      snapshots: 0,
      deltas: 0,
      lastSeq: {},
      lastMessageAt: 0,
    };
    const fail = () => {
      if (!c.open) {
        aggregate.connectFailures++;
        resolve(null);
      }
    };
    c.ws.addEventListener('error', fail);
    c.ws.addEventListener('open', () => {
      c.open = true;
      aggregate.connected++;
      c.ws.send(JSON.stringify({ type: 'hello', protocol: 1, token, client: `load-${id}` }));
      c.ws.send(JSON.stringify({ type: 'sub', topics: topics.map(topic => ({ topic })) }));
      resolve(c);
    });
    c.ws.addEventListener('message', event => {
      c.messages++;
      aggregate.messages++;
      c.lastMessageAt = Date.now();
      let msg;
      try { msg = JSON.parse(event.data); } catch { return; }
      if (msg.type === 'snapshot') {
        c.snapshots++;
        aggregate.snapshots++;
        c.lastSeq[msg.topic] = Math.max(c.lastSeq[msg.topic] || 0, msg.seq || 0);
      } else if (msg.type === 'delta') {
        c.deltas++;
        aggregate.deltas++;
        const prior = c.lastSeq[msg.topic] || 0;
        const seq = Number(msg.seq || 0);
        if (seq <= prior) aggregate.duplicateDeltas++;
        else if (prior && seq !== prior + 1) {
          aggregate.sequenceGapEvents++;
          aggregate.sequenceGapMissing += seq - prior - 1;
        }
        c.lastSeq[msg.topic] = Math.max(prior, seq);
      } else if (msg.type === 'error') {
        aggregate.errors++;
      }
    });
    setTimeout(fail, 5000);
  });
}

fs.mkdirSync(path.dirname(outputPath), { recursive: true });
const initialStats = await processStats();
const initialMetrics = await scrapeMetrics();

// Stagger connection establishment to measure the service rather than the
// client's own connect storm. 25 clients per 100 ms is still a 250 conn/sec ramp.
for (let base = 0; base < targetClients; base += 25) {
  const batch = [];
  for (let i = base; i < Math.min(targetClients, base + 25); i++) batch.push(openClient(i));
  clients.push(...(await Promise.all(batch)).filter(Boolean));
  await new Promise(resolve => setTimeout(resolve, 100));
}

const measureUntil = Date.now() + durationSec * 1000;
const samples = [];
while (Date.now() < measureUntil) {
  await new Promise(resolve => setTimeout(resolve, 5000));
  const stats = await processStats();
  samples.push({ ts: Date.now(), ...stats, connected: aggregate.connected, messages: aggregate.messages });
}

for (const client of clients) {
  try { client.ws.close(); } catch {}
  aggregate.perClientMinMessages = Math.min(aggregate.perClientMinMessages, client.messages);
  aggregate.perClientMaxMessages = Math.max(aggregate.perClientMaxMessages, client.messages);
  if (client.deltas === 0) aggregate.noMessageClients++;
}
await new Promise(resolve => setTimeout(resolve, 1000));
const finalStats = await processStats();
const finalMetrics = await scrapeMetrics();
if (!Number.isFinite(aggregate.perClientMinMessages)) aggregate.perClientMinMessages = 0;

const cpuStart = initialStats.cpuSeconds;
const cpuEnd = finalStats.cpuSeconds;
const elapsedSec = (Date.now() - started) / 1000;
const summary = {
  type: 'load_summary',
  url,
  topics,
  targetClients,
  connected: aggregate.connected,
  connectFailures: aggregate.connectFailures,
  connectRate: aggregate.connected / Math.max(1, targetClients),
  measureSec: durationSec,
  elapsedSec,
  messages: aggregate.messages,
  snapshots: aggregate.snapshots,
  deltas: aggregate.deltas,
  messagesPerSec: aggregate.messages / elapsedSec,
  errors: aggregate.errors,
  sequenceGapEvents: aggregate.sequenceGapEvents,
  sequenceGapMissing: aggregate.sequenceGapMissing,
  duplicateDeltas: aggregate.duplicateDeltas,
  perClientMinMessages: aggregate.perClientMinMessages,
  perClientMaxMessages: aggregate.perClientMaxMessages,
  noMessageClients: aggregate.noMessageClients,
  initialStats,
  finalStats,
  samples,
  cpuSecondsPerElapsed: cpuStart != null && cpuEnd != null ? (cpuEnd - cpuStart) / elapsedSec : null,
  initialMetrics,
  finalMetrics,
  metricDelta: {
    queueDrops: (finalMetrics.queueDrops || 0) - (initialMetrics.queueDrops || 0),
    queueCoalesced: (finalMetrics.queueCoalesced || 0) - (initialMetrics.queueCoalesced || 0),
    broadcastLagged: (finalMetrics.broadcastLagged || 0) - (initialMetrics.broadcastLagged || 0),
  },
};
summary.pass = summary.connectRate >= 0.95 && summary.errors === 0 && summary.duplicateDeltas === 0;
fs.writeFileSync(outputPath, JSON.stringify(summary, null, 2));
console.log(JSON.stringify(summary, null, 2));
process.exitCode = summary.pass ? 0 : 2;
