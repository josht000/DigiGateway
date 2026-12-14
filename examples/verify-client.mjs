#!/usr/bin/env node
// Local protocol-v1 verification client. Usage:
//   node examples/verify-client.mjs ws://127.0.0.1:8081/v1/stream <token>
import fs from 'node:fs';

const url = process.argv[2] || 'ws://127.0.0.1:8081/v1/stream';
const token = process.argv[2 + 1] || fs.readFileSync('config/gateway-token.txt', 'utf8').trim();

function openClient(resumeFrom = null, seconds = 5) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const messages = [];
    const counts = {};
    const topicState = new Map();
    const errors = [];
    let serverHello = null;
    const timer = setTimeout(() => {
      try { ws.close(); } catch {}
      resolve({ messages, counts, errors, serverHello });
    }, seconds * 1000);
    ws.addEventListener('open', () => {
      ws.send(JSON.stringify({ type: 'hello', protocol: 1, token, client: 'verify-client' }));
      const topics = [
        { topic: 'bars.BTC/USD.1m' },
        { topic: 'quotes.BTC/USD' },
        { topic: 'trades.BTC/USD' },
      ];
      if (resumeFrom) {
        for (const t of topics) {
          if (resumeFrom[t.topic]) t.resume_from = resumeFrom[t.topic];
        }
      }
      ws.send(JSON.stringify({ type: 'sub', topics }));
    });
    ws.addEventListener('error', (event) => {
      clearTimeout(timer);
      reject(new Error(`websocket error: ${event.message || 'unknown'}`));
    });
    ws.addEventListener('message', (event) => {
      const msg = JSON.parse(event.data);
      messages.push(msg);
      counts[msg.type] = (counts[msg.type] || 0) + 1;
      if (msg.type === 'hello') serverHello = msg;
      if (msg.type === 'error') errors.push(msg);
      if ((msg.type === 'snapshot' || msg.type === 'delta') && msg.topic) {
        const state = topicState.get(msg.topic) || { last: 0, sawSnapshot: false, monotonic: true, duplicates: [] };
        if (msg.type === 'snapshot') state.sawSnapshot = true;
        if (msg.seq <= state.last && msg.type === 'delta') {
          state.monotonic = false;
          state.duplicates.push(msg.seq);
        }
        state.last = Math.max(state.last, msg.seq || 0);
        topicState.set(msg.topic, state);
      }
    });
  });
}

const first = await openClient(null, 7);
const topics = Object.fromEntries(first.messages.filter(m => m.topic).map(m => [m.topic, m.seq]));
const resumed = await openClient(topics, 4);
const summary = {
  first: {
    counts: first.counts,
    errors: first.errors,
    serverHello: first.serverHello,
    snapshots: first.messages.filter(m => m.type === 'snapshot').map(m => ({
      topic: m.topic,
      seq: m.seq,
      bars: m.snapshot?.bars?.length,
      forming: !!m.snapshot?.forming_bar,
      quote: !!m.snapshot?.quote,
      trades: m.snapshot?.trades?.length,
    })),
    topicState: Object.fromEntries(first.messages.filter(m => m.topic).map(m => [m.topic, m.seq])),
  },
  resumed: {
    counts: resumed.counts,
    errors: resumed.errors,
    resumeFrom: topics,
    firstMessages: resumed.messages.slice(0, 8),
  },
};
console.log(JSON.stringify(summary, null, 2));
if (!first.serverHello || first.serverHello.type !== 'hello') process.exitCode = 2;
if ((first.counts.snapshot || 0) < 3) process.exitCode = 3;
if (first.errors.length || resumed.errors.length) process.exitCode = 4;
