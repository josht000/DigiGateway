#!/usr/bin/env node
// Summarize a durable soak JSONL artifact, including partial artifacts whose
// harness process ended before writing type="final".
//
// Usage: node examples/summarize-soak.mjs soak_artifacts/soak-8081-main.jsonl

import fs from 'node:fs';

const input = process.argv[2];
if (!input) {
  console.error('usage: summarize-soak.mjs <soak.jsonl>');
  process.exit(2);
}
const events = fs.readFileSync(input, 'utf8')
  .split(/\r?\n/)
  .filter(Boolean)
  .map(line => {
    try { return JSON.parse(line); } catch { return null; }
  })
  .filter(Boolean);
const start = events.find(e => e.type === 'start') || {};
const final = events.findLast(e => e.type === 'final');
const checkpoints = events.filter(e => e.type === 'checkpoint');
const progress = events.filter(e => e.type === 'progress');
const statuses = events.filter(e => e.type === 'feed_status');
const reconnects = events.filter(e => e.type === 'reconnect_begin' || e.type === 'unexpected_disconnect_reconnect');
const latest = final || checkpoints.at(-1) || progress.at(-1) || {};
const firstTs = events[0]?.ts || 0;
const lastTs = events.at(-1)?.ts || firstTs;
const statusCounts = {};
for (const status of statuses) statusCounts[status.state] = (statusCounts[status.state] || 0) + 1;
const gaps = events.filter(e => e.type === 'sequence_gap').length;
const duplicates = events.filter(e => e.type === 'duplicate_delta').length;
const protocolErrors = events.filter(e => e.type === 'protocol_error').length;
const summary = {
  input,
  complete: Boolean(final),
  elapsedSec: latest.elapsedSec ?? Math.floor((lastTs - firstTs) / 1000),
  artifactEvents: events.length,
  topics: start.topics?.length ?? latest.topics?.length ?? null,
  messages: latest.messages ?? 0,
  snapshots: latest.snapshots ?? 0,
  deltas: latest.deltas ?? 0,
  reconnects: final?.reconnects ?? reconnects.length,
  sequenceGapEvents: final?.sequenceGapEvents ?? latest.sequenceGapEvents ?? gaps,
  sequenceGapMissing: final?.sequenceGapMissing ?? latest.sequenceGapMissing ?? 0,
  duplicateDeltas: final?.duplicateDeltas ?? latest.duplicateDeltas ?? duplicates,
  malformed: final?.malformed ?? latest.malformed ?? 0,
  snapshotInconsistencies: final?.snapshotInconsistencies ?? latest.snapshotInconsistencies ?? 0,
  protocolErrors,
  latencyCount: latest.latencyCount ?? null,
  latencyMaxMs: latest.latencyMaxMs ?? null,
  latencyBuckets: latest.latencyBuckets ?? null,
  rssStartBytes: final?.rssStartBytes ?? latest.rssStartBytes ?? null,
  rssEndBytes: final?.rssEndBytes ?? latest.rssLatestBytes ?? null,
  rssMaxBytes: final?.rssMaxBytes ?? latest.rssMaxBytes ?? null,
  rssGrowthBytes: final?.rssGrowthBytes ?? latest.rssGrowthBytes ?? null,
  statusCounts,
  checkpoints: checkpoints.length,
  progressEvents: progress.length,
  sequenceIntegrityPass: (final?.sequenceGapEvents ?? latest.sequenceGapEvents ?? gaps) === 0
    && (final?.sequenceGapMissing ?? latest.sequenceGapMissing ?? 0) === 0
    && (final?.duplicateDeltas ?? latest.duplicateDeltas ?? duplicates) === 0
    && (final?.malformed ?? latest.malformed ?? 0) === 0
    && (final?.snapshotInconsistencies ?? latest.snapshotInconsistencies ?? 0) === 0,
  integrityPass: (final?.sequenceGapEvents ?? latest.sequenceGapEvents ?? gaps) === 0
    && (final?.sequenceGapMissing ?? latest.sequenceGapMissing ?? 0) === 0
    && (final?.duplicateDeltas ?? latest.duplicateDeltas ?? duplicates) === 0
    && (final?.malformed ?? latest.malformed ?? 0) === 0
    && (final?.snapshotInconsistencies ?? latest.snapshotInconsistencies ?? 0) === 0
    && protocolErrors === 0,
  pass: final ? Boolean(final.pass) : null,
};
console.log(JSON.stringify(summary, null, 2));
process.exitCode = final ? (final.pass ? 0 : 2) : 1;
