import test from 'node:test';
import assert from 'node:assert/strict';
import { LIMITS } from '../src/constants.js';
import { runBenchmark } from '../src/benchmark.js';
import { buildCluster, buildIntents, runScenario } from '../src/scenario.js';

test('interleaved scale-down, node callback, rolling update and rebalance converges cleanly', () => {
  const report = runScenario();
  assert.equal(report.finalValidation.ok, true, JSON.stringify(report.finalValidation.violations));
  assert.ok(report.result.elapsed <= LIMITS.CONVERGENCE_MS);
  assert.ok(report.maxSkew <= 1);
});

test('recycled node label on a new generation never double-counts topology domains', () => {
  const report = runScenario();
  const liveUIDs = new Set();
  for (const node of report.finalView.nodes) {
    if (node.state === 'tombstone') {
      continue;
    }
    assert.equal(liveUIDs.has(node.uid), false);
    liveUIDs.add(node.uid);
  }
  const generations = report.finalView.nodes
    .filter((node) => node.uid === 'az-a-n1')
    .filter((node) => node.state !== 'tombstone');
  assert.equal(generations.length, 1);
  assert.equal(generations[0].generation, 2);
});

test('local-volume pods remain pinned to their node uid across callbacks', () => {
  const report = runScenario();
  assert.equal(report.stickyHeld, true);
  for (const pod of report.finalView.podsOf('statefulset/db')) {
    const node = report.finalView.node(pod.nodeKey);
    assert.equal(node.uid, pod.localVolumes[0].nodeUID);
  }
});

test('satisfied pods are not migrated repeatedly', () => {
  const report = runScenario();
  for (const entry of report.migrationCounts) {
    assert.ok(entry.migrationCount <= 1, `${entry.uid} migrated ${entry.migrationCount} times`);
  }
});

test('unaffected availability zone keeps its non-targeted workload stable', () => {
  const report = runScenario();
  const singleton = report.finalView.podsOf('deploy/singleton')[0];
  const node = report.finalView.node(singleton.nodeKey);
  assert.equal(node.labels.az, 'az-c');
  assert.equal(singleton.migrationCount, 0);
});

test('every workload finishes with at least one runnable replica', () => {
  const report = runScenario();
  for (const owner of report.cluster.desiredReplicas.keys()) {
    const runnable = report.finalView
      .podsOf(owner)
      .filter((pod) => pod.phase === 'running' && pod.ready).length;
    assert.ok(runnable >= 1, `${owner} has no runnable replica`);
  }
});

test('all memory stores report real bounded usage', () => {
  const report = runScenario();
  for (const entry of Object.values(report.memory)) {
    assert.ok(entry.size <= entry.capacity);
  }
});

test('stale reservations and old pod cache cannot survive past their epoch view', () => {
  const report = runScenario();
  for (const reservation of report.finalView.reservations) {
    if (reservation.state === 'held') {
      assert.ok(reservation.epoch <= report.finalView.epoch);
    }
  }
});

test('benchmark keeps throughput at >=80 percent baseline and steady P99 within 15 percent', () => {
  const bench = runBenchmark();
  assert.ok(bench.throughputRatio >= LIMITS.MIN_THROUGHPUT_RATIO, `throughput ${bench.throughputRatio}`);
  assert.ok(bench.p99SteadyRatio <= LIMITS.MAX_P99_LATENCY_RATIO, `p99 ${bench.p99SteadyRatio}`);
  assert.equal(bench.baselineOutcomes.rejected, 0);
  assert.equal(bench.stressedOutcomes.rejected, 0);
});

test('scenario intents cover all four concurrent trigger classes', () => {
  const cluster = buildCluster();
  const intents = buildIntents(cluster.nodes);
  const types = new Set(intents.map((intent) => intent.type));
  assert.deepEqual([...types].sort(), ['nodeCallback', 'rebalance', 'rollingUpdate', 'scaleDown']);
});
