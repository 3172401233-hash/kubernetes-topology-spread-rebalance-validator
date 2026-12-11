import { RealClock } from './clock.js';
import { LIMITS } from './constants.js';
import { Engine } from './engine.js';
import { makeNode, makePod, nodeKeyOf, uniqueId } from './model.js';
import { Scheduler, compareSchedulingPerformance } from './scheduler.js';
import { View } from './view.js';

function buildCluster(nodeCount) {
  const nodes = [];
  for (let index = 0; index < nodeCount; index += 1) {
    const az = `az-${index % 3}`;
    nodes.push(
      makeNode({
        uid: `bench-n${index}`,
        name: `bench-n${index}`,
        az,
        labels: { az },
        allocatable: { cpu: 4096, mem: 8192 },
      }),
    );
  }
  return { nodes, view: new View({ version: 1, epoch: 1, nodes, pods: [], reservations: [], committedAt: 0 }) };
}

function seed(engine, nodes, warmPerNode, owners) {
  const pods = [];
  let sequence = 0;
  for (const node of nodes) {
    for (let index = 0; index < warmPerNode; index += 1) {
      sequence += 1;
      pods.push(
        makePod({
          uid: `warm-${sequence}`,
          owner: owners[sequence % owners.length],
          nodeKey: nodeKeyOf(node),
          phase: 'running',
          ready: true,
          requests: { cpu: 1, mem: 2 },
        }),
      );
    }
  }
  engine.version += 1;
  const nextView = new View({
    version: engine.version,
    epoch: engine.view.epoch,
    nodes,
    pods,
    reservations: [],
    committedAt: globalThis.performance.now(),
  });
  engine.store.commit(nextView);
  engine.reindexCaches();
}

function addMigrationNoise(engine, nodes, count) {
  for (let index = 0; index < count; index += 1) {
    const planId = uniqueId('noise-plan');
    engine.migrationLedger.set(`${planId}:noise-${index}`, {
      planId,
      podUid: `noise-${index}`,
      sourceKey: nodeKeyOf(nodes[index % nodes.length]),
      targetKey: nodeKeyOf(nodes[(index + 1) % nodes.length]),
      state: 'inflight',
      readyAt: globalThis.performance.now() + 60_000,
    });
  }
}

function measure(scheduler, count, prefix) {
  const outcomes = { scheduled: 0, rejected: 0 };
  for (let index = 0; index < count; index += 1) {
    const pod = makePod({
      uid: `${prefix}-${index}`,
      name: `${prefix}-${index}`,
      owner: 'bench/load',
      requests: { cpu: 1, mem: 2 },
      spread: [{ topologyKey: 'az', maxSkew: 4 }],
    });
    try {
      scheduler.schedule(pod);
      outcomes.scheduled += 1;
    } catch {
      outcomes.rejected += 1;
    }
  }
  return outcomes;
}

function median(values) {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)];
}

export function runBenchmark(options = {}) {
  const burstCount = options.burstCount ?? 5_000;
  const rounds = options.rounds ?? 9;

  const baselineCluster = buildCluster(12);
  const baselineEngine = new Engine(baselineCluster.view, { clock: new RealClock() });
  seed(baselineEngine, baselineCluster.nodes, 10, ['bench/warm-a', 'bench/warm-b']);
  const baselineScheduler = new Scheduler(baselineEngine, { clock: new RealClock() });

  const stressedCluster = buildCluster(12);
  const stressedEngine = new Engine(stressedCluster.view, { clock: new RealClock() });
  seed(stressedEngine, stressedCluster.nodes, 120, ['bench/warm-a', 'bench/warm-b', 'bench/warm-c']);
  addMigrationNoise(stressedEngine, stressedCluster.nodes, 240);
  const stressedScheduler = new Scheduler(stressedEngine, { clock: new RealClock() });

  measure(baselineScheduler, burstCount, 'warmup-base');
  baselineScheduler.resetPending();
  baselineScheduler.recorder.samples = [];
  measure(stressedScheduler, burstCount, 'warmup-stress');
  stressedScheduler.resetPending();
  stressedScheduler.recorder.samples = [];

  let baselineDuration = 0;
  let stressedDuration = 0;
  const baselineOutcomes = { scheduled: 0, rejected: 0 };
  const stressedOutcomes = { scheduled: 0, rejected: 0 };
  const roundThroughputRatios = [];
  const roundP99Ratios = [];

  for (let round = 0; round < rounds; round += 1) {
    const baselineStart = globalThis.performance.now();
    const baseRound = measure(baselineScheduler, burstCount, `base-r${round}`);
    const baselineRoundMs = globalThis.performance.now() - baselineStart;
    baselineDuration += baselineRoundMs;
    baselineOutcomes.scheduled += baseRound.scheduled;
    baselineOutcomes.rejected += baseRound.rejected;
    const baselineP99 = baselineScheduler.recorder.p99;
    baselineScheduler.resetPending();

    const stressedStart = globalThis.performance.now();
    const stressRound = measure(stressedScheduler, burstCount, `stress-r${round}`);
    const stressedRoundMs = globalThis.performance.now() - stressedStart;
    stressedDuration += stressedRoundMs;
    stressedOutcomes.scheduled += stressRound.scheduled;
    stressedOutcomes.rejected += stressRound.rejected;
    const stressedP99 = stressedScheduler.recorder.p99;
    stressedScheduler.resetPending();

    const baseRate = baseRound.scheduled / baselineRoundMs;
    const stressRate = stressRound.scheduled / stressedRoundMs;
    roundThroughputRatios.push(baseRate === 0 ? 1 : stressRate / baseRate);
    roundP99Ratios.push(baselineP99 === 0 ? 1 : stressedP99 / baselineP99);
  }

  const baselineThroughput = (baselineOutcomes.scheduled * 1000) / baselineDuration;
  const stressedThroughput = (stressedOutcomes.scheduled * 1000) / stressedDuration;
  const comparison = compareSchedulingPerformance(baselineScheduler.recorder, stressedScheduler.recorder, {
    baselineThroughput,
  });
  comparison.stressedThroughput = stressedThroughput;
  comparison.baselineThroughput = baselineThroughput;
  comparison.throughputRatio = baselineThroughput === 0 ? 1 : stressedThroughput / baselineThroughput;
  comparison.roundThroughputRatios = roundThroughputRatios;
  comparison.roundP99Ratios = roundP99Ratios;
  comparison.throughputSteadyRatio = median(roundThroughputRatios);
  comparison.p99SteadyRatio = median(roundP99Ratios);
  comparison.throughputOk = comparison.throughputSteadyRatio >= LIMITS.MIN_THROUGHPUT_RATIO;
  comparison.p99Ok = comparison.p99SteadyRatio <= LIMITS.MAX_P99_LATENCY_RATIO;
  comparison.baselineOutcomes = baselineOutcomes;
  comparison.stressedOutcomes = stressedOutcomes;
  comparison.baselineDurationMs = baselineDuration;
  comparison.stressedDurationMs = stressedDuration;
  return comparison;
}
