import { BoundedStore } from './bounded-store.js';
import { LIMITS } from './constants.js';
import { makeReservation } from './model.js';
import { validateView } from './validator.js';
import { View } from './view.js';

export class SchedulingError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'SchedulingError';
    this.code = code;
  }
}

export class Recorder {
  constructor() {
    this.samples = [];
  }

  record(latencyMs, outcome) {
    this.samples.push({ latencyMs, outcome });
  }

  successCount() {
    return this.samples.filter((sample) => sample.outcome === 'scheduled').length;
  }

  throughput(durationMs) {
    return durationMs <= 0 ? 0 : (this.successCount() * 1000) / durationMs;
  }

  percentile(ratio) {
    const latencies = this.samples.map((sample) => sample.latencyMs).sort((left, right) => left - right);
    if (latencies.length === 0) {
      return 0;
    }
    return latencies[Math.min(latencies.length - 1, Math.ceil(ratio * latencies.length) - 1)];
  }

  median() {
    const latencies = this.samples.map((sample) => sample.latencyMs).sort((left, right) => left - right);
    if (latencies.length === 0) {
      return 0;
    }
    return latencies[Math.floor(latencies.length / 2)];
  }

  get p99() {
    return this.percentile(0.99);
  }
}

function fastPick(view, pod, pendingCpuByNode, pendingMemByNode, pendingDomainCounts) {
  let best = null;
  for (const [nodeKey, node] of view.nodeByKey) {
    if (!node.ready) {
      continue;
    }
    const used = view.usedOn(nodeKey);
    const freeCpu = node.allocatable.cpu - used.cpu - (pendingCpuByNode.get(nodeKey) ?? 0);
    const freeMem = node.allocatable.mem - used.mem - (pendingMemByNode.get(nodeKey) ?? 0);
    if (freeCpu < pod.requests.cpu || freeMem < pod.requests.mem) {
      continue;
    }
    let score = 0;
    for (const constraint of pod.spread) {
      const value = node.labels[constraint.topologyKey];
      if (value === undefined) {
        continue;
      }
      const domain = `${constraint.topologyKey}=${value}`;
      score += view.domainCountValue(pod.owner, constraint.topologyKey, domain);
      score += pendingDomainCounts.get(pod.owner)?.get(constraint.topologyKey)?.get(domain) ?? 0;
    }
    if (!best || score < best.score || (score === best.score && nodeKey < best.nodeKey)) {
      best = { nodeKey, score };
    }
  }
  return best?.nodeKey ?? null;
}

export class Scheduler {
  constructor(engine, options = {}) {
    this.engine = engine;
    this.clock = options.clock;
    this.recorder = new Recorder();
    this.bindings = new BoundedStore(LIMITS.RESERVATIONS, 'bindings');
    this.pendingCpuByNode = new Map();
    this.pendingMemByNode = new Map();
    this.pendingDomainCounts = new Map();
    this.pendingPods = [];
    this.pendingReservations = [];
  }

  now() {
    return this.clock ? this.clock.now() : globalThis.performance.now();
  }

  schedule(pod) {
    const started = this.now();
    try {
      const view = this.engine.view;
      const targetKey = fastPick(view, pod, this.pendingCpuByNode, this.pendingMemByNode, this.pendingDomainCounts);
      if (!targetKey) {
        throw new SchedulingError('UNSCHEDULABLE', `no feasible node for pod ${pod.uid}`);
      }
      const bound = { ...pod, nodeKey: targetKey, phase: 'pending', ready: false };
      const reservation = makeReservation({
        epoch: view.epoch,
        planId: `sched-${view.version}-${pod.uid}`,
        podUid: bound.uid,
        owner: bound.owner,
        nodeKey: targetKey,
        resources: bound.requests,
      });
      this.pendingPods.push(bound);
      this.pendingReservations.push(reservation);
      this.pendingCpuByNode.set(targetKey, (this.pendingCpuByNode.get(targetKey) ?? 0) + pod.requests.cpu);
      this.pendingMemByNode.set(targetKey, (this.pendingMemByNode.get(targetKey) ?? 0) + pod.requests.mem);
      for (const constraint of pod.spread) {
        const node = view.node(targetKey);
        const value = node?.labels?.[constraint.topologyKey];
        if (value === undefined) {
          continue;
        }
        if (!this.pendingDomainCounts.has(pod.owner)) {
          this.pendingDomainCounts.set(pod.owner, new Map());
        }
        const ownerDelta = this.pendingDomainCounts.get(pod.owner);
        if (!ownerDelta.has(constraint.topologyKey)) {
          ownerDelta.set(constraint.topologyKey, new Map());
        }
        const delta = ownerDelta.get(constraint.topologyKey);
        const domain = `${constraint.topologyKey}=${value}`;
        delta.set(domain, (delta.get(domain) ?? 0) + 1);
      }
      this.bindings.set(reservation.id, { reservationId: reservation.id, podUid: bound.uid, nodeKey: targetKey });
      this.recorder.record(this.now() - started, 'scheduled');
      return { pod: bound, nodeKey: targetKey, reservationId: reservation.id };
    } catch (error) {
      this.recorder.record(this.now() - started, error.code ?? 'error');
      throw error;
    }
  }

  flush() {
    if (this.pendingPods.length === 0 && this.pendingReservations.length === 0) {
      return this.engine.view;
    }
    const view = this.engine.view;
    this.engine.version += 1;
    const nextView = new View({
      version: this.engine.version,
      epoch: view.epoch,
      nodes: view.nodes,
      pods: [...view.pods, ...this.pendingPods],
      reservations: [...view.reservations, ...this.pendingReservations],
      committedAt: this.now(),
    });
    const validation = validateView(nextView, this.engine.baseline ?? null, {
      affectedAZs: this.engine.affectedAZs,
      intents: [],
      previousView: view,
      desiredReplicas: this.engine.desiredReplicas,
      availabilityExemptOwners: new Set(this.pendingPods.map((pod) => pod.owner)),
    });
    if (!validation.ok) {
      throw new SchedulingError('COMMIT_REJECTED', validation.violations[0]?.message ?? 'scheduling commit rejected');
    }
    this.engine.store.commit(nextView);
    this.engine.reindexCaches();
    this.resetPending();
    return nextView;
  }

  resetPending() {
    this.pendingPods = [];
    this.pendingReservations = [];
    this.pendingCpuByNode.clear();
    this.pendingMemByNode.clear();
    this.pendingDomainCounts.clear();
  }

  bindReady(podUid) {
    this.flush();
    const view = this.engine.view;
    const pods = view.pods.map((pod) =>
      pod.uid === podUid ? { ...pod, phase: 'running', ready: true, lastSettledAt: this.now() } : pod,
    );
    const reservations = view.reservations.map((reservation) =>
      reservation.podUid === podUid ? { ...reservation, state: 'released' } : reservation,
    );
    this.engine.version += 1;
    const nextView = new View({
      version: this.engine.version,
      epoch: view.epoch,
      nodes: view.nodes,
      pods,
      reservations,
      committedAt: this.now(),
    });
    this.engine.store.commit(nextView);
    this.engine.reindexCaches();
    return nextView;
  }
}

export function compareSchedulingPerformance(baselineRecorder, stressedRecorder, options = {}) {
  const baselineThroughput = options.baselineThroughput ?? baselineRecorder.throughput(options.durationMs ?? 1);
  const stressedThroughput = stressedRecorder.throughput(options.durationMs ?? 1);
  const throughputRatio = baselineThroughput === 0 ? 1 : stressedThroughput / baselineThroughput;
  const p99Ratio = baselineRecorder.p99 === 0 ? 1 : stressedRecorder.p99 / baselineRecorder.p99;
  return {
    baselineThroughput,
    stressedThroughput,
    throughputRatio,
    baselineP99: baselineRecorder.p99,
    stressedP99: stressedRecorder.p99,
    p99Ratio,
    throughputOk: throughputRatio >= LIMITS.MIN_THROUGHPUT_RATIO,
    p99Ok: p99Ratio <= LIMITS.MAX_P99_LATENCY_RATIO,
  };
}
