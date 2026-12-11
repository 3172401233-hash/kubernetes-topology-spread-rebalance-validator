import test from 'node:test';
import assert from 'node:assert/strict';
import { FakeClock } from '../src/clock.js';
import { LIMITS } from '../src/constants.js';
import { Engine } from '../src/engine.js';
import { makeLocalVolume, makeNode, makePod, nodeKeyOf } from '../src/model.js';
import { Scheduler } from '../src/scheduler.js';
import { View } from '../src/view.js';

function twoNodeCluster() {
  const nodes = [
    makeNode({ uid: 'n1', az: 'az-a', allocatable: { cpu: 8, mem: 8 } }),
    makeNode({ uid: 'n2', az: 'az-b', allocatable: { cpu: 8, mem: 8 } }),
  ];
  const pods = [
    makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(nodes[0]), phase: 'running', ready: true }),
    makePod({ uid: 'p2', owner: 'w', nodeKey: nodeKeyOf(nodes[0]), phase: 'running', ready: true }),
  ];
  const view = new View({ version: 1, epoch: 1, nodes, pods, reservations: [], committedAt: 0 });
  return { view, nodes };
}

test('failed scale-down fully rolls back and leaves the original view untouched', () => {
  const cluster = twoNodeCluster();
  const sticky = makePod({
    uid: 'sticky', owner: 'stateful', nodeKey: nodeKeyOf(cluster.nodes[0]),
    phase: 'running', ready: true, localVolumes: [makeLocalVolume('n1')],
  });
  cluster.view = new View({
    version: 1, epoch: 1, nodes: cluster.view.nodes,
    pods: [...cluster.view.pods, sticky], reservations: [], committedAt: 0,
  });
  const clock = new FakeClock(0);
  const engine = new Engine(cluster.view, { clock, desiredReplicas: new Map([['w', 2], ['stateful', 1]]) });
  const beforeVersion = engine.view.version;
  engine.submit([{ type: 'scaleDown', nodeKey: nodeKeyOf(cluster.nodes[0]), at: 1 }]);
  const outcome = engine.tick();
  assert.equal(outcome.rolledBack, true);
  assert.equal(engine.view.version, beforeVersion);
  assert.equal(engine.view.node(nodeKeyOf(cluster.nodes[0])).state, 'live');
  assert.ok(engine.blockedEvents.some((event) => event.code === 'LOCAL_VOLUME_PINNED'));
});

test('convergence completes within the 5 second SLO and every pod remains runnable', () => {
  const cluster = twoNodeCluster();
  const clock = new FakeClock(0);
  const engine = new Engine(cluster.view, { clock, desiredReplicas: new Map([['w', 2]]) });
  engine.setBaseline(cluster.view);
  engine.submit([{ type: 'scaleDown', nodeKey: nodeKeyOf(cluster.nodes[0]), at: 1 }]);
  const result = engine.runToConvergence();
  assert.ok(result.elapsed <= LIMITS.CONVERGENCE_MS);
  const finalValidation = engine.view.pods.every((pod) => pod.phase === 'running' && pod.ready);
  assert.equal(finalValidation, true);
});

test('a pod selected for migration cannot be double-planned by another intent', () => {
  const cluster = twoNodeCluster();
  const clock = new FakeClock(0);
  const engine = new Engine(cluster.view, { clock, desiredReplicas: new Map([['w', 2]]) });
  engine.setBaseline(cluster.view);
  engine.submit([
    { type: 'scaleDown', nodeKey: nodeKeyOf(cluster.nodes[0]), at: 1 },
    { type: 'rebalance', at: 2 },
    { type: 'rollingUpdate', owner: 'w', targetGeneration: 2, at: 3 },
  ]);
  engine.runToConvergence();
  const maxMigration = Math.max(...engine.view.pods.map((pod) => pod.migrationCount));
  assert.ok(maxMigration <= 1);
});

test('scheduler commits through the same view store and releases reservations on bind', () => {
  const cluster = twoNodeCluster();
  const engine = new Engine(cluster.view, { desiredReplicas: new Map([['w', 2]]) });
  const scheduler = new Scheduler(engine);
  const pod = makePod({ uid: 'new-1', owner: 'new-w', requests: { cpu: 1, mem: 1 } });
  const decision = scheduler.schedule(pod);
  scheduler.flush();
  assert.ok(engine.view.reservations.some((r) => r.id === decision.reservationId && r.state === 'held'));
  scheduler.bindReady('new-1');
  const bound = engine.view.pods.find((candidate) => candidate.uid === 'new-1');
  assert.equal(bound.ready, true);
  assert.equal(engine.view.reservations.find((r) => r.id === decision.reservationId).state, 'released');
});

test('all bounded stores stay within their declared capacities after a full scenario', () => {
  const cluster = twoNodeCluster();
  const clock = new FakeClock(0);
  const engine = new Engine(cluster.view, { clock, desiredReplicas: new Map([['w', 2]]) });
  engine.setBaseline(cluster.view);
  engine.submit([{ type: 'scaleDown', nodeKey: nodeKeyOf(cluster.nodes[0]), at: 1 }]);
  engine.runToConvergence();
  for (const store of [engine.migrationLedger, engine.planLedger, engine.podCache, engine.nodeCache, engine.reservationStore]) {
    assert.ok(store.size <= store.capacity, `${store.name} exceeded capacity`);
  }
});
