import test from 'node:test';
import assert from 'node:assert/strict';
import { makeNode, makePod, nodeKeyOf } from '../src/model.js';
import { View, ViewStore } from '../src/view.js';

function buildView(overrides = {}) {
  const nodes = overrides.nodes ?? [
    makeNode({ uid: 'n1', az: 'az-a', labels: { az: 'az-a' } }),
    makeNode({ uid: 'n2', az: 'az-b', labels: { az: 'az-b' } }),
  ];
  const pods = overrides.pods ?? [
    makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(nodes[0]), phase: 'running', ready: true }),
    makePod({ uid: 'p2', owner: 'w', nodeKey: nodeKeyOf(nodes[1]), phase: 'running', ready: true }),
  ];
  return new View({
    version: overrides.version ?? 1,
    epoch: 1,
    nodes,
    pods,
    reservations: overrides.reservations ?? [],
    committedAt: 0,
  });
}

test('View rejects duplicate live node identities (generation double-count guard)', () => {
  const first = makeNode({ uid: 'n1', generation: 1, az: 'az-a' });
  const recycled = makeNode({ uid: 'n1', generation: 1, az: 'az-a' });
  assert.throws(() => buildView({ nodes: [first, recycled] }), /duplicate live node identity/);
});

test('two generations of the same node uid coexist only when one is tombstoned', () => {
  const oldNode = makeNode({ uid: 'n1', generation: 1, az: 'az-a' });
  oldNode.state = 'tombstone';
  const newNode = makeNode({ uid: 'n1', generation: 2, az: 'az-a' });
  const view = buildView({ nodes: [oldNode, newNode], pods: [] });
  assert.equal(view.node(nodeKeyOf(newNode)).generation, 2);
});

test('domain counts and maxSkew derive from the same committed view', () => {
  const view = buildView();
  assert.deepEqual(Object.fromEntries(view.domainCounts('w', 'az')), { 'az=az-a': 1, 'az=az-b': 1 });
  assert.equal(view.maxSkew('w', { topologyKey: 'az' }), 0);
});

test('free capacity subtracts reservations so capacity cannot be double-booked', () => {
  const node = makeNode({ uid: 'n1', az: 'az-a', allocatable: { cpu: 4, mem: 4 } });
  const pod = makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(node), phase: 'running', ready: true, requests: { cpu: 2, mem: 2 } });
  const reservation = {
    id: 'r1', epoch: 1, planId: 'plan', podUid: 'p2', owner: 'w',
    nodeKey: nodeKeyOf(node), resources: { cpu: 1, mem: 1 }, state: 'held',
  };
  const view = new View({ version: 1, epoch: 1, nodes: [node], pods: [pod], reservations: [reservation], committedAt: 0 });
  assert.deepEqual(view.freeOn(nodeKeyOf(node)), { cpu: 1, mem: 1 });
});

test('ViewStore rejects stale commits and bounds history', () => {
  const store = new ViewStore({ historyCapacity: 2 });
  const first = buildView({ version: 1 });
  store.commit(first);
  assert.throws(() => store.commit(buildView({ version: 1 })), /stale commit/);
  store.commit(buildView({ version: 2 }));
  store.commit(buildView({ version: 3 }));
  assert.equal(store.history.size, 2);
  assert.equal(store.currentView.version, 3);
});
