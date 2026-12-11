import test from 'node:test';
import assert from 'node:assert/strict';
import { makeLocalVolume, makeNode, makePod, nodeKeyOf } from '../src/model.js';
import { validateView } from '../src/validator.js';
import { View } from '../src/view.js';

function viewOf(pods, nodes, reservations = []) {
  return new View({ version: 1, epoch: 1, nodes, pods, reservations, committedAt: 0 });
}

test('local-volume pod cannot move to a different node uid without reattach', () => {
  const source = makeNode({ uid: 'n1', az: 'az-a' });
  const target = makeNode({ uid: 'n2', az: 'az-b' });
  const pod = makePod({
    uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(target), phase: 'running', ready: true,
    localVolumes: [makeLocalVolume('n1')],
  });
  const result = validateView(viewOf([pod], [source, target]), null, { desiredReplicas: new Map([['w', 1]]) });
  assert.equal(result.ok, false);
  assert.ok(result.violations.some((v) => v.code === 'LOCAL_VOLUME_DETACHED'));
});

test('workload with zero runnable replicas is rejected', () => {
  const node = makeNode({ uid: 'n1', az: 'az-a' });
  const pod = makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(node), phase: 'pending', ready: false });
  const result = validateView(viewOf([pod], [node]), null, { desiredReplicas: new Map([['w', 1]]) });
  assert.ok(result.violations.some((v) => v.code === 'NO_RUNNABLE_REPLICA' || v.code === 'UNSCHEDULABLE_POD'));
});

test('pending pod with a held reservation is considered runnable', () => {
  const node = makeNode({ uid: 'n1', az: 'az-a', allocatable: { cpu: 4, mem: 4 } });
  const pod = makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(node), phase: 'pending', ready: false });
  const reservation = {
    id: 'r1', epoch: 1, planId: 'plan', podUid: 'p1', owner: 'w',
    nodeKey: nodeKeyOf(node), resources: { cpu: 1, mem: 1 }, state: 'held',
  };
  const result = validateView(viewOf([pod], [node], [reservation]), null, {
    desiredReplicas: new Map([['w', 1]]),
  });
  assert.equal(result.violations.some((v) => v.code === 'NO_RUNNABLE_REPLICA'), false);
});

test('capacity overcommit is rejected', () => {
  const node = makeNode({ uid: 'n1', az: 'az-a', allocatable: { cpu: 1, mem: 1 } });
  const pods = [
    makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(node), phase: 'running', ready: true, requests: { cpu: 1, mem: 1 } }),
    makePod({ uid: 'p2', owner: 'w', nodeKey: nodeKeyOf(node), phase: 'running', ready: true, requests: { cpu: 1, mem: 1 } }),
  ];
  const result = validateView(viewOf(pods, [node]), null, { desiredReplicas: new Map([['w', 2]]) });
  assert.ok(result.violations.some((v) => v.code === 'CAPACITY_OVERCOMMIT'));
});

test('pod migration out of an unaffected az is rejected', () => {
  const oldNode = makeNode({ uid: 'n1', az: 'az-a' });
  const newNode = makeNode({ uid: 'n2', az: 'az-b' });
  const previousPods = [makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(oldNode), phase: 'running', ready: true })];
  const nextPods = [makePod({ uid: 'p1', owner: 'w', nodeKey: nodeKeyOf(newNode), phase: 'running', ready: true })];
  const previous = viewOf(previousPods, [oldNode, newNode]);
  const next = viewOf(nextPods, [oldNode, newNode]);
  const result = validateView(next, null, {
    previousView: previous,
    affectedAZs: new Set(['az-c']),
    desiredReplicas: new Map([['w', 1]]),
  });
  assert.ok(result.violations.some((v) => v.code === 'UNAFFECTED_AZ_MUTATION'));
});

test('ready replica dip beyond 10 percent budget is rejected', () => {
  const node = makeNode({ uid: 'n1', az: 'az-a', allocatable: { cpu: 32, mem: 32 } });
  const baselinePods = Array.from({ length: 10 }, (_, index) =>
    makePod({ uid: `b${index}`, owner: 'w', nodeKey: nodeKeyOf(node), phase: 'running', ready: true }));
  const baseline = viewOf(baselinePods, [node]);
  const nextPods = Array.from({ length: 10 }, (_, index) =>
    makePod({
      uid: `b${index}`, owner: 'w', nodeKey: nodeKeyOf(node),
      phase: index < 8 ? 'running' : 'pending', ready: index < 8,
    }));
  const next = viewOf(nextPods, [node]);
  const result = validateView(next, baseline, { desiredReplicas: new Map([['w', 10]]) });
  assert.ok(result.violations.some((v) => v.code === 'CAPACITY_DIP_BUDGET_BREACH'));
});
