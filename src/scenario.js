import { FakeClock } from './clock.js';
import { LIMITS, maxUnavailableFor } from './constants.js';
import { Engine } from './engine.js';
import { makeLocalVolume, makeNode, makePod, nodeKeyOf } from './model.js';
import { Scheduler } from './scheduler.js';
import { validateView } from './validator.js';
import { View } from './view.js';

const AZS = ['az-a', 'az-b', 'az-c'];

export function buildCluster() {
  const nodes = [];
  for (const az of AZS) {
    for (let index = 0; index < 2; index += 1) {
      nodes.push(
        makeNode({
          uid: `${az}-n${index}`,
          name: `${az}-n${index}`,
          az,
          labels: { az, zone: az, role: index === 0 ? 'worker' : 'edge' },
        }),
      );
    }
  }

  const pods = [];
  const spread = [{ topologyKey: 'az', maxSkew: 1, minDomains: 3 }];

  const statelessLayout = [
    ['az-a-n0', 3],
    ['az-a-n1', 2],
    ['az-b-n0', 1],
    ['az-c-n0', 0],
  ];
  let replicaIndex = 0;
  for (const [nodeUID, count] of statelessLayout) {
    for (let index = 0; index < count; index += 1) {
      replicaIndex += 1;
      pods.push(
        makePod({
          uid: `stateless-${replicaIndex}`,
          name: `stateless-${replicaIndex}`,
          owner: 'deploy/stateless',
          nodeKey: `${nodeUID}#g1`,
          phase: 'running',
          ready: true,
          spread,
          createdAt: 0,
        }),
      );
    }
  }

  const statefulNode = nodes.find((node) => node.uid === 'az-b-n1');
  for (let index = 1; index <= 2; index += 1) {
    pods.push(
      makePod({
        uid: `stateful-${index}`,
        name: `stateful-${index}`,
        owner: 'statefulset/db',
        nodeKey: nodeKeyOf(statefulNode),
        phase: 'running',
        ready: true,
        localVolumes: [makeLocalVolume(statefulNode.uid)],
        spread: [],
        createdAt: 0,
      }),
    );
  }

  const singletonNode = nodes.find((node) => node.uid === 'az-c-n1');
  pods.push(
    makePod({
      uid: 'singleton-1',
      name: 'singleton-1',
      owner: 'deploy/singleton',
      nodeKey: nodeKeyOf(singletonNode),
      phase: 'running',
      ready: true,
      spread: [{ topologyKey: 'az', maxSkew: 1, minDomains: 1 }],
      createdAt: 0,
    }),
  );

  const view = new View({
    version: 1,
    epoch: 1,
    nodes,
    pods,
    reservations: [],
    committedAt: 0,
  });

  const desiredReplicas = new Map([
    ['deploy/stateless', 6],
    ['statefulset/db', 2],
    ['deploy/singleton', 1],
  ]);
  return { view, nodes, pods, desiredReplicas, azs: [...AZS] };
}

export function buildIntents(nodes) {
  const callbackNode = {
    ...makeNode({
      uid: 'az-a-n1',
      name: 'az-a-n1',
      generation: 2,
      az: 'az-a',
      labels: { az: 'az-a', zone: 'az-a', role: 'edge' },
    }),
  };
  return [
    {
      type: 'scaleDown',
      nodeKey: nodeKeyOf(nodes.find((node) => node.uid === 'az-b-n0')),
      at: 1,
    },
    {
      type: 'nodeCallback',
      node: callbackNode,
      at: 2,
      reattach: new Set(),
    },
    {
      type: 'rollingUpdate',
      owner: 'deploy/stateless',
      targetGeneration: 2,
      at: 3,
    },
    {
      type: 'rebalance',
      at: 4,
    },
  ];
}

function azDistribution(view, owner) {
  const distribution = new Map();
  for (const pod of view.podsOf(owner)) {
    if (!pod.nodeKey) {
      continue;
    }
    const node = view.node(pod.nodeKey);
    if (!node) {
      continue;
    }
    distribution.set(node.labels.az, (distribution.get(node.labels.az) ?? 0) + 1);
  }
  return distribution;
}

export function runScenario(options = {}) {
  const cluster = buildCluster();
  const clock = new FakeClock(0);
  const engine = new Engine(cluster.view, {
    clock,
    desiredReplicas: cluster.desiredReplicas,
    tickMs: options.tickMs ?? 250,
  });
  engine.setBaseline(cluster.view);
  const scheduler = new Scheduler(engine, { clock });
  const intents = buildIntents(cluster.nodes);
  engine.submit(intents);

  const azSnapshots = new Map();
  for (const az of cluster.azs) {
    azSnapshots.set(az, [azDistribution(cluster.view, 'deploy/stateless').get(az) ?? 0]);
  }

  const result = engine.runToConvergence();

  const finalView = engine.view;
  const finalDistribution = azDistribution(finalView, 'deploy/stateless');
  for (const [az, values] of azSnapshots) {
    values.push(finalDistribution.get(az) ?? 0);
  }

  const migrationCounts = finalView.pods
    .filter((pod) => pod.owner === 'deploy/stateless')
    .map((pod) => ({ uid: pod.uid, migrationCount: pod.migrationCount }));

  const memory = {
    viewHistory: { size: engine.store.history.size, capacity: engine.store.history.capacity },
    tombstones: { size: engine.store.tombstones.size, capacity: engine.store.tombstones.capacity },
    migrationLedger: { size: engine.migrationLedger.size, capacity: engine.migrationLedger.capacity },
    planLedger: { size: engine.planLedger.size, capacity: engine.planLedger.capacity },
    podCache: { size: engine.podCache.size, capacity: engine.podCache.capacity },
    nodeCache: { size: engine.nodeCache.size, capacity: engine.nodeCache.capacity },
    reservationStore: { size: engine.reservationStore.size, capacity: engine.reservationStore.capacity },
  };

  const maxSkew = finalView.maxSkew('deploy/stateless', { topologyKey: 'az' });
  const stateful = finalView.podsOf('statefulset/db');
  const stickyHeld = stateful.every((pod) => {
    const node = finalView.node(pod.nodeKey);
    return node && node.uid === pod.localVolumes[0].nodeUID;
  });

  const finalValidation = validateView(finalView, cluster.view, {
    affectedAZs: engine.affectedAZs,
    intents,
    previousView: cluster.view,
    desiredReplicas: cluster.desiredReplicas,
  });

  return {
    engine,
    scheduler,
    clock,
    cluster,
    intents,
    result,
    finalView,
    finalValidation,
    maxSkew,
    stickyHeld,
    migrationCounts,
    azSnapshots: Object.fromEntries(azSnapshots),
    memory,
    unavailableBudget: {
      stateless: maxUnavailableFor(cluster.desiredReplicas.get('deploy/stateless')),
      stateful: maxUnavailableFor(cluster.desiredReplicas.get('statefulset/db')),
      singleton: maxUnavailableFor(cluster.desiredReplicas.get('deploy/singleton')),
    },
    limits: LIMITS,
  };
}
