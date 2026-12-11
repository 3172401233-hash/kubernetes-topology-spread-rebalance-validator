import { BoundedStore } from './bounded-store.js';
import { nodeKeyOf } from './model.js';

function buildIndex(nodes, pods, reservations) {
  const nodeByKey = new Map();
  const podsByNode = new Map();
  const podsByOwner = new Map();
  const reservationsByNode = new Map();
  const byTopology = new Map();
  const usedByNode = new Map();
  const ownerTopologyCounts = new Map();
  const spreadIndex = new Map();

  for (const node of nodes) {
    if (node.state === 'tombstone') {
      continue;
    }
    const key = nodeKeyOf(node);
    if (nodeByKey.has(key)) {
      throw new Error(`duplicate live node identity ${key}; generations must not be double-counted`);
    }
    nodeByKey.set(key, node);
    podsByNode.set(key, []);
    reservationsByNode.set(key, []);
    usedByNode.set(key, { cpu: 0, mem: 0 });
    for (const labelKey of Object.keys(node.labels)) {
      const domainKey = `${labelKey}=${node.labels[labelKey]}`;
      if (!byTopology.has(domainKey)) {
        byTopology.set(domainKey, new Set());
      }
      byTopology.get(domainKey).add(key);
    }
  }

  for (const pod of pods) {
    if (!podsByOwner.has(pod.owner)) {
      podsByOwner.set(pod.owner, []);
    }
    podsByOwner.get(pod.owner).push(pod);
    if (pod.nodeKey) {
      if (!podsByNode.has(pod.nodeKey)) {
        podsByNode.set(pod.nodeKey, []);
      }
      podsByNode.get(pod.nodeKey).push(pod);
      if (nodeByKey.has(pod.nodeKey)) {
        const used = usedByNode.get(pod.nodeKey);
        used.cpu += pod.requests.cpu;
        used.mem += pod.requests.mem;
      }
    if (pod.nodeKey) {
      const placedNode = nodeByKey.get(pod.nodeKey);
      if (placedNode) {
        if (!ownerTopologyCounts.has(pod.owner)) {
          ownerTopologyCounts.set(pod.owner, new Map());
        }
        const ownerIndex = ownerTopologyCounts.get(pod.owner);
        for (const labelKey of Object.keys(placedNode.labels)) {
          const domain = `${labelKey}=${placedNode.labels[labelKey]}`;
          const compound = `${labelKey}:${domain}`;
          ownerIndex.set(compound, (ownerIndex.get(compound) ?? 0) + 1);
          if (!spreadIndex.has(pod.owner)) {
            spreadIndex.set(pod.owner, new Map());
          }
          const ownerSpread = spreadIndex.get(pod.owner);
          if (!ownerSpread.has(labelKey)) {
            ownerSpread.set(labelKey, new Map());
          }
          const domainIndex = ownerSpread.get(labelKey);
          domainIndex.set(domain, (domainIndex.get(domain) ?? 0) + 1);
        }
      }
    }
    }
  }

  for (const reservation of reservations) {
    if (reservation.state !== 'held') {
      continue;
    }
    if (!reservationsByNode.has(reservation.nodeKey)) {
      reservationsByNode.set(reservation.nodeKey, []);
    }
    reservationsByNode.get(reservation.nodeKey).push(reservation);
  }

  return {
    nodeByKey, podsByNode, podsByOwner, reservationsByNode, byTopology, usedByNode,
    ownerTopologyCounts, spreadIndex,
  };
}

export class View {
  constructor({ version, epoch, nodes, pods, reservations, committedAt }) {
    this.version = version;
    this.epoch = epoch;
    this.nodes = nodes;
    this.pods = pods;
    this.reservations = reservations;
    this.committedAt = committedAt;
    Object.assign(this, buildIndex(nodes, pods, reservations));
    Object.freeze(this);
  }

  node(nodeKey) {
    return this.nodeByKey.get(nodeKey);
  }

  podsOf(owner) {
    return this.podsByOwner.get(owner) ?? [];
  }

  readyPodsOf(owner) {
    return this.podsOf(owner).filter((pod) => pod.phase === 'running' && pod.ready);
  }

  domainKeys(labelKey) {
    const keys = new Set();
    for (const [domainKey, nodeKeys] of this.byTopology) {
      if (domainKey.startsWith(`${labelKey}=`)) {
        for (const nodeKey of nodeKeys) {
          keys.add(nodeKey);
        }
      }
    }
    return keys;
  }

  domainCounts(owner, labelKey) {
    const ownerIndex = this.ownerTopologyCounts.get(owner);
    if (!ownerIndex) {
      return new Map();
    }
    const counts = new Map();
    const prefix = `${labelKey}:`;
    for (const [compound, count] of ownerIndex) {
      if (compound.startsWith(prefix)) {
        counts.set(compound.slice(prefix.length), count);
      }
    }
    return counts;
  }

  domainCountValue(owner, topologyKey, domain) {
    return this.spreadIndex.get(owner)?.get(topologyKey)?.get(domain) ?? 0;
  }

  maxSkew(owner, constraint) {
    const counts = this.domainCounts(owner, constraint.topologyKey);
    if (counts.size === 0) {
      return 0;
    }
    const values = [...counts.values()];
    return Math.max(...values) - Math.min(...values);
  }

  reservationsOn(nodeKey) {
    return this.reservationsByNode.get(nodeKey) ?? [];
  }

  usedOn(nodeKey) {
    return this.usedByNode.get(nodeKey) ?? { cpu: 0, mem: 0 };
  }

  freeOn(nodeKey) {
    const node = this.node(nodeKey);
    if (!node || !node.ready) {
      return null;
    }
    const used = this.usedOn(nodeKey);
    let cpu = node.allocatable.cpu - used.cpu;
    let mem = node.allocatable.mem - used.mem;
    for (const reservation of this.reservationsOn(nodeKey)) {
      cpu -= reservation.resources.cpu;
      mem -= reservation.resources.mem;
    }
    return { cpu, mem };
  }

  feasibleNodes(pod, { excludeNodeKeys = new Set() } = {}) {
    const result = [];
    for (const [nodeKey, node] of this.nodeByKey) {
      if (excludeNodeKeys.has(nodeKey) || !node.ready) {
        continue;
      }
      const free = this.freeOn(nodeKey);
      if (!free) {
        continue;
      }
      if (free.cpu >= pod.requests.cpu && free.mem >= pod.requests.mem) {
        result.push(nodeKey);
      }
    }
    result.sort();
    return result;
  }

  spreadScore(pod, nodeKey, constraint) {
    const node = this.node(nodeKey);
    if (!node) {
      return Number.POSITIVE_INFINITY;
    }
    const domain = `${constraint.topologyKey}=${node.labels[constraint.topologyKey]}`;
    const counts = this.domainCounts(pod.owner, constraint.topologyKey);
    return counts.get(domain) ?? 0;
  }

  pickTarget(pod, { excludeNodeKeys = new Set() } = {}) {
    const feasible = this.feasibleNodes(pod, { excludeNodeKeys });
    if (feasible.length === 0) {
      return null;
    }
    const scored = feasible.map((nodeKey) => {
      const score = pod.spread.reduce(
        (total, constraint) => total + this.spreadScore(pod, nodeKey, constraint),
        0,
      );
      return { nodeKey, score };
    });
    scored.sort((left, right) => left.score - right.score || left.nodeKey.localeCompare(right.nodeKey));
    return scored[0].nodeKey;
  }
}

export class ViewStore {
  constructor({ historyCapacity = 128, tombstoneCapacity = 4096 } = {}) {
    this.history = new BoundedStore(historyCapacity, 'view-history');
    this.tombstones = new BoundedStore(tombstoneCapacity, 'node-tombstones');
    this.current = null;
  }

  get currentView() {
    return this.current;
  }

  rememberNode(node) {
    this.tombstones.set(node.uid, { uid: node.uid, generation: node.generation, nodeKey: nodeKeyOf(node) });
  }

  wasTombstoned(uid) {
    return this.tombstones.has(uid);
  }

  commit(view) {
    const previous = this.current;
    if (previous && view.version <= previous.version) {
      throw new Error(`stale commit rejected: view ${view.version} <= ${previous.version}`);
    }
    this.current = view;
    this.history.set(view.version, view);
    return view;
  }

  getView(version) {
    return this.history.get(version);
  }
}
