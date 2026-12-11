let counter = 0;

export function uniqueId(prefix) {
  counter += 1;
  return `${prefix}-${counter.toString(36)}${Math.random().toString(36).slice(2, 7)}`;
}

export function nodeKeyOf(node) {
  return `${node.uid}#g${node.generation}`;
}

export function makeNode(init = {}) {
  return {
    uid: init.uid ?? uniqueId('node'),
    generation: init.generation ?? 1,
    name: init.name ?? uniqueId('n'),
    labels: { az: init.az ?? init.labels?.az ?? 'unknown', ...(init.labels ?? {}) },
    allocatable: {
      cpu: init.allocatable?.cpu ?? 8,
      mem: init.allocatable?.mem ?? 16,
    },
    ready: init.ready ?? true,
    state: init.state ?? 'live',
    joinedAt: init.joinedAt ?? 0,
  };
}

export function makePod(init = {}) {
  return {
    uid: init.uid ?? uniqueId('pod'),
    owner: init.owner,
    name: init.name ?? init.uid ?? uniqueId('p'),
    generation: init.generation ?? 1,
    requests: {
      cpu: init.requests?.cpu ?? 1,
      mem: init.requests?.mem ?? 1,
    },
    localVolumes: (init.localVolumes ?? []).map((volume) => ({ ...volume })),
    spread: (init.spread ?? []).map((constraint) => ({ ...constraint })),
    nodeKey: init.nodeKey ?? null,
    phase: init.phase ?? 'pending',
    ready: init.ready ?? false,
    migrationCount: init.migrationCount ?? 0,
    lastSettledAt: init.lastSettledAt ?? 0,
    createdAt: init.createdAt ?? 0,
  };
}

export function makeLocalVolume(nodeUID) {
  return { uid: uniqueId('vol'), nodeUID };
}

export function makeReservation({ epoch, planId, podUid, owner, nodeKey, resources }) {
  return {
    id: uniqueId('res'),
    epoch,
    planId,
    podUid,
    owner,
    nodeKey,
    resources: { cpu: resources.cpu || 0, mem: resources.mem || 0 },
    state: 'held',
  };
}

export function clonePod(pod) {
  return {
    ...pod,
    requests: { ...pod.requests },
    localVolumes: pod.localVolumes.map((volume) => ({ ...volume })),
    spread: pod.spread.map((constraint) => ({ ...constraint })),
  };
}

export function cloneNode(node) {
  return {
    ...node,
    labels: { ...node.labels },
    allocatable: { ...node.allocatable },
  };
}
