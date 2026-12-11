import { LIMITS, maxUnavailableFor } from './constants.js';
import { nodeKeyOf } from './model.js';

function violation(code, message, context = {}) {
  return { severity: 'error', code, message, context };
}

function warning(code, message, context = {}) {
  return { severity: 'warning', code, message, context };
}

export function validateView(view, baseline, options = {}) {
  const violations = [];
  const warnings = [];
  const affectedAZs = options.affectedAZs ?? new Set();
  const intents = options.intents ?? [];
  const prev = options.previousView ?? null;
  const desiredReplicas = options.desiredReplicas ?? new Map();
  const migrating = options.migrating ?? new Map();
  const allowedStickyMove = new Map();
  for (const intent of intents) {
    if (intent.type === 'nodeCallback' && intent.podUid) {
      allowedStickyMove.set(intent.podUid, intent.nodeKey);
    }
  }
  const availabilityExemptOwners = options.availabilityExemptOwners ?? new Set();

  const liveNodeUIDs = new Map();
  for (const node of view.nodes) {
    if (node.state === 'tombstone') {
      continue;
    }
    const key = nodeKeyOf(node);
    if (liveNodeUIDs.has(node.uid)) {
      violations.push(
        violation('NODE_GENERATION_DOUBLE_COUNT', `node uid ${node.uid} exists in multiple live generations`, {
          first: liveNodeUIDs.get(node.uid),
          duplicate: key,
        }),
      );
    } else {
      liveNodeUIDs.set(node.uid, key);
    }
  }

  const seenPods = new Set();
  const seenReservations = new Set();
  for (const pod of view.pods) {
    if (seenPods.has(pod.uid)) {
      violations.push(violation('POD_DOUBLE_COUNT', `pod ${pod.uid} appears more than once in the committed view`));
      continue;
    }
    seenPods.add(pod.uid);

    const inFlightMigration = migrating.get(pod.uid);
    if (pod.nodeKey && !view.node(pod.nodeKey) && pod.phase !== 'pending' && !inFlightMigration) {
      violations.push(
        violation('ORPHAN_POD', `pod ${pod.uid} references missing node ${pod.nodeKey}`, { podUid: pod.uid }),
      );
    }
    if (inFlightMigration && !view.node(inFlightMigration.targetKey)) {
      violations.push(
        violation('MIGRATION_TARGET_MISSING', `in-flight pod ${pod.uid} lost target ${inFlightMigration.targetKey}`),
      );
    }

    if (pod.localVolumes.length > 0) {
      const attachedUID = pod.localVolumes[0].nodeUID;
      const currentNode = pod.nodeKey ? view.node(pod.nodeKey) : null;
      if (currentNode && currentNode.uid !== attachedUID) {
        const allowed = allowedStickyMove.get(pod.uid);
        if (allowed !== pod.nodeKey) {
          violations.push(
            violation(
              'LOCAL_VOLUME_DETACHED',
              `pod ${pod.uid} with local volume moved from node uid ${attachedUID} to ${currentNode.uid}`,
              { podUid: pod.uid },
            ),
          );
        }
      }
    }

    if (pod.phase === 'pending') {
      const hasReservation = view.reservations.some(
        (reservation) => reservation.state === 'held' && reservation.podUid === pod.uid,
      );
      if (pod.nodeKey) {
        const node = view.node(pod.nodeKey);
        const free = node ? view.freeOn(pod.nodeKey) : null;
        if (!node || !free || free.cpu < pod.requests.cpu || free.mem < pod.requests.mem) {
          if (!hasReservation) {
            violations.push(
              violation('UNSCHEDULABLE_POD', `pending pod ${pod.uid} has no feasible capacity or reservation`, {
                podUid: pod.uid,
              }),
            );
          }
        }
      } else if (!hasReservation) {
        violations.push(
          violation('UNSCHEDULABLE_POD', `unbound pending pod ${pod.uid} has no reservation`, { podUid: pod.uid }),
        );
      }
    }
  }

  for (const reservation of view.reservations) {
    if (seenReservations.has(reservation.id)) {
      violations.push(
        violation('RESERVATION_DOUBLE_COUNT', `reservation ${reservation.id} appears more than once`),
      );
      continue;
    }
    seenReservations.add(reservation.id);
    if (reservation.epoch > view.epoch) {
      violations.push(
        violation('RESERVATION_FUTURE_EPOCH', `reservation ${reservation.id} references future epoch`, {
          reservationEpoch: reservation.epoch,
          viewEpoch: view.epoch,
        }),
      );
    }
  }

  for (const [nodeKey, node] of view.nodeByKey) {
    const used = view.usedOn(nodeKey);
    let reservedCpu = 0;
    let reservedMem = 0;
    for (const reservation of view.reservationsOn(nodeKey)) {
      reservedCpu += reservation.resources.cpu;
      reservedMem += reservation.resources.mem;
    }
    if (used.cpu + reservedCpu > node.allocatable.cpu + 1e-9 || used.mem + reservedMem > node.allocatable.mem + 1e-9) {
      violations.push(
        violation('CAPACITY_OVERCOMMIT', `node ${nodeKey} allocations exceed its allocatable capacity`, {
          used,
          reservedCpu,
          reservedMem,
          allocatable: node.allocatable,
        }),
      );
    }
  }

  for (const owner of view.podsByOwner.keys()) {
    const pods = view.podsOf(owner);
    const desired = desiredReplicas.get(owner) ?? pods.length;
    const runnable = pods.filter((pod) => {
      if (pod.phase === 'running' && pod.ready) {
        return true;
      }
      if (pod.phase === 'pending') {
        return view.reservations.some(
          (reservation) => reservation.state === 'held' && reservation.podUid === pod.uid,
        );
      }
      return false;
    }).length;
    if (desired > 0 && runnable === 0) {
      violations.push(
        violation('NO_RUNNABLE_REPLICA', `workload ${owner} has zero runnable replicas`, { owner, desired }),
      );
    }
    const maxUnavailable = maxUnavailableFor(desired);
    const scopedPods = availabilityExemptOwners.has(owner)
      ? pods.filter((pod) => pod.phase === 'running' && pod.ready)
      : pods;
    const unavailable = scopedPods.filter((pod) => {
      if (pod.phase === 'running' && pod.ready) {
        return false;
      }
      if (migrating.has(pod.uid) && pod.phase === 'running') {
        return false;
      }
      return true;
    }).length;
    if (unavailable > maxUnavailable) {
      violations.push(
        violation('AVAILABILITY_BUDGET_BREACH', `workload ${owner} unavailable ${unavailable} > budget ${maxUnavailable}`, {
          owner,
          unavailable,
          maxUnavailable,
        }),
      );
    }

    for (const pod of pods) {
      for (const constraint of pod.spread) {
        if (constraint.minDomains && view.domainCounts(owner, constraint.topologyKey).size < constraint.minDomains) {
          warnings.push(
            warning('MIN_DOMAINS_UNMET', `workload ${owner} underfills minDomains for ${constraint.topologyKey}`),
          );
        }
      }
    }
  }

  if (baseline) {
    const baselineReady = baseline.pods.filter((pod) => pod.phase === 'running' && pod.ready).length;
    const readyNow = view.pods.filter((pod) => pod.phase === 'running' && pod.ready).length;
    const dip = baselineReady - readyNow;
    const allowed = maxUnavailableFor(baselineReady);
    if (dip > allowed) {
      violations.push(
        violation('CAPACITY_DIP_BUDGET_BREACH', `ready replica dip ${dip} exceeds budget ${allowed}`, {
          dip,
          allowed,
        }),
      );
    }
  }

  if (prev) {
    for (const pod of view.pods) {
      const oldPod = prev.pods.find((candidate) => candidate.uid === pod.uid);
      if (oldPod && oldPod.nodeKey && pod.nodeKey && oldPod.nodeKey !== pod.nodeKey) {
        const oldNode = prev.node(oldPod.nodeKey);
        const newNode = view.node(pod.nodeKey);
        if (oldNode && newNode && !affectedAZs.has(oldNode.labels.az)) {
          violations.push(
            violation('UNAFFECTED_AZ_MUTATION', `pod ${pod.uid} migrated out of untouched az ${oldNode.labels.az}`),
          );
        }
      }
    }
  }

  return {
    ok: violations.length === 0,
    violations,
    warnings,
  };
}

export function assertMemoryLimits(state) {
  const breaches = [];
  for (const [name, store] of Object.entries(state)) {
    if (store && typeof store.size === 'number' && store.capacity && store.size > store.capacity) {
      breaches.push({ name, size: store.size, capacity: store.capacity });
    }
  }
  if (breaches.length > 0) {
    throw new Error(`memory limit breach: ${JSON.stringify(breaches)}`);
  }
  return breaches;
}

export { LIMITS };
