import { LIMITS, maxUnavailableFor } from './constants.js';
import { makePod, nodeKeyOf, uniqueId } from './model.js';
import { WorkingView } from './working-view.js';

function indexOf(working) {
  return working.toView({ committedAt: 0, version: -1 });
}

function isSatisfied(view, pod) {
  return pod.spread.every((constraint) => view.maxSkew(pod.owner, constraint) <= constraint.maxSkew);
}

function wouldImprove(working, pod, targetKey) {
  const sourceKey = pod.nodeKey;
  pod.nodeKey = sourceKey;
  const baseView = indexOf(working);
  pod.nodeKey = targetKey;
  const probeView = indexOf(working);
  let improved = false;
  for (const constraint of pod.spread) {
    if (probeView.maxSkew(pod.owner, constraint) < baseView.maxSkew(pod.owner, constraint)) {
      improved = true;
    }
  }
  pod.nodeKey = sourceKey;
  return improved;
}

function unavailableCount(working, owner) {
  return working.podsOf(owner).filter((pod) => !(pod.phase === 'running' && pod.ready)).length;
}

function budgetHeadroom(working, owner, desiredReplicas) {
  const desired = desiredReplicas.get(owner) ?? working.podsOf(owner).length;
  return maxUnavailableFor(desired) - unavailableCount(working, owner);
}

function reserveOrBlock(working, pod, targetKey, planId, blocked, intent, view) {
  const capacity = view.freeOn(targetKey);
  if (!capacity || capacity.cpu < pod.requests.cpu || capacity.mem < pod.requests.mem) {
    blocked.push({
      intentId: intent.id,
      code: 'NO_FEASIBLE_CAPACITY',
      message: `target ${targetKey} cannot host pod ${pod.uid}`,
    });
    return null;
  }
  return working.holdReservation({ planId, pod, nodeKey: targetKey, resources: pod.requests });
}

function createMigration(working, pod, targetKey, planId, blocked, intent, ctx) {
  const { inflight, view, ownerHeadroom, desiredReplicas } = ctx;
  if (inflight.has(pod.uid)) {
    return false;
  }
  const reservation = reserveOrBlock(working, pod, targetKey, planId, blocked, intent, view);
  if (!reservation) {
    return false;
  }
  const owner = pod.owner;
  const headroom = ownerHeadroom.get(owner) ?? budgetHeadroom(working, owner, desiredReplicas);
  if (headroom <= 0) {
    working.releaseReservation(reservation.id);
    const surrogate = makePod({
      owner: pod.owner,
      name: `${pod.name}-surge`,
      generation: pod.generation + 1,
      requests: pod.requests,
      localVolumes: [],
      spread: pod.spread,
      phase: 'running',
      ready: true,
      createdAt: intent.at ?? 0,
    });
    surrogate.nodeKey = targetKey;
    working.pods.push(surrogate);
    const surrogateReservation = working.holdReservation({
      planId,
      pod: surrogate,
      nodeKey: targetKey,
      resources: surrogate.requests,
    });
    ctx.actions.push({
      type: 'surge',
      planId,
      podUid: pod.uid,
      surrogateUid: surrogate.uid,
      owner,
      sourceKey: pod.nodeKey,
      targetKey,
      reservationId: surrogateReservation.id,
      readyAfterMs: LIMITS.CONVERGENCE_MS / 5,
    });
    inflight.add(pod.uid);
    return true;
  }

  ctx.actions.push({
    type: 'migrate',
    planId,
    podUid: pod.uid,
    owner,
    sourceKey: pod.nodeKey,
    targetKey,
    reservationId: reservation.id,
    readyAfterMs: LIMITS.CONVERGENCE_MS / 5,
  });
  inflight.add(pod.uid);
  ownerHeadroom.set(owner, headroom - 1);
  return true;
}

function planNodeCallback(working, intent, ctx) {
  const { inflight } = ctx;
  const newNode = intent.node;
  const existing = working.nodeByUid(newNode.uid);
  const oldKey = existing ? nodeKeyOf(existing) : null;
  const residents = oldKey ? working.pods.filter((pod) => pod.nodeKey === oldKey) : [];
  const stickyResident = residents.find((pod) => pod.localVolumes.length > 0);
  if (stickyResident && !(intent.reattach && intent.reattach.has(stickyResident.uid))) {
    ctx.blocked.push({
      intentId: intent.id,
      code: 'LOCAL_VOLUME_PINNED',
      message: `sticky pod ${stickyResident.uid} cannot follow recycled node label without volume reattach`,
    });
    return false;
  }

  if (existing && nodeKeyOf(existing) !== nodeKeyOf(newNode)) {
    existing.state = 'tombstone';
    ctx.callbacks.tombstones.add(nodeKeyOf(existing));
  }
  if (!existing || nodeKeyOf(existing) !== nodeKeyOf(newNode)) {
    working.nodes.push({ ...newNode, state: 'live', ready: newNode.ready ?? true });
  } else {
    existing.labels = { ...newNode.labels };
    existing.ready = newNode.ready ?? true;
    existing.state = 'live';
  }

  ctx.view = indexOf(working);
  const planId = intent.planId ?? uniqueId('plan');
  const targetKey = nodeKeyOf(newNode);
  for (const pod of residents) {
    if (inflight.has(pod.uid)) {
      continue;
    }
    if (pod.localVolumes.length > 0) {
      ctx.actions.push({
        type: 'reattach',
        planId,
        podUid: pod.uid,
        owner: pod.owner,
        sourceKey: oldKey,
        targetKey,
        readyAfterMs: LIMITS.CONVERGENCE_MS / 5,
      });
      inflight.add(pod.uid);
      continue;
    }
    const planned = createMigration(working, pod, targetKey, planId, ctx.blocked, intent, ctx);
    if (!planned && ctx.blocked.some((entry) => entry.intentId === intent.id)) {
      return false;
    }
  }
  return true;
}

function planScaleDown(working, intent, ctx) {
  const { inflight } = ctx;
  const targetNode = working.nodeByKey(intent.nodeKey);
  if (!targetNode) {
    ctx.blocked.push({ intentId: intent.id, code: 'NODE_NOT_FOUND', message: `${intent.nodeKey} is not live` });
    return false;
  }
  const victims = working.pods.filter((pod) => pod.nodeKey === intent.nodeKey);
  const sticky = victims.find((pod) => pod.localVolumes.length > 0);
  if (sticky) {
    ctx.blocked.push({
      intentId: intent.id,
      code: 'LOCAL_VOLUME_PINNED',
      message: `node ${intent.nodeKey} still hosts local-volume pod ${sticky.uid}; scale-down aborted`,
    });
    return false;
  }
  if (victims.some((pod) => inflight.has(pod.uid))) {
    ctx.blocked.push({ intentId: intent.id, code: 'POD_INFLIGHT', message: 'victim pod already has a plan' });
    return false;
  }

  const planId = intent.planId ?? uniqueId('plan');
  for (const pod of victims) {
    const targetKey = ctx.view.pickTarget(pod, { excludeNodeKeys: new Set([intent.nodeKey]) });
    if (!targetKey) {
      ctx.blocked.push({ intentId: intent.id, code: 'NO_FEASIBLE_CAPACITY', message: `no target for pod ${pod.uid}` });
      return false;
    }
    const planned = createMigration(working, pod, targetKey, planId, ctx.blocked, intent, ctx);
    if (!planned) {
      return false;
    }
  }
  targetNode.state = 'tombstone';
  ctx.callbacks.tombstones.add(nodeKeyOf(targetNode));
  ctx.actions.push({ type: 'scaleDown', planId, nodeKey: intent.nodeKey });
  ctx.view = indexOf(working);
  return true;
}

function planRollingUpdate(working, intent, ctx) {
  const { inflight } = ctx;
  const planId = intent.planId ?? uniqueId('plan');
  const members = working
    .podsOf(intent.owner)
    .filter((pod) => pod.generation < intent.targetGeneration && pod.phase === 'running');
  for (const pod of members) {
    if (inflight.has(pod.uid)) {
      continue;
    }
    if (pod.localVolumes.length > 0) {
      ctx.blocked.push({
        intentId: intent.id,
        code: 'LOCAL_VOLUME_PINNED',
        message: `rolling update cannot move local-volume pod ${pod.uid}`,
      });
      return;
    }
    const headroom = ctx.ownerHeadroom.get(intent.owner) ?? budgetHeadroom(working, intent.owner, ctx.desiredReplicas);
    if (headroom <= 0) {
      break;
    }
    const targetKey = ctx.view.pickTarget(pod, { excludeNodeKeys: new Set([pod.nodeKey]) });
    if (!targetKey) {
      ctx.blocked.push({ intentId: intent.id, code: 'NO_FEASIBLE_CAPACITY', message: `no target for pod ${pod.uid}` });
      return;
    }
    createMigration(working, pod, targetKey, planId, ctx.blocked, intent, ctx);
  }
}

function planRebalance(working, intent, ctx) {
  const { inflight, cooldownMs, now } = ctx;
  const planId = intent.planId ?? uniqueId('plan');
  for (const pod of [...working.pods]) {
    if (pod.phase !== 'running' || !pod.ready || !pod.nodeKey) {
      continue;
    }
    if (pod.localVolumes.length > 0 || inflight.has(pod.uid)) {
      continue;
    }
    if (pod.migrationCount > 0 && now - pod.lastSettledAt < cooldownMs) {
      continue;
    }
    if (isSatisfied(ctx.view, pod)) {
      continue;
    }
    const targetKey = ctx.view.pickTarget(pod, { excludeNodeKeys: new Set([pod.nodeKey]) });
    if (!targetKey || !wouldImprove(working, pod, targetKey)) {
      continue;
    }
    const headroom = ctx.ownerHeadroom.get(pod.owner) ?? budgetHeadroom(working, pod.owner, ctx.desiredReplicas);
    if (headroom <= 0) {
      continue;
    }
    const planned = createMigration(working, pod, targetKey, planId, ctx.blocked, intent, ctx);
    if (planned) {
      ctx.view = indexOf(working);
    }
  }
}

export function plan(view, intents, context) {
  const working = new WorkingView(view);
  const ctx = {
    actions: [],
    blocked: [],
    callbacks: { tombstones: new Set() },
    inflight: new Set(context.inflight ?? []),
    desiredReplicas: context.desiredReplicas ?? new Map(),
    cooldownMs: context.cooldownMs ?? LIMITS.CONVERGENCE_MS,
    now: context.now ?? 0,
    view,
    ownerHeadroom: new Map(),
  };

  const ordered = [...intents].sort(
    (left, right) => (left.at ?? 0) - (right.at ?? 0) || left.id.localeCompare(right.id),
  );
  for (const intent of ordered.filter((candidate) => candidate.type === 'scaleDown')) {
    planScaleDown(working, intent, ctx);
  }
  ctx.view = indexOf(working);
  for (const intent of ordered.filter((candidate) => candidate.type === 'nodeCallback')) {
    planNodeCallback(working, intent, ctx);
  }
  ctx.view = indexOf(working);
  for (const intent of ordered.filter((candidate) => candidate.type === 'rollingUpdate')) {
    planRollingUpdate(working, intent, ctx);
  }
  ctx.view = indexOf(working);
  for (const intent of ordered.filter((candidate) => candidate.type === 'rebalance')) {
    planRebalance(working, intent, ctx);
  }

  if (ctx.blocked.length > 0) {
    return { working: null, actions: [], blocked: ctx.blocked, callbacks: ctx.callbacks, rolledBack: true };
  }
  return { working, actions: ctx.actions, blocked: ctx.blocked, callbacks: ctx.callbacks, rolledBack: false };
}
