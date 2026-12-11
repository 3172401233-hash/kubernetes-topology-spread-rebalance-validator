import { BoundedStore } from './bounded-store.js';
import { LIMITS } from './constants.js';
import { nodeKeyOf } from './model.js';
import { plan } from './planner.js';
import { validateView } from './validator.js';
import { ViewStore } from './view.js';
import { WorkingView } from './working-view.js';

export class ConvergenceError extends Error {
  constructor(code, message, context = {}) {
    super(message);
    this.name = 'ConvergenceError';
    this.code = code;
    this.context = context;
  }
}

const RETRYABLE = new Set(['NO_FEASIBLE_CAPACITY', 'POD_INFLIGHT', 'NODE_NOT_FOUND']);

export class Engine {
  constructor(initialView, options = {}) {
    this.store = new ViewStore({
      historyCapacity: LIMITS.VIEW_HISTORY,
      tombstoneCapacity: LIMITS.NODE_TOMBSTONES,
    });
    this.store.commit(initialView);
    this.clock = options.clock;
    this.tickMs = options.tickMs ?? 250;
    this.cooldownMs = options.cooldownMs ?? LIMITS.CONVERGENCE_MS;
    this.migrationLedger = new BoundedStore(LIMITS.MIGRATION_LEDGER, 'migration-ledger');
    this.planLedger = new BoundedStore(LIMITS.PLAN_LEDGER, 'plan-ledger');
    this.podCache = new BoundedStore(LIMITS.POD_CACHE, 'pod-cache');
    this.nodeCache = new BoundedStore(LIMITS.NODE_CACHE, 'node-cache');
    this.reservationStore = new BoundedStore(LIMITS.RESERVATIONS, 'reservation-store');
    this.pendingIntents = [];
    this.failedIntents = [];
    this.settlements = [];
    this.inflight = new Set();
    this.desiredReplicas = new Map(options.desiredReplicas ?? []);
    this.affectedAZs = new Set(options.affectedAZs ?? []);
    this.ticks = 0;
    this.version = initialView.version;
    this.blockedEvents = [];
    this.reindexCaches();
  }

  get view() {
    return this.store.currentView;
  }

  reindexCaches() {
    for (const pod of this.view.pods) {
      this.podCache.set(pod.uid, pod);
    }
    for (const node of this.view.nodes) {
      this.nodeCache.set(nodeKeyOf(node), node);
    }
    for (const reservation of this.view.reservations) {
      this.reservationStore.set(reservation.id, reservation);
    }
  }

  migratingMap() {
    const migrating = new Map();
    for (const entry of this.migrationLedger.values()) {
      if (entry.state === 'inflight') {
        migrating.set(entry.podUid, { targetKey: entry.targetKey, sourceKey: entry.sourceKey });
      }
    }
    return migrating;
  }

  now() {
    return this.clock ? this.clock.now() : 0;
  }

  submit(intents) {
    for (const intent of intents) {
      const withMeta = {
        ...intent,
        id: intent.id ?? `intent-${this.pendingIntents.length + 1}-${Math.random().toString(36).slice(2, 7)}`,
        attempts: 0,
        at: intent.at ?? this.now(),
      };
      if (intent.type === 'scaleDown' || intent.type === 'nodeCallback' || intent.type === 'rollingUpdate') {
        const node = intent.node;
        if (node?.labels?.az) {
          this.affectedAZs.add(node.labels.az);
        }
        if (intent.nodeKey) {
          const current = this.view.node(intent.nodeKey);
          if (current) {
            this.affectedAZs.add(current.labels.az);
          }
        }
        if (intent.type === 'rollingUpdate') {
          for (const pod of this.view.podsOf(intent.owner)) {
            if (pod.nodeKey) {
              const nodeOfPod = this.view.node(pod.nodeKey);
              if (nodeOfPod) {
                this.affectedAZs.add(nodeOfPod.labels.az);
              }
            }
          }
        }
      }
      this.pendingIntents.push(withMeta);
    }
  }

  commitWorking(working, actions, blocked, intents) {
    this.version += 1;
    const nextView = working.toView({ committedAt: this.now(), version: this.version });
    const baseline = this.baseline ?? null;
    const migrating = this.migratingMap();
    for (const action of actions) {
      if (action.type === 'migrate' || action.type === 'surge' || action.type === 'reattach') {
        migrating.set(action.podUid, { targetKey: action.targetKey, sourceKey: action.sourceKey });
      }
    }
    const result = validateView(nextView, baseline, {
      affectedAZs: this.affectedAZs,
      intents,
      previousView: this.view,
      desiredReplicas: this.desiredReplicas,
      migrating,
    });
    if (!result.ok) {
      return { ok: false, result, rolledBack: true };
    }
    this.store.commit(nextView);
    for (const node of nextView.nodes.filter((candidate) => candidate.state === 'tombstone')) {
      this.store.rememberNode(node);
    }
    this.reindexCaches();
    const planId = actions[0]?.planId ?? `plan-${this.version}`;
    this.planLedger.set(planId, {
      planId,
      version: nextView.version,
      epoch: nextView.epoch,
      actionTypes: actions.map((action) => action.type),
      blocked,
      committedAt: nextView.committedAt,
    });
    for (const action of actions) {
      if (action.type === 'migrate' || action.type === 'surge' || action.type === 'reattach') {
        this.migrationLedger.set(`${action.planId}:${action.podUid}`, {
          ...action,
          state: 'inflight',
          submittedAt: this.now(),
        });
        this.inflight.add(action.podUid);
        this.settlements.push({ ...action, readyAt: this.now() + action.readyAfterMs });
      }
    }
    return { ok: true, result, view: nextView };
  }

  tick() {
    this.ticks += 1;
    if (this.clock && typeof this.clock.advance === 'function') {
      this.clock.advance(this.tickMs);
    }
    this.completeSettlements();
    if (this.pendingIntents.length === 0) {
      return { committed: false, blocked: [] };
    }
    const intents = this.pendingIntents;
    this.pendingIntents = [];
    for (const intent of intents) {
      intent.attempts += 1;
    }
    const output = plan(this.view, intents, {
      inflight: this.inflight,
      desiredReplicas: this.desiredReplicas,
      cooldownMs: this.cooldownMs,
      now: this.now(),
    });

    if (output.rolledBack) {
      const retry = [];
      for (const blocked of output.blocked) {
        this.blockedEvents.push({ ...blocked, at: this.now() });
        const intent = intents.find((candidate) => candidate.id === blocked.intentId);
        if (intent && RETRYABLE.has(blocked.code) && intent.attempts < 4) {
          retry.push(intent);
        } else if (intent) {
          this.failedIntents.push({ intent, reason: blocked });
        }
      }
      this.pendingIntents.unshift(...retry);
      return { committed: false, blocked: output.blocked, rolledBack: true };
    }

    const commit = this.commitWorking(output.working, output.actions, output.blocked, intents);
    if (!commit.ok) {
      this.pendingIntents.unshift(...intents);
      return { committed: false, blocked: commit.result.violations, rolledBack: true };
    }
    return { committed: true, blocked: [], actions: output.actions, view: commit.view };
  }

  completeSettlements() {
    const due = this.settlements.filter((settlement) => settlement.readyAt <= this.now());
    if (due.length === 0) {
      return [];
    }
    const remaining = this.settlements.filter((settlement) => settlement.readyAt > this.now());
    this.settlements = remaining;
    const working = new WorkingView(this.view);
    const completed = [];

    for (const settlement of due) {
      const pod = working.pod(settlement.podUid);
      if (settlement.type === 'migrate' || settlement.type === 'reattach') {
        if (!pod) {
          continue;
        }
        pod.nodeKey = settlement.targetKey;
        pod.phase = 'running';
        pod.ready = true;
        pod.migrationCount += 1;
        pod.lastSettledAt = this.now();
        working.releaseForPod(pod.uid);
      } else if (settlement.type === 'surge') {
        const surrogate = working.pod(settlement.surrogateUid);
        if (surrogate) {
          surrogate.phase = 'running';
          surrogate.ready = true;
          surrogate.nodeKey = settlement.targetKey;
          surrogate.lastSettledAt = this.now();
          working.releaseForPod(surrogate.uid);
        }
        if (pod) {
          working.pods = working.pods.filter((candidate) => candidate.uid !== pod.uid);
          working.releaseForPod(pod.uid);
        }
      }
      this.inflight.delete(settlement.podUid);
      const ledgerKey = `${settlement.planId}:${settlement.podUid}`;
      const ledgerEntry = this.migrationLedger.get(ledgerKey);
      if (ledgerEntry) {
        ledgerEntry.state = 'complete';
        ledgerEntry.completedAt = this.now();
      }
      completed.push(settlement);
    }

    this.version += 1;
    const nextView = working.toView({ committedAt: this.now(), version: this.version });
    const validation = validateView(nextView, this.baseline ?? null, {
      affectedAZs: this.affectedAZs,
      intents: [],
      previousView: this.view,
      desiredReplicas: this.desiredReplicas,
      migrating: new Map(),
    });
    if (!validation.ok) {
      this.settlements.unshift(...due);
      for (const settlement of due) {
        this.inflight.add(settlement.podUid);
      }
      throw new ConvergenceError('SETTLEMENT_VALIDATION_FAILED', validation.violations[0]?.message, {
        violations: validation.violations,
      });
    }
    this.store.commit(nextView);
    this.reindexCaches();
    if (completed.some((settlement) => settlement.type === 'migrate' || settlement.type === 'surge')) {
      this.pendingIntents.push({
        id: `auto-rebalance-${this.version}-${Math.random().toString(36).slice(2, 7)}`,
        type: 'rebalance',
        at: this.now(),
        attempts: 0,
      });
    }
    return completed;
  }

  setBaseline(view) {
    this.baseline = view;
  }

  runToConvergence() {
    const startedAt = this.now();
    let lastCommitted = true;
    while (this.pendingIntents.length > 0 || this.settlements.length > 0) {
      this.tick();
      if (this.ticks > LIMITS.MAX_TICKS) {
        throw new ConvergenceError(
          'MAX_TICKS_EXCEEDED',
          `did not converge within ${LIMITS.MAX_TICKS} ticks`,
          { pending: this.pendingIntents.length, settlements: this.settlements.length },
        );
      }
    }
    const elapsed = this.now() - startedAt;
    if (elapsed > LIMITS.CONVERGENCE_MS) {
      throw new ConvergenceError('CONVERGENCE_SLO_BREACH', `convergence took ${elapsed}ms`, { elapsed });
    }
    return {
      elapsed,
      ticks: this.ticks,
      failedIntents: this.failedIntents,
      blockedEvents: this.blockedEvents,
      view: this.view,
    };
  }
}
