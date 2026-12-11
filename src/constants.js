export const LIMITS = Object.freeze({
  CONVERGENCE_MS: 5_000,
  MAX_CAPACITY_DIP_RATIO: 0.1,
  MIN_THROUGHPUT_RATIO: 0.8,
  MAX_P99_LATENCY_RATIO: 1.15,
  VIEW_HISTORY: 128,
  NODE_TOMBSTONES: 4096,
  RESERVATIONS: 8192,
  MIGRATION_LEDGER: 8192,
  PLAN_LEDGER: 4096,
  POD_CACHE: 16384,
  NODE_CACHE: 4096,
  MAX_TICKS: 1000,
});

export function maxUnavailableFor(totalReplicas, ratio = LIMITS.MAX_CAPACITY_DIP_RATIO) {
  return Math.max(1, Math.ceil(totalReplicas * ratio));
}
