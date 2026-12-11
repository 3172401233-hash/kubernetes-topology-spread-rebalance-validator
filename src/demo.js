import { runBenchmark } from './benchmark.js';
import { LIMITS } from './constants.js';
import { runScenario } from './scenario.js';

function line(title) {
  console.log(`\n=== ${title} ===`);
}

const report = runScenario();

line('committed view / convergence');
console.log(`ticks=${report.result.ticks} elapsedMs=${report.result.elapsed} budgetMs=${LIMITS.CONVERGENCE_MS}`);
console.log(`finalViewVersion=${report.finalView.version} validationOk=${report.finalValidation.ok}`);
console.log(`violations=${JSON.stringify(report.finalValidation.violations)}`);
console.log(`warnings=${JSON.stringify(report.finalValidation.warnings)}`);

line('topology spread');
console.log(`maxSkew(az)=${report.maxSkew} limit=1`);
console.log(`azSnapshots=${JSON.stringify(report.azSnapshots)}`);
console.log(`migrationCounts=${JSON.stringify(report.migrationCounts)}`);

line('local volume pinning');
console.log(`stickyHeld=${report.stickyHeld}`);

line('availability budgets (max unavailable pods)');
console.log(JSON.stringify(report.unavailableBudget));

line('bounded memory');
console.log(JSON.stringify(report.memory, null, 2));

line('blocked intents (rolled back, no partial state)');
console.log(JSON.stringify(report.result.blockedEvents));
console.log(JSON.stringify(report.result.failedIntents.map((entry) => ({ intent: entry.intent.type, reason: entry.reason }))));

const bench = runBenchmark();
line('scheduler performance');
console.log(`baselineThroughput=${bench.baselineThroughput.toFixed(2)} pods/s`);
console.log(`stressedThroughput=${bench.stressedThroughput.toFixed(2)} pods/s`);
console.log(`throughputSteadyRatio=${bench.throughputSteadyRatio.toFixed(3)} required>=${LIMITS.MIN_THROUGHPUT_RATIO} ok=${bench.throughputOk}`);
console.log(`p99SteadyRatio=${bench.p99SteadyRatio.toFixed(3)} required<=${LIMITS.MAX_P99_LATENCY_RATIO} ok=${bench.p99Ok}`);
console.log(`roundP99Ratios=${bench.roundP99Ratios.map((value) => value.toFixed(2)).join(',')}`);
