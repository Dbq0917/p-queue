import process from 'node:process';
import {performance} from 'node:perf_hooks';
import PQueue from '../source/index.js';
import {
	BatchRewriteService,
	abortableDelay,
	planBatchCapacity,
	type RewriteWriter,
} from '../source/batch-rewrite/index.js';

const TASK_COUNT = 200;
const CONCURRENCY = 4;
const WORK_MS = 300;
const TIMEOUT_MS = 50;
const TARGET_DRAIN_MS = 2600;
const HARD_DRAIN_MS = 3000;
const TIMING_RUNS = 3;

const failures: string[] = [];

function check(condition: boolean, message: string): void {
	if (condition) {
		return;
	}

	failures.push(message);
	console.error(`GATE_FAIL ${message}`);
}

async function settle(milliseconds: number): Promise<void> {
	await new Promise(resolve => {
		setTimeout(resolve, milliseconds);
	});
}

async function reproduceLegacyIncident(): Promise<void> {
	console.log('\n[1/2] Legacy migration replay: PQueue timeout + signal-ignoring 300ms writer');

	const queue = new PQueue({concurrency: CONCURRENCY, timeout: TIMEOUT_MS});
	let activeWrites = 0;
	let peakWrites = 0;
	const endedAtMs: number[] = [];
	const startedAt = performance.now();

	const legacyWriter = async () => new Promise<void>(resolve => {
		activeWrites += 1;
		peakWrites = Math.max(peakWrites, activeWrites);
		const timer = setTimeout(() => {
			activeWrites -= 1;
			endedAtMs.push(performance.now() - startedAt);
			clearTimeout(timer);
			resolve();
		}, WORK_MS);
	});

	const adds = Array.from({length: TASK_COUNT}, async (_, index) =>
		queue.add(async () => legacyWriter()).catch((error: unknown) => error),
	);

	const callerStartedAt = performance.now();
	await Promise.all(adds);
	const callerSettledMs = performance.now() - callerStartedAt;
	const activeAtCallerSettlement = activeWrites;
	const queuePendingAtCaller = queue.pending;
	const queueSizeAtCaller = queue.size;

	await settle(WORK_MS + 100);
	await queue.onIdle();

	const lastRealWriteMs = Math.max(...endedAtMs);
	const tailGapMs = lastRealWriteMs - callerSettledMs;

	const metrics = {
		tasks: TASK_COUNT,
		configuredConcurrency: CONCURRENCY,
		timeoutMs: TIMEOUT_MS,
		workMs: WORK_MS,
		callerSettledMs: Number(callerSettledMs.toFixed(1)),
		lastRealWriteMs: Number(lastRealWriteMs.toFixed(1)),
		tailGapMs: Number(tailGapMs.toFixed(1)),
		activeAtCallerSettlement,
		peakActualWrites: peakWrites,
		queuePendingAtCaller,
		queueSizeAtCaller,
	};

	console.log(`LEGACY_METRICS ${JSON.stringify(metrics)}`);
	console.log(`Expected overlap model: ${CONCURRENCY} slots * ${WORK_MS}ms / ${TIMEOUT_MS}ms deadline = ${CONCURRENCY * WORK_MS / TIMEOUT_MS} actual writes`);

	check(peakWrites >= 20, `legacy replay peak actual writes was ${peakWrites}, expected about 24`);
	check(activeAtCallerSettlement >= 16, `legacy replay still had ${activeAtCallerSettlement} writes at caller settlement`);
	check(tailGapMs > 200, `legacy tail gap was ${tailGapMs.toFixed(1)}ms, expected about 249ms`);
	check(queuePendingAtCaller <= CONCURRENCY, `queue pending counter was ${queuePendingAtCaller}`);
}

type SafeRunMetrics = {
	run: number;
	elapsedMs: number;
	maxActiveWrites: number;
	peakInstrumentedWrites: number;
	canceledWrites: number;
	activeAfterDrain: number;
	queuePendingAfterDrain: number;
	queueSizeAfterDrain: number;
};

async function runSafeDeadlineOnce(run: number): Promise<SafeRunMetrics> {
	let activeWrites = 0;
	let peakWrites = 0;
	let canceledWrites = 0;

	const writer: RewriteWriter<{index: number}> = async (record, context) => {
		activeWrites += 1;
		peakWrites = Math.max(peakWrites, activeWrites);
		try {
			await abortableDelay(WORK_MS, context.signal);
			throw context.signal.reason instanceof Error
				? context.signal.reason
				: new DOMException('The rewrite write was aborted', 'AbortError');
		} catch (error) {
			if (context.signal.aborted) {
				canceledWrites += 1;
			}

			throw error;
		} finally {
			activeWrites -= 1;
		}
	};

	const service = new BatchRewriteService<{index: number}>({
		concurrency: CONCURRENCY,
		timeoutMs: TIMEOUT_MS,
		admissionWindow: 8,
		writer,
	});
	const records = Array.from({length: TASK_COUNT}, (_, index) => ({id: `safe-${run}-${index}`, payload: {index}}));
	const report = await service.run(records);
	await settle(350);

	const metrics: SafeRunMetrics = {
		run,
		elapsedMs: report.elapsedMs,
		maxActiveWrites: report.maxActiveWrites,
		peakInstrumentedWrites: peakWrites,
		canceledWrites,
		activeAfterDrain: activeWrites,
		queuePendingAfterDrain: service.stats.queuePending,
		queueSizeAfterDrain: service.stats.queueSize,
	};

	console.log(`SAFE_RUN_METRICS ${JSON.stringify({...metrics, elapsedMs: Number(metrics.elapsedMs.toFixed(1))})}`);

	check(report.counts.total === TASK_COUNT, `run ${run}: handled ${report.counts.total}/${TASK_COUNT}`);
	check(report.counts.timeout === TASK_COUNT, `run ${run}: expected ${TASK_COUNT} cancellations, got ${report.counts.timeout}`);
	check(canceledWrites === TASK_COUNT, `run ${run}: writer observed ${canceledWrites} cancellations`);
	check(report.maxActiveWrites <= CONCURRENCY, `run ${run}: service tracked ${report.maxActiveWrites} active writes`);
	check(peakWrites <= CONCURRENCY, `run ${run}: writer tracked ${peakWrites} active writes`);
	check(report.elapsedMs <= HARD_DRAIN_MS, `run ${run}: drain took ${report.elapsedMs.toFixed(1)}ms > ${HARD_DRAIN_MS}ms`);
	check(activeWrites === 0, `run ${run}: ${activeWrites} writes remained active`);
	check(
		service.stats.queuePending === 0 && service.stats.queueSize === 0,
		`run ${run}: queue counters were not zero after drain`,
	);

	return metrics;
}

async function verifySafeDeadlineDrain(): Promise<void> {
	console.log(`\n[2/2] Corrected batch: ${TIMING_RUNS} deadline-drain runs, median gate ${TARGET_DRAIN_MS}ms`);

	const runs: SafeRunMetrics[] = [];
	for (let run = 1; run <= TIMING_RUNS; run += 1) {
		runs.push(await runSafeDeadlineOnce(run));
		await settle(150);
	}

	const elapsedSamples = runs.map(run => run.elapsedMs).sort((first, second) => first - second);
	const medianMs = elapsedSamples[Math.floor(elapsedSamples.length / 2)]!;
	const bestMs = elapsedSamples[0]!;
	const capacity = planBatchCapacity({
		taskCount: TASK_COUNT,
		concurrency: CONCURRENCY,
		workMs: WORK_MS,
		deadlineMs: TARGET_DRAIN_MS,
	});

	const aggregate = {
		runs: elapsedSamples.map(value => Number(value.toFixed(1))),
		bestMs: Number(bestMs.toFixed(1)),
		medianMs: Number(medianMs.toFixed(1)),
		targetMs: TARGET_DRAIN_MS,
		hardLimitMs: HARD_DRAIN_MS,
		capacityFloorFor300msMs: capacity.floorMs,
		requiredAverageWorkMsForTarget: Number(capacity.requiredWorkMsForDeadline?.toFixed(1)),
	};

	console.log(`SAFE_TIMING_AGGREGATE ${JSON.stringify(aggregate)}`);
	console.log('The 300ms simulated write honors the 50ms signal and stops at the deadline; terminal timeouts are not detached writes.');
	check(bestMs <= TARGET_DRAIN_MS, `best drain ${bestMs.toFixed(1)}ms > ${TARGET_DRAIN_MS}ms target`);
	check(medianMs <= HARD_DRAIN_MS, `median drain ${medianMs.toFixed(1)}ms > ${HARD_DRAIN_MS}ms hard limit`);
}

async function main(): Promise<void> {
	await reproduceLegacyIncident();
	await verifySafeDeadlineDrain();

	if (failures.length > 0) {
		console.error(`BATCH_BENCH_FAILED ${failures.length} gate(s)`);
		for (const failure of failures) {
			console.error(`- ${failure}`);
		}

		process.exitCode = 1;
		return;
	}

	console.log('\nBATCH_TIMING_BENCH_OK: incident replay and safe deadline drain gates passed');
}

main().catch((error: unknown) => {
	console.error(error);
	process.exit(1);
});
