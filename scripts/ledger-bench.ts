import {Buffer} from 'node:buffer';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import process from 'node:process';
import {performance} from 'node:perf_hooks';
import PQueue from '../source/index.js';
import {FlowLedger, instrumentQueue} from '../source/flow/index.js';

const JOBS = 100_000;
const FACTS_PER_JOB = 3;
const TARGET_JOBS_PER_SECOND = 20_000;
// One core has 1s / 20_000 = 50us per job of headroom at the target rate.
const MICROSECOND_BUDGET_PER_JOB = 1_000_000 / TARGET_JOBS_PER_SECOND;

const megabytes = (bytes: number): string => `${(bytes / 1024 / 1024).toFixed(1)}MB`;

function reportMemory(label: string): void {
	const usage = process.memoryUsage();
	console.log(`[memory] ${label}: heapUsed ${megabytes(usage.heapUsed)}, rss ${megabytes(usage.rss)}, external ${megabytes(usage.external)}`);
}

function assertCount(actual: number, expected: number): void {
	if (actual !== expected) {
		throw new Error(`benchmark count mismatch: expected ${expected}, got ${actual}`);
	}
}

async function benchHotPath(): Promise<void> {
	const ledger = new FlowLedger();
	// Warm up V8 and the Map/LRU paths before measuring.
	for (let index = 0; index < 10_000; index += 1) {
		ledger.record({
			jobId: `warm-${index}`, phase: 'finish', outcome: 'success', runMs: index,
		});
	}

	const started = performance.now();
	for (let index = 0; index < JOBS; index += 1) {
		const jobId = `bench-${index}`;
		ledger.enqueue(jobId, {at: 0});
		ledger.start(jobId, {at: 1, waitMs: index % 500});
		ledger.finish(jobId, index % 10 === 0 ? 'failed' : 'success', {at: 2, runMs: index % 2000});
	}

	const elapsedSeconds = (performance.now() - started) / 1000;
	const factsPerSecond = (JOBS * FACTS_PER_JOB) / elapsedSeconds;
	const jobsPerSecond = JOBS / elapsedSeconds;
	const summary = ledger.summary({from: 0, to: 10_000});
	console.log(`[hot-path in-memory] ${JOBS} jobs / ${JOBS * FACTS_PER_JOB} facts in ${elapsedSeconds.toFixed(3)}s`);
	console.log(`[hot-path in-memory] ${jobsPerSecond.toFixed(0)} jobs/s, ${factsPerSecond.toFixed(0)} facts/s`);
	console.log(`[hot-path in-memory] totals submitted=${summary.totals.submitted} runSamples=${summary.run.count} p99=${summary.run.p99?.toFixed(1)}`);
	const snapshotBytes = Buffer.byteLength(JSON.stringify(ledger.snapshot()));
	console.log(`[hot-path in-memory] aggregate snapshot size for ${JOBS} jobs: ${snapshotBytes} bytes`);
	console.log(`[budget] accounting-only cost ${((elapsedSeconds * 1_000_000) / JOBS).toFixed(1)}us/job `
		+ `vs ${MICROSECOND_BUDGET_PER_JOB}us/job budget at ${TARGET_JOBS_PER_SECOND} jobs/s`);
	reportMemory('after 100k jobs');
}

async function benchPersistent(): Promise<void> {
	const directory = await mkdtemp(path.join(tmpdir(), 'p-queue-flow-bench-'));
	try {
		const ledger = await FlowLedger.create({dir: directory, name: 'bench', flushIntervalMs: 5});
		const started = performance.now();
		for (let index = 0; index < JOBS; index += 1) {
			const jobId = `disk-${index}`;
			ledger.enqueue(jobId);
			ledger.start(jobId, {waitMs: index % 100});
			ledger.finish(jobId, 'success', {runMs: index % 500});
		}

		const recordSeconds = (performance.now() - started) / 1000;
		const flushStarted = performance.now();
		await ledger.close();
		const closeSeconds = (performance.now() - flushStarted) / 1000;
		console.log(`[persistent WAL] record loop ${JOBS} jobs in ${recordSeconds.toFixed(3)}s (${(JOBS / recordSeconds).toFixed(0)} jobs/s)`);
		console.log(`[persistent WAL] final flush + checkpoint ${closeSeconds.toFixed(3)}s`);

		const reopened = await FlowLedger.create({dir: directory, name: 'bench', flushIntervalMs: 0});
		assertCount(reopened.summary().totals.submitted, JOBS);
		await reopened.close();
	} finally {
		await rm(directory, {recursive: true, force: true});
	}
}

async function benchQueueOverhead(): Promise<void> {
	const tasks = 50_000;
	const concurrency = 64;

	const bare = new PQueue({concurrency});
	const bareStarted = performance.now();
	await Promise.all(Array.from({length: tasks}, async (_, index) => bare.add(async () => index)));
	await bare.onIdle();
	const bareSeconds = (performance.now() - bareStarted) / 1000;

	const accounted = new PQueue({concurrency});
	const ledger = new FlowLedger();
	instrumentQueue(accounted, {ledger});
	const accountedStarted = performance.now();
	await Promise.all(Array.from({length: tasks}, async (_, index) =>
		accounted.add(async () => index, {id: `overhead-${index}`}).catch(() => undefined),
	));
	await accounted.onIdle();
	const accountedSeconds = (performance.now() - accountedStarted) / 1000;

	const bareRate = tasks / bareSeconds;
	const accountedRate = tasks / accountedSeconds;
	console.log(`[queue overhead] bare PQueue: ${tasks} tasks in ${bareSeconds.toFixed(3)}s (${bareRate.toFixed(0)} tasks/s)`);
	console.log(`[queue overhead] +flow accounting: ${tasks} tasks in ${accountedSeconds.toFixed(3)}s (${accountedRate.toFixed(0)} tasks/s)`);
	// The no-op queue baseline is dominated by p-queue itself; the useful number
	// is the marginal CPU per job that the three accounting facts add.
	const marginalMicrosecondsPerJob = ((accountedSeconds - bareSeconds) * 1_000_000) / tasks;
	const overheadShareOfBudget = marginalMicrosecondsPerJob / MICROSECOND_BUDGET_PER_JOB;
	console.log(`[queue overhead] marginal accounting cost ${marginalMicrosecondsPerJob.toFixed(1)}us/job; `
		+ `equals ${(overheadShareOfBudget * 100).toFixed(1)}% of the ${MICROSECOND_BUDGET_PER_JOB}us/job `
		+ '20k/s budget (the 10% overhead target applies to the real task work time)');
	assertCount(ledger.summary().totals.submitted, tasks);
}

async function main(): Promise<void> {
	console.log(`Flow ledger budget benchmark (Node ${process.version})`);
	await benchHotPath();
	await benchPersistent();
	await benchQueueOverhead();
	console.log('BENCH_OK');
}

try {
	await main();
} catch (error: unknown) {
	console.error(error);
	process.exitCode = 1;
}
