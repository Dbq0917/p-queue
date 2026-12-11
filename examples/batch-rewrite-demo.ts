import assert from 'node:assert/strict';
import {
	BatchRewriteService,
	MemoryRewriteStore,
	abortableDelay,
	createSimulatedRewriteWriter,
	planBatchCapacity,
	type RewriteWriter,
} from '../source/batch-rewrite/index.js';

const TASK_COUNT = 200;
const CONCURRENCY = 4;

async function deadlineCancellationDemo(): Promise<void> {
	console.log('\n== 1. 50ms deadline cancels a 300ms cooperative write ==');

	const store = new MemoryRewriteStore();
	let activeWrites = 0;
	let peakWrites = 0;
	const writer: RewriteWriter<{index: number}> = async (record, context) => {
		activeWrites += 1;
		peakWrites = Math.max(peakWrites, activeWrites);
		try {
			await abortableDelay(300, context.signal);
			throw context.signal.reason ?? new DOMException('Unexpected completion', 'AbortError');
		} finally {
			activeWrites -= 1;
		}
	};

	const service = new BatchRewriteService<{index: number}>({
		concurrency: CONCURRENCY,
		timeoutMs: 50,
		admissionWindow: 8,
		writer,
	});
	const records = Array.from({length: TASK_COUNT}, (_, index) => ({id: `cancel-${index}`, payload: {index}}));
	const report = await service.run(records);

	assert.equal(report.counts.timeout, TASK_COUNT);
	assert.ok(report.maxActiveWrites <= CONCURRENCY);
	assert.equal(peakWrites, CONCURRENCY);
	assert.ok(report.elapsedMs <= 3000);
	assert.equal(activeWrites, 0);
	assert.equal(store.size, 0);

	console.log(JSON.stringify({
		mode: 'deadline-cancel',
		tasks: report.counts.total,
		timeouts: report.counts.timeout,
		elapsedMs: Number(report.elapsedMs.toFixed(1)),
		maxActiveWrites: report.maxActiveWrites,
		activeAfterDrain: activeWrites,
		detachedWrites: 0,
	}, null, 2));
	console.log('Every slow write reaches a terminal timeout; no timer or upstream write continues after the batch drain.');
}

async function feasibleCommitDemo(): Promise<void> {
	console.log('\n== 2. When each write fits the 52ms average budget, all 200 records commit before 2.6s ==');

	const store = new MemoryRewriteStore();
	const writer = createSimulatedRewriteWriter<{index: number}>({
		workMs: 40,
		store,
		checksum: false,
	});
	const service = new BatchRewriteService<{index: number}>({
		concurrency: CONCURRENCY,
		timeoutMs: 50,
		admissionWindow: 8,
		writer,
	});
	const records = Array.from({length: TASK_COUNT}, (_, index) => ({id: `commit-${index}`, payload: {index}}));
	const report = await service.run(records);

	assert.equal(report.counts.committed, TASK_COUNT);
	assert.equal(store.size, TASK_COUNT);
	assert.ok(report.maxActiveWrites <= CONCURRENCY);
	assert.ok(report.elapsedMs < 2600, `elapsed ${report.elapsedMs}ms`);

	console.log(JSON.stringify({
		mode: 'feasible-commit',
		tasks: report.counts.total,
		committed: report.counts.committed,
		elapsedMs: Number(report.elapsedMs.toFixed(1)),
		targetMs: 2600,
		maxActiveWrites: report.maxActiveWrites,
		storeReceipts: store.size,
	}, null, 2));
}

async function strictSlowWriteDemo(): Promise<void> {
	console.log('\n== 3. Eight real 300ms writes with no aggressive cancellation preserve the capacity floor ==');

	const store = new MemoryRewriteStore();
	const writer = createSimulatedRewriteWriter<{index: number}>({
		workMs: 300,
		store,
		checksum: false,
	});
	const service = new BatchRewriteService<{index: number}>({
		concurrency: CONCURRENCY,
		timeoutMs: 1000,
		admissionWindow: 8,
		writer,
	});
	const records = Array.from({length: 8}, (_, index) => ({id: `slow-${index}`, payload: {index}}));
	const report = await service.run(records);

	assert.equal(report.counts.committed, 8);
	assert.ok(report.elapsedMs >= 550);
	assert.ok(report.elapsedMs <= 1200);

	const fullBatchPlan = planBatchCapacity({
		taskCount: TASK_COUNT,
		concurrency: CONCURRENCY,
		workMs: 300,
		deadlineMs: 2600,
	});

	console.log(JSON.stringify({
		sampleCommitted: report.counts.committed,
		sampleElapsedMs: Number(report.elapsedMs.toFixed(1)),
		full200x300FloorMs: fullBatchPlan.floorMs,
		feasibleWithin2600Ms: fullBatchPlan.feasibleWithinMs,
		requiredAverageWorkMs: Number(fullBatchPlan.requiredWorkMsForDeadline?.toFixed(1)),
	}, null, 2));
}

async function main(): Promise<void> {
	await deadlineCancellationDemo();
	await feasibleCommitDemo();
	await strictSlowWriteDemo();
	console.log('\nBATCH_REWRITE_DEMO_OK');
}

main().catch(error => {
	console.error(error);
	process.exit(1);
});
