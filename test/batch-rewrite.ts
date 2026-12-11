import {after, test} from 'node:test';
import assert from 'node:assert/strict';
import {
	mkdtemp,
	readFile,
	readdir,
	rm,
} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import PQueue from '../source/index.js';
import {
	AtomicRecordStore,
	BatchRewriteService,
	MemoryRewriteStore,
	WriteInFlightTracker,
	abortableDelay,
	capacityFloorMs,
	createSimulatedRewriteWriter,
	planBatchCapacity,
	type RewriteRecord,
	type RewriteWriter,
} from '../source/batch-rewrite/index.js';

const temporaryDirectories: string[] = [];

after(async () => {
	await Promise.all(temporaryDirectories.map(async directory => rm(directory, {recursive: true, force: true})));
});

async function temporaryDirectory(prefix: string): Promise<string> {
	const directory = await mkdtemp(path.join(tmpdir(), prefix));
	temporaryDirectories.push(directory);
	return directory;
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
	const startedAt = Date.now();
	while (!predicate()) {
		if (Date.now() - startedAt > timeoutMs) {
			throw new Error('Timed out waiting for condition');
		}

		await new Promise(resolve => setTimeout(resolve, 5));
	}
}

function deferred<T>(): {promise: Promise<T>; resolve: (value: T | PromiseLike<T>) => void; reject: (reason?: unknown) => void} {
	let resolve!: (value: T | PromiseLike<T>) => void;
	let reject!: (reason?: unknown) => void;
	const promise = new Promise<T>((resolvePromise, rejectPromise) => {
		resolve = resolvePromise;
		reject = rejectPromise;
	});

	return {promise, resolve, reject};
}

test('BatchRewriteService keeps at most four real writes in flight and drains to zero', async () => {
	const store = new MemoryRewriteStore();
	let activeWrites = 0;
	let peakWrites = 0;

	const simulated = createSimulatedRewriteWriter<Uint8Array>({
		workMs: 30,
		store,
		checksum: false,
	});
	const writer: RewriteWriter<Uint8Array> = async (record, context) => {
		activeWrites += 1;
		peakWrites = Math.max(peakWrites, activeWrites);
		try {
			return await simulated(record, context);
		} finally {
			activeWrites -= 1;
		}
	};

	const service = new BatchRewriteService<Uint8Array>({
		concurrency: 4,
		admissionWindow: 8,
		writer,
	});
	const records: Array<RewriteRecord<Uint8Array>> = Array.from({length: 20}, (_, index) => ({
		id: `committed-${index}`,
		payload: new Uint8Array(16),
	}));

	const report = await service.run(records);

	assert.equal(report.counts.total, 20);
	assert.equal(report.counts.committed, 20);
	assert.equal(report.counts.timeout, 0);
	assert.equal(report.counts.failed, 0);
	assert.ok(report.maxActiveWrites <= 4);
	assert.equal(peakWrites, 4);
	assert.equal(store.size, 20);
	assert.equal(service.stats.activeWrites, 0);
	assert.equal(service.stats.queuePending, 0);
	assert.equal(service.stats.queueSize, 0);
	await service.onIdle();
});

test('a 50ms deadline cancels cooperative 300ms writes without background continuation', async () => {
	const store = new MemoryRewriteStore();
	let activeWrites = 0;
	let peakWrites = 0;
	let canceledWrites = 0;

	const writer: RewriteWriter<{index: number}> = async (record, context) => {
		activeWrites += 1;
		peakWrites = Math.max(peakWrites, activeWrites);
		try {
			await abortableDelay(300, context.signal);
			if (context.signal.aborted) {
				throw context.signal.reason;
			}

			store.commit(record, {
				id: record.id,
				bytes: 32,
				committedAt: Date.now(),
			});
			return {
				id: record.id,
				bytes: 32,
				committedAt: Date.now(),
			};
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
		concurrency: 4,
		timeoutMs: 50,
		admissionWindow: 8,
		writer,
	});
	const records = Array.from({length: 200}, (_, index) => ({
		id: `deadline-${index}`,
		payload: {index},
	}));

	const report = await service.run(records);

	assert.equal(report.counts.total, 200);
	assert.equal(report.counts.timeout, 200);
	assert.equal(report.counts.committed, 0);
	assert.equal(canceledWrites, 200);
	assert.ok(report.maxActiveWrites <= 4);
	assert.equal(peakWrites, 4);
	assert.ok(report.elapsedMs <= 10_000, `deadline drain did not finish: ${report.elapsedMs}ms`);
	assert.equal(store.size, 0);
	assert.equal(service.stats.activeWrites, 0);
	assert.equal(service.stats.queuePending, 0);
	assert.equal(service.stats.queueSize, 0);

	// Let any incorrectly detached 300ms timer prove that it was cleared.
	await new Promise(resolve => setTimeout(resolve, 350));
	assert.equal(activeWrites, 0);
	assert.equal(store.size, 0);
});

test('queue size, PQueue pending and actual write in-flight are separate counters', async () => {
	const gates = Array.from({length: 4}, () => deferred<void>());
	let startedWrites = 0;
	const store = new MemoryRewriteStore();

	const writer: RewriteWriter<number> = async (record, context) => {
		const slot = startedWrites;
		startedWrites += 1;
		if (slot < 4) {
			await gates[slot]!.promise;
		}

		await abortableDelay(10, context.signal);
		store.commit(record, {id: record.id, bytes: 4, committedAt: Date.now()});
		return {id: record.id, bytes: 4, committedAt: Date.now()};
	};

	const service = new BatchRewriteService<number>({
		concurrency: 4,
		admissionWindow: 12,
		writer,
	});
	const records = Array.from({length: 12}, (_, index) => ({id: `counter-${index}`, payload: index}));
	const runPromise = service.run(records);

	await waitFor(() => service.stats.queuePending === 4 && service.stats.activeWrites === 4);
	assert.equal(service.stats.queueSize, 8);
	assert.equal(service.stats.peakQueuePending, 4);
	assert.equal(service.stats.peakActiveWrites, 4);

	for (const gate of gates) {
		gate.resolve();
	}

	const report = await runPromise;
	assert.equal(report.counts.committed, 12);
	assert.equal(store.size, 12);
	assert.equal(service.stats.queueSize, 0);
	assert.equal(service.stats.queuePending, 0);
	assert.equal(service.stats.activeWrites, 0);
});

test('streaming 2000 large records keeps a small admission window and completes every receipt', async () => {
	const store = new MemoryRewriteStore();
	const writer = createSimulatedRewriteWriter<Uint8Array>({workMs: 0, store, checksum: true});
	const service = new BatchRewriteService<Uint8Array>({
		concurrency: 4,
		admissionWindow: 8,
		writer,
	});

	async function * records(): AsyncGenerator<RewriteRecord<Uint8Array>> {
		for (let index = 0; index < 2000; index += 1) {
			yield {
				id: `large-${index}`,
				payload: new Uint8Array(32 * 1024),
				bytes: 32 * 1024,
			};
		}
	}

	const report = await service.run(records());

	assert.equal(report.counts.total, 2000);
	assert.equal(report.counts.committed, 2000);
	assert.equal(store.size, 2000);
	assert.ok(report.maxActiveWrites <= 4);
	assert.equal(service.stats.activeWrites, 0);
});

test('AtomicRecordStore writes final files by temp file plus rename and removes temp leftovers', async () => {
	const directory = await temporaryDirectory('batch-rewrite-store-');
	const store = new AtomicRecordStore(directory);
	const record: RewriteRecord<string> = {
		id: 'record/with unsafe name',
		payload: 'rewritten payload',
	};

	await store.commit(record, {id: record.id, bytes: record.payload.length, committedAt: Date.now()});
	const removed = await store.removeTemporaryFiles();
	assert.deepEqual(removed, []);

	const ids = await store.readRecordIds();
	assert.equal(ids.length, 1);
	const finalPath = path.join(directory, ids[0]!);
	assert.equal(await readFile(finalPath, 'utf8'), 'rewritten payload');
	assert.deepEqual(await readdir(directory), ids);
});

test('WriteInFlightTracker idle promise waits for the last release', async () => {
	const tracker = new WriteInFlightTracker();
	const lease = tracker.acquire();
	let isResolved = false;
	const idle = tracker.whenIdle().then(() => {
		isResolved = true;
	});

	await Promise.resolve();
	assert.equal(isResolved, false);
	lease.release();
	await idle;
	assert.equal(isResolved, true);
	assert.equal(tracker.active, 0);
});

test('capacity planning makes the concurrency/time arithmetic explicit', () => {
	assert.equal(capacityFloorMs(200, 300, 4), 15_000);

	const impossible = planBatchCapacity({
		taskCount: 200,
		concurrency: 4,
		workMs: 300,
		deadlineMs: 2600,
	});
	assert.equal(impossible.waves, 50);
	assert.equal(impossible.floorMs, 15_000);
	assert.equal(impossible.feasibleWithinMs, false);
	assert.ok(Math.abs(impossible.requiredWorkMsForDeadline! - 52) < Number.EPSILON);

	const feasible = planBatchCapacity({
		taskCount: 200,
		concurrency: 4,
		workMs: 45,
		deadlineMs: 2600,
	});
	assert.equal(feasible.feasibleWithinMs, true);
});

test('the old PQueue timeout contract still explains the 24 overlapping writes', async () => {
	// This regression documents the unsafe migration shape: PQueue frees its logical slot at
	// the 50ms timeout, while a signal-ignoring 300ms write keeps running.
	let active = 0;
	let peak = 0;
	const queue = new PQueue({concurrency: 4, timeout: 50});
	const writer = async (id: string) => new Promise<void>(resolve => {
		active += 1;
		peak = Math.max(peak, active);
		const timer = setTimeout(() => {
			active -= 1;
			resolve();
		}, 300);
		timer.unref?.();
	});

	const settled = await Promise.allSettled(Array.from({length: 200}, async (_, index) =>
		queue.add(async () => writer(`legacy-${index}`)),
	));

	assert.equal(settled.length, 200);
	assert.ok(peak >= 20, `expected timeout-overlap peak near 24, got ${peak}`);
	await new Promise(resolve => setTimeout(resolve, 350));
	assert.equal(active, 0);
	await queue.onIdle();
});
