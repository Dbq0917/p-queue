import {expectTypeOf} from 'nz';
import PQueue, {
	BatchRewriteService,
	MemoryRewriteStore,
	planBatchCapacity,
	type BatchRewriteReport,
	type RewriteReceipt,
} from '../source/index.js';

const queue = new PQueue();

queue.add(({signal}) => {
	expectTypeOf(signal).toBe<AbortSignal | undefined>();
});

queue.addEventListener('completed', event => {
	expectTypeOf(event).toBe<CustomEvent<unknown>>();
});

queue.addEventListener('error', event => {
	expectTypeOf(event).toBe<CustomEvent<unknown>>();
});

queue.addEventListener('idle', event => {
	expectTypeOf(event).toBe<Event>();
});

const onCompleted = (event: CustomEvent<unknown>) => {
	console.log(event.detail);
};

queue.addEventListener('completed', onCompleted, {once: true, signal: AbortSignal.timeout(1000)});
queue.removeEventListener('completed', onCompleted);

// @ts-expect-error: Not an event of the queue.
queue.addEventListener('unknown', () => undefined);

// @ts-expect-error: Not an event of the queue.
queue.removeEventListener('unknown', onCompleted);

// @ts-expect-error: `idle` is a plain `Event`, so a `CustomEvent` listener does not fit.
queue.addEventListener('idle', onCompleted);

const batchService = new BatchRewriteService<{id: string}, RewriteReceipt>({
	concurrency: 4,
	timeoutMs: 50,
	admissionWindow: 8,
	writer: async record => ({
		id: record.id,
		bytes: 16,
		committedAt: Date.now(),
	}),
});

expectTypeOf(batchService.stats.activeWrites).toBe<number>();
expectTypeOf(batchService.onIdle()).toBe<Promise<void>>();

const batchReport: BatchRewriteReport<RewriteReceipt> = await batchService.run([
	{id: 'record-1', payload: {id: 'record-1'}},
]);
expectTypeOf(batchReport.counts.committed).toBe<number>();
expectTypeOf(batchReport.outcomes[0]?.receipt?.id).toBe<string | undefined>();

const memoryStore = new MemoryRewriteStore<RewriteReceipt, {id: string}>();
expectTypeOf(memoryStore.size).toBe<number>();

const capacityPlan = planBatchCapacity({
	taskCount: 200, concurrency: 4, workMs: 300, deadlineMs: 2600,
});
expectTypeOf(capacityPlan.floorMs).toBe<number>();
expectTypeOf(capacityPlan.feasibleWithinMs).toBe<boolean | undefined>();
