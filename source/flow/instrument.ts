import type PQueue from '../index.js';
import type {QueueAddOptions} from '../options.js';
import type {FlowLedger} from './ledger.js';
import type {FlowOutcome} from './types.js';

export type InstrumentQueueOptions = {
	readonly ledger: FlowLedger;
	// Shard label written on every fact; defaults to the ledger's shardId.
	readonly shard?: string;
	// Classify a resolved task result as `empty` (扑空) instead of `success`.
	// Return `undefined` to fall back to `success`.
	readonly classify?: (result: unknown) => FlowOutcome | undefined;
	readonly now?: () => number;
	// Prefix for generated job ids when `.add()` has no `id`.
	readonly idPrefix?: string;
};

export type RestoreInstrumentation = () => void;
/**
Wrap a `PQueue` so every `.add()` is booked into a `FlowLedger`: enqueue time,
queue wait (排了多久), service duration (干又花了多久), and the terminal
outcome (成/栽/扑空). The queue itself is untouched; the returned restore
function puts the original `.add()` back. Tasks keep their exact semantics and
the returned promise settles exactly as the original `.add()` promise does.
*/
export function instrumentQueue(queue: PQueue, options: InstrumentQueueOptions): RestoreInstrumentation {
	const {ledger} = options;
	const now = options.now ?? (() => Date.now());
	const shard = options.shard ?? ledger.shardId;
	const classify = options.classify ?? ((): FlowOutcome => 'success');
	let generatedSequence = 0;

	const originalAdd = queue.add;

	const wrappedAdd = async <TaskResultType>(
		task: (options: {signal?: AbortSignal}) => TaskResultType | PromiseLike<TaskResultType>,
		callOptions?: Partial<QueueAddOptions>,
	): Promise<Awaited<TaskResultType>> => {
		const jobId = callOptions?.id
			?? `${options.idPrefix ?? 'job'}-${++generatedSequence}-${now().toString(36)}`;
		const enqueuedAt = now();
		ledger.enqueue(jobId, {at: enqueuedAt, shard});

		const instrumentedTask = async (taskOptions: {signal?: AbortSignal}): Promise<TaskResultType> => {
			const startedAt = now();
			ledger.start(jobId, {at: startedAt, enqueuedAt, shard});
			try {
				const result = await task(taskOptions);
				ledger.finish(jobId, classify(result) ?? 'success', {at: now(), startedAt, shard});
				return result;
			} catch (error) {
				ledger.finish(jobId, 'failed', {at: now(), startedAt, shard});
				throw error;
			}
		};

		const nextOptions: Partial<QueueAddOptions> = {
			...callOptions,
			id: callOptions?.id ?? jobId,
		};

		const added = originalAdd.call(queue, instrumentedTask, nextOptions) as Promise<
			Awaited<TaskResultType>
		>;

		return added;
	};

	queue.add = wrappedAdd;

	return () => {
		queue.add = originalAdd;
	};
}
