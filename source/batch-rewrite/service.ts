import PQueue from '../index.js';
import {
	BatchRewriteTimeoutError,
	isAbortError,
} from './errors.js';
import {WriteInFlightTracker} from './tracker.js';
import type {
	BatchJobResult,
	BatchRewriteOptions,
	BatchRewriteReport,
	BatchRewriteStats,
	RewriteOutcomeStatus,
	RewriteRecord,
	RewriteReceipt,
} from './types.js';

export type RewriteSource<TPayload> =
	| Iterable<RewriteRecord<TPayload>>
	| AsyncIterable<RewriteRecord<TPayload>>;

type AdmissionWaiter = {
	resolve: () => void;
	reject: (reason?: unknown) => void;
	signal?: AbortSignal;
	onAbort: () => void;
};

class AdmissionGate {
	#permits: number;
	readonly #waiters = new Set<AdmissionWaiter>();

	constructor(capacity: number) {
		this.#permits = capacity;
	}

	async acquire(signal?: AbortSignal): Promise<void> {
		if (signal?.aborted) {
			throw signal.reason ?? new DOMException('The batch was aborted', 'AbortError');
		}

		if (this.#permits > 0) {
			this.#permits -= 1;
			return;
		}

		await new Promise<void>((resolve, reject) => {
			const waiter: AdmissionWaiter = {
				resolve,
				reject,
				signal,
				onAbort: () => {
					this.#waiters.delete(waiter);
					signal?.removeEventListener('abort', waiter.onAbort);
					reject(signal?.reason ?? new DOMException('The batch was aborted', 'AbortError'));
				},
			};

			signal?.addEventListener('abort', waiter.onAbort, {once: true});
			this.#waiters.add(waiter);
		});
	}

	release(): void {
		const waiter = this.#waiters.values().next().value;
		if (waiter === undefined) {
			this.#permits += 1;
			return;
		}

		this.#waiters.delete(waiter);
		waiter.signal?.removeEventListener('abort', waiter.onAbort);
		waiter.resolve();
	}
}

function toAsyncIterable<TPayload>(source: RewriteSource<TPayload>): AsyncIterable<RewriteRecord<TPayload>> {
	if (Symbol.asyncIterator in source) {
		return source as AsyncIterable<RewriteRecord<TPayload>>;
	}

	return (async function * () {
		yield * source as Iterable<RewriteRecord<TPayload>>;
	})();
}

function errorDetail(error: unknown): {name: string; message: string} {
	return error instanceof Error ? {name: error.name, message: error.message} : {name: 'UnknownError', message: String(error)};
}

export class BatchRewriteService<
	TPayload = unknown,
	TReceipt extends RewriteReceipt = RewriteReceipt,
> {
	readonly queue: PQueue;

	readonly #options: {
		concurrency: number;
		timeoutMs: number | undefined;
		admissionWindow: number;
		writer: BatchRewriteOptions<TPayload, TReceipt>['writer'];
		now: () => number;
		signal?: AbortSignal;
	};

	readonly #tracker = new WriteInFlightTracker();

	#peakQueuePending = 0;
	#peakQueueSize = 0;
	#runSequence = 0n;

	constructor(options: BatchRewriteOptions<TPayload, TReceipt>) {
		const concurrency = options.concurrency ?? 4;
		const {timeoutMs} = options;
		const admissionWindow = options.admissionWindow ?? Math.max(concurrency * 2, concurrency + 1);

		if (!Number.isInteger(concurrency) || concurrency < 1) {
			throw new TypeError(`Expected \`concurrency\` to be an integer >= 1, got ${String(concurrency)}`);
		}

		if (timeoutMs !== undefined && !(Number.isFinite(timeoutMs) && timeoutMs > 0 && timeoutMs <= 2_147_483_647)) {
			throw new TypeError(`Expected \`timeoutMs\` to be a positive finite number up to 2147483647, got ${String(timeoutMs)}`);
		}

		if (!Number.isInteger(admissionWindow) || admissionWindow < 1) {
			throw new TypeError(`Expected \`admissionWindow\` to be an integer >= 1, got ${String(admissionWindow)}`);
		}

		this.#options = {
			concurrency,
			timeoutMs,
			admissionWindow,
			writer: options.writer,
			now: options.now ?? Date.now,
			signal: options.signal,
		};

		// Deliberately do not pass `timeout` to PQueue. PQueue's timeout rejects the `.add()`
		// promise and frees its slot when the race loses, even if the user function is still
		// running. This service keeps the PQueue slot until the writer settles and uses the
		// per-job signal below to make the writer cancellation-aware.
		this.queue = new PQueue({concurrency});

		this.queue.addEventListener('add', () => {
			this.#sampleQueue();
		});
		this.queue.addEventListener('active', () => {
			this.#sampleQueue();
		});
		this.queue.addEventListener('next', () => {
			this.#sampleQueue();
		});
	}

	get stats(): BatchRewriteStats {
		this.#sampleQueue();

		return {
			concurrency: this.#options.concurrency,
			queueSize: this.queue.size,
			queuePending: this.queue.pending,
			activeWrites: this.#tracker.active,
			peakActiveWrites: this.#tracker.peak,
			peakQueuePending: this.#peakQueuePending,
			peakQueueSize: this.#peakQueueSize,
			startedWrites: this.#tracker.started,
		};
	}

	// Resolves only after PQueue has no waiting/running task wrapper and the separate
	// actual-write ledger is zero. This is the drain callback the old queue reports too early.
	async onIdle(): Promise<void> {
		await this.queue.onIdle();
		await this.#tracker.whenIdle();
	}

	async run(source: RewriteSource<TPayload>): Promise<BatchRewriteReport<TReceipt>> {
		const runId = (this.#runSequence += 1n).toString();
		const startedAt = this.#options.now();
		const gate = new AdmissionGate(this.#options.admissionWindow);
		const outcomes: Array<BatchJobResult<TReceipt> | undefined> = [];
		const addJobs: Array<Promise<void>> = [];
		const iterator = toAsyncIterable(source);
		let index = 0;
		let pumpError: unknown;

		const pump = (async () => {
			for await (const record of iterator) {
				const jobIndex = index;
				index += 1;

				await gate.acquire(this.#options.signal);

				const taskId = `batch-${runId}-${jobIndex}`;
				const addPromise = this.queue.add(
					async () => this.#execute(record, jobIndex),
					{id: taskId},
				);

				addJobs.push(addPromise.then(
					result => {
						outcomes[jobIndex] = result;
					},
					error => {
						outcomes[jobIndex] = this.#failedResult(jobIndex, record.id, startedAt, this.#options.now(), error);
					},
				));

				void addPromise.finally(() => {
					gate.release();
				});
			}
		})();

		try {
			await pump;
		} catch (error) {
			pumpError = error;
		}

		await Promise.all(addJobs);
		await this.queue.onIdle();
		await this.#tracker.whenIdle();
		this.#sampleQueue();

		const finalOutcomes = outcomes.filter((outcome): outcome is BatchJobResult<TReceipt> => outcome !== undefined)
			.sort((first, second) => first.index - second.index);
		const counts = {
			total: finalOutcomes.length,
			committed: 0,
			timeout: 0,
			canceled: 0,
			failed: 0,
		};

		for (const outcome of finalOutcomes) {
			counts[outcome.status] += 1;
		}

		const report: BatchRewriteReport<TReceipt> = {
			counts,
			outcomes: finalOutcomes,
			elapsedMs: this.#options.now() - startedAt,
			maxActiveWrites: this.#tracker.peak,
			peakQueuePending: this.#peakQueuePending,
			peakQueueSize: this.#peakQueueSize,
		};

		if (pumpError !== undefined) {
			throw pumpError;
		}

		return report;
	}

	#sampleQueue(): void {
		this.#peakQueuePending = Math.max(this.#peakQueuePending, this.queue.pending);
		this.#peakQueueSize = Math.max(this.#peakQueueSize, this.queue.size);
	}

	#failedResult(
		index: number,
		id: string,
		startedAt: number,
		endedAt: number,
		error: unknown,
	): BatchJobResult<TReceipt> {
		return {
			index,
			id,
			status: 'failed',
			timedOut: false,
			startedAt,
			endedAt,
			durationMs: endedAt - startedAt,
			error: errorDetail(error),
		};
	}

	async #execute(record: RewriteRecord<TPayload>, index: number): Promise<BatchJobResult<TReceipt>> {
		const startedAt = this.#options.now();
		const controller = new AbortController();
		const {timeoutMs} = this.#options;
		let isTimedOut = false;
		let timer: ReturnType<typeof setTimeout> | undefined;

		if (timeoutMs !== undefined) {
			timer = setTimeout(() => {
				isTimedOut = true;
				controller.abort(new BatchRewriteTimeoutError(timeoutMs));
			}, timeoutMs);
		}

		const batchSignal = this.#options.signal;
		const abortFromBatch = () => {
			controller.abort(batchSignal?.reason ?? new DOMException('The batch was aborted', 'AbortError'));
		};

		if (batchSignal?.aborted) {
			abortFromBatch();
		} else {
			batchSignal?.addEventListener('abort', abortFromBatch, {once: true});
		}

		const lease = this.#tracker.acquire();
		const deadlineAt = timeoutMs === undefined ? undefined : startedAt + timeoutMs;

		try {
			const receipt = await this.#options.writer(record, {
				signal: controller.signal,
				attempt: 1,
				startedAt,
				deadlineAt,
			});
			const endedAt = this.#options.now();

			if (isTimedOut || controller.signal.aborted) {
				return {
					index,
					id: record.id,
					status: 'timeout' as RewriteOutcomeStatus,
					timedOut: true,
					startedAt,
					endedAt,
					durationMs: endedAt - startedAt,
					error: errorDetail(controller.signal.reason ?? new BatchRewriteTimeoutError(timeoutMs ?? 0)),
				};
			}

			return {
				index,
				id: record.id,
				status: 'committed',
				timedOut: false,
				startedAt,
				endedAt,
				durationMs: endedAt - startedAt,
				receipt,
			};
		} catch (error) {
			const endedAt = this.#options.now();

			if (isTimedOut || error instanceof BatchRewriteTimeoutError) {
				return {
					index,
					id: record.id,
					status: 'timeout',
					timedOut: true,
					startedAt,
					endedAt,
					durationMs: endedAt - startedAt,
					error: errorDetail(error),
				};
			}

			if (batchSignal?.aborted || isAbortError(error)) {
				return {
					index,
					id: record.id,
					status: 'canceled',
					timedOut: false,
					startedAt,
					endedAt,
					durationMs: endedAt - startedAt,
					error: errorDetail(error),
				};
			}

			return {
				index,
				id: record.id,
				status: 'failed',
				timedOut: false,
				startedAt,
				endedAt,
				durationMs: endedAt - startedAt,
				error: errorDetail(error),
			};
		} finally {
			if (timer !== undefined) {
				clearTimeout(timer);
			}

			batchSignal?.removeEventListener('abort', abortFromBatch);
			lease.release();
		}
	}
}
