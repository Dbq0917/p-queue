export type RewriteOutcomeStatus = 'committed' | 'timeout' | 'canceled' | 'failed';

export type RewriteRecord<TPayload = unknown> = {
	readonly id: string;
	readonly payload: TPayload;
	readonly bytes?: number;
};

export type RewriteWriteContext = {
	readonly signal: AbortSignal;
	readonly attempt: number;
	readonly startedAt: number;
	readonly deadlineAt?: number;
};

export type RewriteReceipt = {
	readonly id: string;
	readonly bytes: number;
	readonly checksum?: string;
	readonly committedAt: number;
};

export type RewriteWriter<
	TPayload = unknown,
	TReceipt extends RewriteReceipt = RewriteReceipt,
> = (
	record: RewriteRecord<TPayload>,
	context: RewriteWriteContext,
) => Promise<TReceipt> | TReceipt;

export type BatchRewriteOptions<
	TPayload = unknown,
	TReceipt extends RewriteReceipt = RewriteReceipt,
> = {
	/**
	Maximum number of rewrite writes allowed to be in flight at once.
	*/
	readonly concurrency?: number;

	/**
	Per-write deadline. The task signal aborts at this time, but the queue slot is only released after the writer settles.
	*/
	readonly timeoutMs?: number;

	/**
	Maximum number of records admitted into PQueue before the streaming producer waits for completion.
	*/
	readonly admissionWindow?: number;

	readonly writer: RewriteWriter<TPayload, TReceipt>;

	readonly now?: () => number;

	/**
	Aborts the batch producer and the per-write signals.
	*/
	readonly signal?: AbortSignal;
};

export type BatchJobResult<TReceipt extends RewriteReceipt = RewriteReceipt> = {
	readonly index: number;
	readonly id: string;
	readonly status: RewriteOutcomeStatus;
	readonly timedOut: boolean;
	readonly startedAt: number;
	readonly endedAt: number;
	readonly durationMs: number;
	readonly receipt?: TReceipt;
	readonly error?: {
		readonly name: string;
		readonly message: string;
	};
};

export type BatchRewriteCounts = {
	readonly total: number;
	readonly committed: number;
	readonly timeout: number;
	readonly canceled: number;
	readonly failed: number;
};

export type BatchRewriteReport<TReceipt extends RewriteReceipt = RewriteReceipt> = {
	readonly counts: BatchRewriteCounts;
	readonly outcomes: ReadonlyArray<BatchJobResult<TReceipt>>;
	readonly elapsedMs: number;
	readonly maxActiveWrites: number;
	readonly peakQueuePending: number;
	readonly peakQueueSize: number;
};

export type BatchRewriteStats = {
	readonly concurrency: number;
	readonly queueSize: number;
	readonly queuePending: number;
	readonly activeWrites: number;
	readonly peakActiveWrites: number;
	readonly peakQueuePending: number;
	readonly peakQueueSize: number;
	readonly startedWrites: number;
};
