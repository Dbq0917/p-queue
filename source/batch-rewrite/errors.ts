export class BatchRewriteTimeoutError extends DOMException {
	constructor(timeoutMs: number) {
		super(`Batch rewrite timed out after ${timeoutMs}ms`, 'TimeoutError');
	}
}

export class BatchRewriteAbortedError extends DOMException {
	constructor(reason?: unknown) {
		const message = reason instanceof Error ? reason.message : 'Batch rewrite was aborted';
		super(message, 'AbortError');
	}
}

export function isAbortError(error: unknown): boolean {
	return error instanceof DOMException && error.name === 'AbortError';
}
