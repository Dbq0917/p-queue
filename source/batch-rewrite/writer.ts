import {abortableDelay} from './abort.js';
import {fnv1aChecksum, byteLength, type ChecksumInput} from './checksum.js';
import type {
	RewriteReceipt,
	RewriteWriter,
} from './types.js';
import type {RewriteStore} from './store.js';

export type SimulatedRewriteWriterOptions<TPayload = unknown> = {
	/**
	Fixed simulated write duration, or a per-record value.
	*/
	readonly workMs?: number | ((record: Parameters<RewriteWriter<TPayload>>[0], context: Parameters<RewriteWriter<TPayload>>[1]) => number | Promise<number>);

	/**
	Store receives the receipt only after the simulated write reaches its commit point.
	*/
	readonly store?: RewriteStore;

	readonly checksum?: boolean;

	/**
	Throw for selected records after the simulated work and before commit.
	*/
	readonly shouldFail?: (record: Parameters<RewriteWriter<TPayload>>[0], context: Parameters<RewriteWriter<TPayload>>[1]) => boolean | Error;
};

export function createSimulatedRewriteWriter<TPayload extends ChecksumInput = ChecksumInput>(
	options: SimulatedRewriteWriterOptions<TPayload> = {},
): RewriteWriter<TPayload> {
	const {workMs = 0, store, checksum = true, shouldFail} = options;

	return async (record, context) => {
		const duration = typeof workMs === 'function' ? await workMs(record, context) : workMs;

		// The delay is linked to the deadline signal. A timeout aborts the timer before the
		// commit point, so a canceled write cannot finish in the background.
		await abortableDelay(duration, context.signal);

		if (context.signal.aborted) {
			throw context.signal.reason ?? new DOMException('The rewrite write was aborted', 'AbortError');
		}

		const failure = shouldFail?.(record, context);
		if (failure instanceof Error) {
			throw failure;
		}

		if (failure === true) {
			throw new Error(`Simulated rewrite failure for record "${record.id}"`);
		}

		const receipt: RewriteReceipt = {
			id: record.id,
			bytes: record.bytes ?? byteLength(record.payload),
			checksum: checksum ? fnv1aChecksum(record.payload) : undefined,
			committedAt: Date.now(),
		};

		await store?.commit(record, receipt);
		return receipt;
	};
}
