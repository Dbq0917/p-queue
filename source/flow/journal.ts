import fs from 'node:fs/promises';
import path from 'node:path';
import process from 'node:process';
import type {FlowOutcome, FlowPhase, StoredFlowRecord} from './types.js';

export const SNAPSHOT_FORMAT = 'p-queue-flow-snapshot';
export const CHECKPOINT_FORMAT = 'p-queue-flow-checkpoint';
export const CURRENT_RECORD_VERSION = 1;

const DAY_MS = 24 * 60 * 60 * 1000;
const DAY_KEY_PATTERN = /^\d{4}-\d{2}-\d{2}$/v;

// Local-calendar day key. The ops question is "昨天" around local midnight, so
// the bucket follows the process timezone rather than UTC.
export function dayKey(timestamp: number): string {
	const date = new Date(timestamp);
	const month = String(date.getMonth() + 1).padStart(2, '0');
	const day = String(date.getDate()).padStart(2, '0');
	return `${date.getFullYear()}-${month}-${day}`;
}

export function resolveDayKey(token: string | Date | number | undefined, now: () => number): string {
	if (token === undefined) {
		return dayKey(now());
	}

	if (token instanceof Date) {
		return dayKey(token.getTime());
	}

	if (typeof token === 'number') {
		return dayKey(token);
	}

	if (token === 'today') {
		return dayKey(now());
	}

	if (token === 'yesterday') {
		return dayKey(now() - DAY_MS);
	}

	if (DAY_KEY_PATTERN.test(token)) {
		return token;
	}

	throw new TypeError(`Expected a day as 'today', 'yesterday', 'YYYY-MM-DD', Date or timestamp, got ${token}`);
}

// Enumerate local day keys from `startKey` to `endKey` inclusive.
export function enumerateDayKeys(startKey: string, endKey: string): string[] {
	const [startYear, startMonth, startDay] = startKey.split('-').map(Number);
	const [endYear, endMonth, endDay] = endKey.split('-').map(Number);
	if (startYear === undefined || startMonth === undefined || startDay === undefined
		|| endYear === undefined || endMonth === undefined || endDay === undefined) {
		throw new RangeError(`Invalid day range: ${startKey} .. ${endKey}`);
	}

	const cursor = new Date(startYear, startMonth - 1, startDay);
	const end = new Date(endYear, endMonth - 1, endDay);
	const keys: string[] = [];
	let guard = 0;
	while (cursor.getTime() <= end.getTime() && guard < 36_600) {
		keys.push(dayKey(cursor.getTime()));
		cursor.setDate(cursor.getDate() + 1);
		guard += 1;
	}

	return keys;
}

const isFiniteNumber = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value);

const PHASES: ReadonlySet<FlowPhase> = new Set(['enqueue', 'start', 'finish']);
const OUTCOMES: ReadonlySet<FlowOutcome> = new Set(['success', 'failed', 'empty']);

function optionalNumber(raw: Record<string, unknown>, key: string, minimum = 0): number | undefined {
	const value = raw[key];
	return isFiniteNumber(value) && value >= minimum ? value : undefined;
}

function normalizeRecord(raw: Record<string, unknown>, fallbackShard: string, sequence: number): StoredFlowRecord | undefined {
	const {jobId, phase, at} = raw;
	if (!isFiniteNumber(at)) {
		return undefined;
	}

	if (typeof jobId !== 'string' || jobId.length === 0) {
		return undefined;
	}

	if (typeof phase !== 'string' || !PHASES.has(phase as FlowPhase)) {
		return undefined;
	}

	const outcomeValue = raw['outcome'];
	const outcome = typeof outcomeValue === 'string' && OUTCOMES.has(outcomeValue as FlowOutcome)
		? outcomeValue as FlowOutcome
		: undefined;
	const attempt = optionalNumber(raw, 'attempt');
	const waitMs = optionalNumber(raw, 'waitMs');
	const runMs = optionalNumber(raw, 'runMs');
	const idValue = raw['id'];
	const shardValue = raw['shard'];

	return {
		v: CURRENT_RECORD_VERSION,
		seq: isFiniteNumber(raw['seq']) ? raw['seq'] : sequence,
		id: typeof idValue === 'string' && idValue.length > 0 ? idValue : `${fallbackShard}:${jobId}:${phase}:${sequence}`,
		shard: typeof shardValue === 'string' && shardValue.length > 0 ? shardValue : fallbackShard,
		at,
		jobId,
		phase: phase as FlowPhase,
		...(outcome !== undefined && {outcome}),
		...(attempt !== undefined && {attempt}),
		...(waitMs !== undefined && {waitMs}),
		...(runMs !== undefined && {runMs}),
	};
}

function legacyPhase(code: unknown): FlowPhase | undefined {
	if (code === 'q') {
		return 'enqueue';
	}

	if (code === 's') {
		return 'start';
	}

	return code === 'd' ? 'finish' : undefined;
}

function legacyOutcome(raw: Record<string, unknown>): FlowOutcome {
	if (raw['empty'] === 1 || raw['empty'] === true) {
		return 'empty';
	}

	return raw['ok'] === 0 || raw['ok'] === false ? 'failed' : 'success';
}

// Migration for the earliest on-disk shape (version absent or `v: 0`), which
// used short field names and encoded the terminal outcome as `ok`/`empty`.
function migrateLegacy(raw: Record<string, unknown>, fallbackShard: string, lineNumber: number): StoredFlowRecord | undefined {
	const phase = legacyPhase(raw['e']);
	const jobId = raw['j'];
	const at = raw['t'];
	if (phase === undefined || typeof jobId !== 'string' || !isFiniteNumber(at)) {
		return undefined;
	}

	const sequence = isFiniteNumber(raw['seq']) ? raw['seq'] : lineNumber;
	const idValue = raw['id'];
	const shardValue = raw['shard'];
	const waitMs = optionalNumber(raw, 'w');
	const runMs = optionalNumber(raw, 'c');

	return {
		v: CURRENT_RECORD_VERSION,
		seq: sequence,
		id: typeof idValue === 'string' && idValue.length > 0 ? idValue : `legacy:${jobId}:${phase}:${sequence}`,
		shard: typeof shardValue === 'string' && shardValue.length > 0 ? shardValue : fallbackShard,
		at,
		jobId,
		phase,
		...((phase === 'finish') && {outcome: legacyOutcome(raw)}),
		...(waitMs !== undefined && {waitMs}),
		...(runMs !== undefined && {runMs}),
	};
}

// Decode one JSONL line. Returns `undefined` for a torn/corrupt line or a record
// written by a newer format this build cannot understand; callers count those
// as skipped instead of letting one bad tail line kill recovery.
export function migrateRecordLine(line: string, fallbackShard: string, lineNumber: number): StoredFlowRecord | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(line) as unknown;
	} catch {
		return undefined;
	}

	if (typeof parsed !== 'object' || parsed === null) {
		return undefined;
	}

	const raw = parsed as Record<string, unknown>;
	const version = raw['v'];
	if (version === CURRENT_RECORD_VERSION) {
		return normalizeRecord(raw, fallbackShard, lineNumber);
	}

	return version === undefined || version === 0
		? migrateLegacy(raw, fallbackShard, lineNumber)
		// A future major version: do not guess its fields.
		: undefined;
}

export type JournalReadResult = {
	records: StoredFlowRecord[];
	physicalLines: number;
	skipped: number;
};

export async function readJournalRecords(filePath: string, fallbackShard: string): Promise<JournalReadResult> {
	let text: string;
	try {
		text = await fs.readFile(filePath, 'utf8');
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
			return {records: [], physicalLines: 0, skipped: 0};
		}

		throw error;
	}

	const records: StoredFlowRecord[] = [];
	let physicalLines = 0;
	let skipped = 0;
	const lines = text.split('\n');
	for (const [index, line] of lines.entries()) {
		if (line === undefined || line.trim().length === 0) {
			continue;
		}

		physicalLines += 1;
		const record = migrateRecordLine(line, fallbackShard, index + 1);
		if (record === undefined) {
			skipped += 1;
		} else {
			records.push(record);
		}
	}

	return {records, physicalLines, skipped};
}

export async function atomicWriteJson(filePath: string, value: unknown): Promise<void> {
	const temporaryPath = `${filePath}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 10)}`;
	try {
		await fs.writeFile(temporaryPath, JSON.stringify(value), 'utf8');
		await fs.rename(temporaryPath, filePath);
	} catch (error) {
		await fs.rm(temporaryPath, {force: true}).catch(() => undefined);
		throw error;
	}
}

export async function readJsonFile<T>(filePath: string): Promise<T | undefined> {
	try {
		const text = await fs.readFile(filePath, 'utf8');
		return JSON.parse(text) as T;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
			return undefined;
		}

		throw error;
	}
}

export function flowFilePaths(directory: string, name: string): {eventsPath: string; checkpointPath: string} {
	return {
		eventsPath: path.join(directory, `${name}.events.jsonl`),
		checkpointPath: path.join(directory, `${name}.state.json`),
	};
}

export type EventJournalOptions = {
	readonly filePath: string;
	// Hard cap on records kept in the current segment. A batch that crosses it
	// triggers a checkpoint + rotation before the batch is appended. 0 = unlimited.
	readonly maxEntries: number;
	// Buffer this many lines before scheduling a flush.
	readonly batchSize: number;
	// Called inside the write chain before rotating away the current log, so the
	// aggregate checkpoint can be persisted before old records are removed.
	readonly beforeRotate?: () => Promise<void>;
};

// Append-only JSONL writer with a bounded write buffer and a serialized write
// chain. The hot path only pushes a serialized line; all disk I/O happens in
// the chain, so `record()` never blocks on the filesystem.
export class EventJournal {
	#buffer: string[] = [];
	#chain: Promise<void> = Promise.resolve();
	readonly #beforeRotate: (() => Promise<void>) | undefined;

	readonly filePath: string;
	readonly maxEntries: number;
	readonly batchSize: number;
	entriesInFile = 0;

	constructor(options: EventJournalOptions) {
		this.filePath = options.filePath;
		this.maxEntries = options.maxEntries;
		this.batchSize = options.batchSize;
		this.#beforeRotate = options.beforeRotate;
	}

	setEntriesInFile(count: number): void {
		this.entriesInFile = count;
	}

	// Push one serialized line into the bounded write buffer. Returns `false`
	// when the buffer is at `maxBufferLines` and the raw line is shed; the
	// caller still keeps its aggregate counters.
	enqueueLineLimited(line: string, maxBufferLines: number): boolean {
		if (maxBufferLines > 0 && this.#buffer.length >= maxBufferLines) {
			return false;
		}

		this.#buffer.push(line);
		if (this.#buffer.length >= this.batchSize) {
			void this.flush().catch(() => undefined);
		}

		return true;
	}

	async flush(): Promise<void> {
		const lines = this.#buffer;
		this.#buffer = [];
		if (lines.length === 0) {
			return this.#chain;
		}

		const task = this.#chain.then(async () => {
			if (this.maxEntries > 0 && this.entriesInFile + lines.length > this.maxEntries) {
				await this.#beforeRotate?.();
				await fs.rm(this.filePath, {force: true});
				this.entriesInFile = 0;
			}

			await fs.appendFile(this.filePath, `${lines.join('\n')}\n`, 'utf8');
			this.entriesInFile += lines.length;
		});

		// Keep the chain alive after a failed write; the returned promise still
		// surfaces the failure to `close()`/`flush()` callers.
		this.#chain = task.catch(() => undefined);
		return task;
	}

	// Drop the log and any buffered lines (used by `reset()`).
	async reset(): Promise<void> {
		this.#buffer = [];
		await this.#chain;
		await fs.rm(this.filePath, {force: true});
		this.entriesInFile = 0;
	}
}
