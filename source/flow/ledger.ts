import {mkdirSync} from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import {DEFAULT_LATENCY_BOUNDARIES, LatencyHistogram, type LatencyReport} from './histogram.js';
import {
	CHECKPOINT_FORMAT,
	EventJournal,
	SNAPSHOT_FORMAT,
	atomicWriteJson,
	dayKey,
	enumerateDayKeys,
	flowFilePaths,
	readJournalRecords,
	readJsonFile,
	resolveDayKey,
} from './journal.js';
import type {
	FlowCheckpoint,
	FlowFactInput,
	FlowOutcome,
	FlowPhase,
	FlowSnapshot,
	RecoveryInfo,
	StoredFlowRecord,
} from './types.js';

const DEFAULT_MAX_JOURNAL_ENTRIES = 5_000_000;
const DEFAULT_DEDUP_CAPACITY = 100_000;
const DEFAULT_FLUSH_INTERVAL_MS = 5;
const DEFAULT_BATCH_SIZE = 512;
const DEFAULT_CHECKPOINT_EVERY = 10_000;
const DEFAULT_MAX_BUFFER_LINES = 100_000;

export type FlowLedgerOptions = {
	readonly shardId?: string;
	// Directory for the versioned JSONL WAL and atomic checkpoint. Omit for a
	// purely in-memory ledger (used by merge/report passes).
	readonly dir?: string;
	// File base name; files are `<name>.events.jsonl` and `<name>.state.json`.
	readonly name?: string;
	readonly boundaries?: readonly number[];
	// Raw records retained in the current WAL segment before checkpoint+rotation.
	// The requirement's 5,000,000-entry ceiling is the default.
	readonly maxJournalEntries?: number;
	readonly flushIntervalMs?: number;
	readonly batchSize?: number;
	readonly checkpointEvery?: number;
	// Bounded LRU of fact ids used for live idempotency. Exact cross-book dedup
	// happens in `mergeJournalFiles()` with a full id set.
	readonly dedupCapacity?: number;
	// Maximum serialized lines waiting in the write buffer. Beyond it, new raw
	// lines are shed (counted as `dropped`) while aggregates still update.
	readonly maxBufferLines?: number;
	readonly now?: () => number;
};

export type Counters = {
	submitted: number;
	started: number;
	succeeded: number;
	failed: number;
	empty: number;
	dropped: number;
	duplicatesSkipped: number;
};

export type Rates = {
	// 成 / (成 + 栽): the success rate the boss asks for. 扑空 is not a failure.
	success: number | undefined;
	failure: number | undefined;
	// 抓到 / (抓到 + 扑空): hit rate of the fetch itself.
	hit: number | undefined;
	// Facts that reached a terminal state over 出手.
	completion: number | undefined;
	// 成 / 出手.
	yield: number | undefined;
};

export type DayReport = Counters & {
	date: string;
	rates: Rates;
	wait: LatencyReport;
	run: LatencyReport;
};

export type FlowSummary = {
	shardId: string;
	generatedAt: number;
	range: {mode: 'today' | 'day' | 'range' | 'days'; keys: string[]};
	totals: Counters;
	rates: Rates;
	wait: LatencyReport;
	run: LatencyReport;
	days: DayReport[];
	lastSeq: number;
	totalAccepted: number;
	recovery: RecoveryInfo;
};

export type SummaryQuery = {
	// 'today' (default), 'yesterday', 'YYYY-MM-DD', a Date or epoch ms.
	day?: string | Date | number;
	from?: number;
	to?: number;
	// Last N local calendar days ending today.
	days?: number;
};

export type MergeJournalResult = {
	ledger: FlowLedger;
	read: number;
	unique: number;
	duplicates: number;
	skipped: number;
};

// `record-id` dedupes identical fact envelopes (redelivery, copied logs,
// replay). `job-phase` additionally collapses the same job phase booked by
// different shard books, which is the "same matter recorded four times" case.
export type MergeIdentity = 'record-id' | 'job-phase';

const zeroCounters = (): Counters => ({
	submitted: 0,
	started: 0,
	succeeded: 0,
	failed: 0,
	empty: 0,
	dropped: 0,
	duplicatesSkipped: 0,
});

const ratio = (numerator: number, denominator: number): number | undefined =>
	denominator === 0 ? undefined : numerator / denominator;

function ratesFor(counters: Counters): Rates {
	const terminalFailures = counters.succeeded + counters.failed;
	const fetchOutcomes = counters.succeeded + counters.empty;
	const terminalAll = terminalFailures + counters.empty;
	return {
		success: ratio(counters.succeeded, terminalFailures),
		failure: ratio(counters.failed, terminalFailures),
		hit: ratio(counters.succeeded, fetchOutcomes),
		completion: ratio(terminalAll, counters.submitted),
		yield: ratio(counters.succeeded, counters.submitted),
	};
}

type DayState = Counters & {
	date: string;
	wait: LatencyHistogram;
	run: LatencyHistogram;
};

// Bounded insertion-ordered LRU of fact ids. The live path must not remember
// every id forever; retries arrive immediately, so a capped cache covers them.
class IdempotencyCache {
	readonly #seen = new Map<string, true>();
	readonly capacity: number;

	constructor(capacity: number) {
		this.capacity = capacity;
	}

	has(key: string): boolean {
		if (!this.#seen.has(key)) {
			return false;
		}

		this.#seen.delete(key);
		this.#seen.set(key, true);
		return true;
	}

	add(key: string): void {
		this.#seen.set(key, true);
		while (this.#seen.size > this.capacity) {
			const oldest = this.#seen.keys().next().value;
			if (oldest === undefined) {
				break;
			}

			this.#seen.delete(oldest);
		}
	}

	clear(): void {
		this.#seen.clear();
	}
}

// Per-job timing handle. The timestamps live in the caller's closure (for example
// the task wrapper in `instrumentQueue`), never in the ledger, so accounting
// memory stays flat with the number of jobs.
export class FlowJob {
	readonly #ledger: FlowLedger;
	readonly #jobId: string;
	readonly #shard: string | undefined;
	readonly #attempt: number | undefined;
	#enqueuedAt: number | undefined;
	#startedAt: number | undefined;

	constructor(ledger: FlowLedger, jobId: string, options: {shard?: string; attempt?: number} = {}) {
		this.#ledger = ledger;
		this.#jobId = jobId;
		this.#shard = options.shard;
		this.#attempt = options.attempt;
	}

	enqueue(at?: number): this {
		this.#enqueuedAt = at ?? this.#ledger.clock();
		this.#ledger.enqueue(this.#jobId, {at: this.#enqueuedAt, shard: this.#shard, attempt: this.#attempt});
		return this;
	}

	start(at?: number): this {
		this.#startedAt = at ?? this.#ledger.clock();
		this.#ledger.start(this.#jobId, {
			at: this.#startedAt,
			enqueuedAt: this.#enqueuedAt,
			shard: this.#shard,
			attempt: this.#attempt,
		});
		return this;
	}

	finish(outcome: FlowOutcome = 'success', at?: number): this {
		this.#ledger.finish(this.#jobId, outcome, {
			at: at ?? this.#ledger.clock(),
			startedAt: this.#startedAt,
			shard: this.#shard,
			attempt: this.#attempt,
		});
		return this;
	}

	succeed(at?: number): this {
		return this.finish('success', at);
	}

	fail(at?: number): this {
		return this.finish('failed', at);
	}

	// 扑空: the job ran and the source had nothing to return.
	miss(at?: number): this {
		return this.finish('empty', at);
	}
}

/**
One shard's flow books: counters plus fixed-tier latency histograms per local
day, an optional versioned JSONL WAL with atomic checkpoints, and point-in-time
snapshots. The hot path is O(1) per fact and keeps no per-event objects.
*/
export class FlowLedger {
	static async create(options: FlowLedgerOptions = {}): Promise<FlowLedger> {
		const ledger = new FlowLedger(options);
		await ledger.load();
		return ledger;
	}

	static #durationFrom(at: number, reference: number | undefined): number | undefined {
		if (reference === undefined) {
			return undefined;
		}

		const duration = at - reference;
		return Number.isFinite(duration) && duration >= 0 ? duration : undefined;
	}

	static async readSnapshot(filePath: string): Promise<FlowSnapshot> {
		const snapshot = await readJsonFile<FlowSnapshot>(filePath);
		if (snapshot?.format !== SNAPSHOT_FORMAT || snapshot?.version !== 1
			|| !Array.isArray(snapshot?.days)) {
			throw new TypeError(`Not a valid flow snapshot: ${filePath}`);
		}

		return snapshot;
	}

	readonly #days = new Map<string, DayState>();
	readonly #dedup: IdempotencyCache;
	readonly #journal: EventJournal | undefined;
	readonly #checkpointPath: string | undefined;
	readonly #flushIntervalMs: number;
	readonly #checkpointEvery: number;
	readonly #maxBufferLines: number;
	readonly #recovery: RecoveryInfo = {
		checkpointLoaded: false,
		replayed: 0,
		skipped: 0,
		journalLines: 0,
	};

	#flushTimer: NodeJS.Timeout | undefined;
	#lastSeq = 0;
	#totalAccepted = 0;
	#checkpointChain: Promise<void> = Promise.resolve();
	#loadPromise: Promise<RecoveryInfo> | undefined;

	readonly shardId: string;
	readonly name: string;
	readonly dir: string | undefined;
	readonly boundaries: readonly number[];
	readonly clock: () => number;
	readonly eventsPath: string | undefined;

	constructor(options: FlowLedgerOptions = {}) {
		this.shardId = options.shardId ?? 'shard-0';
		this.name = options.name ?? 'flow';
		this.dir = options.dir;
		this.boundaries = options.boundaries ?? DEFAULT_LATENCY_BOUNDARIES;
		this.clock = options.now ?? (() => Date.now());
		this.#flushIntervalMs = options.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS;
		this.#checkpointEvery = options.checkpointEvery ?? DEFAULT_CHECKPOINT_EVERY;
		this.#maxBufferLines = options.maxBufferLines ?? DEFAULT_MAX_BUFFER_LINES;
		this.#dedup = new IdempotencyCache(options.dedupCapacity ?? DEFAULT_DEDUP_CAPACITY);

		if (this.dir === undefined) {
			return;
		}

		mkdirSync(this.dir, {recursive: true});
		const paths = flowFilePaths(this.dir, this.name);
		this.eventsPath = paths.eventsPath;
		this.#checkpointPath = paths.checkpointPath;
		this.#journal = new EventJournal({
			filePath: paths.eventsPath,
			maxEntries: options.maxJournalEntries ?? DEFAULT_MAX_JOURNAL_ENTRIES,
			batchSize: options.batchSize ?? DEFAULT_BATCH_SIZE,
			beforeRotate: async () => this.writeCheckpoint(),
		});
		this.#startFlushTimer();
	}

	#startFlushTimer(): void {
		if (this.#flushIntervalMs <= 0 || this.#journal === undefined) {
			return;
		}

		this.#flushTimer = setInterval(() => {
			void this.#journal?.flush().catch(() => undefined);
		}, this.#flushIntervalMs);
		this.#flushTimer.unref();
	}

	#ensureDay(date: string): DayState {
		const existing = this.#days.get(date);
		if (existing !== undefined) {
			return existing;
		}

		const day: DayState = {
			date,
			...zeroCounters(),
			wait: new LatencyHistogram(this.boundaries),
			run: new LatencyHistogram(this.boundaries),
		};
		this.#days.set(date, day);
		return day;
	}

	#fold(day: DayState, fact: {
		phase: FlowPhase;
		outcome?: FlowOutcome;
		waitMs?: number;
		runMs?: number;
	}): void {
		switch (fact.phase) {
			case 'enqueue': {
				day.submitted += 1;
				break;
			}

			case 'start': {
				day.started += 1;
				if (fact.waitMs !== undefined && Number.isFinite(fact.waitMs) && fact.waitMs >= 0) {
					day.wait.observe(fact.waitMs);
				}

				break;
			}

			case 'finish': {
				const outcome = fact.outcome ?? 'success';
				if (outcome === 'success') {
					day.succeeded += 1;
				} else if (outcome === 'failed') {
					day.failed += 1;
				} else {
					day.empty += 1;
				}

				if (fact.runMs !== undefined && Number.isFinite(fact.runMs) && fact.runMs >= 0) {
					day.run.observe(fact.runMs);
				}

				break;
			}
		}
	}

	#applyStored(record: StoredFlowRecord): void {
		this.#dedup.add(record.id);
		const day = this.#ensureDay(dayKey(record.at));
		this.#fold(day, {
			phase: record.phase,
			outcome: record.outcome,
			waitMs: record.waitMs,
			runMs: record.runMs,
		});
		if (record.seq > this.#lastSeq) {
			this.#lastSeq = record.seq;
		}

		this.#totalAccepted += 1;
	}

	async #recover(): Promise<RecoveryInfo> {
		const journal = this.#journal;
		const {eventsPath} = this;
		const checkpointPath = this.#checkpointPath;
		if (journal === undefined || eventsPath === undefined || checkpointPath === undefined) {
			return {...this.#recovery};
		}

		const read = await readJournalRecords(eventsPath, this.shardId);
		this.#recovery.journalLines = read.physicalLines;
		this.#recovery.skipped += read.skipped;
		const checkpoint = await this.#readCheckpoint(checkpointPath);
		const hasCheckpoint = this.#isValidCheckpoint(checkpoint);
		if (hasCheckpoint && checkpoint !== undefined) {
			this.#hydrateCheckpoint(checkpoint, journal);
		}

		this.#replayRecords(read.records, hasCheckpoint);

		return {...this.#recovery};
	}

	async #readCheckpoint(checkpointPath: string): Promise<FlowCheckpoint | undefined> {
		try {
			return await readJsonFile<FlowCheckpoint>(checkpointPath);
		} catch {
			// A corrupt checkpoint falls back to replaying the whole WAL.
			return undefined;
		}
	}

	#isValidCheckpoint(checkpoint: FlowCheckpoint | undefined): boolean {
		return checkpoint?.format === CHECKPOINT_FORMAT
			&& checkpoint?.version === 1
			&& Array.isArray(checkpoint?.days);
	}

	#hydrateCheckpoint(checkpoint: FlowCheckpoint, journal: EventJournal): void {
		for (const data of checkpoint.days) {
			this.#days.set(data.date, {
				date: data.date,
				submitted: data.submitted ?? 0,
				started: data.started ?? 0,
				succeeded: data.succeeded ?? 0,
				failed: data.failed ?? 0,
				empty: data.empty ?? 0,
				dropped: data.dropped ?? 0,
				duplicatesSkipped: data.duplicatesSkipped ?? 0,
				wait: LatencyHistogram.fromData(data.wait),
				run: LatencyHistogram.fromData(data.run),
			});
		}

		this.#lastSeq = Number.isFinite(checkpoint.lastSeq) ? checkpoint.lastSeq : 0;
		this.#totalAccepted = Number.isFinite(checkpoint.totalAccepted)
			? checkpoint.totalAccepted
			: this.#lastSeq;
		this.#recovery.checkpointLoaded = true;
		journal.setEntriesInFile(checkpoint.journalEntries ?? 0);
	}

	#replayRecords(records: readonly StoredFlowRecord[], hasCheckpoint: boolean): void {
		for (const record of records) {
			// Checkpoint already contains every record up to its lastSeq.
			if (hasCheckpoint && record.seq <= this.#lastSeq) {
				continue;
			}

			this.#applyStored(record);
			this.#recovery.replayed += 1;
		}
	}

	#snapshotDays() {
		// Spread is the idiomatic conversion here; Iterator#toArray needs a newer TS lib.
		// eslint-disable-next-line unicorn/prefer-iterator-to-array
		return [...this.#days.values()]
			.toSorted((a, b) => a.date.localeCompare(b.date))
			.map(day => ({
				date: day.date,
				submitted: day.submitted,
				started: day.started,
				succeeded: day.succeeded,
				failed: day.failed,
				empty: day.empty,
				dropped: day.dropped,
				duplicatesSkipped: day.duplicatesSkipped,
				wait: day.wait.toData(),
				run: day.run.toData(),
			}));
	}

	#resolveKeys(query: SummaryQuery | undefined): {mode: FlowSummary['range']['mode']; keys: string[]} {
		if (query?.day !== undefined) {
			return {mode: 'day', keys: [resolveDayKey(query.day, this.clock)]};
		}

		if (query?.from !== undefined || query?.to !== undefined) {
			const now = this.clock();
			let startKey = dayKey(query.from ?? now);
			let endKey = dayKey(query.to ?? now);
			if (startKey > endKey) {
				[startKey, endKey] = [endKey, startKey];
			}

			return {mode: 'range', keys: enumerateDayKeys(startKey, endKey)};
		}

		if (query?.days !== undefined) {
			const count = Math.max(1, Math.floor(query.days));
			const now = this.clock();
			const endKey = dayKey(now);
			const start = new Date(now);
			start.setDate(start.getDate() - (count - 1));
			return {mode: 'days', keys: enumerateDayKeys(dayKey(start.getTime()), endKey)};
		}

		return {mode: 'today', keys: [dayKey(this.clock())]};
	}

	#dayReport(date: string): DayReport {
		const day = this.#days.get(date);
		const counters: Counters = day === undefined
			? zeroCounters()
			: {
				submitted: day.submitted,
				started: day.started,
				succeeded: day.succeeded,
				failed: day.failed,
				empty: day.empty,
				dropped: day.dropped,
				duplicatesSkipped: day.duplicatesSkipped,
			};

		return {
			date,
			...counters,
			rates: ratesFor(counters),
			wait: (day?.wait ?? new LatencyHistogram(this.boundaries)).report(),
			run: (day?.run ?? new LatencyHistogram(this.boundaries)).report(),
		};
	}

	#aggregateHistogram(keys: string[], metric: 'wait' | 'run'): LatencyReport {
		const histograms = keys
			.map(key => this.#days.get(key)?.[metric])
			.filter((histogram): histogram is LatencyHistogram => histogram !== undefined);

		if (histograms.length === 0) {
			return new LatencyHistogram(this.boundaries).report();
		}

		const aggregate = new LatencyHistogram(histograms[0]!.boundaries);
		for (const histogram of histograms) {
			aggregate.merge(histogram);
		}

		return aggregate.report();
	}

	get recoveryInfo(): RecoveryInfo {
		return {...this.#recovery};
	}

	get lastSequence(): number {
		return this.#lastSeq;
	}

	get totalAccepted(): number {
		return this.#totalAccepted;
	}

	job(jobId: string, options: {shard?: string; attempt?: number} = {}): FlowJob {
		return new FlowJob(this, jobId, options);
	}

	// Record one accounting fact. Synchronous and allocation-light; safe to call
	// from the queue's hot path at 20k jobs/s.
	record(input: FlowFactInput): void {
		if (typeof input.jobId !== 'string' || input.jobId.length === 0) {
			throw new TypeError('FlowLedger.record requires a non-empty `jobId`');
		}

		const at = input.at ?? this.clock();
		if (!Number.isFinite(at)) {
			throw new TypeError('FlowLedger.record requires a finite event time');
		}

		const shard = input.shard ?? this.shardId;
		const identity = input.id
			?? `${shard}:${input.jobId}:${input.phase}${input.attempt === undefined ? '' : `:${input.attempt}`}`;

		if (this.#dedup.has(identity)) {
			this.#ensureDay(dayKey(at)).duplicatesSkipped += 1;
			return;
		}

		this.#dedup.add(identity);
		const sequence = ++this.#lastSeq;
		this.#totalAccepted += 1;
		const day = this.#ensureDay(dayKey(at));
		const waitMs = input.waitMs ?? FlowLedger.#durationFrom(at, input.enqueuedAt);
		const runMs = input.runMs ?? FlowLedger.#durationFrom(at, input.startedAt);

		this.#fold(day, {
			phase: input.phase, outcome: input.outcome, waitMs, runMs,
		});

		const stored: StoredFlowRecord = {
			v: 1,
			seq: sequence,
			id: identity,
			shard,
			at,
			jobId: input.jobId,
			phase: input.phase,
			...(input.outcome !== undefined && {outcome: input.outcome}),
			...(input.attempt !== undefined && {attempt: input.attempt}),
			...(waitMs !== undefined && {waitMs}),
			...(runMs !== undefined && {runMs}),
		};

		if (this.#journal !== undefined) {
			const isAccepted = this.#journal.enqueueLineLimited(JSON.stringify(stored), this.#maxBufferLines);
			if (!isAccepted) {
				// Collision policy: keep the aggregate complete, shed only the raw
				// durable line and make the loss visible in `dropped`.
				day.dropped += 1;
			}
		}

		if (this.#checkpointEvery > 0 && this.#totalAccepted % this.#checkpointEvery === 0) {
			this.#checkpointChain = this.#checkpointChain
				.then(async () => this.writeCheckpoint())
				.catch(() => undefined);
		}
	}

	enqueue(jobId: string, options: Omit<FlowFactInput, 'jobId' | 'phase'> = {}): void {
		this.record({...options, jobId, phase: 'enqueue'});
	}

	start(jobId: string, options: Omit<FlowFactInput, 'jobId' | 'phase'> = {}): void {
		this.record({...options, jobId, phase: 'start'});
	}

	finish(jobId: string, outcome: FlowOutcome = 'success', options: Omit<FlowFactInput, 'jobId' | 'phase' | 'outcome'> = {}): void {
		this.record({
			...options, jobId, phase: 'finish', outcome,
		});
	}

	// Apply a decoded WAL record during recovery or journal merging. Unlike
	// `record()`, it does not assign a sequence or append to the WAL.
	ingestRecord(record: StoredFlowRecord): void {
		this.#applyStored(record);
	}

	async load(): Promise<RecoveryInfo> {
		this.#loadPromise ??= this.#recover();
		return this.#loadPromise;
	}

	// Consistent point-in-time copy. All state updates are synchronous, so no
	// event can be applied halfway through this copy. The returned object and
	// its arrays are independent of the ledger's mutable state.
	snapshot(): FlowSnapshot {
		return {
			format: SNAPSHOT_FORMAT,
			version: 1,
			shardId: this.shardId,
			exportedAt: this.clock(),
			lastSeq: this.#lastSeq,
			totalAccepted: this.#totalAccepted,
			days: this.#snapshotDays(),
		};
	}

	async writeSnapshot(filePath: string): Promise<void> {
		await atomicWriteJson(filePath, this.snapshot());
	}

	// Fold another shard's aggregate snapshot into this ledger. Histogram tiers
	// must use the same boundaries (the cluster configures them identically).
	ingestSnapshot(snapshot: FlowSnapshot): void {
		if (snapshot.format !== SNAPSHOT_FORMAT || snapshot.version !== 1) {
			throw new TypeError('Cannot ingest a snapshot with an unsupported format/version');
		}

		for (const data of snapshot.days) {
			const day = this.#ensureDay(data.date);
			day.submitted += data.submitted ?? 0;
			day.started += data.started ?? 0;
			day.succeeded += data.succeeded ?? 0;
			day.failed += data.failed ?? 0;
			day.empty += data.empty ?? 0;
			day.dropped += data.dropped ?? 0;
			day.duplicatesSkipped += data.duplicatesSkipped ?? 0;
			day.wait.merge(LatencyHistogram.fromData(data.wait));
			day.run.merge(LatencyHistogram.fromData(data.run));
		}
	}

	// Build the ops report. Defaults to today; pass `{day: 'yesterday'}` for the
	// recurring morning question, or `{days: 7}` / `{from, to}` for ranges.
	summary(query?: SummaryQuery): FlowSummary {
		const range = this.#resolveKeys(query);
		const days = range.keys.map(key => this.#dayReport(key));
		const totals = zeroCounters();
		for (const day of days) {
			totals.submitted += day.submitted;
			totals.started += day.started;
			totals.succeeded += day.succeeded;
			totals.failed += day.failed;
			totals.empty += day.empty;
			totals.dropped += day.dropped;
			totals.duplicatesSkipped += day.duplicatesSkipped;
		}

		return {
			shardId: this.shardId,
			generatedAt: this.clock(),
			range,
			totals,
			rates: ratesFor(totals),
			wait: this.#aggregateHistogram(range.keys, 'wait'),
			run: this.#aggregateHistogram(range.keys, 'run'),
			days,
			lastSeq: this.#lastSeq,
			totalAccepted: this.#totalAccepted,
			recovery: this.recoveryInfo,
		};
	}

	// Flush buffered WAL lines to the page cache. Process death loses at most the
	// not-yet-flushed batch; a graceful `close()` persists everything.
	async flush(): Promise<void> {
		if (this.#journal !== undefined) {
			await this.#journal.flush();
		}
	}

	async writeCheckpoint(): Promise<void> {
		if (this.#checkpointPath === undefined) {
			return;
		}

		const checkpoint: FlowCheckpoint = {
			format: CHECKPOINT_FORMAT,
			version: 1,
			shardId: this.shardId,
			savedAt: this.clock(),
			lastSeq: this.#lastSeq,
			totalAccepted: this.#totalAccepted,
			journalEntries: this.#journal?.entriesInFile ?? 0,
			days: this.#snapshotDays(),
		};
		await atomicWriteJson(this.#checkpointPath, checkpoint);
	}

	// Stop the flush timer, push the WAL and write a final checkpoint.
	async close(): Promise<void> {
		if (this.#flushTimer !== undefined) {
			clearInterval(this.#flushTimer);
			this.#flushTimer = undefined;
		}

		await this.#journal?.flush();
		await this.writeCheckpoint();
	}

	// Clear all accounts and (by default) the WAL and checkpoint, then keep
	// recording into a fresh generation. Pass `archiveDir` to move the previous
	// journal and checkpoint aside instead of deleting them.
	async reset(options: {archiveDir?: string} = {}): Promise<void> {
		await this.#journal?.flush();

		const {eventsPath} = this;
		const checkpointPath = this.#checkpointPath;
		// The three presence checks are intentionally explicit for the archive path.
		// eslint-disable-next-line unicorn/prefer-simple-condition-first
		if (options.archiveDir !== undefined && eventsPath !== undefined && checkpointPath !== undefined) {
			await fs.mkdir(options.archiveDir, {recursive: true});
			const stamp = new Date(this.clock()).toISOString().replaceAll(/[.:]/gv, '-');
			await Promise.all([eventsPath, checkpointPath].map(async sourcePath => {
				try {
					await fs.access(sourcePath);
				} catch {
					return;
				}

				const destination = path.join(options.archiveDir!, `${path.basename(sourcePath)}.${stamp}`);
				await fs.rename(sourcePath, destination);
			}));
		}

		this.#days.clear();
		this.#dedup.clear();
		this.#lastSeq = 0;
		this.#totalAccepted = 0;
		this.#recovery.replayed = 0;
		this.#recovery.skipped = 0;
		this.#recovery.journalLines = 0;
		this.#recovery.checkpointLoaded = false;
		await this.#journal?.reset();
		if (checkpointPath !== undefined) {
			await fs.rm(checkpointPath, {force: true});
		}
	}
}

// Additive merge of per-shard aggregate snapshots. Correct when the four shards
// own disjoint job partitions (see `routeShard`); histogram tiers add exactly.
export function mergeSnapshots(snapshots: readonly FlowSnapshot[], options: {shardId?: string} = {}): FlowLedger {
	const merged = new FlowLedger({shardId: options.shardId ?? 'merged'});
	for (const snapshot of snapshots) {
		merged.ingestSnapshot(snapshot);
	}

	return merged;
}

// Reconcile raw shard journals (or re-delivered copies of them). Facts are
// deduped by a stable key with an exact set, so the same job recorded by two
// shards, or the same log read twice, is counted once and once only.
export async function mergeJournalFiles(
	filePaths: readonly string[],
	options: {shardId?: string; dedupe?: boolean; identity?: MergeIdentity} = {},
): Promise<MergeJournalResult> {
	const shouldDedupe = options.dedupe ?? true;
	const identity = options.identity ?? 'record-id';
	const fallbackShard = options.shardId ?? 'merged';
	const merged = new FlowLedger({shardId: fallbackShard});
	const seen = new Set<string>();
	let read = 0;
	let duplicates = 0;
	let skipped = 0;

	const reads = await Promise.all(filePaths.map(async filePath => readJournalRecords(filePath, fallbackShard)));
	for (const result of reads) {
		skipped += result.skipped;
		for (const record of result.records) {
			read += 1;
			const dedupeKey = identity === 'job-phase'
				? `${record.jobId}:${record.phase}${record.attempt === undefined ? '' : `:${record.attempt}`}`
				: record.id;
			if (shouldDedupe && seen.has(dedupeKey)) {
				duplicates += 1;
			} else {
				seen.add(dedupeKey);
				merged.ingestRecord(record);
			}
		}
	}

	return {
		ledger: merged, read, unique: read - duplicates, duplicates, skipped,
	};
}
