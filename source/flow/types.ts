import type {LatencyHistogramData} from './histogram.js';

// The four facts a job can go through. `enqueue` is 出手（入队）, `start` is the
// moment a worker picks it up, and `finish` carries the terminal outcome.
export type FlowPhase = 'enqueue' | 'start' | 'finish';

// `success` is 成, `failed` is 栽, `empty` is 扑空: the job ran but found nothing.
export type FlowOutcome = 'success' | 'failed' | 'empty';

// One accounting fact. Every field except `jobId` and `phase` is optional so the
// hot path can pass only what it measured. Timing can be given as durations
// (`waitMs`/`runMs`) or as reference timestamps (`enqueuedAt`/`startedAt`).
export type FlowFactInput = {
	// Stable idempotency key. Defaults to `${shard}:${jobId}:${phase}[:${attempt}]`,
	// so replaying the same fact (retry, redelivery, log copy) is applied once.
	id?: string;
	jobId: string;
	phase: FlowPhase;
	outcome?: FlowOutcome;
	// Event time in epoch milliseconds. Defaults to the ledger clock.
	at?: number;
	shard?: string;
	attempt?: number;
	// Queue wait (排了多久), measured at `start`.
	waitMs?: number;
	// Service duration (干又花了多久), measured at `finish`.
	runMs?: number;
	enqueuedAt?: number;
	startedAt?: number;
};

// The on-disk envelope of the current format. Records are one JSON object per line.
export type StoredFlowRecord = {
	v: 1;
	// Monotonic sequence inside one ledger, used for checkpoint tail replay.
	seq: number;
	id: string;
	shard: string;
	at: number;
	jobId: string;
	phase: FlowPhase;
	outcome?: FlowOutcome;
	attempt?: number;
	waitMs?: number;
	runMs?: number;
};

// Aggregated state of one local calendar day. Histograms are fixed-tier, so this
// object is tiny no matter how many facts the day held.
export type DayStatsData = {
	date: string;
	submitted: number;
	started: number;
	succeeded: number;
	failed: number;
	empty: number;
	// Facts shed under the entry cap or write pressure. The summary never silently
	// loses counters: shedding is always counted here.
	dropped: number;
	duplicatesSkipped: number;
	wait: LatencyHistogramData;
	run: LatencyHistogramData;
};

// A complete, point-in-time, serializable copy of a ledger's aggregates. Safe to
// hand to another process or another shard for reconciliation. It contains no
// per-event records, so its size does not grow with the event count.
export type FlowSnapshot = {
	format: 'p-queue-flow-snapshot';
	version: 1;
	shardId: string;
	exportedAt: number;
	lastSeq: number;
	totalAccepted: number;
	days: DayStatsData[];
};

// Durable checkpoint of the aggregate state, written atomically next to the WAL.
export type FlowCheckpoint = {
	format: 'p-queue-flow-checkpoint';
	version: 1;
	shardId: string;
	savedAt: number;
	lastSeq: number;
	totalAccepted: number;
	journalEntries: number;
	days: DayStatsData[];
};

export type RecoveryInfo = {
	checkpointLoaded: boolean;
	replayed: number;
	skipped: number;
	journalLines: number;
};
