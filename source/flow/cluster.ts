import {
	FlowLedger,
	mergeJournalFiles,
	mergeSnapshots,
	type FlowLedgerOptions,
	type MergeJournalResult,
	type FlowSummary,
	type SummaryQuery,
} from './ledger.js';
import type {FlowSnapshot} from './types.js';

// Stable FNV-1a (32-bit) shard routing. The same job id always lands on the
// same shard, so four parallel workers own disjoint job partitions and their
// aggregate snapshots add up without duplicates.
export function routeShard(key: string, shardCount: number): number {
	// eslint-disable-next-line unicorn/prefer-number-is-safe-integer
	if (!Number.isInteger(shardCount) || shardCount < 1) {
		throw new RangeError(`shardCount must be a positive integer, got ${String(shardCount)}`);
	}

	const bytes = new TextEncoder().encode(key);
	let hash = 0x81_1C_9D_C5;
	// FNV-1a needs 32-bit bitwise operations; the hash only chooses a shard.
	/* eslint-disable no-bitwise -- FNV-1a mixes bits with XOR and unsigned shifts */
	for (const byte of bytes) {
		hash ^= byte;
		hash = Math.imul(hash, 0x01_00_01_93);
	}

	return (hash >>> 0) % shardCount;
	/* eslint-enable no-bitwise -- end FNV-1a bitwise block */
}

export type ShardClusterOptions = Omit<FlowLedgerOptions, 'shardId' | 'name'> & {
	readonly shardCount?: number;
	readonly name?: string;
};

// The four (or N) parallel books. Each shard is an independent `FlowLedger` with
// its own WAL/checkpoint when `dir` is set, so a restarted shard recovers its
// own accounts without touching the others.
export class ShardCluster {
	// Create the cluster and replay every shard's durable log.
	static async create(options: ShardClusterOptions = {}): Promise<ShardCluster> {
		const cluster = new ShardCluster(options);
		await Promise.all(cluster.shards.map(async shard => shard.load()));
		return cluster;
	}

	readonly shardCount: number;
	readonly name: string;
	readonly dir: string | undefined;
	readonly shards: readonly FlowLedger[];

	constructor(options: ShardClusterOptions = {}) {
		this.shardCount = options.shardCount ?? 4;
		this.name = options.name ?? 'flow';
		this.dir = options.dir;
		// eslint-disable-next-line unicorn/prefer-number-is-safe-integer
		if (!Number.isInteger(this.shardCount) || this.shardCount < 1) {
			throw new RangeError(`shardCount must be a positive integer, got ${String(this.shardCount)}`);
		}

		const {
			boundaries,
			dir,
			maxJournalEntries,
			flushIntervalMs,
			batchSize,
			checkpointEvery,
			dedupCapacity,
			maxBufferLines,
			now,
		} = options;

		const shards: FlowLedger[] = [];
		for (let index = 0; index < this.shardCount; index += 1) {
			shards.push(new FlowLedger({
				shardId: `shard-${index}`,
				name: `${this.name}.shard-${index}`,
				dir,
				boundaries,
				maxJournalEntries,
				flushIntervalMs,
				batchSize,
				checkpointEvery,
				dedupCapacity,
				maxBufferLines,
				now,
			}));
		}

		this.shards = shards;
	}

	route(jobId: string): number {
		return routeShard(jobId, this.shardCount);
	}

	ledgerFor(jobId: string): FlowLedger {
		return this.shards[this.route(jobId)] ?? this.shards[0]!;
	}

	snapshots(): FlowSnapshot[] {
		return this.shards.map(shard => shard.snapshot());
	}

	// Additive merge of the four books. Under partitioned routing this is the
	// 不重不漏 total: every job belongs to exactly one shard.
	summary(query?: SummaryQuery): FlowSummary {
		return mergeSnapshots(this.snapshots(), {shardId: 'cluster-merge'}).summary(query);
	}

	// Exact id-dedup reconciliation over all shard WALs. Use when books may
	// overlap (redelivery, a shard replaying another's log, copied files).
	async mergeJournals(): Promise<MergeJournalResult> {
		const paths = this.shards
			.map(shard => shard.eventsPath)
			.filter((filePath): filePath is string => filePath !== undefined);
		return mergeJournalFiles(paths, {shardId: 'cluster-merge'});
	}

	async flushAll(): Promise<void> {
		await Promise.all(this.shards.map(async shard => shard.flush()));
	}

	async closeAll(): Promise<void> {
		await Promise.all(this.shards.map(async shard => shard.close()));
	}

	async resetAll(options: {archiveDir?: string} = {}): Promise<void> {
		await Promise.all(this.shards.map(async shard => shard.reset(options)));
	}
}
