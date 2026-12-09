import assert from 'node:assert/strict';
import {mkdtemp} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import process from 'node:process';
import PQueue from '../source/index.js';
import {
	FlowLedger,
	ShardCluster,
	instrumentQueue,
	mergeJournalFiles,
	type FlowSummary,
} from '../source/flow/index.js';

const sleep = async (milliseconds: number): Promise<void> => {
	await new Promise<void>(resolve => {
		setTimeout(resolve, milliseconds);
	});
};

// Deterministic LCG so the demo is reproducible without bitwise operators.
function createRandom(seed: number): () => number {
	let state = seed;
	return () => {
		state = ((state * 1_664_525) + 1_013_904_223) % 4_294_967_296;
		return state / 4_294_967_296;
	};
}

const formatMilliseconds = (value: number | undefined): string =>
	value === undefined ? '-' : `${value.toFixed(1)}ms`;

function printReport(title: string, report: FlowSummary): void {
	const {totals: counters, rates} = report;
	console.log('');
	console.log(`== ${title} ==`);
	console.log(
		`出手 ${counters.submitted} | 开跑 ${counters.started} | 成 ${counters.succeeded} `
		+ `| 栽 ${counters.failed} | 扑空 ${counters.empty} `
		+ `| 重复剔除 ${counters.duplicatesSkipped} | 压力丢笔 ${counters.dropped}`,
	);
	const percent = (value: number | undefined): string => (value === undefined ? '-' : `${(value * 100).toFixed(1)}%`);
	console.log(
		`成功率(成/(成+栽)) ${percent(rates.success)} | 抓取命中(成/(成+扑空)) ${percent(rates.hit)} `
		+ `| 终态闭环 ${percent(rates.completion)}`,
	);
	console.log(
		`排队等待: n=${report.wait.count} mean=${formatMilliseconds(report.wait.mean)} `
		+ `p50=${formatMilliseconds(report.wait.p50)} p95=${formatMilliseconds(report.wait.p95)} `
		+ `p99=${formatMilliseconds(report.wait.p99)} max=${formatMilliseconds(report.wait.max)} `
		+ `| 最慢档 ${report.wait.slowestBucket?.label ?? '-'}`,
	);
	console.log(
		`干活耗时: n=${report.run.count} mean=${formatMilliseconds(report.run.mean)} `
		+ `p50=${formatMilliseconds(report.run.p50)} p95=${formatMilliseconds(report.run.p95)} `
		+ `p99=${formatMilliseconds(report.run.p99)} max=${formatMilliseconds(report.run.max)} `
		+ `| 最慢档 ${report.run.slowestBucket?.label ?? '-'}`
		+ `(count=${report.run.slowestBucket?.count ?? 0})`,
	);
	console.log('干活耗时档位分布:');
	for (const bucket of report.run.buckets) {
		if (bucket.count > 0) {
			console.log(`  ${bucket.label.padEnd(12)} ${String(bucket.count).padStart(5)}  ${(bucket.share * 100).toFixed(1)}%`);
		}
	}
}

async function main(): Promise<void> {
	const directory = await mkdtemp(path.join(tmpdir(), 'p-queue-flow-demo-'));
	console.log(`流水目录(四摊各自的 WAL 与检查点): ${directory}`);

	// 1) Four parallel shards, each with its own durable books and its own queue.
	const cluster = await ShardCluster.create({dir: directory, shardCount: 4, flushIntervalMs: 10});
	const random = createRandom(20_261_210);
	const queues = cluster.shards.map(ledger => {
		const queue = new PQueue({concurrency: 4});
		instrumentQueue(queue, {
			ledger,
			classify: result => (result as {kind?: string} | undefined)?.kind === 'empty' ? 'empty' : 'success',
		});
		return queue;
	});

	const totalJobs = 320;
	const settlements: Array<Promise<void>> = [];
	for (let index = 0; index < totalJobs; index += 1) {
		const jobId = `crawl-${String(index).padStart(5, '0')}`;
		const shardIndex = cluster.route(jobId);
		const queue = queues[shardIndex]!;
		const roll = random();
		const duration = 2 + Math.floor(random() * 18);
		const outcome = roll < 0.78 ? 'ok' : (roll < 0.9 ? 'empty' : 'failed');

		const promise = queue.add(async () => {
			await sleep(duration);
			if (outcome === 'failed') {
				throw new Error(`simulated fetch failure for ${jobId}`);
			}

			return outcome === 'empty' ? {kind: 'empty', items: []} : {kind: 'ok', items: [{id: jobId}]};
		}, {id: jobId});
		settlements.push(promise.then(() => undefined).catch(() => undefined));
	}

	await Promise.all(settlements);
	await Promise.all(queues.map(async queue => queue.onIdle()));

	// Graceful stop: flush WAL and write checkpoints for every shard.
	await cluster.closeAll();

	// 2) The merged daily report the ops person asks for every morning.
	const merged = cluster.summary();
	printReport('四摊合并 · 今天的流水汇总', merged);
	assert.equal(merged.totals.submitted, totalJobs);
	assert.equal(merged.totals.started, totalJobs);
	assert.equal(merged.totals.succeeded + merged.totals.failed + merged.totals.empty, totalJobs);

	for (const [index, shard] of cluster.shards.entries()) {
		const report = shard.summary();
		console.log(
			`  摊 ${index} ${shard.shardId}: 出手 ${report.totals.submitted} `
			+ `成 ${report.totals.succeeded} 栽 ${report.totals.failed} 扑空 ${report.totals.empty} `
			+ `run p99 ${formatMilliseconds(report.run.p99)}`,
		);
	}

	// 3) Reconcile the four WALs; reading every log twice (redelivery/copy) must
	// not change a single total thanks to stable fact ids.
	const paths = cluster.shards
		.map(shard => shard.eventsPath)
		.filter((filePath): filePath is string => filePath !== undefined);
	const once = await mergeJournalFiles(paths);
	const twice = await mergeJournalFiles([...paths, ...paths]);
	console.log('');
	console.log(`对账去重: 四份日志读出 ${once.read} 条事实, 去重后 ${once.unique} 条`);
	console.log(`日志整体重放一遍: 读出 ${twice.read} 条, 识别重复 ${twice.duplicates} 条, 去重后 ${twice.unique} 条`);
	assert.equal(twice.unique, once.unique);
	assert.equal(twice.ledger.summary().totals.submitted, totalJobs);

	// 4) A shard process dies and comes back: accounts are rebuilt from WAL+checkpoint.
	const reopened = await ShardCluster.create({dir: directory, shardCount: 4, flushIntervalMs: 10});
	const recovered = reopened.summary();
	assert.equal(recovered.totals.submitted, totalJobs);
	assert.equal(recovered.totals.succeeded, merged.totals.succeeded);
	assert.equal(recovered.totals.failed, merged.totals.failed);
	assert.equal(recovered.totals.empty, merged.totals.empty);
	console.log(`崩溃恢复: 四摊重新打开后找回 ${recovered.totals.submitted} 笔, 与停机前一致`);

	// 5) Online complete copy while the service keeps taking traffic.
	const liveLedger = reopened.shards[0]!;
	const liveQueue = new PQueue({concurrency: 2});
	instrumentQueue(liveQueue, {ledger: liveLedger});
	const burstCount = 40;
	const burstSettlements: Array<Promise<void>> = [];
	for (let index = 0; index < burstCount; index += 1) {
		burstSettlements.push(liveQueue.add(async () => {
			await sleep(1 + Math.floor(random() * 4));
			return {kind: 'ok'};
		}, {id: `burst-${index}`}).then(() => undefined).catch(() => undefined));
	}

	await Promise.all(burstSettlements);
	await liveQueue.onIdle();
	const snapshotPath = path.join(directory, 'online-snapshot.json');
	const snapshot = liveLedger.snapshot();
	await liveLedger.writeSnapshot(snapshotPath);
	const loadedSnapshot = await FlowLedger.readSnapshot(snapshotPath);
	assert.equal(loadedSnapshot.totalAccepted, snapshot.totalAccepted);
	console.log(`不停服快照: ${snapshotPath} (${JSON.stringify(snapshot).length} bytes, ${snapshot.days.length} 个日档)`);
	await reopened.closeAll();

	// 6) The recurring "what did yesterday look like" question, from retained days.
	const history = new FlowLedger({shardId: 'history-demo'});
	const yesterday = Date.now() - (24 * 60 * 60 * 1000);
	for (let index = 0; index < 50; index += 1) {
		const jobId = `yesterday-${index}`;
		const at = yesterday + (index * 1000);
		history.enqueue(jobId, {at});
		history.start(jobId, {at: at + 8, enqueuedAt: at});
		if (index % 10 === 9) {
			history.finish(jobId, 'empty', {at: at + 300, startedAt: at + 8});
		} else if (index % 7 === 6) {
			history.finish(jobId, 'failed', {at: at + 400, startedAt: at + 8});
		} else {
			history.finish(jobId, 'success', {at: at + 200 + (index % 900), startedAt: at + 8});
		}
	}

	printReport('运维晨问 · 昨天的流水', history.summary({day: 'yesterday'}));

	// 7) Clear at any time, then keep booking into a fresh generation.
	const resetDirectory = await mkdtemp(path.join(tmpdir(), 'p-queue-flow-reset-'));
	const resetLedger = await FlowLedger.create({dir: resetDirectory, name: 'reset-demo', flushIntervalMs: 0});
	resetLedger.enqueue('before-clear');
	resetLedger.finish('before-clear', 'success');
	await resetLedger.reset();
	assert.equal(resetLedger.summary().totals.submitted, 0);
	resetLedger.enqueue('after-clear');
	resetLedger.finish('after-clear', 'success');
	await resetLedger.close();
	const afterReset = await FlowLedger.create({dir: resetDirectory, name: 'reset-demo', flushIntervalMs: 0});
	assert.equal(afterReset.summary().totals.submitted, 1);
	await afterReset.close();
	console.log('随时清零: 清零后只记新账, 重启也不会把旧账读回来');

	console.log('');
	console.log(`DEMO_OK 数据目录保留在 ${directory}`);
}

try {
	await main();
} catch (error: unknown) {
	console.error(error);
	process.exitCode = 1;
}
