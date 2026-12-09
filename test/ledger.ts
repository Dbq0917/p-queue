import {after, test} from 'node:test';
import assert from 'node:assert/strict';
import {
	appendFile,
	copyFile,
	mkdtemp,
	readFile,
	readdir,
	rm,
	writeFile,
} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import delay from 'delay';
import PQueue from '../source/index.js';
import {
	FlowLedger,
	ShardCluster,
	instrumentQueue,
	mergeJournalFiles,
	mergeSnapshots,
	routeShard,
} from '../source/flow/index.js';

const temporaryDirectories: string[] = [];

after(async () => {
	await Promise.all(temporaryDirectories.map(async directory => rm(directory, {recursive: true, force: true})));
});

async function temporaryDirectory(prefix = 'p-queue-flow-test-'): Promise<string> {
	const directory = await mkdtemp(path.join(tmpdir(), prefix));
	temporaryDirectories.push(directory);
	return directory;
}

const BASE_TIME = 1_765_000_000_000;
const DAY_MS = 24 * 60 * 60 * 1000;

test('FlowLedger counts 出手/成/栽/扑空 and derives success rates', () => {
	const ledger = new FlowLedger({now: () => BASE_TIME});

	for (let index = 0; index < 10; index += 1) {
		const jobId = `job-${index}`;
		ledger.enqueue(jobId, {at: BASE_TIME + index});
		ledger.start(jobId, {at: BASE_TIME + 100 + index, enqueuedAt: BASE_TIME + index});
	}

	for (let index = 0; index < 7; index += 1) {
		ledger.finish(`job-${index}`, 'success', {at: BASE_TIME + 200 + index, startedAt: BASE_TIME + 100 + index});
	}

	ledger.finish('job-7', 'failed', {at: BASE_TIME + 200, startedAt: BASE_TIME + 100});
	ledger.finish('job-8', 'failed', {at: BASE_TIME + 200, startedAt: BASE_TIME + 100});
	ledger.finish('job-9', 'empty', {at: BASE_TIME + 200, startedAt: BASE_TIME + 100});

	const summary = ledger.summary();
	assert.equal(summary.range.keys.length, 1);
	assert.deepEqual(summary.totals, {
		submitted: 10,
		started: 10,
		succeeded: 7,
		failed: 2,
		empty: 1,
		dropped: 0,
		duplicatesSkipped: 0,
	});
	assert.ok(Math.abs((summary.rates.success ?? 0) - (7 / 9)) < 1e-12);
	assert.ok(Math.abs((summary.rates.failure ?? 0) - (2 / 9)) < 1e-12);
	assert.ok(Math.abs((summary.rates.hit ?? 0) - (7 / 8)) < 1e-12);
	assert.equal(summary.rates.completion, 1);
	assert.equal(summary.rates.yield, 0.7);

	// Every wait was exactly 100ms, which lands in the 100–200ms tier.
	assert.equal(summary.wait.count, 10);
	assert.equal(summary.wait.mean, 100);
	assert.equal(summary.wait.min, 100);
	assert.equal(summary.wait.max, 100);
	assert.ok(summary.wait.p50! >= 100);
	assert.ok(summary.wait.p50! <= 200);
	assert.equal(summary.wait.slowestBucket?.lowerMs, 100);
	assert.equal(summary.wait.slowestBucket?.count, 10);

	assert.equal(summary.run.count, 10);
	assert.equal(summary.run.slowestBucket?.lowerMs, 100);

	// Empty denominators stay undefined instead of producing NaN.
	const empty = new FlowLedger().summary();
	assert.equal(empty.rates.success, undefined);
	assert.equal(empty.wait.p99, undefined);
	assert.equal(empty.run.slowestBucket, undefined);
});

test('latency percentiles locate the slowest tier across the full range', () => {
	const ledger = new FlowLedger({now: () => BASE_TIME});
	for (let milliseconds = 1; milliseconds <= 1000; milliseconds += 1) {
		ledger.finish(`latency-${milliseconds}`, 'success', {at: BASE_TIME + milliseconds, runMs: milliseconds});
	}

	const {run} = ledger.summary();
	assert.equal(run.count, 1000);
	assert.equal(run.min, 1);
	assert.equal(run.max, 1000);
	assert.ok(run.p50! > 495, `p50 was ${run.p50}`);
	assert.ok(run.p50! < 510, `p50 was ${run.p50}`);
	assert.ok(run.p95! > 940, `p95 was ${run.p95}`);
	assert.ok(run.p95! < 960, `p95 was ${run.p95}`);
	assert.ok(run.p99! > 985, `p99 was ${run.p99}`);
	assert.ok(run.p99! < 995, `p99 was ${run.p99}`);
	// The exact 1000ms sample sits in the open 1000–2000ms tier.
	assert.equal(run.slowestBucket?.lowerMs, 1000);
	assert.equal(run.slowestBucket?.upperMs, 2000);
	assert.equal(run.slowestBucket?.count, 1);
	assert.equal(run.buckets.length, 14);
});

test('duplicate facts with the same stable id are booked once', () => {
	const ledger = new FlowLedger();
	const fact = {
		jobId: 'same-job', phase: 'finish' as const, outcome: 'success' as const, runMs: 5,
	};
	ledger.record(fact);
	ledger.record({...fact});
	assert.equal(ledger.summary().totals.succeeded, 1);
	assert.equal(ledger.summary().totals.duplicatesSkipped, 1);

	ledger.record({id: 'fixed-id', jobId: 'job-a', phase: 'enqueue'});
	ledger.record({id: 'fixed-id', jobId: 'job-b', phase: 'enqueue'});
	assert.equal(ledger.summary().totals.submitted, 1);
	assert.equal(ledger.summary().totals.duplicatesSkipped, 2);
});

test('four shards merge without gaps or double counts, including replayed logs', async () => {
	const directory = await temporaryDirectory();
	const cluster = await ShardCluster.create({
		dir: directory,
		shardCount: 4,
		flushIntervalMs: 0,
		now: () => BASE_TIME,
	});

	const totalJobs = 400;
	const expected = {success: 0, failed: 0, empty: 0};
	const rangeQuery = {from: BASE_TIME - DAY_MS, to: BASE_TIME + DAY_MS};
	for (let index = 0; index < totalJobs; index += 1) {
		const jobId = `job-${index}`;
		const route = cluster.route(jobId);
		const ledger = cluster.shards[route]!;
		const roll = (index * 37) % 100;
		const outcome = roll < 80 ? 'success' : (roll < 90 ? 'empty' : 'failed');
		expected[outcome] += 1;
		const timestamp = BASE_TIME + (index * 1000);
		ledger.job(jobId)
			.enqueue(timestamp)
			.start(timestamp + 5)
			.finish(outcome, timestamp + 5 + (index % 50));
	}

	const merged = cluster.summary(rangeQuery);
	assert.equal(merged.totals.submitted, totalJobs);
	assert.equal(merged.totals.started, totalJobs);
	assert.equal(merged.totals.succeeded, expected.success);
	assert.equal(merged.totals.failed, expected.failed);
	assert.equal(merged.totals.empty, expected.empty);
	assert.equal(merged.wait.count, totalJobs);
	assert.equal(merged.run.count, totalJobs);

	// The additive snapshot merge agrees with the cluster summary.
	const snapshotMerge = mergeSnapshots(cluster.snapshots()).summary(rangeQuery);
	assert.deepEqual(snapshotMerge.totals, merged.totals);

	// Flush the WALs, then reconcile them once and with every file read twice
	// (a redelivered/copied log). Exact id dedup must keep the unique total.
	await cluster.flushAll();
	const paths = cluster.shards.map(shard => shard.eventsPath).filter((filePath): filePath is string => filePath !== undefined);
	assert.equal(paths.length, 4);
	const once = await mergeJournalFiles(paths);
	assert.equal(once.read, totalJobs * 3);
	assert.equal(once.unique, totalJobs * 3);
	assert.equal(once.duplicates, 0);
	assert.equal(once.ledger.summary(rangeQuery).totals.succeeded, expected.success);

	const replayed = await mergeJournalFiles([...paths, ...paths]);
	assert.equal(replayed.read, totalJobs * 6);
	assert.equal(replayed.unique, totalJobs * 3);
	assert.equal(replayed.duplicates, totalJobs * 3);
	assert.equal(replayed.ledger.summary(rangeQuery).totals.submitted, totalJobs);
	assert.equal(replayed.ledger.summary(rangeQuery).totals.succeeded, expected.success);

	// Reopen the whole cluster from disk: every shard's accounts survive restart.
	await cluster.closeAll();
	const reopened = await ShardCluster.create({
		dir: directory,
		shardCount: 4,
		flushIntervalMs: 0,
		now: () => BASE_TIME,
	});
	const recovered = reopened.summary(rangeQuery);
	assert.equal(recovered.totals.submitted, totalJobs);
	assert.equal(recovered.totals.succeeded, expected.success);
	assert.equal(recovered.totals.failed, expected.failed);
	assert.equal(recovered.totals.empty, expected.empty);
	await reopened.closeAll();
});

test('job-phase identity collapses the same job booked by two shard books', async () => {
	const directory = await temporaryDirectory();
	const firstPath = path.join(directory, 'a.events.jsonl');
	const secondPath = path.join(directory, 'b.events.jsonl');
	await writeFile(firstPath, [
		JSON.stringify({
			v: 1, seq: 1, id: 'shard-0:shared-job:enqueue', shard: 'shard-0', at: BASE_TIME, jobId: 'shared-job', phase: 'enqueue',
		}),
		JSON.stringify({
			v: 1, seq: 2, id: 'shard-0:shared-job:finish', shard: 'shard-0', at: BASE_TIME + 9, jobId: 'shared-job', phase: 'finish', outcome: 'success', runMs: 9,
		}),
	].join('\n') + '\n');
	// Another shard recorded the same business job with its own envelope ids.
	await writeFile(secondPath, [
		JSON.stringify({
			v: 1, seq: 1, id: 'shard-1:shared-job:enqueue', shard: 'shard-1', at: BASE_TIME, jobId: 'shared-job', phase: 'enqueue',
		}),
		JSON.stringify({
			v: 1, seq: 2, id: 'shard-1:shared-job:finish', shard: 'shard-1', at: BASE_TIME + 11, jobId: 'shared-job', phase: 'finish', outcome: 'success', runMs: 11,
		}),
	].join('\n') + '\n');

	const byRecordId = await mergeJournalFiles([firstPath, secondPath]);
	const mergedRange = {from: BASE_TIME - DAY_MS, to: BASE_TIME + DAY_MS};
	assert.equal(byRecordId.ledger.summary(mergedRange).totals.submitted, 2, 'envelope ids differ, so record-id merge keeps both books');

	const byJob = await mergeJournalFiles([firstPath, secondPath], {identity: 'job-phase'});
	assert.equal(byJob.duplicates, 2);
	assert.equal(byJob.unique, 2);
	const summary = byJob.ledger.summary(mergedRange);
	assert.equal(summary.totals.submitted, 1);
	assert.equal(summary.totals.succeeded, 1);
	assert.equal(summary.run.count, 1);
});

test('day queries answer today, yesterday and ranges', () => {
	const now = BASE_TIME + (10 * DAY_MS);
	const ledger = new FlowLedger({now: () => now});
	const yesterday = now - DAY_MS;
	ledger.enqueue('old-job', {at: yesterday});
	ledger.finish('old-job', 'success', {at: yesterday + 1000, runMs: 5});
	ledger.enqueue('today-job');
	ledger.finish('today-job', 'failed', {runMs: 7});

	const yesterdaySummary = ledger.summary({day: 'yesterday'});
	assert.equal(yesterdaySummary.range.mode, 'day');
	assert.equal(yesterdaySummary.days.length, 1);
	assert.equal(yesterdaySummary.totals.submitted, 1);
	assert.equal(yesterdaySummary.totals.succeeded, 1);
	assert.equal(yesterdaySummary.run.count, 1);

	const todaySummary = ledger.summary();
	assert.equal(todaySummary.range.mode, 'today');
	assert.equal(todaySummary.totals.submitted, 1);
	assert.equal(todaySummary.totals.failed, 1);

	const rangeSummary = ledger.summary({from: yesterday - 1000, to: now + 1000});
	assert.equal(rangeSummary.range.mode, 'range');
	assert.equal(rangeSummary.totals.submitted, 2);

	const twoDays = ledger.summary({days: 2});
	assert.equal(twoDays.range.mode, 'days');
	assert.equal(twoDays.days.length, 2);
	assert.equal(twoDays.totals.submitted, 2);

	const explicitDay = ledger.summary({day: new Date(yesterday)});
	assert.equal(explicitDay.totals.submitted, 1);
	assert.throws(() => ledger.summary({day: 'not-a-day'}), TypeError);
});

test('a restarted shard recovers its WAL accounts and keeps accumulating', async () => {
	const directory = await temporaryDirectory();
	const first = await FlowLedger.create({
		dir: directory, name: 'recover', flushIntervalMs: 0, now: () => BASE_TIME,
	});
	for (let index = 0; index < 100; index += 1) {
		first.enqueue(`persisted-${index}`, {at: BASE_TIME + index});
		if (index % 2 === 0) {
			first.finish(`persisted-${index}`, 'success', {at: BASE_TIME + index + 1, runMs: index});
		}
	}

	await first.flush();
	// Deliberately do not call close(): the process "dies" with only the WAL.

	const second = await FlowLedger.create({
		dir: directory, name: 'recover', flushIntervalMs: 0, now: () => BASE_TIME,
	});
	assert.equal(second.recoveryInfo.checkpointLoaded, false);
	assert.equal(second.recoveryInfo.replayed, 150);
	assert.equal(second.summary().totals.submitted, 100);
	assert.equal(second.summary().totals.succeeded, 50);
	for (let index = 0; index < 50; index += 1) {
		second.enqueue(`after-restart-${index}`);
	}

	await second.close();

	// A manually appended out-of-checkpoint record plus a torn tail line.
	await appendFile(second.eventsPath!, JSON.stringify({
		v: 1, seq: 999, id: 'manual-tail', shard: 'recover', at: BASE_TIME + 9999, jobId: 'manual', phase: 'enqueue',
	}) + '\n');
	await appendFile(second.eventsPath!, 'this line was cut mid-write\n');

	const third = await FlowLedger.create({
		dir: directory, name: 'recover', flushIntervalMs: 0, now: () => BASE_TIME,
	});
	assert.equal(third.recoveryInfo.checkpointLoaded, true);
	assert.ok(third.recoveryInfo.skipped >= 1);
	const summary = third.summary();
	assert.equal(summary.totals.submitted, 151);
	assert.equal(summary.totals.succeeded, 50);
	await third.close();
});

test('new code reads old-version journal entries', async () => {
	const directory = await temporaryDirectory();
	await copyFile(
		new URL('fixtures/flow/legacy-v0.events.jsonl', import.meta.url),
		path.join(directory, 'legacy.events.jsonl'),
	);

	const ledger = await FlowLedger.create({
		dir: directory, name: 'legacy', flushIntervalMs: 0, now: () => BASE_TIME,
	});
	assert.equal(ledger.recoveryInfo.skipped, 0);
	const summary = ledger.summary();
	assert.equal(summary.totals.submitted, 3, 'legacy q records for jobs 1, 2 and 4');
	assert.equal(summary.totals.started, 1);
	assert.equal(summary.totals.succeeded, 2);
	assert.equal(summary.totals.failed, 1);
	assert.equal(summary.totals.empty, 1);
	assert.equal(summary.wait.count, 1);
	assert.equal(summary.wait.mean, 12);
	assert.equal(summary.run.count, 4);
	assert.equal(summary.run.min, 40);
	assert.equal(summary.run.max, 1500);
	await ledger.close();

	// A record from a newer major version is skipped, not fatal.
	const futurePath = path.join(directory, 'future.events.jsonl');
	await writeFile(futurePath, [
		JSON.stringify({v: 99, something: 'future format'}),
		JSON.stringify({
			v: 1, seq: 1, id: 'current', shard: 'x', at: BASE_TIME, jobId: 'j', phase: 'enqueue',
		}),
	].join('\n') + '\n');
	const merged = await mergeJournalFiles([futurePath]);
	assert.equal(merged.skipped, 1);
	assert.equal(merged.unique, 1);
});

test('snapshot is an independent online copy and round-trips through JSON', async () => {
	const first = new FlowLedger({shardId: 'snapshot-a'});
	first.enqueue('job-a');
	first.finish('job-a', 'success', {runMs: 10});
	const snapshotA = first.snapshot();

	first.enqueue('job-a-again');
	first.finish('job-a-again', 'failed', {runMs: 20});
	assert.equal(snapshotA.days[0]!.submitted, 1, 'snapshot must not mutate with later recording');
	assert.equal(first.snapshot().days[0]!.submitted, 2);

	const second = new FlowLedger({shardId: 'snapshot-b'});
	second.enqueue('job-b');
	second.finish('job-b', 'empty', {runMs: 30});

	const merged = mergeSnapshots([snapshotA, second.snapshot()]).summary();
	assert.equal(merged.totals.submitted, 2);
	assert.equal(merged.totals.succeeded, 1);
	assert.equal(merged.totals.empty, 1);

	const directory = await temporaryDirectory();
	const snapshotPath = path.join(directory, 'live-snapshot.json');
	await first.writeSnapshot(snapshotPath);
	const loaded = await FlowLedger.readSnapshot(snapshotPath);
	// JSON omits properties whose value is `undefined` (empty histogram bounds),
	// so compare against a JSON round-tripped copy of the in-memory snapshot.
	// eslint-disable-next-line unicorn/prefer-structured-clone -- the JSON round-trip is the snapshot file contract under test
	const expectedDays = JSON.parse(JSON.stringify(first.snapshot().days)) as typeof loaded.days;
	assert.deepEqual(loaded.days, expectedDays);
	await assert.rejects(
		FlowLedger.readSnapshot(path.join(directory, 'missing.json')),
		/Not a valid flow snapshot/v,
	);
});

test('reset clears accounts and a fresh generation persists cleanly', async () => {
	const directory = await temporaryDirectory();
	const ledger = await FlowLedger.create({dir: directory, name: 'reset', flushIntervalMs: 0});
	ledger.enqueue('old-job');
	ledger.finish('old-job', 'success');
	await ledger.flush();

	await ledger.reset();
	assert.equal(ledger.summary().totals.submitted, 0);
	assert.equal(ledger.summary().totals.succeeded, 0);

	ledger.enqueue('new-job');
	ledger.finish('new-job', 'success');
	await ledger.close();

	const reopened = await FlowLedger.create({dir: directory, name: 'reset', flushIntervalMs: 0});
	assert.equal(reopened.summary().totals.submitted, 1);
	assert.equal(reopened.summary().totals.succeeded, 1);
	await reopened.close();

	// Archive mode moves the previous journal aside instead of deleting it.
	const archiveDirectory = await temporaryDirectory();
	const archivedLedger = await FlowLedger.create({dir: archiveDirectory, name: 'arch', flushIntervalMs: 0});
	archivedLedger.enqueue('archived-job');
	await archivedLedger.flush();
	const archiveDir = path.join(archiveDirectory, 'archive');
	await archivedLedger.reset({archiveDir});
	const archivedFiles = await readdir(archiveDir);
	assert.ok(archivedFiles.some(fileName => fileName.includes('arch.events.jsonl')));

	archivedLedger.enqueue('fresh-job');
	await archivedLedger.close();
	const afterArchive = await FlowLedger.create({dir: archiveDirectory, name: 'arch', flushIntervalMs: 0});
	assert.equal(afterArchive.summary().totals.submitted, 1);
	await afterArchive.close();
});

test('the journal entry ceiling rotates with a checkpoint and keeps totals', async () => {
	const directory = await temporaryDirectory();
	const ledger = await FlowLedger.create({
		dir: directory,
		name: 'cap',
		maxJournalEntries: 50,
		batchSize: 10,
		flushIntervalMs: 0,
		checkpointEvery: 1_000_000,
	});
	for (let index = 0; index < 120; index += 1) {
		ledger.enqueue(`capped-${index}`);
	}

	await ledger.close();
	const logPath = path.join(directory, 'cap.events.jsonl');
	const logText = await readFile(logPath, 'utf8');
	const lineCount = logText.trim().split('\n').length;
	assert.ok(lineCount <= 50 + 10, `current segment should stay near the cap, got ${lineCount}`);

	const reopened = await FlowLedger.create({dir: directory, name: 'cap', flushIntervalMs: 0});
	assert.equal(reopened.recoveryInfo.checkpointLoaded, true);
	assert.equal(reopened.summary().totals.submitted, 120);
	await reopened.close();
});

test('write pressure sheds raw lines but keeps aggregate totals and counts drops', async () => {
	const directory = await temporaryDirectory();
	const ledger = await FlowLedger.create({
		dir: directory,
		name: 'shed',
		flushIntervalMs: 0,
		batchSize: 10_000,
		maxBufferLines: 5,
	});
	for (let index = 0; index < 20; index += 1) {
		ledger.enqueue(`shed-${index}`);
	}

	const summary = ledger.summary();
	assert.equal(summary.totals.submitted, 20, 'aggregate completeness is never sacrificed');
	assert.equal(summary.totals.dropped, 15);
	await ledger.flush();
	const shedLog = await readFile(path.join(directory, 'shed.events.jsonl'), 'utf8');
	const lines = shedLog.trim().split('\n').length;
	assert.equal(lines, 5, 'only the buffered accepted lines reach the WAL');
	await ledger.close();
});

test('accounting memory stays flat: 100k jobs / 300k facts keep constant-tier state', () => {
	const ledger = new FlowLedger({now: () => BASE_TIME});
	const jobs = 100_000;
	const startedAt = performance.now();
	for (let index = 0; index < jobs; index += 1) {
		const jobId = `flat-${index}`;
		ledger.enqueue(jobId, {at: BASE_TIME});
		ledger.start(jobId, {at: BASE_TIME + 1, waitMs: index % 500});
		ledger.finish(jobId, index % 3 === 0 ? 'failed' : 'success', {at: BASE_TIME + 2, runMs: index % 2000});
	}

	const elapsed = performance.now() - startedAt;
	const summary = ledger.summary();
	assert.equal(summary.totals.submitted, jobs);
	assert.equal(summary.totals.started, jobs);
	assert.equal(summary.totals.succeeded + summary.totals.failed, jobs);
	assert.equal(summary.wait.count, jobs);
	assert.equal(summary.run.count, jobs);

	const snapshot = ledger.snapshot();
	assert.equal(snapshot.days.length, 1);
	assert.equal(snapshot.days[0]!.wait.counts.length, 14);
	assert.ok(JSON.stringify(snapshot).length < 500_000, 'snapshot must stay small (aggregate only)');
	assert.ok(elapsed < 10_000, `300k facts took ${elapsed.toFixed(0)}ms`);
});

test('instrumentQueue books a real PQueue run with outcomes and timings, then restores', async () => {
	const queue = new PQueue({concurrency: 2});
	const ledger = new FlowLedger();
	const restore = instrumentQueue(queue, {
		ledger,
		classify: result => (result as {kind?: string} | undefined)?.kind === 'empty' ? 'empty' : 'success',
	});

	const total = 24;
	let expectedSuccess = 0;
	let expectedFailed = 0;
	let expectedEmpty = 0;
	const settlements: Array<Promise<void>> = [];
	for (let index = 0; index < total; index += 1) {
		const kind = index % 5 === 0 ? 'empty' : (index % 7 === 0 ? 'failed' : 'ok');
		if (kind === 'success' || kind === 'ok') {
			expectedSuccess += 1;
		} else if (kind === 'failed') {
			expectedFailed += 1;
		} else {
			expectedEmpty += 1;
		}

		const promise = queue.add(async () => {
			await delay(1);
			if (kind === 'failed') {
				throw new Error(`simulated failure ${index}`);
			}

			return {kind: kind === 'empty' ? 'empty' : 'ok'};
		}, {id: `instrumented-${index}`});
		settlements.push(promise.then(() => undefined).catch(() => undefined));
	}

	await Promise.all(settlements);
	await queue.onIdle();

	const summary = ledger.summary();
	assert.equal(summary.totals.submitted, total);
	assert.equal(summary.totals.started, total);
	assert.equal(summary.totals.succeeded, expectedSuccess);
	assert.equal(summary.totals.failed, expectedFailed);
	assert.equal(summary.totals.empty, expectedEmpty);
	assert.equal(summary.wait.count, total);
	assert.equal(summary.run.count, total);
	assert.ok(summary.run.mean! >= 0, 'service durations were observed');

	restore();
	await queue.add(async () => 'after-restore');
	await queue.onIdle();
	assert.equal(ledger.summary().totals.submitted, total, 'restored queue is no longer booked');
});

test('routeShard is deterministic and spreads keys across four shards', () => {
	assert.equal(routeShard('same-key', 4), routeShard('same-key', 4));
	const counts = [0, 0, 0, 0];
	for (let index = 0; index < 2000; index += 1) {
		counts[routeShard(`routing-key-${index}`, 4)]! += 1;
	}

	assert.ok(Math.min(...counts) > 350, `unbalanced shard counts: ${counts.join(', ')}`);
	assert.throws(() => routeShard('x', 0), RangeError);
	assert.throws(() => routeShard('x', 1.5), RangeError);
});
