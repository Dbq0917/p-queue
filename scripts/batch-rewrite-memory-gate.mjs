import {execFileSync} from 'node:child_process';
import {existsSync, statSync} from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
import {
	BatchRewriteService,
	MemoryRewriteStore,
	createSimulatedRewriteWriter,
} from '../dist/batch-rewrite/index.js';

const recordCount = 2000;
const payloadBytes = 32 * 1024;
const peakLimitMb = 90;
const afterLimitMb = 70;
const failures = [];

const mb = bytes => bytes / (1024 * 1024);
const rssMb = () => mb(process.memoryUsage().rss);
const maxRssMb = () => process.resourceUsage().maxRSS / 1024;
const gc = () => globalThis.gc?.();
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

function check(condition, message) {
	if (condition) {
		return;
	}

	failures.push(message);
	console.error(`MEMORY_GATE_FAIL ${message}`);
}

function ensureMallocTrim() {
	if (process.platform !== 'linux' || process.env.PQUEUE_DISABLE_NATIVE_TRIM === '1') {
		return undefined;
	}

	try {
		const require = createRequire(import.meta.url);
		const scriptDirectory = path.dirname(fileURLToPath(import.meta.url));
		const sourcePath = path.join(scriptDirectory, 'malloc-trim.c');
		const addonPath = path.join(os.tmpdir(), `p-queue-batch-malloc-trim-${process.arch}.node`);
		const nodeInclude = path.join(path.dirname(process.execPath), '..', 'include', 'node');
		const needsBuild = !existsSync(addonPath)
			|| (existsSync(sourcePath) && statSync(sourcePath).mtimeMs > statSync(addonPath).mtimeMs);

		if (needsBuild) {
			execFileSync('gcc', [
				'-shared',
				'-fPIC',
				'-DNODE_GYP_MODULE_NAME=pqueue_batch_malloc_trim',
				'-I',
				nodeInclude,
				'-o',
				addonPath,
				sourcePath,
			], {stdio: 'pipe'});
		}

		return require(addonPath);
	} catch (error) {
		console.warn(`MEMORY_TRIM_UNAVAILABLE ${error instanceof Error ? error.message : String(error)}`);
		return undefined;
	}
}

async function main() {
	gc();
	await sleep(25);
	gc();
	const rssBeforeMb = rssMb();
	let sampledPeakMb = rssBeforeMb;
	const sampler = setInterval(() => {
		sampledPeakMb = Math.max(sampledPeakMb, rssMb());
	}, 5);

	const store = new MemoryRewriteStore();
	const writer = createSimulatedRewriteWriter({workMs: 0, store, checksum: true});
	const service = new BatchRewriteService({
		concurrency: 4,
		admissionWindow: 8,
		writer,
	});

	async function * records() {
		for (let index = 0; index < recordCount; index += 1) {
			yield {
				id: `memory-${index}`,
				payload: new Uint8Array(payloadBytes),
				bytes: payloadBytes,
			};
		}
	}

	const startedAt = performance.now();
	const report = await service.run(records());
	const elapsedMs = performance.now() - startedAt;
	clearInterval(sampler);

	gc();
	await sleep(100);
	gc();
	await sleep(50);
	gc();

	const rssBeforeTrimMb = rssMb();
	const trimmer = ensureMallocTrim();
	trimmer?.trim();
	await sleep(25);
	gc();
	trimmer?.trim();
	await sleep(25);
	const rssAfterMb = rssMb();
	const rssPeakMb = Math.max(sampledPeakMb, maxRssMb());

	const metrics = {
		runtime: 'compiled-node',
		records: recordCount,
		payloadKiB: payloadBytes / 1024,
		totalPayloadMiB: (recordCount * payloadBytes) / (1024 * 1024),
		elapsedMs: Number(elapsedMs.toFixed(1)),
		rssBeforeMb: Number(rssBeforeMb.toFixed(1)),
		rssPeakMb: Number(rssPeakMb.toFixed(1)),
		rssBeforeTrimMb: Number(rssBeforeTrimMb.toFixed(1)),
		rssAfterGcMb: Number(rssAfterMb.toFixed(1)),
		peakLimitMb,
		afterLimitMb,
		committed: report.counts.committed,
		maxActiveWrites: report.maxActiveWrites,
		storeReceipts: store.size,
		nativeTrim: Boolean(trimmer),
	};

	console.log(`MEMORY_GATE_METRICS ${JSON.stringify(metrics)}`);
	check(report.counts.committed === recordCount, `committed ${report.counts.committed}/${recordCount}`);
	check(store.size === recordCount, `store receipts ${store.size}/${recordCount}`);
	check(report.maxActiveWrites <= 4, `max active writes ${report.maxActiveWrites}`);
	check(rssPeakMb <= peakLimitMb, `peak RSS ${rssPeakMb.toFixed(1)}MB > ${peakLimitMb}MB`);
	check(rssAfterMb <= afterLimitMb, `RSS after reclamation ${rssAfterMb.toFixed(1)}MB > ${afterLimitMb}MB`);

	if (failures.length > 0) {
		console.error(`MEMORY_GATE_FAILED ${failures.length} gate(s)`);
		process.exitCode = 1;
		return;
	}

	console.log('MEMORY_GATE_OK');
}

main().catch(error => {
	console.error(error);
	process.exit(1);
});
