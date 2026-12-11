import {
	mkdir,
	readdir,
	rename,
	rm,
	writeFile,
} from 'node:fs/promises';
import path from 'node:path';
import {randomUUID} from 'node:crypto';
import type {RewriteReceipt, RewriteRecord} from './types.js';

export type RewriteStore<
	TReceipt extends RewriteReceipt = RewriteReceipt,
	TPayload = unknown,
> = {
	commit(record: RewriteRecord<TPayload>, receipt: TReceipt): void | Promise<void>;
};

export class MemoryRewriteStore<
	TReceipt extends RewriteReceipt = RewriteReceipt,
	TPayload = unknown,
> implements RewriteStore<TReceipt, TPayload> {
	readonly #receipts = new Map<string, TReceipt>();

	commit(_record: RewriteRecord<TPayload>, receipt: TReceipt): void {
		if (this.#receipts.has(receipt.id)) {
			throw new Error(`Duplicate rewrite receipt for record "${receipt.id}"`);
		}

		this.#receipts.set(receipt.id, receipt);
	}

	get size(): number {
		return this.#receipts.size;
	}

	get(id: string): TReceipt | undefined {
		return this.#receipts.get(id);
	}

	ids(): string[] {
		return [...this.#receipts.keys()];
	}

	clear(): void {
		this.#receipts.clear();
	}
}

function fileNameForId(id: string): string {
	return id.replaceAll(/[^\w\-.]/g, '_').slice(0, 180) || 'record';
}

// Every committed record is a same-filesystem temp file followed by an atomic rename.
// A killed process can leave *.tmp files, but it can never leave a final record half-written.
export class AtomicRecordStore<TPayload extends string | Uint8Array = string | Uint8Array>
implements RewriteStore<RewriteReceipt, TPayload> {
	readonly directory: string;

	constructor(directory: string) {
		this.directory = directory;
	}

	async commit(record: RewriteRecord<TPayload>, _receipt: RewriteReceipt): Promise<void> {
		await mkdir(this.directory, {recursive: true});

		const finalPath = path.join(this.directory, `${fileNameForId(record.id)}.record`);
		const temporaryPath = path.join(
			this.directory,
			`.${fileNameForId(record.id)}.${process.pid}.${randomUUID()}.tmp`,
		);

		await writeFile(temporaryPath, record.payload);
		await rename(temporaryPath, finalPath);
	}

	async removeTemporaryFiles(): Promise<string[]> {
		await mkdir(this.directory, {recursive: true});
		const entries = await readdir(this.directory);
		const temporaryFiles = entries.filter(name => name.endsWith('.tmp'));

		await Promise.all(temporaryFiles.map(async name => rm(path.join(this.directory, name), {force: true})));
		return temporaryFiles;
	}

	async readRecordIds(): Promise<string[]> {
		await mkdir(this.directory, {recursive: true});
		const entries = await readdir(this.directory);
		return entries.filter(name => name.endsWith('.record')).sort();
	}
}
