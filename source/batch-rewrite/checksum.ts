export type ChecksumInput = string | Uint8Array;

export function byteLength(input: ChecksumInput): number {
	return typeof input === 'string' ? new TextEncoder().encode(input).byteLength : input.byteLength;
}

// Dependency-free FNV-1a checksum for compact receipts and benchmark verification.
export function fnv1aChecksum(input: ChecksumInput): string {
	const bytes = typeof input === 'string' ? new TextEncoder().encode(input) : input;
	let hash = 0x81_1C_9D_C5;

	for (const byte of bytes) {
		hash = Math.imul(hash ^ byte, 0x01_00_01_93) >>> 0;
	}

	return hash.toString(16).padStart(8, '0');
}
