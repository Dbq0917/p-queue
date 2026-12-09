// Fixed-tier latency histogram.
//
// Memory is O(number of tiers) and never grows with the number of observations:
// every sample only increments one bucket plus count/sum/min/max. Buckets use
// half-open intervals `[lower, upper)` with the last bucket open at the top, so
// the "slowest tier" an ops person asks about is a real first-class result.

export const DEFAULT_LATENCY_BOUNDARIES: readonly number[] = [
	1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000,
];

export type LatencyBucketReport = {
	readonly index: number;
	readonly label: string;
	readonly lowerMs: number;
	readonly upperMs: number | undefined;
	readonly count: number;
	readonly share: number;
};

export type LatencyReport = {
	readonly count: number;
	readonly sum: number;
	readonly mean: number | undefined;
	readonly min: number | undefined;
	readonly max: number | undefined;
	// Bucket-interpolated estimates. Resolution is the width of the tier the
	// rank falls into; the extreme percentiles fall back to the exact min/max.
	readonly p50: number | undefined;
	readonly p90: number | undefined;
	readonly p95: number | undefined;
	readonly p99: number | undefined;
	readonly p999: number | undefined;
	readonly buckets: readonly LatencyBucketReport[];
	// The highest tier that received at least one sample: 最慢那批卡在哪一档.
	readonly slowestBucket: LatencyBucketReport | undefined;
};

export type LatencyHistogramData = {
	readonly boundaries: readonly number[];
	readonly counts: readonly number[];
	readonly count: number;
	readonly sum: number;
	// `undefined` for an empty histogram so the data is JSON-safe.
	readonly min: number | undefined;
	readonly max: number | undefined;
};

const formatMilliseconds = (value: number): string => value >= 1000 ? `${Number((value / 1000).toFixed(1))}s` : `${value}ms`;

export function latencyBucketLabel(index: number, boundaries: readonly number[]): string {
	const firstBoundary = boundaries[0];
	if (index === 0) {
		return `<${formatMilliseconds(firstBoundary ?? 1)}`;
	}

	const upper = boundaries[index];
	const lower = boundaries[index - 1];
	return upper === undefined ? `≥${formatMilliseconds(lower ?? 0)}` : `${formatMilliseconds(lower ?? 0)}–${formatMilliseconds(upper)}`;
}

export class LatencyHistogram {
	static fromData(data: LatencyHistogramData): LatencyHistogram {
		const histogram = new LatencyHistogram(data.boundaries);
		const counts = Array.isArray(data.counts) ? data.counts : [];
		for (let index = 0; index < histogram.counts.length; index += 1) {
			histogram.counts[index] = counts[index] ?? 0;
		}

		histogram.count = data.count ?? 0;
		histogram.sum = data.sum ?? 0;
		histogram.min = typeof data.min === 'number' && Number.isFinite(data.min) ? data.min : Infinity;
		histogram.max = typeof data.max === 'number' && Number.isFinite(data.max) ? data.max : -Infinity;
		return histogram;
	}

	readonly boundaries: readonly number[];
	readonly counts: number[];
	count = 0;
	sum = 0;
	min = Infinity;
	max = -Infinity;

	constructor(boundaries: readonly number[] = DEFAULT_LATENCY_BOUNDARIES) {
		const normalized = [...new Set(boundaries)]
			.filter(boundary => Number.isFinite(boundary) && boundary > 0)
			.toSorted((a, b) => a - b);

		if (normalized.length === 0) {
			throw new TypeError('LatencyHistogram needs at least one positive boundary');
		}

		this.boundaries = normalized;
		this.counts = Array.from({length: normalized.length + 1}, () => 0);
	}

	private bucketRange(index: number): {lower: number; upper: number | undefined} {
		if (index === 0) {
			return {lower: 0, upper: this.boundaries[0] ?? 1};
		}

		const upper = this.boundaries[index];
		return upper === undefined
			? {lower: this.boundaries[index - 1] ?? (this.boundaries.at(-1) ?? 0), upper: undefined}
			: {lower: this.boundaries[index - 1] ?? 0, upper};
	}

	// Bucket index is the number of boundaries `<= value`, so a sample exactly on
	// a boundary starts the tier above it (intervals are `[lower, upper)`).
	bucketIndexFor(value: number): number {
		let low = 0;
		let high = this.boundaries.length;
		while (low < high) {
			const middle = Math.floor((low + high) / 2);
			if ((this.boundaries[middle] ?? 0) <= value) {
				low = middle + 1;
			} else {
				high = middle;
			}
		}

		return low;
	}

	observe(value: number): void {
		if (!Number.isFinite(value) || value < 0) {
			throw new TypeError(`LatencyHistogram cannot observe ${String(value)}`);
		}

		const index = this.bucketIndexFor(value);
		this.counts[index] = (this.counts[index] ?? 0) + 1;
		this.count += 1;
		this.sum += value;
		if (value < this.min) {
			this.min = value;
		}

		if (value > this.max) {
			this.max = value;
		}
	}

	// Add another histogram with the same tier scheme. This is what makes four
	// shard books additive at the aggregate level.
	merge(other: LatencyHistogram): void {
		if (other.boundaries.length !== this.boundaries.length
			|| other.boundaries.some((boundary, index) => boundary !== this.boundaries[index])) {
			throw new RangeError('Cannot merge latency histograms with different boundaries');
		}

		for (let index = 0; index < this.counts.length; index += 1) {
			this.counts[index] = (this.counts[index] ?? 0) + (other.counts[index] ?? 0);
		}

		this.count += other.count;
		this.sum += other.sum;
		if (!(other.count > 0)) {
			return;
		}

		this.min = Math.min(this.min, other.min);
		this.max = Math.max(this.max, other.max);
	}

	// Nearest-rank locate + linear interpolation inside the tier. `p` is 0..100.
	percentile(p: number): number | undefined {
		if (this.count === 0) {
			return undefined;
		}

		const percentile = Math.min(100, Math.max(0, p));
		if (percentile <= 0) {
			return this.min;
		}

		if (percentile >= 100) {
			return this.max;
		}

		const rank = Math.ceil((percentile / 100) * this.count);
		let before = 0;
		for (let index = 0; index < this.counts.length; index += 1) {
			const bucketCount = this.counts[index] ?? 0;
			if (bucketCount === 0) {
				continue;
			}

			if (before + bucketCount >= rank) {
				const fraction = Math.min(1, Math.max(0, (rank - before - 0.5) / bucketCount));
				const range = this.bucketRange(index);
				const estimated = range.upper === undefined
					? range.lower + (fraction * (Math.max(this.max, range.lower) - range.lower))
					: range.lower + (fraction * (range.upper - range.lower));
				// A percentile of observed samples cannot lie outside the exact
				// min/max; this also removes interpolation overshoot inside a
				// coarse tier whose samples cluster near its lower edge.
				return Math.min(this.max, Math.max(this.min, estimated));
			}

			before += bucketCount;
		}

		return this.max;
	}

	bucketReports(): LatencyBucketReport[] {
		return this.counts.map((count, index) => {
			const range = this.bucketRange(index);
			return {
				index,
				label: latencyBucketLabel(index, this.boundaries),
				lowerMs: range.lower,
				upperMs: range.upper,
				count,
				share: this.count === 0 ? 0 : count / this.count,
			};
		});
	}

	report(): LatencyReport {
		const buckets = this.bucketReports();
		const slowestBucket = buckets.findLast(bucket => bucket.count > 0);
		return {
			count: this.count,
			sum: this.sum,
			mean: this.count === 0 ? undefined : this.sum / this.count,
			min: this.count === 0 ? undefined : this.min,
			max: this.count === 0 ? undefined : this.max,
			p50: this.percentile(50),
			p90: this.percentile(90),
			p95: this.percentile(95),
			p99: this.percentile(99),
			p999: this.percentile(99.9),
			buckets,
			slowestBucket,
		};
	}

	toData(): LatencyHistogramData {
		return {
			boundaries: [...this.boundaries],
			counts: [...this.counts],
			count: this.count,
			sum: this.sum,
			min: this.count === 0 ? undefined : this.min,
			max: this.count === 0 ? undefined : this.max,
		};
	}
}
