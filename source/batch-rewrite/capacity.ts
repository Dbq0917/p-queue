export type CapacityPlan = {
	readonly taskCount: number;
	readonly concurrency: number;
	readonly workMs: number;
	readonly waves: number;
	readonly floorMs: number;
	readonly feasibleWithinMs?: boolean;
	readonly requiredWorkMsForDeadline?: number;
};

export function capacityFloorMs(taskCount: number, workMs: number, concurrency: number): number {
	if (!Number.isInteger(taskCount) || taskCount <= 0) {
		throw new TypeError(`Expected \`taskCount\` to be a positive integer, got ${String(taskCount)}`);
	}

	if (!Number.isFinite(workMs) || workMs < 0) {
		throw new TypeError(`Expected \`workMs\` to be a non-negative finite number, got ${String(workMs)}`);
	}

	if (!Number.isInteger(concurrency) || concurrency < 1) {
		throw new TypeError(`Expected \`concurrency\` to be a positive integer, got ${String(concurrency)}`);
	}

	return Math.ceil(taskCount / concurrency) * workMs;
}

export function planBatchCapacity(options: {
	taskCount: number;
	concurrency: number;
	workMs: number;
	deadlineMs?: number;
}): CapacityPlan {
	const {taskCount, concurrency, workMs, deadlineMs} = options;
	const waves = Math.ceil(taskCount / concurrency);
	const floorMs = capacityFloorMs(taskCount, workMs, concurrency);

	if (deadlineMs === undefined) {
		return {
			taskCount, concurrency, workMs, waves, floorMs,
		};
	}

	if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
		throw new TypeError(`Expected \`deadlineMs\` to be a positive finite number, got ${String(deadlineMs)}`);
	}

	return {
		taskCount,
		concurrency,
		workMs,
		waves,
		floorMs,
		feasibleWithinMs: floorMs <= deadlineMs,
		requiredWorkMsForDeadline: (deadlineMs * concurrency) / taskCount,
	};
}
