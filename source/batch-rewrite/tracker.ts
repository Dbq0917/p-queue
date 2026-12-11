export type WriteLease = {
	release: () => void;
};

export class WriteInFlightTracker {
	#active = 0;
	#peak = 0;
	#started = 0;
	readonly #idleWaiters = new Set<() => void>();

	get active(): number {
		return this.#active;
	}

	get peak(): number {
		return this.#peak;
	}

	get started(): number {
		return this.#started;
	}

	acquire(): WriteLease {
		this.#active += 1;
		this.#started += 1;
		this.#peak = Math.max(this.#peak, this.#active);

		let isReleased = false;
		return {
			release: () => {
				if (isReleased) {
					return;
				}

				isReleased = true;
				this.#active -= 1;

				if (this.#active === 0 && this.#idleWaiters.size > 0) {
					const waiters = [...this.#idleWaiters];
					this.#idleWaiters.clear();
					queueMicrotask(() => {
						for (const resolve of waiters) {
							resolve();
						}
					});
				}
			},
		};
	}

	async whenIdle(): Promise<void> {
		if (this.#active === 0) {
			return;
		}

		return new Promise(resolve => {
			this.#idleWaiters.add(resolve);
		});
	}
}
