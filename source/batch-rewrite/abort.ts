export async function abortableDelay(milliseconds: number, signal?: AbortSignal): Promise<void> {
	return new Promise((resolve, reject) => {
		if (signal?.aborted) {
			reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
			return;
		}

		const timer = setTimeout(() => {
			signal?.removeEventListener('abort', onAbort);
			resolve();
		}, milliseconds);

		const onAbort = () => {
			clearTimeout(timer);
			reject(signal?.reason ?? new DOMException('The operation was aborted', 'AbortError'));
		};

		signal?.addEventListener('abort', onAbort, {once: true});
	});
}
