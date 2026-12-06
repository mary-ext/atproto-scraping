export interface DomainLimitOptions<T> {
	/** global maximum number of concurrent workers. */
	concurrency: number;
	/** maximum number of concurrent workers sharing the same domain key. */
	perDomainConcurrency: number;
	/** extracts the domain grouping key for an item. */
	getDomain: (item: T) => string;
}

/**
 * execute an async worker over items with both a global concurrency cap and a per-domain cap, avoiding
 * head-of-line blocking when one domain has many queued items.
 *
 * @param items input items to process
 * @param worker async handler invoked for each item
 * @param options concurrency limits and domain key extractor
 * @throws the first error thrown by `worker`
 */
export const mapWithDomainLimit = async <T>(
	items: readonly T[],
	worker: (item: T) => Promise<void>,
	options: DomainLimitOptions<T>,
): Promise<void> => {
	const { concurrency, perDomainConcurrency, getDomain } = options;

	if (items.length === 0) {
		return;
	}

	const queues = new Map<string, T[]>();
	for (const item of items) {
		const domain = getDomain(item);
		let queue = queues.get(domain);
		if (queue === undefined) {
			queue = [];
			queues.set(domain, queue);
		}
		queue.push(item);
	}

	const activeByDomain = new Map<string, number>();
	const readyDomains: string[] = Array.from(queues.keys());
	const inReadyQueue = new Set<string>(readyDomains);

	let globalActive = 0;
	let remaining = items.length;
	let firstError: unknown;
	let failed = false;

	return new Promise<void>((resolve, reject) => {
		const finishIfDone = () => {
			if (failed && globalActive === 0) {
				reject(firstError);
				return;
			}

			if (remaining === 0 && globalActive === 0) {
				resolve();
			}
		};

		const pump = () => {
			if (failed) {
				finishIfDone();
				return;
			}

			while (globalActive < concurrency && readyDomains.length > 0) {
				const domain = readyDomains.shift()!;
				inReadyQueue.delete(domain);

				const queue = queues.get(domain);
				if (queue === undefined || queue.length === 0) {
					continue;
				}

				const domainActive = activeByDomain.get(domain) ?? 0;
				if (domainActive >= perDomainConcurrency) {
					continue;
				}

				const item = queue.shift()!;
				const nextDomainActive = domainActive + 1;
				activeByDomain.set(domain, nextDomainActive);
				globalActive++;

				// re-enqueue domain immediately if it still has items and room under its cap
				if (queue.length > 0 && nextDomainActive < perDomainConcurrency) {
					readyDomains.push(domain);
					inReadyQueue.add(domain);
				}

				void worker(item).then(
					() => {
						globalActive--;
						remaining--;

						const updatedActive = (activeByDomain.get(domain) ?? 1) - 1;
						if (updatedActive === 0) {
							activeByDomain.delete(domain);
						} else {
							activeByDomain.set(domain, updatedActive);
						}

						if (
							!failed &&
							queue.length > 0 &&
							updatedActive < perDomainConcurrency &&
							!inReadyQueue.has(domain)
						) {
							readyDomains.push(domain);
							inReadyQueue.add(domain);
						}

						pump();
						finishIfDone();
					},
					(err: unknown) => {
						globalActive--;
						if (!failed) {
							failed = true;
							firstError = err;
						}
						finishIfDone();
					},
				);
			}

			finishIfDone();
		};

		pump();
	});
};
