import * as v from 'valibot';

import { DEFAULT_HEADERS, PLC_STREAM_URL, PLC_URL } from '../constants.ts';
import { coerceServiceEndpoint } from '../utils/did.ts';

const PAGE_LIMIT = 1000;
const REQUEST_TIMEOUT_MS = 30_000;
const STREAM_IDLE_TIMEOUT_MS = 30_000;
const MAX_RETRIES = 5;

// the stream goes back about a week, so only page through what it can't serve. leaves a day of margin, as paging
// is slow enough that covering more than necessary could outlast the CI job.
const STREAM_BACKLOG_MS = 6 * 24 * 60 * 60 * 1_000;

const plcServiceSchema = v.object({
	endpoint: v.optional(v.string()),
});

const plcExportEntrySchema = v.object({
	seq: v.number(),
	did: v.string(),
	createdAt: v.pipe(
		v.string(),
		v.transform((value) => Date.parse(value)),
		v.number(),
	),
	operation: v.union([
		v.object({
			type: v.literal('plc_operation'),
			services: v.object({
				atproto_pds: v.optional(plcServiceSchema),
				atproto_labeler: v.optional(plcServiceSchema),
			}),
		}),
		v.object({
			type: v.string(),
		}),
	]),
});

type PlcExportEntry = v.InferOutput<typeof plcExportEntrySchema>;

const parseEntry = (raw: string): PlcExportEntry => {
	return v.parse(plcExportEntrySchema, JSON.parse(raw));
};

export interface PlcDiscoveryResult {
	/** sequence number of the last processed operation, to persist for the next run. */
	cursor: number;
	/** normalized PDS endpoint URLs observed in PLC operations. */
	pdsUrls: Set<string>;
	/** normalized labeler endpoint URL -> DID observed in PLC operations. */
	labelers: Map<string, string>;
}

const sleep = (ms: number): Promise<void> => {
	return new Promise((resolve) => setTimeout(resolve, ms));
};

const parseRetryAfterMs = (header: string | null, attempt: number): number => {
	if (header !== null) {
		const seconds = Number(header);
		if (Number.isFinite(seconds) && seconds > 0) {
			return Math.min(seconds * 1_000, 120_000);
		}

		const dateMs = Date.parse(header);
		if (!Number.isNaN(dateMs)) {
			const delta = dateMs - Date.now();
			if (delta > 0) {
				return Math.min(delta, 120_000);
			}
		}
	}

	return Math.min(30_000 * attempt, 120_000);
};

const fetchPlcPage = async (url: string): Promise<string> => {
	for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
		try {
			// oxlint-disable-next-line no-await-in-loop -- sequential retry loop
			const response = await fetch(url, {
				headers: DEFAULT_HEADERS,
				signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
			});

			if (response.status === 429) {
				void response.body?.cancel();
				const delay = parseRetryAfterMs(response.headers.get('retry-after'), attempt);
				console.log(`  [plc] ratelimited, waiting ${delay} ms (attempt ${attempt}/${MAX_RETRIES})`);
				// oxlint-disable-next-line no-await-in-loop -- retry backoff
				await sleep(delay);
				continue;
			}

			if (response.status >= 500 && attempt < MAX_RETRIES) {
				void response.body?.cancel();
				const delay = Math.min(5_000 * attempt, 30_000);
				console.log(`  [plc] got ${response.status}, retrying in ${delay} ms`);
				// oxlint-disable-next-line no-await-in-loop -- retry backoff
				await sleep(delay);
				continue;
			}

			if (!response.ok) {
				void response.body?.cancel();
				throw new Error(`got ${response.status} from ${url}`);
			}

			// oxlint-disable-next-line no-await-in-loop -- read here so that interrupted bodies are retried too
			return await response.text();
		} catch (err) {
			if (attempt === MAX_RETRIES) {
				throw err;
			}

			const delay = Math.min(5_000 * attempt, 30_000);
			console.log(`  [plc] request error (${String(err)}), retrying in ${delay} ms`);
			// oxlint-disable-next-line no-await-in-loop -- retry backoff
			await sleep(delay);
		}
	}

	throw new Error(`exhausted retries for ${url}`);
};

/**
 * page through the export until reaching operations recent enough to be streamed.
 *
 * @param after sequence number to start after
 * @param onEntry called for each operation in order
 */
const pageOperations = async (after: number, onEntry: (entry: PlcExportEntry) => void): Promise<void> => {
	const until = Date.now() - STREAM_BACKLOG_MS;
	let cursor = after;

	while (true) {
		// oxlint-disable-next-line no-await-in-loop -- cursor pagination is sequential
		const body = await fetchPlcPage(`${PLC_URL}/export?count=${PAGE_LIMIT}&after=${cursor}`);

		const entries = body.split('\n').filter(Boolean).map(parseEntry);
		for (const entry of entries) {
			onEntry(entry);
		}

		const last = entries.at(-1);
		if (last === undefined || entries.length < PAGE_LIMIT || last.createdAt >= until) {
			return;
		}

		cursor = last.seq;
	}
};

type StreamOutcome = 'caught_up' | 'idle' | 'outdated';

/**
 * stream operations until reaching the ones created after this was called.
 *
 * @param after sequence number to start after
 * @param onEntry called for each operation in order
 * @returns why the stream ended
 * @throws when the connection fails or closes early
 */
const streamOperations = (
	after: number,
	onEntry: (entry: PlcExportEntry) => void,
): Promise<StreamOutcome> => {
	const { promise, resolve, reject } = Promise.withResolvers<StreamOutcome>();

	const until = Date.now();
	const ws = new WebSocket(`${PLC_STREAM_URL}?cursor=${after}`, { headers: DEFAULT_HEADERS });
	let settled = false;

	const settle = (finish: () => void): void => {
		if (settled) {
			return;
		}

		settled = true;
		clearTimeout(idleTimer);
		ws.close();
		finish();
	};

	const idleTimer = setTimeout(() => {
		const connected = ws.readyState === WebSocket.OPEN;

		settle(() => {
			if (connected) {
				resolve('idle');
			} else {
				reject(new Error(`connection timed out`));
			}
		});
	}, STREAM_IDLE_TIMEOUT_MS);

	ws.addEventListener('message', (event) => {
		// messages can still arrive while the connection is closing
		if (settled) {
			return;
		}

		idleTimer.refresh();

		try {
			const entry = parseEntry(event.data);
			onEntry(entry);

			if (entry.createdAt >= until) {
				settle(() => resolve('caught_up'));
			}
		} catch (err) {
			settle(() => reject(err));
		}
	});

	ws.addEventListener('close', (event) => {
		settle(() => {
			if (event.reason === 'OutdatedCursor') {
				resolve('outdated');
			} else {
				reject(new Error(`stream closed (${event.code} ${event.reason || '<no reason>'})`));
			}
		});
	});

	return promise;
};

/**
 * replay plc.directory operations from `initialCursor` until caught up, collecting PDS and labeler endpoints.
 *
 * @param initialCursor sequence number of the last processed operation, or `undefined` to start from root
 * @returns updated cursor and discovered PDS and labeler endpoints
 * @throws when requests or connections fail after all retries
 */
export const crawlPlcDirectory = async (initialCursor: number | undefined): Promise<PlcDiscoveryResult> => {
	const pdsUrls = new Set<string>();
	const labelers = new Map<string, string>();

	let cursor = initialCursor ?? 0;

	console.log(`[plc] crawling plc.directory from ${cursor || '<root>'}`);

	const onEntry = ({ seq, did, operation }: PlcExportEntry): void => {
		if (operation.type === 'plc_operation' && 'services' in operation) {
			const pds = coerceServiceEndpoint(operation.services.atproto_pds?.endpoint);
			const labeler = coerceServiceEndpoint(operation.services.atproto_labeler?.endpoint);

			if (pds !== undefined) {
				pdsUrls.add(pds);
			}

			if (labeler !== undefined) {
				labelers.set(labeler, did);
			}
		}

		cursor = seq;
	};

	let failures = 0;
	let outcome: StreamOutcome | undefined;

	while (outcome === undefined || outcome === 'outdated') {
		const before = cursor;

		try {
			// oxlint-disable-next-line no-await-in-loop -- resumes from where the last connection ended
			outcome = await streamOperations(cursor, onEntry);
		} catch (err) {
			failures = cursor > before ? 1 : failures + 1;
			if (failures === MAX_RETRIES) {
				throw err;
			}

			const delay = 5_000 * failures;
			console.log(`  [plc] stream error at ${cursor} (${String(err)}), retrying in ${delay} ms`);
			// oxlint-disable-next-line no-await-in-loop -- retry backoff
			await sleep(delay);
			continue;
		}

		if (outcome === 'outdated') {
			console.log(`  [plc] too far behind to stream, paging instead`);
			// oxlint-disable-next-line no-await-in-loop -- has to catch up before streaming again
			await pageOperations(cursor, onEntry);
		}
	}

	if (outcome === 'idle') {
		// not worth failing over, the next run picks up from the same position
		console.log(`  [plc] no operations for ${STREAM_IDLE_TIMEOUT_MS} ms, stopping early`);
	}

	console.log(`[plc] finished at ${cursor || '<root>'} (${pdsUrls.size} pdses, ${labelers.size} labelers)`);

	return { cursor, pdsUrls, labelers };
};
