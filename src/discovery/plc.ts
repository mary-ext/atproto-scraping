import * as v from 'valibot';

import { DEFAULT_HEADERS, EXCLUSIONS_RE, PLC_URL } from '../constants.ts';
import { coerceServiceEndpoint } from '../utils/did.ts';
import { LineBreakStream } from '../utils/stream.ts';

const PAGE_LIMIT = 1000;
const REQUEST_TIMEOUT_MS = 30_000;
const MAX_RETRIES = 5;

const plcServiceSchema = v.object({
	endpoint: v.optional(v.string()),
});

const plcExportEntrySchema = v.object({
	did: v.string(),
	createdAt: v.string(),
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

export interface PlcDiscoveryResult {
	/** updated cursor timestamp to persist for the next run. */
	cursor: string | undefined;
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

const fetchPlcPage = async (url: string): Promise<Response> => {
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

			return response;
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
 * crawl `plc.directory/export` sequentially from `initialCursor` to discover PDS and labeler endpoints.
 *
 * @param initialCursor last processed `createdAt` ISO timestamp, or `undefined` to start from root
 * @returns updated cursor and discovered PDS and labeler endpoints
 * @throws when PLC export requests fail after all retries
 */
export const crawlPlcDirectory = async (initialCursor: string | undefined): Promise<PlcDiscoveryResult> => {
	const pdsUrls = new Set<string>();
	const labelers = new Map<string, string>();

	let cursor = initialCursor;
	let after = initialCursor;

	console.log(`[plc] crawling plc.directory from ${cursor ?? '<root>'}`);

	do {
		const url = `${PLC_URL}/export?count=${PAGE_LIMIT}` + (after ? `&after=${after}` : '');

		// oxlint-disable-next-line no-await-in-loop -- cursor pagination is sequential
		const response = await fetchPlcPage(url);
		const stream = response.body!.pipeThrough(new TextDecoderStream()).pipeThrough(new LineBreakStream());

		after = undefined;
		let count = 0;

		// oxlint-disable-next-line no-await-in-loop -- draining stream per cursor page
		for await (const raw of stream) {
			if (raw.length === 0) {
				continue;
			}

			const json = v.parse(plcExportEntrySchema, JSON.parse(raw));
			const { did, operation, createdAt } = json;

			if (operation.type === 'plc_operation' && 'services' in operation) {
				const pds = coerceServiceEndpoint(operation.services.atproto_pds?.endpoint);
				const labeler = coerceServiceEndpoint(operation.services.atproto_labeler?.endpoint);

				if (pds && !EXCLUSIONS_RE.test(pds)) {
					pdsUrls.add(pds);
				}

				if (labeler && !EXCLUSIONS_RE.test(labeler)) {
					labelers.set(labeler, did);
				}
			}

			count++;
			after = createdAt;
		}

		if (after !== undefined) {
			cursor = after;
		}

		if (count < PAGE_LIMIT) {
			break;
		}
	} while (after !== undefined);

	console.log(`[plc] finished at ${cursor ?? '<root>'} (${pdsUrls.size} pdses, ${labelers.size} labelers)`);

	return { cursor, pdsUrls, labelers };
};
