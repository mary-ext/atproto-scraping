import * as QueryLabels from '@atcute/atproto/types/label/queryLabels';
import * as DescribeServer from '@atcute/atproto/types/server/describeServer';
import { Client, ok, simpleFetchHandler } from '@atcute/client';
import * as v from 'valibot';

import {
	DEFAULT_HEADERS,
	PER_DOMAIN_CONCURRENCY,
	PROBE_CONCURRENCY,
	REFRESH_SHARD_DAYS,
} from './constants.ts';
import { hostFromUrl } from './io.ts';
import { type LabelerEntry, markFailed, type PDSEntry } from './state.ts';
import { mapWithDomainLimit } from './utils/concurrency.ts';
import { getRegistrableDomain } from './utils/did.ts';
import { InvalidContentTypeError, onlineFetch, unreachableFetch } from './utils/fetch.ts';
import { isInDailyShard } from './utils/shard.ts';

const healthResponseSchema = v.object({
	version: v.pipe(v.string(), v.maxLength(130)),
});

const normalizeUserDomains = (domains: readonly string[] | undefined): string[] | undefined => {
	if (domains === undefined || domains.length === 0) {
		return undefined;
	}

	// oxlint-disable-next-line unicorn/no-array-sort -- sorting newly created array
	return Array.from(new Set(domains)).sort();
};

const probeVersion = async (
	host: string,
	entry: PDSEntry | LabelerEntry,
	now: number,
	fetchImpl: typeof globalThis.fetch,
): Promise<string | null | undefined> => {
	const prev = entry.version;

	// skip confirmed-unsupported servers except on their rolling weekly shard
	if (prev === null && !isInDailyShard(host, now, REFRESH_SHARD_DAYS)) {
		return null;
	}

	try {
		const response = await fetchImpl(new URL('/xrpc/_health', entry.url), {
			headers: DEFAULT_HEADERS,
		});

		if (response.ok) {
			const data: unknown = await response.json();
			const parsed = v.safeParse(healthResponseSchema, data);
			if (!parsed.success) {
				return null;
			}

			const { version } = parsed.output;
			return /^[0-9a-f]{40}$/.test(version) ? `git-${version.slice(0, 7)}` : version;
		}

		void response.body?.cancel();

		// treat explicit unsupported HTTP statuses as "no _health", not transient 5xx/429
		if (response.status === 404 || response.status === 405 || response.status === 501) {
			return null;
		}

		return prev;
	} catch (err) {
		// non-JSON 200 response means _health isn't standard; network/timeout errors are transient
		if (err instanceof InvalidContentTypeError) {
			return null;
		}

		return prev;
	}
};

interface ProbeOptions<T> {
	/** what's being probed, for logging. */
	label: string;
	/** tracked entries keyed by host (not mutated). */
	tracked: ReadonlyMap<string, T>;
	/** entries seen on relays. tracked ones are ignored, the rest are only kept if they're online. */
	candidates: readonly T[];
	/** current unix timestamp in milliseconds. */
	now: number;
	/** returns the fields to update on an online entry, and throws if it isn't online. */
	check: (host: string, client: Client) => Promise<Partial<T>>;
}

const probe = async <T extends PDSEntry | LabelerEntry>(
	options: ProbeOptions<T>,
): Promise<Map<string, T>> => {
	const { label, tracked, candidates, now, check } = options;

	const untracked = new Map(
		candidates
			.map((entry): [string, T] => [hostFromUrl(entry.url), entry])
			.filter(([host]) => !tracked.has(host)),
	);

	console.log(`[probe] checking ${tracked.size} tracked ${label} + ${untracked.size} relay candidates`);

	const result = new Map(tracked);

	let passCount = 0;
	let failCount = 0;
	let removedCount = 0;
	let addedCount = 0;

	await mapWithDomainLimit(
		[...tracked, ...untracked],
		async ([host, entry]) => {
			const fetchImpl = entry.status === 'unreachable' ? unreachableFetch : onlineFetch;
			const client = new Client({
				handler: simpleFetchHandler({ service: entry.url, fetch: fetchImpl }),
			});

			let fields: Partial<T>;
			try {
				fields = await check(host, client);
			} catch {
				if (untracked.has(host)) {
					return;
				}

				failCount++;

				const next = markFailed(entry, now);
				if (next === undefined) {
					removedCount++;
					result.delete(host);
					console.log(`  [${label}] ${host}: removed`);
				} else {
					result.set(host, next);
				}

				return;
			}

			const version = await probeVersion(host, entry, now, fetchImpl);
			result.set(host, { ...entry, ...fields, status: 'online', version, errorAt: null });

			if (untracked.has(host)) {
				addedCount++;
				console.log(`  [${label}] ${host}: discovered online via relay`);
			} else {
				passCount++;
			}
		},
		{
			concurrency: PROBE_CONCURRENCY,
			perDomainConcurrency: PER_DOMAIN_CONCURRENCY,
			getDomain: ([host]) => getRegistrableDomain(host),
		},
	);

	console.log(
		`[probe] ${label} finished (${passCount} pass, ${failCount} fail, ${removedCount} removed, ${addedCount} recovered/new via relays)`,
	);

	return result;
};

/**
 * probe PDS instances for online status, `describeServer` metadata, and `_health` version.
 *
 * @param pdses tracked PDS entries keyed by host (not mutated)
 * @param relayCandidates normalized PDS URLs seen on relays, added if online
 * @param now current unix timestamp in milliseconds
 * @returns PDS entries to keep keyed by host
 */
export const probePdses = (
	pdses: ReadonlyMap<string, PDSEntry>,
	relayCandidates: ReadonlySet<string>,
	now: number,
): Promise<Map<string, PDSEntry>> => {
	return probe<PDSEntry>({
		label: 'pdses',
		tracked: pdses,
		candidates: Array.from(relayCandidates, (url) => ({
			url,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		})),
		now,
		check: async (host, client) => {
			const meta = await ok(client.call(DescribeServer.mainSchema, { headers: DEFAULT_HEADERS }));
			if (meta.did !== `did:web:${host}`) {
				throw new Error(`did mismatch`);
			}

			return {
				inviteCodeRequired: meta.inviteCodeRequired,
				availableUserDomains: normalizeUserDomains(meta.availableUserDomains),
			};
		},
	});
};

/**
 * probe labeler instances for `queryLabels` reachability and `_health` version.
 *
 * @param labelers tracked labeler entries keyed by host (not mutated)
 * @param relayCandidates normalized labeler URL -> DID seen on relays, added if online
 * @param now current unix timestamp in milliseconds
 * @returns labeler entries to keep keyed by host
 */
export const probeLabelers = (
	labelers: ReadonlyMap<string, LabelerEntry>,
	relayCandidates: ReadonlyMap<string, string>,
	now: number,
): Promise<Map<string, LabelerEntry>> => {
	return probe<LabelerEntry>({
		label: 'labelers',
		tracked: labelers,
		candidates: Array.from(relayCandidates, ([url, did]) => ({
			url,
			did,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		})),
		now,
		check: async (_host, client) => {
			await ok(
				client.call(QueryLabels.mainSchema, {
					headers: DEFAULT_HEADERS,
					params: { uriPatterns: ['*'], limit: 1 },
				}),
			);

			return {};
		},
	});
};
