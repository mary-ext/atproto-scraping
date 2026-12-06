import * as QueryLabels from '@atcute/atproto/types/label/queryLabels';
import * as DescribeServer from '@atcute/atproto/types/server/describeServer';
import { Client, ok, simpleFetchHandler } from '@atcute/client';
import { differenceInDays } from 'date-fns/differenceInDays';
import * as v from 'valibot';

import {
	DEFAULT_HEADERS,
	MAX_FAILURE_DAYS,
	PER_DOMAIN_CONCURRENCY,
	PROBE_CONCURRENCY,
	REFRESH_SHARD_DAYS,
} from './constants.ts';
import { hostFromUrl } from './io.ts';
import type { LabelerEntry, PDSEntry } from './state.ts';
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
	serviceUrl: string,
	host: string,
	prev: string | null | undefined,
	now: number,
	fetchImpl: typeof globalThis.fetch,
): Promise<string | null | undefined> => {
	// skip confirmed-unsupported servers except on their rolling weekly shard
	if (prev === null && !isInDailyShard(host, now, REFRESH_SHARD_DAYS)) {
		return null;
	}

	try {
		const response = await fetchImpl(new URL('/xrpc/_health', serviceUrl), {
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

export interface PdsProbeOptions {
	/** tracked PDS entries keyed by host (not mutated). */
	pdses: ReadonlyMap<string, PDSEntry>;
	/** normalized relay-only candidate PDS URLs not present in `pdses`. */
	relayCandidates: ReadonlySet<string>;
	/** current unix timestamp in milliseconds. */
	now: number;
}

export interface PdsProbeResult {
	/** updated or newly verified PDS entries keyed by host. */
	updated: Map<string, PDSEntry>;
	/** tracked PDS hosts that exceeded `MAX_FAILURE_DAYS` and should be removed. */
	removed: Set<string>;
}

/**
 * probe all tracked PDS instances and relay-discovered candidates for online status, `describeServer`
 * metadata, and `_health` version.
 *
 * @param options tracked PDS map, relay-only candidate URLs, and current timestamp
 * @returns updated/newly-verified PDS entries and expired hosts to remove
 */
export const probePdses = async (options: PdsProbeOptions): Promise<PdsProbeResult> => {
	const { pdses, relayCandidates, now } = options;

	type PdsTask =
		| { kind: 'tracked'; host: string; entry: PDSEntry }
		| { kind: 'candidate'; host: string; url: string };

	const tasks: PdsTask[] = [];

	for (const [host, entry] of pdses) {
		tasks.push({ kind: 'tracked', host, entry });
	}

	for (const url of relayCandidates) {
		const host = hostFromUrl(url);
		if (!pdses.has(host)) {
			tasks.push({ kind: 'candidate', host, url });
		}
	}

	console.log(`[probe] checking ${pdses.size} tracked pdses + ${tasks.length - pdses.size} relay candidates`);

	const updated = new Map<string, PDSEntry>();
	const removed = new Set<string>();

	let passCount = 0;
	let failCount = 0;
	let candidateAdded = 0;

	await mapWithDomainLimit(
		tasks,
		async (task) => {
			const url = task.kind === 'tracked' ? task.entry.url : task.url;
			const useShortTimeout = task.kind === 'candidate' || task.entry.status === 'unreachable';
			const fetchImpl = useShortTimeout ? unreachableFetch : onlineFetch;

			const client = new Client({
				handler: simpleFetchHandler({ service: url, fetch: fetchImpl }),
			});

			const meta = await ok(
				client.call(DescribeServer.mainSchema, {
					headers: DEFAULT_HEADERS,
				}),
			)
				.then((data) => {
					if (data.did !== `did:web:${task.host}`) {
						throw new Error(`did mismatch`);
					}
					return data;
				})
				.catch(() => null);

			if (meta === null) {
				if (task.kind === 'candidate') {
					return;
				}

				failCount++;
				const entry = structuredClone(task.entry);

				if (entry.errorAt === null) {
					entry.errorAt = now;
					if (entry.status === 'online') {
						entry.status = 'offline';
					}
				} else if (differenceInDays(now, entry.errorAt) > MAX_FAILURE_DAYS) {
					removed.add(task.host);
					console.log(`  [pds] ${task.host}: removed`);
					return;
				}

				updated.set(task.host, entry);
				return;
			}

			const prevVersion = task.kind === 'tracked' ? task.entry.version : undefined;
			const version = await probeVersion(url, task.host, prevVersion, now, fetchImpl);
			const availableUserDomains = normalizeUserDomains(meta.availableUserDomains);

			if (task.kind === 'candidate') {
				candidateAdded++;
				const entry: PDSEntry = {
					url,
					status: 'online',
					...(version !== undefined ? { version } : {}),
					...(meta.inviteCodeRequired !== undefined ? { inviteCodeRequired: meta.inviteCodeRequired } : {}),
					...(availableUserDomains !== undefined ? { availableUserDomains } : {}),
					firstSeenAt: now,
					errorAt: null,
				};

				updated.set(task.host, entry);
				console.log(`  [pds] ${task.host}: discovered online via relay`);
				return;
			}

			passCount++;
			const entry = structuredClone(task.entry);
			entry.status = 'online';

			if (version !== undefined) {
				entry.version = version;
			} else {
				delete entry.version;
			}

			if (meta.inviteCodeRequired !== undefined) {
				entry.inviteCodeRequired = meta.inviteCodeRequired;
			} else {
				delete entry.inviteCodeRequired;
			}

			if (availableUserDomains !== undefined) {
				entry.availableUserDomains = availableUserDomains;
			} else {
				delete entry.availableUserDomains;
			}

			entry.errorAt = null;
			updated.set(task.host, entry);
		},
		{
			concurrency: PROBE_CONCURRENCY,
			perDomainConcurrency: PER_DOMAIN_CONCURRENCY,
			getDomain: (task) => getRegistrableDomain(task.host),
		},
	);

	console.log(
		`[probe] pdses finished (${passCount} pass, ${failCount} fail, ${removed.size} removed, ${candidateAdded} recovered/new via relays)`,
	);

	return { updated, removed };
};

export interface LabelerProbeOptions {
	/** tracked labeler entries keyed by host (not mutated). */
	labelers: ReadonlyMap<string, LabelerEntry>;
	/** normalized relay-only candidate labeler URL -> DID not present in `labelers`. */
	relayCandidates: ReadonlyMap<string, string>;
	/** current unix timestamp in milliseconds. */
	now: number;
}

export interface LabelerProbeResult {
	/** updated or newly verified labeler entries keyed by host. */
	updated: Map<string, LabelerEntry>;
	/** tracked labeler hosts that exceeded `MAX_FAILURE_DAYS` and should be removed. */
	removed: Set<string>;
}

/**
 * probe all tracked labeler instances and relay-discovered candidates for `queryLabels` reachability and
 * `_health` version.
 *
 * @param options tracked labeler map, relay-only candidate map, and current timestamp
 * @returns updated/newly-verified labeler entries and expired hosts to remove
 */
export const probeLabelers = async (options: LabelerProbeOptions): Promise<LabelerProbeResult> => {
	const { labelers, relayCandidates, now } = options;

	type LabelerTask =
		| { kind: 'tracked'; host: string; entry: LabelerEntry }
		| { kind: 'candidate'; host: string; url: string; did: string };

	const tasks: LabelerTask[] = [];

	for (const [host, entry] of labelers) {
		tasks.push({ kind: 'tracked', host, entry });
	}

	for (const [url, did] of relayCandidates) {
		const host = hostFromUrl(url);
		if (!labelers.has(host)) {
			tasks.push({ kind: 'candidate', host, url, did });
		}
	}

	console.log(
		`[probe] checking ${labelers.size} tracked labelers + ${tasks.length - labelers.size} relay candidates`,
	);

	const updated = new Map<string, LabelerEntry>();
	const removed = new Set<string>();

	let passCount = 0;
	let failCount = 0;
	let candidateAdded = 0;

	await mapWithDomainLimit(
		tasks,
		async (task) => {
			const url = task.kind === 'tracked' ? task.entry.url : task.url;
			const useShortTimeout = task.kind === 'candidate' || task.entry.status === 'unreachable';
			const fetchImpl = useShortTimeout ? unreachableFetch : onlineFetch;

			const client = new Client({
				handler: simpleFetchHandler({ service: url, fetch: fetchImpl }),
			});

			const passed = await ok(
				client.call(QueryLabels.mainSchema, {
					headers: DEFAULT_HEADERS,
					params: { uriPatterns: ['*'], limit: 1 },
				}),
			)
				.then(() => true)
				.catch(() => false);

			if (!passed) {
				if (task.kind === 'candidate') {
					return;
				}

				failCount++;
				const entry = structuredClone(task.entry);

				if (entry.errorAt === null) {
					entry.errorAt = now;
					if (entry.status === 'online') {
						entry.status = 'offline';
					}
				} else if (differenceInDays(now, entry.errorAt) > MAX_FAILURE_DAYS) {
					removed.add(task.host);
					console.log(`  [labeler] ${task.host}: removed`);
					return;
				}

				updated.set(task.host, entry);
				return;
			}

			const prevVersion = task.kind === 'tracked' ? task.entry.version : undefined;
			const version = await probeVersion(url, task.host, prevVersion, now, fetchImpl);

			if (task.kind === 'candidate') {
				candidateAdded++;
				const entry: LabelerEntry = {
					url,
					did: task.did,
					status: 'online',
					...(version !== undefined ? { version } : {}),
					firstSeenAt: now,
					errorAt: null,
				};

				updated.set(task.host, entry);
				console.log(`  [labeler] ${task.host}: discovered online via relay`);
				return;
			}

			passCount++;
			const entry = structuredClone(task.entry);
			entry.status = 'online';

			if (version !== undefined) {
				entry.version = version;
			} else {
				delete entry.version;
			}

			entry.errorAt = null;

			updated.set(task.host, entry);
		},
		{
			concurrency: PROBE_CONCURRENCY,
			perDomainConcurrency: PER_DOMAIN_CONCURRENCY,
			getDomain: (task) => getRegistrableDomain(task.host),
		},
	);

	console.log(
		`[probe] labelers finished (${passCount} pass, ${failCount} fail, ${removed.size} removed, ${candidateAdded} recovered/new via relays)`,
	);

	return { updated, removed };
};
