import { getLabelerEndpoint, isAtprotoWebDid, isPlcDid } from '@atcute/identity';
import {
	AtprotoWebDidDocumentResolver,
	DocumentNotFoundError,
	PlcDidDocumentResolver,
} from '@atcute/identity-resolver';
import pmap from 'p-map';
import * as v from 'valibot';

import {
	BSKY_RELAYS,
	DEFAULT_HEADERS,
	EXCLUSIONS_RE,
	EXTRA_RELAYS,
	ONLINE_TIMEOUT_MS,
	PLC_MIRROR_URL,
	PLC_URL,
	REFRESH_SHARD_DAYS,
} from '../constants.ts';
import { hostFromUrl } from '../io.ts';
import type { RelayHostStatus } from '../state.ts';
import { coerceServiceEndpoint } from '../utils/did.ts';
import { onlineFetch } from '../utils/fetch.ts';
import { isInDailyShard } from '../utils/shard.ts';

const LABELER_COLLECTION = 'app.bsky.labeler.service';
const RELAY_TIMEOUT_MS = 15_000;
const MAX_LIST_HOSTS_PAGES = 50;
const MAX_COLLECTION_PAGES = 20;

const RELAY_STATUS_RANK: Record<RelayHostStatus, number> = {
	active: 5,
	idle: 4,
	throttled: 3,
	offline: 2,
	banned: 1,
};

const listHostsResponseSchema = v.object({
	cursor: v.optional(v.string()),
	hosts: v.array(
		v.object({
			hostname: v.string(),
			status: v.optional(v.nullable(v.string())),
		}),
	),
});

const listReposByCollectionResponseSchema = v.object({
	cursor: v.optional(v.string()),
	repos: v.array(
		v.object({
			did: v.string(),
		}),
	),
});

type RelayHostItem = v.InferOutput<typeof listHostsResponseSchema>['hosts'][number];

const isRelayHostStatus = (value: string | null | undefined): value is RelayHostStatus => {
	switch (value) {
		case 'active':
		case 'idle':
		case 'offline':
		case 'banned':
		case 'throttled': {
			return true;
		}
		default: {
			return false;
		}
	}
};

const pickBetterRelayStatus = (
	current: RelayHostStatus | undefined,
	next: RelayHostStatus,
): RelayHostStatus => {
	if (current === undefined) {
		return next;
	}

	return RELAY_STATUS_RANK[next] > RELAY_STATUS_RANK[current] ? next : current;
};

const createTrustedFetch = (timeoutMs: number): typeof globalThis.fetch => {
	return (input, init) => {
		const headers = new Headers(DEFAULT_HEADERS);
		if (init?.headers !== undefined) {
			for (const [key, value] of new Headers(init.headers)) {
				headers.set(key, value);
			}
		}

		const timeout = AbortSignal.timeout(timeoutMs);
		const signal = init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout;

		return fetch(input, { ...init, headers, signal });
	};
};

const relayFetch = createTrustedFetch(RELAY_TIMEOUT_MS);
const plcFetch = createTrustedFetch(ONLINE_TIMEOUT_MS);

const fetchRelayHosts = async (relayUrl: string): Promise<RelayHostItem[]> => {
	const hosts: RelayHostItem[] = [];
	let cursor: string | undefined;

	for (let page = 0; page < MAX_LIST_HOSTS_PAGES; page++) {
		const url = new URL('/xrpc/com.atproto.sync.listHosts', relayUrl);
		url.searchParams.set('limit', '1000');
		if (cursor !== undefined) {
			url.searchParams.set('cursor', cursor);
		}

		// oxlint-disable-next-line no-await-in-loop -- cursor pagination is sequential
		const response = await relayFetch(url);
		if (!response.ok) {
			void response.body?.cancel();
			throw new Error(`HTTP ${response.status}`);
		}

		// oxlint-disable-next-line no-await-in-loop -- draining page body
		const data = v.parse(listHostsResponseSchema, await response.json());
		hosts.push(...data.hosts);

		if (!data.cursor || data.hosts.length === 0) {
			break;
		}

		cursor = data.cursor;
	}

	return hosts;
};

const fetchLabelerCollectionDids = async (): Promise<string[]> => {
	for (const relayUrl of BSKY_RELAYS) {
		try {
			const dids: string[] = [];
			let cursor: string | undefined;

			for (let page = 0; page < MAX_COLLECTION_PAGES; page++) {
				const url = new URL('/xrpc/com.atproto.sync.listReposByCollection', relayUrl);
				url.searchParams.set('collection', LABELER_COLLECTION);
				url.searchParams.set('limit', '2000');
				if (cursor !== undefined) {
					url.searchParams.set('cursor', cursor);
				}

				// oxlint-disable-next-line no-await-in-loop -- cursor pagination is sequential
				const response = await relayFetch(url);
				if (!response.ok) {
					void response.body?.cancel();
					throw new Error(`HTTP ${response.status}`);
				}

				// oxlint-disable-next-line no-await-in-loop -- draining page body
				const data = v.parse(listReposByCollectionResponseSchema, await response.json());
				for (const repo of data.repos) {
					dids.push(repo.did);
				}

				if (!data.cursor || data.repos.length === 0) {
					break;
				}

				cursor = data.cursor;
			}

			return dids;
		} catch (err) {
			console.log(`  [relays] listReposByCollection failed on ${relayUrl}: ${String(err)}`);
		}
	}

	return [];
};

export interface RelayDiscoveryResult {
	/** whether at least one Bluesky relay responded cleanly to `listHosts`. */
	bskyRelaysOk: boolean;
	/** host -> best relay status reported by Bluesky's relays. */
	bskyRelayStatuses: Map<string, RelayHostStatus>;
	/** normalized active/idle PDS URLs seen across all queried relays. */
	candidatePdsUrls: Set<string>;
	/** normalized labeler URL -> DID discovered via `listReposByCollection`. */
	candidateLabelers: Map<string, string>;
}

/**
 * enumerate PDS hosts via `com.atproto.sync.listHosts` across public relays and discover labeler endpoints
 * via `com.atproto.sync.listReposByCollection`.
 *
 * @param knownLabelerDids set of labeler DIDs already tracked locally
 * @param now current unix timestamp in milliseconds for rolling backfill sharding
 * @returns relay host statuses and candidate PDS/labeler endpoints
 */
export const crawlRelays = async (
	knownLabelerDids: ReadonlySet<string>,
	now: number,
): Promise<RelayDiscoveryResult> => {
	console.log(`[relays] querying public relays`);

	const bskyRelayStatuses = new Map<string, RelayHostStatus>();
	const candidatePdsUrls = new Set<string>();
	const candidateLabelers = new Map<string, string>();
	let bskyRelaysOk = false;

	const [bskyResults, extraResults, labelerDids] = await Promise.all([
		Promise.allSettled(BSKY_RELAYS.map((url) => fetchRelayHosts(url))),
		Promise.allSettled(EXTRA_RELAYS.map((url) => fetchRelayHosts(url))),
		fetchLabelerCollectionDids(),
	]);

	for (let i = 0; i < bskyResults.length; i++) {
		const result = bskyResults[i];
		const relayUrl = BSKY_RELAYS[i];

		if (result.status === 'rejected') {
			console.log(`  [relays] ${relayUrl} failed: ${String(result.reason)}`);
			continue;
		}

		bskyRelaysOk = true;
		console.log(`  [relays] ${relayUrl}: ${result.value.length} hosts`);

		for (const entry of result.value) {
			const normalizedUrl = coerceServiceEndpoint(`https://${entry.hostname}`);
			if (normalizedUrl === undefined || EXCLUSIONS_RE.test(normalizedUrl)) {
				continue;
			}

			const host = hostFromUrl(normalizedUrl);
			if (isRelayHostStatus(entry.status)) {
				bskyRelayStatuses.set(host, pickBetterRelayStatus(bskyRelayStatuses.get(host), entry.status));

				if (entry.status === 'active' || entry.status === 'idle') {
					candidatePdsUrls.add(normalizedUrl);
				}
			}
		}
	}

	for (let i = 0; i < extraResults.length; i++) {
		const result = extraResults[i];
		const relayUrl = EXTRA_RELAYS[i];

		if (result.status === 'rejected') {
			console.log(`  [relays] ${relayUrl} failed: ${String(result.reason)}`);
			continue;
		}

		console.log(`  [relays] ${relayUrl}: ${result.value.length} hosts`);

		for (const entry of result.value) {
			if (entry.status !== 'active' && entry.status !== 'idle') {
				continue;
			}

			const normalizedUrl = coerceServiceEndpoint(`https://${entry.hostname}`);
			if (normalizedUrl === undefined || EXCLUSIONS_RE.test(normalizedUrl)) {
				continue;
			}

			candidatePdsUrls.add(normalizedUrl);
		}
	}

	// resolve unknown labeler DIDs discovered via listReposByCollection:
	// - always resolve did:web (only a handful)
	// - shard did:plc across REFRESH_SHARD_DAYS via plc.microcosm.network so we don't repeat ~400 lookups daily
	const didsToResolve = labelerDids.filter((did) => {
		if (knownLabelerDids.has(did)) {
			return false;
		}

		if (isAtprotoWebDid(did)) {
			return true;
		}

		if (isPlcDid(did)) {
			return isInDailyShard(did, now, REFRESH_SHARD_DAYS);
		}

		return false;
	});

	if (didsToResolve.length > 0) {
		console.log(`  [relays] resolving ${didsToResolve.length}/${labelerDids.length} untracked labeler DIDs`);

		const webResolver = new AtprotoWebDidDocumentResolver({ fetch: onlineFetch });
		const mirrorPlcResolver = new PlcDidDocumentResolver({
			apiUrl: PLC_MIRROR_URL,
			fetch: plcFetch,
		});
		const primaryPlcResolver = new PlcDidDocumentResolver({
			apiUrl: PLC_URL,
			fetch: plcFetch,
		});

		await pmap(
			didsToResolve,
			async (did) => {
				try {
					let doc;

					if (isAtprotoWebDid(did)) {
						doc = await webResolver.resolve(did);
					} else if (isPlcDid(did)) {
						try {
							doc = await mirrorPlcResolver.resolve(did);
						} catch (err) {
							if (err instanceof DocumentNotFoundError) {
								return;
							}
							doc = await primaryPlcResolver.resolve(did);
						}
					} else {
						return;
					}

					const endpoint = coerceServiceEndpoint(getLabelerEndpoint(doc));
					if (endpoint !== undefined && !EXCLUSIONS_RE.test(endpoint)) {
						candidateLabelers.set(endpoint, did);
					}
				} catch {
					// ignore unresolvable DIDs; PLC / did:web crawlers still catch active ones
				}
			},
			{ concurrency: 8 },
		);
	}

	console.log(
		`[relays] finished (${candidatePdsUrls.size} active/idle pds candidates, ${candidateLabelers.size} labeler candidates)`,
	);

	return {
		bskyRelaysOk,
		bskyRelayStatuses,
		candidatePdsUrls,
		candidateLabelers,
	};
};
