import { hash } from 'node:crypto';

import { getLabelerEndpoint, getPdsEndpoint } from '@atcute/identity';
import { AtprotoWebDidDocumentResolver } from '@atcute/identity-resolver';
import { differenceInDays } from 'date-fns/differenceInDays';

import {
	EXCLUSIONS_RE,
	IDENTITY_CONCURRENCY,
	MAX_FAILURE_DAYS,
	PER_DOMAIN_CONCURRENCY,
	REFRESH_SHARD_DAYS,
} from '../constants.ts';
import type { IdentityEntry } from '../state.ts';
import { mapWithDomainLimit } from '../utils/concurrency.ts';
import { coerceServiceEndpoint, getRegistrableDomain } from '../utils/did.ts';
import { onlineFetch, unreachableFetch } from '../utils/fetch.ts';
import { isInDailyShard } from '../utils/shard.ts';

export interface IdentityCrawlOptions {
	/** current identity entries keyed by host (not mutated). */
	identities: ReadonlyMap<string, IdentityEntry>;
	/** hosts that must be resolved in this run (newly discovered or emitted an identity event). */
	forceRefreshHosts: ReadonlySet<string>;
	/** current unix timestamp in milliseconds. */
	now: number;
}

export interface IdentityCrawlResult {
	/** updated identity entries for hosts that were checked and kept. */
	updated: Map<string, IdentityEntry>;
	/** hosts whose identities exceeded `MAX_FAILURE_DAYS` and should be removed. */
	removed: Set<string>;
	/** normalized PDS URLs discovered from changed DID documents. */
	pdsUrls: Set<string>;
	/** normalized labeler URL -> DID discovered from changed DID documents. */
	labelers: Map<string, string>;
}

/**
 * resolve `did:web` identities selectively: new, identity-updated, and unhealthy entries are checked
 * immediately while healthy entries are re-verified on a rolling weekly shard.
 *
 * @param options current identity map, force-refresh host set, and timestamp
 * @returns updated/removed identities and any newly observed PDS or labeler endpoints
 */
export const crawlIdentities = async (options: IdentityCrawlOptions): Promise<IdentityCrawlResult> => {
	const { identities, forceRefreshHosts, now } = options;

	const toCheck: [string, IdentityEntry][] = [];

	for (const [host, entry] of identities) {
		const shouldCheck =
			forceRefreshHosts.has(host) ||
			entry.status !== 'online' ||
			entry.errorAt !== null ||
			isInDailyShard(entry.did, now, REFRESH_SHARD_DAYS);

		if (shouldCheck) {
			toCheck.push([host, entry]);
		}
	}

	console.log(`[identities] checking ${toCheck.length}/${identities.size} did:web identities`);

	const onlineResolver = new AtprotoWebDidDocumentResolver({ fetch: onlineFetch });
	const unreachableResolver = new AtprotoWebDidDocumentResolver({ fetch: unreachableFetch });

	const updated = new Map<string, IdentityEntry>();
	const removed = new Set<string>();
	const pdsUrls = new Set<string>();
	const labelers = new Map<string, string>();

	await mapWithDomainLimit(
		toCheck,
		async ([host, original]) => {
			const entry = structuredClone(original);
			const did = entry.did;
			const resolver = entry.status === 'unreachable' ? unreachableResolver : onlineResolver;

			try {
				const doc = await resolver.resolve(did);

				if (doc.id !== did) {
					throw new Error(`did mismatch (got ${doc.id})`);
				}

				const text = JSON.stringify(doc);
				const sha256sum = hash('sha256', text, 'base64url');

				if (entry.hash !== sha256sum) {
					const pds = coerceServiceEndpoint(getPdsEndpoint(doc));
					const labeler = coerceServiceEndpoint(getLabelerEndpoint(doc));

					console.log(`  [identities] ${did}: pass (updated)`);

					if (pds !== undefined && !EXCLUSIONS_RE.test(pds)) {
						pdsUrls.add(pds);
					}

					if (labeler !== undefined && !EXCLUSIONS_RE.test(labeler)) {
						labelers.set(labeler, did);
					}

					entry.hash = sha256sum;
					entry.pds = pds ?? null;
					entry.labeler = labeler ?? null;
				}

				entry.errorAt = null;
				if (entry.status !== 'online') {
					entry.status = 'online';
				}

				updated.set(host, entry);
			} catch (err) {
				if (entry.errorAt === null) {
					entry.errorAt = now;
					if (entry.status === 'online') {
						entry.status = 'offline';
					}
				} else if (differenceInDays(now, entry.errorAt) > MAX_FAILURE_DAYS) {
					removed.add(host);
					console.log(`  [identities] ${did}: removed (${String(err)})`);
					return;
				}

				updated.set(host, entry);
				console.log(`  [identities] ${did}: fail (${String(err)})`);
			}
		},
		{
			concurrency: IDENTITY_CONCURRENCY,
			perDomainConcurrency: PER_DOMAIN_CONCURRENCY,
			getDomain: ([host]) => getRegistrableDomain(host),
		},
	);

	console.log(
		`[identities] finished (${updated.size} updated, ${removed.size} removed, ${pdsUrls.size} pdses, ${labelers.size} labelers)`,
	);

	return { updated, removed, pdsUrls, labelers };
};
