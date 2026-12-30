import { getLabelerEndpoint, getPdsEndpoint } from '@atcute/identity';
import { AtprotoWebDidDocumentResolver } from '@atcute/identity-resolver';

import { IDENTITY_CONCURRENCY, PER_DOMAIN_CONCURRENCY, REFRESH_SHARD_DAYS } from '../constants.ts';
import { type IdentityEntry, markFailed } from '../state.ts';
import { mapWithDomainLimit } from '../utils/concurrency.ts';
import { hashDidDocument } from '../utils/did-document.ts';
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
	/** all identity entries keyed by host, without the ones that have been failing for too long. */
	identities: Map<string, IdentityEntry>;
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
 * @returns identities to keep and any newly observed PDS or labeler endpoints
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

	const result = new Map(identities);
	const pdsUrls = new Set<string>();
	const labelers = new Map<string, string>();

	await mapWithDomainLimit(
		toCheck,
		async ([host, entry]) => {
			const did = entry.did;
			const resolver = entry.status === 'unreachable' ? unreachableResolver : onlineResolver;

			try {
				const doc = await resolver.resolve(did);

				if (doc.id !== did) {
					throw new Error(`did mismatch (got ${doc.id})`);
				}

				const next: IdentityEntry = { ...entry, status: 'online', errorAt: null };
				const docHash = hashDidDocument(doc);

				if (entry.hash !== docHash) {
					const pds = coerceServiceEndpoint(getPdsEndpoint(doc));
					const labeler = coerceServiceEndpoint(getLabelerEndpoint(doc));

					console.log(`  [identities] ${did}: pass (updated)`);

					if (pds !== undefined) {
						pdsUrls.add(pds);
					}

					if (labeler !== undefined) {
						labelers.set(labeler, did);
					}

					next.hash = docHash;
					next.pds = pds ?? null;
					next.labeler = labeler ?? null;
				}

				result.set(host, next);
			} catch (err) {
				const next = markFailed(entry, now);

				if (next === undefined) {
					result.delete(host);
					console.log(`  [identities] ${did}: removed (${String(err)})`);
				} else {
					result.set(host, next);
					console.log(`  [identities] ${did}: fail (${String(err)})`);
				}
			}
		},
		{
			concurrency: IDENTITY_CONCURRENCY,
			perDomainConcurrency: PER_DOMAIN_CONCURRENCY,
			getDomain: ([host]) => getRegistrableDomain(host),
		},
	);

	console.log(
		`[identities] finished (${identities.size - result.size} removed, ${pdsUrls.size} pdses, ${labelers.size} labelers)`,
	);

	return { identities: result, pdsUrls, labelers };
};
