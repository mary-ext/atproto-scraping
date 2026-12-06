import { isAtprotoWebDid } from '@atcute/identity';
import { JetstreamSubscription } from '@atcute/jetstream';
import type { Did } from '@atcute/lexicons';

import { DID_WEB_EXCLUSIONS_RE, JETSTREAM_URLS } from '../constants.ts';

export interface JetstreamDiscoveryResult {
	/** updated microsecond cursor for the next run. */
	cursor: number | undefined;
	/** all `did:web` identities observed in account or identity events. */
	discoveredDids: Set<Did<'web'>>;
	/** `did:web` identities that specifically emitted an `identity` event. */
	updatedDids: Set<Did<'web'>>;
}

/**
 * replay Jetstream from `initialCursor` (minus 5s overlap) until caught up to live tip, collecting `did:web`
 * identities from account and identity events.
 *
 * @param initialCursor last persisted microsecond cursor, or `undefined` to start from earliest available
 * @returns updated cursor and sets of discovered and identity-updated `did:web` identifiers
 */
export const crawlJetstream = async (
	initialCursor: number | undefined,
): Promise<JetstreamDiscoveryResult> => {
	// run 5 seconds back to avoid missing boundary events
	const startCursor = Math.max(0, (initialCursor ?? 0) - 5 * 1_000_000);

	console.log(`[jetstream] connecting from ${startCursor || '<root>'}`);

	const discoveredDids = new Set<Did<'web'>>();
	const updatedDids = new Set<Did<'web'>>();

	const subscription = new JetstreamSubscription({
		url: JETSTREAM_URLS,
		cursor: startCursor,
		wantedCollections: ['invalid.nsid.record'],
		validateEvents: false,
	});

	let throttled = false;

	for await (const event of subscription) {
		const eventCursor = event.time_us;

		if (eventCursor / 1_000_000 > Date.now() / 1_000 - 3) {
			break;
		}

		if (!throttled) {
			throttled = true;
			setTimeout(() => {
				throttled = false;
			}, 60_000).unref();

			console.log(`  [jetstream] at ${new Date(eventCursor / 1_000).toISOString()}`);
		}

		const kind = event.kind;
		if (kind === 'account' || kind === 'identity') {
			const did = event.did;

			if (isAtprotoWebDid(did) && !DID_WEB_EXCLUSIONS_RE.test(did)) {
				discoveredDids.add(did);

				if (kind === 'identity') {
					updatedDids.add(did);
				}
			}
		}
	}

	const cursor = subscription.cursor;
	console.log(
		`[jetstream] finished at ${cursor || '<root>'} (${discoveredDids.size} did:web seen, ${updatedDids.size} identity updates)`,
	);

	return { cursor, discoveredDids, updatedDids };
};
