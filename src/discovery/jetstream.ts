import { isAtprotoWebDid } from '@atcute/identity';
import { subscribeEvents } from '@atcute/jetstream';
import type { Did } from '@atcute/lexicons';

import { DID_WEB_EXCLUSIONS_RE, JETSTREAM_URLS } from '../constants.ts';

// servers treat small values like 0 as sequence numbers and reject them as expired, whereas timestamps past their
// retention are clamped to the earliest available event, so use a timestamp that predates the network.
const EARLIEST_CURSOR = Date.UTC(2022, 0) * 1_000;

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
	const startCursor = Math.max(EARLIEST_CURSOR, (initialCursor ?? 0) - 5 * 1_000_000);

	console.log(`[jetstream] connecting from ${startCursor === EARLIEST_CURSOR ? '<root>' : startCursor}`);

	const discoveredDids = new Set<Did<'web'>>();
	const updatedDids = new Set<Did<'web'>>();

	const subscription = subscribeEvents({
		service: JETSTREAM_URLS,
		kinds: ['account', 'identity'],
		cursor: startCursor,
		onInfo: (info) => {
			console.log(`  [jetstream] ${info.name}: ${info.message ?? '<no message>'}`);
		},
		onInterrupt: (err) => {
			console.log(`  [jetstream] interrupted: ${String(err)}`);
		},
	});

	let throttled = false;

	for await (const event of subscription) {
		const eventCursor = event.cursor;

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

		const did = event.did;
		if (isAtprotoWebDid(did) && !DID_WEB_EXCLUSIONS_RE.test(did)) {
			discoveredDids.add(did);

			if (event.kind === 'identity') {
				updatedDids.add(did);
			}
		}
	}

	const cursor = subscription.cursor;
	console.log(
		`[jetstream] finished at ${cursor || '<root>'} (${discoveredDids.size} did:web seen, ${updatedDids.size} identity updates)`,
	);

	return { cursor, discoveredDids, updatedDids };
};
