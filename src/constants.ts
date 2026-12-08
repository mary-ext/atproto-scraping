export const PLC_URL = 'https://plc.directory';
export const PLC_MIRROR_URL = 'https://plc.microcosm.network';

export const BSKY_RELAYS = [
	'https://relay1.us-east.bsky.network',
	'https://relay1.us-west.bsky.network',
] as const;

export const EXTRA_RELAYS = ['https://relay3.fr.hose.cam'] as const;

export const JETSTREAM_URLS = [
	'wss://jetstream1.us-west.bsky.network',
	'wss://jetstream2.us-west.bsky.network',
	'wss://jetstream1.us-east.bsky.network',
	'wss://jetstream2.us-east.bsky.network',
];

/** if `now` and `errorAt` has passed this amount of days, it should stop tracking. */
export const MAX_FAILURE_DAYS = 14;

/** rolling period (in days) for periodic re-checks of healthy did:web identities and null versions. */
export const REFRESH_SHARD_DAYS = 7;

export const ONLINE_TIMEOUT_MS = 10_000;
export const UNREACHABLE_TIMEOUT_MS = 5_000;

export const IDENTITY_CONCURRENCY = 32;
export const PROBE_CONCURRENCY = 48;
export const PER_DOMAIN_CONCURRENCY = 4;

export const USER_AGENT = 'github:mary-ext/atproto-scraping';
export const DEFAULT_HEADERS = {
	'user-agent': USER_AGENT,
};

// none of these are either a personal data server or labeler instance.
// - bsky.social is an entryway, not the actual PDS.
export const EXCLUSIONS_RE =
	/^https?:\/\/(?:bsky\.social|bsky\.app|bsky\.network|jetstream\d+\.[a-z-]+\.bsky\.network)\/?$/;

// - eclipse.pub is a nostr bridge
// - did.bot is a hosted did:web service for AI agents
export const DID_WEB_EXCLUSIONS_RE = /\.(?:eclipse\.pub|did\.bot)$/;
