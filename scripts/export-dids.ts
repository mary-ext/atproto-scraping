import { hash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';

import { getLabelerEndpoint, getPdsEndpoint } from '@atcute/identity';
import { AtprotoWebDidDocumentResolver } from '@atcute/identity-resolver';
import { JetstreamSubscription } from '@atcute/jetstream';
import { differenceInDays } from 'date-fns/differenceInDays';
import pmap from 'p-map';
import * as v from 'valibot';

import {
	DEFAULT_HEADERS,
	DID_WEB_EXCLUSIONS_RE,
	EXCLUSIONS_RE,
	JETSTREAM_URL,
	MAX_FAILURE_DAYS,
	PLC_URL,
} from '../src/constants.ts';
import { hostFromUrl, readEntityDir, removeEntity, writeEntity } from '../src/io.ts';
import {
	type CursorState,
	cursorState,
	type IdentityEntry,
	identitySchema,
	type LabelerEntry,
	labelerSchema,
	type PDSEntry,
	pdsSchema,
} from '../src/state.ts';
import { coerceServiceEndpoint } from '../src/utils/did.ts';
import { LineBreakStream } from '../src/utils/stream.ts';

const now = Date.now();

const STATE_FILE = 'state.json';

// Read cursor state
let state: CursorState | undefined;
{
	try {
		const source = await readFile(STATE_FILE, 'utf-8');
		state = v.parse(cursorState, JSON.parse(source));
	} catch {
		/* empty */
	}
}

let plcCursor = state?.plc.cursor;
let firehoseCursor = state?.firehose.cursor;

// Load existing entities into memory
const pdses = await readEntityDir('pdses', pdsSchema);
const labelers = await readEntityDir('labelers', labelerSchema);
const identities = await readEntityDir('identities', identitySchema);

const dirtyPdses = new Set<string>();
const dirtyLabelers = new Set<string>();
const dirtyIdentities = new Set<string>();

// Helper: ensure a PDS is tracked
const trackPds = (url: string) => {
	if (EXCLUSIONS_RE.test(url)) {
		return;
	}

	const host = hostFromUrl(url);
	const existing = pdses.get(host);

	if (existing === undefined) {
		console.log(`  found pds: ${url}`);

		const entry: PDSEntry = {
			url,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		};

		pdses.set(host, entry);
		dirtyPdses.add(host);
	} else if (existing.errorAt !== null) {
		console.log(`  found pds: ${url} (errored, resetting)`);
		existing.errorAt = null;
		dirtyPdses.add(host);
	}
};

// Helper: ensure a labeler is tracked
const trackLabeler = (url: string, did: string) => {
	if (EXCLUSIONS_RE.test(url)) {
		return;
	}

	const host = hostFromUrl(url);
	const existing = labelers.get(host);

	if (existing === undefined) {
		console.log(`  found labeler: ${url}`);

		const entry: LabelerEntry = {
			url,
			did,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		};

		labelers.set(host, entry);
		dirtyLabelers.add(host);
	} else {
		if (existing.errorAt !== null) {
			console.log(`  found labeler: ${url} (errored, resetting)`);
			existing.errorAt = null;
			dirtyLabelers.add(host);
		}
		if (existing.did !== did) {
			existing.did = did;
			dirtyLabelers.add(host);
		}
	}
};

// Iterate through PLC events
{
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

	const limit = 1000;
	let after: string | undefined = plcCursor;

	console.log(`crawling plc.directory`);
	console.log(`  starting ${plcCursor || '<root>'}`);

	do {
		const url = `${PLC_URL}/export?count=${limit}` + (after ? `&after=${after}` : '');

		// oxlint-disable-next-line no-await-in-loop -- cursor pagination is sequential
		const response = await get(url);
		const stream = response.body!.pipeThrough(new TextDecoderStream()).pipeThrough(new LineBreakStream());

		after = undefined;

		let count = 0;

		// oxlint-disable-next-line no-await-in-loop -- draining stream per cursor page
		for await (const raw of stream) {
			const json = v.parse(plcExportEntrySchema, JSON.parse(raw));
			const { did, operation, createdAt } = json;

			if (operation.type === 'plc_operation' && 'services' in operation) {
				const pds = coerceServiceEndpoint(operation.services.atproto_pds?.endpoint);
				const labeler = coerceServiceEndpoint(operation.services.atproto_labeler?.endpoint);

				if (pds) {
					trackPds(pds);
				}

				if (labeler) {
					trackLabeler(labeler, did);
				}
			}

			count++;
			after = createdAt;
		}

		if (after) {
			plcCursor = after;
		}

		if (count < limit) {
			break;
		}
	} while (after !== undefined);

	console.log(`  ending ${plcCursor || '<root>'}`);
}

// Watch the relay to find any did:web identities
{
	// run it 5 seconds back
	const cursor = Math.max(0, (firehoseCursor ?? 0) - 5 * 1_000_000);

	console.log(`listening to relay`);
	console.log(`  connecting to ${JETSTREAM_URL}`);
	console.log(`  starting ${cursor || '<root>'}`);

	const subscription = new JetstreamSubscription({
		url: JETSTREAM_URL,
		cursor: cursor,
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
			setTimeout(() => (throttled = false), 60_000).unref();

			console.log(`  at ${new Date(eventCursor / 1_000).toISOString()}`);
		}

		const kind = event.kind;
		if (kind === 'account' || kind === 'identity') {
			const did = event.did;

			if (did.startsWith('did:web:')) {
				if (DID_WEB_EXCLUSIONS_RE.test(did)) {
					continue;
				}

				const host = did.slice(8);
				const existing = identities.get(host);

				if (existing === undefined) {
					console.log(`  found ${did}`);

					const entry: IdentityEntry = {
						did,
						status: 'unreachable',
						firstSeenAt: now,
						errorAt: null,
					};

					identities.set(host, entry);
					dirtyIdentities.add(host);
				} else if (existing.errorAt !== null) {
					console.log(`  found ${did} (errored, resetting)`);
					existing.errorAt = null;
					dirtyIdentities.add(host);
				}
			}
		}
	}

	firehoseCursor = subscription.cursor;
	console.log(`  ending ${firehoseCursor || '<root>'}`);
}

// Retrieve PDS information from known did:web identities
{
	const resolver = new AtprotoWebDidDocumentResolver();

	console.log(`crawling known did:web identities`);

	await pmap(
		Array.from(identities.entries()),
		async ([host, entry]) => {
			const prev = dirtyIdentities.has(host) ? undefined : structuredClone(entry);
			const did = entry.did;

			try {
				const doc = await resolver.resolve(did as `did:web:${string}`, {
					signal: AbortSignal.timeout(10_000),
				});

				if (doc.id !== did) {
					throw new Error(`did mismatch (got ${doc.id})`);
				}

				const text = JSON.stringify(doc);
				const sha256sum = hash('sha256', text, 'base64url');

				if (entry.hash !== sha256sum) {
					const pds = coerceServiceEndpoint(getPdsEndpoint(doc));
					const labeler = coerceServiceEndpoint(getLabelerEndpoint(doc));

					console.log(`  ${did}: pass (updated)`);

					if (pds) {
						trackPds(pds);
					}

					if (labeler) {
						trackLabeler(labeler, did);
					}

					entry.hash = sha256sum;
					entry.pds = pds ?? null;
					entry.labeler = labeler ?? null;
				} else {
					console.log(`  ${did}: pass`);
				}

				entry.errorAt = null;

				if (entry.status === 'unreachable') {
					entry.status = 'online';
				}

				await writeEntity(`identities/${host}.json`, entry, prev);
			} catch (err) {
				if (entry.errorAt === null) {
					entry.errorAt = now;
					if (entry.status === 'online') {
						entry.status = 'offline';
					}
				} else if (differenceInDays(now, entry.errorAt) > MAX_FAILURE_DAYS) {
					identities.delete(host);
					await removeEntity(`identities/${host}.json`);
					console.log(`  ${did}: removed (${String(err)})`);
					return;
				}

				await writeEntity(`identities/${host}.json`, entry, prev);
				console.log(`  ${did}: fail (${String(err)})`);
			}
		},
		{ concurrency: 8 },
	);
}

// Persist newly discovered or reset PDS/labeler files
{
	console.log(`writing entity files`);

	await pmap(
		dirtyPdses,
		async (host) => {
			const entry = pdses.get(host);
			if (entry !== undefined) {
				await writeEntity(`pdses/${host}.json`, entry);
			}
		},
		{ concurrency: 16 },
	);

	await pmap(
		dirtyLabelers,
		async (host) => {
			const entry = labelers.get(host);
			if (entry !== undefined) {
				await writeEntity(`labelers/${host}.json`, entry);
			}
		},
		{ concurrency: 16 },
	);
}

// Persist cursor state
{
	const cursors: CursorState = {
		plc: { cursor: plcCursor },
		firehose: { cursor: firehoseCursor },
	};

	await writeFile(STATE_FILE, JSON.stringify(cursors, null, '\t') + '\n');
}

async function get(url: string): Promise<Response> {
	const response = await fetch(url, { headers: DEFAULT_HEADERS });

	if (response.status === 429) {
		const delay = 90_000;

		console.log(`[-] ratelimited, waiting ${delay} ms`);

		await sleep(delay);
		return get(url);
	}

	if (!response.ok) {
		throw new Error(`got ${response.status} from ${url}`);
	}

	return response;
}

function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}
