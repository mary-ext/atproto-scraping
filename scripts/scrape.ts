import process from 'node:process';

import { EXCLUSIONS_RE } from '../src/constants.ts';
import { crawlIdentities } from '../src/discovery/identities.ts';
import { crawlJetstream } from '../src/discovery/jetstream.ts';
import { crawlPlcDirectory } from '../src/discovery/plc.ts';
import { crawlRelays } from '../src/discovery/relays.ts';
import { hostFromUrl, readCursorState, readEntityDir, writeCursorState, writeEntityDir } from '../src/io.ts';
import { generateExport } from '../src/output/export.ts';
import { generateMarkdown } from '../src/output/markdown.ts';
import { probeLabelers, probePdses } from '../src/probe.ts';
import { identitySchema, labelerSchema, pdsSchema, type RelayHostStatus } from '../src/state.ts';

const args = new Set(process.argv.slice(2));
const skipDiscovery = args.has('--skip-discovery');
const skipProbe = args.has('--skip-probe');

const now = Date.now();
const startedAt = performance.now();

// #region load persisted state once

const [initialCursors, origPdses, origLabelers, origIdentities] = await Promise.all([
	readCursorState(),
	readEntityDir('pdses', pdsSchema),
	readEntityDir('labelers', labelerSchema),
	readEntityDir('identities', identitySchema),
]);

console.log(
	`[init] loaded ${origPdses.size} pdses, ${origLabelers.size} labelers, ${origIdentities.size} identities`,
);

// working copies (orig* maps remain untouched for diff-based writes)
let pdses = structuredClone(origPdses);
let labelers = structuredClone(origLabelers);
let identities = structuredClone(origIdentities);

let plcCursor = initialCursors?.plc.cursor;
let firehoseCursor = initialCursors?.firehose.cursor;

// #endregion

// #region helpers

const trackPds = (url: string): void => {
	if (EXCLUSIONS_RE.test(url)) {
		return;
	}

	const host = hostFromUrl(url);
	const existing = pdses.get(host);

	if (existing === undefined) {
		console.log(`  [track] found pds: ${url}`);
		pdses.set(host, {
			url,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		});
	} else if (existing.errorAt !== null) {
		console.log(`  [track] found pds: ${url} (errored, resetting)`);
		existing.errorAt = null;
	}
};

const trackLabeler = (url: string, did: string): void => {
	if (EXCLUSIONS_RE.test(url)) {
		return;
	}

	const host = hostFromUrl(url);
	const existing = labelers.get(host);

	if (existing === undefined) {
		console.log(`  [track] found labeler: ${url}`);
		labelers.set(host, {
			url,
			did,
			status: 'unreachable',
			firstSeenAt: now,
			errorAt: null,
		});
	} else {
		if (existing.errorAt !== null) {
			console.log(`  [track] found labeler: ${url} (errored, resetting)`);
			existing.errorAt = null;
		}
		if (existing.did !== did) {
			existing.did = did;
		}
	}
};

// #endregion

// #region phase 1: concurrent discovery

let bskyRelaysOk = false;
let bskyRelayStatuses = new Map<string, RelayHostStatus>();
let relayCandidatePdsUrls = new Set<string>();
let relayCandidateLabelers = new Map<string, string>();

if (!skipDiscovery) {
	const knownLabelerDids = new Set(Array.from(labelers.values(), (entry) => entry.did));

	const plcPromise = crawlPlcDirectory(plcCursor);
	const relaysPromise = crawlRelays(knownLabelerDids, now);

	// chain did:web crawling right after Jetstream completes so both overlap with PLC
	const jetstreamAndIdentitiesPromise = crawlJetstream(firehoseCursor).then(async (jsResult) => {
		const forceRefreshHosts = new Set<string>();

		for (const did of jsResult.discoveredDids) {
			const host = did.slice(8);
			const existing = identities.get(host);

			if (existing === undefined) {
				console.log(`  [track] found ${did}`);
				identities.set(host, {
					did,
					status: 'unreachable',
					firstSeenAt: now,
					errorAt: null,
				});
				forceRefreshHosts.add(host);
			} else if (existing.errorAt !== null) {
				console.log(`  [track] found ${did} (errored, resetting)`);
				existing.errorAt = null;
				forceRefreshHosts.add(host);
			}
		}

		for (const did of jsResult.updatedDids) {
			forceRefreshHosts.add(did.slice(8));
		}

		const identityResult = await crawlIdentities({ identities, forceRefreshHosts, now });

		return { jsResult, identityResult };
	});

	const [plcResult, relayResult, { jsResult, identityResult }] = await Promise.all([
		plcPromise,
		relaysPromise,
		jetstreamAndIdentitiesPromise,
	]);

	plcCursor = plcResult.cursor;
	firehoseCursor = jsResult.cursor;

	identities = identityResult.identities;

	for (const url of plcResult.pdsUrls) {
		trackPds(url);
	}
	for (const [url, did] of plcResult.labelers) {
		trackLabeler(url, did);
	}

	for (const url of identityResult.pdsUrls) {
		trackPds(url);
	}
	for (const [url, did] of identityResult.labelers) {
		trackLabeler(url, did);
	}

	bskyRelaysOk = relayResult.bskyRelaysOk;
	bskyRelayStatuses = relayResult.bskyRelayStatuses;
	relayCandidatePdsUrls = relayResult.candidatePdsUrls;
	relayCandidateLabelers = relayResult.candidateLabelers;
}

// #endregion

// #region phase 2: online verification

if (!skipProbe) {
	pdses = await probePdses(pdses, relayCandidatePdsUrls, now);
	labelers = await probeLabelers(labelers, relayCandidateLabelers, now);
}

if (bskyRelaysOk) {
	for (const [host, entry] of pdses) {
		entry.relayStatus = bskyRelayStatuses.get(host);
	}
}

// #endregion

// #region phase 3: persist entity files, cursors, README, and dist/instances.json

console.log(`[persist] writing changes`);

await Promise.all([
	writeEntityDir('pdses', pdses, origPdses),
	writeEntityDir('labelers', labelers, origLabelers),
	writeEntityDir('identities', identities, origIdentities),
]);

if (!skipDiscovery) {
	await writeCursorState({
		plc: { cursor: plcCursor },
		firehose: { cursor: firehoseCursor },
	});
}

await Promise.all([generateMarkdown(pdses, labelers), generateExport(pdses, labelers, identities)]);

const elapsedSec = ((performance.now() - startedAt) / 1_000).toFixed(1);
console.log(`[done] completed in ${elapsedSec}s`);

// #endregion
