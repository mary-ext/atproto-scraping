import process from 'node:process';

import pmap from 'p-map';

import { EXCLUSIONS_RE } from '../src/constants.ts';
import { crawlIdentities } from '../src/discovery/identities.ts';
import { crawlJetstream } from '../src/discovery/jetstream.ts';
import { crawlPlcDirectory } from '../src/discovery/plc.ts';
import { crawlRelays } from '../src/discovery/relays.ts';
import {
	hostFromUrl,
	readCursorState,
	readEntityDir,
	removeEntity,
	writeCursorState,
	writeEntity,
} from '../src/io.ts';
import { generateExport } from '../src/output/export.ts';
import { generateMarkdown } from '../src/output/markdown.ts';
import { probeLabelers, probePdses } from '../src/probe.ts';
import {
	type IdentityEntry,
	identitySchema,
	type LabelerEntry,
	labelerSchema,
	type PDSEntry,
	pdsSchema,
	type RelayHostStatus,
} from '../src/state.ts';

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
const pdses = new Map<string, PDSEntry>(
	Array.from(origPdses.entries(), ([host, entry]) => [host, structuredClone(entry)]),
);
const labelers = new Map<string, LabelerEntry>(
	Array.from(origLabelers.entries(), ([host, entry]) => [host, structuredClone(entry)]),
);
const identities = new Map<string, IdentityEntry>(
	Array.from(origIdentities.entries(), ([host, entry]) => [host, structuredClone(entry)]),
);

const removedPdses = new Set<string>();
const removedLabelers = new Set<string>();
const removedIdentities = new Set<string>();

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

const applyRelayStatuses = (
	map: Map<string, PDSEntry>,
	statuses: ReadonlyMap<string, RelayHostStatus>,
): void => {
	for (const [host, entry] of map) {
		const nextStatus = statuses.get(host);
		if (nextStatus !== undefined) {
			entry.relayStatus = nextStatus;
		} else {
			delete entry.relayStatus;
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
		const snapshot = new Map<string, IdentityEntry>(
			Array.from(origIdentities.entries(), ([host, entry]) => [host, structuredClone(entry)]),
		);
		const forceRefreshHosts = new Set<string>();

		for (const did of jsResult.discoveredDids) {
			const host = did.slice(8);
			const existing = snapshot.get(host);

			if (existing === undefined) {
				console.log(`  [track] found ${did}`);
				snapshot.set(host, {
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

		const identityResult = await crawlIdentities({
			identities: snapshot,
			forceRefreshHosts,
			now,
		});

		return { jsResult, identityResult };
	});

	const [plcResult, relayResult, { jsResult, identityResult }] = await Promise.all([
		plcPromise,
		relaysPromise,
		jetstreamAndIdentitiesPromise,
	]);

	plcCursor = plcResult.cursor;
	firehoseCursor = jsResult.cursor;

	for (const [host, entry] of identityResult.updated) {
		identities.set(host, entry);
	}
	for (const host of identityResult.removed) {
		identities.delete(host);
		removedIdentities.add(host);
	}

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
	const pdsProbeResult = await probePdses({
		pdses,
		relayCandidates: relayCandidatePdsUrls,
		now,
	});

	for (const [host, entry] of pdsProbeResult.updated) {
		pdses.set(host, entry);
	}
	for (const host of pdsProbeResult.removed) {
		pdses.delete(host);
		removedPdses.add(host);
	}

	const labelerProbeResult = await probeLabelers({
		labelers,
		relayCandidates: relayCandidateLabelers,
		now,
	});

	for (const [host, entry] of labelerProbeResult.updated) {
		labelers.set(host, entry);
	}
	for (const host of labelerProbeResult.removed) {
		labelers.delete(host);
		removedLabelers.add(host);
	}
}

if (bskyRelaysOk) {
	applyRelayStatuses(pdses, bskyRelayStatuses);
}

// #endregion

// #region phase 3: persist entity files, cursors, README, and dist/instances.json

console.log(`[persist] writing changes`);

await Promise.all([
	pmap(
		Array.from(pdses.entries()),
		async ([host, entry]) => {
			await writeEntity(`pdses/${host}.json`, entry, origPdses.get(host));
		},
		{ concurrency: 32 },
	),
	pmap(
		removedPdses,
		async (host) => {
			await removeEntity(`pdses/${host}.json`);
		},
		{ concurrency: 32 },
	),
	pmap(
		Array.from(labelers.entries()),
		async ([host, entry]) => {
			await writeEntity(`labelers/${host}.json`, entry, origLabelers.get(host));
		},
		{ concurrency: 32 },
	),
	pmap(
		removedLabelers,
		async (host) => {
			await removeEntity(`labelers/${host}.json`);
		},
		{ concurrency: 32 },
	),
	pmap(
		Array.from(identities.entries()),
		async ([host, entry]) => {
			await writeEntity(`identities/${host}.json`, entry, origIdentities.get(host));
		},
		{ concurrency: 32 },
	),
	pmap(
		removedIdentities,
		async (host) => {
			await removeEntity(`identities/${host}.json`);
		},
		{ concurrency: 32 },
	),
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
