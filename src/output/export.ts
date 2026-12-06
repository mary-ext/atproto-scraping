import { readFile, writeFile } from 'node:fs/promises';

import { dequal } from 'dequal';

import type { IdentityEntry, LabelerEntry, PDSEntry } from '../state.ts';

const EXPORT_FILE = 'dist/instances.json';

const sortedEntries = <T>(map: ReadonlyMap<string, T>): [string, T][] => {
	// oxlint-disable-next-line unicorn/no-array-sort -- sorting newly created array
	return Array.from(map.entries()).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
};

/**
 * generate and write `dist/instances.json` if any entity fields changed (ignoring `generatedAt`).
 *
 * @param pdses map of PDS host to entity
 * @param labelers map of labeler host to entity
 * @param identities map of identity host to entity
 * @throws when writing `dist/instances.json` fails
 */
export const generateExport = async (
	pdses: ReadonlyMap<string, PDSEntry>,
	labelers: ReadonlyMap<string, LabelerEntry>,
	identities: ReadonlyMap<string, IdentityEntry>,
): Promise<void> => {
	const exported: {
		generatedAt: string;
		pdses: Record<string, unknown>;
		labelers: Record<string, unknown>;
		identities: Record<string, unknown>;
	} = {
		generatedAt: new Date().toISOString(),
		pdses: {},
		labelers: {},
		identities: {},
	};

	for (const [_host, entry] of sortedEntries(pdses)) {
		exported.pdses[entry.url] = {
			status: entry.status,
			relayStatus: entry.relayStatus ?? null,
			version: entry.version ?? null,
			inviteCodeRequired: entry.inviteCodeRequired ?? null,
			availableUserDomains: entry.availableUserDomains ?? null,
		};
	}

	for (const [_host, entry] of sortedEntries(labelers)) {
		exported.labelers[entry.url] = {
			did: entry.did,
			status: entry.status,
			version: entry.version ?? null,
		};
	}

	for (const [_host, entry] of sortedEntries(identities)) {
		exported.identities[entry.did] = {
			status: entry.status,
			pds: entry.pds ?? null,
			labeler: entry.labeler ?? null,
		};
	}

	let shouldWrite = true;
	try {
		const source = await readFile(EXPORT_FILE, 'utf-8');
		const existing = JSON.parse(source);

		const { generatedAt: _a, ...existingRest } = existing;
		const { generatedAt: _b, ...exportedRest } = exported;

		if (dequal(existingRest, exportedRest)) {
			shouldWrite = false;
		}
	} catch {
		/* empty */
	}

	if (!shouldWrite) {
		console.log(`[export] writing skipped`);
		return;
	}

	await writeFile(EXPORT_FILE, `${JSON.stringify(exported, null, '\t')}\n`);
	console.log(`[export] wrote to ${EXPORT_FILE}`);
};
