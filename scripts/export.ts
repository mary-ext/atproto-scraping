import { readFile, writeFile } from 'node:fs/promises';

import { dequal } from 'dequal';

import { readEntityDir } from '../src/io.ts';
import { identitySchema, labelerSchema, pdsSchema } from '../src/state.ts';

const EXPORT_FILE = 'dist/instances.json';

const pdses = await readEntityDir('pdses', pdsSchema);
const labelers = await readEntityDir('labelers', labelerSchema);
const identities = await readEntityDir('identities', identitySchema);

// Build export object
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

for (const [_host, entry] of pdses) {
	exported.pdses[entry.url] = {
		status: entry.status,
		version: entry.version ?? null,
		inviteCodeRequired: entry.inviteCodeRequired ?? null,
	};
}

for (const [_host, entry] of labelers) {
	exported.labelers[entry.url] = {
		did: entry.did,
		status: entry.status,
		version: entry.version ?? null,
	};
}

for (const [_host, entry] of identities) {
	exported.identities[entry.did] = {
		status: entry.status,
		pds: entry.pds ?? null,
		labeler: entry.labeler ?? null,
	};
}

// Only write if changed (ignoring generatedAt)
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

if (shouldWrite) {
	await writeFile(EXPORT_FILE, JSON.stringify(exported, null, '\t') + '\n');
	console.log(`wrote to ${EXPORT_FILE}`);
} else {
	console.log(`writing skipped`);
}
