import { glob, readFile, rm, writeFile } from 'node:fs/promises';

import pmap from 'p-map';
import * as v from 'valibot';

import { type CursorState, cursorState } from './state.ts';

const STATE_FILE = 'state.json';

/**
 * read all entity JSON files from a directory concurrently.
 *
 * @param dir directory path containing per-entity JSON files
 * @param schema valibot schema to validate each parsed file
 * @returns sorted map of filename (without `.json`) to parsed entity
 * @throws when a file cannot be read or fails schema validation
 */
export const readEntityDir = async <T>(
	dir: string,
	schema: v.GenericSchema<unknown, T>,
): Promise<Map<string, T>> => {
	const filenames: string[] = [];

	for await (const relname of glob('*.json', { cwd: dir })) {
		filenames.push(relname);
	}

	const entries = await pmap(
		filenames,
		async (relname): Promise<[string, T]> => {
			const key = relname.replace(/\.json$/, '');
			const absname = `${dir}/${relname}`;

			const raw = await readFile(absname, 'utf-8');
			const parsed = v.parse(schema, JSON.parse(raw));

			return [key, parsed];
		},
		{ concurrency: 64 },
	);

	entries.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));

	return new Map(entries);
};

/**
 * sync a directory of per-entity JSON files, writing changed entities and deleting missing ones.
 *
 * @param dir directory path containing per-entity JSON files
 * @param entities entities to persist, keyed by filename (without `.json`)
 * @param prev entities currently on disk
 * @throws when writing or deleting a file fails
 */
export const writeEntityDir = async <T>(
	dir: string,
	entities: ReadonlyMap<string, T>,
	prev: ReadonlyMap<string, T>,
): Promise<void> => {
	await pmap(
		new Set([...prev.keys(), ...entities.keys()]),
		async (key) => {
			const path = `${dir}/${key}.json`;
			const entity = entities.get(key);

			if (entity === undefined) {
				await rm(path, { force: true });
				return;
			}

			// compare serialized forms, as undefined fields aren't written
			const json = JSON.stringify(entity, null, '\t');
			if (json !== JSON.stringify(prev.get(key), null, '\t')) {
				await writeFile(path, `${json}\n`);
			}
		},
		{ concurrency: 64 },
	);
};

/**
 * derive a filesystem-safe filename key from a URL's host.
 *
 * @param url normalized service endpoint URL
 * @returns URL host component
 * @throws when `url` is not a valid URL
 */
export const hostFromUrl = (url: string): string => {
	return new URL(url).host;
};

/**
 * read the persisted cursor state from `state.json`.
 *
 * @returns parsed cursor state, or `undefined` if the file does not exist
 * @throws when `state.json` cannot be read or fails schema validation
 */
export const readCursorState = async (): Promise<CursorState | undefined> => {
	let source: string;
	try {
		source = await readFile(STATE_FILE, 'utf-8');
	} catch (err) {
		if (err instanceof Error && 'code' in err && err.code === 'ENOENT') {
			return undefined;
		}

		throw err;
	}

	// an invalid file must not be mistaken for a missing one, as that would replay everything from the start
	return v.parse(cursorState, JSON.parse(source));
};

/**
 * persist the cursor state to `state.json`.
 *
 * @param cursors cursor values to persist
 * @throws when writing `state.json` fails
 */
export const writeCursorState = async (cursors: CursorState): Promise<void> => {
	await writeFile(STATE_FILE, `${JSON.stringify(cursors, null, '\t')}\n`);
};
