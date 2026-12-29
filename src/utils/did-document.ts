import { hash } from 'node:crypto';

import type { DidDocument } from '@atcute/identity';

// DID documents use arrays for sets, so their order carries no meaning and some servers shuffle them on every
// request. the exceptions are JSON-LD contexts, and aliases where atproto picks the first handle.
const ORDERED_PROPERTIES = new Set(['@context', 'alsoKnownAs']);

const canonicalize = (value: unknown, property: string | undefined): string => {
	if (Array.isArray(value)) {
		const items = value.map((item) => canonicalize(item, undefined));
		if (property === undefined || !ORDERED_PROPERTIES.has(property)) {
			items.sort();
		}

		return `[${items.join(',')}]`;
	}

	if (typeof value === 'object' && value !== null) {
		const members = Object.entries(value).map(
			([key, member]) => `${JSON.stringify(key)}:${canonicalize(member, key)}`,
		);
		members.sort();

		return `{${members.join(',')}}`;
	}

	return JSON.stringify(value);
};

/**
 * hash a DID document, ignoring differences in property order and in the order of unordered arrays such as
 * services and verification methods.
 *
 * @param doc DID document
 * @returns base64url-encoded SHA-256 digest
 */
export const hashDidDocument = (doc: DidDocument): string => {
	return hash('sha256', canonicalize(doc, undefined), 'base64url');
};
