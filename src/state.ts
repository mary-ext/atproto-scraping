import { isAtprotoWebDid } from '@atcute/identity';
import type { Did } from '@atcute/lexicons';
import { differenceInDays } from 'date-fns/differenceInDays';
import * as v from 'valibot';

import { MAX_FAILURE_DAYS } from './constants.ts';

const dateInt = v.pipe(
	v.number(),
	v.transform((value) => new Date(value).getTime()),
	v.check((ts) => !Number.isNaN(ts), 'invalid date'),
);

const atprotoWebDid = v.custom<Did<'web'>>(isAtprotoWebDid, 'expected an atproto did:web');

const status = v.picklist(['online', 'offline', 'unreachable']);

export type EntityStatus = v.InferOutput<typeof status>;

const relayStatus = v.picklist(['active', 'idle', 'offline', 'banned', 'throttled']);

export type RelayHostStatus = v.InferOutput<typeof relayStatus>;

// #region per-entity schemas

export const pdsSchema = v.object({
	url: v.string(),
	status: status,
	relayStatus: v.optional(v.nullable(relayStatus)),
	version: v.optional(v.nullable(v.string())),
	inviteCodeRequired: v.optional(v.boolean()),
	availableUserDomains: v.optional(v.array(v.string())),
	firstSeenAt: dateInt,

	errorAt: v.nullable(dateInt),
});

export type PDSEntry = v.InferOutput<typeof pdsSchema>;

export const labelerSchema = v.object({
	url: v.string(),
	did: v.string(),
	status: status,
	version: v.optional(v.nullable(v.string())),
	firstSeenAt: dateInt,

	errorAt: v.nullable(dateInt),
});

export type LabelerEntry = v.InferOutput<typeof labelerSchema>;

export const identitySchema = v.object({
	did: atprotoWebDid,
	status: status,
	hash: v.optional(v.string()),
	pds: v.optional(v.nullable(v.string())),
	labeler: v.optional(v.nullable(v.string())),
	firstSeenAt: dateInt,

	errorAt: v.nullable(dateInt),
});

export type IdentityEntry = v.InferOutput<typeof identitySchema>;

/**
 * record a failed check on an entry.
 *
 * @param entry entry that failed its check (not mutated)
 * @param now current unix timestamp in milliseconds
 * @returns entry to keep, or `undefined` if it has been failing for over `MAX_FAILURE_DAYS`
 */
export const markFailed = <T extends { status: EntityStatus; errorAt: number | null }>(
	entry: T,
	now: number,
): T | undefined => {
	if (entry.errorAt === null) {
		return { ...entry, status: entry.status === 'online' ? 'offline' : entry.status, errorAt: now };
	}

	return differenceInDays(now, entry.errorAt) > MAX_FAILURE_DAYS ? undefined : entry;
};

// #endregion

// #region cursor-only state (persisted in state.json)

export const cursorState = v.object({
	plc: v.object({
		cursor: v.optional(v.number()),
	}),
	firehose: v.object({
		cursor: v.optional(v.number()),
	}),
});

export type CursorState = v.InferOutput<typeof cursorState>;

// #endregion
