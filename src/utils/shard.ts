import { hash } from 'node:crypto';

const DAY_MS = 86_400_000;

/**
 * determine whether a key falls into today's rolling refresh shard so periodic re-checks spread evenly across
 * `periodDays` without persisting extra timestamps.
 *
 * @param key stable identifier such as a DID or hostname
 * @param now current unix timestamp in milliseconds
 * @param periodDays number of days in a full rotation
 * @returns `true` if `key` is scheduled for refresh on the current UTC day
 */
export const isInDailyShard = (key: string, now: number, periodDays: number): boolean => {
	const dayIndex = Math.floor(now / DAY_MS) % periodDays;
	const digest = hash('sha256', key, 'buffer');
	const bucket = digest.readUInt32BE(0) % periodDays;

	return bucket === dayIndex;
};
