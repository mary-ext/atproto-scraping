import { isHandle } from '@atcute/lexicons/syntax';
import * as tldts from 'tldts';

const isProperHostname = (hostname: string): boolean => {
	if (!isHandle(hostname)) {
		return false;
	}

	const parsed = tldts.parse(hostname, { detectSpecialUse: true });
	if (!parsed.domain || parsed.isSpecialUse || !(parsed.isIcann || parsed.isIp)) {
		return false;
	}

	return true;
};

/**
 * validate and normalize an AT Protocol service endpoint URL.
 *
 * @param endpointUrl candidate service endpoint URL
 * @returns normalized URL string, or `undefined` if invalid
 */
export const coerceServiceEndpoint = (endpointUrl: string | undefined): string | undefined => {
	if (endpointUrl === undefined) {
		return undefined;
	}

	const url = URL.parse(endpointUrl);

	if (
		url !== null &&
		url.protocol === 'https:' &&
		isProperHostname(url.hostname) &&
		url.pathname === '/' &&
		url.search === '' &&
		url.hash === '' &&
		url.port === '' &&
		url.username === '' &&
		url.password === ''
	) {
		return url.toString();
	}

	return undefined;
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
 * extract the registrable domain (eTLD+1) for a hostname, falling back to the hostname itself.
 *
 * @param hostname domain or host string
 * @returns lowercase registrable domain key for concurrency grouping
 */
export const getRegistrableDomain = (hostname: string): string => {
	const parsed = tldts.parse(hostname);
	return (parsed.domain ?? hostname).toLowerCase();
};
