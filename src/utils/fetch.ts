import { lookup } from 'node:dns/promises';
import { BlockList, isIPv4 } from 'node:net';

import { DEFAULT_HEADERS, ONLINE_TIMEOUT_MS, UNREACHABLE_TIMEOUT_MS } from '../constants.ts';

const MAX_LENGTH = 1 * 1000 * 1000;
const MAX_REDIRECTS = 3;
const JSON_CONTENT_TYPE_RE = /\bapplication\/(?:[a-z0-9.+-]+\+)?json\b/i;

/** thrown when a 2xx response does not carry a JSON content-type. */
export class InvalidContentTypeError extends TypeError {}

const blockedAddresses = new BlockList();
// IPv4 non-public ranges
blockedAddresses.addSubnet('0.0.0.0', 8, 'ipv4');
blockedAddresses.addSubnet('10.0.0.0', 8, 'ipv4');
blockedAddresses.addSubnet('100.64.0.0', 10, 'ipv4');
blockedAddresses.addSubnet('127.0.0.0', 8, 'ipv4');
blockedAddresses.addSubnet('169.254.0.0', 16, 'ipv4');
blockedAddresses.addSubnet('172.16.0.0', 12, 'ipv4');
blockedAddresses.addSubnet('192.0.0.0', 24, 'ipv4');
blockedAddresses.addSubnet('192.0.2.0', 24, 'ipv4');
blockedAddresses.addSubnet('192.168.0.0', 16, 'ipv4');
blockedAddresses.addSubnet('198.18.0.0', 15, 'ipv4');
blockedAddresses.addSubnet('198.51.100.0', 24, 'ipv4');
blockedAddresses.addSubnet('203.0.113.0', 24, 'ipv4');
blockedAddresses.addSubnet('224.0.0.0', 4, 'ipv4');
blockedAddresses.addSubnet('240.0.0.0', 4, 'ipv4');
// IPv6 non-public ranges
blockedAddresses.addAddress('::', 'ipv6');
blockedAddresses.addAddress('::1', 'ipv6');
blockedAddresses.addSubnet('100::', 64, 'ipv6');
blockedAddresses.addSubnet('2001:db8::', 32, 'ipv6');
blockedAddresses.addSubnet('fc00::', 7, 'ipv6');
blockedAddresses.addSubnet('fe80::', 10, 'ipv6');
blockedAddresses.addSubnet('ff00::', 8, 'ipv6');

const isBlockedIp = (address: string, family: number): boolean => {
	if (family === 4) {
		return blockedAddresses.check(address, 'ipv4');
	}

	if (blockedAddresses.check(address, 'ipv6')) {
		return true;
	}

	const lower = address.toLowerCase();
	if (lower.startsWith('::ffff:')) {
		const mapped = lower.slice(7);
		if (isIPv4(mapped)) {
			return blockedAddresses.check(mapped, 'ipv4');
		}

		const hexMatch = /^([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(mapped);
		if (hexMatch !== null) {
			const hi = Number.parseInt(hexMatch[1], 16);
			const lo = Number.parseInt(hexMatch[2], 16);
			const ipv4 = `${(hi >> 8) & 0xff}.${hi & 0xff}.${(lo >> 8) & 0xff}.${lo & 0xff}`;
			return blockedAddresses.check(ipv4, 'ipv4');
		}
	}

	return false;
};

const assertPublicHost = async (url: URL): Promise<void> => {
	if (url.protocol !== 'https:') {
		throw new TypeError(`unsupported protocol: ${url.protocol}`);
	}

	const records = await lookup(url.hostname, { all: true });
	if (records.length === 0) {
		throw new Error(`no DNS records for ${url.hostname}`);
	}

	for (const record of records) {
		if (isBlockedIp(record.address, record.family)) {
			throw new Error(`blocked non-public address for ${url.hostname}`);
		}
	}
};

const resolveRequestUrl = (input: Parameters<typeof globalThis.fetch>[0]): URL => {
	if (input instanceof URL) {
		return input;
	}

	if (typeof input === 'string') {
		return new URL(input);
	}

	return new URL(input.url);
};

const buildRequestHeaders = (
	input: Parameters<typeof globalThis.fetch>[0],
	initHeaders: NonNullable<Parameters<typeof globalThis.fetch>[1]>['headers'],
): Headers => {
	const headers = new Headers(DEFAULT_HEADERS);

	if (input instanceof Request) {
		for (const [key, value] of input.headers) {
			headers.set(key, value);
		}
	}

	if (initHeaders !== undefined) {
		for (const [key, value] of new Headers(initHeaders)) {
			headers.set(key, value);
		}
	}

	return headers;
};

/**
 * create a size-limited, timeout-bounded, SSRF-guarded JSON `fetch` wrapper.
 *
 * @param timeoutMs request timeout in milliseconds
 * @returns fetch-compatible function validating public DNS addresses, HTTPS redirects, and JSON payloads
 */
export const createSafeJsonFetch = (timeoutMs: number): typeof globalThis.fetch => {
	return async (input, init) => {
		const timeout = AbortSignal.timeout(timeoutMs);
		const signal = init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout;
		const requestHeaders = buildRequestHeaders(input, init?.headers);
		const manualRedirect = init?.redirect === 'manual';

		let currentUrl = resolveRequestUrl(input);
		let response: Response | undefined;

		for (let redirectCount = 0; redirectCount <= MAX_REDIRECTS; redirectCount++) {
			// oxlint-disable-next-line no-await-in-loop -- redirect hops must be validated sequentially
			await assertPublicHost(currentUrl);

			// oxlint-disable-next-line no-await-in-loop -- redirect hops must be followed sequentially
			const hop = await fetch(redirectCount === 0 ? input : currentUrl, {
				...init,
				headers: requestHeaders,
				keepalive: false,
				redirect: 'manual',
				signal,
			});

			if (hop.status >= 300 && hop.status < 400) {
				if (manualRedirect) {
					void hop.body?.cancel();
					return new Response(null, {
						headers: hop.headers,
						status: hop.status,
						statusText: hop.statusText,
					});
				}

				const location = hop.headers.get('location');
				void hop.body?.cancel();

				if (location === null) {
					throw new Error(`redirect response missing location header`);
				}

				if (redirectCount === MAX_REDIRECTS) {
					throw new Error(`too many redirects`);
				}

				currentUrl = new URL(location, currentUrl);
				continue;
			}

			response = hop;
			break;
		}

		if (response === undefined) {
			throw new Error(`failed to obtain response`);
		}

		const headers = response.headers;
		const type = headers.get('content-type');
		const isJson = type !== null && JSON_CONTENT_TYPE_RE.test(type);

		if (!isJson) {
			void response.body?.cancel();

			// preserve HTTP status codes (e.g. 404/405/501) on non-JSON error responses
			if (!response.ok) {
				return new Response(null, {
					headers: response.headers,
					status: response.status,
					statusText: response.statusText,
				});
			}

			throw new InvalidContentTypeError(`expected JSON response content-type`);
		}

		const rawLength = headers.get('content-length');
		let length: number | undefined;
		if (rawLength !== null) {
			length = Number(rawLength);
			if (!Number.isSafeInteger(length) || length < 0) {
				void response.body?.cancel();
				throw new RangeError(`response length can't be determined`);
			}
			if (length > MAX_LENGTH) {
				void response.body?.cancel();
				throw new RangeError(`response length is more than expected`);
			}
		}

		if (response.body === null) {
			return response;
		}

		const definedMaxLength = Math.min(MAX_LENGTH, length ?? MAX_LENGTH);
		const reader = response.body.getReader();

		let totalBytes = 0;

		const stream = new ReadableStream<Uint8Array>({
			async pull(controller) {
				const { done, value } = await reader.read();

				if (done) {
					controller.close();
					return;
				}

				totalBytes += value.byteLength;
				if (totalBytes > definedMaxLength) {
					controller.error(new RangeError(`response length is more than expected (${definedMaxLength})`));
					void reader.cancel();
					return;
				}

				controller.enqueue(value);
			},
			cancel() {
				return reader.cancel();
			},
		});

		return new Response(stream, {
			headers: response.headers,
			status: response.status,
			statusText: response.statusText,
		});
	};
};

export const onlineFetch = createSafeJsonFetch(ONLINE_TIMEOUT_MS);
export const unreachableFetch = createSafeJsonFetch(UNREACHABLE_TIMEOUT_MS);
