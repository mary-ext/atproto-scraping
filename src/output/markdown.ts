import { readFile, writeFile } from 'node:fs/promises';

import { MAX_FAILURE_DAYS } from '../constants.ts';
import type { LabelerEntry, PDSEntry } from '../state.ts';

const RESULT_FILE = 'README.md';

const PDS_BSKY_TABLE = /(?<=<!-- bsky-pds-start -->)[^]*(?=<!-- bsky-pds-end -->)/;
const PDS_3P_TABLE = /(?<=<!-- 3p-pds-start -->)[^]*(?=<!-- 3p-pds-end -->)/;
const LABELER_BSKY_RE = /(?<=<!-- bsky-labeler-start -->)[^]*(?=<!-- bsky-labeler-end -->)/;
const LABELER_3P_RE = /(?<=<!-- 3p-labeler-start -->)[^]*(?=<!-- 3p-labeler-end -->)/;

const isBlueskyHost = (host: string): boolean => {
	return /(?:^|\.)(?:bsky\.network|bsky\.app|bsky\.dev)$|^(?:bsky\.social)$/.test(host);
};

const sanitize = (str: string): string => {
	return str
		.replace(/[^ a-zA-Z0-9-_=+.,:;!`'"<>()[\]/\\]/g, '')
		.replace(/([<\\[!`]|(?<=\s)[_])/g, '\\$1')
		.slice(0, 65);
};

const sortedEntries = <T>(map: ReadonlyMap<string, T>): [string, T][] => {
	// oxlint-disable-next-line unicorn/no-array-sort -- sorting newly created array
	return Array.from(map.entries()).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
};

/**
 * generate and write `README.md` if any table contents changed.
 *
 * @param pdses map of PDS host to entity
 * @param labelers map of labeler host to entity
 * @throws when writing `README.md` fails
 */
export const generateMarkdown = async (
	pdses: ReadonlyMap<string, PDSEntry>,
	labelers: ReadonlyMap<string, LabelerEntry>,
): Promise<void> => {
	const template = `# Scraped AT Protocol instances

Last updated: {{time}}[^1]

Found by enumerating plc.directory, public relays, and Jetstream; some instances might not be
part of mainnet.

Instances that have not been active for more than ${MAX_FAILURE_DAYS} days gets dropped off from this list.

## Personal data servers

{{pdsSummary}}

### Bluesky-hosted servers

<!-- bsky-pds-start --><!-- bsky-pds-end -->

### Third-party servers

<!-- 3p-pds-start --><!-- 3p-pds-end -->

## Labelers

{{labelerSummary}}

### Bluesky labelers

<!-- bsky-labeler-start --><!-- bsky-labeler-end -->

### Third-party labelers

<!-- 3p-labeler-start --><!-- 3p-labeler-end -->

---

[^1]: Reflecting actual changes, not when the scraper was last run
`;

	let pdsBskyTable = `
| PDS | Open? | Version |
| --- | --- | --- |
`;

	let pds3pTable = `
| PDS | Open? | Relay | Version |
| --- | --- | --- | --- |
`;

	let labelerBskyTable = `
| Labeler | Version |
| --- | --- |
`;

	let labeler3pTable = `
| Labeler | Version |
| --- | --- |
`;

	const sortedPdses = sortedEntries(pdses);
	const sortedLabelers = sortedEntries(labelers);

	for (const [host, info] of sortedPdses) {
		const { status, relayStatus, inviteCodeRequired, version } = info;

		const on = status === 'online' ? '✅' : '❌';
		const v = version ? sanitize(version) : version === null ? 'N/A' : '???';
		const invites = inviteCodeRequired === false ? 'Yes' : 'No';
		const relay = relayStatus ?? '-';

		if (isBlueskyHost(host)) {
			pdsBskyTable += `| ${on} ${host} | ${invites} | ${v} |\n`;
		} else {
			pds3pTable += `| ${on} ${host} | ${invites} | ${relay} | ${v} |\n`;
		}
	}

	for (const [host, info] of sortedLabelers) {
		const { status, version } = info;

		const on = status === 'online' ? '✅' : '❌';
		const v = version ? sanitize(version) : version === null ? 'N/A' : '???';

		if (isBlueskyHost(host)) {
			labelerBskyTable += `| ${on} ${host} | ${v} |\n`;
		} else {
			labeler3pTable += `| ${on} ${host} | ${v} |\n`;
		}
	}

	let shouldWrite = true;
	try {
		const source = await readFile(RESULT_FILE, 'utf-8');

		if (
			PDS_3P_TABLE.exec(source)?.[0] === pds3pTable &&
			PDS_BSKY_TABLE.exec(source)?.[0] === pdsBskyTable &&
			LABELER_3P_RE.exec(source)?.[0] === labeler3pTable &&
			LABELER_BSKY_RE.exec(source)?.[0] === labelerBskyTable
		) {
			shouldWrite = false;
		}
	} catch {
		/* empty */
	}

	if (!shouldWrite) {
		console.log(`[markdown] writing skipped`);
		return;
	}

	let pdsTotal = 0;
	let pdsOnline = 0;
	let pdsOffline = 0;
	let blueskyHosted = 0;
	let thirdPartyHosted = 0;

	for (const [host, info] of sortedPdses) {
		// `bsky.social` mainly acts as an authorization server for PDSes hosted
		// under *.host.bsky.network.
		if (host === 'bsky.social') {
			continue;
		}

		pdsTotal++;

		if (info.status === 'online') {
			pdsOnline++;
		} else {
			pdsOffline++;
		}

		if (isBlueskyHost(host)) {
			blueskyHosted++;
		} else {
			thirdPartyHosted++;
		}
	}

	const pdsSummary =
		`**${pdsTotal}** instances active  \n` +
		`**${pdsOnline}** online  \n` +
		`**${pdsOffline}** offline  \n` +
		`**${blueskyHosted}** hosted by Bluesky  \n` +
		`**${thirdPartyHosted}** hosted by third-parties`;

	let labelerTotal = 0;
	let labelerOnline = 0;
	let labelerOffline = 0;

	for (const [_host, info] of sortedLabelers) {
		labelerTotal++;

		if (info.status === 'online') {
			labelerOnline++;
		} else {
			labelerOffline++;
		}
	}

	const labelerSummary =
		`**${labelerTotal}** instances active  \n` +
		`**${labelerOnline}** online  \n` +
		`**${labelerOffline}** offline`;

	const final = template
		.replace('{{time}}', new Date().toISOString())
		.replace('{{pdsSummary}}', pdsSummary)
		.replace('{{labelerSummary}}', labelerSummary)
		.replace(PDS_3P_TABLE, pds3pTable)
		.replace(PDS_BSKY_TABLE, pdsBskyTable)
		.replace(LABELER_3P_RE, labeler3pTable)
		.replace(LABELER_BSKY_RE, labelerBskyTable);

	await writeFile(RESULT_FILE, final);
	console.log(`[markdown] wrote to ${RESULT_FILE}`);
};
