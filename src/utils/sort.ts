/**
 * sort map entries by key in code unit order, which stays stable across locales.
 *
 * @param map map to sort (not mutated)
 * @returns sorted entries
 */
export const sortedEntries = <T>(map: ReadonlyMap<string, T>): [string, T][] => {
	return Array.from(map).toSorted((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
};
