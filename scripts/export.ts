import { readEntityDir } from '../src/io.ts';
import { generateExport } from '../src/output/export.ts';
import { identitySchema, labelerSchema, pdsSchema } from '../src/state.ts';

const [pdses, labelers, identities] = await Promise.all([
	readEntityDir('pdses', pdsSchema),
	readEntityDir('labelers', labelerSchema),
	readEntityDir('identities', identitySchema),
]);

await generateExport(pdses, labelers, identities);
