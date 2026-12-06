import { readEntityDir } from '../src/io.ts';
import { generateMarkdown } from '../src/output/markdown.ts';
import { labelerSchema, pdsSchema } from '../src/state.ts';

const [pdses, labelers] = await Promise.all([
	readEntityDir('pdses', pdsSchema),
	readEntityDir('labelers', labelerSchema),
]);

await generateMarkdown(pdses, labelers);
