import { expect, it } from 'bun:test';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '@smoothbricks/lmao/sqlite';
import { TRACE_DB_ARTIFACT_GLOB, TRACE_DB_ARTIFACT_GLOBS } from './ci-workflow.js';

it('uploads every package sink from the checkout sink directory without recursive node_modules/target walks', () => {
  expect(TRACE_DB_ARTIFACT_GLOBS).toEqual([`${TRACE_DB_DIRECTORY}/**/${TRACE_DB_FILENAME}*`]);
  expect(TRACE_DB_ARTIFACT_GLOB).toBe(TRACE_DB_ARTIFACT_GLOBS.join('\n'));
});
