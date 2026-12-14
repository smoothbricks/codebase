import { expect, it } from 'bun:test';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '@smoothbricks/lmao/sqlite';
import { TRACE_DB_ARTIFACT_GLOB, TRACE_DB_ARTIFACT_GLOBS } from './ci-workflow.js';

it('uploads the trace sink from flat and layered packages without recursive node_modules/target walks', () => {
  expect(TRACE_DB_ARTIFACT_GLOBS).toEqual([
    `packages/*/${TRACE_DB_DIRECTORY}/${TRACE_DB_FILENAME}*`,
    `packages/*/*/${TRACE_DB_DIRECTORY}/${TRACE_DB_FILENAME}*`,
  ]);
  expect(TRACE_DB_ARTIFACT_GLOB).toBe(TRACE_DB_ARTIFACT_GLOBS.join('\n'));
});
