import { expect, it } from 'bun:test';
import { defineLogSchema, defineOpContext } from '../../../../index.js';
import { initTraceTestRun } from '../../bun-harness.js';

/** A traced Bun run that configures SQLite output without naming a sink, then leaves its working directory. */
initTraceTestRun(defineOpContext({ logSchema: defineLogSchema({}) }), { sqlite: {} });

it('runs traced and moves the working directory', () => {
  process.chdir('/');
  expect(process.cwd()).toBe('/');
});
