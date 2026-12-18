import { describe, expect, it } from 'bun:test';
import { posix } from 'node:path';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../trace-db-path.js';

describe('the trace sink directory', () => {
  const directories = TRACE_DB_DIRECTORY.split('/');

  it('sits where project walkers and file watchers never descend, so SQLite sidecars cannot perturb a compile', () => {
    expect(directories[0]).toBe('.cache');
    expect(posix.isAbsolute(TRACE_DB_DIRECTORY)).toBe(false);
  });

  it('is per-checkout tool state in a directory of its own, never the build-output directory or inside node_modules', () => {
    // A workspace manager holds exactly `.cache/lmao` as build state; `.cache/` itself holds
    // declared build outputs, which stay with the source.
    expect(directories).toEqual(['.cache', 'lmao']);
  });

  it('names one file, so every package directory under it holds one sink and its sidecars', () => {
    expect(TRACE_DB_FILENAME).toBe('trace-results.db');
  });
});
