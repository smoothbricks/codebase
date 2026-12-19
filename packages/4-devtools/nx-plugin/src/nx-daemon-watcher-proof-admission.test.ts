import { expect, it } from 'bun:test';
import { answersFromFiles, needsWatcherProof } from 'nx/src/daemon/server/file-watching/watcher-proof-admission.js';

/**
 * Guards which daemon requests wait for a watcher probe (`patches/nx@24.1.1.patch`,
 * `daemon/server/file-watching/watcher-proof-admission.js`; `patches/README.md`, "A stopped watcher stream is never
 * served from"). A command's first request answered from the workspace's files proves the stream current, so the
 * command sees every write made before it; a request made inside a daemon operation already current, by a plugin
 * worker or by code the daemon runs, nests in it and makes none (a probe per worker connection cost every isolated graph
 * plugin a round trip through the stream, and a sync generator's own probe, lost under load, stopped its daemon).
 */

//#region smoo/cowshed!n/nx-daemon-stays-on
it('proves the stream for the first file-state request of a command, never for a nested request, a proven connection or a request that reads no files', () => {
  for (const [name, payload, proven, probes] of [
    ['a command glob, first on its connection', { type: 'GLOB' }, false, true],
    ['a command graph request, first on its connection', { type: 'REQUEST_PROJECT_GRAPH' }, false, true],
    ['a later request on a proven connection', { type: 'GLOB' }, true, false],
    ['a nested glob, from a plugin worker or from the daemon itself', { type: 'GLOB', nested: true }, false, false],
    ['liveness', { type: 'PING' }, false, false],
    ['shutdown', { type: 'REQUEST_SHUTDOWN' }, false, false],
    ['a file-watcher subscription', { type: 'REGISTER_FILE_WATCHER' }, false, false],
  ] as const) {
    expect(needsWatcherProof(payload, proven), name).toBe(probes);
  }
  expect(answersFromFiles({ type: 'HASH_TASKS' })).toBe(true);
});
//#endregion smoo/cowshed!n/nx-daemon-stays-on
