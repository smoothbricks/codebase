import { expect, it } from 'bun:test';
import {
  changedBefore,
  filterHoldsBytes,
  ignoreFileStale,
  latestChange,
} from 'nx/src/daemon/server/ignore-filter-verdict.js';

/**
 * Guards the ignore-file stop of `patches/nx@24.1.1.patch` (`daemon/server/ignore-filter-verdict.js`, judged by
 * `restart-checks.js`; `patches/README.md`, "Event-driven daemon validity"). Nx 24's watch reads its ignore rules once,
 * as it starts and before its scan, so a change to an ignore file needs a new daemon unless the watch's filter already
 * holds the file's bytes. Nx 23.2.1 stopped on every ignore-file event, so a same-bytes rewrite (a checkout, a
 * formatter) cut every client off mid-batch; and a file rewritten between the watch's read and the scan shows no change
 * in Nx 24's content-filtered batches, so the filter would keep rules the file no longer holds.
 */

//#region smoo/cowshed!n/nx-daemon-stays-on
it('orders a change after the filter read by the later of ctime and mtime, and counts a gone path as changed', () => {
  const readFrom = 1_000n;
  for (const [stamp, unchanged] of [
    [{ ctimeNs: 900n, mtimeNs: 800n }, true],
    [{ ctimeNs: 800n, mtimeNs: 900n }, true],
    // A rename over the file or a chmod moves only its ctime.
    [{ ctimeNs: 1_100n, mtimeNs: 900n }, false],
    [{ ctimeNs: 900n, mtimeNs: 1_100n }, false],
    // The same tick as the read is not before it.
    [{ ctimeNs: 1_000n, mtimeNs: 900n }, false],
    [undefined, false],
  ] as const) {
    expect(
      changedBefore(stamp, readFrom),
      JSON.stringify(stamp, (_, v) => (typeof v === 'bigint' ? `${v}` : v)),
    ).toBe(unchanged);
  }
  expect(latestChange({ ctimeNs: 7n, mtimeNs: 9n })).toBe(9n);
});

it('keeps an applied ignore-file change when the filter holds its bytes, and stops for any other', () => {
  for (const [name, file, holds] of [
    // Unchanged since the read: an adopted archive's stale table hash only needs correcting.
    ['unchanged since the read', { unchangedSinceRead: true, readHash: undefined, currentHash: 'disk' }, true],
    [
      'an explicit update with the bytes the filter read',
      { unchangedSinceRead: false, readHash: 'a', currentHash: 'a' },
      true,
    ],
    ['new bytes', { unchangedSinceRead: false, readHash: 'a', currentHash: 'b' }, false],
    ['a file the filter never read', { unchangedSinceRead: false, readHash: undefined, currentHash: 'b' }, false],
    ['a read file that is gone', { unchangedSinceRead: false, readHash: 'a', currentHash: null }, false],
  ] as const) {
    expect(filterHoldsBytes(file), name).toBe(holds);
  }
});

it('stops for a watch event naming an ignore file the filter may not hold, and serves on for one it holds', () => {
  for (const [name, file, stale] of [
    ['a same-bytes rewrite of a read file', { readHash: 'a', currentHash: 'a', tracked: true }, false],
    ['new bytes in a read file', { readHash: 'a', currentHash: 'b', tracked: true }, true],
    ['a read file deleted', { readHash: 'a', currentHash: null, tracked: false }, true],
    // Rewritten after the watch read its rules and before the daemon hashed it: never read, but a workspace file.
    [
      'a tracked file the filter is not known to have read',
      { readHash: undefined, currentHash: null, tracked: true },
      true,
    ],
    ['an ignore file under an ignored directory', { readHash: undefined, currentHash: null, tracked: false }, false],
  ] as const) {
    expect(ignoreFileStale(file), name).toBe(stale);
  }
});
//#endregion smoo/cowshed!n/nx-daemon-stays-on
