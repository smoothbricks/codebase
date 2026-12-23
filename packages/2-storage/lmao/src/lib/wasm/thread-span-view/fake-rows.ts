/**
 * Zero-allocation 4-slot inline scalar (`_r2.._r5`) + dense array (`6..1029`) +
 * lazy `Map` fallback tracker mapping virtual `SpanBuffer` log indices (`>= 2`)
 * to physical `ThreadSpanBuffer` store rows.
 *
 * Spans logging up to 4 entries (`fakeIndex` `2..5`) allocate zero JS arrays
 * and zero `Map` instances.
 */

import { NO_ROW } from '../threadSpanBuffer.js';
import { SPAN_REFUSED, SPAN_RELEASED, type ThreadSpanState } from './scope-and-cells.js';

/** Sentinel marking an unmapped inline fake-row slot (distinct from `NO_ROW = -1`). */
export const UNMAPPED_FAKE_ROW = -2;

/** First fake index stored in `_fakeRows` (`_fakeRows[fakeIndex - DENSE_FAKE_BASE]`). */
const DENSE_FAKE_BASE = 6;

/** Upper bound for flat dense SMI `_fakeRows` array before sparse Map fallback. */
const MAX_DENSE_FAKE_INDEX = 1030;

/** Structural slice of {@link ThreadSpanView} mutated by fake-row helpers. */
export interface FakeRowHost {
  readonly state: ThreadSpanState;
  _lastFake: number;
  _lastFakeRow: number;
  _r2: number;
  _r3: number;
  _r4: number;
  _r5: number;
  _fakeRows: (number | undefined)[] | undefined;
  _fakeToReal: Map<number, number> | undefined;
}

export function materializeFakeToReal(host: FakeRowHost): Map<number, number> {
  let map = host._fakeToReal;
  if (map === undefined) {
    map = new Map<number, number>();
    if (host._r2 !== UNMAPPED_FAKE_ROW) {
      map.set(2, host._r2);
      host._r2 = UNMAPPED_FAKE_ROW;
    }
    if (host._r3 !== UNMAPPED_FAKE_ROW) {
      map.set(3, host._r3);
      host._r3 = UNMAPPED_FAKE_ROW;
    }
    if (host._r4 !== UNMAPPED_FAKE_ROW) {
      map.set(4, host._r4);
      host._r4 = UNMAPPED_FAKE_ROW;
    }
    if (host._r5 !== UNMAPPED_FAKE_ROW) {
      map.set(5, host._r5);
      host._r5 = UNMAPPED_FAKE_ROW;
    }
    const rows = host._fakeRows;
    if (rows !== undefined) {
      for (let i = 0; i < rows.length; i += 1) {
        const r = rows[i];
        if (r !== undefined) map.set(i + DENSE_FAKE_BASE, r);
      }
      host._fakeRows = undefined;
    }
    host._fakeToReal = map;
  }
  return map;
}

export function hasMappedFakeRow(host: FakeRowHost, fakeIndex: number): boolean {
  if (fakeIndex === host._lastFake) return true;
  if (fakeIndex <= 5) {
    if (fakeIndex === 2) return host._r2 !== UNMAPPED_FAKE_ROW;
    if (fakeIndex === 3) return host._r3 !== UNMAPPED_FAKE_ROW;
    if (fakeIndex === 4) return host._r4 !== UNMAPPED_FAKE_ROW;
    if (fakeIndex === 5) return host._r5 !== UNMAPPED_FAKE_ROW;
    return false;
  }
  const rows = host._fakeRows;
  if (rows !== undefined && fakeIndex < MAX_DENSE_FAKE_INDEX) {
    return rows[fakeIndex - DENSE_FAKE_BASE] !== undefined;
  }
  return host._fakeToReal !== undefined && host._fakeToReal.has(fakeIndex);
}

export function recordMappedFakeRow(host: FakeRowHost, fakeIndex: number, row: number): void {
  const map = host._fakeToReal;
  if (map !== undefined) {
    map.set(fakeIndex, row);
    host._lastFake = fakeIndex;
    host._lastFakeRow = row;
    return;
  }
  const prevFake = host._lastFake;
  if (fakeIndex >= prevFake) {
    if (fakeIndex <= 5 && fakeIndex >= 2) {
      if (fakeIndex === 2) host._r2 = row;
      else if (fakeIndex === 3) host._r3 = row;
      else if (fakeIndex === 4) host._r4 = row;
      else host._r5 = row;
      host._lastFake = fakeIndex;
      host._lastFakeRow = row;
      return;
    }
    if (fakeIndex >= DENSE_FAKE_BASE && fakeIndex < MAX_DENSE_FAKE_INDEX) {
      let rows = host._fakeRows;
      if (rows === undefined) {
        rows = [];
        host._fakeRows = rows;
      }
      rows[fakeIndex - DENSE_FAKE_BASE] = row;
      host._lastFake = fakeIndex;
      host._lastFakeRow = row;
      return;
    }
  }
  materializeFakeToReal(host).set(fakeIndex, row);
  host._lastFake = fakeIndex;
  host._lastFakeRow = row;
}

export function invalidateMappedFakeRows(host: FakeRowHost): void {
  if (host._lastFake >= 0) host._lastFakeRow = NO_ROW;
  if (host._r2 !== UNMAPPED_FAKE_ROW) host._r2 = NO_ROW;
  if (host._r3 !== UNMAPPED_FAKE_ROW) host._r3 = NO_ROW;
  if (host._r4 !== UNMAPPED_FAKE_ROW) host._r4 = NO_ROW;
  if (host._r5 !== UNMAPPED_FAKE_ROW) host._r5 = NO_ROW;
  const rows = host._fakeRows;
  if (rows !== undefined) {
    host._lastFake = -1;
    for (let i = 0; i < rows.length; i += 1) {
      if (rows[i] !== undefined) rows[i] = NO_ROW;
    }
  }
  const map = host._fakeToReal;
  if (map !== undefined) {
    host._lastFake = -1;
    for (const index of map.keys()) map.set(index, NO_ROW);
  }
}

export function resolveMappedFakeRow(host: FakeRowHost, index: number): number {
  if (index <= 5 && index >= 2) {
    const r = index === 2 ? host._r2 : index === 3 ? host._r3 : index === 4 ? host._r4 : host._r5;
    if (r !== UNMAPPED_FAKE_ROW) return r;
  } else if (index >= DENSE_FAKE_BASE) {
    const rows = host._fakeRows;
    if (rows !== undefined && index < MAX_DENSE_FAKE_INDEX) {
      const r = rows[index - DENSE_FAKE_BASE];
      if (r !== undefined) return r;
    }
  }
  const row = host._fakeToReal?.get(index);
  if (row !== undefined) return row;
  if (host.state === SPAN_REFUSED || host.state === SPAN_RELEASED) return NO_ROW;
  throw new Error(`log row ${index} has no row in the thread store yet`);
}
