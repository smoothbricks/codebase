/**
 * Named, greppable, typed conversion functions between timestamp precision domains.
 *
 * These replace the 122+ inline arithmetic conversion sites scattered across
 * platform runtimes, and EventLog backends.
 */

import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import { EpochMicros, EpochMillis, EpochNanos } from './types.js';

/**
 * Floored division: the unit an instant lies in. Bigint `/` truncates toward zero, which before the epoch names the
 * unit after the instant.
 */
/** @checkfree */
function floorDiv(value: bigint, unit: bigint): CheckFree<Steady<bigint>> {
  const quotient = value / unit;
  return value % unit < 0n ? quotient - 1n : quotient;
}
/** Convert EpochMillis to EpochMicros: millis * 1000 */
/** @checkfree */
export function epochMillisToMicros(ms: EpochMillis): CheckFree<Steady<EpochMicros>> {
  return EpochMicros(BigInt(ms) * 1000n);
}

/** Convert EpochMicros to EpochMillis: the millisecond the instant lies in (floors, before the epoch too) */
/** @checkfree */
export function epochMicrosToMillis(us: EpochMicros): CheckFree<Steady<EpochMillis>> {
  return EpochMillis(Number(floorDiv(us, 1000n)));
}

/** Convert Date to EpochMicros */
/** @checkfree */
export function dateToMicros(d: Date): CheckFree<Steady<EpochMicros>> {
  return EpochMicros(BigInt(d.getTime()) * 1000n);
}

/** Convert Date to EpochMillis */
/** @checkfree */
export function dateToMillis(d: Date): NoThrow<CheckFree<Steady<EpochMillis>>> {
  return EpochMillis(d.getTime());
}

/** Convert EpochMicros to Date */
/** @checkfree */
export function microsToDate(us: EpochMicros): CheckFree<Date> {
  return new Date(Number(floorDiv(us, 1000n)));
}

/** Convert EpochMillis to Date */
/** @checkfree */
export function millisToDate(ms: EpochMillis): NoThrow<CheckFree<Date>> {
  return new Date(ms);
}

/** Current time as EpochMicros -- replaces `BigInt(Date.now()) * 1000n` */
/** @checkfree */
export function nowMicros(): CheckFree<Steady<EpochMicros>> {
  return EpochMicros(BigInt(Date.now()) * 1000n);
}

/** Current time as EpochMillis -- replaces bare `Date.now()` for timestamps */
/** @checkfree */
export function nowMillis(): NoThrow<CheckFree<Steady<EpochMillis>>> {
  return EpochMillis(Date.now());
}

/** Convert EpochMicros to ISO date string (YYYY-MM-DD) -- replaces duplicated accountingDateFromTimestamp */
/** @checkfree */
export function microsToISODate(us: EpochMicros): CheckFree<string> {
  return microsToDate(us).toISOString().slice(0, 10);
}

/** Convert EpochMicros to a full ISO-8601 timestamp — display edge only. */
/** @checkfree */
export function microsToISOString(us: EpochMicros): CheckFree<string> {
  return microsToDate(us).toISOString();
}

/** Convert EpochMillis to EpochNanos: millis * 1_000_000 */
/** @checkfree */
export function epochMillisToNanos(ms: EpochMillis): CheckFree<Steady<EpochNanos>> {
  return EpochNanos(BigInt(ms) * 1_000_000n);
}

/** Convert EpochMicros to EpochNanos: micros * 1000 */
/** @checkfree */
export function epochMicrosToNanos(us: EpochMicros): NoThrow<CheckFree<Steady<EpochNanos>>> {
  return EpochNanos(us * 1000n);
}

/** Convert EpochNanos to EpochMicros: the microsecond the instant lies in (floors) */
/** @checkfree */
export function epochNanosToMicros(ns: EpochNanos): CheckFree<Steady<EpochMicros>> {
  return EpochMicros(floorDiv(ns, 1000n));
}

/** Convert EpochNanos to EpochMillis: the millisecond the instant lies in (floors) */
/** @checkfree */
export function epochNanosToMillis(ns: EpochNanos): CheckFree<Steady<EpochMillis>> {
  return EpochMillis(Number(floorDiv(ns, 1_000_000n)));
}

/** Convert Date to EpochNanos */
/** @checkfree */
export function dateToNanos(d: Date): CheckFree<Steady<EpochNanos>> {
  return EpochNanos(BigInt(d.getTime()) * 1_000_000n);
}

/** Convert EpochNanos to Date: the millisecond the instant lies in (floors) */
/** @checkfree */
export function nanosToDate(ns: EpochNanos): CheckFree<Date> {
  return new Date(Number(floorDiv(ns, 1_000_000n)));
}

/** Current time as EpochNanos, at the wall clock's millisecond resolution */
/** @checkfree */
export function nowNanos(): CheckFree<Steady<EpochNanos>> {
  return EpochNanos(BigInt(Date.now()) * 1_000_000n);
}

/** Convert EpochNanos to ISO date string (YYYY-MM-DD) */
/** @checkfree */
export function nanosToISODate(ns: EpochNanos): CheckFree<string> {
  return nanosToDate(ns).toISOString().slice(0, 10);
}

/** Convert EpochNanos to an RFC 3339 instant with all nine fraction digits, so the text names the instant exactly. */
/** @checkfree */
export function nanosToISOString(ns: EpochNanos): CheckFree<string> {
  const seconds = floorDiv(ns, 1_000_000_000n);
  const fraction = (ns - seconds * 1_000_000_000n).toString().padStart(9, '0');
  return `${new Date(Number(seconds) * 1000).toISOString().slice(0, 19)}.${fraction}Z`;
}
