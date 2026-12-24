/**
 * Civil time-boundary computation in the EpochMicros domain.
 *
 * Calendar/TZ math uses Date and cached `Intl.DateTimeFormat#format` internally so the entire
 * module compiles 100% statically under `scriptc --tier static-only --strict`.
 */

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { dateToMicros, dateToNanos, microsToDate, nanosToDate } from './conversions.js';
import type { TimeBoundary } from './time-boundaries.js';
import type { EpochMicros, EpochNanos } from './types.js';

type NormalizedBoundary = 'EOD' | 'EOW' | 'EOM' | 'EOQ' | 'EOY';
type LocalDateTime = Acyclic<{
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
}>;

const MAX_CACHED_TIMEZONES: Int32 = 64;
const tzFormatterCache = new Map<string, Intl.DateTimeFormat>();

function getTzFormatter(timezone: string): Intl.DateTimeFormat {
  const hit = tzFormatterCache.get(timezone);
  if (hit !== undefined) return hit;
  const created = new Intl.DateTimeFormat('en-CA', {
    timeZone: timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  if (tzFormatterCache.size >= MAX_CACHED_TIMEZONES) {
    tzFormatterCache.clear();
  }
  tzFormatterCache.set(timezone, created);
  return created;
}

/** @checkfree */
function parseEnCaDateTime(formatted: string): NoThrow<CheckFree<LocalDateTime>> {
  const n: Int32 = formatted.length;
  let i: Int32 = 0;
  let year: Int32 = 0;
  let month: Int32 = 0;
  let day: Int32 = 0;
  let rawHour: Int32 = 0;
  let minute: Int32 = 0;
  for (let field: Int32 = 0; field < 5; field = (field + 1) | 0) {
    while (i < n) {
      const d: Int32 = (formatted.charCodeAt(i) - 0x30) | 0;
      if (d >= 0 && d <= 9) break;
      i = (i + 1) | 0;
    }
    let acc: Int32 = 0;
    while (i < n) {
      const d: Int32 = (formatted.charCodeAt(i) - 0x30) | 0;
      if (d < 0 || d > 9) break;
      acc = (Math.imul(acc, 10) + d) | 0;
      i = (i + 1) | 0;
    }
    if (field === 0) year = acc;
    else if (field === 1) month = acc;
    else if (field === 2) day = acc;
    else if (field === 3) rawHour = acc;
    else minute = acc;
  }
  return {
    year,
    month,
    day,
    hour: rawHour === 24 ? 0 : rawHour,
    minute,
  };
}

/** @checkfree */
function normalize(boundary: TimeBoundary): NoThrow<CheckFree<Steady<NormalizedBoundary>>> {
  switch (boundary) {
    case 'EOD':
    case 'end of day':
      return 'EOD';
    case 'EOW':
    case 'end of week':
      return 'EOW';
    case 'EOM':
    case 'end of month':
      return 'EOM';
    case 'EOQ':
    case 'end of quarter':
      return 'EOQ';
    default:
      return 'EOY';
  }
}

/** @checkfree */
function setEndOfDayUTC(date: Date): CheckFree<Date> {
  const d = new Date(date);
  d.setUTCHours(23, 59, 59, 999);
  return d;
}

/** @checkfree */
function computeUTC(now: Date, boundary: NormalizedBoundary): CheckFree<Date> {
  const year = now.getUTCFullYear();
  const month = now.getUTCMonth();

  switch (boundary) {
    case 'EOD': {
      return setEndOfDayUTC(now);
    }

    case 'EOW': {
      const day = now.getUTCDay();
      const daysUntilSunday = day === 0 ? 0 : 7 - day;
      const sunday = new Date(now);
      sunday.setUTCDate(now.getUTCDate() + daysUntilSunday);
      return setEndOfDayUTC(sunday);
    }

    case 'EOM': {
      const lastDay = new Date(Date.UTC(year, month + 1, 0));
      return setEndOfDayUTC(lastDay);
    }

    case 'EOQ': {
      const quarterEndMonth = ((month / 3) | 0) * 3 + 2;
      const lastDay = new Date(Date.UTC(year, quarterEndMonth + 1, 0));
      return setEndOfDayUTC(lastDay);
    }

    case 'EOY': {
      const dec31 = new Date(Date.UTC(year, 11, 31));
      return setEndOfDayUTC(dec31);
    }
  }
}

function getLocalComponents(now: Date, formatter: Intl.DateTimeFormat): LocalDateTime {
  return parseEnCaDateTime(formatter.format(now));
}

function localToUTC(
  year: Int32,
  month: Int32,
  day: Int32,
  hour: Int32,
  minute: Int32,
  second: Int32,
  ms: Int32,
  formatter: Intl.DateTimeFormat,
): Date {
  const guessMs = Date.UTC(year, month - 1, day, hour, minute, second, ms);
  const guessLocal = getLocalComponents(new Date(guessMs), formatter);
  const guessLocalAsUtcMs = Date.UTC(
    guessLocal.year,
    guessLocal.month - 1,
    guessLocal.day,
    guessLocal.hour,
    guessLocal.minute,
    second,
    ms,
  );
  return new Date(guessMs + (guessMs - guessLocalAsUtcMs));
}

function computeWithTimezone(now: Date, boundary: NormalizedBoundary, timezone: string): Date {
  const formatter = getTzFormatter(timezone);
  const local = getLocalComponents(now, formatter);

  let targetYear: Int32 = local.year | 0;
  let targetMonth: Int32 = local.month | 0;
  let targetDay: Int32 = local.day | 0;

  switch (boundary) {
    case 'EOD': {
      break;
    }

    case 'EOW': {
      const localDate = new Date(Date.UTC(targetYear, targetMonth - 1, targetDay, 12, 0, 0));
      const dayOfWeek: Int32 = localDate.getUTCDay() | 0;
      const daysUntilSunday: Int32 = dayOfWeek === 0 ? 0 : (7 - dayOfWeek) | 0;
      targetDay = (targetDay + daysUntilSunday) | 0;
      const normalized = new Date(Date.UTC(targetYear, targetMonth - 1, targetDay));
      targetYear = normalized.getUTCFullYear() | 0;
      targetMonth = (normalized.getUTCMonth() + 1) | 0;
      targetDay = normalized.getUTCDate() | 0;
      break;
    }

    case 'EOM': {
      const lastDay = new Date(Date.UTC(targetYear, targetMonth, 0));
      targetDay = lastDay.getUTCDate() | 0;
      break;
    }

    case 'EOQ': {
      const m0: Int32 = (targetMonth - 1) | 0;
      const quarterEndMonth: Int32 = (((m0 / 3) | 0) * 3 + 2) | 0;
      const lastDay = new Date(Date.UTC(targetYear, quarterEndMonth + 1, 0));
      targetMonth = (quarterEndMonth + 1) | 0;
      targetDay = lastDay.getUTCDate() | 0;
      break;
    }

    case 'EOY': {
      targetMonth = 12;
      targetDay = 31;
      break;
    }
  }

  return localToUTC(targetYear, targetMonth, targetDay, 23, 59, 59, 999, formatter);
}

/**
 * Compute an absolute EpochMicros for a civil time boundary.
 *
 * @param now - Current time in epoch microseconds
 * @param boundary - EOD / EOW / EOM / EOQ / EOY or long forms
 * @param timezone - Optional IANA timezone. UTC if omitted.
 */
/** @checkfree */
export function computeTimeBoundary(
  now: EpochMicros,
  boundary: TimeBoundary,
  timezone?: string,
): CheckFree<EpochMicros> {
  return dateToMicros(boundaryDate(microsToDate(now), boundary, timezone));
}

/**
 * Compute an absolute EpochNanos for a civil time boundary.
 *
 * @param now - Current time in epoch nanoseconds
 * @param boundary - EOD / EOW / EOM / EOQ / EOY or long forms
 * @param timezone - Optional IANA timezone. UTC if omitted.
 */
/** @checkfree */
export function computeTimeBoundaryNanos(
  now: EpochNanos,
  boundary: TimeBoundary,
  timezone?: string,
): CheckFree<EpochNanos> {
  return dateToNanos(boundaryDate(nanosToDate(now), boundary, timezone));
}

function boundaryDate(civil: Date, boundary: TimeBoundary, timezone?: string): Date {
  const normalized = normalize(boundary);
  return timezone ? computeWithTimezone(civil, normalized, timezone) : computeUTC(civil, normalized);
}
