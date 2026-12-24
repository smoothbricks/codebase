/**
 * Shared time-boundary labels used by scheduling helpers.
 *
 * Kept in `@smoothbricks/time` because the labels themselves are pure time-domain
 * data and do not depend on runtime code.
 */

import type { Immutable } from '@smoothbricks/aspects';

export const TIME_BOUNDARIES: Immutable<
  readonly [
    'EOD',
    'EOW',
    'EOM',
    'EOQ',
    'EOY',
    'end of day',
    'end of week',
    'end of month',
    'end of quarter',
    'end of year',
  ]
> = ['EOD', 'EOW', 'EOM', 'EOQ', 'EOY', 'end of day', 'end of week', 'end of month', 'end of quarter', 'end of year'];

export type TimeBoundary = (typeof TIME_BOUNDARIES)[number];

/**
 * @checkfree
 * @establish Narrows a string to a member of TIME_BOUNDARIES via O(1) static jump table.
 */
export function isTimeBoundary(value: string): value is TimeBoundary {
  switch (value) {
    case 'EOD':
    case 'EOW':
    case 'EOM':
    case 'EOQ':
    case 'EOY':
    case 'end of day':
    case 'end of week':
    case 'end of month':
    case 'end of quarter':
    case 'end of year':
      return true;
    default:
      return false;
  }
}
