/** Shared capacity-ratchet thresholds read by both runtimes. */
/** Minimum spans needed before tuning decisions */
export const MIN_SPANS_FOR_TUNING = 10;

/** Grow capacity when utilization exceeds this (150% = regularly overflowing) */
export const GROW_THRESHOLD = 1.5;

/** Shrink capacity when utilization falls below this (50% = wasting space) */
export const SHRINK_THRESHOLD = 0.5;

/** Minimum capacity (must be power of 2, >= 8 for alignment) */
export const MIN_CAPACITY = 8;

/** Maximum capacity (must be power of 2) */
export const MAX_CAPACITY = 1024;
