/**
 * Monomorphic spanSync0 and sync-first Promise-returning span0..span8 execution helpers.
 *
 * Modularized into:
 * - `async-execution-0-4.ts`: `runSpanSync0` and `runSpan0..runSpan4`
 * - `async-execution-5-8.ts`: `runSpan5..runSpan8`
 */

export { runSpan0, runSpan1, runSpan2, runSpan3, runSpan4, runSpanSync0 } from './async-execution-0-4.js';
export { runSpan5, runSpan6, runSpan7, runSpan8 } from './async-execution-5-8.js';
