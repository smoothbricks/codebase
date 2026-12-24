import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * Branded type for sorted arrays.
 *
 * Ensures sorting happens at most once (skipping V8 TimSort in O(N) single-pass check
 * when already monotonic) and the type system enforces it.
 * Used for Arrow dictionary columns that require sorted values (enum, category).
 */

//#region smoo/lmao!n/arrow-tree-walker-sort
declare const sortedArrayBrand: unique symbol;

/** Branded type for arrays that have been sorted */
export type SortedArray<T> = readonly T[] & { readonly [sortedArrayBrand]: true };

/** @checkfree */
function brandSortedArray<T>(arr: T[]): NoThrow<CheckFree<Steady<SortedArray<T>>>>;
function brandSortedArray<T>(arr: T[]): readonly T[] {
  return arr;
}

/**
 * Sort an array in-place and return it as a branded SortedArray.
 * Skips `.sort(compare)` in O(N) single-pass check if `arr` is already ordered under `compare`.
 *
 * @param arr - Array to sort (mutated in-place)
 * @param compare - Comparison function
 */
/** @checkfree */
export function sortInPlace<T>(arr: T[], compare: (a: T, b: T) => number): SortedArray<T> {
  const n: Int32 = arr.length | 0;
  if (n <= 1) {
    return brandSortedArray(arr);
  }
  let alreadyOrdered = true;
  for (let i: Int32 = 1; i < n; i = (i + 1) | 0) {
    const prev = arr[(i - 1) | 0];
    const curr = arr[i];
    if (prev !== undefined && curr !== undefined && compare(prev, curr) > 0) {
      alreadyOrdered = false;
      break;
    }
  }
  if (!alreadyOrdered) {
    arr.sort(compare);
  }
  return brandSortedArray(arr);
}

/**
 * String comparison function for sorting.
 */
/** @checkfree */
export function compareStrings(a: string, b: string): NoThrow<CheckFree<Steady<Int32>>> {
  return a < b ? -1 : a > b ? 1 : 0;
}
//#endregion smoo/lmao!n/arrow-tree-walker-sort
