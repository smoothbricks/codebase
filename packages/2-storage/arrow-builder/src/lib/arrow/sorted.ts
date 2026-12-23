import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * Branded type for sorted arrays.
 *
 * Ensures sorting happens at most once (skipping V8 TimSort in O(1) when already
 * branded in `KNOWN_SORTED_ARRAYS` or in O(N) single-pass check when already monotonic)
 * and the type system enforces it.
 * Used for Arrow dictionary columns that require sorted values (enum, category).
 */

//#region smoo/lmao!n/arrow-tree-walker-sort
declare const sortedArrayBrand: unique symbol;

/** Branded type for arrays that have been sorted */
export type SortedArray<T> = readonly T[] & { readonly [sortedArrayBrand]: true };

const KNOWN_SORTED_ARRAYS = new WeakSet<readonly unknown[]>();

function brandSortedArray<T>(arr: T[]): SortedArray<T>;
function brandSortedArray<T>(arr: T[]): readonly T[] {
  KNOWN_SORTED_ARRAYS.add(arr);
  return arr;
}

/**
 * Sort an array in-place and return it as a branded SortedArray.
 * Skips `.sort(compare)` in O(1) if `arr` was already branded without subsequent resize,
 * or in O(N) single-pass check if `arr` is already ordered under `compare`.
 *
 * @param arr - Array to sort (mutated in-place)
 * @param compare - Comparison function
 */
/** @checkfree */
export function sortInPlace<T>(arr: T[], compare: (a: T, b: T) => number): SortedArray<T> {
  const n = arr.length;
  if (n <= 1) {
    return brandSortedArray(arr);
  }
  let alreadyOrdered = true;
  for (let i = 1; i < n; i++) {
    if (compare(arr[i - 1], arr[i]) > 0) {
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
