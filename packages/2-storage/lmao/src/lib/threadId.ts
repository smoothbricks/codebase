import type { CheckFree } from '@smoothbricks/aspects';
/**
 * Thread ID - Process-level unique identifier for distributed span identification.
 *
 * @module threadId
 */

//#region smoo/lmao!n/spanbuffer-layout.thread-id
export const THREAD_ID_BYTES = 8;

let threadIdBytes: Uint8Array | null = null;
let threadIdBigInt: bigint | null = null;

function initThreadId(): Uint8Array {
  const bytes = new Uint8Array(THREAD_ID_BYTES);
  if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
    crypto.getRandomValues(bytes);
    threadIdBytes = bytes;
    threadIdBigInt =
      BigInt(bytes[0] ?? 0) |
      (BigInt(bytes[1] ?? 0) << 8n) |
      (BigInt(bytes[2] ?? 0) << 16n) |
      (BigInt(bytes[3] ?? 0) << 24n) |
      (BigInt(bytes[4] ?? 0) << 32n) |
      (BigInt(bytes[5] ?? 0) << 40n) |
      (BigInt(bytes[6] ?? 0) << 48n) |
      (BigInt(bytes[7] ?? 0) << 56n);
    return bytes;
  }

  throw new Error(
    'crypto.getRandomValues is not available. ' +
      'For React Native, install and import "react-native-get-random-values" before using this library.',
  );
}

/** @checkfree */
export function copyThreadIdTo(dest: Uint8Array, offset: number): void {
  dest.set(threadIdBytes ?? initThreadId(), offset);
}

/** @checkfree */
export function getThreadId(): CheckFree<bigint> {
  if (threadIdBigInt === null) initThreadId();
  return threadIdBigInt ?? 0n;
}

/** @checkfree */
export function writeThreadIdToUint64Array(dest: BigUint64Array, index: number): void {
  if (threadIdBigInt === null) initThreadId();
  dest[index] = threadIdBigInt ?? 0n;
}
//#endregion smoo/lmao!n/spanbuffer-layout.thread-id

/** @internal */
/** @checkfree */
export function _resetThreadId(): void {
  threadIdBytes = null;
  threadIdBigInt = null;
}
