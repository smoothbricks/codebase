// Strictly monomorphic TypedArray dictionary-index bounds validators with O(1) range elision,
// single-branch unsigned two's-complement range checks, and deferred validity-bit verification.
// Zero `node:*` imports.

function isRowValid(validity: Uint8Array | null, r: number): boolean {
  return validity === null || ((validity[r >>> 3] | 0) & (1 << (r & 7))) !== 0;
}

export function checkUint8DictBounds(
  vals: Uint8Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0 || dictLen >= 256) return -1;
  for (let r = 0; r < length; r += 1) {
    if ((vals[r] | 0) >= dictLen && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}

export function checkUint16DictBounds(
  vals: Uint16Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0 || dictLen >= 65536) return -1;
  for (let r = 0; r < length; r += 1) {
    if ((vals[r] | 0) >= dictLen && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}

export function checkUint32DictBounds(
  vals: Uint32Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0) return -1;
  if (dictLen <= 0) {
    for (let r = 0; r < length; r += 1) {
      if (isRowValid(validity, r)) return r;
    }
    return -1;
  }
  const dl = dictLen >>> 0;
  for (let r = 0; r < length; r += 1) {
    if (vals[r] >>> 0 >= dl && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}

export function checkInt8DictBounds(
  vals: Int8Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0) return -1;
  if (dictLen <= 0) {
    for (let r = 0; r < length; r += 1) {
      if (isRowValid(validity, r)) return r;
    }
    return -1;
  }
  const dl = dictLen >>> 0;
  for (let r = 0; r < length; r += 1) {
    if ((vals[r] | 0) >>> 0 >= dl && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}

export function checkInt16DictBounds(
  vals: Int16Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0) return -1;
  if (dictLen <= 0) {
    for (let r = 0; r < length; r += 1) {
      if (isRowValid(validity, r)) return r;
    }
    return -1;
  }
  const dl = dictLen >>> 0;
  for (let r = 0; r < length; r += 1) {
    if ((vals[r] | 0) >>> 0 >= dl && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}

export function checkInt32DictBounds(
  vals: Int32Array,
  validity: Uint8Array | null,
  length: number,
  dictLen: number,
): number {
  if (length === 0) return -1;
  if (dictLen <= 0) {
    for (let r = 0; r < length; r += 1) {
      if (isRowValid(validity, r)) return r;
    }
    return -1;
  }
  const dl = dictLen >>> 0;
  for (let r = 0; r < length; r += 1) {
    if ((vals[r] | 0) >>> 0 >= dl && isRowValid(validity, r)) {
      return r;
    }
  }
  return -1;
}
