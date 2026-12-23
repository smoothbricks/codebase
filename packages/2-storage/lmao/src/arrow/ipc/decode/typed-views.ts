// Monomorphic inlineable TypedArray view builders over raw Arrow IPC body buffers
// (eliminates polymorphic `new ctor(...)` dispatch and intermediate `Uint8Array.subarray` allocations).
// Zero `node:*` imports.

function copySlice(body: Uint8Array, off: number, byteLen: number, needed: number): ArrayBuffer {
  const copy = new Uint8Array(needed);
  const avail = needed < byteLen ? needed : byteLen;
  copy.set(body.subarray(off, off + avail));
  return copy.buffer;
}

export function viewInt8At(body: Uint8Array, off: number, byteLen: number, count: number): Int8Array {
  if (byteLen >= count) {
    return new Int8Array(body.buffer, body.byteOffset + off, count);
  }
  return new Int8Array(copySlice(body, off, byteLen, count), 0, count);
}

export function viewInt16At(body: Uint8Array, off: number, byteLen: number, count: number): Int16Array {
  const needed = count * 2;
  const absOff = body.byteOffset + off;
  if ((absOff & 1) === 0 && byteLen >= needed) {
    return new Int16Array(body.buffer, absOff, count);
  }
  return new Int16Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewUint16At(body: Uint8Array, off: number, byteLen: number, count: number): Uint16Array {
  const needed = count * 2;
  const absOff = body.byteOffset + off;
  if ((absOff & 1) === 0 && byteLen >= needed) {
    return new Uint16Array(body.buffer, absOff, count);
  }
  return new Uint16Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewInt32At(body: Uint8Array, off: number, byteLen: number, count: number): Int32Array {
  const needed = count * 4;
  const absOff = body.byteOffset + off;
  if ((absOff & 3) === 0 && byteLen >= needed) {
    return new Int32Array(body.buffer, absOff, count);
  }
  return new Int32Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewUint32At(body: Uint8Array, off: number, byteLen: number, count: number): Uint32Array {
  const needed = count * 4;
  const absOff = body.byteOffset + off;
  if ((absOff & 3) === 0 && byteLen >= needed) {
    return new Uint32Array(body.buffer, absOff, count);
  }
  return new Uint32Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewFloat32At(body: Uint8Array, off: number, byteLen: number, count: number): Float32Array {
  const needed = count * 4;
  const absOff = body.byteOffset + off;
  if ((absOff & 3) === 0 && byteLen >= needed) {
    return new Float32Array(body.buffer, absOff, count);
  }
  return new Float32Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewFloat64At(body: Uint8Array, off: number, byteLen: number, count: number): Float64Array {
  const needed = count * 8;
  const absOff = body.byteOffset + off;
  if ((absOff & 7) === 0 && byteLen >= needed) {
    return new Float64Array(body.buffer, absOff, count);
  }
  return new Float64Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewBigInt64At(body: Uint8Array, off: number, byteLen: number, count: number): BigInt64Array {
  const needed = count * 8;
  const absOff = body.byteOffset + off;
  if ((absOff & 7) === 0 && byteLen >= needed) {
    return new BigInt64Array(body.buffer, absOff, count);
  }
  return new BigInt64Array(copySlice(body, off, byteLen, needed), 0, count);
}

export function viewBigUint64At(body: Uint8Array, off: number, byteLen: number, count: number): BigUint64Array {
  const needed = count * 8;
  const absOff = body.byteOffset + off;
  if ((absOff & 7) === 0 && byteLen >= needed) {
    return new BigUint64Array(body.buffer, absOff, count);
  }
  return new BigUint64Array(copySlice(body, off, byteLen, needed), 0, count);
}
