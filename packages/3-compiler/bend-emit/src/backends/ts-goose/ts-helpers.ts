// TypeScript runtime helper emitters for 48-bit Safe-Nat and 32-bit unsigned U32 operations.
import { type NatBinOp, type NatUnOp, rtId, type U32Op } from '../../phases/ir.js';

export function tsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, ex: string): string {
  let o = `${ex}function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `${ex}function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `${ex}function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `${ex}function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `${ex}function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${ex}function ${rtId('nat_prefix_xor')}(a: number): number { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('nat_sub')}(a: number, b: number): number { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 2 ** 48)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('nat_div')}(a: number, b: number): number { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('nat_mod')}(a: number, b: number): number { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${ex}function ${rtId('nat_min')}(a: number, b: number): number { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${ex}function ${rtId('nat_max')}(a: number, b: number): number { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('nat_bit_and')}(a: number, b: number): number { return Number(BigInt(a) & BigInt(b)); }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('nat_bit_or')}(a: number, b: number): number { return Number(BigInt(a) | BigInt(b)); }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('nat_bit_xor')}(a: number, b: number): number { return Number(BigInt(a) ^ BigInt(b)); }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = BigInt(a) << BigInt(b); if (r >= (1n << 48n)) throw new Error("Nat past 2^48"); return Number(r); }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('nat_shr')}(a: number, b: number): number { return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b)); }\n`;
  if (ops.has('pow'))
    o += `${ex}function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 2 ** 48)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 2 ** 48)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `${ex}function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('nat_popcount')}(a: number): number { let x = BigInt(a); let c = 0; while (x !== 0n) { x &= x - 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `${ex}function ${rtId('nat_ctz_z0')}(a: number): number { if (a === 0) return 0; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `${ex}function ${rtId('nat_ctz_z64')}(a: number): number { if (a === 0) return 64; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `${ex}function ${rtId('nat_bit_len')}(a: number): number { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('nat_log2')}(a: number): number { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

export function tsU32Helpers(ops: ReadonlySet<U32Op>, ex: string): string {
  let o = '';
  if (ops.has('add'))
    o += `${ex}function ${rtId('u32_add')}(a: number, b: number): number { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('u32_sub')}(a: number, b: number): number { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('u32_mul')}(a: number, b: number): number { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('u32_div')}(a: number, b: number): number { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('u32_mod')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('u32_bit_and')}(a: number, b: number): number { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('u32_bit_or')}(a: number, b: number): number { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('u32_bit_xor')}(a: number, b: number): number { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${ex}function ${rtId('u32_min')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${ex}function ${rtId('u32_max')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${ex}function ${rtId('u32_inc')}(a: number): number { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${ex}function ${rtId('u32_not')}(a: number): number { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${ex}function ${rtId('u32_shl1')}(a: number): number { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${ex}function ${rtId('u32_shr1')}(a: number): number { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('u32_shl')}(a: number, n: number): number { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('u32_shr')}(a: number, n: number): number { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${ex}function ${rtId('u32_to_nat')}(a: number): number { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${ex}function ${rtId('u32_from_nat')}(n: number): number { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('u32_popcount')}(a: number): number { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${ex}function ${rtId('u32_ctz')}(a: number): number { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('u32_log2')}(a: number): number { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}
