// Runtime Nat & U32 arithmetic/bitwise prelude generators for STS and TS emitted modules.
import type { CheckFree } from '@smoothbricks/aspects';
import { type NatBinOp, type NatUnOp, rtId, type U32Op } from '../ir.js';
import type { StsNatRepr } from './types-and-helpers.js';

/** @checkfree */
export function stsNatHelpers(
  ops: ReadonlySet<NatBinOp | NatUnOp>,
  natRepr: StsNatRepr,
  isSts: boolean,
  hasAspects = false,
): CheckFree<string> {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const i32Decl = isSts ? ': Int32' : '';
  const ret = (t: string): string => (isSts ? `NoThrow<CheckFree<${t}>>` : t);
  let o = '';
  if (natRepr === 'u32') {
    const rU = ret(u32T);
    if (ops.has('add') || ops.has('double'))
      o += `${cf}function ${rtId('nat_add')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
    if (ops.has('double'))
      o += `${cf}function ${rtId('nat_double')}(a: ${u32T}): ${rU} { return ((a >>> 0) << 1) >>> 0; }\n`;
    if (ops.has('tri'))
      o += `${cf}function ${rtId('nat_tri')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; return (((x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1)) >>> 0); }\n`;
    if (ops.has('sum_sq'))
      o += `${cf}function ${rtId('nat_sum_sq')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t${i32Decl} = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, ((x << 1) - 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('tetra'))
      o += `${cf}function ${rtId('nat_tetra')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t${i32Decl} = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, (x + 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('prefix_xor'))
      o += `${cf}function ${rtId('nat_prefix_xor')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const r${i32Decl} = x & 3; return (r === 0 ? 0 : r === 1 ? (x - 1) >>> 0 : r === 2 ? 1 : x) >>> 0; }\n`;
    if (ops.has('sub'))
      o += `${cf}function ${rtId('nat_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x > y ? ((x - y) >>> 0) : 0; }\n`;
    if (ops.has('mul'))
      o += `${cf}function ${rtId('nat_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
    if (ops.has('div'))
      o += isSts
        ? `${cf}function ${rtId('nat_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const den: Int32 = b | 0; if (den === 0) return 0; let rem: Int32 = a | 0; if ((rem >>> 0) < (den >>> 0)) return 0; let sh: Int32 = (Math.clz32(den) - Math.clz32(rem)) | 0; let d: Int32 = den << sh; let q: Int32 = 0; while (sh >= 0) { if ((rem >>> 0) >= (d >>> 0)) { rem = (rem - d) | 0; q = (q | (1 << sh)) | 0; } d = d >>> 1; sh = (sh - 1) | 0; } return q >>> 0; }\n`
        : `${cf}function ${rtId('nat_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
    if (ops.has('mod'))
      o += `${cf}function ${rtId('nat_mod')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
    if (ops.has('min'))
      o += `${cf}function ${rtId('nat_min')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
    if (ops.has('max'))
      o += `${cf}function ${rtId('nat_max')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
    if (ops.has('bit_and'))
      o += `${cf}function ${rtId('nat_bit_and')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
    if (ops.has('bit_or'))
      o += `${cf}function ${rtId('nat_bit_or')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
    if (ops.has('bit_xor'))
      o += `${cf}function ${rtId('nat_bit_xor')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
    if (ops.has('shl'))
      o += `${cf}function ${rtId('nat_shl')}(a: ${u32T}, b: ${u32T}): ${rU} { const n = b >>> 0; return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
    if (ops.has('shr'))
      o += `${cf}function ${rtId('nat_shr')}(a: ${u32T}, b: ${u32T}): ${rU} { const n = b >>> 0; return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
    if (ops.has('pow'))
      o += `${cf}function ${rtId('nat_pow')}(a: ${u32T}, b: ${u32T}): ${rU} { let base: ${u32T} = a >>> 0; let exp: ${u32T} = b >>> 0; if (exp === 0 || base === 1) return 1; if (base === 0 || ((base & 1) === 0 && exp >= 32)) return 0; let res: ${u32T} = 1; while (exp > 0) { if ((exp & 1) !== 0) res = Math.imul(res | 0, base | 0) >>> 0; exp = exp >>> 1; if (exp > 0) base = Math.imul(base | 0, base | 0) >>> 0; } return res; }\n`;
    if (ops.has('geom'))
      o += `${cf}function ${rtId('nat_geom')}(a: ${u32T}, b: ${u32T}): ${rU} { const k: ${u32T} = a >>> 0; let exp: ${u32T} = b >>> 0; if (exp === 0) return 0; if (k === 0) return 1; if (k === 1) return exp; if (k === 2) return exp >= 32 ? 4294967295 : (((1 << exp) - 1) >>> 0); let acc: ${u32T} = 0; let bsum: ${u32T} = 1; let bpow: ${u32T} = k; while (exp > 0) { if ((exp & 1) !== 0) acc = ((Math.imul(acc | 0, bpow | 0) >>> 0) + bsum) >>> 0; exp = exp >>> 1; if (exp > 0) { bsum = Math.imul(bsum | 0, (1 + bpow) | 0) >>> 0; bpow = Math.imul(bpow | 0, bpow | 0) >>> 0; } } return acc; }\n`;
    if (ops.has('popcount'))
      o += isSts
        ? `${cf}function ${rtId('nat_popcount')}(a: ${u32T}): ${rU} { let x: Int32 = a | 0; x = (x - ((x >>> 1) & 0x55555555)) | 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) | 0; return (Math.imul((x + (x >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24); }\n`
        : `${cf}function ${rtId('nat_popcount')}(a: ${u32T}): ${rU} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
    if (ops.has('ctz_z0'))
      o += isSts
        ? `${cf}function ${rtId('nat_ctz_z0')}(a: ${u32T}): ${rU} { const x: Int32 = a | 0; return x === 0 ? 0 : ((31 - Math.clz32(x & (-x | 0))) | 0); }\n`
        : `${cf}function ${rtId('nat_ctz_z0')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('ctz_z64'))
      o += isSts
        ? `${cf}function ${rtId('nat_ctz_z64')}(a: ${u32T}): ${rU} { const x: Int32 = a | 0; return x === 0 ? 64 : ((31 - Math.clz32(x & (-x | 0))) | 0); }\n`
        : `${cf}function ${rtId('nat_ctz_z64')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 64 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('bit_len'))
      o += isSts
        ? `${cf}function ${rtId('nat_bit_len')}(a: ${u32T}): ${rU} { return (32 - Math.clz32(a | 0)) | 0; }\n`
        : `${cf}function ${rtId('nat_bit_len')}(a: ${u32T}): ${rU} { return (32 - Math.clz32(a >>> 0)) >>> 0; }\n`;
    if (ops.has('log2'))
      o += isSts
        ? `${cf}function ${rtId('nat_log2')}(a: ${u32T}): ${rU} { const x: Int32 = a | 0; return x === 0 ? 0 : ((31 - Math.clz32(x)) | 0); }\n`
        : `${cf}function ${rtId('nat_log2')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : ((31 - Math.clz32(x)) >>> 0); }\n`;
    return o;
  }
  const rawBrandTy = 'number & NonNegative & BitWidth<48>';
  const cfBrandTy = hasAspects ? `Steady<${rawBrandTy}>` : rawBrandTy;
  const fnN = (name: string, params: string, body: string, isCf: boolean): string => {
    const fn = rtId(name);
    if (!isSts) return `function ${fn}(${params}): number { ${body} }\n`;
    if (isCf) {
      return (
        `/** @checkfree @establish NonNegative, BitWidth(48) */\n` +
        `function ${fn}(${params}): NoThrow<CheckFree<${cfBrandTy}>>;\n` +
        `/** @checkfree */\n` +
        `function ${fn}(${params}): NoThrow<CheckFree<number>> { ${body} }\n`
      );
    }
    return (
      `/** @establish NonNegative, BitWidth(48) */\n` +
      `function ${fn}(${params}): ${rawBrandTy};\n` +
      `function ${fn}(${params}): number { ${body} }\n`
    );
  };
  if (ops.has('add') || ops.has('double'))
    o += fnN(
      'nat_add',
      'a: number, b: number',
      'const s = a + b; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); return s;',
      false,
    );
  if (ops.has('double')) o += fnN('nat_double', 'a: number', `return ${rtId('nat_add')}(a, a);`, false);
  if (ops.has('tri'))
    o += fnN(
      'nat_tri',
      'a: number',
      'if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2;',
      false,
    );
  if (ops.has('sum_sq'))
    o += fnN(
      'nat_sum_sq',
      'a: number',
      'if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3);',
      false,
    );
  if (ops.has('tetra'))
    o += fnN(
      'nat_tetra',
      'a: number',
      'if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3);',
      false,
    );
  if (ops.has('prefix_xor'))
    o += fnN(
      'nat_prefix_xor',
      'a: number',
      'if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a;',
      true,
    );
  if (ops.has('sub')) o += fnN('nat_sub', 'a: number, b: number', 'return a > b ? a - b : 0;', true);
  if (ops.has('mul'))
    o += fnN(
      'nat_mul',
      'a: number, b: number',
      'const p = a * b; if (!(p < 281474976710656)) throw new Error("Nat past 2^48"); return p;',
      false,
    );
  if (ops.has('div')) o += fnN('nat_div', 'a: number, b: number', 'return b === 0 ? 0 : Math.floor(a / b);', true);
  if (ops.has('mod')) o += fnN('nat_mod', 'a: number, b: number', 'return b === 0 ? a : a % b;', true);
  if (ops.has('min')) o += fnN('nat_min', 'a: number, b: number', 'return a < b ? a : b;', true);
  if (ops.has('max')) o += fnN('nat_max', 'a: number, b: number', 'return a < b ? b : a;', true);
  if (ops.has('bit_and'))
    o += fnN(
      'nat_bit_and',
      'a: number, b: number',
      'const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi & bHi) >>> 0) * 16777216) + ((aLo & bLo) >>> 0);',
      true,
    );
  if (ops.has('bit_or'))
    o += fnN(
      'nat_bit_or',
      'a: number, b: number',
      'const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi | bHi) >>> 0) * 16777216) + ((aLo | bLo) >>> 0);',
      true,
    );
  if (ops.has('bit_xor'))
    o += fnN(
      'nat_bit_xor',
      'a: number, b: number',
      'const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi ^ bHi) >>> 0) * 16777216) + ((aLo ^ bLo) >>> 0);',
      true,
    );
  if (ops.has('shl'))
    o += fnN(
      'nat_shl',
      'a: number, b: number',
      'if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = a * (2 ** b); if (!(r < 281474976710656)) throw new Error("Nat past 2^48"); return r;',
      false,
    );
  if (ops.has('shr'))
    o += fnN('nat_shr', 'a: number, b: number', 'return b >= 48 ? 0 : Math.floor(a / (2 ** b));', true);
  if (ops.has('pow'))
    o += fnN(
      'nat_pow',
      'a: number, b: number',
      'if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 281474976710656)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 281474976710656)) throw new Error("Nat past 2^48"); }',
      false,
    );
  if (ops.has('geom'))
    o += fnN(
      'nat_geom',
      'a: number, b: number',
      'if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); } return s;',
      false,
    );
  if (ops.has('popcount'))
    o +=
      fnN(
        'nat_pop24',
        'v: number',
        'let x = v >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24);',
        true,
      ) +
      fnN(
        'nat_popcount',
        'a: number',
        `return ${rtId('nat_pop24')}(a % 16777216) + ${rtId('nat_pop24')}(Math.floor(a / 16777216));`,
        true,
      );
  if (ops.has('ctz_z0'))
    o += fnN(
      'nat_ctz_z0',
      'a: number',
      'if (a === 0) return 0; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0));',
      true,
    );
  if (ops.has('ctz_z64'))
    o += fnN(
      'nat_ctz_z64',
      'a: number',
      'if (a === 0) return 64; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0));',
      true,
    );
  if (ops.has('bit_len'))
    o += fnN(
      'nat_bit_len',
      'a: number',
      'if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0);',
      true,
    );
  if (ops.has('log2'))
    o += fnN(
      'nat_log2',
      'a: number',
      'if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0);',
      true,
    );
  return o;
}

/** @checkfree */
export function stsU32Helpers(
  ops: ReadonlySet<U32Op>,
  natRepr: StsNatRepr,
  usedDivMod: {
    readonly div: boolean;
    readonly divNz: boolean;
    readonly mod: boolean;
    readonly modNz: boolean;
  },
  isSts: boolean,
): CheckFree<string> {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const natTy = natRepr === 'u32' ? u32T : 'number';
  const ret = (t: string): string => (isSts ? `NoThrow<CheckFree<${t}>>` : t);
  const rU = ret(u32T);
  const rN = ret(natTy);
  const i32DivBody =
    'let rem: Int32 = a | 0; if ((rem >>> 0) < (den >>> 0)) return 0; let sh: Int32 = (Math.clz32(den) - Math.clz32(rem)) | 0; let d: Int32 = den << sh; let q: Int32 = 0; while (sh >= 0) { if ((rem >>> 0) >= (d >>> 0)) { rem = (rem - d) | 0; q = (q | (1 << sh)) | 0; } d = d >>> 1; sh = (sh - 1) | 0; } return q >>> 0;';
  let o = '';
  if (ops.has('add'))
    o += `${cf}function ${rtId('u32_add')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('u32_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${cf}function ${rtId('u32_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (usedDivMod.div)
    o += isSts
      ? `${cf}function ${rtId('u32_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const den: Int32 = b | 0; if (den === 0) return 0; ${i32DivBody} }\n`
      : `${cf}function ${rtId('u32_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (usedDivMod.divNz)
    o += isSts
      ? `${cf}function ${rtId('u32_div_nz')}(a: ${u32T}, b: ${u32T}): ${rU} { const den: Int32 = b | 0; ${i32DivBody} }\n`
      : `${cf}function ${rtId('u32_div_nz')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.floor((a >>> 0) / (b >>> 0)) >>> 0; }\n`;
  if (usedDivMod.mod)
    o += `${cf}function ${rtId('u32_mod')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (usedDivMod.modNz)
    o += `${cf}function ${rtId('u32_mod_nz')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) % (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${cf}function ${rtId('u32_bit_and')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${cf}function ${rtId('u32_bit_or')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${cf}function ${rtId('u32_bit_xor')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${cf}function ${rtId('u32_min')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${cf}function ${rtId('u32_max')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${cf}function ${rtId('u32_inc')}(a: ${u32T}): ${rU} { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${cf}function ${rtId('u32_not')}(a: ${u32T}): ${rU} { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${cf}function ${rtId('u32_shl1')}(a: ${u32T}): ${rU} { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${cf}function ${rtId('u32_shr1')}(a: ${u32T}): ${rU} { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${cf}function ${rtId('u32_shl')}(a: ${u32T}, n: ${natTy}): ${rU} { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${cf}function ${rtId('u32_shr')}(a: ${u32T}, n: ${natTy}): ${rU} { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${cf}function ${rtId('u32_to_nat')}(a: ${u32T}): ${rN} { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${cf}function ${rtId('u32_from_nat')}(n: ${natTy}): ${rU} { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += isSts
      ? `${cf}function ${rtId('u32_popcount')}(a: ${u32T}): ${rN} { let x: Int32 = a | 0; x = (x - ((x >>> 1) & 0x55555555)) | 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) | 0; return (Math.imul((x + (x >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24); }\n`
      : `${cf}function ${rtId('u32_popcount')}(a: ${u32T}): ${rN} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += isSts
      ? `${cf}function ${rtId('u32_ctz')}(a: ${u32T}): ${rN} { const x: Int32 = a | 0; return x === 0 ? 32 : ((31 - Math.clz32(x & (-x | 0))) | 0); }\n`
      : `${cf}function ${rtId('u32_ctz')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += isSts
      ? `${cf}function ${rtId('u32_log2')}(a: ${u32T}): ${rN} { const x: Int32 = a | 0; return x === 0 ? 0 : ((31 - Math.clz32(x)) | 0); }\n`
      : `${cf}function ${rtId('u32_log2')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}
