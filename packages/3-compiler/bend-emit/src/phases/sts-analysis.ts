// Scoped TypeScript (STS) & proven-kernel TS range bounds, NoThrow analysis, and ternary operand hoisting.
import { simplifyLinearNatExpr } from './canonical-superopt.js';
import type { AdtTagPredRule, NullaryAdtEqRule } from './interproc-superopt.js';
import {
  children,
  countRawVarUsesExpr,
  type Expr,
  type Fn,
  MAX_SAFE_NAT,
  NAT,
  type NatBinOp,
  type NatUnOp,
  type Param,
  rtId,
  type Stmt,
  substExpr,
  type Ty,
  tyName,
  U32,
  type U32Op,
  withChildren,
} from './ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from './loop-superopt.js';

export type StsNatRepr = 'u32' | 'u64' | 'f64';

export interface StsCondInlineRule {
  readonly params: readonly Param[];
  readonly scrutIdx: number;
  readonly trueExpr: Expr;
  readonly falseExpr: Expr;
}

export interface StsExprInlineRule {
  readonly params: readonly Param[];
  readonly bodyExpr: Expr;
}

export interface StsUsedHelpers {
  readonly natOps: Set<NatBinOp | NatUnOp>;
  readonly u32Ops: Set<U32Op>;
  div: boolean;
  divNz: boolean;
  mod: boolean;
  modNz: boolean;
  readonly appendEls: Map<string, Ty>;
  usesMaxSafeNat: boolean;
  readonly zeroCtorSingletons?: Map<
    string,
    { readonly constName: string; readonly adtName: string; readonly ctorName: string }
  >;
  readonly constListSingletons?: Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>;
}

export interface StsEmitCtx {
  readonly isSts: boolean;
  readonly natRepr: StsNatRepr;
  readonly nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly tagPredRules?: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqRules?: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly u32VarMap: ReadonlyMap<string, string>;
  readonly knownU32Vars: ReadonlySet<string>;
  readonly varMaxBounds: ReadonlyMap<string, number>;
  readonly letEnv: ReadonlyMap<string, Expr>;
  readonly used: StsUsedHelpers;
}

export function stsTy(t: Ty, ctx: Pick<StsEmitCtx, 'natRepr' | 'isSts'>): string {
  const u32Name = ctx.isSts ? 'UInt32' : 'number';
  switch (t.k) {
    case 'nat':
      return ctx.natRepr === 'u32' ? u32Name : ctx.natRepr === 'u64' ? 'bigint' : 'number';
    case 'u32':
      return u32Name;
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${stsTy(t.el, ctx)}>`;
    case 'adt':
      return tyName(t);
  }
}

export function stsAmbientTypes(scriptcTypesImport: string, aspectsImport?: string): string {
  const aspectDecls =
    aspectsImport !== undefined
      ? `import type { AspectMarker, BoundedInt as _AspectsBoundedInt, CheckFree, NonEscaping as _AspectsNonEscaping, NonZero as _AspectsNonZero } from ${JSON.stringify(aspectsImport)};\n` +
        'export type { CheckFree };\n' +
        'export type BoundedInt<Min extends number, Max extends number> = AspectMarker<_AspectsBoundedInt<Min, Max>>;\n' +
        'export type NonZero = AspectMarker<_AspectsNonZero>;\n' +
        'export type NonEscaping = AspectMarker<_AspectsNonEscaping>;\n'
      : 'declare const ASPECT_BRAND: unique symbol;\n' +
        'export type CheckFree<T> = T;\n' +
        'export type BoundedInt<Min extends number, Max extends number> = { readonly [ASPECT_BRAND]: { readonly BoundedInt: readonly [Min, Max] } };\n' +
        'export type NonZero = { readonly [ASPECT_BRAND]: { readonly NonZero: true } };\n' +
        'export type NonEscaping = { readonly [ASPECT_BRAND]: { readonly NonEscaping: true } };\n';
  return (
    `import type { Int32, NoThrow } from ${JSON.stringify(scriptcTypesImport)};\n` +
    'export type { Int32, NoThrow };\n' +
    aspectDecls +
    'export type UInt32 = number & { readonly __uint32?: true };\n'
  );
}

export function stsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, natRepr: StsNatRepr, isSts: boolean): string {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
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
      o += `${cf}function ${rtId('nat_sum_sq')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, ((x << 1) - 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('tetra'))
      o += `${cf}function ${rtId('nat_tetra')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, (x + 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('prefix_xor'))
      o += `${cf}function ${rtId('nat_prefix_xor')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const r = x & 3; return (r === 0 ? 0 : r === 1 ? (x - 1) >>> 0 : r === 2 ? 1 : x) >>> 0; }\n`;
    if (ops.has('sub'))
      o += `${cf}function ${rtId('nat_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x > y ? ((x - y) >>> 0) : 0; }\n`;
    if (ops.has('mul'))
      o += `${cf}function ${rtId('nat_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
    if (ops.has('div'))
      o += `${cf}function ${rtId('nat_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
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
      o += `${cf}function ${rtId('nat_popcount')}(a: ${u32T}): ${rU} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
    if (ops.has('ctz_z0'))
      o += `${cf}function ${rtId('nat_ctz_z0')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('ctz_z64'))
      o += `${cf}function ${rtId('nat_ctz_z64')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 64 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('bit_len'))
      o += `${cf}function ${rtId('nat_bit_len')}(a: ${u32T}): ${rU} { return (32 - Math.clz32(a >>> 0)) >>> 0; }\n`;
    if (ops.has('log2'))
      o += `${cf}function ${rtId('nat_log2')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : ((31 - Math.clz32(x)) >>> 0); }\n`;
    return o;
  }
  const rN = ret('number');
  if (ops.has('add') || ops.has('double'))
    o += `function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${cf}function ${rtId('nat_prefix_xor')}(a: number): ${rN} { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('nat_sub')}(a: number, b: number): ${rN} { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 281474976710656)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${cf}function ${rtId('nat_div')}(a: number, b: number): ${rN} { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${cf}function ${rtId('nat_mod')}(a: number, b: number): ${rN} { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${cf}function ${rtId('nat_min')}(a: number, b: number): ${rN} { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${cf}function ${rtId('nat_max')}(a: number, b: number): ${rN} { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${cf}function ${rtId('nat_bit_and')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi & bHi) >>> 0) * 16777216) + ((aLo & bLo) >>> 0); }\n`;
  if (ops.has('bit_or'))
    o += `${cf}function ${rtId('nat_bit_or')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi | bHi) >>> 0) * 16777216) + ((aLo | bLo) >>> 0); }\n`;
  if (ops.has('bit_xor'))
    o += `${cf}function ${rtId('nat_bit_xor')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi ^ bHi) >>> 0) * 16777216) + ((aLo ^ bLo) >>> 0); }\n`;
  if (ops.has('shl'))
    o += `function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = a * (2 ** b); if (!(r < 281474976710656)) throw new Error("Nat past 2^48"); return r; }\n`;
  if (ops.has('shr'))
    o += `${cf}function ${rtId('nat_shr')}(a: number, b: number): ${rN} { return b >= 48 ? 0 : Math.floor(a / (2 ** b)); }\n`;
  if (ops.has('pow'))
    o += `function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 281474976710656)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 281474976710656)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${cf}function ${rtId('nat_pop24')}(v: number): ${rN} { let x = v >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n${cf}function ${rtId('nat_popcount')}(a: number): ${rN} { return ${rtId('nat_pop24')}(a % 16777216) + ${rtId('nat_pop24')}(Math.floor(a / 16777216)); }\n`;
  if (ops.has('ctz_z0'))
    o += `${cf}function ${rtId('nat_ctz_z0')}(a: number): ${rN} { if (a === 0) return 0; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0)); }\n`;
  if (ops.has('ctz_z64'))
    o += `${cf}function ${rtId('nat_ctz_z64')}(a: number): ${rN} { if (a === 0) return 64; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0)); }\n`;
  if (ops.has('bit_len'))
    o += `${cf}function ${rtId('nat_bit_len')}(a: number): ${rN} { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${cf}function ${rtId('nat_log2')}(a: number): ${rN} { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

export function stsU32Helpers(
  ops: ReadonlySet<U32Op>,
  natRepr: StsNatRepr,
  usedDivMod: { readonly div: boolean; readonly divNz: boolean; readonly mod: boolean; readonly modNz: boolean },
  isSts: boolean,
): string {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const nzU32T = isSts ? 'UInt32 & NonZero' : 'number';
  const natTy = natRepr === 'u32' ? u32T : 'number';
  const ret = (t: string): string => (isSts ? `NoThrow<CheckFree<${t}>>` : t);
  const rU = ret(u32T);
  const rN = ret(natTy);
  let o = '';
  if (ops.has('add'))
    o += `${cf}function ${rtId('u32_add')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('u32_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${cf}function ${rtId('u32_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (usedDivMod.div)
    o += `${cf}function ${rtId('u32_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (usedDivMod.divNz)
    o += `${cf}function ${rtId('u32_div_nz')}(a: ${u32T}, b: ${nzU32T}): ${rU} { return Math.floor((a >>> 0) / (b >>> 0)) >>> 0; }\n`;
  if (usedDivMod.mod)
    o += `${cf}function ${rtId('u32_mod')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (usedDivMod.modNz)
    o += `${cf}function ${rtId('u32_mod_nz')}(a: ${u32T}, b: ${nzU32T}): ${rU} { return ((a >>> 0) % (b >>> 0)) >>> 0; }\n`;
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
    o += `${cf}function ${rtId('u32_popcount')}(a: ${u32T}): ${rN} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${cf}function ${rtId('u32_ctz')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${cf}function ${rtId('u32_log2')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}

export function u32ModMaskExpr(e: Expr): string {
  if (e.k !== 'u32') return '';
  const divisor = e.v >>> 0;
  if (divisor === 0) return '';
  const shift = 31 - Math.clz32(divisor);
  return (1 << shift) >>> 0 === divisor ? String(divisor - 1) : '';
}

export function expandStsInlineCall(
  e: Expr,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): { readonly cond: Expr; readonly trueExpr: Expr; readonly falseExpr: Expr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, Expr>();
  for (let i = 0; i < rule.params.length; i++) {
    const param = rule.params[i];
    const arg = e.args[i];
    if (param !== undefined && arg !== undefined) subst.set(param.name, arg);
  }
  return {
    cond,
    trueExpr: substExpr(rule.trueExpr, subst),
    falseExpr: substExpr(rule.falseExpr, subst),
  };
}

export function isStsCheapAtom(e: Expr): boolean {
  return (
    e.k === 'var' ||
    e.k === 'nat' ||
    e.k === 'u32' ||
    e.k === 'bool' ||
    (e.k === 'u32tonat' && e.op === 'to_nat' && e.a.k === 'var') ||
    (e.k === 'u32fromnat' && e.a.k === 'var') ||
    (e.k === 'booltonat' && e.a.k === 'var')
  );
}

export function stsNatMaxBound(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): number {
  switch (e.k) {
    case 'nat':
      return e.v;
    case 'u32':
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32fromnat':
      return 0xffffffff;
    case 'booltonat':
      return 1;
    case 'var': {
      const known = varBounds.get(e.n);
      if (known !== undefined) return known;
      return e.ty.k === 'u32' ? 0xffffffff : MAX_SAFE_NAT;
    }
    case 'u32tonat':
      if (e.op === 'to_nat') return 0xffffffff;
      if (e.op === 'log2') return 31;
      return 32;
    case 'natun':
      if (e.op === 'double') return 2 * stsNatMaxBound(e.a, varBounds, condRules);
      if (e.op === 'tri') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : (ba * (ba - 1)) / 2;
      }
      if (e.op === 'sum_sq') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (2 * ba - 1)) / 6;
      }
      if (e.op === 'tetra') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (ba + 1)) / 6;
      }
      if (e.op === 'prefix_xor') {
        return stsNatMaxBound(e.a, varBounds, condRules);
      }
      if (e.op === 'popcount') return 48;
      if (e.op === 'ctz_z0') return 47;
      if (e.op === 'bit_len') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 0 ? 0 : Math.min(48, Math.floor(Math.log2(ba)) + 1);
      }
      if (e.op === 'log2') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : Math.min(47, Math.floor(Math.log2(ba)));
      }
      return 64;
    case 'natbin': {
      const ba = stsNatMaxBound(e.a, varBounds, condRules);
      const bb = stsNatMaxBound(e.b, varBounds, condRules);
      switch (e.op) {
        case 'add':
          return ba + bb;
        case 'sub':
          return ba;
        case 'mul':
          if (ba === 0 || bb === 0) return 0;
          return ba * bb;
        case 'min':
        case 'bit_and':
          return Math.min(ba, bb);
        case 'max':
          return Math.max(ba, bb);
        case 'div':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.floor(ba / e.b.v) : ba;
        case 'mod':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.min(ba, e.b.v - 1) : ba;
        case 'shr':
          return e.b.k === 'nat' ? (e.b.v >= 48 ? 0 : Math.floor(ba / 2 ** e.b.v)) : ba;
        case 'shl':
          if (ba === 0) return 0;
          return e.b.k === 'nat' && e.b.v < 48 ? ba * 2 ** e.b.v : Number.POSITIVE_INFINITY;
        case 'pow':
          if (bb === 0 || ba === 1) return 1;
          if (ba === 0) return 0;
          return bb <= 47 ? ba ** bb : Number.POSITIVE_INFINITY;
        case 'geom':
          if (bb === 0) return 0;
          if (ba === 0) return 1;
          if (ba === 1) return bb;
          return bb <= 48 ? (ba ** bb - 1) / (ba - 1) : Number.POSITIVE_INFINITY;
        case 'bit_or':
        case 'bit_xor':
          return ba <= 0xffffffff && bb <= 0xffffffff ? 0xffffffff : MAX_SAFE_NAT;
      }
    }
    case 'call': {
      const exp = expandStsInlineCall(e, condRules);
      if (exp !== null) {
        return Math.max(
          stsNatMaxBound(exp.trueExpr, varBounds, condRules),
          stsNatMaxBound(exp.falseExpr, varBounds, condRules),
        );
      }
      return MAX_SAFE_NAT;
    }
    default:
      return MAX_SAFE_NAT;
  }
}

export function stsNatSubtreeMayOverflow(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  const exp = expandStsInlineCall(e, condRules);
  if (exp !== null) {
    return (
      stsNatSubtreeMayOverflow(exp.cond, varBounds, condRules) ||
      stsNatSubtreeMayOverflow(exp.trueExpr, varBounds, condRules) ||
      stsNatSubtreeMayOverflow(exp.falseExpr, varBounds, condRules)
    );
  }
  if (e.k === 'natbin' && (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom')) {
    if (stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT) return true;
  }
  if (e.k === 'natun' && (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra')) {
    if (stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT) return true;
  }
  return children(e).some((c) => stsNatSubtreeMayOverflow(c, varBounds, condRules));
}

export function canSingleCheckMonotoneF64(
  root: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  if (stsNatMaxBound(root, varBounds, condRules) > Number.MAX_SAFE_INTEGER) return false;
  const check = (e: Expr): boolean => {
    if (!stsNatSubtreeMayOverflow(e, varBounds, condRules)) return true;
    if (e.k === 'natbin' && e.op === 'add') return check(e.a) && check(e.b);
    if (e.k === 'natun' && e.op === 'double') return check(e.a);
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 1) return check(e.b);
      if (e.b.k === 'nat' && e.b.v >= 1) return check(e.a);
    }
    return false;
  };
  return check(root);
}

export function canEvalModU32(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'booltonat':
    case 'var':
      return true;
    case 'u32tonat':
      return e.op === 'to_nat';
    case 'natun':
      return e.op === 'double' && canEvalModU32(e.a, varBounds, condRules);
    case 'natbin':
      if (e.op === 'add' || e.op === 'mul') {
        return canEvalModU32(e.a, varBounds, condRules) && canEvalModU32(e.b, varBounds, condRules);
      }
      if (
        e.op === 'min' ||
        e.op === 'max' ||
        e.op === 'sub' ||
        e.op === 'bit_and' ||
        e.op === 'bit_or' ||
        e.op === 'bit_xor'
      ) {
        return (
          stsNatMaxBound(e.a, varBounds, condRules) <= 0xffffffff &&
          stsNatMaxBound(e.b, varBounds, condRules) <= 0xffffffff &&
          canEvalModU32(e.a, varBounds, condRules) &&
          canEvalModU32(e.b, varBounds, condRules)
        );
      }
      if (e.op === 'shr' && e.b.k === 'nat' && e.b.v < 32) {
        return stsNatMaxBound(e.a, varBounds, condRules) <= 0xffffffff && canEvalModU32(e.a, varBounds, condRules);
      }
      return false;
    default:
      return false;
  }
}

export function isGuaranteedStsU32Expr(root: Expr, ctx: StsEmitCtx): boolean {
  const stack: Expr[] = [root];
  for (;;) {
    const cur = stack.pop();
    if (cur === undefined) break;
    switch (cur.k) {
      case 'u32':
      case 'u32bin':
      case 'u32un':
      case 'u32shift':
      case 'u32fromnat':
        break;
      case 'u32tonat':
        if (cur.op !== 'to_nat') return false;
        break;
      case 'nat':
        if (ctx.natRepr !== 'u32' && (cur.v < 0 || cur.v > 0xffffffff)) return false;
        break;
      case 'natbin':
      case 'natun':
        if (ctx.natRepr !== 'u32') return false;
        break;
      case 'var':
        if (!ctx.u32VarMap.has(cur.n) && !ctx.knownU32Vars.has(cur.n)) return false;
        break;
      case 'call': {
        const exp = expandStsInlineCall(cur, ctx.condRules);
        if (exp === null) return false;
        stack.push(exp.trueExpr, exp.falseExpr);
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

export function isPureStsArithExpr(e: Expr): boolean {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
      return true;
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return isPureStsArithExpr(e.a) && isPureStsArithExpr(e.b);
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return isPureStsArithExpr(e.a);
    default:
      return false;
  }
}

export function inlineStsPureScalarFns(fns: readonly Fn[]): Fn[] {
  let cur = [...fns];
  const rfStepFns = new Set<string>();
  for (const f of cur) {
    if (f.rightFold?.k === 'call') rfStepFns.add(f.rightFold.stepFn);
  }
  for (let pass = 0; pass < 3; pass++) {
    const rules = new Map<string, StsExprInlineRule>();
    for (const f of cur) {
      if (f.recursive || rfStepFns.has(f.name)) continue;
      if (f.ret.k !== 'nat' && f.ret.k !== 'u32') continue;
      if (f.params.some((p) => p.ty.k !== 'nat' && p.ty.k !== 'u32' && p.ty.k !== 'bool')) continue;
      if (f.body.k === 'ret' && isPureStsArithExpr(f.body.e)) {
        rules.set(f.name, { params: f.params, bodyExpr: f.body.e });
      }
    }
    if (rules.size === 0) break;
    const expandExpr = (e: Expr): Expr => {
      const stepped = withChildren(e, expandExpr);
      if (stepped.k !== 'call') return stepped;
      const rule = rules.get(stepped.f);
      if (rule === undefined || rule.params.length !== stepped.args.length) return stepped;
      const safe = rule.params.every((p, idx) => {
        const arg = stepped.args[idx];
        return countRawVarUsesExpr(rule.bodyExpr, p.name) <= 1 || (arg !== undefined && isStsCheapAtom(arg));
      });
      if (!safe) return stepped;
      const subst = new Map<string, Expr>();
      rule.params.forEach((p, idx) => {
        const arg = stepped.args[idx];
        if (arg !== undefined) subst.set(p.name, arg);
      });
      return simplifyLinearNatExpr(substExpr(rule.bodyExpr, subst));
    };
    const expandStmt = (s: Stmt): Stmt => {
      switch (s.k) {
        case 'ret':
          return { k: 'ret', e: simplifyLinearNatExpr(expandExpr(s.e)) };
        case 'let':
          return { ...s, e: simplifyLinearNatExpr(expandExpr(s.e)), body: expandStmt(s.body) };
        case 'unreachable':
          return s;
        case 'match':
          return {
            ...s,
            arms: s.arms.map((a) => ({ ...a, body: expandStmt(a.body) })),
            dflt: s.dflt !== null ? expandStmt(s.dflt) : null,
          };
      }
    };
    cur = cur.map((f) => ({ ...f, body: expandStmt(f.body) }));
  }
  return cur;
}

export function hoistStsTernaryOperands(f: Fn, condRules: ReadonlyMap<string, StsCondInlineRule>): Fn {
  let tempIdx = 0;
  const hoistInStrictExpr = (e: Expr, lets: { n: string; ty: Ty; e: Expr }[]): Expr => {
    if (e.k === 'call' && condRules.has(e.f)) {
      return e;
    }
    const stepped = withChildren(e, (ch) => hoistInStrictExpr(ch, lets));
    const isNatTernary =
      stepped.k === 'natbin' && (stepped.op === 'min' || stepped.op === 'max' || stepped.op === 'sub');
    const isU32Ternary = stepped.k === 'u32bin' && (stepped.op === 'min' || stepped.op === 'max');
    if (!isNatTernary && !isU32Ternary) return stepped;
    const elemTy: Ty = isU32Ternary ? U32 : NAT;
    let lhs = stepped.a;
    let rhs = stepped.b;
    if (!isStsCheapAtom(lhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: lhs });
      lhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    if (!isStsCheapAtom(rhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: rhs });
      rhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    return { ...stepped, a: lhs, b: rhs };
  };
  const wrapLets = (lets: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
    lets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
  const walkStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret': {
        if (f.tailRecursive && s.e.k === 'call' && s.e.f === f.name) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const args = s.e.args.map((a) => hoistInStrictExpr(a, lets));
          return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
        }
        if (f.rightFold !== undefined && matchRightFoldStep(s.e, f.name, f.rightFold) !== null) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const rfRecIdx = f.rightFold.recIdx;
          if (s.e.k === 'call') {
            const args = s.e.args.map((a, idx) =>
              idx === rfRecIdx && a.k === 'call'
                ? { ...a, args: a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(a, lets),
            );
            return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
          }
          if (s.e.k === 'natbin' || s.e.k === 'u32bin') {
            const a =
              rfRecIdx === 0 && s.e.a.k === 'call'
                ? { ...s.e.a, args: s.e.a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.a, lets);
            const b =
              rfRecIdx === 1 && s.e.b.k === 'call'
                ? { ...s.e.b, args: s.e.b.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.b, lets);
            return wrapLets(lets, { k: 'ret', e: { ...s.e, a, b } });
          }
        }
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const bodyExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { k: 'ret', e: bodyExpr });
      }
      case 'let': {
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const initExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { ...s, e: initExpr, body: walkStmt(s.body) });
      }
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: walkStmt(a.body) })),
          dflt: s.dflt !== null ? walkStmt(s.dflt) : null,
        };
    }
  };
  return { ...f, body: walkStmt(f.body) };
}

export function initialFnVarBounds(f: Fn): Map<string, number> {
  const bounds = new Map<string, number>();
  for (const param of f.params) {
    if (param.ty.k === 'u32') bounds.set(param.name, 0xffffffff);
    else if (param.ty.k === 'nat') bounds.set(param.name, MAX_SAFE_NAT);
  }
  return bounds;
}

export function isHeapAdtTy(t: Ty, nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>): boolean {
  return t.k === 'list' || (t.k === 'adt' && !nullaryAdts.has(tyName(t)));
}

export function computeNoThrowFns(
  fns: readonly Fn[],
  natRepr: StsNatRepr,
  nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  inlineBoolCalls?: ReadonlySet<string>,
): Set<string> {
  const noThrow = new Set<string>();
  const mayThrowExpr = (e: Expr, current: ReadonlySet<string>, varBounds: ReadonlyMap<string, number>): boolean => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      return (
        mayThrowExpr(exp.cond, current, varBounds) ||
        mayThrowExpr(exp.trueExpr, current, varBounds) ||
        mayThrowExpr(exp.falseExpr, current, varBounds)
      );
    }
    switch (e.k) {
      case 'natbin':
        if (
          natRepr !== 'u32' &&
          (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom') &&
          stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'natun':
        if (
          natRepr !== 'u32' &&
          (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra') &&
          stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds);
      case 'append':
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'call':
        if (!current.has(e.f) && !(inlineBoolCalls?.has(e.f) === true)) return true;
        return e.args.some((a) => mayThrowExpr(a, current, varBounds));
      default:
        return children(e).some((c) => mayThrowExpr(c, current, varBounds));
    }
  };
  const mayThrowStmt = (
    s: Stmt,
    current: ReadonlySet<string>,
    fnItem: Fn,
    isLoop: boolean,
    varBounds: ReadonlyMap<string, number>,
  ): boolean => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons' && mayThrowExpr(u.elem, current, varBounds)) return true;
          if (u.k === 'add') {
            if (u.scalarKind === 'nat' && natRepr !== 'u32') return true;
            if (mayThrowExpr(u.delta, current, varBounds)) return true;
          }
        }
        return step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds));
      }
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'ret': {
        if (isLoop && s.e.k === 'call' && s.e.f === fnItem.name) {
          return s.e.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === fnItem.name) {
          return mayThrowExpr(s.e.h, current, varBounds) || s.e.t.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === fnItem.name) {
          return mayThrowExpr(s.e.a, current, varBounds) || s.e.b.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, fnItem.name, fnItem.optionTrmc);
          if (step !== null) {
            return (
              mayThrowExpr(step.elem, current, varBounds) ||
              step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds))
            );
          }
        }
        return mayThrowExpr(s.e, current, varBounds);
      }
      case 'let': {
        if (mayThrowExpr(s.e, current, varBounds)) return true;
        const nextBounds = new Map(varBounds);
        if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
        else if (s.ty.k === 'nat')
          nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules)));
        return mayThrowStmt(s.body, current, fnItem, isLoop, nextBounds);
      }
      case 'match': {
        for (const a of s.arms) {
          if (mayThrowStmt(a.body, current, fnItem, isLoop, varBounds)) return true;
        }
        if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds)) return true;
        return false;
      }
    }
  };
  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (noThrow.has(f.name)) continue;
      const isLoop = f.tailRecursive || f.trmc === true || f.recordTrmc !== undefined || f.optionTrmc !== undefined;
      if (f.recursive && !isLoop) continue;
      if (f.params.some((p) => isHeapAdtTy(p.ty, nullaryAdts))) continue;
      if (!mayThrowStmt(f.body, noThrow, f, isLoop, initialFnVarBounds(f))) {
        noThrow.add(f.name);
        changed = true;
      }
    }
  }
  return noThrow;
}
