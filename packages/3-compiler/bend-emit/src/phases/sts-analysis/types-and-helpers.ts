// Scoped TypeScript (STS) & proven-kernel TS emit context types and checked runtime helpers.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import type { AdtTagPredRule, NullaryAdtEqRule } from '../interproc-superopt.js';
import {
  type AdtCtorFacts,
  type Expr,
  type NatBinOp,
  type NatUnOp,
  type Param,
  rtId,
  type Ty,
  tyName,
  type U32Op,
} from '../ir.js';
import type { StsGePairs } from './range-bounds/ge-relations.js';

export type StsNatRepr = 'u32' | 'u64' | 'f64';

export interface StsCondInlineRule extends Acyclic {
  readonly params: readonly Param[];
  readonly scrutIdx: number;
  readonly trueExpr: Expr;
  readonly falseExpr: Expr;
}

export interface StsExprInlineRule extends Acyclic {
  readonly params: readonly Param[];
  readonly bodyExpr: Expr;
}

export interface StsConstReplicateRule extends Acyclic {
  readonly elTy: Ty;
  readonly elemExpr: Expr;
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
    {
      readonly constName: string;
      readonly adtName: string;
      readonly ctorName: string;
    }
  >;
  readonly constListSingletons?: Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>;
}

export interface StsEmitCtx {
  readonly isSts: boolean;
  readonly hasMemoryContracts?: boolean;
  readonly natRepr: StsNatRepr;
  readonly nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly tagPredRules?: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqRules?: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly u32VarMap: ReadonlyMap<string, string>;
  readonly knownU32Vars: ReadonlySet<string>;
  readonly u32RetFns?: ReadonlySet<string>;
  readonly mustReturnU32?: boolean;
  readonly scalarRightFold?: boolean;
  readonly noThrowFns?: ReadonlySet<string>;
  readonly int32LocalVars?: ReadonlySet<string>;
  readonly int32ParamFns?: ReadonlyMap<string, ReadonlySet<number>>;
  readonly mustReturnNonZero?: boolean;
  readonly baseRetTy?: string;
  readonly returnAspectSuffix?: string;
  readonly varCopyMap?: ReadonlyMap<string, string>;
  readonly fieldAccessMap?: ReadonlyMap<string, { readonly scrutVar: string; readonly expr: string }>;
  readonly cseExprToVar?: ReadonlyMap<string, { readonly varName: string; readonly deps: ReadonlySet<string> }>;
  readonly varMaxBounds: ReadonlyMap<string, number>;
  readonly varMinBounds?: ReadonlyMap<string, number>;
  readonly varGeVars?: StsGePairs;
  readonly nonEmptyListVars?: ReadonlySet<string>;
  readonly possibleAdtCtors?: AdtCtorFacts;
  readonly nonEmptyListPosFns?: ReadonlySet<string>;
  readonly exactListLenFns?: ReadonlySet<string>;
  readonly constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>;
  readonly fnReturnMaxBounds?: ReadonlyMap<string, number>;
  readonly fnReturnMinBounds?: ReadonlyMap<string, number>;
  readonly letEnv: ReadonlyMap<string, Expr>;
  readonly boolCondEnv?: ReadonlyMap<string, Expr>;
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

/** @checkfree */
export function fmtStsInt32Arg(ex: Expr, code: string, ctx: Pick<StsEmitCtx, 'int32LocalVars' | 'varCopyMap'>): string {
  if (ex.k === 'nat' && ex.v >= 0 && ex.v <= 0x7fffffff) return code;
  if (ex.k === 'var' && ctx.int32LocalVars?.has(ctx.varCopyMap?.get(ex.n) ?? ex.n) === true) return code;
  if (code.endsWith(' | 0)')) return code;
  return `((${code}) | 0)`;
}

/** @checkfree */
export function stsAmbientTypes(
  scriptcTypesImport: string,
  aspectsImport?: string,
  hasMemoryContracts = true,
): CheckFree<string> {
  const scImports = hasMemoryContracts ? 'Acyclic, Immutable, Int32, NoThrow' : 'Int32, NoThrow';
  const aspectTagImports =
    'AspectMarker, BitWidth as _AspectsBitWidth, BoundedInt as _AspectsBoundedInt, CheckFree, NonEmpty as _AspectsNonEmpty, NonEscaping as _AspectsNonEscaping, NonNegative as _AspectsNonNegative, NonZero as _AspectsNonZero, Steady';
  const aspectAliasLines =
    'export type BitWidth<W extends number> = AspectMarker<_AspectsBitWidth<W>>;\n' +
    'export type BoundedInt<Min extends number, Max extends number> = AspectMarker<_AspectsBoundedInt<Min, Max>>;\n' +
    'export type NonEmpty = AspectMarker<_AspectsNonEmpty>;\n' +
    'export type NonEscaping = AspectMarker<_AspectsNonEscaping>;\n' +
    'export type NonNegative = AspectMarker<_AspectsNonNegative>;\n' +
    'export type NonZero = AspectMarker<_AspectsNonZero>;\n';
  if (aspectsImport !== undefined && scriptcTypesImport === aspectsImport) {
    return (
      `import type { ${scImports}, ${aspectTagImports} } from ${JSON.stringify(aspectsImport)};\n` +
      `export type { ${scImports}, CheckFree, Steady };\n` +
      aspectAliasLines +
      'export type UInt32 = number & { readonly __uint32?: true };\n'
    );
  }
  const aspectDecls =
    aspectsImport !== undefined
      ? `import type { ${aspectTagImports} } from ${JSON.stringify(aspectsImport)};\n` +
        'export type { CheckFree, Steady };\n' +
        aspectAliasLines
      : 'declare const ASPECT_BRAND: unique symbol;\n' +
        'export type CheckFree<T> = T;\n' +
        'export type Steady<T> = T;\n' +
        'export type BitWidth<W extends number> = { readonly [ASPECT_BRAND]: { readonly BitWidth: W } };\n' +
        'export type BoundedInt<Min extends number, Max extends number> = { readonly [ASPECT_BRAND]: { readonly BoundedInt: readonly [Min, Max] } };\n' +
        'export type NonEmpty = { readonly [ASPECT_BRAND]: { readonly NonEmpty: true } };\n' +
        'export type NonEscaping = { readonly [ASPECT_BRAND]: { readonly NonEscaping: true } };\n' +
        'export type NonNegative = { readonly [ASPECT_BRAND]: { readonly NonNegative: true } };\n' +
        'export type NonZero = { readonly [ASPECT_BRAND]: { readonly NonZero: true } };\n';
  return (
    `import type { ${scImports} } from ${JSON.stringify(scriptcTypesImport)};\n` +
    `export type { ${scImports} };\n` +
    aspectDecls +
    'export type UInt32 = number & { readonly __uint32?: true };\n'
  );
}

/** @checkfree */
export function stsNatHelpers(
  ops: ReadonlySet<NatBinOp | NatUnOp>,
  natRepr: StsNatRepr,
  isSts: boolean,
  useSteady = false,
): CheckFree<string> {
  const cf = isSts ? (useSteady ? '/** @checkfree @establish */\n' : '/** @checkfree */\n') : '';
  const est = isSts && useSteady ? '/** @establish */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const i32Decl = isSts ? ': Int32' : '';
  const ret = (t: string): string =>
    isSts ? (useSteady ? `NoThrow<CheckFree<Steady<${t}>>>` : `NoThrow<CheckFree<${t}>>`) : t;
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
  const rN = ret('number');
  if (ops.has('add') || ops.has('double'))
    o += `${est}function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `${est}function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `${est}function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `${est}function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `${est}function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${cf}function ${rtId('nat_prefix_xor')}(a: number): ${rN} { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('nat_sub')}(a: number, b: number): ${rN} { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `${est}function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 281474976710656)) throw new Error("Nat past 2^48"); return p; }\n`;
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
    o += `${est}function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = a * (2 ** b); if (!(r < 281474976710656)) throw new Error("Nat past 2^48"); return r; }\n`;
  if (ops.has('shr'))
    o += `${cf}function ${rtId('nat_shr')}(a: number, b: number): ${rN} { return b >= 48 ? 0 : Math.floor(a / (2 ** b)); }\n`;
  if (ops.has('pow'))
    o += `${est}function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 281474976710656)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 281474976710656)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `${est}function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); } return s; }\n`;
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
  useSteady = false,
): CheckFree<string> {
  const cf = isSts ? (useSteady ? '/** @checkfree @establish */\n' : '/** @checkfree */\n') : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const nzU32T = isSts ? 'UInt32 & NonZero' : 'number';
  const natTy = natRepr === 'u32' ? u32T : 'number';
  const ret = (t: string): string =>
    isSts ? (useSteady ? `NoThrow<CheckFree<Steady<${t}>>>` : `NoThrow<CheckFree<${t}>>`) : t;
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

export function u32ModMaskExpr(e: Expr): string {
  if (e.k !== 'u32') return '';
  const divisor = e.v >>> 0;
  if (divisor === 0) return '';
  const shift = 31 - Math.clz32(divisor);
  return (1 << shift) >>> 0 === divisor ? String(divisor - 1) : '';
}

/** @checkfree */
export function killStsFieldAccessVars(
  map: StsEmitCtx['fieldAccessMap'],
  names: readonly string[],
): StsEmitCtx['fieldAccessMap'] {
  if (map === undefined || map.size === 0 || names.length === 0) return map;
  const killed = new Set(names);
  const next = new Map<string, { readonly scrutVar: string; readonly expr: string }>();
  for (const [k, v] of map) {
    if (!killed.has(k) && !killed.has(v.scrutVar)) next.set(k, v);
  }
  return next;
}
