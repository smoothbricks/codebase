// Scoped TypeScript (STS) & proven-kernel TS emit context types and checked runtime helpers.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import type { AdtTagPredRule, NullaryAdtEqRule } from '../interproc-superopt.js';
import {
  type AdtCtorFacts,
  type Expr,
  type NatBinOp,
  type NatUnOp,
  type Param,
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
  readonly int32NullaryVars?: ReadonlyMap<string, string>;
  readonly int32ParamFns?: ReadonlyMap<string, ReadonlySet<number>>;
  readonly nullaryRetAdt?: string;
  readonly mustReturnNonZero?: boolean;
  readonly baseRetTy?: string;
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
export function fmtStsInt32Arg(
  ex: Expr,
  code: string,
  ctx: Pick<StsEmitCtx, 'int32LocalVars' | 'int32NullaryVars' | 'nullaryAdts' | 'varCopyMap'>,
): string {
  if (ex.k === 'nat' && ex.v >= 0 && ex.v <= 0x7fffffff) return code;
  if (ex.k === 'ctor') {
    const tag = ctx.nullaryAdts.get(tyName(ex.ty))?.get(ex.ctor);
    if (tag !== undefined) return String(tag);
  }
  if (ex.k === 'var') {
    const resolved = ctx.varCopyMap?.get(ex.n) ?? ex.n;
    if (ctx.int32NullaryVars?.has(resolved) === true) return resolved;
    if (ctx.int32LocalVars?.has(resolved) === true) return code;
  }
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

export { stsNatHelpers, stsU32Helpers } from './runtime-helpers.js';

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
