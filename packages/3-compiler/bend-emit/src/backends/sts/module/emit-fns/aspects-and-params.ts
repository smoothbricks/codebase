// Return aspect synthesis (NonNegative, NonZero, BitWidth, BoundedInt, NonEmpty) and direct Int32 parameter specialization.
import { type Expr, type Fn, isExhaustiveNatMatch, MAX_SAFE_NAT, type Stmt } from '../../../../phases/ir.js';
import {
  expandStsInlineCall,
  initialFnVarBounds,
  initialFnVarMinBounds,
  type StsLowerBoundEnv,
  stsNatMinBound,
  type StsNatRepr,
  stsTy,
} from '../../../../phases/sts-analysis.js';
import { maxPathU32Coercions } from '../../emit-stmt/match-adt.js';
import type { StsPreparedModule } from '../reachability.js';

export function normalizeLoopU32Params(
  f: Fn,
  prep: StsPreparedModule,
): { readonly initLines: string; readonly knownVars: Set<string> } {
  let initLines = '';
  const knownVars = new Set<string>();
  for (const param of f.params) {
    const isU32Param = param.ty.k === 'u32' || (param.ty.k === 'nat' && prep.natRepr === 'u32');
    if (isU32Param && maxPathU32Coercions(f.body, param.name, prep.natRepr, prep.condRules) >= 1) {
      initLines += `  ${param.name} = ${param.name} >>> 0;\n`;
      knownVars.add(param.name);
    }
  }
  return { initLines, knownVars };
}

export function stsScalarBitWidth(maxBound: number): number {
  if (!Number.isSafeInteger(maxBound) || maxBound <= 0) return 0;
  let w = 0;
  let cur = maxBound;
  while (cur > 0) {
    w += 1;
    cur = Math.floor(cur / 2);
  }
  return w;
}

export function computeInt32ParamFns(
  emittedFns: readonly Fn[],
  exportedNames: ReadonlySet<string>,
  isSts: boolean,
  natRepr: StsNatRepr,
  fnLoopVarBounds: ReadonlyMap<string, ReadonlyMap<string, number>>,
): ReadonlyMap<string, ReadonlySet<number>> {
  const out = new Map<string, ReadonlySet<number>>();
  if (!isSts || natRepr === 'u32') return out;
  for (const f of emittedFns) {
    if (exportedNames.has(f.name)) continue;
    const varMaxBounds = initialFnVarBounds(f, fnLoopVarBounds.get(f.name));
    const slots = new Set<number>();
    f.params.forEach((p, idx) => {
      if (p.ty.k === 'nat' && (varMaxBounds.get(p.name) ?? MAX_SAFE_NAT) <= 0x7fffffff) {
        slots.add(idx);
      }
    });
    if (slots.size > 0) out.set(f.name, slots);
  }
  return out;
}

export function computeNonEmptyListReturnFns(prep: StsPreparedModule): ReadonlySet<string> {
  const {
    emittedFns,
    natRepr,
    condRules,
    constReplicateRules,
    nonEmptyListPosFns,
    exactListLenFns,
    fnReturnMinBounds,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    fnLoopVarMinBounds,
  } = prep;
  const nonEmptyFns = new Set<string>();
  const candidates = emittedFns.filter(
    (f) => f.ret.k === 'list' && f.rightFold === undefined && f.optionTrmc === undefined && f.recordTrmc === undefined,
  );
  if (candidates.length === 0) return nonEmptyFns;

  const isNonEmptyExpr = (e: Expr, nonEmptyVars: ReadonlySet<string>, lowerEnv: StsLowerBoundEnv): boolean => {
    if (e.k === 'cons') return true;
    if (e.k === 'var') return nonEmptyVars.has(e.n);
    if (e.k === 'append') {
      return isNonEmptyExpr(e.a, nonEmptyVars, lowerEnv) || isNonEmptyExpr(e.b, nonEmptyVars, lowerEnv);
    }
    if (e.k === 'call') {
      if (nonEmptyFns.has(e.f)) return true;
      if ((nonEmptyListPosFns.has(e.f) || constReplicateRules.has(e.f)) && e.args[0] !== undefined) {
        if (stsNatMinBound(e.args[0], lowerEnv) >= 1) return true;
      }
      const exp = expandStsInlineCall(e, condRules);
      if (exp !== null) {
        return (
          isNonEmptyExpr(exp.trueExpr, nonEmptyVars, lowerEnv) && isNonEmptyExpr(exp.falseExpr, nonEmptyVars, lowerEnv)
        );
      }
    }
    return false;
  };

  const stmtAllNonEmpty = (
    s: Stmt,
    f: Fn,
    nonEmptyVars: ReadonlySet<string>,
    varMinBounds: ReadonlyMap<string, number>,
    varMaxBounds: ReadonlyMap<string, number>,
  ): boolean => {
    const lowerEnv: StsLowerBoundEnv = {
      natRepr,
      varMinBounds,
      varMaxBounds,
      condRules,
      fnReturnMinBounds,
      fnReturnMaxBounds,
      nonEmptyListVars: nonEmptyVars,
      nonEmptyListPosFns,
      exactListLenFns,
      constReplicateRules,
    };
    if (s.k === 'ret') {
      if (f.trmc === true) {
        if (s.e.k === 'call' && s.e.f === f.name) return true;
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === f.name) return true;
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === f.name) return true;
      }
      return isNonEmptyExpr(s.e, nonEmptyVars, lowerEnv);
    }
    if (s.k === 'let') {
      const nextNE = isNonEmptyExpr(s.e, nonEmptyVars, lowerEnv) ? new Set([...nonEmptyVars, s.n]) : nonEmptyVars;
      const nextMin =
        s.ty.k === 'nat' || s.ty.k === 'u32'
          ? new Map([...varMinBounds, [s.n, stsNatMinBound(s.e, lowerEnv)]])
          : varMinBounds;
      return stmtAllNonEmpty(s.body, f, nextNE, nextMin, varMaxBounds);
    }
    if (s.k === 'unreachable') return true;
    const isListMatch =
      s.dflt === null &&
      s.arms.length === 2 &&
      s.arms.some((a) => a.ctor === 'Nil') &&
      s.arms.some((a) => a.ctor === 'Con');
    const skipNil = isListMatch && nonEmptyVars.has(s.scrut);
    const skipZero = isExhaustiveNatMatch(s) && (varMinBounds.get(s.scrut) ?? 0) >= 1;
    let checkedArms = 0;
    for (const a of s.arms) {
      if (skipNil && a.ctor === 'Nil') continue;
      if (skipZero && a.ctor === 'Zero') continue;
      checkedArms += 1;
      if (!stmtAllNonEmpty(a.body, f, nonEmptyVars, varMinBounds, varMaxBounds)) return false;
    }
    if (s.dflt !== null) {
      checkedArms += 1;
      if (!stmtAllNonEmpty(s.dflt, f, nonEmptyVars, varMinBounds, varMaxBounds)) return false;
    }
    return checkedArms > 0;
  };

  let changed = true;
  while (changed) {
    changed = false;
    for (const f of candidates) {
      if (nonEmptyFns.has(f.name)) continue;
      const varMin = initialFnVarMinBounds(f, fnLoopVarMinBounds.get(f.name));
      const varMax = initialFnVarBounds(f, fnLoopVarBounds.get(f.name));
      if (stmtAllNonEmpty(f.body, f, new Set(), varMin, varMax)) {
        nonEmptyFns.add(f.name);
        changed = true;
      }
    }
  }
  return nonEmptyFns;
}

export interface StsFnReturnSig {
  readonly baseRet: string;
  readonly returnAspectSuffix: string;
  readonly mustReturnNonZero: boolean;
  readonly retTy: string;
}

export function buildStsFnReturnSig(
  f: Fn,
  prep: StsPreparedModule,
  nonEmptyListReturnFns: ReadonlySet<string>,
  opts: { readonly isSts: boolean; readonly hasAspects: boolean },
): StsFnReturnSig {
  const { isSts, hasAspects } = opts;
  const { natRepr, noThrowFns, steadyFns, fnReturnMinBounds, fnReturnMaxBounds } = prep;
  const baseRet = stsTy(f.ret, { natRepr, isSts });
  const isNoThrow = noThrowFns.has(f.name);
  const useSteady = hasAspects && steadyFns.has(f.name);
  const isScalarRet = f.ret.k === 'nat' || f.ret.k === 'u32';
  const retMinB = fnReturnMinBounds.get(f.name) ?? 0;
  const rawMaxB = fnReturnMaxBounds.get(f.name);
  const isU32Ret = f.ret.k === 'u32' || (f.ret.k === 'nat' && natRepr === 'u32');
  const effMaxB = isU32Ret
    ? Math.min(rawMaxB ?? 0xffffffff, 0xffffffff)
    : rawMaxB !== undefined
      ? Math.min(rawMaxB, MAX_SAFE_NAT)
      : undefined;
  const mustReturnNonZero = hasAspects && isScalarRet && retMinB >= 1;
  const bitW =
    hasAspects && isScalarRet && effMaxB !== undefined && effMaxB < MAX_SAFE_NAT ? stsScalarBitWidth(effMaxB) : 0;
  const mustReturnBoundedInt =
    hasAspects &&
    isScalarRet &&
    effMaxB !== undefined &&
    Number.isSafeInteger(effMaxB) &&
    effMaxB >= 0 &&
    effMaxB <= 0x7fffffff &&
    retMinB >= 0 &&
    retMinB <= effMaxB;
  const mustReturnNonEmpty = hasAspects && f.ret.k === 'list' && nonEmptyListReturnFns.has(f.name);
  const returnAspectSuffix =
    (hasAspects && isScalarRet ? ' & NonNegative' : '') +
    (mustReturnNonZero ? ' & NonZero' : '') +
    (bitW >= 1 ? ` & BitWidth<${bitW}>` : '') +
    (mustReturnBoundedInt ? ` & BoundedInt<${retMinB}, ${effMaxB}>` : '') +
    (mustReturnNonEmpty ? ' & NonEmpty' : '');
  const rawRet = `${baseRet}${returnAspectSuffix}`;
  const innerRet = useSteady ? `Steady<${rawRet}>` : rawRet;
  const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${innerRet}>>` : innerRet;
  return { baseRet, returnAspectSuffix, mustReturnNonZero, retTy };
}
