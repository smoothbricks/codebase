// Path-sensitive lower-bound (NonZero) & transitive relational (a >= b) analysis for STS/TS.
import { type Expr, MAX_SAFE_NAT, type Rel } from '../../ir.js';
import type { StsCondInlineRule, StsConstReplicateRule, StsEmitCtx, StsNatRepr } from '../types-and-helpers.js';
import { stsExprMayThrow } from './overflow-and-u32.js';
import {
  expandStsInlineCall,
  flipStsRel,
  invertStsRel,
  refineStsBoundsForCond,
  stsNatMaxBound,
} from './upper-bounds.js';

export type StsGePairs = ReadonlyMap<string, ReadonlySet<string>>;

export interface StsLowerBoundEnv {
  readonly varMinBounds: ReadonlyMap<string, number>;
  readonly varMaxBounds: ReadonlyMap<string, number>;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly fnReturnMinBounds?: ReadonlyMap<string, number>;
  readonly fnReturnMaxBounds?: ReadonlyMap<string, number>;
  readonly nonEmptyListVars?: ReadonlySet<string>;
  readonly nonEmptyListPosFns?: ReadonlySet<string>;
  readonly exactListLenFns?: ReadonlySet<string>;
  readonly constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>;
  readonly natRepr?: StsNatRepr;
}

export function staticConstListLength(
  e: Expr,
  constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>,
): number | null {
  if (e.k === 'nil') return 0;
  if (e.k === 'cons') {
    const t = staticConstListLength(e.t, constReplicateRules);
    return t === null ? null : t + 1;
  }
  if (e.k === 'call' && constReplicateRules?.has(e.f) === true && e.args.length === 1 && e.args[0]?.k === 'nat') {
    return e.args[0].v;
  }
  return null;
}

function u32ExprValMax(x: Expr, env: StsLowerBoundEnv): number {
  switch (x.k) {
    case 'nat':
    case 'u32':
      return x.v >>> 0;
    case 'booltonat':
      return 1;
    case 'var':
      return Math.min(0xffffffff, env.varMaxBounds.get(x.n) ?? 0xffffffff);
    case 'u32tonat':
      return x.op === 'to_nat' ? u32ExprValMax(x.a, env) : x.op === 'log2' ? 31 : 32;
    case 'natun':
      if (x.op === 'double') {
        const a = u32ExprValMax(x.a, env);
        return 2 * a <= 0xffffffff ? 2 * a : 0xffffffff;
      }
      if (x.op === 'popcount') return 32;
      if (x.op === 'bit_len') return 32;
      if (x.op === 'log2') return 31;
      return 0xffffffff;
    case 'natbin': {
      const a = u32ExprValMax(x.a, env);
      const b = u32ExprValMax(x.b, env);
      if (x.op === 'min' || x.op === 'bit_and') return Math.min(a, b);
      if (x.op === 'max') return Math.max(a, b);
      if (x.op === 'sub') return x.b.k === 'nat' ? Math.max(0, a - (x.b.v >>> 0)) : a;
      if (x.op === 'add') return a + b <= 0xffffffff ? a + b : 0xffffffff;
      if (x.op === 'mul') return a * b <= 0xffffffff ? a * b : 0xffffffff;
      if (x.op === 'div' && x.b.k === 'nat' && x.b.v >>> 0 > 0) return Math.floor(a / (x.b.v >>> 0));
      if (x.op === 'mod' && x.b.k === 'nat' && x.b.v >>> 0 > 0) return Math.min(a, (x.b.v >>> 0) - 1);
      return 0xffffffff;
    }
    case 'call': {
      if (x.args.length === 1 && x.args[0] !== undefined && env.exactListLenFns?.has(x.f) === true) {
        const sl = staticConstListLength(x.args[0], env.constReplicateRules);
        if (sl !== null) return sl >>> 0;
      }
      const exp = expandStsInlineCall(x, env.condRules);
      if (exp !== null) {
        const tMax = refineStsBoundsForCond(exp.cond, true, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
        const fMax = refineStsBoundsForCond(exp.cond, false, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
        return Math.max(
          u32ExprValMax(exp.trueExpr, { ...env, varMaxBounds: tMax }),
          u32ExprValMax(exp.falseExpr, { ...env, varMaxBounds: fMax }),
        );
      }
      return Math.min(0xffffffff, env.fnReturnMaxBounds?.get(x.f) ?? 0xffffffff);
    }
    default:
      return 0xffffffff;
  }
}

export function stsNatMinBound(e: Expr, env: StsLowerBoundEnv): number {
  const natRepr = env.natRepr ?? 'f64';
  const maxBoundOf = (x: Expr): number =>
    natRepr === 'u32'
      ? u32ExprValMax(x, env)
      : stsNatMaxBound(x, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
  const noU32Wrap = (x: Expr): boolean => {
    if (natRepr !== 'u32') return true;
    if (x.k === 'natbin') {
      const a = u32ExprValMax(x.a, env);
      const b = u32ExprValMax(x.b, env);
      if (x.op === 'add') return a + b <= 0xffffffff;
      if (x.op === 'mul') return a * b <= 0xffffffff;
      if (x.op === 'shl') return x.b.k === 'nat' && x.b.v < 32 && a * 2 ** x.b.v <= 0xffffffff;
      if (x.op === 'pow') return b <= 31 && a ** b <= 0xffffffff;
    }
    if (x.k === 'natun') {
      const a = u32ExprValMax(x.a, env);
      if (x.op === 'double') return 2 * a <= 0xffffffff;
      if (x.op === 'tri') return a <= 92681;
    }
    return maxBoundOf(x) <= 0xffffffff;
  };

  switch (e.k) {
    case 'nat':
      return natRepr === 'u32' ? e.v >>> 0 : e.v;
    case 'u32':
      return e.v >>> 0;
    case 'var':
      return env.varMinBounds.get(e.n) ?? 0;
    case 'u32tonat':
      if (e.op === 'to_nat') return stsNatMinBound(e.a, env);
      return 0;
    case 'u32fromnat':
      return natRepr === 'u32' || maxBoundOf(e.a) <= 0xffffffff ? stsNatMinBound(e.a, env) : 0;
    case 'u32un': {
      const aMin = stsNatMinBound(e.a, env);
      if (e.op === 'inc') return maxBoundOf(e.a) < 0xffffffff ? aMin + 1 : 0;
      if (e.op === 'shr1') return Math.floor(aMin / 2);
      return 0;
    }
    case 'u32bin': {
      const aMin = stsNatMinBound(e.a, env);
      const bMin = stsNatMinBound(e.b, env);
      switch (e.op) {
        case 'min':
          return Math.min(aMin, bMin);
        case 'max':
        case 'bit_or':
          return Math.max(aMin, bMin);
        case 'add':
          return maxBoundOf(e.a) + maxBoundOf(e.b) <= 0xffffffff ? aMin + bMin : 0;
        case 'div': {
          const bMax = maxBoundOf(e.b);
          return bMin >= 1 && bMax > 0 && Number.isFinite(bMax) ? Math.floor(aMin / bMax) : 0;
        }
        default:
          return 0;
      }
    }
    case 'natun': {
      const aMin = stsNatMinBound(e.a, env);
      if (e.op === 'double') return noU32Wrap(e) ? 2 * aMin : 0;
      if (e.op === 'tri') return aMin <= 1 || !noU32Wrap(e) ? 0 : (aMin * (aMin - 1)) / 2;
      if (e.op === 'popcount') return aMin >= 1 ? 1 : 0;
      if (e.op === 'bit_len')
        return aMin <= 0 ? 0 : Math.min(natRepr === 'u32' ? 32 : 48, Math.floor(Math.log2(aMin)) + 1);
      if (e.op === 'log2') return aMin <= 1 ? 0 : Math.min(natRepr === 'u32' ? 31 : 47, Math.floor(Math.log2(aMin)));
      return 0;
    }
    case 'natbin': {
      const aMin = stsNatMinBound(e.a, env);
      const bMin = stsNatMinBound(e.b, env);
      switch (e.op) {
        case 'min':
          return Math.min(aMin, bMin);
        case 'max':
          return Math.max(aMin, bMin);
        case 'add':
          return noU32Wrap(e) ? Math.min(MAX_SAFE_NAT, aMin + bMin) : 0;
        case 'mul':
          if (aMin === 0 || bMin === 0) return 0;
          return noU32Wrap(e) ? Math.min(MAX_SAFE_NAT, aMin * bMin) : 0;
        case 'sub': {
          const bMax = maxBoundOf(e.b);
          return Number.isFinite(bMax) ? Math.max(0, aMin - bMax) : 0;
        }
        case 'div': {
          const bMax = maxBoundOf(e.b);
          return bMin >= 1 && bMax > 0 && Number.isFinite(bMax) ? Math.floor(aMin / bMax) : 0;
        }
        case 'shr':
          if (e.b.k === 'nat') {
            const limit = natRepr === 'u32' ? 32 : 48;
            return e.b.v >= limit ? 0 : Math.floor(aMin / 2 ** e.b.v);
          }
          return 0;
        case 'shl':
          if (aMin === 0) return 0;
          if (e.b.k === 'nat' && e.b.v < (natRepr === 'u32' ? 32 : 48) && noU32Wrap(e)) {
            return Math.min(MAX_SAFE_NAT, aMin * 2 ** e.b.v);
          }
          return 0;
        case 'bit_or':
          return maxBoundOf(e.a) <= 0xffffffff && maxBoundOf(e.b) <= 0xffffffff ? Math.max(aMin, bMin) : 0;
        case 'pow': {
          const bMax = maxBoundOf(e.b);
          if (bMax === 0) return 1;
          return aMin >= 1 && noU32Wrap(e) ? Math.min(MAX_SAFE_NAT, aMin ** bMin) : 0;
        }
        default:
          return 0;
      }
    }
    case 'call': {
      if (e.args.length === 1 && e.args[0] !== undefined && env.exactListLenFns?.has(e.f) === true) {
        const sl = staticConstListLength(e.args[0], env.constReplicateRules);
        if (sl !== null) return natRepr === 'u32' ? sl >>> 0 : sl;
      }
      if (
        e.args.length === 1 &&
        e.args[0]?.k === 'var' &&
        env.nonEmptyListPosFns?.has(e.f) === true &&
        env.nonEmptyListVars?.has(e.args[0].n) === true
      ) {
        return Math.max(1, env.fnReturnMinBounds?.get(e.f) ?? 0);
      }
      const exp = expandStsInlineCall(e, env.condRules);
      if (exp !== null) {
        const tMinMap = refineStsMinBoundsForCond(exp.cond, true, env);
        const fMinMap = refineStsMinBoundsForCond(exp.cond, false, env);
        const tMaxMap = refineStsBoundsForCond(exp.cond, true, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
        const fMaxMap = refineStsBoundsForCond(exp.cond, false, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
        const tVal = stsNatMinBound(exp.trueExpr, { ...env, varMinBounds: tMinMap, varMaxBounds: tMaxMap });
        const fVal = stsNatMinBound(exp.falseExpr, { ...env, varMinBounds: fMinMap, varMaxBounds: fMaxMap });
        return Math.min(tVal, fVal);
      }
      return env.fnReturnMinBounds?.get(e.f) ?? 0;
    }
    default:
      return 0;
  }
}

function raiseMinBoundMap(
  base: ReadonlyMap<string, number>,
  varName: string,
  newFloor: number,
): ReadonlyMap<string, number> {
  const safeFloor = Math.max(0, Math.min(MAX_SAFE_NAT, Math.floor(newFloor)));
  const prev = base.get(varName) ?? 0;
  if (safeFloor <= prev) return base;
  const next = new Map(base);
  next.set(varName, safeFloor);
  return next;
}

export function refineStsMinBoundsForCond(
  cond: Expr,
  whenTrue: boolean,
  env: StsLowerBoundEnv,
): ReadonlyMap<string, number> {
  const exp = expandStsInlineCall(cond, env.condRules);
  if (exp !== null) {
    if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool' && exp.trueExpr.v !== exp.falseExpr.v) {
      const effectiveTrue = exp.trueExpr.v ? whenTrue : !whenTrue;
      return refineStsMinBoundsForCond(exp.cond, effectiveTrue, env);
    }
    if (whenTrue && exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
      const b1 = refineStsMinBoundsForCond(exp.cond, true, env);
      const m1 = refineStsBoundsForCond(exp.cond, true, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
      return refineStsMinBoundsForCond(exp.trueExpr, true, { ...env, varMinBounds: b1, varMaxBounds: m1 });
    }
    if (!whenTrue && exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
      const b1 = refineStsMinBoundsForCond(exp.cond, false, env);
      const m1 = refineStsBoundsForCond(exp.cond, false, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
      return refineStsMinBoundsForCond(exp.falseExpr, false, { ...env, varMinBounds: b1, varMaxBounds: m1 });
    }
    return env.varMinBounds;
  }
  if (cond.k !== 'cmp') return env.varMinBounds;

  const effectiveOp = whenTrue ? cond.op : invertStsRel(cond.op);
  const applyVarVsExpr = (
    lhs: Expr,
    op: Rel,
    rhs: Expr,
    cur: ReadonlyMap<string, number>,
  ): ReadonlyMap<string, number> => {
    if (lhs.k !== 'var') return cur;
    const subEnv: StsLowerBoundEnv = { ...env, varMinBounds: cur };
    const rhsMin = stsNatMinBound(rhs, subEnv);
    const rhsMax = stsNatMaxBound(rhs, env.varMaxBounds, env.condRules, env.fnReturnMaxBounds);
    if (op === '>') return raiseMinBoundMap(cur, lhs.n, rhsMin + 1);
    if (op === '>=' || op === '==') return raiseMinBoundMap(cur, lhs.n, rhsMin);
    if (op === '!=' && rhsMin === rhsMax && (cur.get(lhs.n) ?? 0) === rhsMin) {
      return raiseMinBoundMap(cur, lhs.n, rhsMin + 1);
    }
    return cur;
  };

  let out = applyVarVsExpr(cond.a, effectiveOp, cond.b, env.varMinBounds);
  out = applyVarVsExpr(cond.b, flipStsRel(effectiveOp), cond.a, out);
  return out;
}

export function refineStsMinBoundsForNatMatch(
  scrut: string,
  predBind: string | undefined,
  arm: 'Zero' | 'Succ',
  varMinBounds: ReadonlyMap<string, number>,
): ReadonlyMap<string, number> {
  if (arm === 'Zero') return varMinBounds;
  const prevScrutMin = varMinBounds.get(scrut) ?? 0;
  let next = raiseMinBoundMap(varMinBounds, scrut, Math.max(1, prevScrutMin));
  if (predBind !== undefined && prevScrutMin >= 2) {
    next = raiseMinBoundMap(next, predBind, prevScrutMin - 1);
  }
  return next;
}

function addGeFact(base: StsGePairs, hi: string, lo: string): StsGePairs {
  if (hi === lo) return base;
  const existing = base.get(hi);
  if (existing?.has(lo) === true) return base;
  const next = new Map<string, Set<string>>();
  for (const [k, s] of base) next.set(k, new Set(s));
  const loClosure = new Set<string>([lo, ...(base.get(lo) ?? [])]);
  const hiSet = next.get(hi) ?? new Set<string>();
  for (const item of loClosure) {
    if (item !== hi) hiSet.add(item);
  }
  next.set(hi, hiSet);
  for (const [k, s] of next) {
    if (k !== hi && s.has(hi)) {
      for (const item of loClosure) {
        if (item !== k) s.add(item);
      }
    }
  }
  return next;
}

export function killVarInStsGePairs(base: StsGePairs | undefined, varName: string): StsGePairs {
  if (base === undefined || base.size === 0) return new Map();
  const next = new Map<string, Set<string>>();
  for (const [k, s] of base) {
    if (k === varName) continue;
    const filtered = new Set<string>();
    for (const item of s) {
      if (item !== varName) filtered.add(item);
    }
    if (filtered.size > 0) next.set(k, filtered);
  }
  return next;
}

export function refineStsGePairsForCond(
  cond: Expr,
  whenTrue: boolean,
  curGe: StsGePairs | undefined,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): StsGePairs {
  const base: StsGePairs = curGe ?? new Map();
  const exp = expandStsInlineCall(cond, condRules);
  if (exp !== null) {
    if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool' && exp.trueExpr.v !== exp.falseExpr.v) {
      return refineStsGePairsForCond(exp.cond, exp.trueExpr.v ? whenTrue : !whenTrue, base, condRules);
    }
    if (whenTrue && exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
      const g1 = refineStsGePairsForCond(exp.cond, true, base, condRules);
      return refineStsGePairsForCond(exp.trueExpr, true, g1, condRules);
    }
    if (!whenTrue && exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
      const g1 = refineStsGePairsForCond(exp.cond, false, base, condRules);
      return refineStsGePairsForCond(exp.falseExpr, false, g1, condRules);
    }
    return base;
  }
  if (cond.k !== 'cmp' || cond.a.k !== 'var' || cond.b.k !== 'var') return base;
  const op = whenTrue ? cond.op : invertStsRel(cond.op);
  if (op === '>=' || op === '>') return addGeFact(base, cond.a.n, cond.b.n);
  if (op === '<=' || op === '<') return addGeFact(base, cond.b.n, cond.a.n);
  if (op === '==') return addGeFact(addGeFact(base, cond.a.n, cond.b.n), cond.b.n, cond.a.n);
  return base;
}

export function stsLowerEnvFromCtx(ctx: StsEmitCtx): StsLowerBoundEnv {
  return {
    varMinBounds: ctx.varMinBounds ?? new Map(),
    varMaxBounds: ctx.varMaxBounds,
    condRules: ctx.condRules,
    fnReturnMinBounds: ctx.fnReturnMinBounds,
    fnReturnMaxBounds: ctx.fnReturnMaxBounds,
    nonEmptyListVars: ctx.nonEmptyListVars,
    nonEmptyListPosFns: ctx.nonEmptyListPosFns,
    exactListLenFns: ctx.exactListLenFns,
    constReplicateRules: ctx.constReplicateRules,
    natRepr: ctx.natRepr,
  };
}

export function stsExprProvenGe(a: Expr, b: Expr, ctx: StsEmitCtx): boolean {
  if (a.k === 'var' && b.k === 'var' && (a.n === b.n || ctx.varGeVars?.get(a.n)?.has(b.n) === true)) {
    return true;
  }
  const aMin = stsNatMinBound(a, stsLowerEnvFromCtx(ctx));
  const bMax = stsNatMaxBound(b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
  return Number.isFinite(bMax) && aMin >= bMax;
}

export function stsExprProvenGt(a: Expr, b: Expr, ctx: StsEmitCtx): boolean {
  const aMin = stsNatMinBound(a, stsLowerEnvFromCtx(ctx));
  const bMax = stsNatMaxBound(b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
  return Number.isFinite(bMax) && aMin > bMax;
}

export function evalStaticStsCond(cond: Expr, ctx: StsEmitCtx): boolean | null {
  if (stsExprMayThrow(cond, ctx)) return null;
  const exp = expandStsInlineCall(cond, ctx.condRules);
  if (exp !== null) {
    if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool' && exp.trueExpr.v !== exp.falseExpr.v) {
      const inner = evalStaticStsCond(exp.cond, ctx);
      if (inner === null) return null;
      return exp.trueExpr.v ? inner : !inner;
    }
    return null;
  }
  if (cond.k === 'bool') return cond.v;
  if (cond.k !== 'cmp') return null;
  const aGtB = stsExprProvenGt(cond.a, cond.b, ctx);
  const bGtA = stsExprProvenGt(cond.b, cond.a, ctx);
  const aGeB = aGtB || stsExprProvenGe(cond.a, cond.b, ctx);
  const bGeA = bGtA || stsExprProvenGe(cond.b, cond.a, ctx);
  switch (cond.op) {
    case '>=':
      return aGeB ? true : bGtA ? false : null;
    case '<=':
      return bGeA ? true : aGtB ? false : null;
    case '>':
      return aGtB ? true : bGeA ? false : null;
    case '<':
      return bGtA ? true : aGeB ? false : null;
    case '==':
      return aGeB && bGeA ? true : aGtB || bGtA ? false : null;
    case '!=':
      return aGtB || bGtA ? true : aGeB && bGeA ? false : null;
  }
}
