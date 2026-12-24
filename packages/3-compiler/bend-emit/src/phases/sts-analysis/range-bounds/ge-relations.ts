// Transitive relational (a >= b) tracking and static comparison folding for STS/TS.
import type { Expr } from '../../ir.js';
import type { StsCondInlineRule, StsEmitCtx } from '../types-and-helpers.js';
import { type StsLowerBoundEnv, stsNatMinBound } from './lower-bounds.js';
import { stsExprMayThrow } from './overflow-and-u32.js';
import { expandStsInlineCall, invertStsRel, stsNatMaxBound } from './upper-bounds.js';

export type StsGePairs = ReadonlyMap<string, ReadonlySet<string>>;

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
  if (a.k === 'var' && b.k === 'var') {
    const an = ctx.varCopyMap?.get(a.n) ?? a.n;
    const bn = ctx.varCopyMap?.get(b.n) ?? b.n;
    if (
      a.n === b.n ||
      an === bn ||
      ctx.varGeVars?.get(a.n)?.has(b.n) === true ||
      ctx.varGeVars?.get(an)?.has(bn) === true ||
      ctx.varGeVars?.get(a.n)?.has(bn) === true ||
      ctx.varGeVars?.get(an)?.has(b.n) === true
    ) {
      return true;
    }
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

export function stsExprPossibleAdtCtors(e: Expr, ctx: StsEmitCtx): ReadonlySet<string> | undefined {
  if (e.k === 'ctor') return new Set([e.ctor]);
  if (e.k === 'var') return ctx.possibleAdtCtors?.get(e.n);
  const inl = expandStsInlineCall(e, ctx.condRules);
  if (inl !== null) {
    const tSet = stsExprPossibleAdtCtors(inl.trueExpr, ctx);
    if (tSet === undefined) return undefined;
    const fSet = stsExprPossibleAdtCtors(inl.falseExpr, ctx);
    if (fSet === undefined) return undefined;
    return new Set([...tSet, ...fSet]);
  }
  return undefined;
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
  if (cond.k === 'call') {
    const tp = ctx.tagPredRules?.get(cond.f);
    if (tp !== undefined && cond.args.length === 1 && cond.args[0] !== undefined) {
      const p0 = stsExprPossibleAdtCtors(cond.args[0], ctx);
      if (p0 !== undefined) {
        if (!p0.has(tp.targetCtor)) return tp.invert;
        if (p0.size === 1) return !tp.invert;
      }
    }
    const eq = ctx.nullaryEqRules?.get(cond.f);
    if (eq !== undefined && cond.args.length === 2) {
      const lhs = cond.args[eq.lhsIdx];
      const rhs = cond.args[eq.rhsIdx];
      if (lhs !== undefined && rhs !== undefined) {
        const pL = stsExprPossibleAdtCtors(lhs, ctx);
        const pR = stsExprPossibleAdtCtors(rhs, ctx);
        if (pL !== undefined && pR !== undefined) {
          if ([...pL].every((c) => !pR.has(c))) return eq.invert;
          if (pL.size === 1 && pR.size === 1) return !eq.invert;
        }
      }
    }
  }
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
