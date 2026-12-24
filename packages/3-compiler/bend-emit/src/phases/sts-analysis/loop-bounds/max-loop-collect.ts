// Acyclic list-spine trip bounds and unexported countdown-fuel loop conservation bounds for STS/TS.
import type { Acyclic } from '@smoothbricks/aspects';
import { children, type Expr, type Fn, MAX_SAFE_NAT, type Stmt } from '../../ir.js';
import { initialFnVarBounds } from '../nothrow-and-hoist.js';
import {
  expandStsInlineCall,
  exprReadsVarName,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  stsNatMaxBound,
} from '../range-bounds.js';
import type { StsCondInlineRule } from '../types-and-helpers.js';

/**
 * Every Acyclic `__List_Con` node occupies >= 24 bytes in <= 2^47-byte 64-bit user virtual address space
 * and has `.tail` out-degree 1, so any finite list traversal (even with arbitrary DAG tail sharing)
 * executes strictly fewer than 2^43 steps.
 */
export const MAX_STEP_DELTA = 16;

export interface SelfTailCallSite extends Acyclic {
  readonly args: readonly Expr[];
  readonly listTailOf: ReadonlyMap<string, string>;
  readonly natPredOf: ReadonlyMap<string, string>;
  readonly varBounds: ReadonlyMap<string, number>;
  readonly letEnv: ReadonlyMap<string, Expr>;
}

export function resolveLetVar(e: Expr, letEnv: ReadonlyMap<string, Expr>, depth = 0): Expr {
  if (depth < 4 && e.k === 'var') {
    const bound = letEnv.get(e.n);
    if (bound !== undefined) return resolveLetVar(bound, letEnv, depth + 1);
  }
  return e;
}

export function extractAccStepDelta(
  rawArg: Expr,
  accName: string,
  site: SelfTailCallSite,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds: ReadonlyMap<string, number>,
): number | null {
  const e = resolveLetVar(rawArg, site.letEnv);
  const inlined = expandStsInlineCall(e, condRules);
  if (inlined !== null) {
    const dTrue = extractAccStepDelta(inlined.trueExpr, accName, site, condRules, fnReturnBounds);
    if (dTrue === null) return null;
    const dFalse = extractAccStepDelta(inlined.falseExpr, accName, site, condRules, fnReturnBounds);
    return dFalse === null ? null : Math.max(dTrue, dFalse);
  }
  if (e.k === 'var' && e.n === accName) return 0;
  if (e.k === 'natbin' && e.op === 'add') {
    const lhs = resolveLetVar(e.a, site.letEnv);
    const rhs = resolveLetVar(e.b, site.letEnv);
    if (lhs.k === 'var' && lhs.n === accName) {
      const db = stsNatMaxBound(rhs, site.varBounds, condRules, fnReturnBounds);
      return db <= MAX_STEP_DELTA ? db : null;
    }
    if (rhs.k === 'var' && rhs.n === accName) {
      const da = stsNatMaxBound(lhs, site.varBounds, condRules, fnReturnBounds);
      return da <= MAX_STEP_DELTA ? da : null;
    }
  }
  return null;
}

export function collectSelfTailCalls(
  f: Fn,
  baseBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds: ReadonlyMap<string, number>,
): SelfTailCallSite[] {
  const sites: SelfTailCallSite[] = [];
  const paramSet = new Set(f.params.map((p) => p.name));
  const walk = (
    s: Stmt,
    listTailOf: ReadonlyMap<string, string>,
    natPredOf: ReadonlyMap<string, string>,
    varBounds: ReadonlyMap<string, number>,
    letEnv: ReadonlyMap<string, Expr>,
    boolCondEnv: ReadonlyMap<string, Expr>,
  ): void => {
    switch (s.k) {
      case 'unreachable':
        return;
      case 'ret':
        if (s.e.k === 'call' && s.e.f === f.name) {
          sites.push({
            args: s.e.args,
            listTailOf,
            natPredOf,
            varBounds,
            letEnv,
          });
        }
        return;
      case 'let': {
        const nextBounds = new Map(varBounds);
        if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
        else if (s.ty.k === 'nat') {
          nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, fnReturnBounds)));
        } else nextBounds.delete(s.n);
        const nextLet = new Map(letEnv);
        nextLet.set(s.n, s.e);
        const nextTail = new Map(listTailOf);
        nextTail.delete(s.n);
        const nextPred = new Map(natPredOf);
        nextPred.delete(s.n);
        const nextCond = new Map<string, Expr>();
        for (const [k, expr] of boolCondEnv) {
          if (k !== s.n && !exprReadsVarName(expr, s.n)) nextCond.set(k, expr);
        }
        if (s.ty.k === 'bool') nextCond.set(s.n, s.e);
        walk(s.body, nextTail, nextPred, nextBounds, nextLet, nextCond);
        return;
      }
      case 'match': {
        if (s.ty.k === 'list' && paramSet.has(s.scrut)) {
          for (const a of s.arms) {
            const nextTail = new Map(listTailOf);
            if (a.ctor === 'Con' && a.binds[1] !== undefined) nextTail.set(a.binds[1].n, s.scrut);
            walk(a.body, nextTail, natPredOf, varBounds, letEnv, boolCondEnv);
          }
          if (s.dflt !== null) walk(s.dflt, listTailOf, natPredOf, varBounds, letEnv, boolCondEnv);
          return;
        }
        if (s.ty.k === 'nat') {
          for (const a of s.arms) {
            const nextPred = new Map(natPredOf);
            if (a.ctor === 'Succ' && a.binds[0] !== undefined && paramSet.has(s.scrut)) {
              nextPred.set(a.binds[0].n, s.scrut);
            }
            const armBounds =
              a.ctor === 'Zero'
                ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varBounds)
                : a.ctor === 'Succ'
                  ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varBounds)
                  : varBounds;
            walk(a.body, listTailOf, nextPred, armBounds, letEnv, boolCondEnv);
          }
          if (s.dflt !== null) walk(s.dflt, listTailOf, natPredOf, varBounds, letEnv, boolCondEnv);
          return;
        }
        if (s.ty.k === 'bool') {
          const condExpr = boolCondEnv.get(s.scrut);
          const tB =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, true, varBounds, condRules, fnReturnBounds)
              : varBounds;
          const fB =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, false, varBounds, condRules, fnReturnBounds)
              : varBounds;
          for (const a of s.arms) {
            walk(
              a.body,
              listTailOf,
              natPredOf,
              a.ctor === 'True' ? tB : a.ctor === 'False' ? fB : varBounds,
              letEnv,
              boolCondEnv,
            );
          }
          if (s.dflt !== null) walk(s.dflt, listTailOf, natPredOf, varBounds, letEnv, boolCondEnv);
          return;
        }
        for (const a of s.arms) walk(a.body, listTailOf, natPredOf, varBounds, letEnv, boolCondEnv);
        if (s.dflt !== null) walk(s.dflt, listTailOf, natPredOf, varBounds, letEnv, boolCondEnv);
      }
    }
  };
  walk(f.body, new Map(), new Map(), baseBounds, new Map(), new Map());
  return sites;
}

export function collectExternalCallArgMaxBounds(
  fns: readonly Fn[],
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds: ReadonlyMap<string, number>,
  loopBounds: ReadonlyMap<string, ReadonlyMap<string, number>>,
): Map<string, number[]> {
  const callCounts = new Map<string, number>();
  const argMax = new Map<string, number[]>();
  const fnMap = new Map(fns.map((f) => [f.name, f]));
  const visitExpr = (e: Expr, callerName: string, varBounds: ReadonlyMap<string, number>): void => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      visitExpr(inlined.cond, callerName, varBounds);
      visitExpr(
        inlined.trueExpr,
        callerName,
        refineStsBoundsForCond(inlined.cond, true, varBounds, condRules, fnReturnBounds),
      );
      visitExpr(
        inlined.falseExpr,
        callerName,
        refineStsBoundsForCond(inlined.cond, false, varBounds, condRules, fnReturnBounds),
      );
      return;
    }
    if (e.k === 'call' && e.f !== callerName) {
      const target = fnMap.get(e.f);
      if (target !== undefined) {
        callCounts.set(e.f, (callCounts.get(e.f) ?? 0) + 1);
        let cur = argMax.get(e.f);
        if (cur === undefined) {
          cur = target.params.map(() => 0);
          argMax.set(e.f, cur);
        }
        e.args.forEach((a, idx) => {
          if (target.params[idx]?.ty.k === 'nat') {
            const b = Math.min(MAX_SAFE_NAT, stsNatMaxBound(a, varBounds, condRules, fnReturnBounds));
            if (b > (cur[idx] ?? 0)) cur[idx] = b;
          }
        });
      }
    }
    for (const ch of children(e)) visitExpr(ch, callerName, varBounds);
  };
  const visitStmt = (
    s: Stmt,
    caller: Fn,
    varBounds: ReadonlyMap<string, number>,
    boolCondEnv: ReadonlyMap<string, Expr>,
  ): void => {
    if (s.k === 'ret') {
      if (caller.tailRecursive && s.e.k === 'call' && s.e.f === caller.name) {
        for (const a of s.e.args) visitExpr(a, caller.name, varBounds);
        return;
      }
      visitExpr(s.e, caller.name, varBounds);
    } else if (s.k === 'let') {
      visitExpr(s.e, caller.name, varBounds);
      const next = new Map(varBounds);
      if (s.ty.k === 'u32') next.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat')
        next.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, fnReturnBounds)));
      const nextCond = new Map<string, Expr>();
      for (const [k, ex] of boolCondEnv) if (k !== s.n && !exprReadsVarName(ex, s.n)) nextCond.set(k, ex);
      if (s.ty.k === 'bool') nextCond.set(s.n, s.e);
      visitStmt(s.body, caller, next, nextCond);
    } else if (s.k === 'match') {
      for (const a of s.arms) visitStmt(a.body, caller, varBounds, boolCondEnv);
      if (s.dflt !== null) visitStmt(s.dflt, caller, varBounds, boolCondEnv);
    }
  };
  for (const f of fns) {
    visitStmt(f.body, f, initialFnVarBounds(f, loopBounds.get(f.name)), new Map());
  }
  const result = new Map<string, number[]>();
  for (const [name, arr] of argMax) {
    if ((callCounts.get(name) ?? 0) > 0) result.set(name, arr);
  }
  return result;
}

export function exprCallsFn(e: Expr, target: string): boolean {
  if (e.k === 'call' && e.f === target) return true;
  return children(e).some((c) => exprCallsFn(c, target));
}
