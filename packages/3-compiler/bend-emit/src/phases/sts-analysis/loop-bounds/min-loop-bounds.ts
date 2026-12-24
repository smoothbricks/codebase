// Inductive loop-parameter lower-bound (NonZero) inference with countdown widening for STS/TS.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import { children, type Expr, type Fn, MAX_SAFE_NAT, type Stmt, type Ty } from '../../ir.js';
import { initialFnVarBounds } from '../nothrow-and-hoist.js';
import {
  expandStsInlineCall,
  exprReadsVarName,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  refineStsMinBoundsForCond,
  refineStsMinBoundsForNatMatch,
  type StsLowerBoundEnv,
  stsNatMaxBound,
  stsNatMinBound,
} from '../range-bounds.js';
import type { StsCondInlineRule, StsConstReplicateRule, StsNatRepr } from '../types-and-helpers.js';

interface MinSelfSite extends Acyclic {
  readonly args: readonly Expr[];
  readonly varMinBounds: ReadonlyMap<string, number>;
  readonly varMaxBounds: ReadonlyMap<string, number>;
  readonly nonEmptyListVars: ReadonlySet<string>;
}

/**
 * Compute inductive lower bounds (`>= 1`, etc.) on unexported tail-recursive function parameters
 * whenever all external entry calls supply `>= M` and every self-tail call preserves `>= M`.
 */
/** @checkfree */
export function computeStsLoopVarMinBounds(
  fns: readonly Fn[],
  exportedNames: ReadonlySet<string>,
  natRepr: StsNatRepr,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnMinBounds: ReadonlyMap<string, number>,
  fnReturnMaxBounds: ReadonlyMap<string, number>,
  fnLoopVarMaxBounds: ReadonlyMap<string, ReadonlyMap<string, number>>,
  nonEmptyListPosFns: ReadonlySet<string>,
  exactListLenFns?: ReadonlySet<string>,
  constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>,
): CheckFree<Map<string, Map<string, number>>> {
  const fnMap = new Map(fns.map((f) => [f.name, f]));
  const extCallCounts = new Map<string, number>();
  const extArgMin = new Map<string, number[]>();

  const makeEnv = (
    varMinBounds: ReadonlyMap<string, number>,
    varMaxBounds: ReadonlyMap<string, number>,
    nonEmptyListVars: ReadonlySet<string>,
  ): StsLowerBoundEnv => ({
    varMinBounds,
    varMaxBounds,
    condRules,
    fnReturnMinBounds,
    fnReturnMaxBounds,
    nonEmptyListVars,
    nonEmptyListPosFns,
    exactListLenFns,
    constReplicateRules,
    natRepr,
  });

  const visitExtExpr = (
    e: Expr,
    callerName: string,
    varMin: ReadonlyMap<string, number>,
    varMax: ReadonlyMap<string, number>,
    nonEmpty: ReadonlySet<string>,
  ): void => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      visitExtExpr(inlined.cond, callerName, varMin, varMax, nonEmpty);
      const env = makeEnv(varMin, varMax, nonEmpty);
      visitExtExpr(
        inlined.trueExpr,
        callerName,
        refineStsMinBoundsForCond(inlined.cond, true, env),
        refineStsBoundsForCond(inlined.cond, true, varMax, condRules, fnReturnMaxBounds),
        nonEmpty,
      );
      visitExtExpr(
        inlined.falseExpr,
        callerName,
        refineStsMinBoundsForCond(inlined.cond, false, env),
        refineStsBoundsForCond(inlined.cond, false, varMax, condRules, fnReturnMaxBounds),
        nonEmpty,
      );
      return;
    }
    if (e.k === 'call' && e.f !== callerName) {
      const target = fnMap.get(e.f);
      if (target !== undefined) {
        extCallCounts.set(e.f, (extCallCounts.get(e.f) ?? 0) + 1);
        let cur = extArgMin.get(e.f);
        if (cur === undefined) {
          cur = target.params.map(() => MAX_SAFE_NAT);
          extArgMin.set(e.f, cur);
        }
        const env = makeEnv(varMin, varMax, nonEmpty);
        e.args.forEach((a, idx) => {
          const pTy: Ty | undefined = target.params[idx]?.ty;
          if (pTy?.k === 'nat' || pTy?.k === 'u32') {
            const b = stsNatMinBound(a, env);
            if (b < (cur[idx] ?? MAX_SAFE_NAT)) cur[idx] = b;
          } else {
            cur[idx] = 0;
          }
        });
      }
    }
    for (const ch of children(e)) visitExtExpr(ch, callerName, varMin, varMax, nonEmpty);
  };

  const walkBody = (
    s: Stmt,
    owner: Fn,
    varMin: ReadonlyMap<string, number>,
    varMax: ReadonlyMap<string, number>,
    nonEmpty: ReadonlySet<string>,
    boolCondEnv: ReadonlyMap<string, Expr>,
    onSelfTail?: (site: MinSelfSite) => void,
  ): void => {
    if (s.k === 'ret') {
      if (owner.tailRecursive && s.e.k === 'call' && s.e.f === owner.name) {
        if (onSelfTail !== undefined) {
          onSelfTail({
            args: s.e.args,
            varMinBounds: varMin,
            varMaxBounds: varMax,
            nonEmptyListVars: nonEmpty,
          });
        } else {
          for (const a of s.e.args) visitExtExpr(a, owner.name, varMin, varMax, nonEmpty);
        }
        return;
      }
      if (onSelfTail === undefined) visitExtExpr(s.e, owner.name, varMin, varMax, nonEmpty);
      return;
    }
    if (s.k === 'let') {
      if (onSelfTail === undefined) visitExtExpr(s.e, owner.name, varMin, varMax, nonEmpty);
      const nextMax = new Map(varMax);
      const nextMin = new Map(varMin);
      if (s.ty.k === 'u32') {
        nextMax.set(s.n, 0xffffffff);
        nextMin.set(s.n, stsNatMinBound(s.e, makeEnv(varMin, varMax, nonEmpty)));
      } else if (s.ty.k === 'nat') {
        nextMax.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varMax, condRules, fnReturnMaxBounds)));
        nextMin.set(s.n, stsNatMinBound(s.e, makeEnv(varMin, varMax, nonEmpty)));
      } else {
        nextMax.delete(s.n);
        nextMin.delete(s.n);
      }
      const nextNonEmpty = new Set(nonEmpty);
      if (s.ty.k === 'list' && (s.e.k === 'cons' || (s.e.k === 'var' && nonEmpty.has(s.e.n)))) {
        nextNonEmpty.add(s.n);
      } else {
        nextNonEmpty.delete(s.n);
      }
      const nextCond = new Map<string, Expr>();
      for (const [k, ex] of boolCondEnv) if (k !== s.n && !exprReadsVarName(ex, s.n)) nextCond.set(k, ex);
      if (s.ty.k === 'bool') nextCond.set(s.n, s.e);
      walkBody(s.body, owner, nextMin, nextMax, nextNonEmpty, nextCond, onSelfTail);
      return;
    }
    if (s.k === 'match') {
      if (s.ty.k === 'bool') {
        const condExpr = boolCondEnv.get(s.scrut);
        const env = makeEnv(varMin, varMax, nonEmpty);
        const tMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, true, env) : varMin;
        const fMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, false, env) : varMin;
        const tMax =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, true, varMax, condRules, fnReturnMaxBounds)
            : varMax;
        const fMax =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, false, varMax, condRules, fnReturnMaxBounds)
            : varMax;
        for (const a of s.arms) {
          walkBody(
            a.body,
            owner,
            a.ctor === 'True' ? tMin : a.ctor === 'False' ? fMin : varMin,
            a.ctor === 'True' ? tMax : a.ctor === 'False' ? fMax : varMax,
            nonEmpty,
            boolCondEnv,
            onSelfTail,
          );
        }
        if (s.dflt !== null) walkBody(s.dflt, owner, varMin, varMax, nonEmpty, boolCondEnv, onSelfTail);
        return;
      }
      if (s.ty.k === 'nat') {
        for (const a of s.arms) {
          const armMin =
            a.ctor === 'Succ' ? refineStsMinBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varMin) : varMin;
          const armMax =
            a.ctor === 'Zero'
              ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varMax)
              : a.ctor === 'Succ'
                ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varMax)
                : varMax;
          walkBody(a.body, owner, armMin, armMax, nonEmpty, boolCondEnv, onSelfTail);
        }
        if (s.dflt !== null) walkBody(s.dflt, owner, varMin, varMax, nonEmpty, boolCondEnv, onSelfTail);
        return;
      }
      for (const a of s.arms) {
        const armNonEmpty = s.ty.k === 'list' && a.ctor === 'Con' ? new Set([...nonEmpty, s.scrut]) : nonEmpty;
        walkBody(a.body, owner, varMin, varMax, armNonEmpty, boolCondEnv, onSelfTail);
      }
      if (s.dflt !== null) walkBody(s.dflt, owner, varMin, varMax, nonEmpty, boolCondEnv, onSelfTail);
    }
  };

  for (const f of fns) {
    walkBody(f.body, f, new Map(), initialFnVarBounds(f, fnLoopVarMaxBounds.get(f.name)), new Set(), new Map());
  }

  const rightFoldStepFns = new Set(fns.flatMap((fn) => (fn.rightFold?.k === 'call' ? [fn.rightFold.stepFn] : [])));
  const out = new Map<string, Map<string, number>>();
  for (const f of fns) {
    if (exportedNames.has(f.name) || rightFoldStepFns.has(f.name) || (extCallCounts.get(f.name) ?? 0) === 0) continue;
    if (!f.recursive) {
      const entryMins = extArgMin.get(f.name);
      if (entryMins !== undefined) {
        const finalMap = new Map<string, number>();
        f.params.forEach((p, idx) => {
          const m = entryMins[idx] ?? 0;
          if (m > 0 && m < MAX_SAFE_NAT && (p.ty.k === 'nat' || p.ty.k === 'u32')) finalMap.set(p.name, m);
        });
        if (finalMap.size > 0) out.set(f.name, finalMap);
      }
      continue;
    }
    if (!f.tailRecursive) continue;
    const entryMins = extArgMin.get(f.name);
    if (entryMins === undefined || entryMins.every((v) => v <= 0)) continue;
    const curMins = [...entryMins];
    const baseMax = initialFnVarBounds(f, fnLoopVarMaxBounds.get(f.name));
    for (let iter = 0; iter < f.params.length * 2 + 2; iter++) {
      const seedMin = new Map<string, number>();
      f.params.forEach((p, idx) => {
        const m = curMins[idx] ?? 0;
        if (m > 0 && (p.ty.k === 'nat' || p.ty.k === 'u32')) seedMin.set(p.name, m);
      });
      if (seedMin.size === 0) break;
      const sites: MinSelfSite[] = [];
      walkBody(f.body, f, seedMin, baseMax, new Set(), new Map(), (st) => sites.push(st));
      let changed = false;
      f.params.forEach((p, idx) => {
        const prev = curMins[idx] ?? 0;
        if (prev <= 0 || (p.ty.k !== 'nat' && p.ty.k !== 'u32')) return;
        let nextM = prev;
        for (const st of sites) {
          const arg = st.args[idx];
          if (arg === undefined) {
            nextM = 0;
            break;
          }
          const b = stsNatMinBound(arg, makeEnv(st.varMinBounds, st.varMaxBounds, st.nonEmptyListVars));
          if (b < nextM) nextM = b;
        }
        if (nextM < prev) {
          curMins[idx] = nextM >= 1 && prev > 1 ? 1 : 0;
          changed = true;
        }
      });
      if (!changed) break;
    }
    const finalMap = new Map<string, number>();
    f.params.forEach((p, idx) => {
      const m = curMins[idx] ?? 0;
      if (m > 0 && (p.ty.k === 'nat' || p.ty.k === 'u32')) finalMap.set(p.name, m);
    });
    if (finalMap.size > 0) out.set(f.name, finalMap);
  }
  return out;
}
