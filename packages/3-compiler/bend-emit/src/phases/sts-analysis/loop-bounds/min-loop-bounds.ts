// Non-empty list counter detection, constant-replicate detection, and inductive loop-parameter min-bounds for STS/TS.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import {
  type Arm,
  children,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  isExhaustiveNatMatch,
  MAX_SAFE_NAT,
  type Stmt,
  type Ty,
} from '../../ir.js';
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

function isClosedConstAtom(e: Expr): boolean {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return true;
  if (e.k === 'ctor') return e.args.length === 0;
  if (e.k === 'cons') return isClosedConstAtom(e.h) && isClosedConstAtom(e.t);
  return false;
}

/**
 * Detect functions of the shape `f(n: Nat) -> List<T>` where `Zero -> []` and `Succ(p) -> C <> f(p)`
 * for a closed constant element `C` (e.g. `replicate_zero`). Small constant calls `f(0)`..`f(4)` can
 * fold directly into module-level `Immutable` list singletons without a runtime loop or allocation.
 */
/** @checkfree */
export function computeConstReplicateRules(fns: readonly Fn[]): CheckFree<Map<string, StsConstReplicateRule>> {
  const rules = new Map<string, StsConstReplicateRule>();
  for (const f of fns) {
    if (
      !f.recursive ||
      f.params.length !== 1 ||
      f.params[0]?.ty.k !== 'nat' ||
      f.ret.k !== 'list' ||
      f.body.k !== 'match' ||
      f.body.scrut !== f.params[0].name ||
      !isExhaustiveNatMatch(f.body)
    ) {
      continue;
    }
    const armMap = new Map<string, Arm>(f.body.arms.map((a) => [a.ctor, a]));
    const zArm = armMap.get('Zero')?.body;
    const sArm = armMap.get('Succ');
    const pb = sArm?.binds[0];
    if (
      zArm?.k === 'ret' &&
      zArm.e.k === 'nil' &&
      sArm?.body.k === 'ret' &&
      sArm.body.e.k === 'cons' &&
      pb !== undefined &&
      sArm.body.e.t.k === 'call' &&
      sArm.body.e.t.f === f.name &&
      sArm.body.e.t.args.length === 1 &&
      sArm.body.e.t.args[0]?.k === 'var' &&
      sArm.body.e.t.args[0].n === pb.n &&
      !exprReadsVar(sArm.body.e.h, pb.n) &&
      !exprCalls(sArm.body.e.h, f.name) &&
      isClosedConstAtom(sArm.body.e.h)
    ) {
      rules.set(f.name, { elTy: f.ret.el, elemExpr: sArm.body.e.h });
    }
  }
  return rules;
}

/**
 * Detect 1-arg `List<T> -> Nat` additive tail-recursive length/positive-weight counters `f(xs)`
 * whose `Con` branch unconditionally steps `f(tail)` adding `>= 1` to an accumulator initialized `>= 0`.
 * Calling such `f(xs)` when `xs` is proven `'Con'` (`nonEmptyListVars`) guarantees result `>= 1`.
 */
/** @checkfree */
function extractListAccStep(
  f: Fn,
  listParamName: string,
  accName: string,
  accArgIdx: number,
  listArgIdx: number,
): number | null {
  if (f.body.k !== 'match' || f.body.ty.k !== 'list' || f.body.scrut !== listParamName) return null;
  const armMap = new Map<string, Arm>(f.body.arms.map((a) => [a.ctor, a]));
  const nilArm = armMap.get('Nil')?.body;
  const conArm = armMap.get('Con');
  const tailBind = conArm?.binds[1];
  if (
    nilArm?.k !== 'ret' ||
    nilArm.e.k !== 'var' ||
    nilArm.e.n !== accName ||
    conArm?.body.k !== 'ret' ||
    conArm.body.e.k !== 'call' ||
    conArm.body.e.f !== f.name ||
    conArm.body.e.args.length !== 2 ||
    tailBind === undefined ||
    conArm.body.e.args[listArgIdx]?.k !== 'var' ||
    conArm.body.e.args[listArgIdx]?.n !== tailBind.n
  ) {
    return null;
  }
  const stepAcc = conArm.body.e.args[accArgIdx];
  if (stepAcc?.k === 'natbin' && stepAcc.op === 'add') {
    if (stepAcc.a.k === 'var' && stepAcc.a.n === accName && stepAcc.b.k === 'nat') return stepAcc.b.v;
    if (stepAcc.b.k === 'var' && stepAcc.b.n === accName && stepAcc.a.k === 'nat') return stepAcc.a.v;
  }
  return null;
}

/** @checkfree */
export function computeExactListLenFns(fns: readonly Fn[]): CheckFree<Set<string>> {
  const out = new Set<string>();
  const twoArgHelpers = new Map<string, { readonly listIdx: number; readonly accIdx: number }>();
  for (const f of fns) {
    if (f.tailRecursive && f.ret.k === 'nat') {
      if (
        f.params.length === 1 &&
        f.params[0]?.ty.k === 'list' &&
        f.additiveAcc !== undefined &&
        f.additiveAcc.ty.k === 'nat' &&
        f.additiveAcc.initExpr === undefined &&
        (f.additiveAcc.init ?? 0) === 0
      ) {
        if (extractListAccStep(f, f.params[0].name, f.additiveAcc.name, 1, 0) === 1) out.add(f.name);
      } else if (f.params.length === 2 && f.additiveAcc === undefined) {
        const [p0, p1] = f.params;
        if (p0?.ty.k === 'list' && p1?.ty.k === 'nat' && extractListAccStep(f, p0.name, p1.name, 1, 0) === 1) {
          twoArgHelpers.set(f.name, { listIdx: 0, accIdx: 1 });
        } else if (p1?.ty.k === 'list' && p0?.ty.k === 'nat' && extractListAccStep(f, p1.name, p0.name, 0, 1) === 1) {
          twoArgHelpers.set(f.name, { listIdx: 1, accIdx: 0 });
        }
      }
    }
  }
  for (const f of fns) {
    if (
      !f.recursive &&
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.ret.k === 'nat' &&
      f.body.k === 'ret' &&
      f.body.e.k === 'call'
    ) {
      const h = twoArgHelpers.get(f.body.e.f);
      if (h !== undefined && f.body.e.args.length === 2) {
        const lArg = f.body.e.args[h.listIdx];
        const aArg = f.body.e.args[h.accIdx];
        if (lArg?.k === 'var' && lArg.n === f.params[0].name && aArg?.k === 'nat' && aArg.v === 0) out.add(f.name);
      }
    }
  }
  return out;
}

export function computeNonEmptyListPosFns(fns: readonly Fn[], natRepr: StsNatRepr): CheckFree<Set<string>> {
  const out = new Set<string>();
  if (natRepr === 'u32') return out;
  const twoArgPos = new Map<string, { readonly listIdx: number; readonly accIdx: number }>();
  for (const f of fns) {
    if (!f.tailRecursive || f.ret.k !== 'nat') continue;
    if (
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.additiveAcc !== undefined &&
      f.additiveAcc.ty.k === 'nat' &&
      f.additiveAcc.initExpr === undefined &&
      (f.additiveAcc.init ?? 0) >= 0
    ) {
      const step = extractListAccStep(f, f.params[0].name, f.additiveAcc.name, 1, 0);
      if (step !== null && step >= 1) out.add(f.name);
    } else if (f.params.length === 2 && f.additiveAcc === undefined) {
      const [p0, p1] = f.params;
      if (p0?.ty.k === 'list' && p1?.ty.k === 'nat' && (extractListAccStep(f, p0.name, p1.name, 1, 0) ?? 0) >= 1) {
        twoArgPos.set(f.name, { listIdx: 0, accIdx: 1 });
      } else if (
        p1?.ty.k === 'list' &&
        p0?.ty.k === 'nat' &&
        (extractListAccStep(f, p1.name, p0.name, 0, 1) ?? 0) >= 1
      ) {
        twoArgPos.set(f.name, { listIdx: 1, accIdx: 0 });
      }
    }
  }
  for (const f of fns) {
    if (
      !f.recursive &&
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.ret.k === 'nat' &&
      f.body.k === 'ret' &&
      f.body.e.k === 'call'
    ) {
      const h = twoArgPos.get(f.body.e.f);
      if (h !== undefined && f.body.e.args.length === 2) {
        const lArg = f.body.e.args[h.listIdx];
        const aArg = f.body.e.args[h.accIdx];
        if (lArg?.k === 'var' && lArg.n === f.params[0].name && aArg?.k === 'nat' && aArg.v >= 0) out.add(f.name);
      }
    }
  }
  return out;
}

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
          onSelfTail({ args: s.e.args, varMinBounds: varMin, varMaxBounds: varMax, nonEmptyListVars: nonEmpty });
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

  const out = new Map<string, Map<string, number>>();
  for (const f of fns) {
    if (!f.tailRecursive || exportedNames.has(f.name) || (extCallCounts.get(f.name) ?? 0) === 0) continue;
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
