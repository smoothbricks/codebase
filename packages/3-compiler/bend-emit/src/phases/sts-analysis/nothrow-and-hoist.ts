// Path-sensitive NoThrow fixed-point analysis and variable upper-bound initialization for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { adtCtors } from '../frontend.js';
import { children, type Expr, type Fn, MAX_SAFE_NAT, type Stmt } from '../ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../loop-superopt.js';
import {
  expandStsInlineCall,
  exprReadsVarName,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  refineStsMinBoundsForCond,
  refineStsMinBoundsForNatMatch,
  stsNatMaxBound,
  stsNatMinBound,
} from './range-bounds.js';
import type { StsCondInlineRule, StsNatRepr } from './types-and-helpers.js';

/** @checkfree */
export function initialFnVarBounds(f: Fn, loopOverrides?: ReadonlyMap<string, number>): CheckFree<Map<string, number>> {
  const bounds = new Map<string, number>();
  for (const param of f.params) {
    if (param.ty.k === 'u32') bounds.set(param.name, 0xffffffff);
    else if (param.ty.k === 'nat') bounds.set(param.name, loopOverrides?.get(param.name) ?? MAX_SAFE_NAT);
  }
  if (f.additiveAcc !== undefined) {
    if (f.additiveAcc.ty.k === 'u32') bounds.set(f.additiveAcc.name, 0xffffffff);
    else if (f.additiveAcc.ty.k === 'nat')
      bounds.set(f.additiveAcc.name, loopOverrides?.get(f.additiveAcc.name) ?? MAX_SAFE_NAT);
  }
  if (loopOverrides !== undefined) {
    for (const [k, v] of loopOverrides) {
      if (!bounds.has(k)) bounds.set(k, v);
    }
  }
  return bounds;
}

/** @checkfree */
export function initialFnVarMinBounds(
  f: Fn,
  loopMinOverrides?: ReadonlyMap<string, number>,
): CheckFree<Map<string, number>> {
  const mins = new Map<string, number>();
  for (const param of f.params) {
    if (param.ty.k === 'nat' || param.ty.k === 'u32') {
      const m = loopMinOverrides?.get(param.name);
      if (m !== undefined && m > 0) mins.set(param.name, m);
    }
  }
  if (loopMinOverrides !== undefined) {
    for (const [k, v] of loopMinOverrides) {
      if (v > 0 && !mins.has(k)) mins.set(k, v);
    }
  }
  return mins;
}

function isStsMatchExhaustive(
  s: Stmt & { readonly k: 'match' },
  varMinBounds: ReadonlyMap<string, number>,
  varMaxBounds: ReadonlyMap<string, number>,
): boolean {
  const covered = new Set(s.arms.map((a) => a.ctor));
  switch (s.ty.k) {
    case 'nat': {
      const sMin = varMinBounds.get(s.scrut) ?? 0;
      const sMax = varMaxBounds.get(s.scrut) ?? MAX_SAFE_NAT;
      const needZero = sMin === 0;
      const needSucc = sMax > 0;
      return s.dflt !== null || ((!needZero || covered.has('Zero')) && (!needSucc || covered.has('Succ')));
    }
    case 'bool':
      return s.dflt !== null || (covered.has('True') && covered.has('False'));
    case 'list':
      return s.dflt !== null || (covered.has('Nil') && covered.has('Con'));
    case 'adt': {
      const ctors = adtCtors(s.ty);
      if (ctors[0] === undefined) return false;

      return s.dflt !== null || ctors.every((c) => covered.has(c.name));
    }
    case 'u32':
      return false;
  }
}

/** @checkfree */
export function computeNoThrowFns(
  fns: readonly Fn[],
  natRepr: StsNatRepr,
  _nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  inlineBoolCalls?: ReadonlySet<string>,
  fnReturnBounds?: ReadonlyMap<string, number>,
  fnLoopVarBounds?: ReadonlyMap<string, ReadonlyMap<string, number>>,
  fnReturnMinBounds?: ReadonlyMap<string, number>,
  fnLoopVarMinBounds?: ReadonlyMap<string, ReadonlyMap<string, number>>,
): CheckFree<Set<string>> {
  const noThrow = new Set<string>();
  const mayThrowExpr = (e: Expr, current: ReadonlySet<string>, varBounds: ReadonlyMap<string, number>): boolean => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      if (mayThrowExpr(exp.cond, current, varBounds)) return true;
      const tBounds = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
      const fBounds = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
      return mayThrowExpr(exp.trueExpr, current, tBounds) || mayThrowExpr(exp.falseExpr, current, fBounds);
    }
    switch (e.k) {
      case 'natbin':
        if (
          natRepr !== 'u32' &&
          (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom') &&
          stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'natun':
        if (
          natRepr !== 'u32' &&
          (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra') &&
          stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT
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
    varMinBounds: ReadonlyMap<string, number>,
    boolCondEnv: ReadonlyMap<string, Expr>,
  ): boolean => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (let slotIdx = 0; slotIdx < step.updates.length; slotIdx++) {
          const u = step.updates[slotIdx];
          if (u === undefined) continue;
          if (u.k === 'cons' && mayThrowExpr(u.elem, current, varBounds)) return true;
          if (u.k === 'add') {
            if (mayThrowExpr(u.delta, current, varBounds)) return true;
            if (u.scalarKind === 'nat' && natRepr !== 'u32') {
              const afBound = varBounds.get(`__trmc_a_${slotIdx}`) ?? MAX_SAFE_NAT;
              const dBound = stsNatMaxBound(u.delta, varBounds, condRules, fnReturnBounds);
              if (afBound + dBound > MAX_SAFE_NAT) return true;
            }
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
        if (fnItem.rightFold !== undefined) {
          const step = matchRightFoldStep(s.e, fnItem.name, fnItem.rightFold);
          if (step !== null) {
            return (
              step.capturedExprs.some((ce) => mayThrowExpr(ce, current, varBounds)) ||
              step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds))
            );
          }
        }
        if (
          fnItem.recordTrmc !== undefined &&
          natRepr !== 'u32' &&
          fnItem.recordTrmc.addFields.some(
            (af) => af.scalarKind === 'nat' && (varBounds.get(`__trmc_a_${af.idx}`) ?? MAX_SAFE_NAT) >= MAX_SAFE_NAT,
          )
        ) {
          return true;
        }
        return mayThrowExpr(s.e, current, varBounds);
      }
      case 'let': {
        if (mayThrowExpr(s.e, current, varBounds)) return true;
        const nextBounds = new Map(varBounds);
        const nextMin = new Map(varMinBounds);
        const minEnv = {
          varMinBounds,
          varMaxBounds: varBounds,
          condRules,
          fnReturnMinBounds,
          fnReturnMaxBounds: fnReturnBounds,
          natRepr,
        };
        if (s.ty.k === 'u32') {
          nextBounds.set(s.n, 0xffffffff);
          nextMin.set(s.n, stsNatMinBound(s.e, minEnv));
        } else if (s.ty.k === 'nat') {
          nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, fnReturnBounds)));
          nextMin.set(s.n, stsNatMinBound(s.e, minEnv));
        } else {
          nextBounds.delete(s.n);
          nextMin.delete(s.n);
        }
        const nextCondEnv = new Map<string, Expr>();
        for (const [k, expr] of boolCondEnv) {
          if (k !== s.n && !exprReadsVarName(expr, s.n)) {
            nextCondEnv.set(k, expr);
          }
        }
        if (s.ty.k === 'bool') {
          nextCondEnv.set(s.n, s.e);
        }
        return mayThrowStmt(s.body, current, fnItem, isLoop, nextBounds, nextMin, nextCondEnv);
      }
      case 'match': {
        if (!isStsMatchExhaustive(s, varMinBounds, varBounds)) return true;
        if (s.ty.k === 'bool') {
          const condExpr = boolCondEnv.get(s.scrut);
          const minEnv = {
            varMinBounds,
            varMaxBounds: varBounds,
            condRules,
            fnReturnMinBounds,
            fnReturnMaxBounds: fnReturnBounds,
            natRepr,
          };
          const tBounds =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, true, varBounds, condRules, fnReturnBounds)
              : varBounds;
          const fBounds =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, false, varBounds, condRules, fnReturnBounds)
              : varBounds;
          const tMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, true, minEnv) : varMinBounds;
          const fMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, false, minEnv) : varMinBounds;
          for (const a of s.arms) {
            const armBounds = a.ctor === 'True' ? tBounds : a.ctor === 'False' ? fBounds : varBounds;
            const armMin = a.ctor === 'True' ? tMin : a.ctor === 'False' ? fMin : varMinBounds;
            if (mayThrowStmt(a.body, current, fnItem, isLoop, armBounds, armMin, boolCondEnv)) return true;
          }
          if (s.dflt !== null) {
            const hasTrue = s.arms.some((a) => a.ctor === 'True');
            const hasFalse = s.arms.some((a) => a.ctor === 'False');
            const dfltBounds = !hasTrue && hasFalse ? tBounds : hasTrue && !hasFalse ? fBounds : varBounds;
            const dfltMin = !hasTrue && hasFalse ? tMin : hasTrue && !hasFalse ? fMin : varMinBounds;
            if (mayThrowStmt(s.dflt, current, fnItem, isLoop, dfltBounds, dfltMin, boolCondEnv)) return true;
          }
          return false;
        }
        if (s.ty.k === 'nat') {
          const scrutMin = varMinBounds.get(s.scrut) ?? 0;
          const scrutMax = varBounds.get(s.scrut) ?? MAX_SAFE_NAT;
          for (const a of s.arms) {
            if (a.ctor === 'Zero' && scrutMin >= 1) continue;
            if (a.ctor === 'Succ' && scrutMax === 0) continue;
            const armBounds =
              a.ctor === 'Zero'
                ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varBounds)
                : a.ctor === 'Succ'
                  ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varBounds)
                  : varBounds;
            const armMin =
              a.ctor === 'Succ'
                ? refineStsMinBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varMinBounds)
                : varMinBounds;
            if (mayThrowStmt(a.body, current, fnItem, isLoop, armBounds, armMin, boolCondEnv)) return true;
          }
          if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds, varMinBounds, boolCondEnv))
            return true;
          return false;
        }
        for (const a of s.arms) {
          if (mayThrowStmt(a.body, current, fnItem, isLoop, varBounds, varMinBounds, boolCondEnv)) return true;
        }
        if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds, varMinBounds, boolCondEnv))
          return true;
        return false;
      }
    }
  };
  const emptyCondEnv = new Map<string, Expr>();
  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (noThrow.has(f.name)) continue;
      const isLoop =
        f.tailRecursive ||
        f.trmc === true ||
        f.recordTrmc !== undefined ||
        f.optionTrmc !== undefined ||
        f.rightFold !== undefined;
      if (f.recursive && !isLoop) continue;
      if (f.rightFold !== undefined) {
        if (f.rightFold.k === 'call' && !noThrow.has(f.rightFold.stepFn)) continue;
        if (
          f.rightFold.k === 'bin' &&
          f.rightFold.binKind === 'natbin' &&
          natRepr !== 'u32' &&
          (f.rightFold.op === 'add' ||
            f.rightFold.op === 'mul' ||
            f.rightFold.op === 'shl' ||
            f.rightFold.op === 'pow' ||
            f.rightFold.op === 'geom')
        ) {
          continue;
        }
      }
      if (
        !mayThrowStmt(
          f.body,
          noThrow,
          f,
          isLoop,
          initialFnVarBounds(f, fnLoopVarBounds?.get(f.name)),
          initialFnVarMinBounds(f, fnLoopVarMinBounds?.get(f.name)),
          emptyCondEnv,
        )
      ) {
        noThrow.add(f.name);
        changed = true;
      }
    }
  }
  return noThrow;
}
