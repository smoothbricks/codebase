// Interprocedural fixed-point upper-bound and lower-bound (NonZero) inference on scalar Nat/U32 returns for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { type Expr, type Fn, MAX_SAFE_NAT, type Stmt } from '../ir.js';
import { initialFnVarBounds, initialFnVarMinBounds } from './nothrow-and-hoist.js';
import {
  exprReadsVarName,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  refineStsMinBoundsForCond,
  refineStsMinBoundsForNatMatch,
  staticConstListLength,
  type StsLowerBoundEnv,
  stsNatMaxBound,
  stsNatMinBound,
} from './range-bounds.js';
import type { StsCondInlineRule, StsConstReplicateRule, StsNatRepr } from './types-and-helpers.js';

function stmtReturnMaxBound(
  s: Stmt,
  fnItem: Fn,
  varBounds: ReadonlyMap<string, number>,
  boolCondEnv: ReadonlyMap<string, Expr>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  currentBounds: ReadonlyMap<string, number>,
): number | null {
  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret': {
      if (fnItem.tailRecursive && s.e.k === 'call' && s.e.f === fnItem.name) {
        return null;
      }
      return Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, currentBounds));
    }
    case 'let': {
      const nextBounds = new Map(varBounds);
      if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat') {
        nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, currentBounds)));
      } else {
        nextBounds.delete(s.n);
      }
      const nextCondEnv = new Map<string, Expr>();
      for (const [k, expr] of boolCondEnv) {
        if (k !== s.n && !exprReadsVarName(expr, s.n)) {
          nextCondEnv.set(k, expr);
        }
      }
      if (s.ty.k === 'bool') nextCondEnv.set(s.n, s.e);
      return stmtReturnMaxBound(s.body, fnItem, nextBounds, nextCondEnv, condRules, currentBounds);
    }
    case 'match': {
      let acc: number | null = null;
      const join = (b: number | null): void => {
        if (b !== null) acc = acc === null ? b : Math.max(acc, b);
      };
      if (s.ty.k === 'bool') {
        const condExpr = boolCondEnv.get(s.scrut);
        const tBounds =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, true, varBounds, condRules, currentBounds)
            : varBounds;
        const fBounds =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, false, varBounds, condRules, currentBounds)
            : varBounds;
        for (const a of s.arms) {
          const armBounds = a.ctor === 'True' ? tBounds : a.ctor === 'False' ? fBounds : varBounds;
          join(stmtReturnMaxBound(a.body, fnItem, armBounds, boolCondEnv, condRules, currentBounds));
        }
        if (s.dflt !== null) {
          const hasTrue = s.arms.some((a) => a.ctor === 'True');
          const hasFalse = s.arms.some((a) => a.ctor === 'False');
          const dfltBounds = !hasTrue && hasFalse ? tBounds : hasTrue && !hasFalse ? fBounds : varBounds;
          join(stmtReturnMaxBound(s.dflt, fnItem, dfltBounds, boolCondEnv, condRules, currentBounds));
        }
        return acc;
      }
      if (s.ty.k === 'nat') {
        for (const a of s.arms) {
          const armBounds =
            a.ctor === 'Zero'
              ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varBounds)
              : a.ctor === 'Succ'
                ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varBounds)
                : varBounds;
          join(stmtReturnMaxBound(a.body, fnItem, armBounds, boolCondEnv, condRules, currentBounds));
        }
        if (s.dflt !== null) {
          join(stmtReturnMaxBound(s.dflt, fnItem, varBounds, boolCondEnv, condRules, currentBounds));
        }
        return acc;
      }
      for (const a of s.arms) {
        join(stmtReturnMaxBound(a.body, fnItem, varBounds, boolCondEnv, condRules, currentBounds));
      }
      if (s.dflt !== null) {
        join(stmtReturnMaxBound(s.dflt, fnItem, varBounds, boolCondEnv, condRules, currentBounds));
      }
      return acc;
    }
  }
}

/** @checkfree */
export function computeFnNatReturnBounds(
  fns: readonly Fn[],
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnLoopVarBounds?: ReadonlyMap<string, ReadonlyMap<string, number>>,
): CheckFree<Map<string, number>> {
  const bounds = new Map<string, number>();
  for (const f of fns) {
    if (f.ret.k === 'u32') bounds.set(f.name, 0xffffffff);
  }
  const candidates = fns.filter((f) => f.ret.k === 'nat' && (!f.recursive || f.tailRecursive === true));
  const emptyCond = new Map<string, Expr>();
  for (let pass = 0; pass < 6; pass++) {
    let changed = false;
    for (const f of candidates) {
      const inferred = stmtReturnMaxBound(
        f.body,
        f,
        initialFnVarBounds(f, fnLoopVarBounds?.get(f.name)),
        emptyCond,
        condRules,
        bounds,
      );
      if (inferred === null || !Number.isFinite(inferred) || inferred >= MAX_SAFE_NAT) continue;
      const clamped = Math.max(0, Math.min(MAX_SAFE_NAT, Math.floor(inferred)));
      const prev = bounds.get(f.name);
      if (prev === undefined || clamped !== prev) {
        bounds.set(f.name, clamped);
        changed = true;
      }
    }
    if (!changed) break;
  }
  return bounds;
}

interface MinReturnWalkEnv {
  readonly fnItem: Fn;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly currentMinBounds: ReadonlyMap<string, number>;
  readonly fnReturnMaxBounds: ReadonlyMap<string, number>;
  readonly nonEmptyListPosFns: ReadonlySet<string>;
  readonly exactListLenFns?: ReadonlySet<string>;
  readonly constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>;
  readonly natRepr: StsNatRepr;
}

function stmtReturnMinBound(
  s: Stmt,
  varMin: ReadonlyMap<string, number>,
  varMax: ReadonlyMap<string, number>,
  nonEmpty: ReadonlySet<string>,
  boolCondEnv: ReadonlyMap<string, Expr>,
  w: MinReturnWalkEnv,
  letListEnv: ReadonlyMap<string, Expr> = new Map(),
): number | null {
  const mkEnv = (
    vMin: ReadonlyMap<string, number>,
    vMax: ReadonlyMap<string, number>,
    ne: ReadonlySet<string>,
  ): StsLowerBoundEnv => ({
    varMinBounds: vMin,
    varMaxBounds: vMax,
    condRules: w.condRules,
    fnReturnMinBounds: w.currentMinBounds,
    fnReturnMaxBounds: w.fnReturnMaxBounds,
    nonEmptyListVars: ne,
    nonEmptyListPosFns: w.nonEmptyListPosFns,
    exactListLenFns: w.exactListLenFns,
    constReplicateRules: w.constReplicateRules,
    natRepr: w.natRepr,
  });

  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret': {
      if (w.fnItem.tailRecursive && s.e.k === 'call' && s.e.f === w.fnItem.name) return null;
      return Math.max(0, stsNatMinBound(s.e, mkEnv(varMin, varMax, nonEmpty)));
    }
    case 'let': {
      const nextMax = new Map(varMax);
      const nextMin = new Map(varMin);
      const nextListEnv = new Map(letListEnv);
      if (s.ty.k === 'list') nextListEnv.set(s.n, s.e);
      else nextListEnv.delete(s.n);
      if (s.ty.k === 'u32') {
        nextMax.set(s.n, 0xffffffff);
        nextMin.set(s.n, stsNatMinBound(s.e, mkEnv(varMin, varMax, nonEmpty)));
      } else if (s.ty.k === 'nat') {
        let sl: number | null = null;
        if (
          s.e.k === 'call' &&
          s.e.args.length === 1 &&
          s.e.args[0] !== undefined &&
          w.exactListLenFns?.has(s.e.f) === true
        ) {
          const rawArg = s.e.args[0].k === 'var' ? (letListEnv.get(s.e.args[0].n) ?? s.e.args[0]) : s.e.args[0];
          sl = staticConstListLength(rawArg, w.constReplicateRules);
        }
        nextMax.set(
          s.n,
          sl !== null ? sl : Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varMax, w.condRules, w.fnReturnMaxBounds)),
        );
        nextMin.set(
          s.n,
          sl !== null ? (w.natRepr === 'u32' ? sl >>> 0 : sl) : stsNatMinBound(s.e, mkEnv(varMin, varMax, nonEmpty)),
        );
      } else {
        nextMax.delete(s.n);
        nextMin.delete(s.n);
      }
      const nextNe = new Set(nonEmpty);
      if (s.ty.k === 'list' && (s.e.k === 'cons' || (s.e.k === 'var' && nonEmpty.has(s.e.n)))) nextNe.add(s.n);
      else nextNe.delete(s.n);
      const nextCond = new Map<string, Expr>();
      for (const [k, expr] of boolCondEnv) if (k !== s.n && !exprReadsVarName(expr, s.n)) nextCond.set(k, expr);
      if (s.ty.k === 'bool') nextCond.set(s.n, s.e);
      return stmtReturnMinBound(s.body, nextMin, nextMax, nextNe, nextCond, w, nextListEnv);
    }
    case 'match': {
      let acc: number | null = null;
      const meet = (b: number | null): void => {
        if (b !== null) acc = acc === null ? b : Math.min(acc, b);
      };
      if (s.ty.k === 'bool') {
        const condExpr = boolCondEnv.get(s.scrut);
        const env = mkEnv(varMin, varMax, nonEmpty);
        const tMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, true, env) : varMin;
        const fMin = condExpr !== undefined ? refineStsMinBoundsForCond(condExpr, false, env) : varMin;
        const tMax =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, true, varMax, w.condRules, w.fnReturnMaxBounds)
            : varMax;
        const fMax =
          condExpr !== undefined
            ? refineStsBoundsForCond(condExpr, false, varMax, w.condRules, w.fnReturnMaxBounds)
            : varMax;
        for (const a of s.arms) {
          meet(
            stmtReturnMinBound(
              a.body,
              a.ctor === 'True' ? tMin : a.ctor === 'False' ? fMin : varMin,
              a.ctor === 'True' ? tMax : a.ctor === 'False' ? fMax : varMax,
              nonEmpty,
              boolCondEnv,
              w,
              letListEnv,
            ),
          );
        }
        if (s.dflt !== null) {
          const hasTrue = s.arms.some((a) => a.ctor === 'True');
          const hasFalse = s.arms.some((a) => a.ctor === 'False');
          meet(
            stmtReturnMinBound(
              s.dflt,
              !hasTrue && hasFalse ? tMin : hasTrue && !hasFalse ? fMin : varMin,
              !hasTrue && hasFalse ? tMax : hasTrue && !hasFalse ? fMax : varMax,
              nonEmpty,
              boolCondEnv,
              w,
              letListEnv,
            ),
          );
        }
        return acc;
      }
      if (s.ty.k === 'nat') {
        const scrutMin = varMin.get(s.scrut) ?? 0;
        const scrutMax = varMax.get(s.scrut) ?? MAX_SAFE_NAT;
        for (const a of s.arms) {
          if (a.ctor === 'Zero' && scrutMin >= 1) continue;
          if (a.ctor === 'Succ' && scrutMax === 0) continue;
          const armMin =
            a.ctor === 'Succ' ? refineStsMinBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varMin) : varMin;
          const armMax =
            a.ctor === 'Zero'
              ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varMax)
              : a.ctor === 'Succ'
                ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varMax)
                : varMax;
          meet(stmtReturnMinBound(a.body, armMin, armMax, nonEmpty, boolCondEnv, w, letListEnv));
        }
        if (s.dflt !== null) {
          meet(stmtReturnMinBound(s.dflt, varMin, varMax, nonEmpty, boolCondEnv, w, letListEnv));
        }
        return acc;
      }
      for (const a of s.arms) {
        if (s.ty.k === 'list' && a.ctor === 'Nil' && nonEmpty.has(s.scrut)) continue;
        const armNe = s.ty.k === 'list' && a.ctor === 'Con' ? new Set([...nonEmpty, s.scrut]) : nonEmpty;
        meet(stmtReturnMinBound(a.body, varMin, varMax, armNe, boolCondEnv, w, letListEnv));
      }
      if (s.dflt !== null) {
        meet(stmtReturnMinBound(s.dflt, varMin, varMax, nonEmpty, boolCondEnv, w, letListEnv));
      }
      return acc;
    }
  }
}

/** @checkfree */
export function computeFnNatReturnMinBounds(
  fns: readonly Fn[],
  natRepr: StsNatRepr,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnMaxBounds: ReadonlyMap<string, number>,
  fnLoopVarMaxBounds?: ReadonlyMap<string, ReadonlyMap<string, number>>,
  fnLoopVarMinBounds?: ReadonlyMap<string, ReadonlyMap<string, number>>,
  nonEmptyListPosFns: ReadonlySet<string> = new Set(),
  exactListLenFns?: ReadonlySet<string>,
  constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>,
): CheckFree<Map<string, number>> {
  const bounds = new Map<string, number>();
  const candidates = fns.filter(
    (f) =>
      (f.ret.k === 'nat' || f.ret.k === 'u32') &&
      (!f.recursive || (f.tailRecursive === true && f.additiveAcc === undefined)),
  );
  const emptyCond = new Map<string, Expr>();
  const emptyNe = new Set<string>();
  for (let pass = 0; pass < 6; pass++) {
    let changed = false;
    for (const f of candidates) {
      const inferred = stmtReturnMinBound(
        f.body,
        initialFnVarMinBounds(f, fnLoopVarMinBounds?.get(f.name)),
        initialFnVarBounds(f, fnLoopVarMaxBounds?.get(f.name)),
        emptyNe,
        emptyCond,
        {
          fnItem: f,
          condRules,
          currentMinBounds: bounds,
          fnReturnMaxBounds,
          nonEmptyListPosFns,
          exactListLenFns,
          constReplicateRules,
          natRepr,
        },
      );
      if (inferred === null || !Number.isFinite(inferred) || inferred <= 0) continue;
      const clamped = Math.max(1, Math.min(MAX_SAFE_NAT, Math.floor(inferred)));
      const prev = bounds.get(f.name);
      if (prev === undefined || clamped !== prev) {
        bounds.set(f.name, clamped);
        changed = true;
      }
    }
    if (!changed) break;
  }
  return bounds;
}
