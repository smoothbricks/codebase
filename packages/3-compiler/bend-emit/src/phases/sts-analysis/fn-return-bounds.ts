// Interprocedural fixed-point upper-bound inference on scalar Nat/U32 function returns for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { type Expr, type Fn, MAX_SAFE_NAT, type Stmt } from '../ir.js';
import { initialFnVarBounds } from './nothrow-and-hoist.js';
import {
  exprReadsVarName,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  stsNatMaxBound,
} from './range-bounds.js';
import type { StsCondInlineRule } from './types-and-helpers.js';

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
