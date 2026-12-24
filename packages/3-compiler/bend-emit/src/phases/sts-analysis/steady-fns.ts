// Call-graph fixed-point inference of Steady<T> zero-heap-allocation functions for STS/TS modules.
import type { CheckFree } from '@smoothbricks/aspects';
import { children, type Expr, type Fn, type Stmt } from '../ir.js';
import { expandStsInlineCall } from './range-bounds.js';
import type { StsCondInlineRule, StsConstReplicateRule } from './types-and-helpers.js';

/** @checkfree */
function closedConstAtomTag(e: Expr): CheckFree<string | null> {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args[0] === undefined ? e.ctor : null;
  return closedConstListTag(e);
}

/** @checkfree */
function closedConstListTag(e: Expr): CheckFree<string | null> {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (closedConstAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

/** @checkfree */
export function computeSteadyFns(
  fns: readonly Fn[],
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  inlineBoolCalls?: ReadonlySet<string>,
  constReplicateRules?: ReadonlyMap<string, StsConstReplicateRule>,
): CheckFree<Set<string>> {
  const steady = new Set<string>();
  const allocatesExpr = (
    e: Expr,
    selfName: string,
    isTcoSelf: boolean,
    current: ReadonlySet<string>,
  ): CheckFree<boolean> => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      return (
        allocatesExpr(inlined.cond, selfName, false, current) ||
        allocatesExpr(inlined.trueExpr, selfName, false, current) ||
        allocatesExpr(inlined.falseExpr, selfName, false, current)
      );
    }
    switch (e.k) {
      case 'cons':
        // Closed constant list literals hoist to module-level `const __L*` singletons in STS mode.
        return closedConstListTag(e) === null;
      case 'append':
        return true;
      case 'nil':
        return false;
      case 'ctor':
        if (e.args[0] === undefined && e.ty.k === 'adt') {
          return false; // Emitted either as BoundedInt tag or module-level Immutable __C_* singleton
        }
        return true;
      case 'call': {
        const repRule = constReplicateRules?.get(e.f);
        if (
          repRule !== undefined &&
          e.args.length === 1 &&
          e.args[0]?.k === 'nat' &&
          e.args[0].v >= 0 &&
          e.args[0].v <= 4 &&
          closedConstAtomTag(repRule.elemExpr) !== null
        ) {
          return false; // Unrolls to `NIL` or module-level `const __L*` singleton
        }
        if (isTcoSelf && e.f === selfName) {
          return e.args.some((a) => allocatesExpr(a, selfName, false, current));
        }
        if (inlineBoolCalls?.has(e.f) === true) {
          return e.args.some((a) => allocatesExpr(a, selfName, false, current));
        }
        if (!current.has(e.f)) return true;
        return e.args.some((a) => allocatesExpr(a, selfName, false, current));
      }
      default:
        return children(e).some((c) => allocatesExpr(c, selfName, false, current));
    }
  };
  const allocatesStmt = (s: Stmt, f: Fn, current: ReadonlySet<string>): CheckFree<boolean> => {
    switch (s.k) {
      case 'unreachable':
        return false;
      case 'ret':
        return allocatesExpr(s.e, f.name, f.tailRecursive === true, current);
      case 'let':
        return allocatesExpr(s.e, f.name, false, current) || allocatesStmt(s.body, f, current);
      case 'match':
        return (
          s.arms.some((a) => allocatesStmt(a.body, f, current)) ||
          (s.dflt !== null && allocatesStmt(s.dflt, f, current))
        );
    }
  };
  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (steady.has(f.name)) continue;
      if (
        f.trmc === true ||
        f.recordTrmc !== undefined ||
        f.optionTrmc !== undefined ||
        f.rightFold !== undefined ||
        (f.recursive && !f.tailRecursive)
      ) {
        continue;
      }
      if (!allocatesStmt(f.body, f, steady)) {
        steady.add(f.name);
        changed = true;
      }
    }
  }
  return steady;
}
