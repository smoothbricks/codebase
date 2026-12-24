// Acyclic list-spine trip bounds and unexported countdown-fuel loop conservation bounds for STS/TS.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import { children, type Expr, type Fn, MAX_SAFE_NAT, type Param, type Stmt } from '../../ir.js';
import { matchRecordTrmcStmt } from '../../loop-superopt.js';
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
export const MAX_LIST_SPINE_STEPS = 0x800_0000_0000; // 2^43 = 8,796,093,022,208
const MAX_STEP_DELTA = 16;

interface SelfTailCallSite extends Acyclic {
  readonly args: readonly Expr[];
  readonly listTailOf: ReadonlyMap<string, string>;
  readonly natPredOf: ReadonlyMap<string, string>;
  readonly varBounds: ReadonlyMap<string, number>;
  readonly letEnv: ReadonlyMap<string, Expr>;
}

function resolveLetVar(e: Expr, letEnv: ReadonlyMap<string, Expr>, depth = 0): Expr {
  if (depth < 4 && e.k === 'var') {
    const bound = letEnv.get(e.n);
    if (bound !== undefined) return resolveLetVar(bound, letEnv, depth + 1);
  }
  return e;
}

function extractAccStepDelta(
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

function collectSelfTailCalls(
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
          sites.push({ args: s.e.args, listTailOf, natPredOf, varBounds, letEnv });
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

function collectExternalCallArgMaxBounds(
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

function exprCallsFn(e: Expr, target: string): boolean {
  if (e.k === 'call' && e.f === target) return true;
  return children(e).some((c) => exprCallsFn(c, target));
}

/** @checkfree */
export function computeStsLoopVarBounds(
  fns: readonly Fn[],
  exportedNames: ReadonlySet<string>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds: ReadonlyMap<string, number>,
  existing?: ReadonlyMap<string, ReadonlyMap<string, number>>,
): CheckFree<Map<string, Map<string, number>>> {
  const out = new Map<string, Map<string, number>>();
  for (const [k, v] of existing ?? []) out.set(k, new Map(v));
  const extEntry = collectExternalCallArgMaxBounds(fns, condRules, fnReturnBounds, out);

  for (const f of fns) {
    if (f.tailRecursive) {
      const baseVb = initialFnVarBounds(f, out.get(f.name));
      const sites = collectSelfTailCalls(f, baseVb, condRules, fnReturnBounds);
      if (sites.length === 0) continue;

      let hasStrictListSpine = false;
      for (let pi = 0; pi < f.params.length; pi++) {
        const p = f.params[pi];
        if (p === undefined || p.ty.k !== 'list') continue;
        let allTail = true;
        for (const site of sites) {
          const arg = resolveLetVar(site.args[pi] ?? { k: 'nat', v: 0 }, site.letEnv);
          if (arg.k !== 'var' || site.listTailOf.get(arg.n) !== p.name) {
            allTail = false;
            break;
          }
        }
        if (allTail) {
          hasStrictListSpine = true;
          break;
        }
      }

      let maxTrips: number | null = hasStrictListSpine ? MAX_LIST_SPINE_STEPS : null;
      const fnEntry = !exportedNames.has(f.name) ? extEntry.get(f.name) : undefined;

      if (fnEntry !== undefined) {
        for (let pi = 0; pi < f.params.length; pi++) {
          const p = f.params[pi];
          const entryMax = fnEntry[pi] ?? MAX_SAFE_NAT;
          if (p === undefined || p.ty.k !== 'nat' || entryMax >= MAX_SAFE_NAT) continue;
          let isCountdown = true;
          for (const site of sites) {
            const arg = resolveLetVar(site.args[pi] ?? { k: 'nat', v: 0 }, site.letEnv);
            if (arg.k !== 'var' || site.natPredOf.get(arg.n) !== p.name) {
              isCountdown = false;
              break;
            }
          }
          if (isCountdown) {
            maxTrips = maxTrips === null ? entryMax : Math.min(maxTrips, entryMax);
            let m = out.get(f.name);
            if (m === undefined) {
              m = new Map();
              out.set(f.name, m);
            }
            m.set(p.name, entryMax);
          }
        }
      }

      const tcoParams: readonly { readonly name: string; readonly ty: Param['ty'] }[] =
        f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      tcoParams.forEach((p, idx) => {
        if (p.ty.k !== 'nat') return;
        let initMax = MAX_SAFE_NAT;
        if (f.additiveAcc !== undefined && idx === f.params.length) {
          initMax =
            f.additiveAcc.initExpr !== undefined
              ? stsNatMaxBound(f.additiveAcc.initExpr, baseVb, condRules, fnReturnBounds)
              : (f.additiveAcc.init ?? 0);
        } else if (fnEntry !== undefined) {
          initMax = fnEntry[idx] ?? MAX_SAFE_NAT;
        }
        if (initMax >= MAX_SAFE_NAT) return;
        let maxDelta = 0;
        for (const site of sites) {
          const arg = site.args[idx];
          if (arg === undefined) return;
          const d = extractAccStepDelta(arg, p.name, site, condRules, fnReturnBounds);
          if (d === null) return;
          if (d > maxDelta) maxDelta = d;
        }
        if (maxDelta === 0) {
          let m = out.get(f.name);
          if (m === undefined) {
            m = new Map();
            out.set(f.name, m);
          }
          m.set(p.name, initMax);
        } else if (maxTrips !== null) {
          const invBound = initMax + maxDelta * maxTrips;
          if (Number.isSafeInteger(invBound) && invBound + maxDelta <= MAX_SAFE_NAT) {
            let m = out.get(f.name);
            if (m === undefined) {
              m = new Map();
              out.set(f.name, m);
            }
            m.set(p.name, invBound);
          }
        }
      });
    } else if (f.recordTrmc !== undefined && f.recordTrmc.addFields.some((af) => af.scalarKind === 'nat')) {
      const steps: {
        selfArgs: readonly Expr[];
        updates: ReturnType<typeof matchRecordTrmcStmt>;
        tailOf: Map<string, string>;
      }[] = [];
      let allMatched = true;
      const paramSet = new Set(f.params.map((p) => p.name));
      const walkRec = (s: Stmt, tailOf: Map<string, string>): void => {
        const recStep = f.recordTrmc !== undefined ? matchRecordTrmcStmt(s, f.name, f.recordTrmc) : null;
        if (recStep !== null) {
          steps.push({ selfArgs: recStep.selfArgs, updates: recStep, tailOf });
          return;
        }
        if (s.k === 'let') {
          if (exprCallsFn(s.e, f.name)) allMatched = false;
          walkRec(s.body, tailOf);
        } else if (s.k === 'match') {
          for (const a of s.arms) {
            const nextTail = new Map(tailOf);
            if (s.ty.k === 'list' && paramSet.has(s.scrut) && a.ctor === 'Con' && a.binds[1] !== undefined) {
              nextTail.set(a.binds[1].n, s.scrut);
            }
            walkRec(a.body, nextTail);
          }
          if (s.dflt !== null) walkRec(s.dflt, tailOf);
        } else if (s.k === 'ret' && exprCallsFn(s.e, f.name)) {
          allMatched = false;
        }
      };
      walkRec(f.body, new Map());
      let hasListSpine = false;
      if (allMatched && steps.length > 0) {
        for (let pi = 0; pi < f.params.length; pi++) {
          const p = f.params[pi];
          if (p === undefined || p.ty.k !== 'list') continue;
          let allTail = true;
          for (const st of steps) {
            const arg = st.selfArgs[pi];
            if (arg?.k !== 'var' || st.tailOf.get(arg.n) !== p.name) {
              allTail = false;
              break;
            }
          }
          if (allTail) {
            hasListSpine = true;
            break;
          }
        }
      }
      if (hasListSpine) {
        const baseVb = initialFnVarBounds(f);
        for (const af of f.recordTrmc.addFields) {
          if (af.scalarKind !== 'nat') continue;
          let maxD = 0;
          let ok = true;
          for (const st of steps) {
            const up = st.updates?.updates[af.idx];
            if (up?.k === 'add') {
              const d = stsNatMaxBound(up.delta, baseVb, condRules, fnReturnBounds);
              if (d > MAX_STEP_DELTA) {
                ok = false;
                break;
              }
              if (d > maxD) maxD = d;
            }
          }
          if (ok) {
            const inv = maxD * MAX_LIST_SPINE_STEPS;
            if (inv + maxD <= MAX_SAFE_NAT) {
              let m = out.get(f.name);
              if (m === undefined) {
                m = new Map();
                out.set(f.name, m);
              }
              m.set(`__trmc_a_${af.idx}`, inv);
            }
          }
        }
      }
    }
  }
  return out;
}
