// Acyclic list-spine trip bounds, countdown-fuel loop conservation, and internal helper call-arg max bounds for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { type Expr, type Fn, MAX_SAFE_NAT, type Param, type Stmt } from '../../ir.js';
import { matchRecordTrmcStmt } from '../../loop-superopt.js';
import { initialFnVarBounds } from '../nothrow-and-hoist.js';
import { stsNatMaxBound } from '../range-bounds.js';
import type { StsCondInlineRule } from '../types-and-helpers.js';
import {
  collectExternalCallArgMaxBounds,
  collectSelfTailCalls,
  exprCallsFn,
  extractAccStepDelta,
  resolveLetVar,
} from './max-loop-collect.js';

/**
 * Every Acyclic `__List_Con` node occupies >= 24 bytes in <= 2^47-byte 64-bit user virtual address space
 * and has `.tail` out-degree 1, so any finite list traversal (even with arbitrary DAG tail sharing)
 * executes strictly fewer than 2^43 steps.
 */
export const MAX_LIST_SPINE_STEPS = 0x800_0000_0000; // 2^43 = 8,796,093,022,208
const MAX_STEP_DELTA = 16;

export function computeStsLoopVarBounds(
  fns: readonly Fn[],
  exportedNames: ReadonlySet<string>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds: ReadonlyMap<string, number>,
  existing?: ReadonlyMap<string, ReadonlyMap<string, number>>,
): CheckFree<Map<string, Map<string, number>>> {
  const out = new Map<string, Map<string, number>>();
  for (const [k, v] of existing ?? []) out.set(k, new Map(v));
  const rightFoldStepFns = new Set(fns.flatMap((fn) => (fn.rightFold?.k === 'call' ? [fn.rightFold.stepFn] : [])));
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
    } else if (!f.recursive && !exportedNames.has(f.name) && !rightFoldStepFns.has(f.name)) {
      const fnEntry = extEntry.get(f.name);
      if (fnEntry !== undefined) {
        let m = out.get(f.name);
        f.params.forEach((p, idx) => {
          const entryMax = fnEntry[idx] ?? MAX_SAFE_NAT;
          if (p.ty.k === 'nat' && entryMax < MAX_SAFE_NAT) {
            if (m === undefined) {
              m = new Map();
              out.set(f.name, m);
            }
            m.set(p.name, entryMax);
          }
        });
      }
    }
  }
  return out;
}
