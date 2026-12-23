// Full lowering & loop super-optimization pipeline, mutated loop parameter analysis, and live-fn pruning.
import { inlineTrivialPrimCalls, shareCalls, simplifyCanonicalFn, simplifyLinearNatFn } from '../canonical-superopt.js';
import {
  computeProgramRecursiveAdts,
  detectRecordProjections,
  hoistSingleCtorRecordMatches,
  inlineLazyBoolMuxCalls,
  inlineSingleUseTailHelpers,
} from '../interproc-superopt.js';
import { calls, children, type Expr, type Fn, isSelfTailRecursive, isTotalPureExpr, type Stmt } from '../ir.js';
import { lowerNatRelation } from '../peano-closed-form.js';
import { lowerNatOp } from '../recurrence-superopt.js';
import {
  detectAdtScalarBumpHelpers,
  tryPromoteAdditiveTailRec,
  tryPromoteAdtAdditiveTailRec,
  tryPromoteAssociativeMonoidTailRec,
  tryPromoteOptionTournamentTailRec,
} from './additive-monoid.js';
import { detectDiffListPrefixHelpers, inlineDiffListTailCallsForTrma, isSelfTrmc, lowerListOp } from './diff-list.js';
import {
  detectOptionConsWrappers,
  detectRecordStepWrappers,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
  tryDetectOptionTrmc,
  tryDetectRecordTrmc,
  tryDetectRightFold,
  tryOutlineCompoundRightFold,
} from './extended-trmc.js';
import { specializeProjectedRecordTrmcCalls } from './projected-record-trmc.js';

function collectLiveVarsExpr(e: Expr, out: Set<string>): void {
  if (e.k === 'var') out.add(e.n);
  else for (const ch of children(e)) collectLiveVarsExpr(ch, out);
}

function pruneDeadExtendedTrmcLets(fnItem: Fn): Fn {
  if (fnItem.recordTrmc === undefined && fnItem.optionTrmc === undefined && fnItem.rightFold === undefined) {
    return fnItem;
  }
  const walk = (st: Stmt): { readonly stmt: Stmt; readonly live: Set<string> } => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(st, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        const live = new Set<string>();
        for (const u of step.updates) {
          if (u.k === 'cons') collectLiveVarsExpr(u.elem, live);
          else if (u.k === 'add') collectLiveVarsExpr(u.delta, live);
        }
        for (const arg of step.selfArgs) collectLiveVarsExpr(arg, live);
        return { stmt: st, live };
      }
    }
    switch (st.k) {
      case 'unreachable':
        return { stmt: st, live: new Set() };
      case 'ret': {
        const live = new Set<string>();
        if (fnItem.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(st.e, fnItem.name, fnItem.optionTrmc);
          if (step !== null) {
            collectLiveVarsExpr(step.elem, live);
            for (const arg of step.selfArgs) collectLiveVarsExpr(arg, live);
            return { stmt: st, live };
          }
        }
        if (fnItem.rightFold !== undefined) {
          const step = matchRightFoldStep(st.e, fnItem.name, fnItem.rightFold);
          if (step !== null) {
            for (const ce of step.capturedExprs) collectLiveVarsExpr(ce, live);
            for (const arg of step.selfArgs) collectLiveVarsExpr(arg, live);
            return { stmt: st, live };
          }
        }
        collectLiveVarsExpr(st.e, live);
        return { stmt: st, live };
      }
      case 'let': {
        const inner = walk(st.body);
        if (!inner.live.has(st.n) && isTotalPureExpr(st.e)) {
          return inner;
        }
        const live = new Set(inner.live);
        live.delete(st.n);
        collectLiveVarsExpr(st.e, live);
        return { stmt: { ...st, body: inner.stmt }, live };
      }
      case 'match': {
        const live = new Set<string>();
        live.add(st.scrut);
        const arms = st.arms.map((a) => {
          const inner = walk(a.body);
          const bound = new Set(a.binds.map((b) => b.n));
          for (const v of inner.live) {
            if (!bound.has(v)) live.add(v);
          }
          return { ...a, body: inner.stmt };
        });
        let dflt: Stmt | null = null;
        if (st.dflt !== null) {
          const dInner = walk(st.dflt);
          for (const v of dInner.live) live.add(v);
          dflt = dInner.stmt;
        }
        return { stmt: { ...st, arms, dflt }, live };
      }
    }
  };
  return { ...fnItem, body: walk(fnItem.body).stmt };
}

export function lower(order: readonly Fn[]): Fn[] {
  const rawFns = new Map(order.map((f) => [f.name, f]));
  const canonOrder = order.map((f) => simplifyCanonicalFn(f, rawFns));
  const fns = new Map(canonOrder.map((f) => [f.name, f]));
  let cur = canonOrder.map((f) => lowerNatRelation(fns, f));
  {
    const earlyMuxMap = new Map(cur.map((f) => [f.name, f]));
    const earlyRecordProjs = detectRecordProjections(earlyMuxMap);
    cur = cur.map((f) => inlineLazyBoolMuxCalls(earlyMuxMap, earlyRecordProjs, f));
  }
  cur = cur.map(lowerListOp);
  for (let pass = 0; pass < 3; pass++) {
    const map = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => lowerNatRelation(map, lowerNatOp(map, f)));
    const primMap = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => simplifyCanonicalFn(simplifyLinearNatFn(inlineTrivialPrimCalls(primMap, f)), primMap));
  }
  const preMuxMap = new Map(cur.map((f) => [f.name, f]));
  const preRecordProjs = detectRecordProjections(preMuxMap);
  cur = cur.map((f) => inlineLazyBoolMuxCalls(preMuxMap, preRecordProjs, f));
  cur = inlineSingleUseTailHelpers(cur);
  {
    const postTailMuxMap = new Map(cur.map((f) => [f.name, f]));
    const postTailRecordProjs = detectRecordProjections(postTailMuxMap);
    cur = cur.map((f) => inlineLazyBoolMuxCalls(postTailMuxMap, postTailRecordProjs, f));
  }
  {
    const postInlineMap = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) =>
      simplifyCanonicalFn(simplifyLinearNatFn(inlineTrivialPrimCalls(postInlineMap, f)), postInlineMap),
    );
  }
  const diffListMap = new Map(cur.map((f) => [f.name, f]));
  const diffHelpers = detectDiffListPrefixHelpers(diffListMap);
  cur = cur.map((f) => simplifyCanonicalFn(inlineDiffListTailCallsForTrma(diffHelpers, f), diffListMap));
  const lowered = new Map(cur.map((f) => [f.name, f]));
  const bumpHelpers = detectAdtScalarBumpHelpers(lowered);
  const recProjs = detectRecordProjections(lowered);
  const recStepWrappers = detectRecordStepWrappers(lowered, recProjs);
  const optConsWrappers = detectOptionConsWrappers(lowered);
  const recAdts = computeProgramRecursiveAdts(cur);
  let sharedAndHoisted = cur;
  for (let shPass = 0; shPass < 2; shPass++) {
    const passMap = new Map(sharedAndHoisted.map((f) => [f.name, f]));
    sharedAndHoisted = sharedAndHoisted.map((f) =>
      hoistSingleCtorRecordMatches(passMap, recAdts, shareCalls(passMap, f)),
    );
  }
  {
    const preCleanMap = new Map(sharedAndHoisted.map((f) => [f.name, f]));
    sharedAndHoisted = sharedAndHoisted.map((f) => simplifyCanonicalFn(f, preCleanMap));
  }
  const postHoistMap = new Map(sharedAndHoisted.map((f) => [f.name, f]));
  const promotedFns: Fn[] = [];
  for (const f of sharedAndHoisted) {
    const withTco = { ...f, tailRecursive: isSelfTailRecursive(f) };
    const promotedAdd = tryPromoteAdditiveTailRec(withTco);
    const promotedScalar = tryPromoteAssociativeMonoidTailRec(postHoistMap, promotedAdd);
    const promotedAdt = tryPromoteAdtAdditiveTailRec(bumpHelpers, promotedScalar);
    const promoted = tryPromoteOptionTournamentTailRec(postHoistMap, recAdts, promotedAdt);
    if (isSelfTrmc(promoted)) {
      promotedFns.push({ ...promoted, trmc: true });
      continue;
    }
    const recTrmc = tryDetectRecordTrmc(recProjs, recStepWrappers, promoted);
    if (recTrmc !== undefined) {
      promotedFns.push(pruneDeadExtendedTrmcLets({ ...promoted, recordTrmc: recTrmc }));
      continue;
    }
    const optTrmc = tryDetectOptionTrmc(optConsWrappers, promoted);
    if (optTrmc !== undefined) {
      promotedFns.push(pruneDeadExtendedTrmcLets({ ...promoted, optionTrmc: optTrmc }));
      continue;
    }
    const rf = tryDetectRightFold(postHoistMap, promoted);
    if (rf !== undefined) {
      promotedFns.push(pruneDeadExtendedTrmcLets({ ...promoted, rightFold: rf }));
      continue;
    }
    const outlinedRf = tryOutlineCompoundRightFold(postHoistMap, promoted);
    if (outlinedRf !== null) {
      postHoistMap.set(outlinedRf.helper.name, outlinedRf.helper);
      promotedFns.push(outlinedRf.helper);
      promotedFns.push(pruneDeadExtendedTrmcLets({ ...outlinedRf.fn, rightFold: outlinedRf.spec }));
      continue;
    }
    promotedFns.push(
      promoted.recursive ? hoistSingleCtorRecordMatches(postHoistMap, recAdts, promoted, true) : promoted,
    );
  }
  return specializeProjectedRecordTrmcCalls(promotedFns, recProjs);
}

// ---- corpus: values enumerated from the law parameter types --------------------

export function collectMutatedLoopParams(f: Fn): Set<string> {
  const mutated = new Set<string>();
  const tcoParams = f.tailRecursive && f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
  const noteSelfArgs = (args: readonly Expr[]): void => {
    args.forEach((a, i) => {
      const p = tcoParams[i];
      if (p !== undefined && !(a.k === 'var' && a.n === p.name)) {
        mutated.add(p.name);
      }
    });
  };
  const walk = (s: Stmt): void => {
    if (f.recordTrmc !== undefined) {
      const recStep = matchRecordTrmcStmt(s, f.name, f.recordTrmc);
      if (recStep !== null) {
        noteSelfArgs(recStep.selfArgs);
        return;
      }
    }
    switch (s.k) {
      case 'unreachable':
        return;
      case 'let':
        walk(s.body);
        return;
      case 'match':
        for (const a of s.arms) walk(a.body);
        if (s.dflt !== null) walk(s.dflt);
        return;
      case 'ret': {
        if (
          (f.tailRecursive ||
            f.trmc === true ||
            f.recordTrmc !== undefined ||
            f.optionTrmc !== undefined ||
            f.rightFold !== undefined) &&
          s.e.k === 'call' &&
          s.e.f === f.name
        ) {
          noteSelfArgs(s.e.args);
          return;
        }
        if (f.trmc === true && f.ret.k === 'list') {
          if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === f.name) {
            noteSelfArgs(s.e.t.args);
            return;
          }
          if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === f.name) {
            noteSelfArgs(s.e.b.args);
            return;
          }
        }
        if (f.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, f.name, f.optionTrmc);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
        if (f.rightFold !== undefined) {
          const step = matchRightFoldStep(s.e, f.name, f.rightFold);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
      }
    }
  };
  walk(f.body);
  return mutated;
}

export function runtimeCallsOfFn(fnItem: Fn, supportsExtendedTrmc: boolean): Set<string> {
  if (
    !supportsExtendedTrmc ||
    (fnItem.recordTrmc === undefined && fnItem.optionTrmc === undefined && fnItem.rightFold === undefined)
  ) {
    return new Set(calls(fnItem.body));
  }
  const acc = new Set<string>();
  const walkE = (e: Expr): void => {
    if (e.k === 'call') acc.add(e.f);
    for (const ch of children(e)) walkE(ch);
  };
  const walkS = (st: Stmt): void => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(st, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') walkE(u.elem);
          else if (u.k === 'add') walkE(u.delta);
        }
        for (const arg of step.selfArgs) walkE(arg);
        return;
      }
    }
    if (st.k === 'ret') {
      if (fnItem.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(st.e, fnItem.name, fnItem.optionTrmc);
        if (step !== null) {
          walkE(step.elem);
          for (const arg of step.selfArgs) walkE(arg);
          return;
        }
      }
      if (fnItem.rightFold !== undefined) {
        const step = matchRightFoldStep(st.e, fnItem.name, fnItem.rightFold);
        if (step !== null) {
          if (fnItem.rightFold.k === 'call') acc.add(fnItem.rightFold.stepFn);
          for (const ce of step.capturedExprs) walkE(ce);
          for (const arg of step.selfArgs) walkE(arg);
          return;
        }
      }
      walkE(st.e);
    } else if (st.k === 'let') {
      walkE(st.e);
      walkS(st.body);
    } else if (st.k === 'match') {
      for (const a of st.arms) walkS(a.body);
      if (st.dflt !== null) walkS(st.dflt);
    }
  };
  walkS(fnItem.body);
  return acc;
}

export function pruneLiveLoweredFns(
  lowered: readonly Fn[],
  seedNames: Iterable<string>,
  supportsExtendedTrmc: boolean,
): Fn[] {
  const byName = new Map(lowered.map((f) => [f.name, f]));
  const reachable = new Set<string>();
  const q: string[] = [];
  for (const s of seedNames) {
    if (byName.has(s) && !reachable.has(s)) {
      reachable.add(s);
      q.push(s);
    }
  }
  while (q.length > 0) {
    const k = q.pop();
    if (k === undefined) continue;
    const f = byName.get(k);
    if (f === undefined) continue;
    for (const callee of runtimeCallsOfFn(f, supportsExtendedTrmc)) {
      if (!reachable.has(callee) && byName.has(callee)) {
        reachable.add(callee);
        q.push(callee);
      }
    }
  }
  return lowered.filter((f) => reachable.has(f.name));
}
