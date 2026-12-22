// Demand-driven cold-branch Rc-field &'a Adt borrow specialization fixed-point.
import {
  type AdtTagPredRule,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../../phases/interproc-superopt.js';
import { children, compilerState, type Expr, type Fn, type Law, type Stmt, tyName } from '../../phases/ir.js';
import { rsVarValidAsBorrowedInStmtWith } from './borrow-analysis.js';
import {
  rsCountRawOwnedExpr,
  rsCountTotalOwnedStmt,
  rsCountVarUsesExpr,
  rsCountVarUsesStmt,
  rsIsBorrowedCallArgWith,
} from './liveness.js';
import { isCopyTyWith, type RsParamRoKind, rsTcoCtxForFn, setActiveRsRules } from './types.js';

const EMPTY_MUTATED: ReadonlySet<string> = new Set();

function rsHasZeroClonePathForAdtParam(
  st: Stmt | undefined,
  trackedRcFields: ReadonlySet<string>,
  trackedAdtVars: ReadonlySet<string>,
  copyAdts: ReadonlySet<string>,
): boolean {
  if (st === undefined) return true;
  const exprClonesTracked = (e: Expr): boolean => {
    for (const v of trackedRcFields) {
      if (rsCountRawOwnedExpr(e, v) > 0) return true;
    }
    for (const av of trackedAdtVars) {
      if (rsCountRawOwnedExpr(e, av) > 0) return true;
    }
    return false;
  };
  switch (st.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return !exprClonesTracked(st.e);
    case 'let': {
      if (exprClonesTracked(st.e)) return false;
      const nextRc = new Set(trackedRcFields);
      const nextAdt = new Set(trackedAdtVars);
      nextRc.delete(st.n);
      nextAdt.delete(st.n);
      return rsHasZeroClonePathForAdtParam(st.body, nextRc, nextAdt, copyAdts);
    }
    case 'match': {
      const scrutTrackedAdt = trackedAdtVars.has(st.scrut) && st.ty.k === 'adt';
      for (const a of st.arms) {
        const nextRc = new Set(trackedRcFields);
        const nextAdt = new Set(trackedAdtVars);
        for (const b of a.binds) {
          nextRc.delete(b.n);
          nextAdt.delete(b.n);
          if (scrutTrackedAdt && !isCopyTyWith(b.ty, copyAdts)) {
            if (b.ty.k === 'list' || (b.ty.k === 'adt' && compilerState.recursiveAdts.has(tyName(b.ty)))) {
              nextRc.add(b.n);
            } else if (b.ty.k === 'adt') {
              nextAdt.add(b.n);
            }
          }
        }
        if (rsHasZeroClonePathForAdtParam(a.body, nextRc, nextAdt, copyAdts)) return true;
      }
      if (st.dflt !== null && rsHasZeroClonePathForAdtParam(st.dflt, trackedRcFields, trackedAdtVars, copyAdts)) {
        return true;
      }
      return false;
    }
  }
}

export function refineColdCloneBorrowedParams(
  fns: readonly Fn[],
  fnMap: ReadonlyMap<string, Fn>,
  roMap: Map<string, Set<number>>,
  roKindMap: Map<string, Map<number, RsParamRoKind>>,
  conds: ReadonlyMap<string, CondInlineRule>,
  tagPreds: ReadonlyMap<string, AdtTagPredRule>,
  nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>,
  copyAdts: ReadonlySet<string>,
  laws: readonly Law[],
): Map<string, Set<number>> {
  const coldCloneRoParams = new Map<string, Set<number>>();
  for (const f of fns) {
    if (conds.has(f.name) || tagPreds.has(f.name) || nullaryEqs.has(f.name)) continue;
    if (rsTcoCtxForFn(f) !== null) continue;
    const existingSlots = roMap.get(f.name);
    f.params.forEach((p, idx) => {
      if (existingSlots?.has(idx) === true || p.ty.k !== 'adt') return;
      const an = tyName(p.ty);
      if (copyAdts.has(an) || compilerState.recursiveAdts.has(an)) return;
      let slots = roMap.get(f.name);
      let kinds = roKindMap.get(f.name);
      if (slots === undefined || kinds === undefined) {
        slots = new Set<number>();
        kinds = new Map<number, RsParamRoKind>();
        roMap.set(f.name, slots);
        roKindMap.set(f.name, kinds);
      }
      slots.add(idx);
      kinds.set(idx, 'adt');
      let coldSet = coldCloneRoParams.get(f.name);
      if (coldSet === undefined) {
        coldSet = new Set<number>();
        coldCloneRoParams.set(f.name, coldSet);
      }
      coldSet.add(idx);
    });
  }

  let coldChanged = coldCloneRoParams.size > 0;
  while (coldChanged) {
    coldChanged = false;
    setActiveRsRules({
      conds,
      tagPreds,
      nullaryEqs,
      copyAdts,
      roParams: roMap,
      roParamKinds: roKindMap,
      coldCloneRoParams,
      roWorkerFns: new Set(roMap.keys()),
    });
    for (const [fnName, coldSlots] of Array.from(coldCloneRoParams.entries())) {
      const f = fnMap.get(fnName);
      const slots = roMap.get(fnName);
      const kinds = roKindMap.get(fnName);
      if (f === undefined || slots === undefined || kinds === undefined) continue;
      for (const slotIdx of Array.from(coldSlots)) {
        const p = f.params[slotIdx];
        const ok =
          p !== undefined &&
          rsVarValidAsBorrowedInStmtWith(
            f.body,
            p.name,
            'adt',
            null,
            slots,
            roMap,
            conds,
            nullaryEqs,
            tagPreds,
            copyAdts,
            EMPTY_MUTATED,
            true,
          ) &&
          rsHasZeroClonePathForAdtParam(f.body, new Set(), new Set([p.name]), copyAdts);
        if (!ok) {
          coldSlots.delete(slotIdx);
          slots.delete(slotIdx);
          kinds.delete(slotIdx);
          coldChanged = true;
        }
      }
      if (coldSlots.size === 0) coldCloneRoParams.delete(fnName);
      if (slots.size === 0) {
        roMap.delete(fnName);
        roKindMap.delete(fnName);
      }
    }
  }

  // Prune cold-clone slots that have no caller where borrowing eliminates a clone in the caller.
  let demandChanged = coldCloneRoParams.size > 0;
  while (demandChanged) {
    demandChanged = false;
    setActiveRsRules({
      conds,
      tagPreds,
      nullaryEqs,
      copyAdts,
      roParams: roMap,
      roParamKinds: roKindMap,
      coldCloneRoParams,
      roWorkerFns: new Set(roMap.keys()),
    });
    const demanded = new Map<string, Set<number>>();
    const markDemanded = (calleeName: string, slotIdx: number): void => {
      let s = demanded.get(calleeName);
      if (s === undefined) {
        s = new Set<number>();
        demanded.set(calleeName, s);
      }
      s.add(slotIdx);
    };
    for (const caller of fns) {
      const callerTco = rsTcoCtxForFn(caller);
      const callerRo = roMap.get(caller.name) ?? new Set<number>();
      const refBoundVars = new Set<string>();
      caller.params.forEach((p, idx) => {
        if (callerRo.has(idx)) refBoundVars.add(p.name);
      });
      const walkCallerExpr = (ex: Expr, localRefVars: ReadonlySet<string>): void => {
        const exp = expandCondInlineCall(ex, conds);
        if (exp !== null) {
          walkCallerExpr(exp.cond, localRefVars);
          walkCallerExpr(exp.trueExpr, localRefVars);
          walkCallerExpr(exp.falseExpr, localRefVars);
          return;
        }
        if (ex.k === 'call') {
          const calleeCold = coldCloneRoParams.get(ex.f);
          const calleeRo = roMap.get(ex.f);
          if (calleeCold !== undefined && calleeRo !== undefined) {
            for (const slotIdx of calleeCold) {
              const arg = ex.args[slotIdx];
              if (arg?.k !== 'var' || !rsIsBorrowedCallArgWith(ex.args, slotIdx, calleeRo)) continue;
              const callerEliminatesClone =
                rsCountTotalOwnedStmt(caller.body, arg.n, callerTco, callerRo) === 0 &&
                (localRefVars.has(arg.n) || rsCountVarUsesStmt(caller.body, arg.n, callerTco, true) > 1);
              if (callerEliminatesClone) markDemanded(ex.f, slotIdx);
            }
          }
        }
        for (const ch of children(ex)) walkCallerExpr(ch, localRefVars);
      };
      const walkCallerStmt = (st: Stmt | undefined, localRefVars: ReadonlySet<string>): void => {
        if (st === undefined) return;
        if (st.k === 'let') {
          walkCallerExpr(st.e, localRefVars);
          const nxt = new Set(localRefVars);
          nxt.delete(st.n);
          walkCallerStmt(st.body, nxt);
        } else if (st.k === 'ret') {
          walkCallerExpr(st.e, localRefVars);
        } else if (st.k === 'match') {
          const scrutBorrowed =
            localRefVars.has(st.scrut) || rsCountTotalOwnedStmt(caller.body, st.scrut, callerTco, callerRo) === 0;
          for (const a of st.arms) {
            const nxt = new Set(localRefVars);
            for (const b of a.binds) {
              if (scrutBorrowed && !isCopyTyWith(b.ty, copyAdts)) nxt.add(b.n);
              else nxt.delete(b.n);
            }
            walkCallerStmt(a.body, nxt);
          }
          if (st.dflt !== null) walkCallerStmt(st.dflt, localRefVars);
        }
      };
      walkCallerStmt(caller.body, refBoundVars);
    }
    for (const law of laws) {
      const allLawExprs: Expr[] = [law.a, law.b];
      for (const h of law.hyps) allLawExprs.push(h.a, h.b);
      const countInLaw = (v: string): number => allLawExprs.reduce((acc, ex) => acc + rsCountVarUsesExpr(ex, v), 0);
      const scanLawExpr = (ex: Expr): void => {
        if (ex.k === 'call') {
          const calleeCold = coldCloneRoParams.get(ex.f);
          const calleeRo = roMap.get(ex.f);
          if (calleeCold !== undefined && calleeRo !== undefined) {
            for (const slotIdx of calleeCold) {
              const arg = ex.args[slotIdx];
              if (arg?.k === 'var' && rsIsBorrowedCallArgWith(ex.args, slotIdx, calleeRo) && countInLaw(arg.n) > 1) {
                markDemanded(ex.f, slotIdx);
              }
            }
          }
        }
        for (const ch of children(ex)) scanLawExpr(ch);
      };
      for (const ex of allLawExprs) scanLawExpr(ex);
    }
    for (const [fnName, coldSlots] of Array.from(coldCloneRoParams.entries())) {
      const dem = demanded.get(fnName);
      const slots = roMap.get(fnName);
      const kinds = roKindMap.get(fnName);
      for (const slotIdx of Array.from(coldSlots)) {
        if (dem?.has(slotIdx) !== true) {
          coldSlots.delete(slotIdx);
          slots?.delete(slotIdx);
          kinds?.delete(slotIdx);
          demandChanged = true;
        }
      }
      if (coldSlots.size === 0) coldCloneRoParams.delete(fnName);
      if (slots !== undefined && slots.size === 0) {
        roMap.delete(fnName);
        roKindMap.delete(fnName);
      }
    }
  }

  return coldCloneRoParams;
}
