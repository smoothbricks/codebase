import { adtCtors } from '../../phases/frontend.js';
// Interprocedural greatest-fixed-point analysis for zero-clone &'a List<T> and &'a Adt parameters.
import {
  type AdtTagPredRule,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../../phases/interproc-superopt.js';
import {
  type AdtTy,
  children,
  compilerState,
  type Expr,
  exprReadsVar,
  type Fn,
  type Law,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tyName,
} from '../../phases/ir.js';
import {
  collectMutatedLoopParams,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';
import { refineColdCloneBorrowedParams } from './cold-borrow-analysis.js';
import {
  rsCountTotalOwnedStmt,
  rsIsBorrowedAppendLhs,
  rsIsBorrowedCallArgWith,
  rsIsBorrowedNullaryEqArgs,
  rsMaxOwnedPathUsesStmt,
  rsReadsOwnedOnEveryPath,
} from './liveness.js';
import { activeRsRules, isCopyTyWith, type RsParamRoKind, rsTcoCtxForFn, setActiveRsRules } from './types.js';

const EMPTY_MUTATED: ReadonlySet<string> = new Set();

function rsIsShallowRcOrCopyAdt(adt: AdtTy, copyAdts: ReadonlySet<string>): boolean {
  return adtCtors(adt).every((c) =>
    c.fields.every(
      (fl) =>
        isCopyTyWith(fl.ty, copyAdts) ||
        fl.ty.k === 'list' ||
        (fl.ty.k === 'adt' && compilerState.recursiveAdts.has(tyName(fl.ty))),
    ),
  );
}

export function rsVarValidAsBorrowedInStmtWith(
  s: Stmt | undefined,
  targetVar: string,
  paramKind: RsParamRoKind,
  tco: TcoCtx | null,
  selfRoSlots: ReadonlySet<number>,
  roMap: ReadonlyMap<string, ReadonlySet<number>>,
  conds: ReadonlyMap<string, CondInlineRule>,
  nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>,
  tagPreds: ReadonlyMap<string, AdtTagPredRule>,
  copyAdts: ReadonlySet<string>,
  mutated: ReadonlySet<string> = EMPTY_MUTATED,
  allowColdRcFields = false,
): boolean {
  const canColdCloneTargetAdt =
    allowColdRcFields &&
    tco === null &&
    paramKind === 'adt' &&
    rsMaxOwnedPathUsesStmt(s, targetVar, null, selfRoSlots) <= 1 &&
    !rsReadsOwnedOnEveryPath(s, targetVar, null, selfRoSlots);
  const checkOwnedExpr = (e: Expr): boolean => {
    if (e.k === 'var') {
      if (e.n !== targetVar) return true;
      return canColdCloneTargetAdt && e.ty.k === 'adt' && rsIsShallowRcOrCopyAdt(e.ty, copyAdts);
    }
    if (e.k === 'append' && paramKind === 'list' && rsIsBorrowedAppendLhs(e)) {
      return checkOwnedExpr(e.b);
    }
    if (e.k === 'call') {
      const eqRule = nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          if (copyAdts.has(eqRule.adtName)) return true;
          const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
          return (b.borrowLhs || checkOwnedExpr(lhs)) && (b.borrowRhs || checkOwnedExpr(rhs));
        }
      }
      const tpRule = tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        if (copyAdts.has(tpRule.adtName)) return true;
        return e.args[0].k === 'var' || checkOwnedExpr(e.args[0]);
      }
      const exp = expandCondInlineCall(e, conds);
      if (exp !== null) {
        return checkOwnedExpr(exp.cond) && checkOwnedExpr(exp.trueExpr) && checkOwnedExpr(exp.falseExpr);
      }
      const calleeRo = roMap.get(e.f);
      if (calleeRo !== undefined && calleeRo.size > 0) {
        for (let i = 0; i < e.args.length; i++) {
          const arg = e.args[i];
          if (arg === undefined) continue;
          if (rsIsBorrowedCallArgWith(e.args, i, calleeRo)) continue;
          if (!checkOwnedExpr(arg)) return false;
        }
        return true;
      }
    }
    for (const ch of children(e)) {
      if (!checkOwnedExpr(ch)) return false;
    }
    return true;
  };

  const checkSelfArgs = (selfArgs: readonly Expr[]): boolean => {
    for (let i = 0; i < selfArgs.length; i++) {
      const arg = selfArgs[i];
      if (arg === undefined) continue;
      if (selfRoSlots.has(i)) {
        if (arg.k !== 'var' && arg.k !== 'nil' && exprReadsVar(arg, targetVar)) return false;
      } else if (!checkOwnedExpr(arg)) {
        return false;
      }
    }
    return true;
  };

  const checkStmt = (st: Stmt | undefined): boolean => {
    if (st === undefined) return true;
    if (tco?.recordTrmc !== undefined) {
      const recStep = matchRecordTrmcStmt(st, tco.name, tco.recordTrmc);
      if (recStep !== null) {
        for (const u of recStep.updates) {
          if (u.k === 'cons' && !checkOwnedExpr(u.elem)) return false;
          if (u.k === 'add' && !checkOwnedExpr(u.delta)) return false;
        }
        return checkSelfArgs(recStep.selfArgs);
      }
    }
    switch (st.k) {
      case 'unreachable':
        return true;
      case 'let':
        if (!checkOwnedExpr(st.e)) return false;
        return st.n === targetVar ? true : checkStmt(st.body);
      case 'match': {
        if (st.scrut === targetVar) {
          if (paramKind === 'list' && st.ty.k !== 'list') return false;
          if (paramKind === 'adt') {
            if (st.ty.k !== 'adt') return false;
            // Recursive monotonicity guard: only borrow `&'a Adt` when no matched non-Copy field
            // (at any ADT nesting depth) needs to be moved out as an owned value.
            for (const a of st.arms) {
              for (const b of a.binds) {
                if (isCopyTyWith(b.ty, copyAdts)) continue;
                if (!stmtReadsVar(a.body, b.n)) continue;
                if (mutated.has(b.n)) return false;
                const canColdCloneRcField = (): boolean =>
                  allowColdRcFields &&
                  tco === null &&
                  (b.ty.k === 'list' || (b.ty.k === 'adt' && compilerState.recursiveAdts.has(tyName(b.ty)))) &&
                  rsMaxOwnedPathUsesStmt(a.body, b.n, null, selfRoSlots) <= 1 &&
                  !rsReadsOwnedOnEveryPath(a.body, b.n, null, selfRoSlots);
                if (b.ty.k === 'list') {
                  if (
                    !rsVarValidAsBorrowedInStmtWith(
                      a.body,
                      b.n,
                      'list',
                      tco,
                      selfRoSlots,
                      roMap,
                      conds,
                      nullaryEqs,
                      tagPreds,
                      copyAdts,
                      mutated,
                    ) &&
                    !canColdCloneRcField()
                  ) {
                    return false;
                  }
                } else if (b.ty.k === 'adt' && !compilerState.recursiveAdts.has(tyName(b.ty))) {
                  if (
                    !rsVarValidAsBorrowedInStmtWith(
                      a.body,
                      b.n,
                      'adt',
                      tco,
                      selfRoSlots,
                      roMap,
                      conds,
                      nullaryEqs,
                      tagPreds,
                      copyAdts,
                      mutated,
                      allowColdRcFields,
                    )
                  ) {
                    return false;
                  }
                } else if (rsCountTotalOwnedStmt(a.body, b.n, tco, selfRoSlots) > 0 && !canColdCloneRcField()) {
                  return false;
                }
              }
            }
          }
        }
        for (const a of st.arms) {
          if (a.binds.some((b) => b.n === targetVar)) continue;
          if (!checkStmt(a.body)) return false;
        }
        return st.dflt === null || checkStmt(st.dflt);
      }
      case 'ret': {
        if (tco !== null && st.e.k === 'call' && st.e.f === tco.name) {
          return checkSelfArgs(st.e.args);
        }
        if (tco?.trmcElTy !== undefined) {
          if (st.e.k === 'cons' && st.e.t.k === 'call' && st.e.t.f === tco.name) {
            return checkOwnedExpr(st.e.h) && checkSelfArgs(st.e.t.args);
          }
          if (st.e.k === 'append' && st.e.b.k === 'call' && st.e.b.f === tco.name) {
            const lhsOk =
              (paramKind === 'list' && st.e.a.k === 'var' && st.e.a.n === targetVar) || checkOwnedExpr(st.e.a);
            return lhsOk && checkSelfArgs(st.e.b.args);
          }
        }
        if (tco?.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(st.e, tco.name, tco.optionTrmc);
          if (step !== null) {
            return checkOwnedExpr(step.elem) && checkSelfArgs(step.selfArgs);
          }
        }
        if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
          const step = matchRightFoldStep(st.e, tco.name, tco.rightFold);
          if (step !== null) {
            return step.capturedExprs.every(checkOwnedExpr) && checkSelfArgs(step.selfArgs);
          }
        }
        return checkOwnedExpr(st.e);
      }
    }
  };
  return checkStmt(s);
}

export function rsVarValidAsSliceInStmt(
  s: Stmt | undefined,
  targetVar: string,
  tco: TcoCtx | null,
  selfRoSlots: ReadonlySet<number>,
): boolean {
  return rsVarValidAsBorrowedInStmtWith(
    s,
    targetVar,
    'list',
    tco,
    selfRoSlots,
    activeRsRules.roParams,
    activeRsRules.conds,
    activeRsRules.nullaryEqs,
    activeRsRules.tagPreds,
    activeRsRules.copyAdts,
  );
}

export function computeBorrowedParams(
  fns: readonly Fn[],
  conds: ReadonlyMap<string, CondInlineRule>,
  tagPreds: ReadonlyMap<string, AdtTagPredRule>,
  nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>,
  copyAdts: ReadonlySet<string>,
  laws: readonly Law[] = [],
): {
  readonly roParams: Map<string, Set<number>>;
  readonly roParamKinds: Map<string, Map<number, RsParamRoKind>>;
  readonly coldCloneRoParams: Map<string, Set<number>>;
} {
  const fnMap = new Map(fns.map((f) => [f.name, f]));
  const roMap = new Map<string, Set<number>>();
  const roKindMap = new Map<string, Map<number, RsParamRoKind>>();

  for (const f of fns) {
    if (conds.has(f.name) || tagPreds.has(f.name) || nullaryEqs.has(f.name)) continue;
    const slots = new Set<number>();
    const kinds = new Map<number, RsParamRoKind>();
    f.params.forEach((p, idx) => {
      if (p.ty.k === 'list') {
        slots.add(idx);
        kinds.set(idx, 'list');
      } else if (p.ty.k === 'adt') {
        const an = tyName(p.ty);
        if (!copyAdts.has(an) && !compilerState.recursiveAdts.has(an)) {
          slots.add(idx);
          kinds.set(idx, 'adt');
        }
      }
    });
    if (slots.size > 0) {
      roMap.set(f.name, slots);
      roKindMap.set(f.name, kinds);
    }
  }

  const syncInterimRules = (): void => {
    setActiveRsRules({
      conds,
      tagPreds,
      nullaryEqs,
      copyAdts,
      roParams: roMap,
      roParamKinds: roKindMap,
      roWorkerFns: new Set(roMap.keys()),
    });
  };

  const verifyFnSlots = (f: Fn, slots: Set<number>, kinds: Map<number, RsParamRoKind>): boolean => {
    const tco = rsTcoCtxForFn(f);
    const mutated = collectMutatedLoopParams(f);
    let removed = false;
    const slotSnap = Array.from(slots);
    for (const slotIdx of slotSnap) {
      const p = f.params[slotIdx];
      const kind = kinds.get(slotIdx);
      if (p === undefined || kind === undefined) continue;
      if (
        !rsVarValidAsBorrowedInStmtWith(
          f.body,
          p.name,
          kind,
          tco,
          slots,
          roMap,
          conds,
          nullaryEqs,
          tagPreds,
          copyAdts,
          mutated,
        )
      ) {
        slots.delete(slotIdx);
        kinds.delete(slotIdx);
        removed = true;
      }
    }
    if (removed || slots.size === 0 || tco === null) return removed;

    const initSlices = new Set<string>();
    const initAdtRefs = new Set<string>();
    for (const idx of slots) {
      const p = f.params[idx];
      const kind = kinds.get(idx);
      if (p === undefined || kind === undefined) continue;
      if (kind === 'list') initSlices.add(p.name);
      else initAdtRefs.add(p.name);
    }

    const walkSelfSteps = (
      st: Stmt | undefined,
      slices: ReadonlySet<string>,
      extListRefs: ReadonlySet<string>,
      extAdtRefs: ReadonlySet<string>,
    ): void => {
      if (st === undefined) return;
      const checkStepArgs = (selfArgs: readonly Expr[]): void => {
        const stepSlots = Array.from(slots);
        for (const slotIdx of stepSlots) {
          const arg = selfArgs[slotIdx];
          const kind = kinds.get(slotIdx);
          const ok =
            arg !== undefined &&
            ((kind === 'list' && arg.k === 'nil') ||
              (arg.k === 'var' &&
                (kind === 'list' ? slices.has(arg.n) || extListRefs.has(arg.n) : extAdtRefs.has(arg.n))));
          if (!ok) {
            slots.delete(slotIdx);
            kinds.delete(slotIdx);
            removed = true;
          }
        }
      };
      if (tco.recordTrmc !== undefined) {
        const recStep = matchRecordTrmcStmt(st, tco.name, tco.recordTrmc);
        if (recStep !== null) {
          checkStepArgs(recStep.selfArgs);
          return;
        }
      }
      switch (st.k) {
        case 'unreachable':
          return;
        case 'let': {
          const nextSlices = new Set(slices);
          const nextListRefs = new Set(extListRefs);
          const nextAdtRefs = new Set(extAdtRefs);
          nextSlices.delete(st.n);
          nextListRefs.delete(st.n);
          nextAdtRefs.delete(st.n);
          walkSelfSteps(st.body, nextSlices, nextListRefs, nextAdtRefs);
          return;
        }
        case 'match': {
          if (st.ty.k === 'list') {
            const scrutIsExt = slices.has(st.scrut) || extListRefs.has(st.scrut);
            for (const a of st.arms) {
              const nextSlices = new Set(slices);
              const nextListRefs = new Set(extListRefs);
              const nextAdtRefs = new Set(extAdtRefs);
              for (const b of a.binds) {
                nextSlices.delete(b.n);
                nextListRefs.delete(b.n);
                nextAdtRefs.delete(b.n);
              }
              if (a.ctor === 'Con' && scrutIsExt) {
                const [hb, tb] = a.binds;
                if (
                  hb !== undefined &&
                  !isCopyTyWith(hb.ty, copyAdts) &&
                  !mutated.has(hb.n) &&
                  stmtReadsVar(a.body, hb.n) &&
                  rsCountTotalOwnedStmt(a.body, hb.n, tco, slots) === 0
                ) {
                  if (hb.ty.k === 'list') nextListRefs.add(hb.n);
                  else if (hb.ty.k === 'adt' && !compilerState.recursiveAdts.has(tyName(hb.ty))) nextAdtRefs.add(hb.n);
                }
                if (tb !== undefined && !mutated.has(tb.n)) {
                  if (
                    rsVarValidAsBorrowedInStmtWith(
                      a.body,
                      tb.n,
                      'list',
                      tco,
                      slots,
                      roMap,
                      conds,
                      nullaryEqs,
                      tagPreds,
                      copyAdts,
                      mutated,
                    )
                  ) {
                    nextSlices.add(tb.n);
                  } else {
                    nextListRefs.add(tb.n);
                  }
                }
              }
              walkSelfSteps(a.body, nextSlices, nextListRefs, nextAdtRefs);
            }
            if (st.dflt !== null) walkSelfSteps(st.dflt, slices, extListRefs, extAdtRefs);
            return;
          }
          if (st.ty.k === 'adt') {
            const scrutIsExt = extAdtRefs.has(st.scrut);
            for (const a of st.arms) {
              const nextSlices = new Set(slices);
              const nextListRefs = new Set(extListRefs);
              const nextAdtRefs = new Set(extAdtRefs);
              for (const b of a.binds) {
                nextSlices.delete(b.n);
                nextListRefs.delete(b.n);
                nextAdtRefs.delete(b.n);
                if (
                  scrutIsExt &&
                  !isCopyTyWith(b.ty, copyAdts) &&
                  !mutated.has(b.n) &&
                  stmtReadsVar(a.body, b.n) &&
                  rsCountTotalOwnedStmt(a.body, b.n, tco, slots) === 0
                ) {
                  if (b.ty.k === 'list') {
                    nextListRefs.add(b.n);
                  } else if (b.ty.k === 'adt' && !compilerState.recursiveAdts.has(tyName(b.ty))) {
                    nextAdtRefs.add(b.n);
                  }
                }
              }
              walkSelfSteps(a.body, nextSlices, nextListRefs, nextAdtRefs);
            }
            if (st.dflt !== null) walkSelfSteps(st.dflt, slices, extListRefs, extAdtRefs);
            return;
          }
          for (const a of st.arms) walkSelfSteps(a.body, slices, extListRefs, extAdtRefs);
          if (st.dflt !== null) walkSelfSteps(st.dflt, slices, extListRefs, extAdtRefs);
          return;
        }
        case 'ret': {
          if (st.e.k === 'call' && st.e.f === tco.name) {
            checkStepArgs(st.e.args);
            return;
          }
          if (tco.trmcElTy !== undefined) {
            if (st.e.k === 'cons' && st.e.t.k === 'call' && st.e.t.f === tco.name) {
              checkStepArgs(st.e.t.args);
              return;
            }
            if (st.e.k === 'append' && st.e.b.k === 'call' && st.e.b.f === tco.name) {
              checkStepArgs(st.e.b.args);
              return;
            }
          }
          if (tco.optionTrmc !== undefined) {
            const step = matchOptionTrmcStep(st.e, tco.name, tco.optionTrmc);
            if (step !== null) {
              checkStepArgs(step.selfArgs);
              return;
            }
          }
          if (tco.rightFold !== undefined && tco.recordRetTy !== undefined) {
            const step = matchRightFoldStep(st.e, tco.name, tco.rightFold);
            if (step !== null) {
              checkStepArgs(step.selfArgs);
              return;
            }
          }
          return;
        }
      }
    };

    walkSelfSteps(f.body, initSlices, new Set(), initAdtRefs);
    return removed;
  };

  let changed = true;
  while (changed) {
    changed = false;
    syncInterimRules();
    const roEntries = Array.from(roMap.entries());
    for (const [fnName, slots] of roEntries) {
      const f = fnMap.get(fnName);
      const kinds = roKindMap.get(fnName);
      if (f === undefined || kinds === undefined) continue;
      if (verifyFnSlots(f, slots, kinds)) {
        changed = true;
        if (slots.size === 0) {
          roMap.delete(fnName);
          roKindMap.delete(fnName);
        }
      }
    }
  }

  const coldCloneRoParams = refineColdCloneBorrowedParams(
    fns,
    fnMap,
    roMap,
    roKindMap,
    conds,
    tagPreds,
    nullaryEqs,
    copyAdts,
    laws,
  );
  return { roParams: roMap, roParamKinds: roKindMap, coldCloneRoParams };
}
