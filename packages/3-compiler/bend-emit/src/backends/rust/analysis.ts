// Rust backend type, Copy-derivation, borrow/move, and interprocedural &'a List<T> slice analysis.
import { adtCtors } from '../../phases/frontend.js';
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
  type NatBinOp,
  rtId,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  type Ty,
  tyName,
} from '../../phases/ir.js';
import {
  collectMutatedLoopParams,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';

export function rsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'u64';
    case 'u32':
      return 'u32';
    case 'bool':
      return 'bool';
    case 'list':
      return `Rc<List<${rsTy(t.el)}>>`;
    case 'adt': {
      const an = tyName(t);
      return compilerState.recursiveAdts.has(an) ? `Rc<${an}>` : an;
    }
  }
}

export function rsNatBin(op: NatBinOp, a: string, b: string): string {
  return `${rtId(`nat_${op}`)}(${a}, ${b})`;
}

export type RsInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly copyAdts: ReadonlySet<string>;
  readonly roParams: ReadonlyMap<string, ReadonlySet<number>>;
  readonly roWorkerFns: ReadonlySet<string>;
};

export let activeRsRules: RsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
  copyAdts: new Set(),
  roParams: new Map(),
  roWorkerFns: new Set(),
};

export function setActiveRsRules(rules: RsInlineRules): void {
  activeRsRules = rules;
}

function isCopyTyWith(t: Ty, copyAdts: ReadonlySet<string>): boolean {
  if (t.k === 'nat' || t.k === 'u32' || t.k === 'bool') return true;
  if (t.k === 'list') return false;
  return copyAdts.has(tyName(t));
}

export function computeCopyAdts(adts: readonly AdtTy[]): Set<string> {
  const copySet = new Set<string>();
  for (const a of adts) {
    const an = tyName(a);
    if (!compilerState.recursiveAdts.has(an)) copySet.add(an);
  }
  let changed = true;
  while (changed) {
    changed = false;
    for (const a of adts) {
      const an = tyName(a);
      if (!copySet.has(an)) continue;
      const allFieldsCopy = adtCtors(a).every((c) => c.fields.every((fl) => isCopyTyWith(fl.ty, copySet)));
      if (!allFieldsCopy) {
        copySet.delete(an);
        changed = true;
      }
    }
  }
  return copySet;
}

export function rsIsCopyTy(t: Ty): boolean {
  return isCopyTyWith(t, activeRsRules.copyAdts);
}

export type RsScope = {
  readonly ownedVars: ReadonlySet<string>;
  readonly loopCarryParams: ReadonlySet<string>;
  readonly mutatedParams: ReadonlySet<string>;
  readonly refVars: ReadonlySet<string>;
  readonly refRoots: ReadonlyMap<string, string>;
  readonly sliceVars: ReadonlySet<string>;
  readonly extRoots: ReadonlySet<string>;
  readonly selfRoSlots: ReadonlySet<number>;
  readonly sliceLifetime: string;
};

export const EMPTY_RS_SCOPE: RsScope = {
  ownedVars: new Set(),
  loopCarryParams: new Set(),
  mutatedParams: new Set(),
  refVars: new Set(),
  refRoots: new Map(),
  sliceVars: new Set(),
  extRoots: new Set(),
  selfRoSlots: new Set(),
  sliceLifetime: '',
};

export function rsTcoCtxForFn(f: Fn): TcoCtx | null {
  if (f.tailRecursive) {
    const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    return { name: f.name, params: tcoParams };
  }
  if (f.trmc === true && f.ret.k === 'list') {
    return { name: f.name, params: f.params, trmcElTy: rsTy(f.ret.el) };
  }
  if (f.recordTrmc !== undefined) {
    return { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
  }
  if (f.optionTrmc !== undefined) {
    return { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
  }
  if (f.rightFold !== undefined) {
    return { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: rsTy(f.ret) };
  }
  return null;
}

export function rsIsBorrowedAppendLhs(e: Expr & { readonly k: 'append' }): boolean {
  return e.a.k === 'var' && !exprReadsVar(e.b, e.a.n);
}

export function rsIsBorrowedCallArgWith(
  args: readonly Expr[],
  idx: number,
  calleeRo: ReadonlySet<number> | undefined,
): boolean {
  if (calleeRo === undefined || !calleeRo.has(idx)) return false;
  const cur = args[idx];
  if (cur === undefined || cur.k !== 'var') return false;
  for (let j = idx + 1; j < args.length; j++) {
    const later = args[j];
    if (later === undefined) continue;
    if (calleeRo.has(j) && later.k === 'var' && later.n === cur.n) continue;
    if (exprReadsVar(later, cur.n)) return false;
  }
  return true;
}

export function rsIsBorrowedNullaryEqArgs(
  e: Expr & { readonly k: 'call' },
  rule: NullaryAdtEqRule,
): { readonly borrowLhs: boolean; readonly borrowRhs: boolean } {
  const lhs = e.args[rule.lhsIdx];
  const rhs = e.args[rule.rhsIdx];
  if (lhs === undefined || rhs === undefined) return { borrowLhs: false, borrowRhs: false };
  return {
    borrowLhs: lhs.k === 'var' && !exprReadsVar(rhs, lhs.n),
    borrowRhs: rhs.k === 'var',
  };
}

export function rsVarValidAsSliceInStmtWith(
  s: Stmt | undefined,
  targetVar: string,
  tco: TcoCtx | null,
  selfRoSlots: ReadonlySet<number>,
  roMap: ReadonlyMap<string, ReadonlySet<number>>,
  conds: ReadonlyMap<string, CondInlineRule>,
  nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>,
  tagPreds: ReadonlyMap<string, AdtTagPredRule>,
): boolean {
  const checkOwnedExpr = (e: Expr): boolean => {
    if (e.k === 'var') return e.n !== targetVar;
    if (e.k === 'append' && rsIsBorrowedAppendLhs(e)) {
      return checkOwnedExpr(e.b);
    }
    if (e.k === 'call') {
      const exp = expandCondInlineCall(e, conds);
      if (exp !== null) {
        return checkOwnedExpr(exp.cond) && checkOwnedExpr(exp.trueExpr) && checkOwnedExpr(exp.falseExpr);
      }
      if (!nullaryEqs.has(e.f) && !tagPreds.has(e.f)) {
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
        if (arg.k !== 'var' && exprReadsVar(arg, targetVar)) return false;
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
        if (st.scrut === targetVar && st.ty.k !== 'list') return false;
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
            const lhsOk = (st.e.a.k === 'var' && st.e.a.n === targetVar) || checkOwnedExpr(st.e.a);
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
  return rsVarValidAsSliceInStmtWith(
    s,
    targetVar,
    tco,
    selfRoSlots,
    activeRsRules.roParams,
    activeRsRules.conds,
    activeRsRules.nullaryEqs,
    activeRsRules.tagPreds,
  );
}

export function computeBorrowedListParams(
  fns: readonly Fn[],
  conds: ReadonlyMap<string, CondInlineRule>,
  tagPreds: ReadonlyMap<string, AdtTagPredRule>,
  nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>,
  copyAdts: ReadonlySet<string>,
): Map<string, Set<number>> {
  const fnMap = new Map(fns.map((f) => [f.name, f]));
  const roMap = new Map<string, Set<number>>();
  for (const f of fns) {
    if (conds.has(f.name) || tagPreds.has(f.name) || nullaryEqs.has(f.name)) continue;
    const slots = new Set<number>();
    f.params.forEach((p, idx) => {
      if (p.ty.k === 'list') slots.add(idx);
    });
    if (slots.size > 0) roMap.set(f.name, slots);
  }

  const verifyFnSlots = (f: Fn, slots: Set<number>): boolean => {
    const tco = rsTcoCtxForFn(f);
    const mutated = collectMutatedLoopParams(f);
    let removed = false;
    const slotSnap = Array.from(slots);
    for (const slotIdx of slotSnap) {
      const p = f.params[slotIdx];
      if (p === undefined) continue;
      if (!rsVarValidAsSliceInStmtWith(f.body, p.name, tco, slots, roMap, conds, nullaryEqs, tagPreds)) {
        slots.delete(slotIdx);
        removed = true;
      }
    }
    if (removed || slots.size === 0 || tco === null) return removed;

    // Verify every self tail-call argument into `slots` is `'a`-rooted (`sliceVars` or `'a`-rooted `&Rc<List<...>>`).
    const initSlices = new Set<string>();
    for (const idx of slots) {
      const p = f.params[idx];
      if (p !== undefined) initSlices.add(p.name);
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
          const ok = arg !== undefined && arg.k === 'var' && (slices.has(arg.n) || extListRefs.has(arg.n));
          if (!ok) {
            slots.delete(slotIdx);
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
                  else if (hb.ty.k === 'adt') nextAdtRefs.add(hb.n);
                }
                if (tb !== undefined && !mutated.has(tb.n)) {
                  if (rsVarValidAsSliceInStmtWith(a.body, tb.n, tco, slots, roMap, conds, nullaryEqs, tagPreds)) {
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
                  if (b.ty.k === 'list') nextListRefs.add(b.n);
                  else if (b.ty.k === 'adt') nextAdtRefs.add(b.n);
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
    walkSelfSteps(f.body, initSlices, new Set(), new Set());
    return removed;
  };

  let changed = true;
  while (changed) {
    changed = false;
    const roEntries = Array.from(roMap.entries());
    for (const [fnName, slots] of roEntries) {
      const f = fnMap.get(fnName);
      if (f === undefined) continue;
      if (verifyFnSlots(f, slots)) {
        changed = true;
        if (slots.size === 0) roMap.delete(fnName);
      }
    }
  }
  return roMap;
}

export function rsCountVarUsesExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  if (e.k === 'call') {
    const exp = expandCondInlineCall(e, activeRsRules.conds);
    if (exp !== null) {
      return (
        rsCountVarUsesExpr(exp.cond, target) +
        Math.max(rsCountVarUsesExpr(exp.trueExpr, target), rsCountVarUsesExpr(exp.falseExpr, target))
      );
    }
  }
  let total = 0;
  for (const ch of children(e)) total += rsCountVarUsesExpr(ch, target);
  return total;
}

export function rsHasBorrowAfterOwnedUse(
  exprs: readonly Expr[],
  target: string,
  refRoots?: ReadonlyMap<string, string>,
): boolean {
  let sawOwned = false;
  const isBorrowOfTarget = (varName: string): boolean => varName === target || refRoots?.get(varName) === target;
  const walk = (e: Expr): boolean => {
    if (e.k === 'var') {
      if (refRoots?.get(e.n) === target && sawOwned) return true;
      if (e.n === target) sawOwned = true;
      return false;
    }
    if (e.k === 'append' && rsIsBorrowedAppendLhs(e) && e.a.k === 'var') {
      if (isBorrowOfTarget(e.a.n) && sawOwned) return true;
      return walk(e.b);
    }
    if (e.k === 'call') {
      const eqRule = activeRsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          if (activeRsRules.copyAdts.has(eqRule.adtName)) {
            return walk(lhs) || walk(rhs);
          }
          const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
          if (b.borrowLhs) {
            if (lhs.k === 'var' && isBorrowOfTarget(lhs.n) && sawOwned) return true;
          } else if (walk(lhs)) {
            return true;
          }
          if (b.borrowRhs) {
            if (rhs.k === 'var' && isBorrowOfTarget(rhs.n) && sawOwned) return true;
          } else if (walk(rhs)) {
            return true;
          }
          return false;
        }
      }
      const tpRule = activeRsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        if (activeRsRules.copyAdts.has(tpRule.adtName)) return walk(e.args[0]);
        if (e.args[0].k === 'var') return isBorrowOfTarget(e.args[0].n) && sawOwned;
        return walk(e.args[0]);
      }
      const exp = expandCondInlineCall(e, activeRsRules.conds);
      if (exp !== null) {
        if (walk(exp.cond)) return true;
        const baseOwned = sawOwned;
        if (walk(exp.trueExpr)) return true;
        const trueOwned = sawOwned;
        sawOwned = baseOwned;
        if (walk(exp.falseExpr)) return true;
        sawOwned = sawOwned || trueOwned;
        return false;
      }
      const calleeRo = activeRsRules.roWorkerFns.has(e.f) ? activeRsRules.roParams.get(e.f) : undefined;
      if (calleeRo !== undefined && calleeRo.size > 0) {
        for (let i = 0; i < e.args.length; i++) {
          const arg = e.args[i];
          if (arg === undefined) continue;
          if (rsIsBorrowedCallArgWith(e.args, i, calleeRo) && arg.k === 'var') {
            if (isBorrowOfTarget(arg.n) && sawOwned) return true;
          } else if (walk(arg)) {
            return true;
          }
        }
        return false;
      }
    }
    for (const ch of children(e)) {
      if (walk(ch)) return true;
    }
    return false;
  };
  for (const ex of exprs) {
    if (walk(ex)) return true;
  }
  return false;
}

export function rsCountRawOwnedExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  if (e.k === 'append' && rsIsBorrowedAppendLhs(e)) {
    return rsCountRawOwnedExpr(e.b, target);
  }
  if (e.k === 'call') {
    const eqRule = activeRsRules.nullaryEqs.get(e.f);
    if (eqRule !== undefined && e.args.length === 2) {
      const lhs = e.args[eqRule.lhsIdx];
      const rhs = e.args[eqRule.rhsIdx];
      if (lhs !== undefined && rhs !== undefined) {
        if (activeRsRules.copyAdts.has(eqRule.adtName)) return 0;
        const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
        return (
          (b.borrowLhs ? 0 : rsCountRawOwnedExpr(lhs, target)) + (b.borrowRhs ? 0 : rsCountRawOwnedExpr(rhs, target))
        );
      }
    }
    const tpRule = activeRsRules.tagPreds.get(e.f);
    if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
      if (activeRsRules.copyAdts.has(tpRule.adtName)) return 0;
      return e.args[0].k === 'var' ? 0 : rsCountRawOwnedExpr(e.args[0], target);
    }
    const exp = expandCondInlineCall(e, activeRsRules.conds);
    if (exp !== null) {
      return (
        rsCountRawOwnedExpr(exp.cond, target) +
        rsCountRawOwnedExpr(exp.trueExpr, target) +
        rsCountRawOwnedExpr(exp.falseExpr, target)
      );
    }
    const calleeRo = activeRsRules.roWorkerFns.has(e.f) ? activeRsRules.roParams.get(e.f) : undefined;
    if (calleeRo !== undefined && calleeRo.size > 0) {
      let sum = 0;
      for (let i = 0; i < e.args.length; i++) {
        const arg = e.args[i];
        if (arg === undefined || rsIsBorrowedCallArgWith(e.args, i, calleeRo)) continue;
        sum += rsCountRawOwnedExpr(arg, target);
      }
      return sum;
    }
  }
  let total = 0;
  for (const ch of children(e)) total += rsCountRawOwnedExpr(ch, target);
  return total;
}

function rsCountChangedSelfArgs(
  args: readonly Expr[],
  tco: TcoCtx,
  target: string,
  includeUnchangedSelf: boolean,
): number {
  let total = 0;
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (!includeUnchangedSelf && p !== undefined && a.k === 'var' && a.n === p.name) return;
    total += rsCountVarUsesExpr(a, target);
  });
  return total;
}

export function rsCountVarUsesStmt(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  includeUnchangedSelf = false,
): number {
  if (s === undefined) return 0;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) {
      let total = rsCountChangedSelfArgs(recStep.selfArgs, tco, target, includeUnchangedSelf);
      for (const u of recStep.updates) {
        if (u.k === 'cons') total += rsCountVarUsesExpr(u.elem, target);
        else if (u.k === 'add') total += rsCountVarUsesExpr(u.delta, target);
      }
      return total;
    }
  }
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'let':
      return (
        rsCountVarUsesExpr(s.e, target) +
        (s.n === target ? 0 : rsCountVarUsesStmt(s.body, target, tco, includeUnchangedSelf))
      );
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? rsCountVarUsesStmt(s.dflt, target, tco, includeUnchangedSelf) : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (bound.has(target)) continue;
        const u = rsCountVarUsesStmt(a.body, target, tco, includeUnchangedSelf);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return rsCountChangedSelfArgs(s.e.args, tco, target, includeUnchangedSelf);
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          return (
            rsCountVarUsesExpr(s.e.h, target) + rsCountChangedSelfArgs(s.e.t.args, tco, target, includeUnchangedSelf)
          );
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          return (
            rsCountVarUsesExpr(s.e.a, target) + rsCountChangedSelfArgs(s.e.b.args, tco, target, includeUnchangedSelf)
          );
        }
      }
      if (tco?.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, tco.name, tco.optionTrmc);
        if (step !== null) {
          return (
            rsCountVarUsesExpr(step.elem, target) +
            rsCountChangedSelfArgs(step.selfArgs, tco, target, includeUnchangedSelf)
          );
        }
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const step = matchRightFoldStep(s.e, tco.name, tco.rightFold);
        if (step !== null) {
          let total = rsCountChangedSelfArgs(step.selfArgs, tco, target, includeUnchangedSelf);
          for (const ce of step.capturedExprs) total += rsCountVarUsesExpr(ce, target);
          return total;
        }
      }
      return rsCountVarUsesExpr(s.e, target);
    }
  }
}

export function rsCountTotalOwnedStmt(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  selfRoSlots?: ReadonlySet<number>,
): number {
  if (s === undefined) return 0;
  const countOwnedSelfArgs = (selfArgs: readonly Expr[]): number => {
    let total = 0;
    selfArgs.forEach((a, i) => {
      if (selfRoSlots?.has(i)) return;
      const p = tco?.params[i];
      if (p !== undefined && a.k === 'var' && a.n === p.name) return;
      total += rsCountRawOwnedExpr(a, target);
    });
    return total;
  };
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) {
      let total = countOwnedSelfArgs(recStep.selfArgs);
      for (const u of recStep.updates) {
        if (u.k === 'cons') total += rsCountRawOwnedExpr(u.elem, target);
        else if (u.k === 'add') total += rsCountRawOwnedExpr(u.delta, target);
      }
      return total;
    }
  }
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'let':
      return (
        rsCountRawOwnedExpr(s.e, target) +
        (s.n === target ? 0 : rsCountTotalOwnedStmt(s.body, target, tco, selfRoSlots))
      );
    case 'match': {
      let total = 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === target)) total += rsCountTotalOwnedStmt(a.body, target, tco, selfRoSlots);
      }
      if (s.dflt !== null) total += rsCountTotalOwnedStmt(s.dflt, target, tco, selfRoSlots);
      return total;
    }
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return countOwnedSelfArgs(s.e.args);
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          return rsCountRawOwnedExpr(s.e.h, target) + countOwnedSelfArgs(s.e.t.args);
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          return rsCountRawOwnedExpr(s.e.a, target) + countOwnedSelfArgs(s.e.b.args);
        }
      }
      if (tco?.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, tco.name, tco.optionTrmc);
        if (step !== null) {
          return rsCountRawOwnedExpr(step.elem, target) + countOwnedSelfArgs(step.selfArgs);
        }
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const step = matchRightFoldStep(s.e, tco.name, tco.rightFold);
        if (step !== null) {
          let total = countOwnedSelfArgs(step.selfArgs);
          for (const ce of step.capturedExprs) total += rsCountRawOwnedExpr(ce, target);
          return total;
        }
      }
      return rsCountRawOwnedExpr(s.e, target);
    }
  }
}

function rsReadsOwnedOnEveryPath(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  selfRoSlots?: ReadonlySet<number>,
): boolean {
  if (s === undefined) return false;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsCountTotalOwnedStmt(s, target, tco, selfRoSlots) > 0;
  }
  switch (s.k) {
    case 'unreachable':
      return true;
    case 'ret':
      return rsCountTotalOwnedStmt(s, target, tco, selfRoSlots) > 0;
    case 'let':
      if (rsCountVarUsesExpr(s.e, target) > 0) return true;
      return s.n !== target && rsReadsOwnedOnEveryPath(s.body, target, tco, selfRoSlots);
    case 'match': {
      let sawBranch = false;
      for (const a of s.arms) {
        sawBranch = true;
        if (a.binds.some((b) => b.n === target)) return false;
        if (!rsReadsOwnedOnEveryPath(a.body, target, tco, selfRoSlots)) return false;
      }
      if (s.dflt !== null) {
        sawBranch = true;
        if (!rsReadsOwnedOnEveryPath(s.dflt, target, tco, selfRoSlots)) return false;
      }
      return sawBranch;
    }
  }
}

export function rsCanBindAsRef(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  selfRoSlots?: ReadonlySet<number>,
): boolean {
  if (!stmtReadsVar(s, target)) return false;
  const totalOwned = rsCountTotalOwnedStmt(s, target, tco, selfRoSlots);
  if (totalOwned === 0) return true;
  return totalOwned === 1 && !rsReadsOwnedOnEveryPath(s, target, tco, selfRoSlots);
}

export function rsHasLiveRefBorrow(s: Stmt, rootVar: string, refRoots: ReadonlyMap<string, string>): boolean {
  for (const [rv, root] of refRoots) {
    if (root === rootVar && stmtReadsVar(s, rv)) return true;
  }
  return false;
}

export function rsEvaluatedSelfArgs(
  args: readonly Expr[],
  tco: TcoCtx,
  selfRoSlots?: ReadonlySet<number>,
): { readonly exprs: Expr[]; readonly reassigned: Set<string> } {
  const exprs: Expr[] = [];
  const reassigned = new Set<string>();
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined || (a.k === 'var' && a.n === p.name)) return;
    if (!selfRoSlots?.has(i)) exprs.push(a);
    reassigned.add(p.name);
  });
  return { exprs, reassigned };
}

export function rsBuildRemMoves(
  exprs: readonly Expr[],
  after: Stmt | 'continue' | 'exit',
  tco: TcoCtx | null,
  scope: RsScope,
  reassignedOnContinue?: ReadonlySet<string>,
  shadowedInAfter?: string,
): Map<string, number> {
  const rem = new Map<string, number>();
  if (scope.ownedVars.size === 0 || exprs.length === 0) return rem;
  const candidateVars = new Set<string>();
  const collectVars = (node: Expr): void => {
    if (node.k === 'var') candidateVars.add(node.n);
    else {
      const exp = expandCondInlineCall(node, activeRsRules.conds);
      if (exp !== null) {
        collectVars(exp.cond);
        collectVars(exp.trueExpr);
        collectVars(exp.falseExpr);
      } else {
        for (const c of children(node)) collectVars(c);
      }
    }
  };
  for (const ex of exprs) collectVars(ex);
  const counts = new Map<string, number>();
  for (const v of candidateVars) {
    let c = 0;
    for (const ex of exprs) c += rsCountRawOwnedExpr(ex, v);
    if (c > 0) counts.set(v, c);
  }
  for (const [v, cnt] of counts) {
    if (
      cnt < 1 ||
      !scope.ownedVars.has(v) ||
      scope.refVars.has(v) ||
      scope.sliceVars.has(v) ||
      rsHasBorrowAfterOwnedUse(exprs, v, scope.refRoots)
    ) {
      continue;
    }
    if (after === 'exit') {
      rem.set(v, cnt);
      continue;
    }
    if (after === 'continue') {
      if (!scope.loopCarryParams.has(v) || reassignedOnContinue?.has(v) === true) {
        rem.set(v, cnt);
      }
      continue;
    }
    if (shadowedInAfter === v && tco !== null && scope.loopCarryParams.has(v)) continue;
    if (rsHasLiveRefBorrow(after, v, scope.refRoots)) continue;
    const includeUnchanged = tco !== null && scope.loopCarryParams.has(v);
    if (rsCountVarUsesStmt(after, v, tco, includeUnchanged) === 0) {
      rem.set(v, cnt);
    }
  }
  return rem;
}
