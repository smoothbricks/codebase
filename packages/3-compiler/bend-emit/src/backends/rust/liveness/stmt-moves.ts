// Rust statement-level variable liveness, reference-binding eligibility, and remaining-move maps.
import { expandCondInlineCall } from '../../../phases/interproc-superopt.js';
import { children, type Expr, type Stmt, stmtReadsVar, type TcoCtx } from '../../../phases/ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../../../phases/loop-superopt.js';
import { activeRsRules, rsIsCopyTy, type RsScope } from '../types.js';
import {
  rsCountRawOwnedExpr,
  rsCountVarUsesExpr,
  rsHasBorrowAfterOwnedUse,
  rsOrderOwnedExprIndices,
} from './expr-counts.js';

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
  const countOwnedSelfArgsFor = (selfArgs: readonly Expr[], varName: string): number => {
    let total = 0;
    selfArgs.forEach((a, i) => {
      if (selfRoSlots?.has(i)) return;
      const p = tco?.params[i];
      if (p !== undefined && a.k === 'var' && a.n === p.name) return;
      total += rsCountRawOwnedExpr(a, varName);
    });
    return total;
  };
  const countOwnedSelfArgs = (selfArgs: readonly Expr[]): number => countOwnedSelfArgsFor(selfArgs, target);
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
          const lhsOwned =
            s.e.a.k === 'var' && countOwnedSelfArgsFor(s.e.b.args, s.e.a.n) === 0
              ? 0
              : rsCountRawOwnedExpr(s.e.a, target);
          return lhsOwned + countOwnedSelfArgs(s.e.b.args);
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

export function rsReadsOwnedOnEveryPath(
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

export function rsMaxOwnedPathUsesStmt(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  selfRoSlots?: ReadonlySet<number>,
): number {
  if (s === undefined) return 0;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsCountTotalOwnedStmt(s, target, tco, selfRoSlots);
  }
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return rsCountTotalOwnedStmt(s, target, tco, selfRoSlots);
    case 'let':
      return (
        rsCountRawOwnedExpr(s.e, target) +
        (s.n === target ? 0 : rsMaxOwnedPathUsesStmt(s.body, target, tco, selfRoSlots))
      );
    case 'match': {
      let maxArm = s.dflt !== null ? rsMaxOwnedPathUsesStmt(s.dflt, target, tco, selfRoSlots) : 0;
      for (const a of s.arms) {
        if (a.binds.some((b) => b.n === target)) continue;
        const u = rsMaxOwnedPathUsesStmt(a.body, target, tco, selfRoSlots);
        if (u > maxArm) maxArm = u;
      }
      return maxArm;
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
  if (tco !== null && totalOwned > 1) return false;
  if (tco === null && rsMaxOwnedPathUsesStmt(s, target, null, selfRoSlots) > 1) return false;
  return !rsReadsOwnedOnEveryPath(s, target, tco, selfRoSlots) || rsCountVarUsesStmt(s, target, tco, true) > 1;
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
  refRoots?: ReadonlyMap<string, string>,
): { readonly indices: number[]; readonly exprs: Expr[]; readonly reassigned: Set<string> } {
  const ownedItems: { readonly idx: number; readonly expr: Expr }[] = [];
  const roIndices: number[] = [];
  const reassigned = new Set<string>();
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined || (a.k === 'var' && a.n === p.name)) return;
    if (selfRoSlots?.has(i)) roIndices.push(i);
    else ownedItems.push({ idx: i, expr: a });
    reassigned.add(p.name);
  });
  const orderedOwnedIdx = rsOrderOwnedExprIndices(ownedItems, refRoots);
  const exprs: Expr[] = [];
  for (const idx of orderedOwnedIdx) {
    const ex = args[idx];
    if (ex !== undefined) exprs.push(ex);
  }
  return { indices: [...roIndices, ...orderedOwnedIdx], exprs, reassigned };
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
    if (node.k === 'var') {
      if (!rsIsCopyTy(node.ty)) candidateVars.add(node.n);
    } else {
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
