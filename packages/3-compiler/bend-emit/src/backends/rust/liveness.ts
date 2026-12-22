// Rust backend occurrence counting, borrow-vs-move conflict detection, and topological evaluation ordering.
import { expandCondInlineCall, type NullaryAdtEqRule } from '../../phases/interproc-superopt.js';
import { children, type Expr, exprReadsVar, type Stmt, stmtReadsVar, type TcoCtx } from '../../phases/ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../../phases/loop-superopt.js';
import { activeRsRules, type RsParamRoKind, type RsScope } from './types.js';

export function rsIsBorrowedAppendLhs(e: Expr & { readonly k: 'append' }): boolean {
  return e.a.k === 'var' && rsCountRawOwnedExpr(e.b, e.a.n) === 0;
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
    if (rsCountRawOwnedExpr(later, cur.n) > 0) return false;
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
    borrowLhs: lhs.k === 'var' && rsCountRawOwnedExpr(rhs, lhs.n) === 0,
    borrowRhs: rhs.k === 'var',
  };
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

export function rsCountRawOwnedExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  if (e.k === 'append' && e.a.k === 'var' && rsCountRawOwnedExpr(e.b, e.a.n) === 0) {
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

export function rsOrderOwnedExprIndices(
  items: readonly { readonly idx: number; readonly expr: Expr }[],
  refRoots?: ReadonlyMap<string, string>,
): number[] {
  if (items.length <= 1) return items.map((x) => x.idx);
  const vars = new Set<string>();
  const collect = (node: Expr): void => {
    if (node.k === 'var') {
      vars.add(node.n);
      const root = refRoots?.get(node.n);
      if (root !== undefined) vars.add(root);
    } else {
      const exp = expandCondInlineCall(node, activeRsRules.conds);
      if (exp !== null) {
        collect(exp.cond);
        collect(exp.trueExpr);
        collect(exp.falseExpr);
      } else {
        for (const c of children(node)) collect(c);
      }
    }
  };
  for (const it of items) collect(it.expr);

  const exprReadsOrBorrowsRoot = (ex: Expr, v: string): boolean => {
    if (exprReadsVar(ex, v)) return true;
    if (refRoots !== undefined) {
      for (const [rv, root] of refRoots) {
        if (root === v && exprReadsVar(ex, rv)) return true;
      }
    }
    return false;
  };

  const n = items.length;
  const edges: number[][] = Array.from({ length: n }, () => []);
  const indeg = new Int32Array(n);
  for (let a = 0; a < n; a++) {
    const exA = items[a]?.expr;
    if (exA === undefined) continue;
    for (let b = 0; b < n; b++) {
      if (a === b) continue;
      const exB = items[b]?.expr;
      if (exB === undefined) continue;
      let mustPrecede = false;
      for (const v of vars) {
        if (rsCountRawOwnedExpr(exA, v) === 0 && exprReadsOrBorrowsRoot(exA, v) && rsCountRawOwnedExpr(exB, v) > 0) {
          mustPrecede = true;
          break;
        }
      }
      if (mustPrecede) {
        edges[a]?.push(b);
        indeg[b] = (indeg[b] ?? 0) + 1;
      }
    }
  }

  const orderedPos: number[] = [];
  const used = new Uint8Array(n);
  for (let step = 0; step < n; step++) {
    let pick = -1;
    for (let i = 0; i < n; i++) {
      if (used[i] === 0 && indeg[i] === 0) {
        pick = i;
        break;
      }
    }
    if (pick === -1) return items.map((x) => x.idx);
    used[pick] = 1;
    orderedPos.push(pick);
    for (const nxt of edges[pick] ?? []) {
      indeg[nxt] = (indeg[nxt] ?? 0) - 1;
    }
  }
  return orderedPos.map((pos) => items[pos]?.idx ?? 0);
}

export interface RsCallEvalPlan {
  readonly calleeRo: ReadonlySet<number> | undefined;
  readonly calleeRoKinds: ReadonlyMap<number, RsParamRoKind> | undefined;
  readonly directBorrowSlots: ReadonlySet<number>;
  readonly orderedEvalIdx: readonly number[];
  readonly reordered: boolean;
}

export function rsCallEvalOrder(
  e: Expr & { readonly k: 'call' },
  refRoots?: ReadonlyMap<string, string>,
): RsCallEvalPlan {
  const isRoWorker = activeRsRules.roWorkerFns.has(e.f);
  const calleeRo = isRoWorker ? activeRsRules.roParams.get(e.f) : undefined;
  const calleeRoKinds = isRoWorker ? activeRsRules.roParamKinds.get(e.f) : undefined;
  const directBorrowSlots = new Set<number>();
  const evalItems: { readonly idx: number; readonly expr: Expr }[] = [];
  for (let i = 0; i < e.args.length; i++) {
    const arg = e.args[i];
    if (arg === undefined) continue;
    if (calleeRo?.has(i) === true && (arg.k === 'nil' || rsIsBorrowedCallArgWith(e.args, i, calleeRo))) {
      directBorrowSlots.add(i);
    } else {
      evalItems.push({ idx: i, expr: arg });
    }
  }
  const orderedEvalIdx = rsOrderOwnedExprIndices(evalItems, refRoots);
  let reordered = false;
  for (let pos = 0; pos < evalItems.length; pos++) {
    if (orderedEvalIdx[pos] !== evalItems[pos]?.idx) {
      reordered = true;
      break;
    }
  }
  return { calleeRo, calleeRoKinds, directBorrowSlots, orderedEvalIdx, reordered };
}

export interface RsTupleEvalPlan {
  readonly orderedIdx: readonly number[];
  readonly reordered: boolean;
}

export function rsTupleEvalOrder(args: readonly Expr[], refRoots?: ReadonlyMap<string, string>): RsTupleEvalPlan {
  if (args.length <= 1) return { orderedIdx: args.map((_, idx) => idx), reordered: false };
  const items = args.map((expr, idx) => ({ idx, expr }));
  const orderedIdx = rsOrderOwnedExprIndices(items, refRoots);
  let reordered = false;
  for (let i = 0; i < orderedIdx.length; i++) {
    if (orderedIdx[i] !== i) {
      reordered = true;
      break;
    }
  }
  return { orderedIdx, reordered };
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
      const plan = rsCallEvalOrder(e, refRoots);
      for (const idx of plan.orderedEvalIdx) {
        const arg = e.args[idx];
        if (arg !== undefined && walk(arg)) return true;
      }
      for (const idx of plan.directBorrowSlots) {
        const arg = e.args[idx];
        if (arg !== undefined && arg.k === 'var' && isBorrowOfTarget(arg.n) && sawOwned) return true;
      }
      return false;
    }
    if (e.k === 'ctor' && e.args.length >= 2) {
      const plan = rsTupleEvalOrder(e.args, refRoots);
      for (const idx of plan.orderedIdx) {
        const arg = e.args[idx];
        if (arg !== undefined && walk(arg)) return true;
      }
      return false;
    }
    if (e.k === 'cons') {
      const pair = [e.h, e.t];
      const plan = rsTupleEvalOrder(pair, refRoots);
      for (const idx of plan.orderedIdx) {
        const arg = pair[idx];
        if (arg !== undefined && walk(arg)) return true;
      }
      return false;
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
