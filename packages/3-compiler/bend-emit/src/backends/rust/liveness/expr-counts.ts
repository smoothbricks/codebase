// Rust backend occurrence counting, borrow-vs-move conflict detection, and topological evaluation ordering.
import { expandCondInlineCall, type NullaryAdtEqRule } from '../../../phases/interproc-superopt.js';
import { children, type Expr, exprReadsVar } from '../../../phases/ir.js';
import { activeRsRules, type RsParamRoKind } from '../types.js';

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
