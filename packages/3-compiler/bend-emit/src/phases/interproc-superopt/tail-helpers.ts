// Single-use continuation, expression-position helper, and pure tail-helper inlining.
import { cancelPredPlusOneInStmt, simplifyCanonicalFn } from '../canonical-superopt.js';
import {
  children,
  countRawVarUsesExpr,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  isTotalPureExprWithFns,
  nextTempUidForFn,
  type Stmt,
  stmtNodeCount,
  substAndAlphaStmt,
  type Ty,
} from '../ir.js';

export function isInlineCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function isPureBoolPrimitiveFn(callee: Fn): boolean {
  return (
    callee.ret.k === 'bool' &&
    callee.params.length >= 1 &&
    callee.params.length <= 2 &&
    callee.params.every((p) => p.ty.k === 'bool') &&
    isPureBoolDecisionStmt(callee, callee.body)
  );
}

function isPureBoolDecisionStmt(callee: Fn, s: Stmt): boolean {
  if (s.k === 'ret') return true;
  if (s.k !== 'match' || !isExhaustiveBoolMatch(s)) return false;
  const isBoolParam = callee.params.some((p) => p.ty.k === 'bool' && p.name === s.scrut);
  if (!isBoolParam) return false;
  return (
    s.arms.every((a) => isPureBoolDecisionStmt(callee, a.body)) &&
    (s.dflt === null || isPureBoolDecisionStmt(callee, s.dflt))
  );
}

function countVarUsesOnAnyPath(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countVarUsesOnAnyPath(s.body, target));
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? countVarUsesOnAnyPath(s.dflt, target) : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (bound.has(target)) continue;
        const u = countVarUsesOnAnyPath(a.body, target);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
  }
}

export function countTotalVarUsesStmt(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countTotalVarUsesStmt(s.body, target));
    case 'match': {
      let total = s.scrut === target ? 1 : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (!bound.has(target)) total += countTotalVarUsesStmt(a.body, target);
      }
      if (s.dflt !== null) total += countTotalVarUsesStmt(s.dflt, target);
      return total;
    }
  }
}

function exprNodeCount(e: Expr): number {
  let total = 1;
  for (const c of children(e)) total += exprNodeCount(c);
  return total;
}

function countStmtRetLeaves(s: Stmt): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return 1;
    case 'let':
      return countStmtRetLeaves(s.body);
    case 'match': {
      let total = s.dflt !== null ? countStmtRetLeaves(s.dflt) : 0;
      for (const a of s.arms) total += countStmtRetLeaves(a.body);
      return total;
    }
  }
}

function addCallCountsExpr(e: Expr, counts: Map<string, number>, delta: number): void {
  if (e.k === 'call') counts.set(e.f, (counts.get(e.f) ?? 0) + delta);
  for (const c of children(e)) addCallCountsExpr(c, counts, delta);
}

function addCallCountsStmt(s: Stmt, counts: Map<string, number>, delta: number): void {
  if (s.k === 'ret') addCallCountsExpr(s.e, counts, delta);
  else if (s.k === 'let') {
    addCallCountsExpr(s.e, counts, delta);
    addCallCountsStmt(s.body, counts, delta);
  } else if (s.k === 'match') {
    for (const a of s.arms) addCallCountsStmt(a.body, counts, delta);
    if (s.dflt !== null) addCallCountsStmt(s.dflt, counts, delta);
  }
}

function collectGlobalCallCounts(fns: readonly Fn[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const f of fns) addCallCountsStmt(f.body, counts, 1);
  return counts;
}

function exprHasPlusOneOnVar(e: Expr, v: string): boolean {
  if (
    e.k === 'natbin' &&
    e.op === 'add' &&
    ((e.a.k === 'var' && e.a.n === v && e.b.k === 'nat' && e.b.v >= 1) ||
      (e.b.k === 'var' && e.b.n === v && e.a.k === 'nat' && e.a.v >= 1))
  ) {
    return true;
  }
  return children(e).some((c) => exprHasPlusOneOnVar(c, v));
}

function stmtHasPlusOneOnVar(s: Stmt, v: string): boolean {
  switch (s.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprHasPlusOneOnVar(s.e, v);
    case 'let':
      return exprHasPlusOneOnVar(s.e, v) || (s.n !== v && stmtHasPlusOneOnVar(s.body, v));
    case 'match':
      return (
        s.arms.some((a) => !a.binds.some((b) => b.n === v) && stmtHasPlusOneOnVar(a.body, v)) ||
        (s.dflt !== null && stmtHasPlusOneOnVar(s.dflt, v))
      );
  }
}

interface ExtractedSubCall {
  readonly call: Extract<Expr, { readonly k: 'call' }>;
  readonly callee: Fn;
  readonly leaves: number;
  readonly rebuild: (hole: Expr) => Expr;
}

export function inlineSingleUseTailHelpers(order: readonly Fn[]): Fn[] {
  const globalCounts = collectGlobalCallCounts(order);
  const resolved = new Map<string, Fn>();
  const out: Fn[] = [];

  for (const origFn of order) {
    const uid = { n: nextTempUidForFn(origFn) };
    let didInline = false;

    const matchSingleUseExprCallee = (
      ce: Extract<Expr, { readonly k: 'call' }>,
    ): { readonly callee: Fn; readonly leaves: number } | null => {
      if (origFn.recursive || ce.f === origFn.name) return null;
      const callee = resolved.get(ce.f);
      if (callee === undefined || callee.recursive || callee.params.length !== ce.args.length) return null;
      if ((globalCounts.get(callee.name) ?? 0) !== 1 || isPureBoolPrimitiveFn(callee)) return null;
      const nodes = stmtNodeCount(callee.body);
      const leaves = countStmtRetLeaves(callee.body);
      if (nodes > 24 || leaves < 1 || leaves > 4) return null;
      for (let i = 0; i < callee.params.length; i++) {
        const p = callee.params[i];
        const arg = ce.args[i];
        if (p === undefined || arg === undefined) return null;
        if (countTotalVarUsesStmt(callee.body, p.name) === 0 && !isTotalPureExprWithFns(arg, resolved)) {
          return null;
        }
      }
      return { callee, leaves };
    };

    const findEligibleSubCall = (root: Expr, allowRootCall: boolean): ExtractedSubCall | null => {
      switch (root.k) {
        case 'var':
        case 'nat':
        case 'u32':
        case 'bool':
        case 'nil':
          return null;
        case 'natun':
        case 'u32un':
        case 'u32tonat':
        case 'u32fromnat':
        case 'booltonat': {
          const inner = findEligibleSubCall(root.a, true);
          return inner === null ? null : { ...inner, rebuild: (h) => ({ ...root, a: inner.rebuild(h) }) };
        }
        case 'natbin':
        case 'u32bin':
        case 'u32shift':
        case 'cmp':
        case 'append': {
          const left = findEligibleSubCall(root.a, true);
          if (left !== null) return { ...left, rebuild: (h) => ({ ...root, a: left.rebuild(h) }) };
          if (!isTotalPureExprWithFns(root.a, resolved)) return null;
          const right = findEligibleSubCall(root.b, true);
          return right === null ? null : { ...right, rebuild: (h) => ({ ...root, b: right.rebuild(h) }) };
        }
        case 'cons': {
          const headHit = findEligibleSubCall(root.h, true);
          if (headHit !== null) return { ...headHit, rebuild: (h) => ({ ...root, h: headHit.rebuild(h) }) };
          if (!isTotalPureExprWithFns(root.h, resolved)) return null;
          const tailHit = findEligibleSubCall(root.t, true);
          return tailHit === null ? null : { ...tailHit, rebuild: (h) => ({ ...root, t: tailHit.rebuild(h) }) };
        }
        case 'ctor': {
          for (let i = 0; i < root.args.length; i++) {
            const arg = root.args[i];
            if (arg === undefined) continue;
            const hit = findEligibleSubCall(arg, true);
            if (hit !== null) {
              return {
                ...hit,
                rebuild: (h) => ({
                  ...root,
                  args: root.args.map((item, j) => (j === i ? hit.rebuild(h) : item)),
                }),
              };
            }
            if (!isTotalPureExprWithFns(arg, resolved)) return null;
          }
          return null;
        }
        case 'call': {
          if (!allowRootCall) return null;
          const matched = matchSingleUseExprCallee(root);
          return matched === null
            ? null
            : { call: root, callee: matched.callee, leaves: matched.leaves, rebuild: (h) => h };
        }
      }
    };

    const expandCalleeWithArgs = (
      callee: Fn,
      args: readonly Expr[],
      succPreds: ReadonlyMap<string, string>,
    ): {
      readonly preLets: readonly { readonly n: string; readonly ty: Ty; readonly e: Expr }[];
      readonly body: Stmt;
    } => {
      const preLets: { readonly n: string; readonly ty: Ty; readonly e: Expr }[] = [];
      const subst = new Map<string, Expr>();
      callee.params.forEach((p, idx) => {
        const arg = args[idx];
        if (arg === undefined) return;
        const pathUses = countVarUsesOnAnyPath(callee.body, p.name);
        const totalUses = countTotalVarUsesStmt(callee.body, p.name);
        if (totalUses === 0) return;
        if (isInlineCheapAtom(arg) || (pathUses <= 1 && totalUses <= 1)) {
          subst.set(p.name, arg);
        } else {
          const tmp = `__it_${uid.n++}`;
          preLets.push({ n: tmp, ty: p.ty, e: arg });
          subst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
        }
      });
      let expanded = substAndAlphaStmt(callee.body, subst, uid);
      for (const [pred, orig] of succPreds) {
        expanded = cancelPredPlusOneInStmt(expanded, pred, orig);
      }
      return { preLets, body: expanded };
    };

    const inlineTail = (
      s: Stmt,
      depth: number,
      succPreds: ReadonlyMap<string, string>,
      knownVars: ReadonlySet<string>,
    ): Stmt => {
      if (depth > 6) return s;
      switch (s.k) {
        case 'unreachable':
          return s;
        case 'let': {
          const subHit = findEligibleSubCall(s.e, true);
          if (subHit !== null) {
            const outerExprNodes = exprNodeCount(s.e) - exprNodeCount(subHit.call);
            const bodyNodes = stmtNodeCount(s.body);
            const withinBudget = subHit.leaves === 1 ? bodyNodes <= 32 : outerExprNodes <= 8 && bodyNodes <= 10;
            if (withinBudget) {
              didInline = true;
              globalCounts.set(subHit.callee.name, 0);
              const { preLets, body: expanded } = expandCalleeWithArgs(subHit.callee, subHit.call.args, succPreds);
              const dummyHole: Expr = { k: 'var', n: '__hole__', ty: subHit.callee.ret };
              const outerTemplate = subHit.rebuild(dummyHole);
              let leafIdx = 0;
              const spliceLet = (st: Stmt): Stmt => {
                if (st.k === 'unreachable') return st;
                if (st.k === 'let') return { ...st, body: spliceLet(st.body) };
                if (st.k === 'match') {
                  return {
                    ...st,
                    arms: st.arms.map((a) => ({ ...a, body: spliceLet(a.body) })),
                    dflt: st.dflt !== null ? spliceLet(st.dflt) : null,
                  };
                }
                const idx = leafIdx++;
                if (idx === 0) {
                  return { k: 'let', n: s.n, ty: s.ty, e: subHit.rebuild(st.e), body: s.body };
                }
                addCallCountsExpr(outerTemplate, globalCounts, 1);
                addCallCountsStmt(s.body, globalCounts, 1);
                const freshN = `${s.n}_m${uid.n++}`;
                const clonedBody = substAndAlphaStmt(s.body, new Map([[s.n, { k: 'var', n: freshN, ty: s.ty }]]), uid);
                return { k: 'let', n: freshN, ty: s.ty, e: subHit.rebuild(st.e), body: clonedBody };
              };
              const wrapped = preLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                spliceLet(expanded),
              );
              return inlineTail(wrapped, depth + 1, succPreds, knownVars);
            }
          }

          const nextPreds = new Map(succPreds);
          nextPreds.delete(s.n);
          const nextKnown = new Set(knownVars);
          if (s.e.k === 'ctor' || s.e.k === 'cons' || s.e.k === 'nil' || s.e.k === 'bool' || s.e.k === 'nat') {
            nextKnown.add(s.n);
          } else {
            nextKnown.delete(s.n);
          }
          return { ...s, body: inlineTail(s.body, depth, nextPreds, nextKnown) };
        }
        case 'match': {
          const arms = s.arms.map((a) => {
            const bound = new Set(a.binds.map((b) => b.n));
            const nextPreds = new Map<string, string>();
            for (const [pred, orig] of succPreds) {
              if (!bound.has(pred) && !bound.has(orig)) nextPreds.set(pred, orig);
            }
            if (s.ty.k === 'nat' && a.ctor === 'Succ') {
              const pb = a.binds[0];
              if (pb !== undefined && pb.n !== s.scrut) nextPreds.set(pb.n, s.scrut);
            }
            const nextKnown = new Set<string>();
            for (const kv of knownVars) if (!bound.has(kv)) nextKnown.add(kv);
            if (!bound.has(s.scrut) && s.ty.k !== 'nat') nextKnown.add(s.scrut);
            return { ...a, body: inlineTail(a.body, depth, nextPreds, nextKnown) };
          });
          const dflt = s.dflt !== null ? inlineTail(s.dflt, depth, succPreds, knownVars) : null;
          return { ...s, arms, dflt };
        }
        case 'ret': {
          const ce = s.e;
          if (ce.k === 'call' && ce.f !== origFn.name) {
            const hasSelfRecArg = origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name));
            const callee = resolved.get(ce.f);
            if (
              !hasSelfRecArg &&
              callee !== undefined &&
              !callee.recursive &&
              callee.params.length === ce.args.length
            ) {
              const nodes = stmtNodeCount(callee.body);
              const totalCalls = globalCounts.get(callee.name) ?? 0;
              const blockedByBool =
                isPureBoolPrimitiveFn(callee) || (totalCalls > 1 && isPureBoolDecisionStmt(callee, callee.body));
              const withinSize = nodes <= 32 && !(totalCalls > 1 && nodes > 12);
              if (!blockedByBool && withinSize) {
                const enablesSpecialization = ce.args.some((arg, idx) => {
                  const p = callee.params[idx];
                  if (p === undefined) return false;
                  if (
                    arg.k === 'nat' ||
                    arg.k === 'u32' ||
                    arg.k === 'bool' ||
                    arg.k === 'nil' ||
                    arg.k === 'ctor' ||
                    arg.k === 'cons'
                  ) {
                    return countTotalVarUsesStmt(callee.body, p.name) > 0;
                  }
                  if (arg.k === 'var' && succPreds.has(arg.n) && stmtHasPlusOneOnVar(callee.body, p.name)) {
                    return true;
                  }
                  if (
                    arg.k === 'var' &&
                    knownVars.has(arg.n) &&
                    callee.body.k === 'match' &&
                    callee.body.scrut === p.name
                  ) {
                    return true;
                  }
                  return false;
                });
                const singleUseNonRecCont =
                  !origFn.recursive &&
                  totalCalls === 1 &&
                  (nodes <= 16 || (nodes <= 28 && ce.args.some((a) => !isInlineCheapAtom(a))));
                let allUnusedArgsPure = true;
                for (let i = 0; i < callee.params.length; i++) {
                  const p = callee.params[i];
                  const arg = ce.args[i];
                  if (p === undefined || arg === undefined) {
                    allUnusedArgsPure = false;
                    break;
                  }
                  if (countTotalVarUsesStmt(callee.body, p.name) === 0 && !isTotalPureExpr(arg)) {
                    allUnusedArgsPure = false;
                    break;
                  }
                }
                if ((enablesSpecialization || singleUseNonRecCont) && allUnusedArgsPure) {
                  didInline = true;
                  globalCounts.set(callee.name, Math.max(0, totalCalls - 1));
                  const { preLets, body: expanded } = expandCalleeWithArgs(callee, ce.args, succPreds);
                  const nextExpanded = inlineTail(expanded, depth + 1, succPreds, knownVars);
                  return preLets.reduceRight<Stmt>(
                    (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                    nextExpanded,
                  );
                }
              }
            }
          }

          const subHit = findEligibleSubCall(ce, false);
          if (subHit !== null) {
            const outerExprNodes = exprNodeCount(ce) - exprNodeCount(subHit.call);
            if (subHit.leaves === 1 || outerExprNodes <= 12) {
              didInline = true;
              globalCounts.set(subHit.callee.name, 0);
              const { preLets, body: expanded } = expandCalleeWithArgs(subHit.callee, subHit.call.args, succPreds);
              const dummyHole: Expr = { k: 'var', n: '__hole__', ty: subHit.callee.ret };
              const outerTemplate = subHit.rebuild(dummyHole);
              let leafIdx = 0;
              const spliceRet = (st: Stmt): Stmt => {
                if (st.k === 'unreachable') return st;
                if (st.k === 'let') return { ...st, body: spliceRet(st.body) };
                if (st.k === 'match') {
                  return {
                    ...st,
                    arms: st.arms.map((a) => ({ ...a, body: spliceRet(a.body) })),
                    dflt: st.dflt !== null ? spliceRet(st.dflt) : null,
                  };
                }
                if (leafIdx++ > 0) addCallCountsExpr(outerTemplate, globalCounts, 1);
                return { k: 'ret', e: subHit.rebuild(st.e) };
              };
              const wrapped = preLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                spliceRet(expanded),
              );
              return inlineTail(wrapped, depth + 1, succPreds, knownVars);
            }
          }
          return s;
        }
      }
    };

    const nextBody = inlineTail(origFn.body, 0, new Map(), new Set());
    const nextFn = !didInline ? origFn : simplifyCanonicalFn({ ...origFn, body: nextBody }, resolved);
    resolved.set(nextFn.name, nextFn);
    out.push(nextFn);
  }

  return out;
}
