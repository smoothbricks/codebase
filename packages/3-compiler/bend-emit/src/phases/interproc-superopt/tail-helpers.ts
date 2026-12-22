// Single-use continuation and pure tail-helper inlining.
import { cancelPredPlusOneInStmt, simplifyCanonicalFn } from '../canonical-superopt.js';
import {
  children,
  countRawVarUsesExpr,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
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

function collectGlobalCallCounts(fns: readonly Fn[]): Map<string, number> {
  const counts = new Map<string, number>();
  const walkE = (e: Expr): void => {
    if (e.k === 'call') counts.set(e.f, (counts.get(e.f) ?? 0) + 1);
    for (const c of children(e)) walkE(c);
  };
  const walkS = (s: Stmt): void => {
    if (s.k === 'ret') walkE(s.e);
    else if (s.k === 'let') {
      walkE(s.e);
      walkS(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) walkS(a.body);
      if (s.dflt !== null) walkS(s.dflt);
    }
  };
  for (const f of fns) walkS(f.body);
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

export function inlineSingleUseTailHelpers(order: readonly Fn[]): Fn[] {
  const globalCounts = collectGlobalCallCounts(order);
  const resolved = new Map<string, Fn>();
  const out: Fn[] = [];

  for (const origFn of order) {
    const uid = { n: nextTempUidForFn(origFn) };
    let didInline = false;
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
          if (ce.k !== 'call' || ce.f === origFn.name) return s;
          if (origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name))) return s;
          const callee = resolved.get(ce.f);
          if (callee === undefined || callee.recursive || callee.params.length !== ce.args.length) {
            return s;
          }
          const nodes = stmtNodeCount(callee.body);
          const totalCalls = globalCounts.get(callee.name) ?? 0;
          if (isPureBoolPrimitiveFn(callee)) return s;
          if (totalCalls > 1 && isPureBoolDecisionStmt(callee, callee.body)) return s;
          if (nodes > 32 || (totalCalls > 1 && nodes > 12)) return s;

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
            if (arg.k === 'var' && knownVars.has(arg.n) && callee.body.k === 'match' && callee.body.scrut === p.name) {
              return true;
            }
            return false;
          });
          const singleUseNonRecCont =
            !origFn.recursive &&
            totalCalls === 1 &&
            (nodes <= 16 || (nodes <= 28 && ce.args.some((a) => !isInlineCheapAtom(a))));
          if (!enablesSpecialization && !singleUseNonRecCont) return s;

          for (let i = 0; i < callee.params.length; i++) {
            const p = callee.params[i];
            const arg = ce.args[i];
            if (p === undefined || arg === undefined) return s;
            if (countTotalVarUsesStmt(callee.body, p.name) === 0 && !isTotalPureExpr(arg)) return s;
          }

          const preLets: { readonly n: string; readonly ty: Ty; readonly e: Expr }[] = [];
          const subst = new Map<string, Expr>();
          callee.params.forEach((p, idx) => {
            const arg = ce.args[idx];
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

          didInline = true;
          let expanded = substAndAlphaStmt(callee.body, subst, uid);
          for (const [pred, orig] of succPreds) {
            expanded = cancelPredPlusOneInStmt(expanded, pred, orig);
          }
          expanded = inlineTail(expanded, depth + 1, succPreds, knownVars);
          return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), expanded);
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
