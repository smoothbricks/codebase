import { children, MAX_SAFE_NAT } from './ast-queries.js';
import { compilerState, type Expr, type Fn, type Law, type Rel, type Stmt, type Ty, tyName } from './types-state.js';

export function substExpr(e: Expr, subst: ReadonlyMap<string, Expr>): Expr {
  switch (e.k) {
    case 'var':
      return subst.get(e.n) ?? e;
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
    case 'natbin':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'natun':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32bin':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'u32un':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32shift':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'u32tonat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32fromnat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'booltonat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'cmp':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'append':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'cons':
      return { ...e, h: substExpr(e.h, subst), t: substExpr(e.t, subst) };
    case 'ctor':
      return { ...e, args: e.args.map((a) => substExpr(a, subst)) };
    case 'call':
      return { ...e, args: e.args.map((a) => substExpr(a, subst)) };
  }
}

export function isTotalPureExpr(e: Expr): boolean {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
    case 'cmp':
    case 'ctor':
    case 'cons':
    case 'append':
      return children(e).every(isTotalPureExpr);
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor' ||
          e.op === 'shr') &&
        isTotalPureExpr(e.a) &&
        isTotalPureExpr(e.b)
      );
    case 'natun':
      return (
        (e.op === 'prefix_xor' ||
          e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2') &&
        isTotalPureExpr(e.a)
      );
    default:
      return false;
  }
}

function stmtIsTotalPureWithFns(st: Stmt, fns: ReadonlyMap<string, Fn>, seen: ReadonlySet<string>): boolean {
  switch (st.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return isTotalPureExprWithFns(st.e, fns, seen);
    case 'let':
      return isTotalPureExprWithFns(st.e, fns, seen) && stmtIsTotalPureWithFns(st.body, fns, seen);
    case 'match':
      return (
        st.arms.every((a) => stmtIsTotalPureWithFns(a.body, fns, seen)) &&
        (st.dflt === null || stmtIsTotalPureWithFns(st.dflt, fns, seen))
      );
  }
}

export function isTotalPureExprWithFns(
  e: Expr,
  fns: ReadonlyMap<string, Fn> | undefined,
  seen: ReadonlySet<string> = new Set(),
): boolean {
  if (isTotalPureExpr(e)) return true;
  if (fns === undefined) return false;
  switch (e.k) {
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
    case 'cmp':
    case 'ctor':
    case 'cons':
    case 'append':
      return children(e).every((c) => isTotalPureExprWithFns(c, fns, seen));
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor' ||
          e.op === 'shr') &&
        isTotalPureExprWithFns(e.a, fns, seen) &&
        isTotalPureExprWithFns(e.b, fns, seen)
      );
    case 'natun':
      return (
        (e.op === 'prefix_xor' ||
          e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2') &&
        isTotalPureExprWithFns(e.a, fns, seen)
      );
    case 'call': {
      if (seen.size >= 8 || !e.args.every((a) => isTotalPureExprWithFns(a, fns, seen))) return false;
      if (seen.has(e.f)) return true;
      const callee = fns.get(e.f);
      if (callee === undefined) return false;
      if (callee.recursive) {
        const hasStructuralParam = callee.params.some((p) => p.ty.k === 'list' || p.ty.k === 'nat' || p.ty.k === 'adt');
        if (!hasStructuralParam || callee.body.k !== 'match') return false;
      }
      const nextSeen = new Set(seen);
      nextSeen.add(e.f);
      return stmtIsTotalPureWithFns(callee.body, fns, nextSeen);
    }
    default:
      return false;
  }
}

export function exprStructEq(a: Expr, b: Expr): boolean {
  if (a.k !== b.k) return false;
  switch (a.k) {
    case 'var':
      return b.k === 'var' && a.n === b.n;
    case 'nat':
      return b.k === 'nat' && a.v === b.v;
    case 'u32':
      return b.k === 'u32' && a.v >>> 0 === b.v >>> 0;
    case 'bool':
      return b.k === 'bool' && a.v === b.v;
    case 'nil':
      return true;
    case 'natbin':
      return b.k === 'natbin' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'natun':
      return b.k === 'natun' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32bin':
      return b.k === 'u32bin' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'u32un':
      return b.k === 'u32un' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32shift':
      return b.k === 'u32shift' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'u32tonat':
      return b.k === 'u32tonat' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32fromnat':
    case 'booltonat':
      return (b.k === 'u32fromnat' || b.k === 'booltonat') && exprStructEq(a.a, b.a);
    case 'cmp':
      return b.k === 'cmp' && a.op === b.op && a.ty === b.ty && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    default:
      return false;
  }
}

export function natPowerOfTwoLog(v: number): number | null {
  if (!Number.isSafeInteger(v) || v < 1 || v > MAX_SAFE_NAT) return null;
  const k = Math.round(Math.log2(v));
  return k >= 0 && k < 48 && 2 ** k === v ? k : null;
}

export function countVarReadsInStmt(s: Stmt | undefined, target: string): number {
  if (s === undefined) return 0;
  switch (s.k) {
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countVarReadsInStmt(s.body, target));
    case 'unreachable':
      return 0;
    case 'match': {
      let total = s.scrut === target ? 1 : 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === target)) total += countVarReadsInStmt(a.body, target);
      }
      if (s.dflt !== null) total += countVarReadsInStmt(s.dflt, target);
      return total;
    }
  }
}

export function stmtNodeCount(s: Stmt | undefined): number {
  if (s === undefined) return 0;
  switch (s.k) {
    case 'ret':
    case 'unreachable':
      return 1;
    case 'let':
      return 1 + stmtNodeCount(s.body);
    case 'match':
      return 1 + s.arms.reduce((acc, a) => acc + stmtNodeCount(a.body), 0) + stmtNodeCount(s.dflt ?? undefined);
  }
}

export function substAndAlphaStmt(s: Stmt, subst: ReadonlyMap<string, Expr>, uid: { n: number }): Stmt {
  switch (s.k) {
    case 'ret':
      return { k: 'ret', e: substExpr(s.e, subst) };
    case 'unreachable':
      return s;
    case 'let': {
      const e = substExpr(s.e, subst);
      const fresh = `${s.n}_m${uid.n++}`;
      const next = new Map(subst);
      next.set(s.n, { k: 'var', n: fresh, ty: s.ty });
      return { k: 'let', n: fresh, ty: s.ty, e, body: substAndAlphaStmt(s.body, next, uid) };
    }
    case 'match': {
      const scrutSub = subst.get(s.scrut);
      let scrutName = s.scrut;
      let wrapLet: { n: string; ty: Ty; e: Expr } | null = null;
      if (scrutSub !== undefined) {
        if (scrutSub.k === 'var') scrutName = scrutSub.n;
        else {
          scrutName = `__ms_${uid.n++}`;
          wrapLet = { n: scrutName, ty: s.ty, e: scrutSub };
        }
      }
      const arms = s.arms.map((a) => {
        const next = new Map(subst);
        const binds = a.binds.map((b) => {
          const fresh = `${b.n}_m${uid.n++}`;
          next.set(b.n, { k: 'var', n: fresh, ty: b.ty });
          return { n: fresh, ty: b.ty };
        });
        return { ...a, binds, body: substAndAlphaStmt(a.body, next, uid) };
      });
      const dflt = s.dflt !== null ? substAndAlphaStmt(s.dflt, subst, uid) : null;
      const mStmt: Stmt = { k: 'match', scrut: scrutName, ty: s.ty, arms, dflt };
      return wrapLet !== null ? { k: 'let', n: wrapLet.n, ty: wrapLet.ty, e: wrapLet.e, body: mStmt } : mStmt;
    }
  }
}

export function powerOfTwoShiftU32(v0: number): number | null {
  const v = v0 >>> 0;
  if (v === 0) return null;
  const shift = 31 - Math.clz32(v);
  return (1 << shift) >>> 0 === v ? shift : null;
}

export function countRawVarUsesExpr(root: Expr, target: string): number {
  let total = 0;
  const stack: Expr[] = [root];
  while (stack.length > 0) {
    const cur = stack.pop();
    if (cur === undefined) continue;
    if (cur.k === 'var') {
      if (cur.n === target) total += 1;
      continue;
    }
    for (const ch of children(cur)) stack.push(ch);
  }
  return total;
}

export function tsRel(op: Rel): string {
  if (op === '==') return '===';
  if (op === '!=') return '!==';
  return op;
}

export function calls(s: Stmt): string[] {
  const ex = (e: Expr): string[] => [...(e.k === 'call' ? [e.f] : []), ...children(e).flatMap(ex)];
  switch (s.k) {
    case 'ret':
      return ex(s.e);
    case 'let':
      return [...ex(s.e), ...calls(s.body)];
    case 'unreachable':
      return [];
    case 'match':
      return [...s.arms.flatMap((a) => calls(a.body)), ...(s.dflt ? calls(s.dflt) : [])];
  }
}

export function exprDirectCalls(e: Expr): string[] {
  return [...(e.k === 'call' ? [e.f] : []), ...children(e).flatMap(exprDirectCalls)];
}

export function lawReachedFns(law: Law, fns: ReadonlyMap<string, Fn>): string[] {
  const reached = new Set<string>();
  const todo = [
    ...law.hyps.flatMap((h) => [...exprDirectCalls(h.a), ...exprDirectCalls(h.b)]),
    ...exprDirectCalls(law.a),
    ...exprDirectCalls(law.b),
  ];
  while (todo.length > 0) {
    const k = todo.pop();
    if (k === undefined || reached.has(k)) continue;
    const f = fns.get(k);
    if (f === undefined) continue;
    reached.add(k);
    for (const c of calls(f.body)) if (!reached.has(c)) todo.push(c);
  }
  return [...reached].sort();
}

export function rtId(base: string): string {
  if (!compilerState.userFnIds.has(base)) return base;
  let cand = `__bend_${base}`;
  while (compilerState.userFnIds.has(cand)) cand = `_${cand}`;
  return cand;
}

export function tyHasRecAdt(t: Ty): boolean {
  switch (t.k) {
    case 'nat':
    case 'u32':
    case 'bool':
      return false;
    case 'list':
      return tyHasRecAdt(t.el);
    case 'adt':
      return compilerState.recursiveAdts.has(tyName(t)) || t.args.some(tyHasRecAdt);
  }
}
