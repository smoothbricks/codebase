// Common pure sub-call and heap-allocating cons sharing (CSE) across canonical statement trees.
import { children, type Expr, exprCalls, exprReadsVar, type Fn, type Stmt, type Ty, withChildren } from '../ir.js';

function firstFreeVarInExpr(e: Expr): string | null {
  if (e.k === 'var') return e.n;
  for (const ch of children(e)) {
    const hit = firstFreeVarInExpr(ch);
    if (hit !== null) return hit;
  }
  return null;
}

function isShareCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function getShareableExprTy(
  x: Expr,
  allowSelfCalls: boolean,
  selfFnName: string,
  fns: ReadonlyMap<string, Fn>,
  forLetAvail = false,
): Ty | null {
  if (x.k === 'call') {
    if (!allowSelfCalls && exprCalls(x, selfFnName)) return null;
    return fns.get(x.f)?.ret ?? null;
  }
  if (exprCalls(x, selfFnName) || firstFreeVarInExpr(x) === null) return null;
  switch (x.k) {
    case 'cons':
    case 'append':
      return { k: 'list', el: x.el };
    case 'natun':
      return x.op !== 'double' || forLetAvail || !isShareCheapAtom(x.a) ? { k: 'nat' } : null;
    case 'natbin':
      if (
        forLetAvail ||
        x.op === 'div' ||
        x.op === 'mod' ||
        x.op === 'mul' ||
        x.op === 'pow' ||
        x.op === 'geom' ||
        !isShareCheapAtom(x.a) ||
        !isShareCheapAtom(x.b)
      ) {
        return { k: 'nat' };
      }
      return null;
    case 'u32bin':
      if (
        forLetAvail ||
        x.op === 'div' ||
        x.op === 'mod' ||
        x.op === 'mul' ||
        !isShareCheapAtom(x.a) ||
        !isShareCheapAtom(x.b)
      ) {
        return { k: 'u32' };
      }
      return null;
    case 'u32tonat':
      return x.op !== 'to_nat' ? { k: 'nat' } : null;
    case 'cmp':
      return forLetAvail || !isShareCheapAtom(x.a) || !isShareCheapAtom(x.b) ? { k: 'bool' } : null;
    default:
      return null;
  }
}

function isAvailCandidateExpr(e: Expr): boolean {
  return (
    e.k === 'call' ||
    e.k === 'cons' ||
    e.k === 'append' ||
    e.k === 'natun' ||
    e.k === 'natbin' ||
    e.k === 'u32bin' ||
    e.k === 'u32tonat' ||
    e.k === 'cmp'
  );
}

export function shareCalls(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  let bound = 0;
  const noteName = (name: string): void => {
    const m = /^c(\d+)__$/.exec(name);
    if (m?.[1] !== undefined) {
      const idx = Number(m[1]) + 1;
      if (idx > bound) bound = idx;
    }
  };
  for (const p of f.params) noteName(p.name);
  const scanNames = (s: Stmt): void => {
    if (s.k === 'let') {
      noteName(s.n);
      scanNames(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) {
        for (const b of a.binds) noteName(b.n);
        scanNames(a.body);
      }
      if (s.dflt !== null) scanNames(s.dflt);
    }
  };
  scanNames(f.body);

  const shareInExpr = (e: Expr, allowSelfCalls: boolean, buildTail: (sharedExpr: Expr) => Stmt): Stmt => {
    const seen = new Map<string, number>();
    const count = (x: Expr): void => {
      if (getShareableExprTy(x, allowSelfCalls, f.name, fns) !== null) {
        const key = JSON.stringify(x);
        seen.set(key, (seen.get(key) ?? 0) + 1);
      }
      children(x).forEach(count);
    };
    count(e);
    const nonSelfLets: { n: string; ty: Ty; e: Expr }[] = [];
    const selfLets: { n: string; ty: Ty; e: Expr }[] = [];
    const names = new Map<string, Expr>();
    const share = (x: Expr): Expr => {
      const y = withChildren(x, share);
      const ty = getShareableExprTy(x, allowSelfCalls, f.name, fns);
      if (ty === null) return y;
      const key = JSON.stringify(x);
      if ((seen.get(key) ?? 0) < 2) return y;
      const named = names.get(key);
      if (named !== undefined) return named;
      const v: Expr = { k: 'var', n: `c${bound++}__`, ty };
      if (f.recursive && x.k === 'call' && x.f === f.name) selfLets.push({ n: v.n, ty, e: y });
      else nonSelfLets.push({ n: v.n, ty, e: y });
      names.set(key, v);
      return v;
    };
    const body = share(e);
    const lets = [...nonSelfLets, ...selfLets];
    return lets.reduceRight<Stmt>((s, l) => ({ k: 'let', ...l, body: s }), buildTail(body));
  };
  interface AvailExprEntry {
    readonly expr: Expr;
    readonly varExpr: Expr & { readonly k: 'var' };
  }
  const replaceAvailInExpr = (e: Expr, avail: ReadonlyMap<string, AvailExprEntry>): Expr => {
    if (avail.size === 0) return e;
    const step = withChildren(e, (ch) => replaceAvailInExpr(ch, avail));
    if (isAvailCandidateExpr(step)) {
      const hit = avail.get(JSON.stringify(step));
      if (hit !== undefined) return hit.varExpr;
    }
    return step;
  };
  const filterAvailForShadow = (
    avail: ReadonlyMap<string, AvailExprEntry>,
    shadowed: ReadonlySet<string>,
  ): Map<string, AvailExprEntry> => {
    const next = new Map<string, AvailExprEntry>();
    for (const [k, entry] of avail) {
      if (shadowed.has(entry.varExpr.n)) continue;
      let readsShadowed = false;
      for (const sh of shadowed) {
        if (exprReadsVar(entry.expr, sh)) {
          readsShadowed = true;
          break;
        }
      }
      if (!readsShadowed) next.set(k, entry);
    }
    return next;
  };
  const isStrictCallArg = (calleeName: string, argIdx: number): boolean => {
    const callee = fns.get(calleeName);
    if (callee === undefined) return true;
    const cBody = callee.body;
    if (!callee.recursive && cBody.k === 'match' && cBody.ty.k === 'bool') {
      const scrutIdx = callee.params.findIndex((param) => param.name === cBody.scrut);
      return argIdx === scrutIdx;
    }
    return true;
  };
  const collectUncondSubExprs = (e: Expr, allowSelfCalls: boolean, out: Expr[]): void => {
    if (e.k === 'call') {
      e.args.forEach((arg, idx) => {
        if (isStrictCallArg(e.f, idx)) collectUncondSubExprs(arg, allowSelfCalls, out);
      });
      if (getShareableExprTy(e, allowSelfCalls, f.name, fns) !== null) out.push(e);
      return;
    }
    for (const ch of children(e)) collectUncondSubExprs(ch, allowSelfCalls, out);
    if (getShareableExprTy(e, allowSelfCalls, f.name, fns) !== null) out.push(e);
  };
  const stmtHasExprKey = (st: Stmt, targetKey: string, shadowed: ReadonlySet<string>, entryExpr: Expr): boolean => {
    for (const sh of shadowed) {
      if (exprReadsVar(entryExpr, sh)) return false;
    }
    const exprHas = (e: Expr): boolean => {
      if (isAvailCandidateExpr(e) && JSON.stringify(e) === targetKey) return true;
      return children(e).some(exprHas);
    };
    switch (st.k) {
      case 'unreachable':
        return false;
      case 'ret':
        return exprHas(st.e);
      case 'let': {
        if (exprHas(st.e)) return true;
        if (exprReadsVar(entryExpr, st.n)) return false;
        return stmtHasExprKey(st.body, targetKey, shadowed, entryExpr);
      }
      case 'match': {
        for (const a of st.arms) {
          const armShadow = new Set(a.binds.map((b) => b.n));
          if (stmtHasExprKey(a.body, targetKey, armShadow, entryExpr)) return true;
        }
        return st.dflt !== null && stmtHasExprKey(st.dflt, targetKey, new Set(), entryExpr);
      }
    }
  };
  const stmt = (s: Stmt, avail: ReadonlyMap<string, AvailExprEntry>): Stmt => {
    switch (s.k) {
      case 'ret':
        return shareInExpr(replaceAvailInExpr(s.e, avail), true, (body) => ({ k: 'ret', e: body }));
      case 'let': {
        const preE = replaceAvailInExpr(s.e, avail);
        const allowSelf = !f.recursive;
        return shareInExpr(preE, allowSelf, (initE) => {
          const subExprs: Expr[] = [];
          collectUncondSubExprs(initE, allowSelf, subExprs);
          const hoisted: { n: string; ty: Ty; e: Expr; key: string }[] = [];
          const seenKeys = new Set<string>();
          for (const sc of subExprs) {
            if (sc === initE) continue;
            const key = JSON.stringify(sc);
            if (seenKeys.has(key) || avail.has(key)) continue;
            seenKeys.add(key);
            const ty = getShareableExprTy(sc, allowSelf, f.name, fns);
            if (ty === null || !stmtHasExprKey(s.body, key, new Set([s.n]), sc)) continue;
            hoisted.push({ n: `c${bound++}__`, ty, e: sc, key });
          }
          let curAvail = new Map(avail);
          let curInit = initE;
          const resolvedHoists: { n: string; ty: Ty; e: Expr }[] = [];
          for (const h of hoisted) {
            const hExpr = replaceAvailInExpr(h.e, curAvail);
            const varExpr: Expr & { readonly k: 'var' } = { k: 'var', n: h.n, ty: h.ty };
            curAvail.set(h.key, { expr: hExpr, varExpr });
            resolvedHoists.push({ n: h.n, ty: h.ty, e: hExpr });
          }
          curInit = replaceAvailInExpr(curInit, curAvail);
          curAvail = filterAvailForShadow(curAvail, new Set([s.n]));
          if (getShareableExprTy(curInit, allowSelf, f.name, fns, true) !== null) {
            curAvail.set(JSON.stringify(curInit), {
              expr: curInit,
              varExpr: { k: 'var', n: s.n, ty: s.ty },
            });
          }
          const nextBody = stmt(s.body, curAvail);
          const innerLet: Stmt = { ...s, e: curInit, body: nextBody };
          return resolvedHoists.reduceRight<Stmt>(
            (acc, h) => ({ k: 'let', n: h.n, ty: h.ty, e: h.e, body: acc }),
            innerLet,
          );
        });
      }
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({
            ...a,
            body: stmt(a.body, filterAvailForShadow(avail, new Set(a.binds.map((b) => b.n)))),
          })),
          dflt: s.dflt === null ? null : stmt(s.dflt, avail),
        };
    }
  };
  return { ...f, body: stmt(f.body, new Map()) };
}
