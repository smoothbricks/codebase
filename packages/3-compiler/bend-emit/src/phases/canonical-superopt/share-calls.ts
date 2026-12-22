// Common pure sub-call sharing (CSE) across canonical statement trees.
import { children, type Expr, exprCalls, exprReadsVar, type Fn, type Stmt, type Ty, withChildren } from '../ir.js';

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
      if (x.k === 'call' && (allowSelfCalls || !exprCalls(x, f.name))) {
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
      if (x.k !== 'call' || (!allowSelfCalls && exprCalls(x, f.name))) return y;
      const key = JSON.stringify(x);
      if ((seen.get(key) ?? 0) < 2) return y;
      const named = names.get(key);
      if (named !== undefined) return named;
      const ty = fns.get(x.f)?.ret;
      if (ty === undefined) throw new Error(`no def ${x.f}`);
      const v: Expr = { k: 'var', n: `c${bound++}__`, ty };
      if (f.recursive && x.f === f.name) selfLets.push({ n: v.n, ty, e: y });
      else nonSelfLets.push({ n: v.n, ty, e: y });
      names.set(key, v);
      return v;
    };
    const body = share(e);
    const lets = [...nonSelfLets, ...selfLets];
    return lets.reduceRight<Stmt>((s, l) => ({ k: 'let', ...l, body: s }), buildTail(body));
  };
  interface AvailCallEntry {
    readonly expr: Expr;
    readonly varExpr: Expr & { readonly k: 'var' };
  }
  const replaceAvailInExpr = (e: Expr, avail: ReadonlyMap<string, AvailCallEntry>): Expr => {
    if (avail.size === 0) return e;
    const step = withChildren(e, (ch) => replaceAvailInExpr(ch, avail));
    if (step.k === 'call') {
      const hit = avail.get(JSON.stringify(step));
      if (hit !== undefined) return hit.varExpr;
    }
    return step;
  };
  const filterAvailForShadow = (
    avail: ReadonlyMap<string, AvailCallEntry>,
    shadowed: ReadonlySet<string>,
  ): Map<string, AvailCallEntry> => {
    const next = new Map<string, AvailCallEntry>();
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
  const collectUncondSubCalls = (e: Expr, allowSelfCalls: boolean, out: (Expr & { readonly k: 'call' })[]): void => {
    if (e.k === 'call') {
      e.args.forEach((arg, idx) => {
        if (isStrictCallArg(e.f, idx)) collectUncondSubCalls(arg, allowSelfCalls, out);
      });
      if (allowSelfCalls || !exprCalls(e, f.name)) out.push(e);
      return;
    }
    for (const ch of children(e)) collectUncondSubCalls(ch, allowSelfCalls, out);
  };
  const stmtHasCallKey = (st: Stmt, targetKey: string, shadowed: ReadonlySet<string>, entryExpr: Expr): boolean => {
    for (const sh of shadowed) {
      if (exprReadsVar(entryExpr, sh)) return false;
    }
    const exprHas = (e: Expr): boolean => {
      if (e.k === 'call' && JSON.stringify(e) === targetKey) return true;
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
        return stmtHasCallKey(st.body, targetKey, shadowed, entryExpr);
      }
      case 'match': {
        for (const a of st.arms) {
          const armShadow = new Set(a.binds.map((b) => b.n));
          if (stmtHasCallKey(a.body, targetKey, armShadow, entryExpr)) return true;
        }
        return st.dflt !== null && stmtHasCallKey(st.dflt, targetKey, new Set(), entryExpr);
      }
    }
  };
  const stmt = (s: Stmt, avail: ReadonlyMap<string, AvailCallEntry>): Stmt => {
    switch (s.k) {
      case 'ret':
        return shareInExpr(replaceAvailInExpr(s.e, avail), true, (body) => ({ k: 'ret', e: body }));
      case 'let': {
        const preE = replaceAvailInExpr(s.e, avail);
        const allowSelf = !f.recursive;
        return shareInExpr(preE, allowSelf, (initE) => {
          const subCalls: (Expr & { readonly k: 'call' })[] = [];
          collectUncondSubCalls(initE, allowSelf, subCalls);
          const hoisted: { n: string; ty: Ty; e: Expr; key: string }[] = [];
          const seenKeys = new Set<string>();
          for (const sc of subCalls) {
            if (sc === initE) continue;
            const key = JSON.stringify(sc);
            if (seenKeys.has(key) || avail.has(key)) continue;
            seenKeys.add(key);
            if (!stmtHasCallKey(s.body, key, new Set([s.n]), sc)) continue;
            const ty = fns.get(sc.f)?.ret;
            if (ty === undefined) continue;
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
          if (curInit.k === 'call' && (allowSelf || !exprCalls(curInit, f.name))) {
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
