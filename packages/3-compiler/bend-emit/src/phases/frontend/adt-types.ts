// ADT constructor layout resolution, recursive-ADT cycle detection, and program type collection.
import * as Bend from '../../../vendor/bend2/bend.js';
import {
  type AdtTy,
  children,
  compilerState,
  type CtorField,
  type CtorInfo,
  type Expr,
  type H,
  NAT,
  type Program,
  refuse,
  sameTy,
  showRawTy,
  type Stmt,
  type Ty,
  tyHasRecAdt,
  tyName,
} from '../ir.js';
import { mkVar, tyOf, tyToTerm } from './types-sig.js';

// ---- the book ---------------------------------------------------------------

export function ctorInfoFor(k: string, adtTy: AdtTy): CtorInfo {
  const c = compilerState.book.ctrs[k];
  if (c === undefined) refuse(`unknown constructor ${k}`);
  const adtDef = compilerState.book.tlds[adtTy.name];
  if (adtDef === undefined || adtDef.$ !== 'ADT') refuse(`${adtTy.name} is not a datatype`);
  const fields: CtorField[] = [];
  let t = Bend.term_force(c.T);
  for (let i = 0; i < adtDef.n; i++) {
    if (t.$ !== 'All') refuse(`constructor ${k} arity mismatch`);
    let arg: H;
    if (i < adtDef.g) {
      arg = Bend.Qua(Bend.Many());
    } else if (adtTy.name === 'Sigma' && i === 3) {
      const b = adtTy.args[1];
      if (b === undefined) refuse('Sigma missing snd type');
      arg = Bend.Lam('_', 0, (_x: H): H => tyToTerm(b));
    } else {
      const a = adtTy.args[i - adtDef.g];
      if (a === undefined) refuse(`${adtTy.name} missing type arg ${i - adtDef.g}`);
      arg = tyToTerm(a);
    }
    t = Bend.term_force(t.B(arg));
  }
  while (t.$ === 'All') {
    const v = mkVar(t.k);
    if (t.q.$ !== 'None') {
      fields.push({ name: t.k, ty: tyOf(t.A) });
    }
    t = Bend.term_force(t.B(v));
  }
  return { adt: adtTy, name: k, fields };
}

export function adtCtors(adtTy: AdtTy): CtorInfo[] {
  const t = compilerState.book.tlds[adtTy.name];
  if (t === undefined || t.$ !== 'ADT') return refuse(`${adtTy.name} is not a datatype`);
  return t.c.map((c) => ctorInfoFor(c.k, adtTy));
}

export function ctorFieldsForScrut(k: string, scrut: Ty): CtorField[] {
  if (scrut.k === 'nat') {
    if (k === 'Zero') return [];
    if (k === 'Succ') return [{ name: 'pred', ty: NAT }];
    return refuse(`unknown Nat constructor ${k}`);
  }
  if (scrut.k === 'u32') {
    return refuse('pattern matching directly on U32 (use U32.* operations)');
  }
  if (scrut.k === 'bool') {
    if (k === 'True' || k === 'False') return [];
    return refuse(`unknown Bool constructor ${k}`);
  }
  if (scrut.k === 'list') {
    if (k === 'Nil') return [];
    if (k === 'Con')
      return [
        { name: 'head', ty: scrut.el },
        { name: 'tail', ty: scrut },
      ];
    return refuse(`unknown List constructor ${k}`);
  }
  return ctorInfoFor(k, scrut).fields;
}

export function computeRecursiveAdts(adts: readonly AdtTy[]): Set<string> {
  // Direct (non-List) ADT field edges; any ADT reachable from itself in >= 1 step is recursive (self or mutual).
  const direct = new Map<string, Set<string>>();
  for (const a of adts) {
    const k = tyName(a);
    const deps = new Set<string>();
    for (const c of adtCtors(a)) {
      for (const f of c.fields) {
        if (f.ty.k === 'adt') deps.add(tyName(f.ty));
      }
    }
    direct.set(k, deps);
  }
  const rec = new Set<string>();
  for (const start of direct.keys()) {
    const visited = new Set<string>();
    const stack = [...(direct.get(start) ?? [])];
    while (stack.length > 0) {
      const cur = stack.pop();
      if (cur === undefined) continue;
      if (cur === start) {
        rec.add(start);
        break;
      }
      if (visited.has(cur)) continue;
      visited.add(cur);
      for (const nxt of direct.get(cur) ?? []) stack.push(nxt);
    }
  }
  return rec;
}

export function baseCtorsOf(t: AdtTy): CtorInfo[] {
  const cs = adtCtors(t);
  const base = cs.filter((c) => !c.fields.some((f) => tyHasRecAdt(f.ty)));
  return base.length > 0 ? base : cs;
}

export function collectTypes(p: Pick<Program, 'fns' | 'laws' | 'cases'>): {
  adts: AdtTy[];
  lists: Ty[];
  hasU32: boolean;
} {
  const adts = new Map<string, AdtTy>();
  const lists = new Map<string, Ty>();
  let hasU32 = false;
  const see = (t: Ty): void => {
    if (t.k === 'u32') {
      hasU32 = true;
      return;
    }
    if (t.k === 'adt') {
      const k = tyName(t);
      const prev = adts.get(k);
      if (prev !== undefined) {
        if (!sameTy(prev, t)) {
          refuse(`emitted type identifier collision: ${showRawTy(prev)} and ${showRawTy(t)} both map to ${k}`);
        }
      } else {
        adts.set(k, t);
        for (const c of adtCtors(t)) for (const f of c.fields) see(f.ty);
      }
    }
    if (t.k === 'list') {
      const k = tyName(t);
      const prev = lists.get(k);
      if (prev !== undefined) {
        if (!sameTy(prev, t)) {
          refuse(`emitted type identifier collision: ${showRawTy(prev)} and ${showRawTy(t)} both map to ${k}`);
        }
      } else {
        lists.set(k, t);
        see(t.el);
      }
    }
  };
  const seeExpr = (e: Expr): void => {
    if (e.k === 'var') see(e.ty);
    else if (
      e.k === 'u32' ||
      e.k === 'u32bin' ||
      e.k === 'u32un' ||
      e.k === 'u32shift' ||
      e.k === 'u32tonat' ||
      e.k === 'u32fromnat'
    )
      hasU32 = true;
    else if (e.k === 'ctor') see(e.ty);
    else if (e.k === 'nil' || e.k === 'cons' || e.k === 'append') see({ k: 'list', el: e.el });
    for (const c of children(e)) seeExpr(c);
  };
  const seeStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        seeExpr(s.e);
        break;
      case 'let':
        see(s.ty);
        seeExpr(s.e);
        seeStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        see(s.ty);
        for (const a of s.arms) {
          for (const b of a.binds) see(b.ty);
          seeStmt(a.body);
        }
        if (s.dflt !== null) seeStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) {
    for (const x of f.params) see(x.ty);
    see(f.ret);
    seeStmt(f.body);
  }
  for (const l of p.laws) {
    for (const x of l.params) see(x.ty);
    for (const h of l.hyps) {
      see(h.ty);
      seeExpr(h.a);
      seeExpr(h.b);
    }
    see(l.ty);
    seeExpr(l.a);
    seeExpr(l.b);
  }
  return { adts: [...adts.values()], lists: [...lists.values()], hasU32 };
}
