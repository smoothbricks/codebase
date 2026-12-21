// Bend2 elaborated-core frontend: type/term lifting, closure digests, and reference evaluator.
import * as Bend from '../../vendor/bend2/bend.js';
import { blake3Hex } from '../blake3.js';
import { defIsProven } from '../skeleton.js';
import {
  type AdtTy,
  type Arm,
  BOOL,
  children,
  compilerState,
  type CtorField,
  type CtorInfo,
  type Expr,
  type Fn,
  type H,
  id,
  type Law,
  NAT,
  type NatBinOp,
  type NatUnOp,
  pairs,
  type Program,
  refuse,
  type Rel,
  sameTy,
  showRawTy,
  type Sig,
  type Stmt,
  type Ty,
  tyHasRecAdt,
  tyName,
  U32,
  type U32BinOp,
  type U32ShiftOp,
  type U32ToNatOp,
  type U32UnOp,
} from './ir.js';

export function tyOf(t0: H): Ty {
  let t = Bend.term_force(t0);
  if (t.$ === 'App' || (t.$ === 'Ref' && compilerState.book.tlds[t.k]?.$ === 'Def')) {
    t = Bend.term_wnf(compilerState.book, t);
  }
  switch (t.$) {
    case 'Ref':
      return named(t.k, []);
    case 'ADT':
      return named(t.k, t.x);
    default:
      return refuse(`type form ${t.$}`);
  }
}

export function named(k: string, args: H[]): Ty {
  if (k === 'Nat') return NAT;
  if (k === 'U32') return U32;
  if (k === 'Bool') return BOOL;
  if (k === 'List') {
    const el = args[args.length - 1];
    if (el === undefined) refuse('List without an element type');
    return { k: 'list', el: tyOf(el) };
  }
  if (k === 'Sigma') {
    const aTerm = args[2];
    const bTerm = args[3];
    if (aTerm === undefined || bTerm === undefined) refuse('Sigma without element types');
    const bLam = Bend.term_force(bTerm);
    if (bLam.$ !== 'Lam') refuse('dependent Sigma type');
    const aTy = tyOf(aTerm);
    const bTy = tyOf(bLam.f(mkVar('sigma_x')));
    return { k: 'adt', name: 'Sigma', args: [aTy, bTy] };
  }
  const adtDef = compilerState.book.tlds[k];
  if (adtDef === undefined || adtDef.$ !== 'ADT') refuse(`${k} is not a datatype`);
  if (adtDef.n === 0) return { k: 'adt', name: k, args: [] };
  if (args.length < adtDef.n) refuse(`${k} missing type arguments`);
  const tyArgs = args.slice(adtDef.g, adtDef.n).map(tyOf);
  return { k: 'adt', name: k, args: tyArgs };
}

export function tyToTerm(t: Ty): H {
  switch (t.k) {
    case 'nat':
      return Bend.ADT('Nat', []);
    case 'u32':
      return Bend.ADT('U32', []);
    case 'bool':
      return Bend.ADT('Bool', []);
    case 'list':
      return Bend.ADT('List', [Bend.Qua(Bend.Many()), tyToTerm(t.el)]);
    case 'adt': {
      if (t.name === 'Sigma') {
        const a = t.args[0];
        const b = t.args[1];
        if (a === undefined || b === undefined) refuse('Sigma missing type args');
        return Bend.ADT('Sigma', [
          Bend.Qua(Bend.Many()),
          Bend.Qua(Bend.Many()),
          tyToTerm(a),
          Bend.Lam('_', 0, (_x: H): H => tyToTerm(b)),
        ]);
      }
      const adtDef = compilerState.book.tlds[t.name];
      if (adtDef === undefined || adtDef.$ !== 'ADT') refuse(`${t.name} is not a datatype`);
      const quants: H[] = Array.from({ length: adtDef.g }, () => Bend.Qua(Bend.Many()));
      return Bend.ADT(t.name, [...quants, ...t.args.map(tyToTerm)]);
    }
  }
}

// ---- signatures --------------------------------------------------------------

function mkVar(k: string): H {
  const name = `${k.replace(/[^A-Za-z0-9_]/g, '_')}_${String(compilerState.fresh++)}`;
  return Bend.Var(name, 0);
}

function isUnitOrEmpty(t0: H, want: 'Unit' | 'Empty'): boolean {
  const t = Bend.term_force(t0);
  return (t.$ === 'ADT' || t.$ === 'Ref') && t.k === want;
}

// Recognizes `IsTrue(p)` predicates where `IsTrue` maps `True{} -> Unit` and
// `False{} -> Empty` (or is an abstract law named `IsTrue`).
function asIsTrue(t0: H): H | null {
  const t = Bend.term_force(t0);
  if (t.$ !== 'App') return null;
  const [head, args] = Bend.term_unapply(t);
  const h = Bend.term_force(head);
  if (h.$ !== 'Ref' || args.length !== 1 || args[0] === undefined) return null;
  const def = compilerState.book.tlds[h.k];
  if (def === undefined || def.$ !== 'Def') return null;
  const bare = h.k.includes(':') ? h.k.slice(h.k.indexOf(':') + 1) : h.k;
  if (def.v !== null) {
    const onTrue = Bend.term_wnf(compilerState.book, Bend.App(Bend.Ref(h.k), Bend.Ctr('True', [])));
    const onFalse = Bend.term_wnf(compilerState.book, Bend.App(Bend.Ref(h.k), Bend.Ctr('False', [])));
    if (isUnitOrEmpty(onTrue, 'Unit') && isUnitOrEmpty(onFalse, 'Empty')) return args[0];
    return null;
  }
  if (bare === 'IsTrue') return args[0];
  return null;
}

export function sigOf(T0: H, erasedArgs?: ReadonlyMap<number, H>): Sig {
  const sig: Sig = { params: [], erased: [], hyps: [], ret: null, claim: null };
  let t = Bend.term_force(T0);
  let pos = 0;
  while (t.$ === 'All') {
    const v = mkVar(t.k);
    const A = Bend.term_force(t.A);
    let stepArg: H = v;
    if (t.q.$ === 'None') {
      sig.erased.push(pos);
      const sub = erasedArgs?.get(pos);
      if (sub !== undefined) stepArg = sub;
    } else if (A.$ === 'Eql') {
      sig.hyps.push({ a: A.a, b: A.b, ty: tyOf(A.T) });
    } else {
      const pred = asIsTrue(A);
      if (pred !== null) {
        sig.hyps.push({ a: pred, b: Bend.Ctr('True', []), ty: BOOL });
      } else {
        sig.params.push({ name: varName(v), rawName: t.k, ty: tyOf(A), v });
      }
    }
    pos += 1;
    t = Bend.term_force(t.B(stepArg));
  }
  if (t.$ === 'Eql') {
    sig.claim = { a: t.a, b: t.b, ty: tyOf(t.T) };
  } else {
    const pred = asIsTrue(t);
    if (pred !== null) sig.claim = { a: pred, b: Bend.Ctr('True', []), ty: BOOL };
    else sig.ret = tyOf(t);
  }
  return sig;
}

function varName(v: H): string {
  const t = Bend.term_force(v);
  if (t.$ !== 'Var') refuse('binder that is not a variable');
  return t.k;
}

// ---- de-Bruijn canonicalization & BLAKE3 law/closure digests ----------------

type TermDeps = { defs: Set<string>; adts: Set<string> };

export function canonicalTerm(t0: H, depth: number, deps?: TermDeps): unknown {
  const t = Bend.term_force(t0);
  switch (t.$) {
    case 'Var':
      return ['Var', t.i];
    case 'Ref':
      deps?.defs.add(t.k);
      return ['Ref', t.k];
    case 'Typ':
      return ['Typ', canonicalTerm(t.g, depth, deps)];
    case 'Qnt':
      return ['Qnt'];
    case 'Qua':
      return ['Qua', t.q.$];
    case 'Min':
      return ['Min', canonicalTerm(t.a, depth, deps), canonicalTerm(t.b, depth, deps)];
    case 'All': {
      const x: H = Bend.Var('_', depth);
      return ['All', t.q.$, canonicalTerm(t.A, depth, deps), canonicalTerm(t.B(x), depth + 1, deps)];
    }
    case 'Lam': {
      const x: H = Bend.Var('_', depth);
      return ['Lam', t.q?.$ ?? '', canonicalTerm(t.f(x), depth + 1, deps)];
    }
    case 'Let': {
      const xs = t.k.map((_, j): H => Bend.Var('_', depth + j));
      return [
        'Let',
        t.q.map((q) => q.$),
        t.v.map((v) => canonicalTerm(v, depth, deps)),
        canonicalTerm(t.f(xs), depth + t.k.length, deps),
      ];
    }
    case 'App':
      return ['App', canonicalTerm(t.f, depth, deps), canonicalTerm(t.x, depth, deps)];
    case 'ADT':
      deps?.adts.add(t.k);
      return ['ADT', t.k, t.x.map((x) => canonicalTerm(x, depth, deps)), t.r];
    case 'Ctr': {
      const ctorDef = compilerState.book.ctrs[t.k];
      if (ctorDef !== undefined) deps?.adts.add(ctorDef.f);
      return ['Ctr', t.k, t.x.map((x) => canonicalTerm(x, depth, deps))];
    }
    case 'Lit':
      if (t.k === 'Nat' || t.k === 'U32') deps?.adts.add(t.k);
      return ['Lit', t.k, t.v];
    case 'Mat': {
      const ctorDef = compilerState.book.ctrs[t.k];
      if (ctorDef !== undefined) deps?.adts.add(ctorDef.f);
      return ['Mat', t.k, canonicalTerm(t.h, depth, deps), canonicalTerm(t.m, depth, deps)];
    }
    case 'Efq':
      return ['Efq'];
    case 'Eql':
      return ['Eql', canonicalTerm(t.a, depth, deps), canonicalTerm(t.b, depth, deps), canonicalTerm(t.T, depth, deps)];
    case 'Rfl':
      return ['Rfl'];
    case 'Rwt':
      return ['Rwt', canonicalTerm(t.e, depth, deps), canonicalTerm(t.p, depth, deps), canonicalTerm(t.f, depth, deps)];
    case 'Hol':
      return ['Hol', t.k];
    case 'Ann':
      return ['Ann', canonicalTerm(t.x, depth, deps), canonicalTerm(t.T, depth, deps)];
    case 'Sub':
      return ['Sub', t.i, canonicalTerm(t.f, depth, deps)];
  }
}

export function lawDigest(k: string): string {
  const t = compilerState.book.tlds[k];
  if (t === undefined || t.$ !== 'Def') return refuse(`${k} is not a def`);
  return blake3Hex(JSON.stringify(canonicalTerm(t.T, 0)));
}

const INTRINSIC_SEMANTICS: ReadonlyMap<string, string> = new Map([
  ['List.append', 'list.append.v1'],
  ['Nat.add', 'nat.add.v1'],
  ['Nat.sub', 'nat.sub.sat0.v1'],
  ['Nat.mul', 'nat.mul.v1'],
  ['Nat.div', 'nat.div.z0.v1'],
  ['Nat.mod', 'nat.mod.za.v1'],
  ['Nat.double', 'nat.double.v1'],
  ['Nat.is_eq', 'nat.cmp.eq.v1'],
  ['Nat.is_ne', 'nat.cmp.ne.v1'],
  ['Nat.is_le', 'nat.cmp.le.v1'],
  ['Nat.is_lt', 'nat.cmp.lt.v1'],
  ['Nat.is_ge', 'nat.cmp.ge.v1'],
  ['Nat.is_gt', 'nat.cmp.gt.v1'],
  ['U32.add', 'u32.add.wrap.v1'],
  ['U32.sub', 'u32.sub.wrap.v1'],
  ['U32.mul', 'u32.mul.wrap.v1'],
  ['U32.div', 'u32.div.z0.v1'],
  ['U32.mod', 'u32.mod.za.v1'],
  ['U32.and', 'u32.and.v1'],
  ['U32.or', 'u32.or.v1'],
  ['U32.xor', 'u32.xor.v1'],
  ['U32.min', 'u32.min.v1'],
  ['U32.max', 'u32.max.v1'],
  ['U32.inc', 'u32.inc.wrap.v1'],
  ['U32.not', 'u32.not.v1'],
  ['U32.shl', 'u32.shl1.v1'],
  ['U32.shr', 'u32.shr1.v1'],
  ['U32.shln', 'u32.shln.zero_ge32.v1'],
  ['U32.shrn', 'u32.shrn.zero_ge32.v1'],
  ['U32.is_eq', 'u32.cmp.eq.v1'],
  ['U32.is_ne', 'u32.cmp.ne.v1'],
  ['U32.is_lt', 'u32.cmp.lt.v1'],
  ['U32.is_le', 'u32.cmp.le.v1'],
  ['U32.is_gt', 'u32.cmp.gt.v1'],
  ['U32.is_ge', 'u32.cmp.ge.v1'],
  ['U32.to_nat', 'u32.to_nat.v1'],
  ['U32.from_nat', 'u32.from_nat.wrap.v1'],
  ['U32.popcount', 'u32.popcount.v1'],
  ['U32.ctz', 'u32.ctz.z32.v1'],
  ['U32.log2', 'u32.log2.z0.v1'],
  ['U32.is_zero', 'u32.is_zero.v1'],
  ['U32.is_even', 'u32.is_even.v1'],
  ['U32.clamp', 'u32.clamp.v1'],
]);

function ctorLayoutFieldNames(c: Bend.Ctr, adtParamCount: number): string[] {
  const names: string[] = [];
  let t = Bend.term_force(c.T);
  let i = 0;
  while (t.$ === 'All') {
    if (i >= adtParamCount && t.q.$ !== 'None') {
      names.push(t.k);
    }
    i += 1;
    t = Bend.term_force(t.B(Bend.Var('_', i)));
  }
  return names;
}

export interface ClosureDigests {
  readonly rootClosureDigest: (fnName: string) => string;
  readonly lawClosureDigest: (lawName: string) => string;
}

// Compute canonical BLAKE3 implementation closure digests once over the checked book's
// reachable defs (types + values), ADTs (constructor order + field layouts), and
// intrinsic semantics, hashing recursive SCCs as deterministic sorted units.
export function computeClosureDigests(seedDefs: readonly string[], lawNames: readonly string[]): ClosureDigests {
  type NodeInfo = { readonly payload: unknown; readonly edges: readonly string[] };
  const nodes = new Map<string, NodeInfo>();
  const lawTypeCanon = new Map<string, { readonly canonT: unknown; readonly deps: readonly string[] }>();
  const queue: string[] = [];

  const enqueueDef = (name: string): void => {
    const idKey = `Def:${name}`;
    if (!nodes.has(idKey)) queue.push(idKey);
  };
  const enqueueAdt = (name: string): void => {
    const idKey = `ADT:${name}`;
    if (!nodes.has(idKey)) queue.push(idKey);
  };

  for (const fn of seedDefs) {
    const orig = compilerState.specialized.get(fn)?.origKey ?? fn;
    enqueueDef(orig);
  }
  for (const lawName of lawNames) {
    const tld = compilerState.book.tlds[lawName];
    if (tld === undefined || tld.$ !== 'Def') continue;
    const deps: TermDeps = { defs: new Set(), adts: new Set() };
    const canonT = canonicalTerm(tld.T, 0, deps);
    const depIds = [...[...deps.defs].map((d) => `Def:${d}`), ...[...deps.adts].map((a) => `ADT:${a}`)].sort();
    lawTypeCanon.set(lawName, { canonT, deps: depIds });
    for (const d of deps.defs) enqueueDef(d);
    for (const a of deps.adts) enqueueAdt(a);
  }

  while (queue.length > 0) {
    const nodeId = queue.pop();
    if (nodeId === undefined || nodes.has(nodeId)) continue;
    if (nodeId.startsWith('Def:')) {
      const name = nodeId.slice(4);
      const tld = compilerState.book.tlds[name];
      if (tld === undefined || tld.$ !== 'Def') {
        nodes.set(nodeId, { payload: ['DefMissing', name], edges: [] });
        continue;
      }
      const deps: TermDeps = { defs: new Set(), adts: new Set() };
      const canonT = canonicalTerm(tld.T, 0, deps);
      const canonV = tld.v === null ? null : canonicalTerm(tld.v, 0, deps);
      const intrinsic = INTRINSIC_SEMANTICS.get(name) ?? null;
      const edges = [...[...deps.defs].map((d) => `Def:${d}`), ...[...deps.adts].map((a) => `ADT:${a}`)].sort();
      nodes.set(nodeId, { payload: ['Def', name, canonT, canonV, intrinsic], edges });
      for (const e of edges) if (!nodes.has(e)) queue.push(e);
    } else if (nodeId.startsWith('ADT:')) {
      const name = nodeId.slice(4);
      const tld = compilerState.book.tlds[name];
      if (tld === undefined || tld.$ !== 'ADT') {
        nodes.set(nodeId, { payload: ['ADTMissing', name], edges: [] });
        continue;
      }
      const deps: TermDeps = { defs: new Set(), adts: new Set() };
      const canonT = canonicalTerm(tld.T, 0, deps);
      const ctors = tld.c.map((c) => [c.k, c.n, ctorLayoutFieldNames(c, tld.n), canonicalTerm(c.T, 0, deps)]);
      const edges = [...[...deps.defs].map((d) => `Def:${d}`), ...[...deps.adts].map((a) => `ADT:${a}`)].sort();
      nodes.set(nodeId, { payload: ['ADT', name, tld.n, tld.g, canonT, ctors], edges });
      for (const e of edges) if (!nodes.has(e)) queue.push(e);
    }
  }

  // Tarjan's SCC over nodes; outputs SCCs in reverse topological order (dependencies before dependents).
  let nextIndex = 0;
  const indexOf = new Map<string, number>();
  const lowlink = new Map<string, number>();
  const onStack = new Set<string>();
  const stack: string[] = [];
  const sccs: string[][] = [];

  const strongConnect = (v: string): void => {
    const idx = nextIndex++;
    indexOf.set(v, idx);
    lowlink.set(v, idx);
    stack.push(v);
    onStack.add(v);
    for (const w of nodes.get(v)?.edges ?? []) {
      if (!indexOf.has(w)) {
        strongConnect(w);
        lowlink.set(v, Math.min(lowlink.get(v) ?? idx, lowlink.get(w) ?? idx));
      } else if (onStack.has(w)) {
        lowlink.set(v, Math.min(lowlink.get(v) ?? idx, indexOf.get(w) ?? idx));
      }
    }
    if (lowlink.get(v) === indexOf.get(v)) {
      const comp: string[] = [];
      for (;;) {
        const w = stack.pop();
        if (w === undefined) break;
        onStack.delete(w);
        comp.push(w);
        if (w === v) break;
      }
      comp.sort();
      sccs.push(comp);
    }
  };

  for (const k of [...nodes.keys()].sort()) {
    if (!indexOf.has(k)) strongConnect(k);
  }

  const nodeSccDigest = new Map<string, string>();
  for (const comp of sccs) {
    const inComp = new Set(comp);
    const extDigests = new Set<string>();
    const payloads = comp.map((idKey) => {
      const info = nodes.get(idKey);
      for (const dep of info?.edges ?? []) {
        if (!inComp.has(dep)) {
          const d = nodeSccDigest.get(dep);
          if (d !== undefined) extDigests.add(d);
        }
      }
      return info?.payload ?? null;
    });
    const digest = blake3Hex(JSON.stringify(['SCC', payloads, [...extDigests].sort()]));
    for (const idKey of comp) nodeSccDigest.set(idKey, digest);
  }

  const rootClosureDigest = (fnName: string): string => {
    const spec = compilerState.specialized.get(fnName);
    const orig = spec?.origKey ?? fnName;
    const scc = nodeSccDigest.get(`Def:${orig}`) ?? blake3Hex(JSON.stringify(['DefMissing', orig]));
    const tyArgs = spec ? spec.tyArgs.map(showRawTy) : [];
    return blake3Hex(JSON.stringify(['RootClosure', fnName, orig, tyArgs, scc]));
  };

  const lawClosureDigest = (lawName: string): string => {
    const info = lawTypeCanon.get(lawName);
    if (info === undefined) return lawDigest(lawName);
    const depDigests = [...new Set(info.deps.map((d) => nodeSccDigest.get(d) ?? d))].sort();
    return blake3Hex(JSON.stringify(['LawClosure', info.canonT, depDigests]));
  };

  return { rootClosureDigest, lawClosureDigest };
}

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

// ---- core IR ------------------------------------------------------------------

function sig(k: string): Sig {
  const spec = compilerState.specialized.get(k);
  if (spec !== undefined) return spec.sig;
  const s = compilerState.sigs.get(k);
  if (s !== undefined) return s;
  const t = compilerState.book.tlds[k];
  if (t === undefined || t.$ !== 'Def') return refuse(`${k} is not a def`);
  const r = sigOf(t.T);
  compilerState.sigs.set(k, r);
  return r;
}

// Checks whether a Def has erased Quant/Type binders and specializes it at the call site.
function resolveCall(k: string, all: H[]): { fnKey: string; s: Sig } {
  const t = compilerState.book.tlds[k];
  if (t === undefined || t.$ !== 'Def') return refuse(`${k} is not a def`);
  let hasPolyErased = false;
  let cur = Bend.term_force(t.T);
  while (cur.$ === 'All') {
    const A = Bend.term_force(cur.A);
    if (cur.q.$ === 'None' && (A.$ === 'Qnt' || A.$ === 'Typ')) {
      hasPolyErased = true;
      break;
    }
    cur = Bend.term_force(cur.B(mkVar(cur.k)));
  }
  if (!hasPolyErased) return { fnKey: k, s: sig(k) };

  const erasedArgs = new Map<number, H>();
  const tyArgs: Ty[] = [];
  const suffix: string[] = [];
  let scan = Bend.term_force(t.T);
  let pos = 0;
  while (scan.$ === 'All') {
    const A = Bend.term_force(scan.A);
    if (scan.q.$ === 'None') {
      const arg = all[pos];
      if (arg === undefined) refuse(`a partial application of ${k}`);
      erasedArgs.set(pos, arg);
      if (A.$ === 'Typ') {
        const ty = tyOf(arg);
        tyArgs.push(ty);
        suffix.push(tyName(ty));
      }
      scan = Bend.term_force(scan.B(arg));
    } else {
      scan = Bend.term_force(scan.B(mkVar(scan.k)));
    }
    pos += 1;
  }
  const fnKey = suffix.length > 0 ? `${k}__${suffix.join('_')}` : k;
  const existing = compilerState.specialized.get(fnKey);
  if (existing !== undefined) {
    const same =
      existing.origKey === k &&
      existing.tyArgs.length === tyArgs.length &&
      existing.tyArgs.every((prev, i) => {
        const cur = tyArgs[i];
        return cur !== undefined && sameTy(prev, cur);
      });
    if (!same) {
      const prevDesc = `${existing.origKey}<${existing.tyArgs.map(showRawTy).join(', ')}>`;
      const curDesc = `${k}<${tyArgs.map(showRawTy).join(', ')}>`;
      refuse(`emitted specialization collision: ${prevDesc} and ${curDesc} both map to ${id(fnKey)}`);
    }
    return { fnKey, s: existing.sig };
  }
  if (suffix.length > 0 && compilerState.book.tlds[fnKey] !== undefined) {
    const curDesc = `${k}<${tyArgs.map(showRawTy).join(', ')}>`;
    refuse(`emitted specialization collision: ${curDesc} and ${fnKey} both map to ${id(fnKey)}`);
  }
  const s = sigOf(t.T, erasedArgs);
  compilerState.specialized.set(fnKey, { origKey: k, erasedArgs, tyArgs, sig: s });
  return { fnKey, s };
}

const BASE_NAT_BIN: ReadonlyMap<string, NatBinOp> = new Map([
  ['Nat.add', 'add'],
  ['Nat.sub', 'sub'],
  ['Nat.mul', 'mul'],
  ['Nat.div', 'div'],
  ['Nat.mod', 'mod'],
]);

const BASE_NAT_UN: ReadonlyMap<string, NatUnOp> = new Map([['Nat.double', 'double']]);

const BASE_NAT_CMP: ReadonlyMap<string, Rel> = new Map([
  ['Nat.is_eq', '=='],
  ['Nat.is_ne', '!='],
  ['Nat.is_le', '<='],
  ['Nat.is_lt', '<'],
  ['Nat.is_ge', '>='],
  ['Nat.is_gt', '>'],
]);

const BASE_U32_BIN: ReadonlyMap<string, U32BinOp> = new Map([
  ['U32.add', 'add'],
  ['U32.sub', 'sub'],
  ['U32.mul', 'mul'],
  ['U32.div', 'div'],
  ['U32.mod', 'mod'],
  ['U32.and', 'bit_and'],
  ['U32.or', 'bit_or'],
  ['U32.xor', 'bit_xor'],
  ['U32.min', 'min'],
  ['U32.max', 'max'],
]);

const BASE_U32_UN: ReadonlyMap<string, U32UnOp> = new Map([
  ['U32.inc', 'inc'],
  ['U32.not', 'not'],
  ['U32.shl', 'shl1'],
  ['U32.shr', 'shr1'],
]);

const BASE_U32_SHIFT: ReadonlyMap<string, U32ShiftOp> = new Map([
  ['U32.shln', 'shl'],
  ['U32.shrn', 'shr'],
]);

const BASE_U32_CMP: ReadonlyMap<string, Rel> = new Map([
  ['U32.is_eq', '=='],
  ['U32.is_ne', '!='],
  ['U32.is_lt', '<'],
  ['U32.is_le', '<='],
  ['U32.is_gt', '>'],
  ['U32.is_ge', '>='],
]);

const BASE_U32_TO_NAT: ReadonlyMap<string, U32ToNatOp> = new Map([
  ['U32.to_nat', 'to_nat'],
  ['U32.popcount', 'popcount'],
  ['U32.ctz', 'ctz'],
  ['U32.log2', 'log2'],
]);

export const INTRINSIC = new Set([
  'List.append',
  ...BASE_NAT_BIN.keys(),
  ...BASE_NAT_UN.keys(),
  ...BASE_NAT_CMP.keys(),
  ...BASE_U32_BIN.keys(),
  ...BASE_U32_UN.keys(),
  ...BASE_U32_SHIFT.keys(),
  ...BASE_U32_CMP.keys(),
  ...BASE_U32_TO_NAT.keys(),
  'U32.from_nat',
  'U32.is_zero',
  'U32.is_even',
  'U32.clamp',
]);

function compileSpine(t0: H, args: H[], env: Map<string, Ty>, ret: Ty): Stmt {
  const t = Bend.term_force(t0);
  if (t.$ === 'Lam') {
    const a = args[0];
    if (a === undefined) refuse('a closure value (not first-order)');
    return compileSpine(t.f(a), args.slice(1), env, ret);
  }
  if (t.$ === 'Mat') {
    const a = args[0];
    if (a === undefined) refuse('a match without a scrutinee');
    const scrut = varName(a);
    const sty = env.get(scrut);
    if (sty === undefined) refuse(`untyped scrutinee ${scrut}`);
    const arms: Arm[] = [];
    let cur: H = t;
    for (;;) {
      const c: H = Bend.term_force(cur);
      if (c.$ !== 'Mat') break;
      const fields = ctorFieldsForScrut(c.k, sty);
      const binds = fields.map((f) => {
        const v = mkVar(f.name);
        return { n: varName(v), ty: f.ty, v };
      });
      const env2 = new Map(env);
      for (const b of binds) env2.set(b.n, b.ty);
      arms.push({
        ctor: c.k,
        binds: binds.map(({ n, ty }) => ({ n, ty })),
        body: compileSpine(c.h, [...binds.map((b) => b.v), ...args.slice(1)], env2, ret),
      });
      cur = c.m;
    }
    const tail = Bend.term_force(cur);
    const dflt = tail.$ === 'Efq' ? null : compileSpine(tail, args, env, ret);
    return { k: 'match', scrut, ty: sty, arms, dflt };
  }
  if (t.$ === 'Let') {
    const vars: H[] = [];
    const bindings: Array<{ n: string; ty: Ty; e: Expr }> = [];
    const envNext = new Map(env);
    for (let j = 0; j < t.k.length; j++) {
      const rawName = t.k[j];
      const valTerm = t.v[j];
      const quant = t.q[j];
      if (rawName === undefined || valTerm === undefined) return refuse('malformed Let binding');
      if (quant?.$ === 'None') {
        vars.push(valTerm);
        continue;
      }
      const v = mkVar(rawName);
      const name = varName(v);
      const ty = inferTermTy(valTerm, env);
      const val = expr(valTerm, env, ty);
      vars.push(v);
      bindings.push({ n: name, ty, e: val });
      envNext.set(name, ty);
    }
    let body = compileSpine(t.f(vars), args, envNext, ret);
    for (let j = bindings.length - 1; j >= 0; j--) {
      const b = bindings[j];
      if (b !== undefined) {
        body = { k: 'let', n: b.n, ty: b.ty, e: b.e, body };
      }
    }
    return body;
  }
  if (t.$ === 'Efq') return { k: 'unreachable' };
  let e: H = t;
  for (const a of args) e = Bend.App(e, a);
  return { k: 'ret', e: expr(e, env, ret) };
}

function inferTermTy(t0: H, env: Map<string, Ty>): Ty {
  const t = Bend.term_force(t0);
  switch (t.$) {
    case 'Var': {
      const ty = env.get(t.k);
      if (ty === undefined) return refuse(`free variable ${t.k}`);
      return ty;
    }
    case 'Ann':
      return tyOf(t.T);
    case 'Lit':
      if (t.k === 'Nat') return NAT;
      if (t.k === 'U32') return U32;
      return refuse(`${t.k} literal`);
    case 'Ctr': {
      if (t.k === 'Zero' || t.k === 'Succ') return NAT;
      if (t.k === 'U32') return U32;
      if (t.k === 'True' || t.k === 'False') return BOOL;
      if (t.k === 'Nil' || t.k === 'Con') {
        const elTerm = t.x[1];
        if (elTerm !== undefined) return { k: 'list', el: tyOf(elTerm) };
        if (t.k === 'Con' && t.x.length >= 2) {
          const headTerm = t.x[t.x.length - 2];
          if (headTerm !== undefined) return { k: 'list', el: inferTermTy(headTerm, env) };
        }
        return refuse('untyped list constructor in Let binding');
      }
      const c = compilerState.book.ctrs[t.k];
      if (c === undefined) return refuse(`unknown constructor ${t.k}`);
      const adtDef = compilerState.book.tlds[c.f];
      if (adtDef === undefined || adtDef.$ !== 'ADT') return refuse(`${c.f} is not a datatype`);
      return named(c.f, t.x.slice(0, adtDef.n));
    }
    case 'App':
    case 'Ref': {
      const [head, all] = Bend.term_unapply(t);
      const h = Bend.term_force(head);
      if (h.$ !== 'Ref') return refuse(`a call whose head is ${h.$}`);
      if (BASE_NAT_BIN.has(h.k) || BASE_NAT_UN.has(h.k) || BASE_U32_TO_NAT.has(h.k)) return NAT;
      if (
        BASE_U32_BIN.has(h.k) ||
        BASE_U32_UN.has(h.k) ||
        BASE_U32_SHIFT.has(h.k) ||
        h.k === 'U32.from_nat' ||
        h.k === 'U32.clamp'
      ) {
        return U32;
      }
      if (BASE_NAT_CMP.has(h.k) || BASE_U32_CMP.has(h.k) || h.k === 'U32.is_zero' || h.k === 'U32.is_even') {
        return BOOL;
      }
      if (h.k === 'List.append') {
        const elTerm = all[1];
        if (elTerm !== undefined) return { k: 'list', el: tyOf(elTerm) };
        const fst = all[all.length - 2];
        if (fst !== undefined) return inferTermTy(fst, env);
        return refuse('List.append arity');
      }
      const { s } = resolveCall(h.k, all);
      if (s.ret === null) return refuse(`${h.k} is a law, not a function`);
      return s.ret;
    }
    default:
      return refuse(`term form ${t.$} in Let binding`);
  }
}

function expr(t0: H, env: Map<string, Ty>, want: Ty): Expr {
  const t = Bend.term_force(t0);
  switch (t.$) {
    case 'Var': {
      const ty = env.get(t.k);
      if (ty === undefined) refuse(`free variable ${t.k}`);
      return { k: 'var', n: t.k, ty };
    }
    case 'Ann':
      return expr(t.x, env, tyOf(t.T));
    case 'Lit':
      if (t.k === 'Nat') return { k: 'nat', v: t.v };
      if (t.k === 'U32') {
        if (!Number.isInteger(t.v) || t.v < 0 || t.v > 0xffffffff) {
          refuse(`U32 literal out of range: ${t.v}`);
        }
        return { k: 'u32', v: t.v >>> 0 };
      }
      return refuse(`${t.k} literal`);
    case 'Ctr':
      return ctor(t.k, t.x, env, want);
    case 'App':
    case 'Ref': {
      const [head, all] = Bend.term_unapply(t);
      const h = Bend.term_force(head);
      if (h.$ !== 'Ref') refuse(`a call whose head is ${h.$}`);
      const natOp = BASE_NAT_BIN.get(h.k);
      if (natOp !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseNat.add(h.k);
        return { k: 'natbin', op: natOp, a: expr(x, env, NAT), b: expr(y, env, NAT) };
      }
      const natUn = BASE_NAT_UN.get(h.k);
      if (natUn !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseNat.add(h.k);
        return { k: 'natun', op: natUn, a: expr(x, env, NAT) };
      }
      const natCmp = BASE_NAT_CMP.get(h.k);
      if (natCmp !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseNat.add(h.k);
        return { k: 'cmp', op: natCmp, ty: 'nat', a: expr(x, env, NAT), b: expr(y, env, NAT) };
      }
      const u32Bin = BASE_U32_BIN.get(h.k);
      if (u32Bin !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseU32.add(h.k);
        return { k: 'u32bin', op: u32Bin, a: expr(x, env, U32), b: expr(y, env, U32) };
      }
      const u32Un = BASE_U32_UN.get(h.k);
      if (u32Un !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseU32.add(h.k);
        return { k: 'u32un', op: u32Un, a: expr(x, env, U32) };
      }
      const u32Shift = BASE_U32_SHIFT.get(h.k);
      if (u32Shift !== undefined) {
        const [x, n] = all;
        if (x === undefined || n === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseU32.add(h.k);
        return { k: 'u32shift', op: u32Shift, a: expr(x, env, U32), b: expr(n, env, NAT) };
      }
      const u32Cmp = BASE_U32_CMP.get(h.k);
      if (u32Cmp !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseU32.add(h.k);
        return { k: 'cmp', op: u32Cmp, ty: 'u32', a: expr(x, env, U32), b: expr(y, env, U32) };
      }
      const u32ToNat = BASE_U32_TO_NAT.get(h.k);
      if (u32ToNat !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        compilerState.usedBaseU32.add(h.k);
        return { k: 'u32tonat', op: u32ToNat, a: expr(x, env, U32) };
      }
      if (h.k === 'U32.from_nat') {
        const [x] = all;
        if (x === undefined) refuse('U32.from_nat arity');
        compilerState.usedBaseU32.add(h.k);
        return { k: 'u32fromnat', a: expr(x, env, NAT) };
      }
      if (h.k === 'U32.is_zero') {
        const [x] = all;
        if (x === undefined) refuse('U32.is_zero arity');
        compilerState.usedBaseU32.add(h.k);
        return { k: 'cmp', op: '==', ty: 'u32', a: expr(x, env, U32), b: { k: 'u32', v: 0 } };
      }
      if (h.k === 'U32.is_even') {
        const [x] = all;
        if (x === undefined) refuse('U32.is_even arity');
        compilerState.usedBaseU32.add(h.k);
        return {
          k: 'cmp',
          op: '==',
          ty: 'u32',
          a: { k: 'u32bin', op: 'bit_and', a: expr(x, env, U32), b: { k: 'u32', v: 1 } },
          b: { k: 'u32', v: 0 },
        };
      }
      if (h.k === 'U32.clamp') {
        const [x, lo, hi] = all;
        if (x === undefined || lo === undefined || hi === undefined) refuse('U32.clamp arity');
        compilerState.usedBaseU32.add(h.k);
        return {
          k: 'u32bin',
          op: 'min',
          a: { k: 'u32bin', op: 'max', a: expr(x, env, U32), b: expr(lo, env, U32) },
          b: expr(hi, env, U32),
        };
      }
      if (h.k === 'List.append') {
        const [x, y] = all.slice(all.length - 2);
        if (x === undefined || y === undefined) refuse('List.append arity');
        if (want.k !== 'list') refuse('List.append outside a list context');
        return { k: 'append', el: want.el, a: expr(x, env, want), b: expr(y, env, want) };
      }
      const { fnKey, s } = resolveCall(h.k, all);
      const live = all.filter((_, i) => !s.erased.includes(i));
      if (live.length !== s.params.length) refuse(`a partial application of ${h.k}`);
      const args = live.map((a, i) => {
        const p = s.params[i];
        if (p === undefined) return refuse(`argument ${i} of ${h.k}`);
        return expr(a, env, p.ty);
      });
      compilerState.used.add(fnKey);
      return { k: 'call', f: fnKey, args };
    }
    default:
      return refuse(`term form ${t.$} in an expression`);
  }
}

function ctor(k: string, xs: H[], env: Map<string, Ty>, want: Ty): Expr {
  if (k === 'Zero') return { k: 'nat', v: 0 };
  if (k === 'Succ') {
    const p = xs[0];
    if (p === undefined) refuse('Succ without a field');
    return { k: 'natbin', op: 'add', a: expr(p, env, NAT), b: { k: 'nat', v: 1 } };
  }
  if (k === 'U32') {
    if (want.k !== 'u32') refuse(`U32 where ${tyName(want)} is expected`);
    const lit = Bend.u32_from_term(Bend.Ctr(k, xs));
    if (lit === null) refuse('non-literal U32{Word(32n)} constructor (use U32 literals or U32.* ops)');
    return { k: 'u32', v: lit >>> 0 };
  }
  if (k === 'True' || k === 'False') return { k: 'bool', v: k === 'True' };
  if (k === 'Nil' || k === 'Con') {
    if (want.k !== 'list') refuse(`${k} where ${tyName(want)} is expected`);
    if (k === 'Nil') return { k: 'nil', el: want.el };
    const [h, tl] = xs.slice(xs.length - 2);
    if (h === undefined || tl === undefined) refuse('Con without fields');
    return { k: 'cons', el: want.el, h: expr(h, env, want.el), t: expr(tl, env, want) };
  }
  const c = compilerState.book.ctrs[k];
  if (c === undefined) refuse(`unknown constructor ${k}`);
  if (want.k !== 'adt' || want.name !== c.f) refuse(`${k} where ${tyName(want)} is expected`);
  const info = ctorInfoFor(k, want);
  const live = xs.slice(xs.length - info.fields.length);
  return {
    k: 'ctor',
    ty: want,
    ctor: k,
    args: live.map((x, i) => {
      const f = info.fields[i];
      if (f === undefined) return refuse(`field ${i} of ${k}`);
      return expr(x, env, f.ty);
    }),
  };
}

export function compileFn(k: string): Fn {
  const spec = compilerState.specialized.get(k);
  const origKey = spec?.origKey ?? k;
  const t = compilerState.book.tlds[origKey];
  if (t === undefined || t.$ !== 'Def' || t.v === null) return refuse(`${k} has no body`);
  const s = sig(k);
  if (s.ret === null) refuse(`${k} is a law, not a function`);
  const env = new Map<string, Ty>();
  for (const p of s.params) env.set(p.name, p.ty);
  // erased positions still take a binder in the spine
  const spine: H[] = [];
  let pi = 0;
  const erasedSet = new Set(s.erased);
  const total = s.params.length + s.erased.length + s.hyps.length;
  for (let i = 0; i < total; i++) {
    if (erasedSet.has(i)) {
      spine.push(spec?.erasedArgs.get(i) ?? mkVar('erased'));
    } else {
      const p = s.params[pi++];
      if (p === undefined) refuse(`parameter ${i} of ${k}`);
      spine.push(p.v);
    }
  }
  const before = new Set(compilerState.used);
  compilerState.used.clear();
  const body = compileSpine(t.v, spine, env, s.ret);
  const recursive = compilerState.used.has(k);
  for (const u of before) compilerState.used.add(u);
  return { name: k, params: s.params, ret: s.ret, body, recursive, tailRecursive: false };
}

// A law is proven when its def has a body the checker accepted and contains no
// hole (`?TODO`) directly or in any user proof def it reaches; otherwise it is
// an open claim: the driver still runs it, as a strong test, not a proof.
export function lawProven(k: string): boolean {
  return defIsProven(compilerState.book, k);
}

export function compileLaw(k: string): Law {
  const s = sig(k);
  if (s.claim === null) refuse(`${k} is not an equality or IsTrue law`);
  const env = new Map<string, Ty>();
  for (const p of s.params) env.set(p.name, p.ty);
  return {
    name: k,
    params: s.params,
    proven: lawProven(k),
    canonKey: lawDigest(k),
    hyps: s.hyps.map((h) => ({ a: expr(h.a, env, h.ty), b: expr(h.b, env, h.ty), ty: h.ty })),
    a: expr(s.claim.a, env, s.claim.ty),
    b: expr(s.claim.b, env, s.claim.ty),
    ty: s.claim.ty,
  };
}

// ---- lowering: the model's meaning at the target's cost ------------------------

// A Nat or Bool value of the IR's evaluator.
export type V = number | boolean;

export function evalNatBin(op: NatBinOp, a: number, b: number): number {
  switch (op) {
    case 'add':
      return a + b;
    case 'sub':
      return a > b ? a - b : 0;
    case 'mul':
      return a * b;
    case 'div':
      return b === 0 ? 0 : Math.floor(a / b);
    case 'mod':
      return b === 0 ? a : a % b;
    case 'min':
      return a < b ? a : b;
    case 'max':
      return a < b ? b : a;
    case 'bit_and':
      return Number(BigInt(a) & BigInt(b));
    case 'bit_or':
      return Number(BigInt(a) | BigInt(b));
    case 'bit_xor':
      return Number(BigInt(a) ^ BigInt(b));
    case 'shl':
      return a === 0 ? 0 : Number(BigInt(a) << BigInt(b));
    case 'shr':
      return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b));
    case 'pow': {
      if (b === 0 || a === 1) return 1;
      if (a === 0) return 0;
      if (b > 47) throw new Error('Nat past 2^48');
      const r = BigInt(a) ** BigInt(b);
      if (r >= 1n << 48n) throw new Error('Nat past 2^48');
      return Number(r);
    }
    case 'geom': {
      if (b === 0) return 0;
      if (a === 0) return 1;
      if (a === 1) return b;
      if (b > 48) throw new Error('Nat past 2^48');
      let acc = 1n;
      const base = BigInt(a);
      for (let i = 1; i < b; i++) {
        acc = acc * base + 1n;
        if (acc >= 1n << 48n) throw new Error('Nat past 2^48');
      }
      return Number(acc);
    }
  }
}

export function evalNatUn(op: NatUnOp, a: number): number {
  if (op === 'double') return a + a;
  if (op === 'tri') return a <= 1 ? 0 : Number((BigInt(a) * BigInt(a - 1)) / 2n);
  if (op === 'sum_sq') {
    if (a <= 1) return 0;
    if (a > 94519) throw new Error('Nat past 2^48');
    return Number((BigInt(a - 1) * BigInt(a) * BigInt(2 * a - 1)) / 6n);
  }
  if (op === 'tetra') {
    if (a <= 1) return 0;
    if (a > 119086) throw new Error('Nat past 2^48');
    return Number((BigInt(a - 1) * BigInt(a) * BigInt(a + 1)) / 6n);
  }
  if (op === 'prefix_xor') {
    if (a <= 0) return 0;
    const r = a % 4;
    return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a;
  }
  if (op === 'bit_len') {
    if (a === 0) return 0;
    let x = BigInt(a);
    let c = 0;
    while (x > 0n) {
      x >>= 1n;
      c += 1;
    }
    return c;
  }
  if (op === 'log2') {
    if (a <= 1) return 0;
    let x = BigInt(a);
    let c = 0;
    while (x > 1n) {
      x >>= 1n;
      c += 1;
    }
    return c;
  }
  if (op === 'popcount') {
    let x = BigInt(a);
    let c = 0;
    while (x !== 0n) {
      x &= x - 1n;
      c += 1;
    }
    return c;
  }
  if (a === 0) return op === 'ctz_z0' ? 0 : 64;
  let x = BigInt(a);
  let c = 0;
  while ((x & 1n) === 0n) {
    x >>= 1n;
    c += 1;
  }
  return c;
}

export function evalU32Bin(op: U32BinOp, a0: number, b0: number): number {
  const a = a0 >>> 0;
  const b = b0 >>> 0;
  switch (op) {
    case 'add':
      return (a + b) >>> 0;
    case 'sub':
      return (a - b) >>> 0;
    case 'mul':
      return Math.imul(a, b) >>> 0;
    case 'div':
      return b === 0 ? 0 : Math.floor(a / b) >>> 0;
    case 'mod':
      return b === 0 ? a : (a % b) >>> 0;
    case 'bit_and':
      return (a & b) >>> 0;
    case 'bit_or':
      return (a | b) >>> 0;
    case 'bit_xor':
      return (a ^ b) >>> 0;
    case 'min':
      return a < b ? a : b;
    case 'max':
      return a < b ? b : a;
  }
}

export function evalU32Un(op: U32UnOp, a0: number): number {
  const a = a0 >>> 0;
  switch (op) {
    case 'inc':
      return (a + 1) >>> 0;
    case 'not':
      return ~a >>> 0;
    case 'shl1':
      return (a << 1) >>> 0;
    case 'shr1':
      return a >>> 1;
  }
}

export function evalU32Shift(op: U32ShiftOp, a0: number, n: number): number {
  const a = a0 >>> 0;
  if (n >= 32) return 0;
  return op === 'shl' ? (a << n) >>> 0 : a >>> n;
}

export function evalU32ToNat(op: U32ToNatOp, a0: number): number {
  const a = a0 >>> 0;
  if (op === 'to_nat') return a;
  if (op === 'log2') return a === 0 ? 0 : 31 - Math.clz32(a);
  if (op === 'popcount') {
    let x = a;
    x = (x - ((x >>> 1) & 0x55555555)) >>> 0;
    x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0;
    return Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24;
  }
  return a === 0 ? 32 : 31 - Math.clz32((a & (-a | 0)) >>> 0);
}

export function evalU32FromNat(n: number): number {
  return n >>> 0;
}

export function holds(op: Rel, a: number, b: number): boolean {
  switch (op) {
    case '==':
      return a === b;
    case '!=':
      return a !== b;
    case '<=':
      return a <= b;
    case '<':
      return a < b;
    case '>=':
      return a >= b;
    case '>':
      return a > b;
  }
}

// Evaluates a def over Nat and Bool, the reference a lowering is checked against.
export function evalFn(fns: ReadonlyMap<string, Fn>, f: Fn, args: readonly V[]): V {
  const env = new Map<string, V>();
  f.params.forEach((p, i) => {
    const a = args[i];
    if (a !== undefined) env.set(p.name, a);
  });
  return evalStmt(fns, f.body, env);
}

export function evalStmt(fns: ReadonlyMap<string, Fn>, s: Stmt, env: Map<string, V>): V {
  switch (s.k) {
    case 'ret':
      return evalExpr(fns, s.e, env);
    case 'let':
      return evalStmt(fns, s.body, new Map(env).set(s.n, evalExpr(fns, s.e, env)));
    case 'unreachable':
      throw new Error('evaluated an unreachable arm');
    case 'match': {
      const v = env.get(s.scrut);
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const take = (a: Arm | undefined, bound: V[]): V => {
        if (a === undefined) {
          if (s.dflt === null) throw new Error(`no arm for ${s.scrut}`);
          return evalStmt(fns, s.dflt, env);
        }
        const env2 = new Map(env);
        a.binds.forEach((b, i) => {
          const x = bound[i];
          if (x !== undefined) env2.set(b.n, x);
        });
        return evalStmt(fns, a.body, env2);
      };
      if (typeof v === 'number') return v === 0 ? take(arm('Zero'), []) : take(arm('Succ'), [v - 1]);
      if (typeof v === 'boolean') return take(arm(v ? 'True' : 'False'), []);
      throw new Error(`unbound scrutinee ${s.scrut}`);
    }
  }
}

export function evalExpr(fns: ReadonlyMap<string, Fn>, e: Expr, env: Map<string, V>): V {
  const nat = (x: Expr): number => {
    const v = evalExpr(fns, x, env);
    if (typeof v !== 'number') throw new Error('a Bool where a Nat is expected');
    return v;
  };
  switch (e.k) {
    case 'var': {
      const v = env.get(e.n);
      if (v === undefined) throw new Error(`unbound ${e.n}`);
      return v;
    }
    case 'nat':
      return e.v;
    case 'u32':
      return e.v >>> 0;
    case 'bool':
      return e.v;
    case 'natbin':
      return evalNatBin(e.op, nat(e.a), nat(e.b));
    case 'natun':
      return evalNatUn(e.op, nat(e.a));
    case 'u32bin':
      return evalU32Bin(e.op, nat(e.a), nat(e.b));
    case 'u32un':
      return evalU32Un(e.op, nat(e.a));
    case 'u32shift':
      return evalU32Shift(e.op, nat(e.a), nat(e.b));
    case 'u32tonat':
      return evalU32ToNat(e.op, nat(e.a));
    case 'u32fromnat':
      return evalU32FromNat(nat(e.a));
    case 'booltonat': {
      const bv = evalExpr(fns, e.a, env);
      if (typeof bv !== 'boolean') throw new Error('a Nat where a Bool is expected');
      return bv ? 1 : 0;
    }
    case 'cmp':
      return e.ty === 'u32' ? holds(e.op, nat(e.a) >>> 0, nat(e.b) >>> 0) : holds(e.op, nat(e.a), nat(e.b));
    case 'call': {
      const f = fns.get(e.f);
      if (f === undefined) throw new Error(`no def ${e.f}`);
      return evalFn(
        fns,
        f,
        e.args.map((a) => evalExpr(fns, a, env)),
      );
    }
    case 'append':
    case 'nil':
    case 'cons':
    case 'ctor':
      throw new Error(`${e.k} is outside the Nat/Bool evaluator`);
  }
}

// Verify used Base Nat.* intrinsics directly against their Bend recursive definitions.
function bendToNat(t0: H, limit = 100000): number {
  let acc = 0;
  let cur = Bend.term_wnf(compilerState.book, t0);
  while (acc < limit) {
    if (cur.$ === 'Lit' && cur.k === 'Nat') return acc + cur.v;
    if (cur.$ === 'Ctr' && cur.k === 'Zero') return acc;
    if (cur.$ === 'Ctr' && cur.k === 'Succ' && cur.x[0] !== undefined) {
      acc += 1;
      cur = Bend.term_wnf(compilerState.book, cur.x[0]);
      continue;
    }
    throw new Error(`expected Nat value, got ${cur.$}`);
  }
  throw new Error('Nat evaluation limit exceeded');
}

function bendToBool(t0: H): boolean {
  const cur = Bend.term_wnf(compilerState.book, t0);
  if (cur.$ === 'Ctr' && cur.k === 'True') return true;
  if (cur.$ === 'Ctr' && cur.k === 'False') return false;
  throw new Error(`expected Bool value, got ${cur.$}`);
}

function bendToU32(t0: H): number {
  const cur = Bend.term_wnf(compilerState.book, t0);
  if (cur.$ === 'Lit' && cur.k === 'U32') return cur.v >>> 0;
  if (cur.$ !== 'Ctr' || cur.k !== 'U32' || cur.x[0] === undefined) {
    throw new Error(`expected U32 value, got ${cur.$}`);
  }
  let n = 0;
  let i = 0;
  let w = Bend.term_wnf(compilerState.book, cur.x[0]);
  while (w.$ === 'Ctr' && w.k === 'WCon' && w.x[0] !== undefined && w.x[1] !== undefined) {
    const b = Bend.term_wnf(compilerState.book, w.x[0]);
    if (b.$ !== 'Ctr' || (b.k !== 'True' && b.k !== 'False')) {
      throw new Error(`expected Bool bit in Word(32n), got ${b.$}`);
    }
    if (b.k === 'True') n += 2 ** i;
    i += 1;
    w = Bend.term_wnf(compilerState.book, w.x[1]);
  }
  if (i !== 32 || w.$ !== 'Ctr' || w.k !== 'WNil') {
    throw new Error(`expected 32-bit Word, got ${i} bits ending in ${w.$}`);
  }
  return n >>> 0;
}

export function verifyUsedBaseNatIntrinsics(): void {
  const boundary: readonly [number, number][] = [
    [0, 0],
    [0, 1],
    [1, 0],
    [1, 1],
    [0, 5],
    [5, 0],
    [7, 3],
    [6, 3],
    [3, 7],
    [12, 4],
    [13, 5],
  ];
  const sample: [number, number][] = [...boundary, ...pairs(202601n, 24, 14n)];
  const unSample = [0, 1, 2, 3, 5, 12, 13, 25];
  for (const k of compilerState.usedBaseNat) {
    if (compilerState.book.tlds[k] === undefined) continue;
    const binOp = BASE_NAT_BIN.get(k);
    if (binOp !== undefined) {
      for (const [u, v] of sample) {
        const got = bendToNat(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)), Bend.Lit('Nat', v)));
        const want = evalNatBin(binOp, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const unOp = BASE_NAT_UN.get(k);
    if (unOp !== undefined) {
      for (const u of unSample) {
        const got = bendToNat(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)));
        const want = evalNatUn(unOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const rel = BASE_NAT_CMP.get(k);
    if (rel !== undefined) {
      for (const [u, v] of sample) {
        const got = bendToBool(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)), Bend.Lit('Nat', v)));
        const want = holds(rel, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
    }
  }
}

export function verifyUsedBaseU32Intrinsics(): void {
  if (compilerState.usedBaseU32.size === 0) return;
  const words = [0, 1, 31, 32, 33, 0x7fffffff, 0x80000000, 0xffffffff] as const;
  const binPairs: readonly [number, number][] = [
    [0, 0],
    [0, 1],
    [1, 0],
    [1, 1],
    [0, 0xffffffff],
    [0xffffffff, 0],
    [0xffffffff, 1],
    [0x7fffffff, 1],
    [0x7fffffff, 0x80000000],
    [0x80000000, 0x80000000],
    [0xffffffff, 0xffffffff],
    [33, 31],
    [31, 33],
    [0x80000000, 32],
  ];
  const shifts = [0, 1, 31, 32, 33] as const;
  const smallNats = [0, 1, 2, 7, 31, 32, 33, 255] as const;
  for (const k of compilerState.usedBaseU32) {
    if (compilerState.book.tlds[k] === undefined) continue;
    const binOp = BASE_U32_BIN.get(k);
    if (binOp !== undefined) {
      for (const [u, v] of binPairs) {
        const got = bendToU32(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('U32', v)));
        const want = evalU32Bin(binOp, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const unOp = BASE_U32_UN.get(k);
    if (unOp !== undefined) {
      for (const u of words) {
        const got = bendToU32(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = evalU32Un(unOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const shiftOp = BASE_U32_SHIFT.get(k);
    if (shiftOp !== undefined) {
      for (const u of [0, 1, 0x7fffffff, 0x80000000, 0xffffffff]) {
        for (const n of shifts) {
          const got = bendToU32(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('Nat', n)));
          const want = evalU32Shift(shiftOp, u, n);
          if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${n}) evaluated to ${got}, expected ${want}`);
        }
      }
      continue;
    }
    const rel = BASE_U32_CMP.get(k);
    if (rel !== undefined) {
      for (const [u, v] of binPairs) {
        const got = bendToBool(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('U32', v)));
        const want = holds(rel, u >>> 0, v >>> 0);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const toNatOp = BASE_U32_TO_NAT.get(k);
    if (toNatOp !== undefined) {
      const sampleWords = toNatOp === 'to_nat' ? smallNats : words;
      for (const u of sampleWords) {
        const got = bendToNat(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = evalU32ToNat(toNatOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.from_nat') {
      for (const n of smallNats) {
        const got = bendToU32(Bend.App(Bend.Ref(k), Bend.Lit('Nat', n)));
        const want = evalU32FromNat(n);
        if (got !== want) refuse(`Base intrinsic ${k}(${n}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.is_zero') {
      for (const u of words) {
        const got = bendToBool(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = u >>> 0 === 0;
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.is_even') {
      for (const u of words) {
        const got = bendToBool(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = ((u >>> 0) & 1) === 0;
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.clamp') {
      const triples: readonly [number, number, number][] = [
        [0, 5, 10],
        [7, 5, 10],
        [15, 5, 10],
        [0xffffffff, 0, 0x80000000],
      ];
      for (const [x, lo, hi] of triples) {
        const got = bendToU32(
          Bend.App(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', x)), Bend.Lit('U32', lo)), Bend.Lit('U32', hi)),
        );
        const want = evalU32Bin('min', evalU32Bin('max', x, lo), hi);
        if (got !== want) refuse(`Base intrinsic ${k}(${x}, ${lo}, ${hi}) evaluated to ${got}, expected ${want}`);
      }
    }
  }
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
