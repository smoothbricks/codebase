// bend-emit: emits Rust, Go, Goose and TypeScript from a CHECKED Bend book.
//
// Input is Bend's own elaborated core (bend2/bend.ts `Book`, `HTerm`: the terms
// the checker accepted), never the surface text: a def is a lambda spine whose
// pattern matches are `Mat` chains, constructors are `Ctr`, calls are `App` of
// `Ref`. Proof terms are erased: laws become executable conformance checks, the
// proofs themselves are not emitted. Each target also gets a generated driver
// that runs every law over a corpus enumerated from the law's parameter types.
//
// Supported fragment (refused by name otherwise): first-order defs over Nat,
// Bool, List<T> and monomorphized first-order user/Base ADTs (including
// Maybe<T>, Result<E, A>, Either<A, B>, Pair/Sigma); no closures, no templates,
// no lets. Laws accept equality ({a == b : T}) and IsTrue(p) predicates in both
// hypotheses and claims.
//
// Lowerings keep the emitted code's cost the model's, not its unary encoding's
// (see `lower`): structural/Base Nat relations and arithmetic/bitwise ops are
// lowered after verification against the Bend recursive model on boundary and
// seeded inputs; repeated calls in a return expression are let-bound once; and
// self-tail-recursive defs lower to iterative loops in Rust, TS and Go.

import { readFileSync } from 'node:fs';
import { basename } from 'node:path';
import * as Bend from '../vendor/bend2/bend.js';
import { blake3Hex } from './blake3.js';
import { type CompileBitcodeOptions, compileCToBitcode, type CU32Op, emitC11, resolveCPrefix } from './c-emit.js';
import {
  defIsProven,
  generateSkeletons,
  isProofDef,
  type SkeletonDef,
  type SkeletonLeafCounts,
  type SkeletonOptions,
  type SkeletonResult,
} from './skeleton.js';

export type { CompileBitcodeOptions, SkeletonDef, SkeletonLeafCounts, SkeletonOptions, SkeletonResult };
export { compileCToBitcode };

type H = Bend.HTerm;

export const BEND_REVISION = '38103b3d46425026eff2d16bef93684967bee992';

// ---- types -----------------------------------------------------------------

type AdtTy = { k: 'adt'; name: string; args: Ty[] };
type Ty = { k: 'nat' } | { k: 'u32' } | { k: 'bool' } | { k: 'list'; el: Ty } | AdtTy;

const NAT: Ty = { k: 'nat' };
const U32: Ty = { k: 'u32' };
const BOOL: Ty = { k: 'bool' };

function id(k: string): string {
  const out = k.replace(/[^A-Za-z0-9_]/g, '_');
  if (/^[0-9]/.test(out)) {
    refuse(`emitted identifier for ${k} (${out}) starts with a digit`);
  }
  return out;
}

function sameTy(a: Ty, b: Ty): boolean {
  if (a.k !== b.k) return false;
  if (a.k === 'list' && b.k === 'list') return sameTy(a.el, b.el);
  if (a.k === 'adt' && b.k === 'adt') {
    return (
      a.name === b.name &&
      a.args.length === b.args.length &&
      a.args.every((x, i) => {
        const y = b.args[i];
        return y !== undefined && sameTy(x, y);
      })
    );
  }
  return true;
}

function showRawTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'Nat';
    case 'u32':
      return 'U32';
    case 'bool':
      return 'Bool';
    case 'list':
      return `List<${showRawTy(t.el)}>`;
    case 'adt':
      return t.args.length === 0 ? t.name : `${t.name}<${t.args.map(showRawTy).join(', ')}>`;
  }
}

function tyName(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'Nat';
    case 'u32':
      return 'U32';
    case 'bool':
      return 'Bool';
    case 'list':
      return `List${tyName(t.el)}`;
    case 'adt':
      return t.args.length === 0 ? id(t.name) : `${id(t.name)}_${t.args.map(tyName).join('_')}`;
  }
}

class Refused extends Error {}

function refuse(what: string): never {
  throw new Refused(`bend-emit refuses: ${what}`);
}

function tyOf(t0: H): Ty {
  let t = Bend.term_force(t0);
  if (t.$ === 'App' || (t.$ === 'Ref' && BOOK.tlds[t.k]?.$ === 'Def')) {
    t = Bend.term_wnf(BOOK, t);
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

function named(k: string, args: H[]): Ty {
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
  const adtDef = BOOK.tlds[k];
  if (adtDef === undefined || adtDef.$ !== 'ADT') refuse(`${k} is not a datatype`);
  if (adtDef.n === 0) return { k: 'adt', name: k, args: [] };
  if (args.length < adtDef.n) refuse(`${k} missing type arguments`);
  const tyArgs = args.slice(adtDef.g, adtDef.n).map(tyOf);
  return { k: 'adt', name: k, args: tyArgs };
}

function tyToTerm(t: Ty): H {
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
      const adtDef = BOOK.tlds[t.name];
      if (adtDef === undefined || adtDef.$ !== 'ADT') refuse(`${t.name} is not a datatype`);
      const quants: H[] = Array.from({ length: adtDef.g }, () => Bend.Qua(Bend.Many()));
      return Bend.ADT(t.name, [...quants, ...t.args.map(tyToTerm)]);
    }
  }
}

// ---- signatures --------------------------------------------------------------

type Param = { name: string; rawName: string; ty: Ty; v: H };
type Hyp = { a: H; b: H; ty: Ty };
type Sig = { params: Param[]; erased: number[]; hyps: Hyp[]; ret: Ty | null; claim: Hyp | null };

let fresh = 0;
function mkVar(k: string): H {
  const name = `${k.replace(/[^A-Za-z0-9_]/g, '_')}_${String(fresh++)}`;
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
  const def = BOOK.tlds[h.k];
  if (def === undefined || def.$ !== 'Def') return null;
  const bare = h.k.includes(':') ? h.k.slice(h.k.indexOf(':') + 1) : h.k;
  if (def.v !== null) {
    const onTrue = Bend.term_wnf(BOOK, Bend.App(Bend.Ref(h.k), Bend.Ctr('True', [])));
    const onFalse = Bend.term_wnf(BOOK, Bend.App(Bend.Ref(h.k), Bend.Ctr('False', [])));
    if (isUnitOrEmpty(onTrue, 'Unit') && isUnitOrEmpty(onFalse, 'Empty')) return args[0];
    return null;
  }
  if (bare === 'IsTrue') return args[0];
  return null;
}

function sigOf(T0: H, erasedArgs?: ReadonlyMap<number, H>): Sig {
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

function canonicalTerm(t0: H, depth: number, deps?: TermDeps): unknown {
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
      const ctorDef = BOOK.ctrs[t.k];
      if (ctorDef !== undefined) deps?.adts.add(ctorDef.f);
      return ['Ctr', t.k, t.x.map((x) => canonicalTerm(x, depth, deps))];
    }
    case 'Lit':
      if (t.k === 'Nat' || t.k === 'U32') deps?.adts.add(t.k);
      return ['Lit', t.k, t.v];
    case 'Mat': {
      const ctorDef = BOOK.ctrs[t.k];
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

function lawDigest(k: string): string {
  const t = BOOK.tlds[k];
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

interface ClosureDigests {
  readonly rootClosureDigest: (fnName: string) => string;
  readonly lawClosureDigest: (lawName: string) => string;
}

// Compute canonical BLAKE3 implementation closure digests once over the checked book's
// reachable defs (types + values), ADTs (constructor order + field layouts), and
// intrinsic semantics, hashing recursive SCCs as deterministic sorted units.
function computeClosureDigests(seedDefs: readonly string[], lawNames: readonly string[]): ClosureDigests {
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
    const orig = SPECIALIZED.get(fn)?.origKey ?? fn;
    enqueueDef(orig);
  }
  for (const lawName of lawNames) {
    const tld = BOOK.tlds[lawName];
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
      const tld = BOOK.tlds[name];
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
      const tld = BOOK.tlds[name];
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
    const spec = SPECIALIZED.get(fnName);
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

type CtorField = { name: string; ty: Ty };
type CtorInfo = { adt: AdtTy; name: string; fields: CtorField[] };

const EMPTY_BOOK = Bend.book_nil();
let BOOK = EMPTY_BOOK;

function ctorInfoFor(k: string, adtTy: AdtTy): CtorInfo {
  const c = BOOK.ctrs[k];
  if (c === undefined) refuse(`unknown constructor ${k}`);
  const adtDef = BOOK.tlds[adtTy.name];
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

function adtCtors(adtTy: AdtTy): CtorInfo[] {
  const t = BOOK.tlds[adtTy.name];
  if (t === undefined || t.$ !== 'ADT') return refuse(`${adtTy.name} is not a datatype`);
  return t.c.map((c) => ctorInfoFor(c.k, adtTy));
}

function ctorFieldsForScrut(k: string, scrut: Ty): CtorField[] {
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

type Rel = '==' | '!=' | '<=' | '<' | '>=' | '>';
type NatBinOp =
  | 'add'
  | 'sub'
  | 'mul'
  | 'div'
  | 'mod'
  | 'min'
  | 'max'
  | 'bit_and'
  | 'bit_or'
  | 'bit_xor'
  | 'shl'
  | 'shr'
  | 'pow'
  | 'geom';
type NatUnOp =
  'double' | 'tri' | 'sum_sq' | 'tetra' | 'prefix_xor' | 'popcount' | 'ctz_z0' | 'ctz_z64' | 'bit_len' | 'log2';
type U32BinOp = 'add' | 'sub' | 'mul' | 'div' | 'mod' | 'bit_and' | 'bit_or' | 'bit_xor' | 'min' | 'max';
type U32UnOp = 'inc' | 'not' | 'shl1' | 'shr1';
type U32ShiftOp = 'shl' | 'shr';
type U32ToNatOp = 'to_nat' | 'popcount' | 'ctz' | 'log2';
type U32Op = CU32Op;

type Expr =
  | { k: 'var'; n: string; ty: Ty }
  | { k: 'nat'; v: number }
  | { k: 'u32'; v: number }
  | { k: 'bool'; v: boolean }
  | { k: 'natbin'; op: NatBinOp; a: Expr; b: Expr }
  | { k: 'natun'; op: NatUnOp; a: Expr }
  | { k: 'u32bin'; op: U32BinOp; a: Expr; b: Expr }
  | { k: 'u32un'; op: U32UnOp; a: Expr }
  | { k: 'u32shift'; op: U32ShiftOp; a: Expr; b: Expr }
  | { k: 'u32tonat'; op: U32ToNatOp; a: Expr }
  | { k: 'u32fromnat'; a: Expr }
  | { k: 'booltonat'; a: Expr }
  | { k: 'cmp'; op: Rel; ty: 'nat' | 'u32'; a: Expr; b: Expr }
  | { k: 'append'; el: Ty; a: Expr; b: Expr }
  | { k: 'nil'; el: Ty }
  | { k: 'cons'; el: Ty; h: Expr; t: Expr }
  | { k: 'ctor'; ty: AdtTy; ctor: string; args: Expr[] }
  | { k: 'call'; f: string; args: Expr[] };

type Arm = { ctor: string; binds: { n: string; ty: Ty }[]; body: Stmt };
type Stmt =
  | { k: 'ret'; e: Expr }
  | { k: 'let'; n: string; ty: Ty; e: Expr; body: Stmt }
  | { k: 'unreachable' }
  | { k: 'match'; scrut: string; ty: Ty; arms: Arm[]; dflt: Stmt | null };

type RecordFieldStepOp =
  | { readonly k: 'id' }
  | { readonly k: 'cons'; readonly elem: Expr }
  | { readonly k: 'add'; readonly delta: Expr; readonly scalarKind: 'nat' | 'u32' };

type RecordTrmcWrapperDef = {
  readonly recIdx: number;
  readonly params: readonly Param[];
  readonly updates: readonly RecordFieldStepOp[];
};

type RecordTrmcListField = { readonly idx: number; readonly name: string; readonly elTy: Ty };
type RecordTrmcAddField = {
  readonly idx: number;
  readonly name: string;
  readonly ty: Ty;
  readonly scalarKind: 'nat' | 'u32';
};

type RecordTrmcSpec = {
  readonly adt: AdtTy;
  readonly ctor: string;
  readonly fields: readonly { readonly name: string; readonly ty: Ty }[];
  readonly listFields: readonly RecordTrmcListField[];
  readonly addFields: readonly RecordTrmcAddField[];
  readonly projMap: ReadonlyMap<string, number>;
  readonly wrappers: ReadonlyMap<string, RecordTrmcWrapperDef>;
};

type RightFoldCapturedArg = { readonly argIdx: number; readonly ty: Ty };
type RightFoldSpec =
  | {
      readonly k: 'call';
      readonly stepFn: string;
      readonly totalArity: number;
      readonly recIdx: number;
      readonly captured: readonly RightFoldCapturedArg[];
    }
  | {
      readonly k: 'bin';
      readonly binKind: 'natbin';
      readonly op: NatBinOp;
      readonly recIdx: 0 | 1;
      readonly captured: readonly [RightFoldCapturedArg];
    }
  | {
      readonly k: 'bin';
      readonly binKind: 'u32bin';
      readonly op: U32BinOp;
      readonly recIdx: 0 | 1;
      readonly captured: readonly [RightFoldCapturedArg];
    };

type OptionTrmcSpec = {
  readonly adt: AdtTy;
  readonly noneCtor: string;
  readonly someCtor: string;
  readonly someFieldName: string;
  readonly elTy: Ty;
  readonly wrappers: ReadonlyMap<string, { readonly elemIdx: number; readonly recIdx: number }>;
};

type Fn = {
  name: string;
  params: Param[];
  ret: Ty;
  body: Stmt;
  recursive: boolean;
  tailRecursive: boolean;
  trmc?: boolean;
  recordTrmc?: RecordTrmcSpec;
  optionTrmc?: OptionTrmcSpec;
  rightFold?: RightFoldSpec;
  additiveAcc?: { name: string; rawName: string; ty: Ty; init?: number };
  gooseBody?: Stmt;
};

type Law = {
  name: string;
  params: Param[];
  hyps: { a: Expr; b: Expr; ty: Ty }[];
  a: Expr;
  b: Expr;
  ty: Ty;
  proven: boolean;
  digest: string;
};

type SpecEntry = { origKey: string; erasedArgs: Map<number, H>; tyArgs: Ty[]; sig: Sig };

const SIGS = new Map<string, Sig>();
const SPECIALIZED = new Map<string, SpecEntry>();
const USED_BASE_NAT = new Set<string>();
const USED_BASE_U32 = new Set<string>();

function sig(k: string): Sig {
  const spec = SPECIALIZED.get(k);
  if (spec !== undefined) return spec.sig;
  const s = SIGS.get(k);
  if (s !== undefined) return s;
  const t = BOOK.tlds[k];
  if (t === undefined || t.$ !== 'Def') return refuse(`${k} is not a def`);
  const r = sigOf(t.T);
  SIGS.set(k, r);
  return r;
}

// Checks whether a Def has erased Quant/Type binders and specializes it at the call site.
function resolveCall(k: string, all: H[]): { fnKey: string; s: Sig } {
  const t = BOOK.tlds[k];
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
  const existing = SPECIALIZED.get(fnKey);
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
  if (suffix.length > 0 && BOOK.tlds[fnKey] !== undefined) {
    const curDesc = `${k}<${tyArgs.map(showRawTy).join(', ')}>`;
    refuse(`emitted specialization collision: ${curDesc} and ${fnKey} both map to ${id(fnKey)}`);
  }
  const s = sigOf(t.T, erasedArgs);
  SPECIALIZED.set(fnKey, { origKey: k, erasedArgs, tyArgs, sig: s });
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

const INTRINSIC = new Set([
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
  if (t.$ === 'Efq') return { k: 'unreachable' };
  let e: H = t;
  for (const a of args) e = Bend.App(e, a);
  return { k: 'ret', e: expr(e, env, ret) };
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
      return expr(t.x, env, want);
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
        USED_BASE_NAT.add(h.k);
        return { k: 'natbin', op: natOp, a: expr(x, env, NAT), b: expr(y, env, NAT) };
      }
      const natUn = BASE_NAT_UN.get(h.k);
      if (natUn !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        USED_BASE_NAT.add(h.k);
        return { k: 'natun', op: natUn, a: expr(x, env, NAT) };
      }
      const natCmp = BASE_NAT_CMP.get(h.k);
      if (natCmp !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        USED_BASE_NAT.add(h.k);
        return { k: 'cmp', op: natCmp, ty: 'nat', a: expr(x, env, NAT), b: expr(y, env, NAT) };
      }
      const u32Bin = BASE_U32_BIN.get(h.k);
      if (u32Bin !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        USED_BASE_U32.add(h.k);
        return { k: 'u32bin', op: u32Bin, a: expr(x, env, U32), b: expr(y, env, U32) };
      }
      const u32Un = BASE_U32_UN.get(h.k);
      if (u32Un !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        USED_BASE_U32.add(h.k);
        return { k: 'u32un', op: u32Un, a: expr(x, env, U32) };
      }
      const u32Shift = BASE_U32_SHIFT.get(h.k);
      if (u32Shift !== undefined) {
        const [x, n] = all;
        if (x === undefined || n === undefined) refuse(`${h.k} arity`);
        USED_BASE_U32.add(h.k);
        return { k: 'u32shift', op: u32Shift, a: expr(x, env, U32), b: expr(n, env, NAT) };
      }
      const u32Cmp = BASE_U32_CMP.get(h.k);
      if (u32Cmp !== undefined) {
        const [x, y] = all;
        if (x === undefined || y === undefined) refuse(`${h.k} arity`);
        USED_BASE_U32.add(h.k);
        return { k: 'cmp', op: u32Cmp, ty: 'u32', a: expr(x, env, U32), b: expr(y, env, U32) };
      }
      const u32ToNat = BASE_U32_TO_NAT.get(h.k);
      if (u32ToNat !== undefined) {
        const [x] = all;
        if (x === undefined) refuse(`${h.k} arity`);
        USED_BASE_U32.add(h.k);
        return { k: 'u32tonat', op: u32ToNat, a: expr(x, env, U32) };
      }
      if (h.k === 'U32.from_nat') {
        const [x] = all;
        if (x === undefined) refuse('U32.from_nat arity');
        USED_BASE_U32.add(h.k);
        return { k: 'u32fromnat', a: expr(x, env, NAT) };
      }
      if (h.k === 'U32.is_zero') {
        const [x] = all;
        if (x === undefined) refuse('U32.is_zero arity');
        USED_BASE_U32.add(h.k);
        return { k: 'cmp', op: '==', ty: 'u32', a: expr(x, env, U32), b: { k: 'u32', v: 0 } };
      }
      if (h.k === 'U32.is_even') {
        const [x] = all;
        if (x === undefined) refuse('U32.is_even arity');
        USED_BASE_U32.add(h.k);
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
        USED_BASE_U32.add(h.k);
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
      USED.add(fnKey);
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
  const c = BOOK.ctrs[k];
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

const USED = new Set<string>();

function compileFn(k: string): Fn {
  const spec = SPECIALIZED.get(k);
  const origKey = spec?.origKey ?? k;
  const t = BOOK.tlds[origKey];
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
  const before = new Set(USED);
  USED.clear();
  const body = compileSpine(t.v, spine, env, s.ret);
  const recursive = USED.has(k);
  for (const u of before) USED.add(u);
  return { name: k, params: s.params, ret: s.ret, body, recursive, tailRecursive: false };
}

// A law is proven when its def has a body the checker accepted and contains no
// hole (`?TODO`) directly or in any user proof def it reaches; otherwise it is
// an open claim: the driver still runs it, as a strong test, not a proof.
function lawProven(k: string): boolean {
  return defIsProven(BOOK, k);
}

function compileLaw(k: string): Law {
  const s = sig(k);
  if (s.claim === null) refuse(`${k} is not an equality or IsTrue law`);
  const env = new Map<string, Ty>();
  for (const p of s.params) env.set(p.name, p.ty);
  return {
    name: k,
    params: s.params,
    proven: lawProven(k),
    digest: lawDigest(k),
    hyps: s.hyps.map((h) => ({ a: expr(h.a, env, h.ty), b: expr(h.b, env, h.ty), ty: h.ty })),
    a: expr(s.claim.a, env, s.claim.ty),
    b: expr(s.claim.b, env, s.claim.ty),
    ty: s.claim.ty,
  };
}

// ---- lowering: the model's meaning at the target's cost ------------------------

// A Nat or Bool value of the IR's evaluator.
type V = number | boolean;

function evalNatBin(op: NatBinOp, a: number, b: number): number {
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

function evalNatUn(op: NatUnOp, a: number): number {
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

function evalU32Bin(op: U32BinOp, a0: number, b0: number): number {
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

function evalU32Un(op: U32UnOp, a0: number): number {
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

function evalU32Shift(op: U32ShiftOp, a0: number, n: number): number {
  const a = a0 >>> 0;
  if (n >= 32) return 0;
  return op === 'shl' ? (a << n) >>> 0 : a >>> n;
}

function evalU32ToNat(op: U32ToNatOp, a0: number): number {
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

function evalU32FromNat(n: number): number {
  return n >>> 0;
}

function holds(op: Rel, a: number, b: number): boolean {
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
function evalFn(fns: ReadonlyMap<string, Fn>, f: Fn, args: readonly V[]): V {
  const env = new Map<string, V>();
  f.params.forEach((p, i) => {
    const a = args[i];
    if (a !== undefined) env.set(p.name, a);
  });
  return evalStmt(fns, f.body, env);
}

function evalStmt(fns: ReadonlyMap<string, Fn>, s: Stmt, env: Map<string, V>): V {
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

function evalExpr(fns: ReadonlyMap<string, Fn>, e: Expr, env: Map<string, V>): V {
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
  let cur = Bend.term_wnf(BOOK, t0);
  while (acc < limit) {
    if (cur.$ === 'Lit' && cur.k === 'Nat') return acc + cur.v;
    if (cur.$ === 'Ctr' && cur.k === 'Zero') return acc;
    if (cur.$ === 'Ctr' && cur.k === 'Succ' && cur.x[0] !== undefined) {
      acc += 1;
      cur = Bend.term_wnf(BOOK, cur.x[0]);
      continue;
    }
    throw new Error(`expected Nat value, got ${cur.$}`);
  }
  throw new Error('Nat evaluation limit exceeded');
}

function bendToBool(t0: H): boolean {
  const cur = Bend.term_wnf(BOOK, t0);
  if (cur.$ === 'Ctr' && cur.k === 'True') return true;
  if (cur.$ === 'Ctr' && cur.k === 'False') return false;
  throw new Error(`expected Bool value, got ${cur.$}`);
}

function bendToU32(t0: H): number {
  const cur = Bend.term_wnf(BOOK, t0);
  if (cur.$ === 'Lit' && cur.k === 'U32') return cur.v >>> 0;
  if (cur.$ !== 'Ctr' || cur.k !== 'U32' || cur.x[0] === undefined) {
    throw new Error(`expected U32 value, got ${cur.$}`);
  }
  let n = 0;
  let i = 0;
  let w = Bend.term_wnf(BOOK, cur.x[0]);
  while (w.$ === 'Ctr' && w.k === 'WCon' && w.x[0] !== undefined && w.x[1] !== undefined) {
    const b = Bend.term_wnf(BOOK, w.x[0]);
    if (b.$ !== 'Ctr' || (b.k !== 'True' && b.k !== 'False')) {
      throw new Error(`expected Bool bit in Word(32n), got ${b.$}`);
    }
    if (b.k === 'True') n += 2 ** i;
    i += 1;
    w = Bend.term_wnf(BOOK, w.x[1]);
  }
  if (i !== 32 || w.$ !== 'Ctr' || w.k !== 'WNil') {
    throw new Error(`expected 32-bit Word, got ${i} bits ending in ${w.$}`);
  }
  return n >>> 0;
}

function verifyUsedBaseNatIntrinsics(): void {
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
  for (const k of USED_BASE_NAT) {
    if (BOOK.tlds[k] === undefined) continue;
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

function verifyUsedBaseU32Intrinsics(): void {
  if (USED_BASE_U32.size === 0) return;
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
  for (const k of USED_BASE_U32) {
    if (BOOK.tlds[k] === undefined) continue;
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

const MAX_SAFE_NAT = 281474976710655; // 2^48 - 1

function evalConstNatExpr(e: Expr | undefined): number | null {
  if (e === undefined) return null;
  if (e.k === 'nat') return e.v;
  if (e.k === 'natbin' && e.op === 'add') {
    const la = evalConstNatExpr(e.a);
    const lb = evalConstNatExpr(e.b);
    if (la !== null && lb !== null && la + lb <= MAX_SAFE_NAT) return la + lb;
  }
  return null;
}

function extractPlusConst(e: Expr): { readonly base: Expr; readonly offset: number } | null {
  if (e.k === 'natbin' && e.op === 'add') {
    const ca = evalConstNatExpr(e.a);
    if (ca !== null) {
      const inner = extractPlusConst(e.b);
      if (inner !== null && inner.offset + ca <= MAX_SAFE_NAT) {
        return { base: inner.base, offset: inner.offset + ca };
      }
      return null;
    }
    const cb = evalConstNatExpr(e.b);
    if (cb !== null) {
      const inner = extractPlusConst(e.a);
      if (inner !== null && inner.offset + cb <= MAX_SAFE_NAT) {
        return { base: inner.base, offset: inner.offset + cb };
      }
      return null;
    }
  }
  return { base: e, offset: 0 };
}

function exprEqualsVarPlusConst(e: Expr | undefined, varName: string, offset: number): boolean {
  if (e === undefined) return false;
  const pc = extractPlusConst(e);
  return pc !== null && pc.offset === offset && pc.base.k === 'var' && pc.base.n === varName;
}

function isExhaustiveNatMatch(s: Stmt | undefined): boolean {
  if (s?.k !== 'match' || s.ty.k !== 'nat') return false;
  if (s.dflt === null) return true;
  let hasZ = false;
  let hasS = false;
  for (const a of s.arms) {
    if (a.ctor === 'Zero') hasZ = true;
    else if (a.ctor === 'Succ') hasS = true;
  }
  return hasZ && hasS;
}

function isExhaustiveBoolMatch(s: Stmt | undefined): boolean {
  if (s?.k !== 'match' || s.ty.k !== 'bool') return false;
  if (s.dflt === null) return true;
  let hasT = false;
  let hasF = false;
  for (const a of s.arms) {
    if (a.ctor === 'True') hasT = true;
    else if (a.ctor === 'False') hasF = true;
  }
  return hasT && hasF;
}

function stmtConstNat(s: Stmt | undefined): number | null {
  if (s === undefined) return null;
  if (s.k === 'ret') return evalConstNatExpr(s.e);
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstNat(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstNat(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

function stmtConstBool(s: Stmt | undefined): boolean | null {
  if (s === undefined) return null;
  if (s.k === 'ret' && s.e.k === 'bool') return s.e.v;
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstBool(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstBool(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

function stmtReturnsVarPlusConst(s: Stmt | undefined, varName: string, offset: number): boolean {
  return s?.k === 'ret' && exprEqualsVarPlusConst(s.e, varName, offset);
}

function stmtReturnsSuccOfPredOrOrig(s: Stmt | undefined, predName: string, origName: string): boolean {
  return stmtReturnsVarPlusConst(s, predName, 1) || stmtReturnsVarPlusConst(s, origName, 0);
}

function stmtIsIdentityOf(s: Stmt | undefined, varName: string): boolean {
  if (s === undefined) return false;
  if (stmtReturnsVarPlusConst(s, varName, 0)) return true;
  if (s.k === 'match' && s.scrut === varName && isExhaustiveNatMatch(s)) {
    const zArm = s.arms.find((x) => x.ctor === 'Zero')?.body;
    const sArm = s.arms.find((x) => x.ctor === 'Succ');
    const q = sArm?.binds[0];
    if (stmtConstNat(zArm) === 0 && sArm !== undefined && q !== undefined) {
      return stmtReturnsSuccOfPredOrOrig(sArm.body, q.n, varName);
    }
  }
  return false;
}

// The relation `f` is exactly, as a structural recursion on two Nats (in either parameter match order):
//   `==`: f(0, 0) = True;  f(0, 1+q) = False; f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `!=`: f(0, 0) = False; f(0, 1+q) = True;  f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
//   `<=`: f(0, b) = True;                     f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `<`:  f(0, 0) = False; f(0, 1+q) = True;  f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `>=`: f(0, 0) = True;  f(0, 1+q) = False; f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
//   `>`:  f(0, b) = False;                    f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
function natRelation(f: Fn): Rel | undefined {
  const [a, b] = f.params;
  if (f.params.length !== 2 || a === undefined || b === undefined) return undefined;
  if (a.ty.k !== 'nat' || b.ty.k !== 'nat' || f.ret.k !== 'bool') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const firstIsA = f.body.scrut === a.name;
  const firstIsB = f.body.scrut === b.name;
  if (!firstIsA && !firstIsB) return undefined;
  const second = firstIsA ? b : a;

  const arm = (s: Stmt | undefined, scrut: string, ctor: string): Arm | undefined =>
    s?.k === 'match' && s.scrut === scrut && isExhaustiveNatMatch(s) ? s.arms.find((x) => x.ctor === ctor) : undefined;

  const zeroBody = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const succArm = f.body.arms.find((x) => x.ctor === 'Succ');
  const pFirst = succArm?.binds[0];
  if (zeroBody === undefined || succArm === undefined || pFirst === undefined) return undefined;

  let vz0: boolean | null = stmtConstBool(zeroBody);
  let vzS: boolean | null = vz0;
  if (vz0 === null) {
    vz0 = stmtConstBool(arm(zeroBody, second.name, 'Zero')?.body);
    vzS = stmtConstBool(arm(zeroBody, second.name, 'Succ')?.body);
  }
  if (vz0 === null || vzS === null) return undefined;

  const vSz = stmtConstBool(arm(succArm.body, second.name, 'Zero')?.body);
  const bothArm = arm(succArm.body, second.name, 'Succ');
  const pSecond = bothArm?.binds[0];
  const rec = bothArm?.body;
  if (vSz === null || pSecond === undefined || rec?.k !== 'ret') return undefined;

  const wantArg0 = firstIsA ? pFirst.n : pSecond.n;
  const wantArg1 = firstIsA ? pSecond.n : pFirst.n;
  const descends =
    rec.e.k === 'call' &&
    rec.e.f === f.name &&
    rec.e.args.length === 2 &&
    rec.e.args[0]?.k === 'var' &&
    rec.e.args[0].n === wantArg0 &&
    rec.e.args[1]?.k === 'var' &&
    rec.e.args[1].n === wantArg1;
  if (!descends) return undefined;

  const c00 = vz0;
  const c0S = firstIsA ? vzS : vSz;
  const cS0 = firstIsA ? vSz : vzS;

  if (c00 && !c0S && !cS0) return '==';
  if (!c00 && c0S && cS0) return '!=';
  if (c00 && c0S && !cS0) return '<=';
  if (!c00 && c0S && !cS0) return '<';
  if (c00 && !c0S && cS0) return '>=';
  if (!c00 && !c0S && cS0) return '>';
  return undefined;
}

// SplitMix64 over bigint, the generators' stream, for the lowering checks.
function* pairs(seed: bigint, n: number, below: bigint): Generator<[number, number]> {
  const M = (1n << 64n) - 1n;
  let s = seed;
  const next = (): bigint => {
    s = (s + 0x9e3779b97f4a7c15n) & M;
    let z = s;
    z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & M;
    z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & M;
    return z ^ (z >> 31n);
  };
  for (let i = 0; i < n; i++) {
    const x = Number(next() % below);
    yield [x, i % 3 === 0 ? x : i % 3 === 1 ? x + 1 : Number(next() % below)];
  }
}

function exprReadsVar(e: Expr, target: string): boolean {
  if (e.k === 'var') return e.n === target;
  return children(e).some((c) => exprReadsVar(c, target));
}

function stmtReadsVar(s: Stmt | undefined, target: string): boolean {
  if (s === undefined) return false;
  switch (s.k) {
    case 'ret':
      return exprReadsVar(s.e, target);
    case 'let':
      return exprReadsVar(s.e, target) || (s.n !== target && stmtReadsVar(s.body, target));
    case 'unreachable':
      return false;
    case 'match': {
      if (s.scrut === target) return true;
      for (const a of s.arms) {
        let shadowed = false;
        for (const b of a.binds) {
          if (b.n === target) {
            shadowed = true;
            break;
          }
        }
        if (!shadowed && stmtReadsVar(a.body, target)) return true;
      }
      return s.dflt !== null && stmtReadsVar(s.dflt, target);
    }
  }
}

function stmtSimpleBoolOf(s: Stmt | undefined, boolVar: string): { readonly negated: boolean } | null {
  if (s === undefined) return null;
  if (s.k === 'ret' && s.e.k === 'var' && s.e.n === boolVar) {
    return { negated: false };
  }
  if (s.k === 'match' && s.scrut === boolVar && isExhaustiveBoolMatch(s)) {
    const tVal = stmtConstBool(s.arms.find((x) => x.ctor === 'True')?.body);
    const fVal = stmtConstBool(s.arms.find((x) => x.ctor === 'False')?.body);
    if (tVal !== null && fVal !== null && tVal !== fVal) {
      return { negated: !tVal };
    }
  }
  return null;
}

function natUnaryZeroBool(f: Fn): Rel | undefined {
  const [a] = f.params;
  if (f.recursive || f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'bool') {
    return undefined;
  }
  if (f.body.k !== 'match' || f.body.scrut !== a.name || !isExhaustiveNatMatch(f.body)) return undefined;
  const zArm = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
  const pb = sArm?.binds[0];
  const zVal = stmtConstBool(zArm);
  const sVal = stmtConstBool(sArm?.body);
  if (zVal === null || sVal === null || zVal === sVal) return undefined;
  if (pb !== undefined && stmtReadsVar(sArm?.body, pb.n)) return undefined;
  return zVal ? '==' : '!=';
}

function natTieRelation(f: Fn):
  | {
      readonly p: Param;
      readonly pIdx: number;
      readonly q: Param;
      readonly qIdx: number;
      readonly tie: Param;
      readonly tieIdx: number;
      readonly strictOp: '<' | '>';
      readonly negTie: boolean;
    }
  | undefined {
  if (f.params.length !== 3 || f.ret.k !== 'bool') return undefined;
  const natIdxs: number[] = [];
  let tieIdx = -1;
  for (let i = 0; i < 3; i++) {
    const param = f.params[i];
    if (param?.ty.k === 'nat') natIdxs.push(i);
    else if (param?.ty.k === 'bool') tieIdx = i;
  }
  if (natIdxs.length !== 2 || tieIdx < 0) return undefined;
  const pIdx = natIdxs[0] ?? -1;
  const qIdx = natIdxs[1] ?? -1;
  const p = f.params[pIdx];
  const q = f.params[qIdx];
  const tie = f.params[tieIdx];
  if (p === undefined || q === undefined || tie === undefined) return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const firstIsP = f.body.scrut === p.name;
  const firstIsQ = f.body.scrut === q.name;
  if (!firstIsP && !firstIsQ) return undefined;
  const second = firstIsP ? q : p;

  const readArm = (s: Stmt | undefined, scrut: string, ctor: string): Arm | undefined =>
    s?.k === 'match' && s.scrut === scrut && isExhaustiveNatMatch(s) ? s.arms.find((x) => x.ctor === ctor) : undefined;

  const zFirst = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const sFirst = f.body.arms.find((x) => x.ctor === 'Succ');
  const bFirst = sFirst?.binds[0];
  if (zFirst === undefined || sFirst === undefined || bFirst === undefined) return undefined;

  const zzBody = readArm(zFirst, second.name, 'Zero')?.body;
  const zsArm = readArm(zFirst, second.name, 'Succ');
  const szBody = readArm(sFirst.body, second.name, 'Zero')?.body;
  const ssArm = readArm(sFirst.body, second.name, 'Succ');
  const bSecond = ssArm?.binds[0];
  if (
    zzBody === undefined ||
    zsArm === undefined ||
    szBody === undefined ||
    ssArm === undefined ||
    bSecond === undefined
  ) {
    return undefined;
  }
  const zsBind = zsArm.binds[0];
  if (zsBind !== undefined && stmtReadsVar(zsArm.body, zsBind.n)) return undefined;
  if (stmtReadsVar(szBody, bFirst.n)) return undefined;

  const tieInfo = stmtSimpleBoolOf(zzBody, tie.name);
  const vzS = stmtConstBool(zsArm.body);
  const vSz = stmtConstBool(szBody);
  if (tieInfo === null || vzS === null || vSz === null || vzS === vSz) return undefined;

  const rec = ssArm.body;
  if (rec.k !== 'ret' || rec.e.k !== 'call' || rec.e.f !== f.name || rec.e.args.length !== 3) return undefined;
  const wantP = firstIsP ? bFirst.n : bSecond.n;
  const wantQ = firstIsP ? bSecond.n : bFirst.n;
  const argP = rec.e.args[pIdx];
  const argQ = rec.e.args[qIdx];
  const argTie = rec.e.args[tieIdx];
  if (
    argP?.k !== 'var' ||
    argP.n !== wantP ||
    argQ?.k !== 'var' ||
    argQ.n !== wantQ ||
    argTie?.k !== 'var' ||
    argTie.n !== tie.name
  ) {
    return undefined;
  }
  const c0S = firstIsP ? vzS : vSz;
  return { p, pIdx, q, qIdx, tie, tieIdx, strictOp: c0S ? '<' : '>', negTie: tieInfo.negated };
}

function lowerNatRelation(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  const unaryRel = natUnaryZeroBool(f);
  if (unaryRel !== undefined && f.params[0] !== undefined) {
    const a = f.params[0];
    try {
      for (let u = 0; u <= 32; u++) {
        if (evalFn(fns, f, [u]) !== holds(unaryRel, u, 0)) return f;
      }
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: { k: 'cmp', op: unaryRel, ty: 'nat', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 0 } },
        },
      };
    } catch {
      return f;
    }
  }

  const tieRel = natTieRelation(f);
  if (tieRel !== undefined) {
    try {
      for (const [u, v] of pairs(1000007n, 96, 64n)) {
        for (const t of [false, true]) {
          const callArgs: V[] = [0, 0, 0];
          callArgs[tieRel.pIdx] = u;
          callArgs[tieRel.qIdx] = v;
          callArgs[tieRel.tieIdx] = t;
          const want = u === v ? (tieRel.negTie ? !t : t) : holds(tieRel.strictOp, u, v);
          if (evalFn(fns, f, callArgs) !== want) return f;
        }
      }
      const eqName = `__eq_${tieRel.p.name}`;
      const tieBody: Stmt = tieRel.negTie
        ? {
            k: 'match',
            scrut: tieRel.tie.name,
            ty: BOOL,
            arms: [
              { ctor: 'True', binds: [], body: { k: 'ret', e: { k: 'bool', v: false } } },
              { ctor: 'False', binds: [], body: { k: 'ret', e: { k: 'bool', v: true } } },
            ],
            dflt: null,
          }
        : { k: 'ret', e: { k: 'var', n: tieRel.tie.name, ty: BOOL } };
      return {
        ...f,
        recursive: false,
        body: {
          k: 'let',
          n: eqName,
          ty: BOOL,
          e: {
            k: 'cmp',
            op: '==',
            ty: 'nat',
            a: { k: 'var', n: tieRel.p.name, ty: NAT },
            b: { k: 'var', n: tieRel.q.name, ty: NAT },
          },
          body: {
            k: 'match',
            scrut: eqName,
            ty: BOOL,
            arms: [
              { ctor: 'True', binds: [], body: tieBody },
              {
                ctor: 'False',
                binds: [],
                body: {
                  k: 'ret',
                  e: {
                    k: 'cmp',
                    op: tieRel.strictOp,
                    ty: 'nat',
                    a: { k: 'var', n: tieRel.p.name, ty: NAT },
                    b: { k: 'var', n: tieRel.q.name, ty: NAT },
                  },
                },
              },
            ],
            dflt: null,
          },
        },
      };
    } catch {
      return f;
    }
  }

  if (f.recursive && f.params.length === 1 && f.params[0]?.ty.k === 'nat' && f.ret.k === 'bool') {
    const aParam = f.params[0];
    const readBoolArm = (st: Stmt | undefined): boolean | null =>
      st?.k === 'ret' && st.e.k === 'bool' ? st.e.v : null;
    const stepNat = (st: Stmt, scrut: string): { zBool: boolean; sArm: Arm } | null => {
      if (st.k !== 'match' || st.scrut !== scrut || !isExhaustiveNatMatch(st)) return null;
      const zB = readBoolArm(st.arms.find((x) => x.ctor === 'Zero')?.body);
      const sA = st.arms.find((x) => x.ctor === 'Succ');
      if (zB === null || sA === undefined) return null;
      return { zBool: zB, sArm: sA };
    };
    const bools: boolean[] = [];
    let curSt: Stmt = f.body;
    let curSc: string = aParam.name;
    let period = 0;
    while (bools.length < 64) {
      const stp = stepNat(curSt, curSc);
      if (stp === null) break;
      bools.push(stp.zBool);
      const pk = stp.sArm.binds[0];
      if (pk === undefined) break;
      if (
        stp.sArm.body.k === 'ret' &&
        stp.sArm.body.e.k === 'call' &&
        stp.sArm.body.e.f === f.name &&
        stp.sArm.body.e.args.length === 1 &&
        stp.sArm.body.e.args[0]?.k === 'var' &&
        stp.sArm.body.e.args[0].n === pk.n
      ) {
        period = bools.length;
        break;
      }
      curSt = stp.sArm.body;
      curSc = pk.n;
    }
    if (period >= 2) {
      const trueIdxs: number[] = [];
      const falseIdxs: number[] = [];
      bools.forEach((bv, idx) => (bv ? trueIdxs : falseIdxs).push(idx));
      if (trueIdxs.length === 1 || falseIdxs.length === 1) {
        const matchTrue = trueIdxs.length === 1;
        const rem = (matchTrue ? trueIdxs[0] : falseIdxs[0]) ?? 0;
        const aVar: Expr = { k: 'var', n: aParam.name, ty: NAT };
        const modExpr: Expr =
          (period & (period - 1)) === 0
            ? { k: 'natbin', op: 'bit_and', a: aVar, b: { k: 'nat', v: period - 1 } }
            : { k: 'natbin', op: 'mod', a: aVar, b: { k: 'nat', v: period } };
        const candExpr: Expr = {
          k: 'cmp',
          op: matchTrue ? '==' : '!=',
          ty: 'nat',
          a: modExpr,
          b: { k: 'nat', v: rem },
        };
        try {
          let ok = true;
          for (let u = 0; u <= 128; u++) {
            const env = new Map<string, V>([[aParam.name, u]]);
            if (evalFn(fns, f, [u]) !== evalExpr(fns, candExpr, env)) {
              ok = false;
              break;
            }
          }
          if (ok) return { ...f, recursive: false, body: { k: 'ret', e: candExpr } };
        } catch {
          // fall through
        }
      }
    }
  }

  const op = natRelation(f);
  const [a, b] = f.params;
  if (op === undefined || a === undefined || b === undefined) return f;
  try {
    for (const [x, y] of pairs(1000003n, 256, 128n)) {
      for (const [u, v] of [
        [x, y],
        [y, x],
      ] as const) {
        if (evalFn(fns, f, [u, v]) !== holds(op, u, v)) return f;
      }
    }
  } catch {
    return f;
  }
  return {
    ...f,
    recursive: false,
    body: {
      k: 'ret',
      e: { k: 'cmp', op, ty: 'nat', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'var', n: b.name, ty: NAT } },
    },
  };
}

// Fail-closed structural Nat add / sub / mul / min / max induction skeleton detector.
function structuralNatBin(
  f: Fn,
):
  | { readonly op: 'add' | 'sub' | 'mul' | 'min' | 'max' | 'shl' | 'shr' | 'pow'; readonly swapped?: boolean }
  | undefined {
  const [a, b] = f.params;
  if (f.params.length !== 2 || a === undefined || b === undefined) return undefined;
  if (a.ty.k !== 'nat' || b.ty.k !== 'nat' || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const isVar = (e: Expr | undefined, name: string): boolean => e?.k === 'var' && e.n === name;
  const isPredOf = (e: Expr | undefined, targetExpr: (x: Expr) => boolean): boolean =>
    e?.k === 'natbin' && e.op === 'sub' && e.b.k === 'nat' && e.b.v === 1 && targetExpr(e.a);

  const firstIsA = f.body.scrut === a.name;
  const firstIsB = f.body.scrut === b.name;
  if (!firstIsA && !firstIsB) return undefined;
  const first = firstIsA ? a : b;
  const other = firstIsA ? b : a;
  const zero = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const succ = f.body.arms.find((x) => x.ctor === 'Succ');
  const p = succ?.binds[0];
  if (zero === undefined || succ === undefined || p === undefined) return undefined;

  const isRecCall = (e: Expr | undefined, firstArgName: string, otherArgName: string): boolean =>
    e?.k === 'call' &&
    e.f === f.name &&
    e.args.length === 2 &&
    isVar(e.args[0], firstIsA ? firstArgName : otherArgName) &&
    isVar(e.args[1], firstIsA ? otherArgName : firstArgName);

  // Case 1: first == 0 => other (structural add, max, or other - first sub)
  if (stmtIsIdentityOf(zero, other.name)) {
    if (succ.body.k === 'ret') {
      const pc = extractPlusConst(succ.body.e);
      if (pc !== null && pc.offset === 1 && isRecCall(pc.base, p.n, other.name)) {
        return { op: 'add' };
      }
      if (isPredOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'sub', swapped: firstIsA };
      }
      const isDoubleOf = (e: Expr, pred: (x: Expr) => boolean): boolean =>
        (e.k === 'natun' && e.op === 'double' && pred(e.a)) ||
        (e.k === 'natbin' && e.op === 'add' && pred(e.a) && pred(e.b)) ||
        (e.k === 'natbin' &&
          e.op === 'mul' &&
          ((e.a.k === 'nat' && e.a.v === 2 && pred(e.b)) || (e.b.k === 'nat' && e.b.v === 2 && pred(e.a))));
      const isHalfOf = (e: Expr, pred: (x: Expr) => boolean): boolean =>
        e.k === 'natbin' &&
        ((e.op === 'shr' && e.b.k === 'nat' && e.b.v === 1 && pred(e.a)) ||
          (e.op === 'div' && e.b.k === 'nat' && e.b.v === 2 && pred(e.a)));
      if (isDoubleOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'shl', swapped: firstIsA };
      }
      if (isHalfOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'shr', swapped: firstIsA };
      }
      if (succ.body.e.k === 'call' && succ.body.e.f === f.name && succ.body.e.args.length === 2) {
        const firstArg = firstIsA ? succ.body.e.args[0] : succ.body.e.args[1];
        const otherArg = firstIsA ? succ.body.e.args[1] : succ.body.e.args[0];
        if (isVar(firstArg, p.n) && exprEqualsVarPlusConst(otherArg, other.name, 1)) {
          return { op: 'add' };
        }
        if (isVar(firstArg, p.n) && isPredOf(otherArg, (inner) => isVar(inner, other.name))) {
          return { op: 'sub', swapped: firstIsA };
        }
        if (
          isVar(firstArg, p.n) &&
          otherArg !== undefined &&
          isDoubleOf(otherArg, (inner) => isVar(inner, other.name))
        ) {
          return { op: 'shl', swapped: firstIsA };
        }
        if (isVar(firstArg, p.n) && otherArg !== undefined && isHalfOf(otherArg, (inner) => isVar(inner, other.name))) {
          return { op: 'shr', swapped: firstIsA };
        }
      }
    }
    if (succ.body.k === 'match' && succ.body.scrut === other.name && isExhaustiveNatMatch(succ.body)) {
      const zb = succ.body.arms.find((x) => x.ctor === 'Zero')?.body;
      const sb = succ.body.arms.find((x) => x.ctor === 'Succ');
      const q = sb?.binds[0];
      if (q !== undefined && sb?.body.k === 'ret') {
        const pc = extractPlusConst(sb.body.e);
        if (
          stmtReturnsSuccOfPredOrOrig(zb, p.n, first.name) &&
          pc !== null &&
          pc.offset === 1 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'max' };
        }
        if (
          stmtConstNat(zb) === 0 &&
          !stmtReadsVar(zb, p.n) &&
          pc !== null &&
          pc.offset === 0 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'sub', swapped: firstIsA };
        }
      }
    }
  }

  // Case 2: first == 0 => 0 (structural first - other sub, mul, or min)
  if (stmtConstNat(zero) === 0) {
    if (succ.body.k === 'match' && succ.body.scrut === other.name && isExhaustiveNatMatch(succ.body)) {
      const zb = succ.body.arms.find((x) => x.ctor === 'Zero')?.body;
      const sb = succ.body.arms.find((x) => x.ctor === 'Succ');
      const q = sb?.binds[0];
      if (q !== undefined && sb?.body.k === 'ret') {
        const pc = extractPlusConst(sb.body.e);
        if (stmtConstNat(zb) === 0 && pc !== null && pc.offset === 1 && isRecCall(pc.base, p.n, q.n)) {
          return { op: 'min' };
        }
        if (
          stmtReturnsSuccOfPredOrOrig(zb, p.n, first.name) &&
          pc !== null &&
          pc.offset === 0 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'sub', swapped: firstIsB };
        }
      }
    }
    if (succ.body.k === 'ret' && succ.body.e.k === 'natbin' && succ.body.e.op === 'add') {
      const isOther = (e: Expr): boolean => isVar(e, other.name);
      const isRec = (e: Expr): boolean => isRecCall(e, p.n, other.name);
      if ((isOther(succ.body.e.a) && isRec(succ.body.e.b)) || (isRec(succ.body.e.a) && isOther(succ.body.e.b))) {
        return { op: 'mul' };
      }
    }
  }

  // Case 3: first == 0 => 1, succ(p) => other * self(p, other) (structural exponentiation other ^ first)
  if (stmtConstNat(zero) === 1 && succ.body.k === 'ret' && succ.body.e.k === 'natbin' && succ.body.e.op === 'mul') {
    const isOther = (e: Expr): boolean => isVar(e, other.name);
    const isRec = (e: Expr): boolean => isRecCall(e, p.n, other.name);
    if ((isOther(succ.body.e.a) && isRec(succ.body.e.b)) || (isRec(succ.body.e.a) && isOther(succ.body.e.b))) {
      return { op: 'pow', swapped: firstIsA };
    }
  }
  return undefined;
}

// Fail-closed structural unary Peano arithmetic detector (pred, pos_nat, mul_const, and half / div_const).
function structuralNatUnary(f: Fn): Expr | undefined {
  const [a] = f.params;
  if (f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || f.body.scrut !== a.name || !isExhaustiveNatMatch(f.body)) return undefined;

  const isSelfCallOn = (e: Expr, argVar: string): boolean =>
    e.k === 'call' && e.f === f.name && e.args.length === 1 && e.args[0]?.k === 'var' && e.args[0].n === argVar;

  const z0 = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const s0 = f.body.arms.find((x) => x.ctor === 'Succ');
  const p0 = s0?.binds[0];
  const zVal = stmtConstNat(z0);
  if (s0 === undefined || p0 === undefined) return undefined;

  if (!f.recursive && zVal === 1 && stmtReturnsSuccOfPredOrOrig(s0.body, p0.n, a.name)) {
    return { k: 'natbin', op: 'max', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 1 } };
  }
  if (zVal === null || zVal < 0) return undefined;

  if (!f.recursive && zVal === 0 && s0.body.k === 'ret' && s0.body.e.k === 'var' && s0.body.e.n === p0.n) {
    return { k: 'natbin', op: 'sub', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 1 } };
  }

  if (s0.body.k === 'ret') {
    const e0 = s0.body.e;
    const isDoubledSelf =
      (e0.k === 'natun' && e0.op === 'double' && isSelfCallOn(e0.a, p0.n)) ||
      (e0.k === 'natbin' && e0.op === 'add' && isSelfCallOn(e0.a, p0.n) && isSelfCallOn(e0.b, p0.n)) ||
      (e0.k === 'natbin' &&
        e0.op === 'mul' &&
        ((e0.a.k === 'nat' && e0.a.v === 2 && isSelfCallOn(e0.b, p0.n)) ||
          (e0.b.k === 'nat' && e0.b.v === 2 && isSelfCallOn(e0.a, p0.n))));
    if (isDoubledSelf) {
      return zVal === 0
        ? { k: 'nat', v: 0 }
        : { k: 'natbin', op: 'shl', a: { k: 'nat', v: zVal }, b: { k: 'var', n: a.name, ty: NAT } };
    }
    const lin = extractLinearNatTerms(e0, new Set([p0.n, a.name]), { fnName: f.name, argVar: p0.n }, true);
    if (lin !== null && lin.selfCalls === 1) {
      const scrutCoeff = lin.coeffs.get(a.name) ?? 0;
      const alpha = (lin.coeffs.get(p0.n) ?? 0) + scrutCoeff;
      const beta = lin.constOffset + scrutCoeff;
      return buildNatPolyExpr({ k: 'var', n: a.name, ty: NAT }, null, zVal, beta, alpha);
    }
    if (
      lin !== null &&
      lin.selfCalls >= 2 &&
      (lin.coeffs.get(p0.n) ?? 0) === 0 &&
      (lin.coeffs.get(a.name) ?? 0) === 0
    ) {
      const k = lin.selfCalls;
      const b = lin.constOffset;
      const xVar: Expr = { k: 'var', n: a.name, ty: NAT };
      if (zVal === 0 && b === 0) return { k: 'nat', v: 0 };
      const terms: Expr[] = [];
      if (zVal > 0) {
        if (k === 2) {
          terms.push({ k: 'natbin', op: 'shl', a: { k: 'nat', v: zVal }, b: xVar });
        } else {
          const powExpr: Expr = { k: 'natbin', op: 'pow', a: { k: 'nat', v: k }, b: xVar };
          terms.push(zVal === 1 ? powExpr : { k: 'natbin', op: 'mul', a: { k: 'nat', v: zVal }, b: powExpr });
        }
      }
      if (b > 0) {
        const geomExpr: Expr = { k: 'natbin', op: 'geom', a: { k: 'nat', v: k }, b: xVar };
        if (b === 1) terms.push(geomExpr);
        else if (b === 2) terms.push({ k: 'natun', op: 'double', a: geomExpr });
        else terms.push({ k: 'natbin', op: 'mul', a: { k: 'nat', v: b }, b: geomExpr });
      }
      const [t0, t1] = terms;
      if (t0 === undefined) return { k: 'nat', v: 0 };
      return t1 === undefined ? t0 : { k: 'natbin', op: 'add', a: t0, b: t1 };
    }
    const deg3 = extractCubicNatPolyFromUnaryStep(e0, a.name, p0.n, f.name, zVal);
    if (deg3 !== null) return deg3;
    if (e0.k === 'natbin' && e0.op === 'bit_xor') {
      const other = isSelfCallOn(e0.b, p0.n) ? e0.a : isSelfCallOn(e0.a, p0.n) ? e0.b : null;
      if (other !== null && !exprCalls(other, f.name)) {
        const xLin = extractLinearNatTerms(other, new Set([p0.n, a.name]), null);
        if (xLin !== null && xLin.selfCalls === 0) {
          const scrutC = xLin.coeffs.get(a.name) ?? 0;
          const pSlope = (xLin.coeffs.get(p0.n) ?? 0) + scrutC;
          const cShift = xLin.constOffset + scrutC;
          const aVar: Expr = { k: 'var', n: a.name, ty: NAT };
          if (pSlope === 1 && cShift >= 0) {
            const hiArg: Expr = cShift === 0 ? aVar : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
            const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
            const baseXor = Number(BigInt(zVal) ^ BigInt(evalNatUn('prefix_xor', cShift)));
            return baseXor === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: { k: 'nat', v: baseXor } };
          }
          if (pSlope === 0 && cShift >= 0) {
            const oddPart: Expr =
              cShift === 0
                ? { k: 'nat', v: 0 }
                : {
                    k: 'natbin',
                    op: 'mul',
                    a: { k: 'natbin', op: 'mod', a: aVar, b: { k: 'nat', v: 2 } },
                    b: { k: 'nat', v: cShift },
                  };
            return zVal === 0 ? oddPart : { k: 'natbin', op: 'bit_xor', a: { k: 'nat', v: zVal }, b: oddPart };
          }
        }
      }
    }
    return undefined;
  }
  const readZeroSucc = (st: Stmt, scrutName: string): { readonly zeroBody: Stmt; readonly succArm: Arm } | null => {
    if (st.k !== 'match' || st.scrut !== scrutName || !isExhaustiveNatMatch(st)) return null;
    let zeroBody: Stmt | undefined;
    let succArm: Arm | undefined;
    for (const armItem of st.arms) {
      if (armItem.ctor === 'Zero') zeroBody = armItem.body;
      else if (armItem.ctor === 'Succ') succArm = armItem;
    }
    if (zeroBody === undefined || succArm === undefined) return null;
    return { zeroBody, succArm };
  };

  const baseConsts: number[] = [zVal];
  let curStmt: Stmt = s0.body;
  let curScrut: string = p0.n;
  while (baseConsts.length < 64) {
    const zs = readZeroSucc(curStmt, curScrut);
    if (zs === null) return undefined;
    const pk = zs.succArm.binds[0];
    const armConst = stmtConstNat(zs.zeroBody);
    if (armConst === null || armConst < 0 || pk === undefined) return undefined;
    baseConsts.push(armConst);
    if (zs.succArm.body.k === 'ret') {
      const pc = extractPlusConst(zs.succArm.body.e);
      if (pc === null || !isSelfCallOn(pc.base, pk.n)) return undefined;
      const k = baseConsts.length;
      const m = pc.offset;
      const c0 = baseConsts[0] ?? 0;
      const xVar: Expr = { k: 'var', n: a.name, ty: NAT };
      const mkQuot = (num: Expr): Expr =>
        (k & (k - 1)) === 0
          ? { k: 'natbin', op: 'shr', a: num, b: { k: 'nat', v: 31 - Math.clz32(k) } }
          : { k: 'natbin', op: 'div', a: num, b: { k: 'nat', v: k } };
      const mkRem = (num: Expr): Expr =>
        (k & (k - 1)) === 0
          ? { k: 'natbin', op: 'bit_and', a: num, b: { k: 'nat', v: k - 1 } }
          : { k: 'natbin', op: 'mod', a: num, b: { k: 'nat', v: k } };
      const scaleAdd = (base: number, factor: number, core: Expr): Expr => {
        const scaled: Expr =
          factor === 1
            ? core
            : factor === 2
              ? { k: 'natun', op: 'double', a: core }
              : { k: 'natbin', op: 'mul', a: { k: 'nat', v: factor }, b: core };
        return base === 0 ? scaled : { k: 'natbin', op: 'add', a: { k: 'nat', v: base }, b: scaled };
      };
      if (m >= 1) {
        if (baseConsts.every((v) => v === c0)) {
          return scaleAdd(c0, m, mkQuot(xVar));
        }
        const split = baseConsts.findIndex((v) => v !== c0);
        if (split >= 1 && split < k && baseConsts.slice(split).every((v) => v === c0 + m)) {
          const bias = k - split;
          return scaleAdd(c0, m, mkQuot({ k: 'natbin', op: 'add', a: xVar, b: { k: 'nat', v: bias } }));
        }
        return undefined;
      }
      if (m === 0 && k >= 2) {
        const d = (baseConsts[1] ?? c0) - c0;
        if (d > 0 && baseConsts.every((v, idx) => v === c0 + d * idx)) {
          return scaleAdd(c0, d, mkRem(xVar));
        }
        if (d < 0 && baseConsts.every((v, idx) => v === c0 + d * idx)) {
          const absD = -d;
          const rem = mkRem(xVar);
          const scaled: Expr =
            absD === 1
              ? rem
              : absD === 2
                ? { k: 'natun', op: 'double', a: rem }
                : { k: 'natbin', op: 'mul', a: { k: 'nat', v: absD }, b: rem };
          return { k: 'natbin', op: 'sub', a: { k: 'nat', v: c0 }, b: scaled };
        }
      }
      return undefined;
    }
    curStmt = zs.succArm.body;
    curScrut = pk.n;
  }
  return undefined;
}

// Fail-closed structural conditional Nat increment detector (inc_if and bit_of).
function structuralNatCond(f: Fn): Expr | undefined {
  if (f.recursive || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveBoolMatch(f.body)) return undefined;
  const trueBody = f.body.arms.find((x) => x.ctor === 'True')?.body;
  const falseBody = f.body.arms.find((x) => x.ctor === 'False')?.body;
  if (trueBody === undefined || falseBody === undefined) return undefined;

  if (f.params.length === 1 && f.params[0]?.ty.k === 'bool' && f.body.scrut === f.params[0].name) {
    if (stmtConstNat(trueBody) === 1 && stmtConstNat(falseBody) === 0) {
      return { k: 'booltonat', a: { k: 'var', n: f.params[0].name, ty: BOOL } };
    }
    return undefined;
  }

  if (f.params.length === 2) {
    const [p0, p1] = f.params;
    if (p0 === undefined || p1 === undefined) return undefined;
    const bParam = p0.ty.k === 'bool' && p1.ty.k === 'nat' ? p0 : p1.ty.k === 'bool' && p0.ty.k === 'nat' ? p1 : null;
    const nParam = p0.ty.k === 'bool' && p1.ty.k === 'nat' ? p1 : p1.ty.k === 'bool' && p0.ty.k === 'nat' ? p0 : null;
    if (bParam !== null && nParam !== null && f.body.scrut === bParam.name) {
      if (stmtReturnsVarPlusConst(trueBody, nParam.name, 1) && stmtReturnsVarPlusConst(falseBody, nParam.name, 0)) {
        return {
          k: 'natbin',
          op: 'add',
          a: { k: 'var', n: nParam.name, ty: NAT },
          b: { k: 'booltonat', a: { k: 'var', n: bParam.name, ty: BOOL } },
        };
      }
    }
  }
  return undefined;
}

const NAMED_NAT_BIN: ReadonlyMap<string, NatBinOp> = new Map([
  ['div', 'div'],
  ['mod', 'mod'],
  ['bit_and', 'bit_and'],
  ['bit_or', 'bit_or'],
  ['bit_xor', 'bit_xor'],
  ['shl', 'shl'],
  ['shr', 'shr'],
]);

function bareName(k: string): string {
  const afterColon = k.includes(':') ? k.slice(k.indexOf(':') + 1) : k;
  return afterColon.startsWith('Nat.') ? afterColon.slice(4) : afterColon;
}

function verifyBinCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, op: NatBinOp, swapped = false): boolean {
  const testPairs: [number, number][] = [];
  if (op === 'shl') {
    for (let u = 0; u <= 15; u++) for (let v = 0; v <= 5; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900001n, 32, 32n)) testPairs.push([x, y % 7]);
  } else if (op === 'pow') {
    for (let u = 0; u <= 6; u++) for (let v = 0; v <= 5; v++) testPairs.push([u, v]);
  } else if (op === 'mul') {
    for (let u = 0; u <= 10; u++) for (let v = 0; v <= 10; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900002n, 48, 25n)) testPairs.push([x, y]);
  } else {
    for (let u = 0; u <= 12; u++) for (let v = 0; v <= 12; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900003n, 64, 128n)) testPairs.push([x, y]);
  }
  try {
    for (const [u, v] of testPairs) {
      const want = swapped ? evalNatBin(op, v, u) : evalNatBin(op, u, v);
      if (evalFn(fns, f, [u, v]) !== want) return false;
    }
    return true;
  } catch {
    return false;
  }
}

function verifyUnCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, op: NatUnOp): boolean {
  const values: number[] = [];
  for (let u = 0; u <= 130; u++) values.push(u);
  for (const [x] of pairs(900004n, 64, 512n)) values.push(x);
  try {
    for (const u of values) {
      if (evalFn(fns, f, [u]) !== evalNatUn(op, u)) return false;
    }
    return true;
  } catch {
    return false;
  }
}

function isPureFuelHalvingHelper(
  fns: ReadonlyMap<string, Fn>,
  helper: Fn,
  fuelIdx: number,
  valIdx: number,
  accIdx: number,
): boolean {
  const fuelParam = helper.params[fuelIdx];
  const valParam = helper.params[valIdx];
  const accParam = accIdx >= 0 ? helper.params[accIdx] : undefined;
  if (fuelParam === undefined || valParam === undefined || (accIdx >= 0 && accParam === undefined)) return false;

  const isSafeHalvingSubtree = (e: Expr, allowedVars: ReadonlySet<string>): boolean => {
    switch (e.k) {
      case 'var':
        return allowedVars.has(e.n);
      case 'nat':
        return e.v >= 0 && e.v <= 2;
      case 'natun':
        return e.op === 'double' && isSafeHalvingSubtree(e.a, allowedVars);
      case 'natbin':
        if (e.op === 'add' || e.op === 'sub' || e.op === 'shr' || e.op === 'div') {
          return isSafeHalvingSubtree(e.a, allowedVars) && isSafeHalvingSubtree(e.b, allowedVars);
        }
        return false;
      case 'call': {
        if (e.f === helper.name) return false;
        const callee = fns.get(e.f);
        if (callee === undefined || callee.recursive || callee.params.length !== 1 || callee.ret.k !== 'nat') {
          return false;
        }
        const arg0 = e.args[0];
        if (arg0 === undefined || !isSafeHalvingSubtree(arg0, allowedVars)) return false;
        const pName = callee.params[0]?.name;
        return pName !== undefined && callee.body.k === 'ret' && isSafeHalvingSubtree(callee.body.e, new Set([pName]));
      }
      default:
        return false;
    }
  };

  const isBaseLeafStmt = (st: Stmt): boolean => {
    if (st.k !== 'ret') return false;
    if (exprCalls(st.e, helper.name)) return false;
    if (accParam === undefined) return stmtConstNat(st) !== null;
    const pc = extractPlusConst(st.e);
    return (pc !== null && pc.base.k === 'var' && pc.base.n === accParam.name) || stmtConstNat(st) !== null;
  };

  if (helper.body.k !== 'match' || helper.body.scrut !== fuelParam.name || !isExhaustiveNatMatch(helper.body)) {
    return false;
  }
  const fuelZero = helper.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const fuelSucc = helper.body.arms.find((x) => x.ctor === 'Succ');
  const fPred = fuelSucc?.binds[0];
  if (fuelZero === undefined || !isBaseLeafStmt(fuelZero) || fuelSucc === undefined || fPred === undefined) {
    return false;
  }

  const checkRecStep = (
    retStmt: Stmt,
    peelDepth: number,
    bindChain: readonly string[],
    lastPredName: string,
  ): boolean => {
    if (retStmt.k !== 'ret') return false;
    let recCall: Expr;
    if (accParam === undefined) {
      const pc = extractPlusConst(retStmt.e);
      if (pc === null || pc.offset !== 1) return false;
      recCall = pc.base;
    } else {
      recCall = retStmt.e;
    }
    if (recCall.k !== 'call' || recCall.f !== helper.name || recCall.args.length !== helper.params.length) {
      return false;
    }
    const nextFuel = recCall.args[fuelIdx];
    const nextVal = recCall.args[valIdx];
    if (nextFuel === undefined || nextFuel.k !== 'var' || nextFuel.n !== fPred.n || nextVal === undefined) {
      return false;
    }
    if (accParam !== undefined) {
      const nextAcc = recCall.args[accIdx];
      if (nextAcc === undefined) return false;
      const pcAcc = extractPlusConst(nextAcc);
      if (
        pcAcc === null ||
        pcAcc.offset !== 1 ||
        pcAcc.base.k !== 'var' ||
        pcAcc.base.n === '' ||
        pcAcc.base.n !== accParam.name
      ) {
        return false;
      }
    }
    const allowed = new Set<string>([valParam.name, ...bindChain]);
    if (!isSafeHalvingSubtree(nextVal, allowed)) return false;
    try {
      for (let pVal = 0; pVal <= 16; pVal++) {
        const origVal = pVal + peelDepth;
        const env = new Map<string, V>([
          [valParam.name, origVal],
          [lastPredName, pVal],
        ]);
        if (peelDepth === 2 && bindChain[0] !== undefined) {
          env.set(bindChain[0], pVal + 1);
        }
        if (evalExpr(fns, nextVal, env) !== Math.floor(origVal / 2)) return false;
      }
      return true;
    } catch {
      return false;
    }
  };

  const m1 = fuelSucc.body;
  if (m1.k !== 'match' || m1.scrut !== valParam.name || !isExhaustiveNatMatch(m1)) return false;
  const z1 = m1.arms.find((x) => x.ctor === 'Zero')?.body;
  const s1 = m1.arms.find((x) => x.ctor === 'Succ');
  const p1 = s1?.binds[0];
  if (z1 === undefined || !isBaseLeafStmt(z1) || s1 === undefined || p1 === undefined) return false;
  if (checkRecStep(s1.body, 1, [p1.n], p1.n)) return true;

  const m2 = s1.body;
  if (m2.k !== 'match' || m2.scrut !== p1.n || !isExhaustiveNatMatch(m2)) return false;
  const z2 = m2.arms.find((x) => x.ctor === 'Zero')?.body;
  const s2 = m2.arms.find((x) => x.ctor === 'Succ');
  const p2 = s2?.binds[0];
  if (z2 === undefined || !isBaseLeafStmt(z2) || s2 === undefined || p2 === undefined) return false;
  return checkRecStep(s2.body, 2, [p1.n, p2.n], p2.n);
}

function structuralNatFuelHalvingLog(fns: ReadonlyMap<string, Fn>, f: Fn): 'bit_len' | 'log2' | undefined {
  const [a] = f.params;
  if (f.recursive || f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'nat') {
    return undefined;
  }
  const unwrapSimpleRet = (st: Stmt, env: ReadonlyMap<string, Expr>): Expr | null => {
    if (st.k === 'ret') return substExpr(st.e, env);
    if (st.k === 'let') {
      const bound = substExpr(st.e, env);
      const next = new Map(env);
      next.set(st.n, bound);
      return unwrapSimpleRet(st.body, next);
    }
    return null;
  };
  const callExpr = unwrapSimpleRet(f.body, new Map());
  if (callExpr === null || callExpr.k !== 'call') return undefined;
  const helper = fns.get(callExpr.f);
  if (
    helper === undefined ||
    !helper.recursive ||
    helper.ret.k !== 'nat' ||
    (helper.params.length !== 2 && helper.params.length !== 3) ||
    !helper.params.every((p) => p.ty.k === 'nat') ||
    callExpr.args.length !== helper.params.length
  ) {
    return undefined;
  }
  for (let fuelIdx = 0; fuelIdx < helper.params.length; fuelIdx++) {
    for (let valIdx = 0; valIdx < helper.params.length; valIdx++) {
      if (fuelIdx === valIdx) continue;
      const accIdx = helper.params.length === 3 ? 3 - fuelIdx - valIdx : -1;
      const valArg = callExpr.args[valIdx];
      const fuelArg = callExpr.args[fuelIdx];
      if (valArg === undefined || valArg.k !== 'var' || valArg.n !== a.name || fuelArg === undefined) continue;
      if (accIdx >= 0) {
        const accArg = callExpr.args[accIdx];
        if (accArg === undefined || accArg.k !== 'nat' || accArg.v !== 0) continue;
      }
      const lin = extractLinearNatTerms(fuelArg, new Set([a.name]), null);
      if (lin === null || lin.constOffset < 0 || (lin.coeffs.get(a.name) ?? 0) < 1) continue;
      if (!isPureFuelHalvingHelper(fns, helper, fuelIdx, valIdx, accIdx)) continue;
      if (verifyUnCandidate(fns, f, 'bit_len')) return 'bit_len';
      if (verifyUnCandidate(fns, f, 'log2')) return 'log2';
    }
  }
  return undefined;
}

function exprHasLargeNatLiteral(root: Expr, maxAllowed: number): boolean {
  if (root.k === 'nat' && root.v > maxAllowed) return true;
  return children(root).some((c) => exprHasLargeNatLiteral(c, maxAllowed));
}

function stmtHasLargeNatLiteral(s: Stmt, maxAllowed: number): boolean {
  switch (s.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprHasLargeNatLiteral(s.e, maxAllowed);
    case 'let':
      return exprHasLargeNatLiteral(s.e, maxAllowed) || stmtHasLargeNatLiteral(s.body, maxAllowed);
    case 'match':
      return (
        s.arms.some((a) => stmtHasLargeNatLiteral(a.body, maxAllowed)) ||
        (s.dflt !== null && stmtHasLargeNatLiteral(s.dflt, maxAllowed))
      );
  }
}

function isPureFuelDivModHelper(
  fns: ReadonlyMap<string, Fn>,
  helper: Fn,
  fuelIdx: number,
  remIdx: number,
  divIdx: number,
  accIdx: number,
  divisorOffset: number,
  wantOp: 'div' | 'mod',
): boolean {
  if (wantOp === 'mod' && accIdx >= 0) return false;
  const fuelParam = helper.params[fuelIdx];
  const remParam = helper.params[remIdx];
  const divParam = helper.params[divIdx];
  const accParam = accIdx >= 0 ? helper.params[accIdx] : undefined;
  if (
    fuelParam === undefined ||
    remParam === undefined ||
    divParam === undefined ||
    (accIdx >= 0 && accParam === undefined) ||
    stmtHasLargeNatLiteral(helper.body, 2)
  ) {
    return false;
  }

  const isSafeSubtree = (e: Expr, allowedVars: ReadonlySet<string>, depth = 0): boolean => {
    if (depth > 4) return false;
    switch (e.k) {
      case 'var':
        return allowedVars.has(e.n);
      case 'nat':
        return e.v >= 0 && e.v <= 2;
      case 'bool':
        return true;
      case 'booltonat':
        return isSafeSubtree(e.a, allowedVars, depth);
      case 'natun':
        return e.op === 'double' && isSafeSubtree(e.a, allowedVars, depth);
      case 'natbin':
        return (
          (e.op === 'add' || e.op === 'sub' || e.op === 'min' || e.op === 'max') &&
          isSafeSubtree(e.a, allowedVars, depth) &&
          isSafeSubtree(e.b, allowedVars, depth)
        );
      case 'cmp':
        return e.ty === 'nat' && isSafeSubtree(e.a, allowedVars, depth) && isSafeSubtree(e.b, allowedVars, depth);
      case 'call': {
        if (e.f === helper.name) return false;
        const callee = fns.get(e.f);
        if (
          callee === undefined ||
          callee.recursive ||
          callee.params.length > 3 ||
          !callee.params.every((p) => p.ty.k === 'nat' || p.ty.k === 'bool') ||
          (callee.ret.k !== 'nat' && callee.ret.k !== 'bool') ||
          stmtHasLargeNatLiteral(callee.body, 2)
        ) {
          return false;
        }
        if (!e.args.every((arg) => isSafeSubtree(arg, allowedVars, depth))) return false;
        const checkCalleeStmt = (st: Stmt, cVars: ReadonlySet<string>): boolean => {
          switch (st.k) {
            case 'unreachable':
              return false;
            case 'ret':
              return isSafeSubtree(st.e, cVars, depth + 1);
            case 'let': {
              if (!isSafeSubtree(st.e, cVars, depth + 1)) return false;
              const next = new Set(cVars);
              next.add(st.n);
              return checkCalleeStmt(st.body, next);
            }
            case 'match': {
              if (!cVars.has(st.scrut)) return false;
              if (st.ty.k !== 'nat' && st.ty.k !== 'bool') return false;
              for (const arm of st.arms) {
                const next = new Set(cVars);
                for (const b of arm.binds) next.add(b.n);
                if (!checkCalleeStmt(arm.body, next)) return false;
              }
              return st.dflt === null || checkCalleeStmt(st.dflt, cVars);
            }
          }
        };
        return checkCalleeStmt(callee.body, new Set(callee.params.map((p) => p.name)));
      }
      default:
        return false;
    }
  };

  if (helper.body.k !== 'match' || helper.body.scrut !== fuelParam.name || !isExhaustiveNatMatch(helper.body)) {
    return false;
  }
  const fuelZero = helper.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const fuelSucc = helper.body.arms.find((x) => x.ctor === 'Succ');
  const fPred = fuelSucc?.binds[0];
  if (fuelZero === undefined || fuelSucc === undefined || fPred === undefined) return false;

  const baseVars = new Set(helper.params.map((p) => p.name));
  if (exprCalls(fuelZero.k === 'ret' ? fuelZero.e : { k: 'nat', v: 0 }, helper.name)) return false;
  const isPureBaseStmt = (st: Stmt, vars: ReadonlySet<string>): boolean => {
    if (st.k === 'ret') return !exprCalls(st.e, helper.name) && isSafeSubtree(st.e, vars);
    if (st.k === 'let') {
      if (exprCalls(st.e, helper.name) || !isSafeSubtree(st.e, vars)) return false;
      const nxt = new Set(vars);
      nxt.add(st.n);
      return isPureBaseStmt(st.body, nxt);
    }
    if (st.k === 'match' && vars.has(st.scrut) && (st.ty.k === 'nat' || st.ty.k === 'bool')) {
      return (
        st.arms.every((a) => {
          const nxt = new Set(vars);
          for (const b of a.binds) nxt.add(b.n);
          return isPureBaseStmt(a.body, nxt);
        }) &&
        (st.dflt === null || isPureBaseStmt(st.dflt, vars))
      );
    }
    return false;
  };
  if (!isPureBaseStmt(fuelZero, baseVars)) return false;

  type PathConstraint =
    | { readonly k: 'nat_zero'; readonly scrut: string }
    | { readonly k: 'nat_succ'; readonly scrut: string; readonly pred: string }
    | { readonly k: 'bool_val'; readonly scrut: string; readonly want: boolean }
    | { readonly k: 'let'; readonly name: string; readonly expr: Expr };

  const substStmtLocal = (s0: Stmt, sub: ReadonlyMap<string, Expr>): Stmt => {
    switch (s0.k) {
      case 'unreachable':
        return s0;
      case 'ret':
        return { k: 'ret', e: substExpr(s0.e, sub) };
      case 'let': {
        const eSub = substExpr(s0.e, sub);
        const next = new Map(sub);
        next.delete(s0.n);
        return { ...s0, e: eSub, body: substStmtLocal(s0.body, next) };
      }
      case 'match': {
        const sv = sub.get(s0.scrut);
        const nextScrut = sv !== undefined && sv.k === 'var' ? sv.n : s0.scrut;
        return {
          ...s0,
          scrut: nextScrut,
          arms: s0.arms.map((a) => {
            const next = new Map(sub);
            for (const b of a.binds) next.delete(b.n);
            return { ...a, body: substStmtLocal(a.body, next) };
          }),
          dflt: s0.dflt !== null ? substStmtLocal(s0.dflt, sub) : null,
        };
      }
    }
  };
  let sawRecStep = false;
  const verifySuccStmt = (st: Stmt, vars: ReadonlySet<string>, path: readonly PathConstraint[]): boolean => {
    switch (st.k) {
      case 'unreachable':
        return false;
      case 'let': {
        if (exprCalls(st.e, helper.name) || !isSafeSubtree(st.e, vars)) return false;
        const nxt = new Set(vars);
        nxt.add(st.n);
        return verifySuccStmt(st.body, nxt, [...path, { k: 'let', name: st.n, expr: st.e }]);
      }
      case 'match': {
        if (!vars.has(st.scrut)) return false;
        if (st.ty.k === 'nat' && isExhaustiveNatMatch(st)) {
          const zArm = st.arms.find((x) => x.ctor === 'Zero');
          const sArm = st.arms.find((x) => x.ctor === 'Succ');
          const pb = sArm?.binds[0];
          if (zArm === undefined || sArm === undefined || pb === undefined) return false;
          if (!verifySuccStmt(zArm.body, vars, [...path, { k: 'nat_zero', scrut: st.scrut }])) return false;
          const nxt = new Set(vars);
          nxt.add(pb.n);
          return verifySuccStmt(sArm.body, nxt, [...path, { k: 'nat_succ', scrut: st.scrut, pred: pb.n }]);
        }
        if (st.ty.k === 'bool' && isExhaustiveBoolMatch(st)) {
          const tArm = st.arms.find((x) => x.ctor === 'True');
          const fArm = st.arms.find((x) => x.ctor === 'False');
          if (tArm === undefined || fArm === undefined) return false;
          return (
            verifySuccStmt(tArm.body, vars, [...path, { k: 'bool_val', scrut: st.scrut, want: true }]) &&
            verifySuccStmt(fArm.body, vars, [...path, { k: 'bool_val', scrut: st.scrut, want: false }])
          );
        }
        return false;
      }
      case 'ret': {
        if (st.e.k === 'call' && st.e.f !== helper.name && !st.e.args.some((a) => exprCalls(a, helper.name))) {
          const callE = st.e;
          const stepFn = fns.get(callE.f);
          if (
            stepFn !== undefined &&
            stepFn.ret.k === 'nat' &&
            stepFn.params.length === callE.args.length &&
            stepFn.params.every((p) => p.ty.k === 'nat' || p.ty.k === 'bool') &&
            !stmtHasLargeNatLiteral(stepFn.body, 2)
          ) {
            const subst = new Map<string, Expr>();
            let argsSafe = true;
            stepFn.params.forEach((p, idx) => {
              const arg = callE.args[idx];
              if (arg === undefined || !isSafeSubtree(arg, vars)) argsSafe = false;
              else subst.set(p.name, arg);
            });
            if (argsSafe) {
              let inlined: Stmt = substStmtLocal(stepFn.body, subst);
              if (inlined.k === 'match' && !vars.has(inlined.scrut)) {
                const scrutExpr = subst.get(inlined.scrut);
                if (scrutExpr !== undefined) {
                  const tmpName = `__divmod_cond_${path.length}`;
                  inlined = {
                    k: 'let',
                    n: tmpName,
                    ty: inlined.ty,
                    e: scrutExpr,
                    body: { ...inlined, scrut: tmpName },
                  };
                }
              }
              return verifySuccStmt(inlined, vars, path);
            }
          }
        }
        if (!exprCalls(st.e, helper.name)) {
          return isSafeSubtree(st.e, vars);
        }
        let recCall: Expr;
        if (wantOp === 'div' && accParam === undefined) {
          const pc = extractPlusConst(st.e);
          if (pc === null || pc.offset !== 1) return false;
          recCall = pc.base;
        } else {
          recCall = st.e;
        }
        if (
          recCall.k !== 'call' ||
          recCall.f !== helper.name ||
          recCall.args.length !== helper.params.length ||
          recCall.args.some((a) => exprCalls(a, helper.name))
        ) {
          return false;
        }
        const nextFuel = recCall.args[fuelIdx];
        const nextRem = recCall.args[remIdx];
        const nextDiv = recCall.args[divIdx];
        if (
          nextFuel === undefined ||
          nextFuel.k !== 'var' ||
          nextFuel.n !== fPred.n ||
          nextRem === undefined ||
          nextDiv === undefined ||
          !isSafeSubtree(nextRem, vars) ||
          !isSafeSubtree(nextDiv, vars)
        ) {
          return false;
        }
        if (accParam !== undefined) {
          const nextAcc = recCall.args[accIdx];
          if (nextAcc === undefined) return false;
          const pcAcc = extractPlusConst(nextAcc);
          if (pcAcc === null || pcAcc.offset !== 1 || pcAcc.base.k !== 'var' || pcAcc.base.n !== accParam.name) {
            return false;
          }
        }
        try {
          let checkedPairs = 0;
          for (let dParamVal = divisorOffset === 0 ? 1 : 0; dParamVal <= 10; dParamVal++) {
            const actualDiv = dParamVal + divisorOffset;
            for (let rVal = actualDiv; rVal <= actualDiv + 10; rVal++) {
              const env = new Map<string, V>([
                [fuelParam.name, rVal + 1],
                [fPred.n, rVal],
                [remParam.name, rVal],
                [divParam.name, dParamVal],
              ]);
              if (accParam !== undefined) env.set(accParam.name, 0);
              let feasible = true;
              for (const c of path) {
                if (c.k === 'let') {
                  env.set(c.name, evalExpr(fns, c.expr, env));
                } else if (c.k === 'nat_zero') {
                  if (env.get(c.scrut) !== 0) {
                    feasible = false;
                    break;
                  }
                } else if (c.k === 'nat_succ') {
                  const sv = env.get(c.scrut);
                  if (typeof sv !== 'number' || sv < 1) {
                    feasible = false;
                    break;
                  }
                  env.set(c.pred, sv - 1);
                } else if (c.k === 'bool_val') {
                  if (env.get(c.scrut) !== c.want) {
                    feasible = false;
                    break;
                  }
                }
              }
              if (!feasible) continue;
              checkedPairs++;
              if (evalExpr(fns, nextDiv, env) !== dParamVal) return false;
              if (evalExpr(fns, nextRem, env) !== rVal - actualDiv) return false;
            }
          }
          if (checkedPairs === 0) return false;
          sawRecStep = true;
          return true;
        } catch {
          return false;
        }
      }
    }
  };

  const initSuccVars = new Set(baseVars);
  initSuccVars.add(fPred.n);
  return verifySuccStmt(fuelSucc.body, initSuccVars, []) && sawRecStep;
}

function structuralNatFuelDivMod(
  fns: ReadonlyMap<string, Fn>,
  f: Fn,
): { readonly op: 'div' | 'mod'; readonly swapped: boolean } | undefined {
  const [p0, p1] = f.params;
  if (
    f.recursive ||
    f.params.length !== 2 ||
    p0 === undefined ||
    p1 === undefined ||
    p0.ty.k !== 'nat' ||
    p1.ty.k !== 'nat' ||
    f.ret.k !== 'nat' ||
    stmtHasLargeNatLiteral(f.body, 2)
  ) {
    return undefined;
  }

  const unwrapSimpleRet = (st: Stmt, env: ReadonlyMap<string, Expr>): Expr | null => {
    if (st.k === 'ret') return substExpr(st.e, env);
    if (st.k === 'let') {
      const bound = substExpr(st.e, env);
      const next = new Map(env);
      next.set(st.n, bound);
      return unwrapSimpleRet(st.body, next);
    }
    return null;
  };

  type WrapperCallCand = {
    readonly callExpr: Expr & { k: 'call' };
    readonly num: Param;
    readonly den: Param;
    readonly swapped: boolean;
    readonly denPredName: string | null;
  };
  const cands: WrapperCallCand[] = [];
  const directCall = unwrapSimpleRet(f.body, new Map());
  if (directCall !== null && directCall.k === 'call') {
    cands.push({ callExpr: directCall, num: p0, den: p1, swapped: false, denPredName: null });
    cands.push({ callExpr: directCall, num: p1, den: p0, swapped: true, denPredName: null });
  }
  if (f.body.k === 'match' && f.body.ty.k === 'nat' && isExhaustiveNatMatch(f.body)) {
    const denIsP1 = f.body.scrut === p1.name;
    const denIsP0 = f.body.scrut === p0.name;
    if (denIsP1 || denIsP0) {
      const num = denIsP1 ? p0 : p1;
      const den = denIsP1 ? p1 : p0;
      const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
      const dp = sArm?.binds[0];
      if (sArm !== undefined && dp !== undefined) {
        const succCall = unwrapSimpleRet(sArm.body, new Map());
        if (succCall !== null && succCall.k === 'call') {
          cands.push({ callExpr: succCall, num, den, swapped: denIsP0, denPredName: dp.n });
        }
      }
    }
  }

  for (const cand of cands) {
    const helper = fns.get(cand.callExpr.f);
    if (
      helper === undefined ||
      !helper.recursive ||
      helper.ret.k !== 'nat' ||
      (helper.params.length !== 3 && helper.params.length !== 4) ||
      !helper.params.every((p) => p.ty.k === 'nat') ||
      cand.callExpr.args.length !== helper.params.length
    ) {
      continue;
    }
    const nParams = helper.params.length;
    for (let fuelIdx = 0; fuelIdx < nParams; fuelIdx++) {
      for (let remIdx = 0; remIdx < nParams; remIdx++) {
        if (remIdx === fuelIdx) continue;
        for (let divIdx = 0; divIdx < nParams; divIdx++) {
          if (divIdx === fuelIdx || divIdx === remIdx) continue;
          const accIdx = nParams === 4 ? 6 - fuelIdx - remIdx - divIdx : -1;
          const fuelArg = cand.callExpr.args[fuelIdx];
          const remArg = cand.callExpr.args[remIdx];
          const divArg = cand.callExpr.args[divIdx];
          if (
            fuelArg === undefined ||
            remArg === undefined ||
            divArg === undefined ||
            remArg.k !== 'var' ||
            remArg.n !== cand.num.name
          ) {
            continue;
          }
          if (accIdx >= 0) {
            const accArg = cand.callExpr.args[accIdx];
            if (accArg === undefined || accArg.k !== 'nat' || accArg.v !== 0) continue;
          }
          let divisorOffset = -1;
          if (divArg.k === 'var' && divArg.n === cand.den.name) {
            divisorOffset = 0;
          } else if (cand.denPredName !== null && exprEqualsVarPlusConst(divArg, cand.denPredName, 1)) {
            divisorOffset = 0;
          } else if (cand.denPredName !== null && divArg.k === 'var' && divArg.n === cand.denPredName) {
            divisorOffset = 1;
          }
          if (divisorOffset < 0) continue;

          const allowedFuelVars = new Set<string>([cand.num.name, cand.den.name]);
          if (cand.denPredName !== null) allowedFuelVars.add(cand.denPredName);
          const lin = extractLinearNatTerms(fuelArg, allowedFuelVars, null);
          if (lin === null || lin.constOffset < 0 || (lin.coeffs.get(cand.num.name) ?? 0) < 1) continue;

          for (const wantOp of ['div', 'mod'] as const) {
            if (
              isPureFuelDivModHelper(fns, helper, fuelIdx, remIdx, divIdx, accIdx, divisorOffset, wantOp) &&
              verifyBinCandidate(fns, f, wantOp, cand.swapped)
            ) {
              return { op: wantOp, swapped: cand.swapped };
            }
          }
        }
      }
    }
  }
  return undefined;
}

function exprHasExpNatOp(root: Expr): boolean {
  if (root.k === 'natbin' && (root.op === 'shl' || root.op === 'pow' || root.op === 'geom')) return true;
  return children(root).some(exprHasExpNatOp);
}

function verifyUnaryExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, paramName: string, cand: Expr): boolean {
  const isExpCand = exprHasExpNatOp(cand);
  const values: number[] = [];
  for (let u = 0; u <= (isExpCand ? 10 : 64); u++) values.push(u);
  if (!isExpCand) {
    for (const [x] of pairs(900005n, 64, 256n)) values.push(x);
  }
  for (const u of values) {
    const env = new Map<string, V>([[paramName, u]]);
    let lhs: V | null = null;
    let lhsErr = false;
    try {
      lhs = evalFn(fns, f, [u]);
    } catch {
      lhsErr = true;
    }
    let rhs: V | null = null;
    let rhsErr = false;
    try {
      rhs = evalExpr(fns, cand, env);
    } catch {
      rhsErr = true;
    }
    if (lhsErr !== rhsErr) return false;
    if (!lhsErr && lhs !== rhs) return false;
  }
  return true;
}

function verifyCondExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, cand: Expr): boolean {
  try {
    if (f.params.length === 1 && f.params[0] !== undefined) {
      const p0 = f.params[0];
      for (const b of [false, true]) {
        const env = new Map<string, V>([[p0.name, b]]);
        if (evalFn(fns, f, [b]) !== evalExpr(fns, cand, env)) return false;
      }
      return true;
    }
    if (f.params.length === 2 && f.params[0] !== undefined && f.params[1] !== undefined) {
      const [p0, p1] = f.params;
      for (const b of [false, true]) {
        for (let n = 0; n <= 32; n++) {
          const args: V[] = p0.ty.k === 'bool' ? [b, n] : [n, b];
          const env = new Map<string, V>([
            [p0.name, args[0] ?? false],
            [p1.name, args[1] ?? 0],
          ]);
          if (evalFn(fns, f, args) !== evalExpr(fns, cand, env)) return false;
        }
      }
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

function extractLinearNatTerms(
  root: Expr,
  allowedVars: ReadonlySet<string>,
  selfCallKey: { readonly fnName: string; readonly argVar: string } | null,
  allowScaledSelf = false,
): { readonly constOffset: number; readonly coeffs: ReadonlyMap<string, number>; readonly selfCalls: number } | null {
  let constOffset = 0;
  const coeffs = new Map<string, number>();
  let selfCalls = 0;
  const walk = (e: Expr, scale: number): boolean => {
    if (e.k === 'nat') {
      constOffset += e.v * scale;
      return constOffset <= MAX_SAFE_NAT;
    }
    if (e.k === 'var' && e.ty.k === 'nat' && allowedVars.has(e.n)) {
      coeffs.set(e.n, (coeffs.get(e.n) ?? 0) + scale);
      return true;
    }
    if (
      selfCallKey !== null &&
      (allowScaledSelf || scale === 1) &&
      e.k === 'call' &&
      e.f === selfCallKey.fnName &&
      e.args.length === 1 &&
      e.args[0]?.k === 'var' &&
      e.args[0].n === selfCallKey.argVar
    ) {
      selfCalls += scale;
      return allowScaledSelf ? selfCalls <= 0x3fffffff : selfCalls <= 1;
    }
    if (e.k === 'natbin' && e.op === 'add') {
      return walk(e.a, scale) && walk(e.b, scale);
    }
    if (e.k === 'natun' && e.op === 'double') {
      return scale <= 0x1fffffff && walk(e.a, scale * 2);
    }
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 0 && scale * e.a.v <= 0x3fffffff) return walk(e.b, scale * e.a.v);
      if (e.b.k === 'nat' && e.b.v >= 0 && scale * e.b.v <= 0x3fffffff) return walk(e.a, scale * e.b.v);
    }
    return false;
  };
  if (!walk(root, 1)) return null;
  return { constOffset, coeffs, selfCalls };
}

function buildNatPolyExpr(nVar: Expr, baseExpr: Expr | null, c0: number, beta: number, alpha: number): Expr {
  const terms: Expr[] = [];
  if (baseExpr !== null) terms.push(baseExpr);
  if (c0 > 0) terms.push({ k: 'nat', v: c0 });
  if (beta === 1) terms.push(nVar);
  else if (beta === 2) terms.push({ k: 'natun', op: 'double', a: nVar });
  else if (beta > 2) terms.push({ k: 'natbin', op: 'mul', a: nVar, b: { k: 'nat', v: beta } });
  if (alpha > 0) {
    const tri: Expr = { k: 'natun', op: 'tri', a: nVar };
    if (alpha === 1) terms.push(tri);
    else if (alpha === 2) terms.push({ k: 'natun', op: 'double', a: tri });
    else terms.push({ k: 'natbin', op: 'mul', a: tri, b: { k: 'nat', v: alpha } });
  }
  const [firstTerm, ...restTerms] = terms;
  if (firstTerm === undefined) return { k: 'nat', v: 0 };
  let acc: Expr = firstTerm;
  for (const term of restTerms) {
    acc = { k: 'natbin', op: 'add', a: acc, b: term };
  }
  return acc;
}

function extractCubicNatPolyFromUnaryStep(
  e0: Expr,
  scrutName: string,
  predName: string,
  fnName: string,
  zVal: number,
): Expr | null {
  const allowed = new Set([predName, scrutName]);
  let selfCount = 0;
  let sqCoeff = 0; // sum_{p=0}^{n-1} p^2 = sum_sq(n)
  let tetraCoeff = 0; // sum_{p=0}^{n-1} tri(p+1) = tetra(n)
  let tetraShiftCoeff = 0; // sum_{p=0}^{n-1} tri(p) = tetra(sub(n, 1))
  let pCoeff = 0; // sum_{p=0}^{n-1} p = tri(n)
  let cCoeff = 0; // sum_{p=0}^{n-1} 1 = n

  const asLinearInP = (x: Expr): { readonly u: number; readonly v: number } | null => {
    const l = extractLinearNatTerms(x, allowed, null);
    if (l === null || l.selfCalls !== 0) return null;
    const sc = l.coeffs.get(scrutName) ?? 0;
    return { u: (l.coeffs.get(predName) ?? 0) + sc, v: l.constOffset + sc };
  };

  const walk = (e: Expr, scale: number): boolean => {
    if (
      scale === 1 &&
      e.k === 'call' &&
      e.f === fnName &&
      e.args.length === 1 &&
      e.args[0]?.k === 'var' &&
      e.args[0].n === predName
    ) {
      selfCount += 1;
      return selfCount <= 1;
    }
    if (e.k === 'natbin' && e.op === 'add') {
      return walk(e.a, scale) && walk(e.b, scale);
    }
    if (e.k === 'natun' && e.op === 'double') {
      return scale <= 0x1fffffff && walk(e.a, scale * 2);
    }
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 0 && scale * e.a.v <= 0x3fffffff) return walk(e.b, scale * e.a.v);
      if (e.b.k === 'nat' && e.b.v >= 0 && scale * e.b.v <= 0x3fffffff) return walk(e.a, scale * e.b.v);
      const la = asLinearInP(e.a);
      const lb = asLinearInP(e.b);
      if (la !== null && lb !== null) {
        sqCoeff += scale * la.u * lb.u;
        pCoeff += scale * (la.u * lb.v + la.v * lb.u);
        cCoeff += scale * (la.v * lb.v);
        return true;
      }
      return false;
    }
    if (e.k === 'natun' && e.op === 'tri') {
      const inner = asLinearInP(e.a);
      if (inner !== null && inner.u === 1 && inner.v === 1) {
        tetraCoeff += scale;
        return true;
      }
      if (inner !== null && inner.u === 1 && inner.v === 0) {
        tetraShiftCoeff += scale;
        return true;
      }
      return false;
    }
    const lin = asLinearInP(e);
    if (lin !== null) {
      pCoeff += scale * lin.u;
      cCoeff += scale * lin.v;
      return true;
    }
    return false;
  };

  if (!walk(e0, 1) || selfCount !== 1) return null;
  if (sqCoeff === 0 && tetraCoeff === 0 && tetraShiftCoeff === 0) return null;

  // Combine tri(p) + p == tri(p + 1) into tetra(n) when both are present!
  if (tetraShiftCoeff > 0 && pCoeff > 0) {
    const merged = Math.min(tetraShiftCoeff, pCoeff);
    tetraShiftCoeff -= merged;
    pCoeff -= merged;
    tetraCoeff += merged;
  }

  const nVar: Expr = { k: 'var', n: scrutName, ty: NAT };
  const scaleTerm = (factor: number, core: Expr): Expr =>
    factor === 1
      ? core
      : factor === 2
        ? { k: 'natun', op: 'double', a: core }
        : { k: 'natbin', op: 'mul', a: core, b: { k: 'nat', v: factor } };

  const terms: Expr[] = [];
  if (zVal > 0) terms.push({ k: 'nat', v: zVal });
  if (cCoeff > 0) terms.push(scaleTerm(cCoeff, nVar));
  if (pCoeff > 0) terms.push(scaleTerm(pCoeff, { k: 'natun', op: 'tri', a: nVar }));
  if (sqCoeff > 0) terms.push(scaleTerm(sqCoeff, { k: 'natun', op: 'sum_sq', a: nVar }));
  if (tetraCoeff > 0) terms.push(scaleTerm(tetraCoeff, { k: 'natun', op: 'tetra', a: nVar }));
  if (tetraShiftCoeff > 0) {
    terms.push(
      scaleTerm(tetraShiftCoeff, {
        k: 'natun',
        op: 'tetra',
        a: { k: 'natbin', op: 'sub', a: nVar, b: { k: 'nat', v: 1 } },
      }),
    );
  }
  const [first, ...rest] = terms;
  if (first === undefined) return { k: 'nat', v: 0 };
  let acc: Expr = first;
  for (const t of rest) acc = { k: 'natbin', op: 'add', a: acc, b: t };
  return acc;
}

function structuralNatTailOrPolyMulti(f: Fn, allowSelfTailAcc: boolean): Expr | undefined {
  if (!f.recursive || f.ret.k !== 'nat' || (f.params.length !== 2 && f.params.length !== 3 && f.params.length !== 4))
    return undefined;
  if (f.params.some((x) => x.ty.k !== 'nat')) return undefined;
  const fBody = f.body;
  if (fBody.k !== 'match' || !isExhaustiveNatMatch(fBody)) return undefined;
  const scrutName = fBody.scrut;
  const scrutIdx = f.params.findIndex((x) => x.name === scrutName);
  const aParam = f.params[scrutIdx];
  if (scrutIdx < 0 || aParam === undefined) return undefined;
  const aVar: Expr = { k: 'var', n: aParam.name, ty: NAT };
  const zBody = fBody.arms.find((x) => x.ctor === 'Zero')?.body;
  const sArm = fBody.arms.find((x) => x.ctor === 'Succ');
  const pb = sArm?.binds[0];
  if (zBody?.k !== 'ret' || sArm?.body.k !== 'ret' || pb === undefined) return undefined;

  if (f.params.length === 2) {
    const bIdx = 1 - scrutIdx;
    const bParam = f.params[bIdx];
    if (bParam === undefined) return undefined;
    const bVar: Expr = { k: 'var', n: bParam.name, ty: NAT };
    const zLin = extractLinearNatTerms(zBody.e, new Set([bParam.name]), null);
    if (zLin === null || zLin.selfCalls !== 0) return undefined;
    const bBaseCoeff = zLin.coeffs.get(bParam.name) ?? 0;

    // 1. Tail-recursive accumulator: f(p, acc_next)
    if (allowSelfTailAcc && sArm.body.e.k === 'call' && sArm.body.e.f === f.name && sArm.body.e.args.length === 2) {
      const recScrut = sArm.body.e.args[scrutIdx];
      const recAcc = sArm.body.e.args[bIdx];
      if (recScrut?.k === 'var' && recScrut.n === pb.n && recAcc !== undefined) {
        if (bBaseCoeff === 1 && zLin.constOffset >= 0) {
          const accLin = extractLinearNatTerms(recAcc, new Set([bParam.name, pb.n, aParam.name]), null);
          if (accLin !== null && (accLin.coeffs.get(bParam.name) ?? 0) === 1) {
            const scrutCoeff = accLin.coeffs.get(aParam.name) ?? 0;
            const alpha = (accLin.coeffs.get(pb.n) ?? 0) + scrutCoeff;
            const beta = accLin.constOffset + scrutCoeff;
            return buildNatPolyExpr(aVar, bVar, zLin.constOffset, beta, alpha);
          }
        }
        // Tail-recursive prefix-XOR accumulator: Zero -> b, Succ(p) -> f(p, bit_xor(b, p + c))
        if (bBaseCoeff === 1 && zLin.constOffset === 0 && recAcc.k === 'natbin' && recAcc.op === 'bit_xor') {
          const xorTerm =
            recAcc.a.k === 'var' && recAcc.a.n === bParam.name
              ? recAcc.b
              : recAcc.b.k === 'var' && recAcc.b.n === bParam.name
                ? recAcc.a
                : null;
          if (xorTerm !== null) {
            const tLin = extractLinearNatTerms(xorTerm, new Set([pb.n, aParam.name]), null);
            if (tLin !== null && tLin.selfCalls === 0) {
              const sc = tLin.coeffs.get(aParam.name) ?? 0;
              const pSlope = (tLin.coeffs.get(pb.n) ?? 0) + sc;
              const cShift = tLin.constOffset + sc;
              if (pSlope === 1 && cShift >= 0) {
                const hiArg: Expr =
                  cShift === 0 ? aVar : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
                const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
                const cPx = evalNatUn('prefix_xor', cShift);
                const rangeXor: Expr =
                  cPx === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: { k: 'nat', v: cPx } };
                return { k: 'natbin', op: 'bit_xor', a: bVar, b: rangeXor };
              }
            }
          }
        }
        // Tail-recursive saturating subtraction: Zero -> b, Succ(p) -> f(p, sub(b, k))
        if (
          bBaseCoeff === 1 &&
          zLin.constOffset === 0 &&
          recAcc.k === 'natbin' &&
          recAcc.op === 'sub' &&
          recAcc.a.k === 'var' &&
          recAcc.a.n === bParam.name &&
          recAcc.b.k === 'nat' &&
          recAcc.b.v >= 1
        ) {
          const rhs: Expr =
            recAcc.b.v === 1 ? aVar : { k: 'natbin', op: 'mul', a: aVar, b: { k: 'nat', v: recAcc.b.v } };
          return { k: 'natbin', op: 'sub', a: bVar, b: rhs };
        }
      }
    }

    // 2. Non-tail binary offset series: Zero -> b + c0, Succ(p) -> (alpha * p + beta) + f(p, b)
    if (bBaseCoeff === 1 && zLin.constOffset >= 0) {
      const rawTerms: Expr[] = [];
      const collect = (x: Expr): void => {
        if (x.k === 'natbin' && x.op === 'add') {
          collect(x.a);
          collect(x.b);
        } else rawTerms.push(x);
      };
      collect(sArm.body.e);
      const recIdx = rawTerms.findIndex(
        (t) =>
          t.k === 'call' &&
          t.f === f.name &&
          t.args.length === 2 &&
          t.args[scrutIdx]?.k === 'var' &&
          t.args[scrutIdx]?.n === pb.n &&
          t.args[bIdx]?.k === 'var' &&
          t.args[bIdx]?.n === bParam.name,
      );
      if (recIdx >= 0) {
        const rest = rawTerms.filter((_, idx) => idx !== recIdx);
        let restExpr: Expr = { k: 'nat', v: 0 };
        for (const r of rest) restExpr = { k: 'natbin', op: 'add', a: restExpr, b: r };
        const stepLin = extractLinearNatTerms(restExpr, new Set([pb.n, aParam.name]), null);
        if (stepLin !== null) {
          const scrutCoeff = stepLin.coeffs.get(aParam.name) ?? 0;
          const alpha = (stepLin.coeffs.get(pb.n) ?? 0) + scrutCoeff;
          const beta = stepLin.constOffset + scrutCoeff;
          return buildNatPolyExpr(aVar, bVar, zLin.constOffset, beta, alpha);
        }
      }
    }

    // 2b. Non-tail binary shifted range XOR: Zero -> c0 (or b), Succ(p) -> bit_xor(b + p + c, f(p, b))
    if (
      (bBaseCoeff === 0 || bBaseCoeff === 1) &&
      zLin.constOffset >= 0 &&
      sArm.body.e.k === 'natbin' &&
      sArm.body.e.op === 'bit_xor'
    ) {
      const isRecCall = (x: Expr): boolean =>
        x.k === 'call' &&
        x.f === f.name &&
        x.args.length === 2 &&
        x.args[scrutIdx]?.k === 'var' &&
        x.args[scrutIdx]?.n === pb.n &&
        x.args[bIdx]?.k === 'var' &&
        x.args[bIdx]?.n === bParam.name;
      const xorOther = isRecCall(sArm.body.e.b) ? sArm.body.e.a : isRecCall(sArm.body.e.a) ? sArm.body.e.b : null;
      if (xorOther !== null) {
        const tLin = extractLinearNatTerms(xorOther, new Set([bParam.name, pb.n, aParam.name]), null);
        if (tLin !== null && tLin.selfCalls === 0) {
          const sc = tLin.coeffs.get(aParam.name) ?? 0;
          const pSlope = (tLin.coeffs.get(pb.n) ?? 0) + sc;
          const bSlope = tLin.coeffs.get(bParam.name) ?? 0;
          const cShift = tLin.constOffset + sc;
          if (pSlope === 1 && (bSlope === 0 || bSlope === 1) && cShift >= 0) {
            const loBase: Expr =
              bSlope === 1
                ? cShift === 0
                  ? bVar
                  : { k: 'natbin', op: 'add', a: bVar, b: { k: 'nat', v: cShift } }
                : { k: 'nat', v: cShift };
            const hiArg: Expr =
              bSlope === 1
                ? { k: 'natbin', op: 'add', a: loBase, b: aVar }
                : cShift === 0
                  ? aVar
                  : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
            const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
            const pxLo: Expr =
              bSlope === 1
                ? { k: 'natun', op: 'prefix_xor', a: loBase }
                : { k: 'nat', v: evalNatUn('prefix_xor', cShift) };
            let res: Expr = pxLo.k === 'nat' && pxLo.v === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: pxLo };
            if (bBaseCoeff === 1) res = { k: 'natbin', op: 'bit_xor', a: res, b: bVar };
            if (zLin.constOffset > 0) {
              res = { k: 'natbin', op: 'bit_xor', a: res, b: { k: 'nat', v: zLin.constOffset } };
            }
            return res;
          }
        }
      }
    }
  }

  // 3. 3-arg tail-recursive mul/linear accumulator: f(0n, step, acc) = acc; f(1n+p, step, acc) = f(p, step, acc + step)
  if (allowSelfTailAcc && f.params.length === 3 && zBody.e.k === 'var') {
    const zVarName = zBody.e.n;
    const accIdx = f.params.findIndex((x) => x.name === zVarName);
    const stepIdx = [0, 1, 2].find((i) => i !== scrutIdx && i !== accIdx) ?? -1;
    const stepParam = f.params[stepIdx];
    const accParam = f.params[accIdx];
    if (
      stepParam !== undefined &&
      accParam !== undefined &&
      sArm.body.e.k === 'call' &&
      sArm.body.e.f === f.name &&
      sArm.body.e.args.length === 3
    ) {
      const recScrut = sArm.body.e.args[scrutIdx];
      const recStep = sArm.body.e.args[stepIdx];
      const recAcc = sArm.body.e.args[accIdx];
      if (
        recScrut?.k === 'var' &&
        recScrut.n === pb.n &&
        recStep?.k === 'var' &&
        recStep.n === stepParam.name &&
        recAcc !== undefined
      ) {
        const accLin = extractLinearNatTerms(recAcc, new Set([accParam.name, stepParam.name]), null);
        if (
          accLin !== null &&
          (accLin.coeffs.get(accParam.name) ?? 0) === 1 &&
          (accLin.coeffs.get(stepParam.name) ?? 0) === 1 &&
          accLin.constOffset === 0
        ) {
          return {
            k: 'natbin',
            op: 'add',
            a: { k: 'var', n: accParam.name, ty: NAT },
            b: { k: 'natbin', op: 'mul', a: aVar, b: { k: 'var', n: stepParam.name, ty: NAT } },
          };
        }
        // 3b. Tail-recursive pow_acc: f(0n, base, acc) = acc; f(1n+p, base, acc) = f(p, base, acc * base)
        if (
          recAcc.k === 'natbin' &&
          recAcc.op === 'mul' &&
          ((recAcc.a.k === 'var' &&
            recAcc.a.n === accParam.name &&
            recAcc.b.k === 'var' &&
            recAcc.b.n === stepParam.name) ||
            (recAcc.b.k === 'var' &&
              recAcc.b.n === accParam.name &&
              recAcc.a.k === 'var' &&
              recAcc.a.n === stepParam.name))
        ) {
          return {
            k: 'natbin',
            op: 'mul',
            a: { k: 'var', n: accParam.name, ty: NAT },
            b: { k: 'natbin', op: 'pow', a: { k: 'var', n: stepParam.name, ty: NAT }, b: aVar },
          };
        }
      }
    }
  }

  // 4. 4-arg tail-recursive arithmetic progression sum (Bend2 strideSum):
  //    f(0n, cur, step, acc) = acc; f(1n+p, cur, step, acc) = f(p, cur + step, step, acc + cur)
  //    => acc + fuel * cur + step * nat_tri(fuel)
  if (allowSelfTailAcc && f.params.length === 4 && zBody.e.k === 'var') {
    const accVarName = zBody.e.n;
    const accIdx = f.params.findIndex((x) => x.name === accVarName);
    if (
      accIdx >= 0 &&
      accIdx !== scrutIdx &&
      sArm.body.e.k === 'call' &&
      sArm.body.e.f === f.name &&
      sArm.body.e.args.length === 4
    ) {
      const callArgs = sArm.body.e.args;
      if (callArgs[scrutIdx]?.k === 'var' && callArgs[scrutIdx].n === pb.n) {
        const remIdxs = [0, 1, 2, 3].filter((i) => i !== scrutIdx && i !== accIdx);
        const stepIdx = remIdxs.find((i) => {
          const arg = callArgs[i];
          const prm = f.params[i];
          return arg?.k === 'var' && prm !== undefined && arg.n === prm.name;
        });
        const curIdx = remIdxs.find((i) => i !== stepIdx);
        const curParam = curIdx !== undefined ? f.params[curIdx] : undefined;
        const stepParam = stepIdx !== undefined ? f.params[stepIdx] : undefined;
        const accParam = f.params[accIdx];
        const nextCur = curIdx !== undefined ? callArgs[curIdx] : undefined;
        const nextAcc = callArgs[accIdx];
        if (
          curParam !== undefined &&
          stepParam !== undefined &&
          accParam !== undefined &&
          nextCur !== undefined &&
          nextAcc !== undefined
        ) {
          const curLin = extractLinearNatTerms(nextCur, new Set([curParam.name, stepParam.name]), null);
          const accLin = extractLinearNatTerms(nextAcc, new Set([accParam.name, curParam.name]), null);
          if (
            curLin !== null &&
            curLin.constOffset === 0 &&
            (curLin.coeffs.get(curParam.name) ?? 0) === 1 &&
            (curLin.coeffs.get(stepParam.name) ?? 0) === 1 &&
            accLin !== null &&
            accLin.constOffset === 0 &&
            (accLin.coeffs.get(accParam.name) ?? 0) === 1 &&
            (accLin.coeffs.get(curParam.name) ?? 0) === 1
          ) {
            return {
              k: 'natbin',
              op: 'add',
              a: {
                k: 'natbin',
                op: 'add',
                a: { k: 'var', n: accParam.name, ty: NAT },
                b: { k: 'natbin', op: 'mul', a: aVar, b: { k: 'var', n: curParam.name, ty: NAT } },
              },
              b: {
                k: 'natbin',
                op: 'mul',
                a: { k: 'var', n: stepParam.name, ty: NAT },
                b: { k: 'natun', op: 'tri', a: aVar },
              },
            };
          }
        }
      }
    }
  }
  return undefined;
}

function verifyMultiNatExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, cand: Expr): boolean {
  try {
    if (f.params.length === 2) {
      const [p0, p1] = f.params;
      if (p0 === undefined || p1 === undefined) return false;
      for (let u = 0; u <= 14; u++) {
        for (let v = 0; v <= 14; v++) {
          const env = new Map<string, V>([
            [p0.name, u],
            [p1.name, v],
          ]);
          if (evalFn(fns, f, [u, v]) !== evalExpr(fns, cand, env)) return false;
        }
      }
      return true;
    }
    if (f.params.length === 3) {
      const [p0, p1, p2] = f.params;
      if (p0 === undefined || p1 === undefined || p2 === undefined) return false;
      for (let u = 0; u <= 5; u++) {
        for (let v = 0; v <= 5; v++) {
          for (let w = 0; w <= 4; w++) {
            const env = new Map<string, V>([
              [p0.name, u],
              [p1.name, v],
              [p2.name, w],
            ]);
            if (evalFn(fns, f, [u, v, w]) !== evalExpr(fns, cand, env)) return false;
          }
        }
      }
      return true;
    }
    if (f.params.length === 4) {
      const [p0, p1, p2, p3] = f.params;
      if (p0 === undefined || p1 === undefined || p2 === undefined || p3 === undefined) return false;
      for (let u = 0; u <= 4; u++) {
        for (let v = 0; v <= 4; v++) {
          for (let w = 0; w <= 3; w++) {
            for (let z = 0; z <= 3; z++) {
              const env = new Map<string, V>([
                [p0.name, u],
                [p1.name, v],
                [p2.name, w],
                [p3.name, z],
              ]);
              if (evalFn(fns, f, [u, v, w, z]) !== evalExpr(fns, cand, env)) return false;
            }
          }
        }
      }
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

function lowerNatOp(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  if (f.ret.k !== 'nat') return f;
  const condCand = structuralNatCond(f);
  if (condCand !== undefined && verifyCondExprCandidate(fns, f, condCand)) {
    return { ...f, recursive: false, body: { k: 'ret', e: condCand } };
  }
  if (f.params.length === 2 && f.params[0]?.ty.k === 'nat' && f.params[1]?.ty.k === 'nat') {
    const a = f.params[0];
    const b = f.params[1];
    const structRes = structuralNatBin(f);
    if (structRes !== undefined && verifyBinCandidate(fns, f, structRes.op, structRes.swapped === true)) {
      const lhs = structRes.swapped === true ? b : a;
      const rhs = structRes.swapped === true ? a : b;
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'natbin',
            op: structRes.op,
            a: { k: 'var', n: lhs.name, ty: NAT },
            b: { k: 'var', n: rhs.name, ty: NAT },
          },
        },
      };
    }
    const namedOp = NAMED_NAT_BIN.get(bareName(f.name));
    if (namedOp !== undefined && verifyBinCandidate(fns, f, namedOp)) {
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: { k: 'natbin', op: namedOp, a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'var', n: b.name, ty: NAT } },
        },
      };
    }
    const fuelDivMod = structuralNatFuelDivMod(fns, f);
    if (fuelDivMod !== undefined) {
      const lhs = fuelDivMod.swapped ? b : a;
      const rhs = fuelDivMod.swapped ? a : b;
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'natbin',
            op: fuelDivMod.op,
            a: { k: 'var', n: lhs.name, ty: NAT },
            b: { k: 'var', n: rhs.name, ty: NAT },
          },
        },
      };
    }
  }
  const polyMulti = structuralNatTailOrPolyMulti(f, false);
  if (polyMulti !== undefined && verifyMultiNatExprCandidate(fns, f, polyMulti)) {
    return { ...f, recursive: false, body: { k: 'ret', e: polyMulti } };
  }
  if (f.params.length === 1 && f.params[0]?.ty.k === 'nat') {
    const a = f.params[0];
    const structUnary = structuralNatUnary(f);
    if (structUnary !== undefined && verifyUnaryExprCandidate(fns, f, a.name, structUnary)) {
      return { ...f, recursive: false, body: { k: 'ret', e: structUnary } };
    }
    const fuelLogOp = structuralNatFuelHalvingLog(fns, f);
    if (fuelLogOp !== undefined) {
      return {
        ...f,
        recursive: false,
        body: { k: 'ret', e: { k: 'natun', op: fuelLogOp, a: { k: 'var', n: a.name, ty: NAT } } },
      };
    }
    const bn = bareName(f.name);
    if (bn === 'popcount' && verifyUnCandidate(fns, f, 'popcount')) {
      return {
        ...f,
        recursive: false,
        body: { k: 'ret', e: { k: 'natun', op: 'popcount', a: { k: 'var', n: a.name, ty: NAT } } },
      };
    }
    if (bn === 'ctz') {
      for (const variant of ['ctz_z0', 'ctz_z64'] as const) {
        if (verifyUnCandidate(fns, f, variant)) {
          return {
            ...f,
            recursive: false,
            body: { k: 'ret', e: { k: 'natun', op: variant, a: { k: 'var', n: a.name, ty: NAT } } },
          };
        }
      }
    }
  }
  return f;
}

function children(e: Expr): Expr[] {
  switch (e.k) {
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return [e.a, e.b];
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return [e.a];
    case 'cons':
      return [e.h, e.t];
    case 'ctor':
    case 'call':
      return e.args;
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return [];
  }
}

function withChildren(e: Expr, f: (x: Expr) => Expr): Expr {
  switch (e.k) {
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return { ...e, a: f(e.a), b: f(e.b) };
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return { ...e, a: f(e.a) };
    case 'cons':
      return { ...e, h: f(e.h), t: f(e.t) };
    case 'ctor':
    case 'call':
      return { ...e, args: e.args.map(f) };
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
  }
}

function shareCalls(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  let bound = 0;
  const ret = (e: Expr): Stmt => {
    const seen = new Map<string, number>();
    const count = (x: Expr): void => {
      if (x.k === 'call') seen.set(JSON.stringify(x), (seen.get(JSON.stringify(x)) ?? 0) + 1);
      children(x).forEach(count);
    };
    count(e);
    const lets: { n: string; ty: Ty; e: Expr }[] = [];
    const names = new Map<string, Expr>();
    const share = (x: Expr): Expr => {
      const y = withChildren(x, share);
      if (x.k !== 'call') return y;
      const key = JSON.stringify(x);
      if ((seen.get(key) ?? 0) < 2) return y;
      const named = names.get(key);
      if (named !== undefined) return named;
      const ty = fns.get(x.f)?.ret;
      if (ty === undefined) throw new Error(`no def ${x.f}`);
      const v: Expr = { k: 'var', n: `c${bound++}__`, ty };
      lets.push({ n: v.n, ty, e: y });
      names.set(key, v);
      return v;
    };
    const body = share(e);
    return lets.reduceRight<Stmt>((s, l) => ({ k: 'let', ...l, body: s }), { k: 'ret', e: body });
  };
  const stmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret':
        return ret(s.e);
      case 'let':
        return { ...s, body: stmt(s.body) };
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: stmt(a.body) })),
          dflt: s.dflt === null ? null : stmt(s.dflt),
        };
    }
  };
  return { ...f, body: stmt(f.body) };
}

function exprCalls(e: Expr, target: string): boolean {
  if (e.k === 'call' && e.f === target) return true;
  return children(e).some((c) => exprCalls(c, target));
}

function isSelfTailRecursive(f: Fn): boolean {
  if (!f.recursive || f.params[0] === undefined) return false;
  let sawTail = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'ret':
        if (s.e.k === 'call' && s.e.f === f.name) {
          if (s.e.args.some((a) => exprCalls(a, f.name))) return false;
          sawTail = true;
          return true;
        }
        return !exprCalls(s.e, f.name);
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'unreachable':
        return true;
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
    }
  };
  return check(f.body) && sawTail;
}

function substExpr(e: Expr, subst: ReadonlyMap<string, Expr>): Expr {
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

function asScaledNatAtom(e: Expr): { readonly key: string; readonly atom: Expr; readonly coeff: number } | null {
  if (e.k === 'var' && e.ty.k === 'nat') {
    return { key: `var:${e.n}`, atom: e, coeff: 1 };
  }
  if (e.k === 'u32tonat' && e.op === 'to_nat' && e.a.k === 'var') {
    return { key: `tonat:${e.a.n}`, atom: e, coeff: 1 };
  }
  if (e.k === 'natun' && e.op === 'double') {
    const inner = asScaledNatAtom(e.a);
    if (inner !== null && inner.coeff <= 0x3fffffff) {
      return { key: inner.key, atom: inner.atom, coeff: inner.coeff * 2 };
    }
  }
  if (e.k === 'natbin' && e.op === 'mul') {
    if (e.a.k === 'nat' && e.a.v >= 1) {
      const inner = asScaledNatAtom(e.b);
      if (inner !== null && inner.coeff * e.a.v <= 0x7fffffff) {
        return { key: inner.key, atom: inner.atom, coeff: inner.coeff * e.a.v };
      }
    }
    if (e.b.k === 'nat' && e.b.v >= 1) {
      const inner = asScaledNatAtom(e.a);
      if (inner !== null && inner.coeff * e.b.v <= 0x7fffffff) {
        return { key: inner.key, atom: inner.atom, coeff: inner.coeff * e.b.v };
      }
    }
  }
  return null;
}

function buildScaledNatAtom(atom: Expr, coeff: number): Expr {
  if (coeff === 1) return atom;
  if (coeff === 2) return { k: 'natun', op: 'double', a: atom };
  return { k: 'natbin', op: 'mul', a: atom, b: { k: 'nat', v: coeff } };
}

function simplifyLinearNatExpr(root: Expr): Expr {
  const step = withChildren(root, simplifyLinearNatExpr);
  if (step.k !== 'natbin' || step.op !== 'add') return step;

  const rawTerms: Expr[] = [];
  const collectAdd = (x: Expr): void => {
    if (x.k === 'natbin' && x.op === 'add') {
      collectAdd(x.a);
      collectAdd(x.b);
    } else {
      rawTerms.push(x);
    }
  };
  collectAdd(step);
  if (rawTerms.length < 2) return step;

  let constCount = 0;
  let constSum = 0;
  const scaledOrder: string[] = [];
  const scaledMap = new Map<string, { atom: Expr; coeff: number; count: number }>();
  const others: Expr[] = [];

  for (const term of rawTerms) {
    if (term.k === 'nat') {
      constCount += 1;
      constSum += term.v;
      continue;
    }
    const scaled = asScaledNatAtom(term);
    if (scaled !== null) {
      const prev = scaledMap.get(scaled.key);
      if (prev !== undefined) {
        prev.coeff += scaled.coeff;
        prev.count += 1;
      } else {
        scaledOrder.push(scaled.key);
        scaledMap.set(scaled.key, { atom: scaled.atom, coeff: scaled.coeff, count: 1 });
      }
      continue;
    }
    others.push(term);
  }

  const anyScaledMerged = [...scaledMap.values()].some((entry) => entry.count > 1 && entry.coeff <= 0x7fffffff);
  const canMergeConsts = constCount > 1 && constSum <= MAX_SAFE_NAT;
  const hasZeroAddend = constCount === 1 && constSum === 0 && (scaledOrder.length > 0 || others.length > 0);
  if (!anyScaledMerged && !canMergeConsts && !hasZeroAddend) return step;
  if ([...scaledMap.values()].some((entry) => entry.coeff > 0x7fffffff)) return step;

  const outTerms: Expr[] = [];
  for (const key of scaledOrder) {
    const entry = scaledMap.get(key);
    if (entry !== undefined) outTerms.push(buildScaledNatAtom(entry.atom, entry.coeff));
  }
  for (const other of others) outTerms.push(other);
  if (constCount > 0) {
    if (constSum <= MAX_SAFE_NAT) {
      if (constSum > 0 || outTerms.length === 0) outTerms.push({ k: 'nat', v: constSum });
    } else {
      for (const term of rawTerms) {
        if (term.k === 'nat') outTerms.push(term);
      }
    }
  }
  const first = outTerms[0];
  if (first === undefined) return step;
  let acc = first;
  for (let i = 1; i < outTerms.length; i++) {
    const nxt = outTerms[i];
    if (nxt !== undefined) acc = { k: 'natbin', op: 'add', a: acc, b: nxt };
  }
  return acc;
}

function cancelPredPlusOneInExpr(root: Expr, predName: string, scrutName: string): Expr {
  const step = withChildren(root, (ch) => cancelPredPlusOneInExpr(ch, predName, scrutName));
  if (step.k !== 'natbin' || step.op !== 'add') return step;
  const terms: Expr[] = [];
  const collect = (x: Expr): void => {
    if (x.k === 'natbin' && x.op === 'add') {
      collect(x.a);
      collect(x.b);
    } else {
      terms.push(x);
    }
  };
  collect(step);
  let predIdx = -1;
  let constIdx = -1;
  for (let i = 0; i < terms.length; i++) {
    const t = terms[i];
    if (predIdx < 0 && t?.k === 'var' && t.n === predName) predIdx = i;
    else if (constIdx < 0 && t?.k === 'nat' && t.v >= 1) constIdx = i;
  }
  if (predIdx < 0 || constIdx < 0) return step;
  const constTerm = terms[constIdx];
  if (constTerm?.k !== 'nat') return step;
  const rebuilt: Expr[] = [];
  for (let i = 0; i < terms.length; i++) {
    if (i === predIdx) {
      rebuilt.push({ k: 'var', n: scrutName, ty: NAT });
    } else if (i === constIdx) {
      if (constTerm.v > 1) rebuilt.push({ k: 'nat', v: constTerm.v - 1 });
    } else {
      const item = terms[i];
      if (item !== undefined) rebuilt.push(item);
    }
  }
  const first = rebuilt[0];
  if (first === undefined) return step;
  let acc = first;
  for (let i = 1; i < rebuilt.length; i++) {
    const nxt = rebuilt[i];
    if (nxt !== undefined) acc = { k: 'natbin', op: 'add', a: acc, b: nxt };
  }
  return simplifyLinearNatExpr(acc);
}

function cancelPredPlusOneInStmt(s: Stmt, predName: string, scrutName: string): Stmt {
  switch (s.k) {
    case 'ret':
      return { k: 'ret', e: cancelPredPlusOneInExpr(s.e, predName, scrutName) };
    case 'let': {
      const nextE = cancelPredPlusOneInExpr(s.e, predName, scrutName);
      if (s.n === predName || s.n === scrutName) return { ...s, e: nextE };
      return { ...s, e: nextE, body: cancelPredPlusOneInStmt(s.body, predName, scrutName) };
    }
    case 'unreachable':
      return s;
    case 'match':
      return {
        ...s,
        arms: s.arms.map((a) => {
          for (const b of a.binds) {
            if (b.n === predName || b.n === scrutName) return a;
          }
          return { ...a, body: cancelPredPlusOneInStmt(a.body, predName, scrutName) };
        }),
        dflt: s.dflt !== null ? cancelPredPlusOneInStmt(s.dflt, predName, scrutName) : null,
      };
  }
}

function isTotalPureExpr(e: Expr): boolean {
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
    case 'booltonat':
    case 'cmp':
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

function exprStructEq(a: Expr, b: Expr): boolean {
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

function natPowerOfTwoLog(v: number): number | null {
  if (!Number.isSafeInteger(v) || v < 1 || v > MAX_SAFE_NAT) return null;
  const k = Math.round(Math.log2(v));
  return k >= 0 && k < 48 && 2 ** k === v ? k : null;
}

function evalCmpConst(op: Rel, x: number, y: number): boolean {
  switch (op) {
    case '==':
      return x === y;
    case '!=':
      return x !== y;
    case '<':
      return x < y;
    case '<=':
      return x <= y;
    case '>':
      return x > y;
    case '>=':
      return x >= y;
  }
}

function evalU32BinConst(op: U32BinOp, av: number, bv: number): number {
  const x = av >>> 0;
  const y = bv >>> 0;
  switch (op) {
    case 'add':
      return (x + y) >>> 0;
    case 'sub':
      return (x - y) >>> 0;
    case 'mul':
      return Math.imul(x, y) >>> 0;
    case 'div':
      return y === 0 ? 0 : Math.floor(x / y) >>> 0;
    case 'mod':
      return y === 0 ? x : (x % y) >>> 0;
    case 'bit_and':
      return (x & y) >>> 0;
    case 'bit_or':
      return (x | y) >>> 0;
    case 'bit_xor':
      return (x ^ y) >>> 0;
    case 'min':
      return x < y ? x : y;
    case 'max':
      return x > y ? x : y;
  }
}

function simplifyAlgebraicNode(e: Expr): Expr {
  if (e.k === 'natbin') {
    const { a, b, op } = e;
    if (a.k === 'nat' && b.k === 'nat') {
      try {
        const folded = evalNatBin(op, a.v, b.v);
        if (Number.isSafeInteger(folded) && folded >= 0 && folded <= MAX_SAFE_NAT) {
          return { k: 'nat', v: folded };
        }
      } catch {
        // leave overflowing constant op intact so runtime check triggers identically
      }
    }
    switch (op) {
      case 'add':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0) return b;
        break;
      case 'sub':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'nat', v: 0 };
        break;
      case 'mul':
        if (b.k === 'nat' && b.v === 1) return a;
        if (a.k === 'nat' && a.v === 1) return b;
        if (b.k === 'nat' && b.v === 0 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        if (b.k === 'nat' && b.v === 2) return { k: 'natun', op: 'double', a };
        if (a.k === 'nat' && a.v === 2) return { k: 'natun', op: 'double', a: b };
        break;
      case 'div':
        if (b.k === 'nat') {
          if (b.v === 0 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
          if (b.v === 1) return a;
          const k = natPowerOfTwoLog(b.v);
          if (k !== null && k >= 1) return { k: 'natbin', op: 'shr', a, b: { k: 'nat', v: k } };
        }
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        break;
      case 'mod':
        if (b.k === 'nat') {
          if (b.v === 0) return a;
          if (b.v === 1 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
          const k = natPowerOfTwoLog(b.v);
          if (k !== null && k >= 1 && k <= 32) {
            return { k: 'natbin', op: 'bit_and', a, b: { k: 'nat', v: 2 ** k - 1 } };
          }
        }
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'nat', v: 0 };
        break;
      case 'shr':
        if (b.k === 'nat') {
          if (b.v === 0) return a;
          if (b.v >= 48 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
          if (a.k === 'natbin' && a.op === 'shr' && a.b.k === 'nat') {
            const combined = a.b.v + b.v;
            if (combined >= 48 && isTotalPureExpr(a.a)) return { k: 'nat', v: 0 };
            return { k: 'natbin', op: 'shr', a: a.a, b: { k: 'nat', v: Math.min(48, combined) } };
          }
        }
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        break;
      case 'shl':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        break;
      case 'bit_and':
        if (b.k === 'nat' && b.v === 0 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'bit_or':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'bit_xor':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'nat', v: 0 };
        break;
      case 'min':
        if (b.k === 'nat' && b.v === 0 && isTotalPureExpr(a)) return { k: 'nat', v: 0 };
        if (a.k === 'nat' && a.v === 0 && isTotalPureExpr(b)) return { k: 'nat', v: 0 };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'max':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      default:
        break;
    }
    return e;
  }

  if (e.k === 'u32bin') {
    const { a, b, op } = e;
    if (a.k === 'u32' && b.k === 'u32') {
      return { k: 'u32', v: evalU32BinConst(op, a.v, b.v) };
    }
    switch (op) {
      case 'add':
        if (b.k === 'u32' && b.v >>> 0 === 0) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0) return b;
        break;
      case 'sub':
        if (b.k === 'u32' && b.v >>> 0 === 0) return a;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'u32', v: 0 };
        break;
      case 'mul': {
        if (b.k === 'u32') {
          const bv = b.v >>> 0;
          if (bv === 0 && isTotalPureExpr(a)) return { k: 'u32', v: 0 };
          if (bv === 1) return a;
          const k = powerOfTwoShiftU32(bv);
          if (k !== null && k >= 1) return { k: 'u32shift', op: 'shl', a, b: { k: 'nat', v: k } };
        }
        if (a.k === 'u32') {
          const av = a.v >>> 0;
          if (av === 0 && isTotalPureExpr(b)) return { k: 'u32', v: 0 };
          if (av === 1) return b;
          const k = powerOfTwoShiftU32(av);
          if (k !== null && k >= 1) return { k: 'u32shift', op: 'shl', a: b, b: { k: 'nat', v: k } };
        }
        break;
      }
      case 'div':
        if (b.k === 'u32') {
          const bv = b.v >>> 0;
          if (bv === 0 && isTotalPureExpr(a)) return { k: 'u32', v: 0 };
          if (bv === 1) return a;
          const k = powerOfTwoShiftU32(bv);
          if (k !== null && k >= 1) return { k: 'u32shift', op: 'shr', a, b: { k: 'nat', v: k } };
        }
        if (a.k === 'u32' && a.v >>> 0 === 0 && isTotalPureExpr(b)) return { k: 'u32', v: 0 };
        break;
      case 'mod':
        if (b.k === 'u32') {
          const bv = b.v >>> 0;
          if (bv === 0) return a;
          if (bv === 1 && isTotalPureExpr(a)) return { k: 'u32', v: 0 };
          const k = powerOfTwoShiftU32(bv);
          if (k !== null && k >= 1) {
            return { k: 'u32bin', op: 'bit_and', a, b: { k: 'u32', v: (bv - 1) >>> 0 } };
          }
        }
        if (a.k === 'u32' && a.v >>> 0 === 0 && isTotalPureExpr(b)) return { k: 'u32', v: 0 };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'u32', v: 0 };
        break;
      case 'bit_and':
        if (b.k === 'u32' && b.v >>> 0 === 0 && isTotalPureExpr(a)) return { k: 'u32', v: 0 };
        if (a.k === 'u32' && a.v >>> 0 === 0 && isTotalPureExpr(b)) return { k: 'u32', v: 0 };
        if (b.k === 'u32' && b.v >>> 0 === 0xffffffff) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0xffffffff) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'bit_or':
        if (b.k === 'u32' && b.v >>> 0 === 0) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0) return b;
        if (b.k === 'u32' && b.v >>> 0 === 0xffffffff && isTotalPureExpr(a)) return { k: 'u32', v: 0xffffffff };
        if (a.k === 'u32' && a.v >>> 0 === 0xffffffff && isTotalPureExpr(b)) return { k: 'u32', v: 0xffffffff };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'bit_xor':
        if (b.k === 'u32' && b.v >>> 0 === 0) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return { k: 'u32', v: 0 };
        break;
      case 'min':
        if (b.k === 'u32' && b.v >>> 0 === 0 && isTotalPureExpr(a)) return { k: 'u32', v: 0 };
        if (a.k === 'u32' && a.v >>> 0 === 0 && isTotalPureExpr(b)) return { k: 'u32', v: 0 };
        if (b.k === 'u32' && b.v >>> 0 === 0xffffffff) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0xffffffff) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
      case 'max':
        if (b.k === 'u32' && b.v >>> 0 === 0) return a;
        if (a.k === 'u32' && a.v >>> 0 === 0) return b;
        if (b.k === 'u32' && b.v >>> 0 === 0xffffffff && isTotalPureExpr(a)) return { k: 'u32', v: 0xffffffff };
        if (a.k === 'u32' && a.v >>> 0 === 0xffffffff && isTotalPureExpr(b)) return { k: 'u32', v: 0xffffffff };
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        break;
    }
    return e;
  }

  if (e.k === 'u32shift') {
    if (e.a.k === 'u32' && e.b.k === 'nat') {
      if (e.b.v >= 32) return { k: 'u32', v: 0 };
      const x = e.a.v >>> 0;
      return { k: 'u32', v: e.op === 'shl' ? (x << e.b.v) >>> 0 : x >>> e.b.v };
    }
    if (e.b.k === 'nat') {
      if (e.b.v === 0) return e.a;
      if (e.b.v >= 32 && isTotalPureExpr(e.a)) return { k: 'u32', v: 0 };
      if (e.a.k === 'u32shift' && e.a.op === e.op && e.a.b.k === 'nat') {
        const combined = e.a.b.v + e.b.v;
        if (combined >= 32 && isTotalPureExpr(e.a.a)) return { k: 'u32', v: 0 };
        return { k: 'u32shift', op: e.op, a: e.a.a, b: { k: 'nat', v: combined } };
      }
    }
    if (e.a.k === 'u32' && e.a.v >>> 0 === 0 && isTotalPureExpr(e.b)) return { k: 'u32', v: 0 };
    return e;
  }

  if (e.k === 'cmp') {
    if (e.ty === 'nat' && e.a.k === 'nat' && e.b.k === 'nat') {
      return { k: 'bool', v: evalCmpConst(e.op, e.a.v, e.b.v) };
    }
    if (e.ty === 'u32' && e.a.k === 'u32' && e.b.k === 'u32') {
      return { k: 'bool', v: evalCmpConst(e.op, e.a.v >>> 0, e.b.v >>> 0) };
    }
    if (isTotalPureExpr(e.a) && exprStructEq(e.a, e.b)) {
      return { k: 'bool', v: e.op === '==' || e.op === '<=' || e.op === '>=' };
    }
    return e;
  }

  if (e.k === 'booltonat' && e.a.k === 'bool') {
    return { k: 'nat', v: e.a.v ? 1 : 0 };
  }

  return e;
}

function simplifyAlgebraicExpr(root: Expr): Expr {
  const step = withChildren(root, simplifyAlgebraicExpr);
  return simplifyAlgebraicNode(step);
}

function simplifyNatAndU32Expr(e: Expr): Expr {
  return simplifyAlgebraicExpr(simplifyLinearNatExpr(simplifyAlgebraicExpr(e)));
}

function simplifyLinearNatFn(f: Fn): Fn {
  const simpStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret':
        return { k: 'ret', e: simplifyNatAndU32Expr(s.e) };
      case 'let':
        return { ...s, e: simplifyNatAndU32Expr(s.e), body: simpStmt(s.body) };
      case 'unreachable':
        return s;
      case 'match': {
        let arms = s.arms.map((a) => ({ ...a, body: simpStmt(a.body) }));
        const dflt = s.dflt !== null ? simpStmt(s.dflt) : null;
        if (s.ty.k === 'nat') {
          arms = arms.map((a) => {
            if (a.ctor !== 'Succ') return a;
            const pb = a.binds[0];
            if (pb === undefined || pb.n === s.scrut) return a;
            return { ...a, body: cancelPredPlusOneInStmt(a.body, pb.n, s.scrut) };
          });
        }
        return { ...s, arms, dflt };
      }
    }
  };
  return { ...f, body: simpStmt(f.body) };
}

interface BoolMuxRule {
  readonly tyKind: 'nat' | 'u32';
  readonly condIdx: number;
  readonly trueIdx: number;
  readonly falseIdx: number;
}

function detectBoolMuxRule(f: Fn): BoolMuxRule | null {
  if (f.recursive || f.params.length !== 3 || (f.ret.k !== 'nat' && f.ret.k !== 'u32')) return null;
  if (f.body.k !== 'match' || !isExhaustiveBoolMatch(f.body)) return null;
  const scrutName = f.body.scrut;
  const condIdx = f.params.findIndex((p) => p.name === scrutName && p.ty.k === 'bool');
  if (condIdx < 0) return null;
  const tArm = f.body.arms.find((a) => a.ctor === 'True')?.body;
  const fArm = f.body.arms.find((a) => a.ctor === 'False')?.body;
  if (tArm?.k !== 'ret' || tArm.e.k !== 'var' || fArm?.k !== 'ret' || fArm.e.k !== 'var') return null;
  const tVar = tArm.e.n;
  const fVar = fArm.e.n;
  const trueIdx = f.params.findIndex((p) => p.name === tVar && p.ty.k === f.ret.k);
  const falseIdx = f.params.findIndex((p) => p.name === fVar && p.ty.k === f.ret.k);
  if (trueIdx < 0 || falseIdx < 0 || trueIdx === condIdx || falseIdx === condIdx || trueIdx === falseIdx) return null;
  return { tyKind: f.ret.k, condIdx, trueIdx, falseIdx };
}

function sameCheapAtomExpr(a: Expr | undefined, b: Expr | undefined): boolean {
  if (a === undefined || b === undefined || a.k !== b.k) return false;
  if (a.k === 'var' && b.k === 'var') return a.n === b.n;
  if (a.k === 'nat' && b.k === 'nat') return a.v === b.v;
  if (a.k === 'u32' && b.k === 'u32') return a.v >>> 0 === b.v >>> 0;
  return false;
}

function inlineTrivialPrimCalls(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  const isPrimAtom = (x: Expr): boolean => x.k === 'var' || x.k === 'nat' || (x.k === 'booltonat' && x.a.k === 'var');
  const muxRules = new Map<string, BoolMuxRule>();
  for (const [fnName, cand] of fns) {
    const rule = detectBoolMuxRule(cand);
    if (rule !== null) muxRules.set(fnName, rule);
  }
  const inlineExpr = (e: Expr): Expr => {
    switch (e.k) {
      case 'natbin':
        return { ...e, a: inlineExpr(e.a), b: inlineExpr(e.b) };
      case 'natun':
        return { ...e, a: inlineExpr(e.a) };
      case 'u32bin':
        return { ...e, a: inlineExpr(e.a), b: inlineExpr(e.b) };
      case 'u32un':
        return { ...e, a: inlineExpr(e.a) };
      case 'u32shift':
        return { ...e, a: inlineExpr(e.a), b: inlineExpr(e.b) };
      case 'u32tonat':
        return { ...e, a: inlineExpr(e.a) };
      case 'u32fromnat':
        return { ...e, a: inlineExpr(e.a) };
      case 'booltonat':
        return { ...e, a: inlineExpr(e.a) };
      case 'cmp':
        return { ...e, a: inlineExpr(e.a), b: inlineExpr(e.b) };
      case 'append':
        return { ...e, a: inlineExpr(e.a), b: inlineExpr(e.b) };
      case 'cons':
        return { ...e, h: inlineExpr(e.h), t: inlineExpr(e.t) };
      case 'ctor':
        return { ...e, args: e.args.map(inlineExpr) };
      case 'call': {
        const args = e.args.map(inlineExpr);
        const mux = muxRules.get(e.f);
        if (mux !== undefined && args.length === 3) {
          const condArg = args[mux.condIdx];
          const tArg = args[mux.trueIdx];
          const fArg = args[mux.falseIdx];
          if (
            condArg?.k === 'cmp' &&
            condArg.ty === mux.tyKind &&
            (condArg.op === '<' || condArg.op === '<=' || condArg.op === '>' || condArg.op === '>=') &&
            tArg !== undefined &&
            fArg !== undefined
          ) {
            const directMatch = sameCheapAtomExpr(condArg.a, tArg) && sameCheapAtomExpr(condArg.b, fArg);
            const swappedMatch = sameCheapAtomExpr(condArg.a, fArg) && sameCheapAtomExpr(condArg.b, tArg);
            if (directMatch || swappedMatch) {
              const isLess = condArg.op === '<' || condArg.op === '<=';
              const minMaxOp: 'min' | 'max' = (isLess && directMatch) || (!isLess && swappedMatch) ? 'min' : 'max';
              return mux.tyKind === 'u32'
                ? { k: 'u32bin', op: minMaxOp, a: condArg.a, b: condArg.b }
                : { k: 'natbin', op: minMaxOp, a: condArg.a, b: condArg.b };
            }
          }
        }
        const callee = fns.get(e.f);
        const bodyExpr = callee !== undefined && !callee.recursive && callee.body.k === 'ret' ? callee.body.e : null;
        const isPurePrimWrapper =
          bodyExpr !== null &&
          ((bodyExpr.k === 'natbin' && isPrimAtom(bodyExpr.a) && isPrimAtom(bodyExpr.b)) ||
            (bodyExpr.k === 'cmp' && isPrimAtom(bodyExpr.a) && isPrimAtom(bodyExpr.b)) ||
            (bodyExpr.k === 'natun' && isPrimAtom(bodyExpr.a)) ||
            (bodyExpr.k === 'booltonat' && bodyExpr.a.k === 'var') ||
            bodyExpr.k === 'var' ||
            bodyExpr.k === 'nat');
        if (callee !== undefined && isPurePrimWrapper && bodyExpr !== null && callee.params.length === args.length) {
          const singleUse = (paramName: string): boolean => countRawVarUsesExpr(bodyExpr, paramName) <= 1;
          const safeToInline = callee.params.every((p, idx) => {
            const arg = args[idx];
            return (
              singleUse(p.name) ||
              (arg !== undefined && (arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool'))
            );
          });
          if (safeToInline) {
            const subst = new Map<string, Expr>();
            callee.params.forEach((p, idx) => {
              const arg = args[idx];
              if (arg !== undefined) subst.set(p.name, arg);
            });
            return substExpr(bodyExpr, subst);
          }
        }
        return { ...e, args };
      }
      default:
        return e;
    }
  };
  const inlineStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret':
        return { k: 'ret', e: inlineExpr(s.e) };
      case 'let':
        return { ...s, e: inlineExpr(s.e), body: inlineStmt(s.body) };
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: inlineStmt(a.body) })),
          dflt: s.dflt !== null ? inlineStmt(s.dflt) : null,
        };
    }
  };
  return { ...f, body: inlineStmt(f.body) };
}

function exprHasWork(e: Expr, fnsMap: ReadonlyMap<string, Fn>): boolean {
  if (e.k === 'cons' || e.k === 'ctor' || e.k === 'append') return true;
  if (e.k === 'call') {
    const callee = fnsMap.get(e.f);
    if (callee === undefined || callee.recursive) return true;
    const isScalar = callee.ret.k === 'nat' || callee.ret.k === 'u32' || callee.ret.k === 'bool';
    if (!isScalar || stmtNodeCount(callee.body) > 5) return true;
    return e.args.some((a) => exprHasWork(a, fnsMap));
  }
  return children(e).some((c) => exprHasWork(c, fnsMap));
}

function countVarReadsInStmt(s: Stmt | undefined, target: string): number {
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

function stmtNodeCount(s: Stmt | undefined): number {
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

function substAndAlphaStmt(s: Stmt, subst: ReadonlyMap<string, Expr>, uid: { n: number }): Stmt {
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

type BoolDecisionTree =
  | { readonly k: 'leaf'; readonly e: Expr }
  | {
      readonly k: 'branch';
      readonly scrutIdx: number;
      readonly tNode: BoolDecisionTree;
      readonly fNode: BoolDecisionTree;
    };

function parseBoolDecisionTree(callee: Fn, s: Stmt): BoolDecisionTree | null {
  if (s.k === 'ret') return { k: 'leaf', e: s.e };
  if (s.k !== 'match' || !isExhaustiveBoolMatch(s)) return null;
  const scrutIdx = callee.params.findIndex((p) => p.ty.k === 'bool' && p.name === s.scrut);
  if (scrutIdx < 0) return null;
  const rawT = s.arms.find((a) => a.ctor === 'True')?.body;
  const rawF = s.arms.find((a) => a.ctor === 'False')?.body;
  if (rawT === undefined || rawF === undefined) return null;
  const tNode = parseBoolDecisionTree(callee, rawT);
  const fNode = parseBoolDecisionTree(callee, rawF);
  if (tNode === null || fNode === null) return null;
  return { k: 'branch', scrutIdx, tNode, fNode };
}

function treeReadsParamOnEveryPath(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
  if (node.k === 'leaf') return countRawVarUsesExpr(node.e, paramName) > 0;
  if (node.scrutIdx === paramIdx) return true;
  return (
    treeReadsParamOnEveryPath(node.tNode, paramName, paramIdx) &&
    treeReadsParamOnEveryPath(node.fNode, paramName, paramIdx)
  );
}

function treeMaxParamReadsOnAnyPath(node: BoolDecisionTree, paramName: string, paramIdx: number): number {
  if (node.k === 'leaf') return countRawVarUsesExpr(node.e, paramName);
  const here = node.scrutIdx === paramIdx ? 1 : 0;
  return (
    here +
    Math.max(
      treeMaxParamReadsOnAnyPath(node.tNode, paramName, paramIdx),
      treeMaxParamReadsOnAnyPath(node.fNode, paramName, paramIdx),
    )
  );
}

function treeExposesTrmcOnParam(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
  if (node.k === 'branch') {
    if (node.scrutIdx === paramIdx) return false;
    return (
      treeExposesTrmcOnParam(node.tNode, paramName, paramIdx) && treeExposesTrmcOnParam(node.fNode, paramName, paramIdx)
    );
  }
  const uses = countRawVarUsesExpr(node.e, paramName);
  if (uses === 0) return true;
  if (uses > 1) return false;
  if (node.e.k === 'var' && node.e.n === paramName) return true;
  if (
    node.e.k === 'cons' &&
    countRawVarUsesExpr(node.e.h, paramName) === 0 &&
    node.e.t.k === 'var' &&
    node.e.t.n === paramName
  ) {
    return true;
  }
  return (
    node.e.k === 'append' &&
    countRawVarUsesExpr(node.e.a, paramName) === 0 &&
    node.e.b.k === 'var' &&
    node.e.b.n === paramName
  );
}

type RecordProjectionInfo = {
  readonly adtName: string;
  readonly ctor: string;
  readonly fieldIdx: number;
};

function detectRecordProjections(fns: ReadonlyMap<string, Fn>): Map<string, RecordProjectionInfo> {
  const out = new Map<string, RecordProjectionInfo>();
  for (const fn of fns.values()) {
    const p0 = fn.params[0];
    if (fn.recursive || fn.params.length !== 1 || p0 === undefined || p0.ty.k !== 'adt') continue;
    const adtN = tyName(p0.ty);
    const ctors = adtCtors(p0.ty);
    const onlyCtor = ctors[0];
    if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) continue;
    if (onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)) continue;
    if (fn.body.k !== 'match' || fn.body.scrut !== p0.name || fn.body.dflt !== null || fn.body.arms.length !== 1) {
      continue;
    }
    const arm = fn.body.arms[0];
    if (
      arm === undefined ||
      arm.ctor !== onlyCtor.name ||
      arm.binds.length !== onlyCtor.fields.length ||
      arm.body.k !== 'ret' ||
      arm.body.e.k !== 'var'
    ) {
      continue;
    }
    const retVar = arm.body.e.n;
    const fieldIdx = arm.binds.findIndex((b) => b.n === retVar);
    if (fieldIdx >= 0) {
      out.set(fn.name, { adtName: adtN, ctor: onlyCtor.name, fieldIdx });
    }
  }
  return out;
}

function extractCtorFieldStepUpdates(
  ctorExpr: Expr,
  expectedAdt: AdtTy,
  isFieldRef: (e: Expr, fieldIdx: number) => boolean,
  forbidInPayload: (e: Expr) => boolean,
): RecordFieldStepOp[] | null {
  const adtN = tyName(expectedAdt);
  const ctors = adtCtors(expectedAdt);
  const onlyCtor = ctors[0];
  if (
    ctors.length !== 1 ||
    onlyCtor === undefined ||
    onlyCtor.fields[0] === undefined ||
    onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)
  ) {
    return null;
  }
  if (
    ctorExpr.k !== 'ctor' ||
    tyName(ctorExpr.ty) !== adtN ||
    ctorExpr.ctor !== onlyCtor.name ||
    ctorExpr.args.length !== onlyCtor.fields.length
  ) {
    return null;
  }
  const updates: RecordFieldStepOp[] = [];
  for (let i = 0; i < onlyCtor.fields.length; i++) {
    const fe = ctorExpr.args[i];
    const fi = onlyCtor.fields[i];
    if (fe === undefined || fi === undefined) return null;
    if (isFieldRef(fe, i)) {
      updates.push({ k: 'id' });
      continue;
    }
    if (fi.ty.k === 'list' && fe.k === 'cons' && isFieldRef(fe.t, i) && !forbidInPayload(fe.h)) {
      updates.push({ k: 'cons', elem: fe.h });
      continue;
    }
    if (fi.ty.k === 'nat' || fi.ty.k === 'u32') {
      const sk = fi.ty.k;
      const addK = sk === 'nat' ? 'natbin' : 'u32bin';
      if (fe.k === addK && fe.op === 'add') {
        if (isFieldRef(fe.a, i) && !forbidInPayload(fe.b)) {
          updates.push({ k: 'add', delta: fe.b, scalarKind: sk });
          continue;
        }
        if (isFieldRef(fe.b, i) && !forbidInPayload(fe.a)) {
          updates.push({ k: 'add', delta: fe.a, scalarKind: sk });
          continue;
        }
      }
    }
    return null;
  }
  return updates;
}

function treeExposesRecordTrmcOnParam(
  node: BoolDecisionTree,
  paramName: string,
  paramIdx: number,
  retAdt: AdtTy,
  projs: ReadonlyMap<string, RecordProjectionInfo>,
): { readonly ok: boolean; readonly sawMod: boolean } {
  if (node.k === 'branch') {
    if (node.scrutIdx === paramIdx) return { ok: false, sawMod: false };
    const tRes = treeExposesRecordTrmcOnParam(node.tNode, paramName, paramIdx, retAdt, projs);
    if (!tRes.ok) return { ok: false, sawMod: false };
    const fRes = treeExposesRecordTrmcOnParam(node.fNode, paramName, paramIdx, retAdt, projs);
    if (!fRes.ok) return { ok: false, sawMod: false };
    return { ok: true, sawMod: tRes.sawMod || fRes.sawMod };
  }
  const uses = countRawVarUsesExpr(node.e, paramName);
  if (uses === 0) return { ok: true, sawMod: false };
  if (node.e.k === 'var' && node.e.n === paramName) return { ok: true, sawMod: false };
  const adtN = tyName(retAdt);
  const updates = extractCtorFieldStepUpdates(
    node.e,
    retAdt,
    (x, fieldIdx) => {
      if (x.k !== 'call' || x.args.length !== 1) return false;
      const pInfo = projs.get(x.f);
      return (
        pInfo !== undefined &&
        pInfo.adtName === adtN &&
        pInfo.fieldIdx === fieldIdx &&
        x.args[0]?.k === 'var' &&
        x.args[0].n === paramName
      );
    },
    (payload) => countRawVarUsesExpr(payload, paramName) > 0,
  );
  if (updates === null) return { ok: false, sawMod: false };
  return { ok: true, sawMod: updates.some((u) => u.k !== 'id') };
}

function inlineLazyBoolMuxCalls(
  fnsMap: ReadonlyMap<string, Fn>,
  recordProjs: ReadonlyMap<string, RecordProjectionInfo>,
  f: Fn,
): Fn {
  const uid = { n: 0 };
  const expandStmt = (s: Stmt, depth: number): Stmt => {
    if (depth > 4) return s;
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let':
        return { ...s, body: expandStmt(s.body, depth) };
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: expandStmt(a.body, depth) })),
          dflt: s.dflt !== null ? expandStmt(s.dflt, depth) : null,
        };
      case 'ret': {
        const callExpr = s.e;
        if (callExpr.k !== 'call' || callExpr.f === f.name) return s;
        const callArgs = callExpr.args;
        const callee = fnsMap.get(callExpr.f);
        if (callee === undefined || callee.recursive || callee.params.length !== callArgs.length) return s;
        if (stmtNodeCount(callee.body) > 40) return s;

        const tree = parseBoolDecisionTree(callee, callee.body);
        if (tree !== null && tree.k === 'branch') {
          const avoidsEagerWork =
            stmtNodeCount(callee.body) <= 24 &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined) return false;
              return (
                treeMaxParamReadsOnAnyPath(tree, p.name, idx) > 0 &&
                !treeReadsParamOnEveryPath(tree, p.name, idx) &&
                exprHasWork(arg, fnsMap)
              );
            });
          const exposesListTrmc =
            f.recursive &&
            f.ret.k === 'list' &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              return (
                treeMaxParamReadsOnAnyPath(tree, p.name, idx) > 0 &&
                treeExposesTrmcOnParam(tree, p.name, idx) &&
                callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          const fRetAdt = f.ret.k === 'adt' ? f.ret : null;
          const exposesRecordTrmc =
            f.recursive &&
            fRetAdt !== null &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              const checkRes = treeExposesRecordTrmcOnParam(tree, p.name, idx, fRetAdt, recordProjs);
              return (
                checkRes.ok && checkRes.sawMod && callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          const treeExposesRightFoldOnParam = (
            node: BoolDecisionTree,
            paramName: string,
            paramIdx: number,
          ): { readonly ok: boolean; readonly sawId: boolean; readonly sawStep: boolean } => {
            if (node.k === 'branch') {
              if (node.scrutIdx === paramIdx) return { ok: false, sawId: false, sawStep: false };
              const tR = treeExposesRightFoldOnParam(node.tNode, paramName, paramIdx);
              if (!tR.ok) return { ok: false, sawId: false, sawStep: false };
              const fR = treeExposesRightFoldOnParam(node.fNode, paramName, paramIdx);
              if (!fR.ok) return { ok: false, sawId: false, sawStep: false };
              return { ok: true, sawId: tR.sawId || fR.sawId, sawStep: tR.sawStep || fR.sawStep };
            }
            const uses = countRawVarUsesExpr(node.e, paramName);
            if (uses === 0) return { ok: true, sawId: false, sawStep: false };
            if (uses !== 1) return { ok: false, sawId: false, sawStep: false };
            if (node.e.k === 'var' && node.e.n === paramName) {
              return { ok: true, sawId: true, sawStep: false };
            }
            if (node.e.k === 'call') {
              const hitIdx = node.e.args.findIndex((a) => countRawVarUsesExpr(a, paramName) > 0);
              const hitArg = hitIdx >= 0 ? node.e.args[hitIdx] : undefined;
              if (hitArg !== undefined && hitArg.k === 'var' && hitArg.n === paramName) {
                return { ok: true, sawId: false, sawStep: true };
              }
            }
            if (node.e.k === 'natbin' || node.e.k === 'u32bin') {
              const aIsVar = node.e.a.k === 'var' && node.e.a.n === paramName;
              const bIsVar = node.e.b.k === 'var' && node.e.b.n === paramName;
              if (aIsVar || bIsVar) return { ok: true, sawId: false, sawStep: true };
            }
            return { ok: false, sawId: false, sawStep: false };
          };
          const exposesRightFold =
            f.recursive &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              const rf = treeExposesRightFoldOnParam(tree, p.name, idx);
              return (
                rf.ok && rf.sawId && rf.sawStep && callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          if (!avoidsEagerWork && !exposesListTrmc && !exposesRecordTrmc && !exposesRightFold) return s;

          const preLets: { n: string; ty: Ty; e: Expr }[] = [];
          const baseSubst = new Map<string, Expr>();
          callee.params.forEach((param, idx) => {
            const arg = callArgs[idx];
            if (arg === undefined) return;
            const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
            if (isCheap) {
              baseSubst.set(param.name, arg);
            } else if (
              !(f.recursive && arg.k === 'call' && arg.f === f.name) &&
              treeReadsParamOnEveryPath(tree, param.name, idx) &&
              treeMaxParamReadsOnAnyPath(tree, param.name, idx) > 1
            ) {
              const v = `__ma_${uid.n++}`;
              preLets.push({ n: v, ty: param.ty, e: arg });
              baseSubst.set(param.name, { k: 'var', n: v, ty: param.ty });
            }
          });

          const buildNode = (node: BoolDecisionTree, subst: ReadonlyMap<string, Expr>): Stmt => {
            if (node.k === 'leaf') {
              const leafLets: { n: string; ty: Ty; e: Expr }[] = [];
              const leafSubst = new Map(subst);
              callee.params.forEach((param, idx) => {
                if (leafSubst.has(param.name)) return;
                const arg = callArgs[idx];
                if (arg === undefined) return;
                const uses = countRawVarUsesExpr(node.e, param.name);
                if (uses === 1) {
                  leafSubst.set(param.name, arg);
                } else if (uses > 1) {
                  const v = `__ml_${uid.n++}`;
                  leafLets.push({ n: v, ty: param.ty, e: arg });
                  leafSubst.set(param.name, { k: 'var', n: v, ty: param.ty });
                }
              });
              const retStmt: Stmt = expandStmt({ k: 'ret', e: substExpr(node.e, leafSubst) }, depth + 1);
              return leafLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                retStmt,
              );
            }
            const scrutParam = callee.params[node.scrutIdx];
            const rawCond =
              scrutParam !== undefined ? (subst.get(scrutParam.name) ?? callArgs[node.scrutIdx]) : undefined;
            if (scrutParam === undefined || rawCond === undefined) return s;
            let condName: string;
            const branchLets: { n: string; ty: Ty; e: Expr }[] = [];
            const nextSubst = new Map(subst);
            if (rawCond.k === 'var') {
              condName = rawCond.n;
              nextSubst.set(scrutParam.name, rawCond);
            } else {
              condName = `__mc_${uid.n++}`;
              branchLets.push({ n: condName, ty: BOOL, e: rawCond });
              nextSubst.set(scrutParam.name, { k: 'var', n: condName, ty: BOOL });
            }
            const mStmt: Stmt = {
              k: 'match',
              scrut: condName,
              ty: BOOL,
              arms: [
                { ctor: 'True', binds: [], body: buildNode(node.tNode, nextSubst) },
                { ctor: 'False', binds: [], body: buildNode(node.fNode, nextSubst) },
              ],
              dflt: null,
            };
            return branchLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), mStmt);
          };

          const built = buildNode(tree, baseSubst);
          return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), built);
        }

        const calleeBody = callee.body;
        if (calleeBody.k === 'match' && isExhaustiveNatMatch(calleeBody) && stmtNodeCount(calleeBody) <= 20) {
          const natScrutIdx = callee.params.findIndex((p) => p.ty.k === 'nat' && p.name === calleeBody.scrut);
          const natScrutParam = callee.params[natScrutIdx];
          const natCondArg = callArgs[natScrutIdx];
          const rawZero = calleeBody.arms.find((a) => a.ctor === 'Zero')?.body;
          const succArm = calleeBody.arms.find((a) => a.ctor === 'Succ');
          const predBind = succArm?.binds[0];
          const rawSucc = succArm?.body;
          if (
            natScrutIdx >= 0 &&
            natScrutParam !== undefined &&
            natCondArg !== undefined &&
            rawZero !== undefined &&
            rawSucc !== undefined
          ) {
            const natCounts = callee.params.map((p) => ({
              z: countVarReadsInStmt(rawZero, p.name),
              s: countVarReadsInStmt(rawSucc, p.name),
            }));
            const avoidsNatEagerWork = callArgs.some((arg, idx) => {
              if (idx === natScrutIdx) return false;
              const c = natCounts[idx];
              return c !== undefined && (c.z === 0 || c.s === 0) && exprHasWork(arg, fnsMap);
            });
            if (avoidsNatEagerWork) {
              let condName: string;
              const preLets: { n: string; ty: Ty; e: Expr }[] = [];
              if (natCondArg.k === 'var') condName = natCondArg.n;
              else {
                condName = `__mn_${uid.n++}`;
                preLets.push({ n: condName, ty: NAT, e: natCondArg });
              }
              const condRef: Expr = { k: 'var', n: condName, ty: NAT };
              const substZ = new Map<string, Expr>([[natScrutParam.name, condRef]]);
              const substS = new Map<string, Expr>([[natScrutParam.name, condRef]]);
              const letsZ: { n: string; ty: Ty; e: Expr }[] = [];
              const letsS: { n: string; ty: Ty; e: Expr }[] = [];
              callee.params.forEach((param, idx) => {
                if (idx === natScrutIdx) return;
                const arg = callArgs[idx];
                const c = natCounts[idx];
                if (arg === undefined || c === undefined) return;
                const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
                if (isCheap) {
                  substZ.set(param.name, arg);
                  substS.set(param.name, arg);
                } else if (c.z > 0 && c.s > 0) {
                  const v = `__ma_${uid.n++}`;
                  preLets.push({ n: v, ty: param.ty, e: arg });
                  const ref: Expr = { k: 'var', n: v, ty: param.ty };
                  substZ.set(param.name, ref);
                  substS.set(param.name, ref);
                } else if (c.z === 1 && c.s === 0) {
                  substZ.set(param.name, arg);
                } else if (c.z > 1 && c.s === 0) {
                  const v = `__mz_${uid.n++}`;
                  letsZ.push({ n: v, ty: param.ty, e: arg });
                  substZ.set(param.name, { k: 'var', n: v, ty: param.ty });
                } else if (c.s === 1 && c.z === 0) {
                  substS.set(param.name, arg);
                } else if (c.s > 1 && c.z === 0) {
                  const v = `__ms_${uid.n++}`;
                  letsS.push({ n: v, ty: param.ty, e: arg });
                  substS.set(param.name, { k: 'var', n: v, ty: param.ty });
                }
              });
              const wrap = (ls: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
                ls.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
              const bodyZ = expandStmt(wrap(letsZ, substAndAlphaStmt(rawZero, substZ, uid)), depth + 1);
              let freshPredBind = predBind;
              let bodyS: Stmt;
              if (predBind !== undefined && stmtReturnsSuccOfPredOrOrig(rawSucc, predBind.n, natScrutParam.name)) {
                freshPredBind = { n: `__mp_${uid.n++}`, ty: NAT };
                bodyS = wrap(letsS, { k: 'ret', e: condRef });
              } else {
                if (predBind !== undefined) {
                  const freshP = `__mp_${uid.n++}`;
                  freshPredBind = { n: freshP, ty: predBind.ty };
                  substS.set(predBind.n, { k: 'var', n: freshP, ty: predBind.ty });
                }
                bodyS = expandStmt(wrap(letsS, substAndAlphaStmt(rawSucc, substS, uid)), depth + 1);
              }
              return wrap(preLets, {
                k: 'match',
                scrut: condName,
                ty: NAT,
                arms: [
                  { ctor: 'Zero', binds: [], body: bodyZ },
                  { ctor: 'Succ', binds: freshPredBind !== undefined ? [freshPredBind] : [], body: bodyS },
                ],
                dflt: null,
              });
            }
          }
        }
        if (calleeBody.k !== 'match' || !isExhaustiveBoolMatch(calleeBody)) return s;
        const scrutIdx = callee.params.findIndex((p) => p.ty.k === 'bool' && p.name === calleeBody.scrut);
        const condArg = callArgs[scrutIdx];
        if (scrutIdx < 0 || condArg === undefined) return s;
        const rawTrue = calleeBody.arms.find((a) => a.ctor === 'True')?.body;
        const rawFalse = calleeBody.arms.find((a) => a.ctor === 'False')?.body;
        if (rawTrue === undefined || rawFalse === undefined) return s;
        const counts = callee.params.map((p) => ({
          t: countVarReadsInStmt(rawTrue, p.name),
          f: countVarReadsInStmt(rawFalse, p.name),
        }));
        const avoidsEagerWork = callArgs.some((arg, idx) => {
          if (idx === scrutIdx) return false;
          const c = counts[idx];
          return c !== undefined && (c.t === 0 || c.f === 0) && exprHasWork(arg, fnsMap);
        });
        if (!avoidsEagerWork) return s;

        let condName: string;
        const preLets: { n: string; ty: Ty; e: Expr }[] = [];
        if (condArg.k === 'var') condName = condArg.n;
        else {
          condName = `__mc_${uid.n++}`;
          preLets.push({ n: condName, ty: BOOL, e: condArg });
        }
        const substT = new Map<string, Expr>();
        const substF = new Map<string, Expr>();
        const letsT: { n: string; ty: Ty; e: Expr }[] = [];
        const letsF: { n: string; ty: Ty; e: Expr }[] = [];
        callee.params.forEach((param, idx) => {
          if (idx === scrutIdx) return;
          const arg = callArgs[idx];
          const c = counts[idx];
          if (arg === undefined || c === undefined) return;
          const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
          if (isCheap) {
            substT.set(param.name, arg);
            substF.set(param.name, arg);
          } else if (c.t > 0 && c.f > 0) {
            const v = `__ma_${uid.n++}`;
            preLets.push({ n: v, ty: param.ty, e: arg });
            const ref: Expr = { k: 'var', n: v, ty: param.ty };
            substT.set(param.name, ref);
            substF.set(param.name, ref);
          } else if (c.t > 0 && c.f === 0) {
            const v = `__mt_${uid.n++}`;
            letsT.push({ n: v, ty: param.ty, e: arg });
            substT.set(param.name, { k: 'var', n: v, ty: param.ty });
          } else if (c.f > 0 && c.t === 0) {
            const v = `__mf_${uid.n++}`;
            letsF.push({ n: v, ty: param.ty, e: arg });
            substF.set(param.name, { k: 'var', n: v, ty: param.ty });
          }
        });
        const wrap = (ls: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
          ls.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
        const bodyT = expandStmt(wrap(letsT, substAndAlphaStmt(rawTrue, substT, uid)), depth + 1);
        const bodyF = expandStmt(wrap(letsF, substAndAlphaStmt(rawFalse, substF, uid)), depth + 1);
        return wrap(preLets, {
          k: 'match',
          scrut: condName,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: bodyT },
            { ctor: 'False', binds: [], body: bodyF },
          ],
          dflt: null,
        });
      }
    }
  };
  return { ...f, body: expandStmt(f.body, 0) };
}

function lowerListOp(f: Fn): Fn {
  if (!f.recursive || f.params.length !== 2 || f.ret.k !== 'list') return f;
  const [p0, p1] = f.params;
  if (p0 === undefined || p1 === undefined || !sameTy(p0.ty, f.ret) || !sameTy(p1.ty, f.ret)) return f;
  if (f.body.k !== 'match' || f.body.ty.k !== 'list' || f.body.dflt !== null) return f;
  const firstIsP0 = f.body.scrut === p0.name;
  const firstIsP1 = f.body.scrut === p1.name;
  if (!firstIsP0 && !firstIsP1) return f;
  const first = firstIsP0 ? p0 : p1;
  const other = firstIsP0 ? p1 : p0;
  const nilArm = f.body.arms.find((a) => a.ctor === 'Nil')?.body;
  const conArm = f.body.arms.find((a) => a.ctor === 'Con');
  const [hb, tb] = conArm?.binds ?? [];
  if (
    nilArm?.k === 'ret' &&
    nilArm.e.k === 'var' &&
    nilArm.e.n === other.name &&
    conArm?.body.k === 'ret' &&
    conArm.body.e.k === 'cons' &&
    hb !== undefined &&
    tb !== undefined &&
    conArm.body.e.h.k === 'var' &&
    conArm.body.e.h.n === hb.n &&
    conArm.body.e.t.k === 'call' &&
    conArm.body.e.t.f === f.name &&
    conArm.body.e.t.args.length === 2
  ) {
    const recFirst = firstIsP0 ? conArm.body.e.t.args[0] : conArm.body.e.t.args[1];
    const recOther = firstIsP0 ? conArm.body.e.t.args[1] : conArm.body.e.t.args[0];
    if (recFirst?.k === 'var' && recFirst.n === tb.n && recOther?.k === 'var' && recOther.n === other.name) {
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'append',
            el: f.ret.el,
            a: { k: 'var', n: first.name, ty: f.ret },
            b: { k: 'var', n: other.name, ty: f.ret },
          },
        },
      };
    }
  }
  return f;
}

type DiffListPrefixHelper = {
  readonly restIdx: number;
  readonly directAppendPrefixIdx: number; // >= 0 when body is simply ret append(var(prefixIdx), var(restIdx))
};

function detectDiffListPrefixHelpers(fns: ReadonlyMap<string, Fn>): Map<string, DiffListPrefixHelper> {
  const out = new Map<string, DiffListPrefixHelper>();
  for (const g of fns.values()) {
    if (g.ret.k !== 'list' || g.params.length < 2) continue;
    const listRet = g.ret;
    if (!g.recursive && g.params.length === 2 && g.body.k === 'ret' && g.body.e.k === 'append') {
      const [p0, p1] = g.params;
      if (p0 !== undefined && p1 !== undefined && sameTy(p0.ty, listRet) && sameTy(p1.ty, listRet)) {
        if (g.body.e.a.k === 'var' && g.body.e.a.n === p0.name && g.body.e.b.k === 'var' && g.body.e.b.n === p1.name) {
          out.set(g.name, { restIdx: 1, directAppendPrefixIdx: 0 });
          continue;
        }
        if (g.body.e.a.k === 'var' && g.body.e.a.n === p1.name && g.body.e.b.k === 'var' && g.body.e.b.n === p0.name) {
          out.set(g.name, { restIdx: 0, directAppendPrefixIdx: 1 });
          continue;
        }
      }
    }
    for (let restIdx = 0; restIdx < g.params.length; restIdx++) {
      const restParam = g.params[restIdx];
      if (restParam === undefined || !sameTy(restParam.ty, listRet)) continue;
      const restName = restParam.name;
      const checkRetExpr = (e: Expr): boolean => {
        if (e.k === 'var' && e.n === restName) return true;
        if (e.k === 'call' && e.f === g.name && e.args.length === g.params.length) {
          const restArg = e.args[restIdx];
          if (restArg === undefined || restArg.k !== 'var' || restArg.n !== restName) return false;
          return e.args.every((a, j) => j === restIdx || (!exprReadsVar(a, restName) && !exprCalls(a, g.name)));
        }
        if (e.k === 'cons') {
          return !exprReadsVar(e.h, restName) && !exprCalls(e.h, g.name) && checkRetExpr(e.t);
        }
        if (e.k === 'append') {
          return !exprReadsVar(e.a, restName) && !exprCalls(e.a, g.name) && checkRetExpr(e.b);
        }
        return false;
      };
      const checkStmt = (st: Stmt): boolean => {
        switch (st.k) {
          case 'unreachable':
            return true;
          case 'let':
            return st.n !== restName && !exprReadsVar(st.e, restName) && !exprCalls(st.e, g.name) && checkStmt(st.body);
          case 'match':
            return (
              st.scrut !== restName &&
              st.arms.every((a) => !a.binds.some((b) => b.n === restName) && checkStmt(a.body)) &&
              (st.dflt === null || checkStmt(st.dflt))
            );
          case 'ret':
            return checkRetExpr(st.e);
        }
      };
      if (checkStmt(g.body)) {
        out.set(g.name, { restIdx, directAppendPrefixIdx: -1 });
        break;
      }
    }
  }
  return out;
}

function inlineDiffListTailCallsForTrma(diffHelpers: ReadonlyMap<string, DiffListPrefixHelper>, f: Fn): Fn {
  if (!f.recursive || f.ret.k !== 'list' || diffHelpers.size === 0) return f;
  const elTy = f.ret.el;
  let changed = false;
  const rewriteStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let':
        return { ...s, body: rewriteStmt(s.body) };
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: rewriteStmt(a.body) })),
          dflt: s.dflt !== null ? rewriteStmt(s.dflt) : null,
        };
      case 'ret': {
        if (s.e.k !== 'call' || s.e.f === f.name) return s;
        const h = diffHelpers.get(s.e.f);
        if (h === undefined) return s;
        const recArg = s.e.args[h.restIdx];
        if (
          recArg === undefined ||
          recArg.k !== 'call' ||
          recArg.f !== f.name ||
          recArg.args.some((a) => exprCalls(a, f.name)) ||
          s.e.args.some((a, j) => j !== h.restIdx && exprCalls(a, f.name))
        ) {
          return s;
        }
        let prefixExpr: Expr | undefined;
        if (h.directAppendPrefixIdx >= 0) {
          prefixExpr = s.e.args[h.directAppendPrefixIdx];
        } else {
          const nilArgs = s.e.args.map((a, j) => (j === h.restIdx ? ({ k: 'nil', el: elTy } as const) : a));
          prefixExpr = { k: 'call', f: s.e.f, args: nilArgs };
        }
        if (prefixExpr === undefined) return s;
        changed = true;
        return { k: 'ret', e: { k: 'append', el: elTy, a: prefixExpr, b: recArg } };
      }
    }
  };
  const nextBody = rewriteStmt(f.body);
  if (!changed) return f;
  const cand: Fn = { ...f, body: nextBody };
  return isSelfTrmc(cand) ? cand : f;
}

function isSelfTrmc(f: Fn): boolean {
  if (!f.recursive || f.tailRecursive || f.ret.k !== 'list' || f.params[0] === undefined) return false;
  let sawModTail = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret':
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        if (s.e.k === 'cons' && !exprCalls(s.e.h, f.name) && s.e.t.k === 'call' && s.e.t.f === f.name) {
          if (s.e.t.args.some((a) => exprCalls(a, f.name))) return false;
          sawModTail = true;
          return true;
        }
        if (s.e.k === 'append' && !exprCalls(s.e.a, f.name) && s.e.b.k === 'call' && s.e.b.f === f.name) {
          if (s.e.b.args.some((a) => exprCalls(a, f.name))) return false;
          sawModTail = true;
          return true;
        }
        return false;
    }
  };
  return check(f.body) && sawModTail;
}

function tryPromoteAdditiveTailRec(f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty } = { name: accName, rawName: accName, ty: f.ret };
  const accVar: Expr = { k: 'var', n: accName, ty: f.ret };
  const isZero = (e: Expr): boolean => (e.k === 'nat' || e.k === 'u32') && e.v === 0;
  const mkAdd = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: 'add', a, b } : { k: 'u32bin', op: 'add', a, b };

  let sawRecStep = false;
  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          for (let bi = 0; bi < a.binds.length; bi++) {
            if (a.binds[bi]?.n === accName) return null;
          }
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          return { k: 'ret', e: isZero(s.e) ? accVar : mkAdd(accVar, s.e) };
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          sawRecStep = true;
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        const addKind = isNat ? 'natbin' : 'u32bin';
        if (s.e.k === addKind && s.e.op === 'add') {
          if (
            s.e.a.k === 'call' &&
            s.e.a.f === f.name &&
            !s.e.a.args.some((a) => exprCalls(a, f.name)) &&
            !exprCalls(s.e.b, f.name)
          ) {
            sawRecStep = true;
            const nextAcc = isZero(s.e.b) ? accVar : mkAdd(accVar, s.e.b);
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.a.args, nextAcc] } };
          }
          if (
            s.e.b.k === 'call' &&
            s.e.b.f === f.name &&
            !s.e.b.args.some((a) => exprCalls(a, f.name)) &&
            !exprCalls(s.e.a, f.name)
          ) {
            sawRecStep = true;
            const nextAcc = isZero(s.e.a) ? accVar : mkAdd(accVar, s.e.a);
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.b.args, nextAcc] } };
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawRecStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

function exprCannotThrowNatOverflow(e: Expr, fnsMap: ReadonlyMap<string, Fn>, depth = 0): boolean {
  if (depth > 4) return false;
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return exprCannotThrowNatOverflow(e.a, fnsMap, depth) && exprCannotThrowNatOverflow(e.b, fnsMap, depth);
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return exprCannotThrowNatOverflow(e.a, fnsMap, depth);
    case 'natun':
      return (
        (e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2' ||
          e.op === 'prefix_xor') &&
        exprCannotThrowNatOverflow(e.a, fnsMap, depth)
      );
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor') &&
        exprCannotThrowNatOverflow(e.a, fnsMap, depth) &&
        exprCannotThrowNatOverflow(e.b, fnsMap, depth)
      );
    case 'cons':
      return exprCannotThrowNatOverflow(e.h, fnsMap, depth) && exprCannotThrowNatOverflow(e.t, fnsMap, depth);
    case 'ctor':
      return e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap, depth));
    case 'call': {
      const callee = fnsMap.get(e.f);
      if (callee === undefined || callee.recursive) return false;
      if (!e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap, depth))) return false;
      const stmtSafe = (st: Stmt): boolean => {
        if (st.k === 'unreachable') return false;
        if (st.k === 'ret') return exprCannotThrowNatOverflow(st.e, fnsMap, depth + 1);
        if (st.k === 'let') return exprCannotThrowNatOverflow(st.e, fnsMap, depth + 1) && stmtSafe(st.body);
        return st.arms.every((a) => stmtSafe(a.body)) && (st.dflt === null || stmtSafe(st.dflt));
      };
      return stmtSafe(callee.body);
    }
    default:
      return false;
  }
}

type AssociativeMonoidSpec = {
  readonly op: 'mul' | 'min' | 'max' | 'bit_and' | 'bit_or' | 'bit_xor';
  readonly identity: number;
  readonly absorbent: number | null;
};

function tryPromoteAssociativeMonoidTailRec(fnsMap: ReadonlyMap<string, Fn>, f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const binKind = isNat ? 'natbin' : 'u32bin';

  // Detect the unique associative monoid op wrapping self-recursive calls in f.body
  let detectedOp: AssociativeMonoidSpec['op'] | null = null;
  let allExprsSafe = true;
  const scan = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        if (exprCalls(s.e, f.name)) return false;
        if (!exprCannotThrowNatOverflow(s.e, fnsMap)) allExprsSafe = false;
        return scan(s.body);
      case 'match':
        return s.arms.every((a) => scan(a.body)) && (s.dflt === null || scan(s.dflt));
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (!exprCannotThrowNatOverflow(s.e, fnsMap)) allExprsSafe = false;
          return true;
        }
        if (s.e.k === 'call' && s.e.f === f.name) {
          if (s.e.args.some((a) => exprCalls(a, f.name))) return false;
          if (!s.e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap))) allExprsSafe = false;
          return true;
        }
        if (
          s.e.k === binKind &&
          (s.e.op === 'mul' ||
            s.e.op === 'min' ||
            s.e.op === 'max' ||
            s.e.op === 'bit_and' ||
            s.e.op === 'bit_or' ||
            s.e.op === 'bit_xor')
        ) {
          // On unbounded Safe-Nat, mul can throw < 2^48 in right-to-left order when left operand is 0,
          // and bit_and requires an unbounded all-ones mask; restrict mul and bit_and to U32.
          if (isNat && (s.e.op === 'mul' || s.e.op === 'bit_and')) return false;
          // On Nat, if operands/tail can throw < 2^48, reordering could suppress or shift an overflow error.
          if (
            s.e.a.k === 'call' &&
            s.e.a.f === f.name &&
            !s.e.a.args.some((x) => exprCalls(x, f.name)) &&
            !exprCalls(s.e.b, f.name)
          ) {
            if (detectedOp !== null && detectedOp !== s.e.op) return false;
            detectedOp = s.e.op;
            if (
              !exprCannotThrowNatOverflow(s.e.b, fnsMap) ||
              !s.e.a.args.every((x) => exprCannotThrowNatOverflow(x, fnsMap))
            ) {
              allExprsSafe = false;
            }
            return true;
          }
          if (
            s.e.b.k === 'call' &&
            s.e.b.f === f.name &&
            !s.e.b.args.some((x) => exprCalls(x, f.name)) &&
            !exprCalls(s.e.a, f.name)
          ) {
            if (detectedOp !== null && detectedOp !== s.e.op) return false;
            detectedOp = s.e.op;
            if (
              !exprCannotThrowNatOverflow(s.e.a, fnsMap) ||
              !s.e.b.args.every((x) => exprCannotThrowNatOverflow(x, fnsMap))
            ) {
              allExprsSafe = false;
            }
            return true;
          }
        }
        return false;
      }
    }
  };
  if (!scan(f.body) || detectedOp === null) return f;
  if (isNat && !allExprsSafe) return f;

  const chosenOp: AssociativeMonoidSpec['op'] = detectedOp;
  const spec: AssociativeMonoidSpec = (() => {
    switch (chosenOp) {
      case 'mul':
        return { op: 'mul', identity: 1, absorbent: 0 };
      case 'min':
        return { op: 'min', identity: isNat ? MAX_SAFE_NAT : 0xffffffff, absorbent: allExprsSafe ? 0 : null };
      case 'max':
        return { op: 'max', identity: 0, absorbent: !isNat && allExprsSafe ? 0xffffffff : null };
      case 'bit_and':
        return { op: 'bit_and', identity: 0xffffffff, absorbent: 0 };
      case 'bit_or':
        return { op: 'bit_or', identity: 0, absorbent: !isNat && allExprsSafe ? 0xffffffff : null };
      default:
        return { op: 'bit_xor', identity: 0, absorbent: null };
    }
  })();

  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty; init: number } = {
    name: accName,
    rawName: accName,
    ty: f.ret,
    init: spec.identity,
  };
  const accVar: Expr = { k: 'var', n: accName, ty: f.ret };
  const isConst = (e: Expr, v: number): boolean =>
    (e.k === 'nat' || e.k === 'u32') && e.v >>> 0 === v >>> 0 && e.v === v;
  const mkLit = (v: number): Expr => (isNat ? { k: 'nat', v } : { k: 'u32', v: v >>> 0 });
  const mkOp = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: spec.op, a, b } : { k: 'u32bin', op: spec.op, a, b };

  const uid = { n: 0 };
  let sawStep = false;
  const emitStep = (other: Expr, recArgs: readonly Expr[]): Stmt => {
    sawStep = true;
    if (isConst(other, spec.identity)) {
      return { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, accVar] } };
    }
    if (spec.absorbent !== null && isConst(other, spec.absorbent)) {
      return { k: 'ret', e: mkLit(spec.absorbent) };
    }
    const nextAcc = mkOp(accVar, other);
    if (spec.absorbent === null) {
      return { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, nextAcc] } };
    }
    const maName = `__ma_${uid.n++}`;
    const mzName = `__mz_${uid.n++}`;
    const maVar: Expr = { k: 'var', n: maName, ty: f.ret };
    const absLit = mkLit(spec.absorbent);
    return {
      k: 'let',
      n: maName,
      ty: f.ret,
      e: nextAcc,
      body: {
        k: 'let',
        n: mzName,
        ty: BOOL,
        e: { k: 'cmp', op: '==', ty: isNat ? 'nat' : 'u32', a: maVar, b: absLit },
        body: {
          k: 'match',
          scrut: mzName,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: { k: 'ret', e: absLit } },
            { ctor: 'False', binds: [], body: { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, maVar] } } },
          ],
          dflt: null,
        },
      },
    };
  };

  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === accName)) return null;
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (isConst(s.e, spec.identity)) return { k: 'ret', e: accVar };
          if (spec.absorbent !== null && isConst(s.e, spec.absorbent)) return { k: 'ret', e: mkLit(spec.absorbent) };
          return { k: 'ret', e: mkOp(accVar, s.e) };
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          sawStep = true;
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        if (s.e.k === binKind && s.e.op === spec.op) {
          if (s.e.a.k === 'call' && s.e.a.f === f.name && !exprCalls(s.e.b, f.name)) {
            return emitStep(s.e.b, s.e.a.args);
          }
          if (s.e.b.k === 'call' && s.e.b.f === f.name && !exprCalls(s.e.a, f.name)) {
            return emitStep(s.e.a, s.e.b.args);
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

type AdtScalarBumpHelper = {
  readonly adtName: string;
  readonly hitCtor: string;
  readonly scalarTy: Ty;
  readonly delta: number;
};

function detectAdtScalarBumpHelpers(fns: ReadonlyMap<string, Fn>): Map<string, AdtScalarBumpHelper> {
  const out = new Map<string, AdtScalarBumpHelper>();
  for (const f of fns.values()) {
    const p0 = f.params[0];
    if (
      f.recursive ||
      f.params.length !== 1 ||
      p0 === undefined ||
      p0.ty.k !== 'adt' ||
      f.ret.k !== 'adt' ||
      tyName(p0.ty) !== tyName(f.ret)
    ) {
      continue;
    }
    const ctors = adtCtors(f.ret);
    if (ctors.length < 2) continue;
    const adtN = tyName(f.ret);
    if (ctors.some((c) => c.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN))) continue;
    if (
      f.body.k !== 'match' ||
      f.body.scrut !== p0.name ||
      f.body.dflt !== null ||
      f.body.arms.length !== ctors.length
    ) {
      continue;
    }
    const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    let hitCtor: string | null = null;
    let scalarTy: Ty | null = null;
    let delta = 0;
    let valid = true;
    for (const ctorInfo of ctors) {
      const arm = armByCtor.get(ctorInfo.name);
      if (arm === undefined || arm.binds.length !== ctorInfo.fields.length || arm.body.k !== 'ret') {
        valid = false;
        break;
      }
      const retE = arm.body.e;
      if (retE.k !== 'ctor' || retE.ctor !== ctorInfo.name || retE.args.length !== ctorInfo.fields.length) {
        valid = false;
        break;
      }
      const isIdentity = retE.args.every((arg, i) => arg.k === 'var' && arg.n === arm.binds[i]?.n);
      if (isIdentity) continue;
      if (hitCtor !== null || ctorInfo.fields.length !== 1) {
        valid = false;
        break;
      }
      const fTy = ctorInfo.fields[0]?.ty;
      const rBind = arm.binds[0];
      const arg0 = retE.args[0];
      if (fTy === undefined || rBind === undefined || arg0 === undefined) {
        valid = false;
        break;
      }
      if (fTy.k === 'nat') {
        const pc = extractPlusConst(arg0);
        if (pc === null || pc.offset < 1 || pc.offset > 65536 || pc.base.k !== 'var' || pc.base.n !== rBind.n) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        scalarTy = NAT;
        delta = pc.offset;
      } else if (fTy.k === 'u32') {
        let uDelta = 0;
        if (arg0.k === 'u32un' && arg0.op === 'inc' && arg0.a.k === 'var' && arg0.a.n === rBind.n) {
          uDelta = 1;
        } else if (arg0.k === 'u32bin' && arg0.op === 'add') {
          if (arg0.a.k === 'var' && arg0.a.n === rBind.n && arg0.b.k === 'u32') uDelta = arg0.b.v >>> 0;
          else if (arg0.b.k === 'var' && arg0.b.n === rBind.n && arg0.a.k === 'u32') uDelta = arg0.a.v >>> 0;
        }
        if (uDelta < 1) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        scalarTy = U32;
        delta = uDelta;
      } else {
        valid = false;
        break;
      }
    }
    if (valid && hitCtor !== null && scalarTy !== null && delta >= 1) {
      out.set(f.name, { adtName: adtN, hitCtor, scalarTy, delta });
    }
  }
  return out;
}

function tryPromoteAdtAdditiveTailRec(bumpHelpers: ReadonlyMap<string, AdtScalarBumpHelper>, f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') return f;
  if (bumpHelpers.size === 0) return f;
  const adtN = tyName(f.ret);
  const findBumpTarget = (s: Stmt): AdtScalarBumpHelper | null => {
    if (s.k === 'let') return findBumpTarget(s.body);
    if (s.k === 'match') {
      for (const a of s.arms) {
        const hit = findBumpTarget(a.body);
        if (hit !== null) return hit;
      }
      return s.dflt !== null ? findBumpTarget(s.dflt) : null;
    }
    if (s.k === 'ret' && s.e.k === 'call' && s.e.args.length === 1) {
      const b = bumpHelpers.get(s.e.f);
      const inner = s.e.args[0];
      if (b !== undefined && b.adtName === adtN && inner?.k === 'call' && inner.f === f.name) {
        return b;
      }
    }
    return null;
  };
  const foundTarget = findBumpTarget(f.body);
  if (foundTarget === null) return f;
  const hitCtor = foundTarget.hitCtor;
  const scalarTy = foundTarget.scalarTy;
  const isNat = scalarTy.k === 'nat';
  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty } = { name: accName, rawName: accName, ty: scalarTy };
  const accVar: Expr = { k: 'var', n: accName, ty: scalarTy };
  const isZero = (e: Expr): boolean => (e.k === 'nat' || e.k === 'u32') && e.v === 0;
  const mkAdd = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: 'add', a, b } : { k: 'u32bin', op: 'add', a, b };

  let sawBumpStep = false;
  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === accName)) return null;
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (s.e.k !== 'ctor') return null;
          if (s.e.ctor === hitCtor) {
            const payload = s.e.args[0];
            if (s.e.args.length !== 1 || payload === undefined) return null;
            return {
              k: 'ret',
              e: { ...s.e, args: [isZero(payload) ? accVar : mkAdd(accVar, payload)] },
            };
          }
          return s;
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        if (s.e.k === 'call' && s.e.args.length === 1) {
          const bInfo = bumpHelpers.get(s.e.f);
          const inner = s.e.args[0];
          if (
            bInfo !== undefined &&
            bInfo.adtName === adtN &&
            bInfo.hitCtor === hitCtor &&
            inner !== undefined &&
            inner.k === 'call' &&
            inner.f === f.name &&
            !inner.args.some((a) => exprCalls(a, f.name))
          ) {
            sawBumpStep = true;
            const deltaExpr: Expr = isNat ? { k: 'nat', v: bInfo.delta } : { k: 'u32', v: bInfo.delta };
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...inner.args, mkAdd(accVar, deltaExpr)] } };
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawBumpStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

type DetectedRecordStepWrapper = {
  readonly fnName: string;
  readonly adtName: string;
  readonly def: RecordTrmcWrapperDef;
};

function detectRecordStepWrappers(
  fns: ReadonlyMap<string, Fn>,
  projs: ReadonlyMap<string, RecordProjectionInfo>,
): Map<string, DetectedRecordStepWrapper> {
  const out = new Map<string, DetectedRecordStepWrapper>();
  for (const f of fns.values()) {
    if (f.recursive || f.params.length < 2 || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    const onlyCtor = ctors[0];
    if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) continue;
    let hasSelfAdtField = false;
    for (let fi = 0; fi < onlyCtor.fields.length; fi++) {
      const fl = onlyCtor.fields[fi];
      if (fl !== undefined && fl.ty.k === 'adt' && tyName(fl.ty) === adtN) {
        hasSelfAdtField = true;
        break;
      }
    }
    if (hasSelfAdtField) continue;

    let recIdx = -1;
    let adtParamCount = 0;
    for (let j = 0; j < f.params.length; j++) {
      const p = f.params[j];
      if (p !== undefined && p.ty.k === 'adt' && tyName(p.ty) === adtN) {
        recIdx = j;
        adtParamCount++;
      }
    }
    if (adtParamCount !== 1) continue;
    const recParam = f.params[recIdx];
    if (recParam === undefined) continue;

    let updates: RecordFieldStepOp[] | null = null;
    const arm0 = f.body.k === 'match' && f.body.arms.length === 1 ? f.body.arms[0] : undefined;
    if (
      f.body.k === 'match' &&
      f.body.scrut === recParam.name &&
      f.body.dflt === null &&
      arm0 !== undefined &&
      arm0.ctor === onlyCtor.name &&
      arm0.binds.length === onlyCtor.fields.length &&
      arm0.body.k === 'ret'
    ) {
      const bindList = arm0.binds;
      updates = extractCtorFieldStepUpdates(
        arm0.body.e,
        f.ret,
        (x, fieldIdx) => x.k === 'var' && x.n === bindList[fieldIdx]?.n,
        (payload) => {
          if (exprReadsVar(payload, recParam.name)) return true;
          for (let bi = 0; bi < bindList.length; bi++) {
            const bn = bindList[bi]?.n;
            if (bn !== undefined && exprReadsVar(payload, bn)) return true;
          }
          return false;
        },
      );
    } else if (f.body.k === 'ret') {
      updates = extractCtorFieldStepUpdates(
        f.body.e,
        f.ret,
        (x, fieldIdx) => {
          if (x.k !== 'call' || x.args.length !== 1) return false;
          const pi = projs.get(x.f);
          return (
            pi !== undefined &&
            pi.adtName === adtN &&
            pi.fieldIdx === fieldIdx &&
            x.args[0]?.k === 'var' &&
            x.args[0].n === recParam.name
          );
        },
        (payload) => exprReadsVar(payload, recParam.name),
      );
    }
    if (updates !== null) {
      let hasNonId = false;
      for (let ui = 0; ui < updates.length; ui++) {
        if (updates[ui]?.k !== 'id') {
          hasNonId = true;
          break;
        }
      }
      if (hasNonId) {
        out.set(f.name, {
          fnName: f.name,
          adtName: adtN,
          def: { recIdx, params: f.params, updates },
        });
      }
    }
  }
  return out;
}

type MatchedRecordTrmcStep = {
  readonly updates: readonly RecordFieldStepOp[];
  readonly selfArgs: readonly Expr[];
};

function matchRecordTrmcStmt(s: Stmt, selfName: string, spec: RecordTrmcSpec): MatchedRecordTrmcStep | null {
  if (
    s.k === 'let' &&
    s.body.k === 'ret' &&
    s.e.k === 'call' &&
    s.e.f === selfName &&
    !s.e.args.some((a) => exprCalls(a, selfName))
  ) {
    const recVar = s.n;
    const updates = extractCtorFieldStepUpdates(
      s.body.e,
      spec.adt,
      (x, fieldIdx) =>
        x.k === 'call' &&
        x.args.length === 1 &&
        spec.projMap.get(x.f) === fieldIdx &&
        x.args[0]?.k === 'var' &&
        x.args[0].n === recVar,
      (payload) => exprReadsVar(payload, recVar) || exprCalls(payload, selfName),
    );
    if (updates !== null && updates.some((u) => u.k !== 'id')) {
      return { updates, selfArgs: s.e.args };
    }
    return null;
  }
  if (s.k === 'ret') {
    if (s.e.k === 'call' && s.e.f !== selfName) {
      const callArgs = s.e.args;
      const w = spec.wrappers.get(s.e.f);
      if (w !== undefined && callArgs.length === w.params.length) {
        const recArg = callArgs[w.recIdx];
        if (
          recArg !== undefined &&
          recArg.k === 'call' &&
          recArg.f === selfName &&
          !recArg.args.some((a) => exprCalls(a, selfName)) &&
          callArgs.every((a, j) => j === w.recIdx || !exprCalls(a, selfName))
        ) {
          const subst = new Map<string, Expr>();
          w.params.forEach((p, j) => {
            const arg = callArgs[j];
            if (j !== w.recIdx && arg !== undefined) subst.set(p.name, arg);
          });
          const instUpdates: RecordFieldStepOp[] = w.updates.map((u) => {
            if (u.k === 'cons') return { k: 'cons', elem: substExpr(u.elem, subst) };
            if (u.k === 'add') return { k: 'add', delta: substExpr(u.delta, subst), scalarKind: u.scalarKind };
            return u;
          });
          return { updates: instUpdates, selfArgs: recArg.args };
        }
      }
    }
    if (s.e.k === 'ctor' && spec.fields.length === 1) {
      let foundSelfArgs: readonly Expr[] | null = null;
      const updates = extractCtorFieldStepUpdates(
        s.e,
        spec.adt,
        (x, fieldIdx) => {
          if (
            x.k === 'call' &&
            x.args.length === 1 &&
            spec.projMap.get(x.f) === fieldIdx &&
            x.args[0]?.k === 'call' &&
            x.args[0].f === selfName &&
            !x.args[0].args.some((a) => exprCalls(a, selfName))
          ) {
            foundSelfArgs = x.args[0].args;
            return true;
          }
          return false;
        },
        (payload) => exprCalls(payload, selfName),
      );
      if (updates !== null && foundSelfArgs !== null && updates.some((u) => u.k !== 'id')) {
        return { updates, selfArgs: foundSelfArgs };
      }
    }
  }
  return null;
}

function tryDetectRecordTrmc(
  projs: ReadonlyMap<string, RecordProjectionInfo>,
  wrappers: ReadonlyMap<string, DetectedRecordStepWrapper>,
  f: Fn,
): RecordTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') {
    return undefined;
  }
  const adtN = tyName(f.ret);
  const ctors = adtCtors(f.ret);
  const onlyCtor = ctors[0];
  if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) return undefined;
  if (onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)) return undefined;

  const projMap = new Map<string, number>();
  for (const [fnName, info] of projs) {
    if (info.adtName === adtN) projMap.set(fnName, info.fieldIdx);
  }
  const wrapperMap = new Map<string, RecordTrmcWrapperDef>();
  for (const [fnName, w] of wrappers) {
    if (w.adtName === adtN) wrapperMap.set(fnName, w.def);
  }
  if (projMap.size === 0 && wrapperMap.size === 0) return undefined;

  const probeSpec: RecordTrmcSpec = {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields: [],
    addFields: [],
    projMap,
    wrappers: wrapperMap,
  };

  const seenListIdxs = new Set<number>();
  const seenAddIdxs = new Set<number>();
  let sawModStep = false;

  const check = (s: Stmt): boolean => {
    const step = matchRecordTrmcStmt(s, f.name, probeSpec);
    if (step !== null) {
      step.updates.forEach((u, idx) => {
        if (u.k === 'cons') seenListIdxs.add(idx);
        else if (u.k === 'add') seenAddIdxs.add(idx);
      });
      sawModStep = true;
      return true;
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret':
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        return false;
    }
  };
  if (!check(f.body) || !sawModStep || seenListIdxs.size === 0) return undefined;
  for (const idx of seenListIdxs) {
    if (seenAddIdxs.has(idx)) return undefined;
  }
  const listFields: RecordTrmcListField[] = [];
  const addFields: RecordTrmcAddField[] = [];
  onlyCtor.fields.forEach((fl, idx) => {
    if (seenListIdxs.has(idx) && fl.ty.k === 'list') {
      listFields.push({ idx, name: fl.name, elTy: fl.ty.el });
    } else if (seenAddIdxs.has(idx) && (fl.ty.k === 'nat' || fl.ty.k === 'u32')) {
      addFields.push({ idx, name: fl.name, ty: fl.ty, scalarKind: fl.ty.k });
    }
  });
  if (listFields.length !== seenListIdxs.size || addFields.length !== seenAddIdxs.size) return undefined;
  return {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields,
    addFields,
    projMap,
    wrappers: wrapperMap,
  };
}

type DetectedOptionConsWrapper = {
  readonly fnName: string;
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly noneCtor: string;
  readonly someCtor: string;
  readonly someFieldName: string;
  readonly elTy: Ty;
  readonly elemIdx: number;
  readonly recIdx: number;
};

function detectOptionConsWrappers(fns: ReadonlyMap<string, Fn>): Map<string, DetectedOptionConsWrapper> {
  const out = new Map<string, DetectedOptionConsWrapper>();
  for (const f of fns.values()) {
    const [p0, p1] = f.params;
    if (f.recursive || f.params.length !== 2 || p0 === undefined || p1 === undefined || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    if (ctors.length !== 2) continue;
    if (ctors.some((c) => c.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN))) continue;
    const noneInfo = ctors.find((c) => c.fields.length === 0);
    const someInfo = ctors.find((c) => c.fields.length === 1 && c.fields[0]?.ty.k === 'list');
    const someField = someInfo?.fields[0];
    if (noneInfo === undefined || someInfo === undefined || someField === undefined || someField.ty.k !== 'list') {
      continue;
    }
    const p0IsRec = p0.ty.k === 'adt' && tyName(p0.ty) === adtN;
    const p1IsRec = p1.ty.k === 'adt' && tyName(p1.ty) === adtN;
    if (p0IsRec === p1IsRec) continue;
    const recIdx = p0IsRec ? 0 : 1;
    const elemIdx = 1 - recIdx;
    const recParam = recIdx === 0 ? p0 : p1;
    const elemParam = elemIdx === 0 ? p0 : p1;
    if (tyName(someField.ty.el) !== tyName(elemParam.ty)) continue;
    if (f.body.k !== 'match' || f.body.scrut !== recParam.name || f.body.dflt !== null || f.body.arms.length !== 2) {
      continue;
    }
    const noneArm = f.body.arms.find((a) => a.ctor === noneInfo.name);
    const someArm = f.body.arms.find((a) => a.ctor === someInfo.name);
    const listBind = someArm?.binds[0];
    if (
      noneArm?.binds.length !== 0 ||
      noneArm.body.k !== 'ret' ||
      noneArm.body.e.k !== 'ctor' ||
      noneArm.body.e.ctor !== noneInfo.name ||
      noneArm.body.e.args.length !== 0 ||
      someArm === undefined ||
      someArm.binds.length !== 1 ||
      listBind === undefined ||
      someArm.body.k !== 'ret' ||
      someArm.body.e.k !== 'ctor' ||
      someArm.body.e.ctor !== someInfo.name ||
      someArm.body.e.args.length !== 1
    ) {
      continue;
    }
    const someArg = someArm.body.e.args[0];
    if (
      someArg?.k === 'cons' &&
      someArg.h.k === 'var' &&
      someArg.h.n === elemParam.name &&
      someArg.t.k === 'var' &&
      someArg.t.n === listBind.n
    ) {
      out.set(f.name, {
        fnName: f.name,
        adt: f.ret,
        adtName: adtN,
        noneCtor: noneInfo.name,
        someCtor: someInfo.name,
        someFieldName: someField.name,
        elTy: someField.ty.el,
        elemIdx,
        recIdx,
      });
    }
  }
  return out;
}

function matchOptionTrmcStep(
  e: Expr,
  selfName: string,
  spec: OptionTrmcSpec,
): { readonly elem: Expr; readonly selfArgs: readonly Expr[] } | null {
  if (e.k !== 'call' || e.args.length !== 2) return null;
  const w = spec.wrappers.get(e.f);
  if (w === undefined) return null;
  const elem = e.args[w.elemIdx];
  const rec = e.args[w.recIdx];
  if (
    elem === undefined ||
    rec === undefined ||
    rec.k !== 'call' ||
    rec.f !== selfName ||
    exprCalls(elem, selfName) ||
    rec.args.some((a) => exprCalls(a, selfName))
  ) {
    return null;
  }
  return { elem, selfArgs: rec.args };
}

function tryDetectOptionTrmc(
  optWrappers: ReadonlyMap<string, DetectedOptionConsWrapper>,
  f: Fn,
): OptionTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt' || optWrappers.size === 0) {
    return undefined;
  }
  const adtN = tyName(f.ret);
  let proto: DetectedOptionConsWrapper | undefined;
  const matching = new Map<string, { readonly elemIdx: number; readonly recIdx: number }>();
  let sawStep = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        if (s.e.k === 'call' && s.e.args.length === 2) {
          const w = optWrappers.get(s.e.f);
          if (w === undefined || w.adtName !== adtN) return false;
          const elem = s.e.args[w.elemIdx];
          const rec = s.e.args[w.recIdx];
          if (
            elem === undefined ||
            rec === undefined ||
            rec.k !== 'call' ||
            rec.f !== f.name ||
            exprCalls(elem, f.name) ||
            rec.args.some((a) => exprCalls(a, f.name))
          ) {
            return false;
          }
          proto = w;
          matching.set(w.fnName, { elemIdx: w.elemIdx, recIdx: w.recIdx });
          sawStep = true;
          return true;
        }
        return false;
      }
    }
  };
  if (!check(f.body) || !sawStep || proto === undefined) return undefined;
  return {
    adt: proto.adt,
    noneCtor: proto.noneCtor,
    someCtor: proto.someCtor,
    someFieldName: proto.someFieldName,
    elTy: proto.elTy,
    wrappers: matching,
  };
}

function matchRightFoldStep(
  e: Expr,
  selfName: string,
  spec: RightFoldSpec,
): { readonly capturedExprs: readonly Expr[]; readonly selfArgs: readonly Expr[] } | null {
  if (spec.k === 'call') {
    if (e.k !== 'call' || e.f !== spec.stepFn || e.args.length !== spec.totalArity) return null;
    const rec = e.args[spec.recIdx];
    if (rec === undefined || rec.k !== 'call' || rec.f !== selfName || rec.args.some((a) => exprCalls(a, selfName))) {
      return null;
    }
    const capturedExprs: Expr[] = [];
    for (const c of spec.captured) {
      const arg = e.args[c.argIdx];
      if (arg === undefined || exprCalls(arg, selfName)) return null;
      capturedExprs.push(arg);
    }
    return { capturedExprs, selfArgs: rec.args };
  }
  if (e.k !== spec.binKind || e.op !== spec.op) return null;
  const rec = spec.recIdx === 0 ? e.a : e.b;
  const other = spec.recIdx === 0 ? e.b : e.a;
  if (
    rec.k !== 'call' ||
    rec.f !== selfName ||
    rec.args.some((a) => exprCalls(a, selfName)) ||
    exprCalls(other, selfName)
  ) {
    return null;
  }
  return { capturedExprs: [other], selfArgs: rec.args };
}

function tryDetectRightFold(fnsMap: ReadonlyMap<string, Fn>, f: Fn): RightFoldSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return undefined;
  let proto: RightFoldSpec | undefined;
  let sawStep = false;
  const sameSpec = (a: RightFoldSpec, b: RightFoldSpec): boolean => {
    if (a.k !== b.k) return false;
    if (a.k === 'call' && b.k === 'call') {
      return a.stepFn === b.stepFn && a.totalArity === b.totalArity && a.recIdx === b.recIdx;
    }
    if (a.k === 'bin' && b.k === 'bin') {
      return a.binKind === b.binKind && a.op === b.op && a.recIdx === b.recIdx;
    }
    return false;
  };
  const check = (s: Stmt): number => {
    switch (s.k) {
      case 'unreachable':
        return 1;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body) === 1 ? 1 : 0;
      case 'match':
        return s.arms.every((a) => check(a.body) === 1) && (s.dflt === null || check(s.dflt) === 1) ? 1 : 0;
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return 1;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name)) ? 1 : 0;
        }
        if (s.e.k === 'call' && s.e.f !== f.name) {
          const helper = fnsMap.get(s.e.f);
          if (
            helper === undefined ||
            helper.params.length < 2 ||
            helper.params.length !== s.e.args.length ||
            !sameTy(helper.ret, f.ret)
          ) {
            return 0;
          }
          let recIdx = -1;
          for (let i = 0; i < s.e.args.length; i++) {
            const arg = s.e.args[i];
            if (arg !== undefined && exprCalls(arg, f.name)) {
              if (recIdx !== -1) return 0;
              recIdx = i;
            }
          }
          if (recIdx < 0) return 0;
          const recArg = s.e.args[recIdx];
          const recParam = helper.params[recIdx];
          if (
            recArg === undefined ||
            recParam === undefined ||
            !sameTy(recParam.ty, f.ret) ||
            recArg.k !== 'call' ||
            recArg.f !== f.name ||
            recArg.args.some((a) => exprCalls(a, f.name))
          ) {
            return 0;
          }
          const captured: RightFoldCapturedArg[] = [];
          for (let i = 0; i < helper.params.length; i++) {
            if (i === recIdx) continue;
            const hp = helper.params[i];
            if (hp === undefined) return 0;
            captured.push({ argIdx: i, ty: hp.ty });
          }
          const cand: RightFoldSpec = {
            k: 'call',
            stepFn: s.e.f,
            totalArity: helper.params.length,
            recIdx,
            captured,
          };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          sawStep = true;
          return 1;
        }
        if ((s.e.k === 'natbin' && f.ret.k === 'nat') || (s.e.k === 'u32bin' && f.ret.k === 'u32')) {
          const aCalls = exprCalls(s.e.a, f.name);
          const bCalls = exprCalls(s.e.b, f.name);
          if (aCalls === bCalls) return 0;
          const recIdx: 0 | 1 = aCalls ? 0 : 1;
          const rec = aCalls ? s.e.a : s.e.b;
          if (rec.k !== 'call' || rec.f !== f.name || rec.args.some((a) => exprCalls(a, f.name))) return 0;
          const cand: RightFoldSpec =
            s.e.k === 'natbin'
              ? { k: 'bin', binKind: 'natbin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: NAT }] }
              : { k: 'bin', binKind: 'u32bin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: U32 }] };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          sawStep = true;
          return 1;
        }
        return 0;
      }
    }
  };
  if (check(f.body) !== 1 || !sawStep || proto === undefined) return undefined;
  return proto;
}

function lower(order: readonly Fn[]): Fn[] {
  const fns = new Map(order.map((f) => [f.name, f]));
  let cur = order.map((f) => lowerNatRelation(fns, f));
  {
    const earlyMuxMap = new Map(cur.map((f) => [f.name, f]));
    const earlyRecordProjs = detectRecordProjections(earlyMuxMap);
    cur = cur.map((f) => inlineLazyBoolMuxCalls(earlyMuxMap, earlyRecordProjs, f));
  }
  for (let pass = 0; pass < 3; pass++) {
    const map = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => lowerNatRelation(map, lowerNatOp(map, f)));
    const primMap = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => simplifyLinearNatFn(inlineTrivialPrimCalls(primMap, f)));
  }
  cur = cur.map(lowerListOp);
  const preMuxMap = new Map(cur.map((f) => [f.name, f]));
  const preRecordProjs = detectRecordProjections(preMuxMap);
  cur = cur.map((f) => inlineLazyBoolMuxCalls(preMuxMap, preRecordProjs, f));
  const diffListMap = new Map(cur.map((f) => [f.name, f]));
  const diffHelpers = detectDiffListPrefixHelpers(diffListMap);
  cur = cur.map((f) => inlineDiffListTailCallsForTrma(diffHelpers, f));
  const lowered = new Map(cur.map((f) => [f.name, f]));
  const bumpHelpers = detectAdtScalarBumpHelpers(lowered);
  const recProjs = detectRecordProjections(lowered);
  const recStepWrappers = detectRecordStepWrappers(lowered, recProjs);
  const optConsWrappers = detectOptionConsWrappers(lowered);
  return cur.map((f) => {
    const shared = shareCalls(lowered, f);
    const withTco = { ...shared, tailRecursive: isSelfTailRecursive(shared) };
    const promotedAdd = tryPromoteAdditiveTailRec(withTco);
    const promotedScalar = tryPromoteAssociativeMonoidTailRec(lowered, promotedAdd);
    const promoted = tryPromoteAdtAdditiveTailRec(bumpHelpers, promotedScalar);
    if (isSelfTrmc(promoted)) return { ...promoted, trmc: true };
    const recTrmc = tryDetectRecordTrmc(recProjs, recStepWrappers, promoted);
    if (recTrmc !== undefined) return { ...promoted, recordTrmc: recTrmc };
    const optTrmc = tryDetectOptionTrmc(optConsWrappers, promoted);
    if (optTrmc !== undefined) return { ...promoted, optionTrmc: optTrmc };
    const rf = tryDetectRightFold(lowered, promoted);
    return rf !== undefined ? { ...promoted, rightFold: rf } : promoted;
  });
}

// ---- corpus: values enumerated from the law parameter types --------------------

type Val =
  | { ctor: string; ty: AdtTy; args: Val[] }
  | { nat: number }
  | { u32: number }
  | { bool: boolean }
  | { list: Val[]; el: Ty };

function enumerate(t: Ty, depth: number): Val[] {
  switch (t.k) {
    case 'nat':
      return [0, 1, 2].map((n) => ({ nat: n }));
    case 'u32':
      return [0, 1, 0x7fffffff, 0x80000000, 0xffffffff].map((n) => ({ u32: n }));
    case 'bool':
      return [{ bool: false }, { bool: true }];
    case 'list': {
      // one element per constructor first, so short traces already mix every op
      const els = enumerate(t.el, depth + 1).slice(0, depth === 0 ? 4 : 2);
      const out: Val[] = [{ list: [], el: t.el }];
      let layer: Val[][] = [[]];
      for (let len = 1; len <= (depth === 0 ? LIST_LEN : 2); len++) {
        layer = layer.flatMap((xs) => els.map((e) => [...xs, e]));
        for (const xs of layer) out.push({ list: xs, el: t.el });
      }
      return out;
    }
    case 'adt': {
      const ctors = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(tyName(t));
      const chosen = isRec && depth >= ADT_DEPTH ? baseCtorsOf(t) : ctors;
      const perCtor = chosen.map((c) => {
        let rows: Val[][] = [[]];
        for (const f of c.fields) {
          const fv = enumerate(f.ty, depth + 1).slice(0, isRec ? 2 : 3);
          rows = rows.flatMap((r) => fv.map((v) => [...r, v]));
        }
        return rows.map((args): Val => ({ ctor: c.name, ty: t, args }));
      });
      const out: Val[] = [];
      let maxCtorRows = 0;
      for (const vs of perCtor) if (vs.length > maxCtorRows) maxCtorRows = vs.length;
      for (let i = 0; i < maxCtorRows; i++) {
        for (const vs of perCtor) {
          const v = vs[i];
          if (v !== undefined) out.push(v);
        }
      }
      return out;
    }
  }
}

let LIST_LEN = 3;
let ADT_DEPTH = 2;
let RECURSIVE_ADTS = new Set<string>();
let USER_FN_IDS = new Set<string>();

function rtId(base: string): string {
  if (!USER_FN_IDS.has(base)) return base;
  let cand = `__bend_${base}`;
  while (USER_FN_IDS.has(cand)) cand = `_${cand}`;
  return cand;
}

function computeRecursiveAdts(adts: readonly AdtTy[]): Set<string> {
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

function tyHasRecAdt(t: Ty): boolean {
  switch (t.k) {
    case 'nat':
    case 'u32':
    case 'bool':
      return false;
    case 'list':
      return tyHasRecAdt(t.el);
    case 'adt':
      return RECURSIVE_ADTS.has(tyName(t)) || t.args.some(tyHasRecAdt);
  }
}

function baseCtorsOf(t: AdtTy): CtorInfo[] {
  const cs = adtCtors(t);
  const base = cs.filter((c) => !c.fields.some((f) => tyHasRecAdt(f.ty)));
  return base.length > 0 ? base : cs;
}

function corpus(params: Param[], cap: number): Val[][] {
  if (cap <= 0) return [];
  // The cross product is never materialised: its rows are decoded by index, the first parameter most
  // significant, so a law of several structured parameters costs `cap` rows and not their product.
  const sets = params.map((p) => enumerate(p.ty, 0));
  const total = sets.reduce((n, vs) => n * vs.length, 1);
  const pick = (index: number): Val[] => {
    const row: Val[] = [];
    let rest = index;
    for (let k = sets.length - 1; k >= 0; k--) {
      const vs = sets[k];
      const v = vs?.[rest % vs.length];
      if (vs === undefined || v === undefined) throw new Error('corpus index');
      row.unshift(v);
      rest = Math.floor(rest / vs.length);
    }
    return row;
  };
  const stride = total / cap;
  return Array.from({ length: Math.min(total, cap) }, (_, i) => pick(total <= cap ? i : Math.floor(i * stride)));
}

// the same canonical text every target's show_* prints, for counterexample args
function showVal(v: Val): string {
  if ('nat' in v) return String(v.nat);
  if ('u32' in v) return String(v.u32 >>> 0);
  if ('bool' in v) return String(v.bool);
  if ('list' in v) return `[${v.list.map(showVal).join(',')}]`;
  return v.args.length === 0 ? v.ctor : `${v.ctor}(${v.args.map(showVal).join(',')})`;
}

function valExpr(v: Val): Expr {
  if ('nat' in v) return { k: 'nat', v: v.nat };
  if ('u32' in v) return { k: 'u32', v: v.u32 >>> 0 };
  if ('bool' in v) return { k: 'bool', v: v.bool };
  if ('list' in v) {
    let e: Expr = { k: 'nil', el: v.el };
    for (const x of [...v.list].reverse()) e = { k: 'cons', el: v.el, h: valExpr(x), t: e };
    return e;
  }
  return { k: 'ctor', ty: v.ty, ctor: v.ctor, args: v.args.map(valExpr) };
}

// ---- targets -------------------------------------------------------------------

type CompiledMachine = {
  name: string;
  init: Fn;
  step: Fn;
  handled: Fn | null;
  stateTy: Ty;
  inputTy: Ty;
  inputs: Val[];
};

type Program = {
  fns: Fn[];
  laws: Law[];
  machines: CompiledMachine[];
  adts: AdtTy[];
  lists: Ty[];
  cases: Map<string, Val[][]>;
  props: number;
  propLen: number;
  natOps: Set<NatBinOp | NatUnOp>;
  u32Ops: Set<U32Op>;
  hasU32: boolean;
};

// Seeded generators, the same splitmix64 stream in every target, so the
// property run is a second differential: equal seeds give equal inputs.
const MIX = { inc: '0x9E3779B97F4A7C15', m1: '0xBF58476D1CE4E5B9', m2: '0x94D049BB133111EB' };

function genTys(p: Program): Ty[] {
  return [NAT, ...(p.hasU32 ? [U32] : []), BOOL, ...p.lists, ...p.adts];
}

function seedOf(lawIndex: number): string {
  return String(1000003 * (lawIndex + 1));
}

function collectTypes(p: Pick<Program, 'fns' | 'laws' | 'cases'>): { adts: AdtTy[]; lists: Ty[]; hasU32: boolean } {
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

function collectU32Ops(p: Pick<Program, 'fns' | 'laws'>): Set<U32Op> {
  const ops = new Set<U32Op>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'u32bin') ops.add(e.op);
    else if (e.k === 'u32un') ops.add(e.op);
    else if (e.k === 'u32shift') ops.add(e.op);
    else if (e.k === 'u32tonat') ops.add(e.op);
    else if (e.k === 'u32fromnat') ops.add('from_nat');
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

function collectNatOps(p: Pick<Program, 'fns' | 'laws'>): Set<NatBinOp | NatUnOp> {
  const ops = new Set<NatBinOp | NatUnOp>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'natbin') ops.add(e.op);
    else if (e.k === 'natun') ops.add(e.op);
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

// ---------- Rust

type TcoCtx = {
  name: string;
  params: readonly { name: string; rawName: string; ty: Ty }[];
  trmcElTy?: string;
  recordTrmc?: RecordTrmcSpec;
  optionTrmc?: OptionTrmcSpec;
  rightFold?: RightFoldSpec;
  recordRetTy?: string;
};

function rsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'u64';
    case 'u32':
      return 'u32';
    case 'bool':
      return 'bool';
    case 'list':
      return `Rc<List<${rsTy(t.el)}>>`;
    case 'adt': {
      const an = tyName(t);
      return RECURSIVE_ADTS.has(an) ? `Rc<${an}>` : an;
    }
  }
}

function rsNatBin(op: NatBinOp, a: string, b: string): string {
  return `${rtId(`nat_${op}`)}(${a}, ${b})`;
}

function collectMutatedLoopParams(f: Fn): Set<string> {
  const mutated = new Set<string>();
  const tcoParams = f.tailRecursive && f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
  const noteSelfArgs = (args: readonly Expr[]): void => {
    args.forEach((a, i) => {
      const p = tcoParams[i];
      if (p !== undefined && !(a.k === 'var' && a.n === p.name)) {
        mutated.add(p.name);
      }
    });
  };
  const walk = (s: Stmt): void => {
    if (f.recordTrmc !== undefined) {
      const recStep = matchRecordTrmcStmt(s, f.name, f.recordTrmc);
      if (recStep !== null) {
        noteSelfArgs(recStep.selfArgs);
        return;
      }
    }
    switch (s.k) {
      case 'unreachable':
        return;
      case 'let':
        walk(s.body);
        return;
      case 'match':
        for (const a of s.arms) walk(a.body);
        if (s.dflt !== null) walk(s.dflt);
        return;
      case 'ret': {
        if (
          (f.tailRecursive ||
            f.trmc === true ||
            f.recordTrmc !== undefined ||
            f.optionTrmc !== undefined ||
            f.rightFold !== undefined) &&
          s.e.k === 'call' &&
          s.e.f === f.name
        ) {
          noteSelfArgs(s.e.args);
          return;
        }
        if (f.trmc === true && f.ret.k === 'list') {
          if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === f.name) {
            noteSelfArgs(s.e.t.args);
            return;
          }
          if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === f.name) {
            noteSelfArgs(s.e.b.args);
            return;
          }
        }
        if (f.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, f.name, f.optionTrmc);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
        if (f.rightFold !== undefined) {
          const step = matchRightFoldStep(s.e, f.name, f.rightFold);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
      }
    }
  };
  walk(f.body);
  return mutated;
}

function rsCountVarUsesExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  let total = 0;
  for (const ch of children(e)) total += rsCountVarUsesExpr(ch, target);
  return total;
}

function rsCountChangedSelfArgs(args: readonly Expr[], tco: TcoCtx, target: string): number {
  let total = 0;
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p !== undefined && a.k === 'var' && a.n === p.name) return;
    total += rsCountVarUsesExpr(a, target);
  });
  return total;
}

function rsCountVarUsesStmt(s: Stmt | undefined, target: string, tco: TcoCtx | null): number {
  if (s === undefined) return 0;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) {
      let total = rsCountChangedSelfArgs(recStep.selfArgs, tco, target);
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
      return rsCountVarUsesExpr(s.e, target) + (s.n === target ? 0 : rsCountVarUsesStmt(s.body, target, tco));
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? rsCountVarUsesStmt(s.dflt, target, tco) : 0;
      for (const a of s.arms) {
        if (a.binds.some((b) => b.n === target)) continue;
        const u = rsCountVarUsesStmt(a.body, target, tco);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return rsCountChangedSelfArgs(s.e.args, tco, target);
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          return rsCountVarUsesExpr(s.e.h, target) + rsCountChangedSelfArgs(s.e.t.args, tco, target);
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          return rsCountVarUsesExpr(s.e.a, target) + rsCountChangedSelfArgs(s.e.b.args, tco, target);
        }
      }
      if (tco?.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, tco.name, tco.optionTrmc);
        if (step !== null) {
          return rsCountVarUsesExpr(step.elem, target) + rsCountChangedSelfArgs(step.selfArgs, tco, target);
        }
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const step = matchRightFoldStep(s.e, tco.name, tco.rightFold);
        if (step !== null) {
          let total = rsCountChangedSelfArgs(step.selfArgs, tco, target);
          for (const ce of step.capturedExprs) total += rsCountVarUsesExpr(ce, target);
          return total;
        }
      }
      return rsCountVarUsesExpr(s.e, target);
    }
  }
}

function rsExpr(e: Expr, moveSet: ReadonlySet<string> = new Set()): string {
  switch (e.k) {
    case 'var':
      return e.ty.k === 'nat' || e.ty.k === 'u32' || e.ty.k === 'bool' || moveSet.has(e.n) ? e.n : `${e.n}.clone()`;
    case 'nat':
      return `${e.v}u64`;
    case 'u32':
      return `${e.v}u32`;
    case 'bool':
      return String(e.v);
    case 'natbin':
      return rsNatBin(e.op, rsExpr(e.a, moveSet), rsExpr(e.b, moveSet));
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${rsExpr(e.a, moveSet)})`;
    case 'u32bin':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet)}, ${rsExpr(e.b, moveSet)})`;
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet)})`;
    case 'u32shift':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet)}, ${rsExpr(e.b, moveSet)})`;
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${rsExpr(e.a, moveSet)})`;
    case 'booltonat':
      return `(if ${rsExpr(e.a, moveSet)} { 1u64 } else { 0u64 })`;
    case 'cmp':
      return `(${rsExpr(e.a, moveSet)} ${e.op} ${rsExpr(e.b, moveSet)})`;
    case 'append':
      return `${rtId('list_append')}(&${rsExpr(e.a, moveSet)}, ${rsExpr(e.b, moveSet)})`;
    case 'nil':
      return 'Rc::new(List::Nil)';
    case 'cons':
      return `Rc::new(List::Con(${rsExpr(e.h, moveSet)}, ${rsExpr(e.t, moveSet)}))`;
    case 'ctor': {
      const an = tyName(e.ty);
      const cn = id(e.ctor);
      const raw =
        e.args.length === 0 ? `${an}::${cn}` : `${an}::${cn}(${e.args.map((a) => rsExpr(a, moveSet)).join(', ')})`;
      return RECURSIVE_ADTS.has(an) ? `Rc::new(${raw})` : raw;
    }
    case 'call':
      return `${id(e.f)}(${e.args.map((a) => rsExpr(a, moveSet)).join(', ')})`;
  }
}

function rsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string, moveSet: ReadonlySet<string>): string {
  let temps = '';
  let assigns = '';
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    temps += `${ind}let __t${i} = ${rsExpr(a, moveSet)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  });
  return `${temps}${assigns}`;
}

function rsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
  moveSet: ReadonlySet<string>,
): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') code += `${ind}__trmc_h_${lf.idx}.push(${rsExpr(up.elem, moveSet)});\n`;
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${rsExpr(up.delta, moveSet)});\n`
          : `${ind}__trmc_a_${af.idx} = __trmc_a_${af.idx}.wrapping_add(${rsExpr(up.delta, moveSet)});\n`;
    }
  }
  code += rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet);
  return `${code}${ind}continue;\n`;
}

function rsStmt(s: Stmt, ind: string, tco: TcoCtx | null, moveSet: ReadonlySet<string> = new Set()): string {
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, moveSet);
  }
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${rsEmitSelfStepAssigns(s.e.args, tco, ind, moveSet)}${ind}continue;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(s.e.h, moveSet)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.t.args, tco, ind, moveSet)}${ind}continue;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const pushCode = `${ind}{ let mut __c = ${rsExpr(s.e.a, moveSet)}; while let List::Con(__h, __t) = &*__c { __trmc_acc.push(__h.clone()); let __n = __t.clone(); __c = __n; } }\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.b.args, tco, ind, moveSet)}${ind}continue;\n`;
        }
        return `${ind}let mut __res: Rc<List<${tco.trmcElTy}>> = ${rsExpr(s.e, moveSet)};\n${ind}while let Some(__h) = __trmc_acc.pop() { __res = Rc::new(List::Con(__h, __res)); }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined) {
        const spec = tco.recordTrmc;
        const an = tyName(spec.adt);
        const cn = id(spec.ctor);
        const fVars = spec.fields.map((_, i) => `__rf${i}`);
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_h_${lf.idx}.is_empty()`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} == 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const fv = fVars[lf.idx] ?? '__rf0';
          mergeCode += `let mut __list_${lf.idx} = ${fv}; while let Some(__h) = __trmc_h_${lf.idx}.pop() { __list_${lf.idx} = Rc::new(List::Con(__h, __list_${lf.idx})); } `;
        }
        for (const af of spec.addFields) {
          const fv = fVars[af.idx] ?? '__rf0';
          const sumExpr =
            af.scalarKind === 'nat'
              ? `${rtId('nat_add')}(__trmc_a_${af.idx}, ${fv})`
              : `__trmc_a_${af.idx}.wrapping_add(${fv})`;
          mergeCode += `let __sum_${af.idx} = if __trmc_a_${af.idx} == 0 { ${fv} } else { ${sumExpr} }; `;
        }
        const rebuilt = fVars
          .map((v, i) => (listSet.has(i) ? `__list_${i}` : addMap.has(i) ? `__sum_${i}` : v))
          .join(', ');
        return `${ind}let __res: ${an} = ${rsExpr(s.e, moveSet)};\n${ind}if ${emptyCond} { return __res; }\n${ind}match __res { ${an}::${cn}(${fVars.join(', ')}) => { ${mergeCode}return ${an}::${cn}(${rebuilt}); } }\n`;
      }
      if (tco?.optionTrmc !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        if (step !== null) {
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(step.elem, moveSet)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet)}${ind}continue;\n`;
        }
        const an = tyName(spec.adt);
        return `${ind}let __res: ${an} = ${rsExpr(s.e, moveSet)};\n${ind}if __trmc_acc.is_empty() { return __res; }\n${ind}match __res { ${an}::${id(spec.noneCtor)} => return ${an}::${id(spec.noneCtor)}, ${an}::${id(spec.someCtor)}(__rf0) => { let mut __list = __rf0; while let Some(__h) = __trmc_acc.pop() { __list = Rc::new(List::Con(__h, __list)); } return ${an}::${id(spec.someCtor)}(__list); } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const frameVal =
            step.capturedExprs.length === 1
              ? rsExpr(step.capturedExprs[0] ?? refuse('missing capturedExpr'), moveSet)
              : `(${step.capturedExprs.map((ce) => rsExpr(ce, moveSet)).join(', ')})`;
          const pushCode = `${ind}__rf_acc.push(${frameVal});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet)}${ind}continue;\n`;
        }
        const pat = spec.captured.length === 1 ? '__rf_0' : `(${spec.captured.map((_, i) => `__rf_${i}`).join(', ')})`;
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_0';
          const rhs = spec.recIdx === 0 ? '__rf_0' : '__res';
          foldExpr =
            spec.binKind === 'natbin' ? rsNatBin(spec.op, lhs, rhs) : `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
        }
        return `${ind}let mut __res: ${tco.recordRetTy} = ${rsExpr(s.e, moveSet)};\n${ind}while let Some(${pat}) = __rf_acc.pop() { __res = ${foldExpr}; }\n${ind}return __res;\n`;
      }
      return `${ind}return ${rsExpr(s.e, moveSet)};\n`;
    case 'let': {
      const rhs = rsExpr(s.e, moveSet);
      const nextMove = new Set(moveSet);
      nextMove.delete(s.n);
      if (rsCountVarUsesStmt(s.body, s.n, tco) === 1) nextMove.add(s.n);
      return `${ind}let ${s.n}: ${rsTy(s.ty)} = ${rhs};\n${rsStmt(s.body, ind, tco, nextMove)}`;
    }
    case 'unreachable':
      return `${ind}unreachable!()\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string, armMoves: ReadonlySet<string> = moveSet): string =>
        a !== undefined
          ? rsStmt(a.body, ind2, tco, armMoves)
          : s.dflt !== null
            ? rsStmt(s.dflt, ind2, tco, armMoves)
            : `${ind2}unreachable!()\n`;
      if (t.k === 'nat') {
        const z = arm('Zero');
        const p = arm('Succ');
        const pb = p?.binds[0];
        const usePred = pb !== undefined && stmtReadsVar(p?.body ?? s.dflt ?? undefined, pb.n);
        return `${ind}if ${s.scrut} == 0 {\n${body(z, `${ind}  `)}${ind}} else {\n${usePred && pb !== undefined ? `${ind}  let ${pb.n}: u64 = ${s.scrut} - 1;\n` : ''}${body(p, `${ind}  `)}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('Rust target does not support pattern matching directly on U32');
      if (t.k === 'list') {
        const c = arm('Con');
        const [hb, tb] = c?.binds ?? [];
        const cBody = c?.body ?? s.dflt ?? undefined;
        const useH = hb !== undefined && stmtReadsVar(cBody, hb.n);
        const useT = tb !== undefined && stmtReadsVar(cBody, tb.n);
        const conMoves = new Set(moveSet);
        if (hb !== undefined) {
          conMoves.delete(hb.n);
          if (useH && rsCountVarUsesStmt(cBody, hb.n, tco) === 1) conMoves.add(hb.n);
        }
        if (tb !== undefined) {
          conMoves.delete(tb.n);
          if (useT && rsCountVarUsesStmt(cBody, tb.n, tco) === 1) conMoves.add(tb.n);
        }
        return `${ind}match &*${s.scrut} {\n${ind}  List::Nil => {\n${body(arm('Nil'), `${ind}    `)}${ind}  }\n${ind}  List::Con(${useH ? 'h__' : '_h__'}, ${useT ? 't__' : '_t__'}) => {\n${useH && hb !== undefined ? `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = ${hb.ty.k === 'nat' || hb.ty.k === 'u32' || hb.ty.k === 'bool' ? '*h__' : 'h__.clone()'};\n` : ''}${useT && tb !== undefined ? `${ind}    let ${tb.n}: ${rsTy(tb.ty)} = t__.clone();\n` : ''}${body(c, `${ind}    `, conMoves)}${ind}  }\n${ind}}\n`;
      }
      const an = tyName(t);
      const ctors = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(an);
      const target = isRec ? `&*${s.scrut}` : `&${s.scrut}`;
      let out = `${ind}match ${target} {\n`;
      for (const c of ctors) {
        const a = arm(c.name);
        const aBody = a?.body ?? s.dflt ?? undefined;
        const usedIdx = new Set<number>();
        const armMoves = new Set(moveSet);
        a?.binds.forEach((b, i) => {
          armMoves.delete(b.n);
          if (stmtReadsVar(aBody, b.n)) {
            usedIdx.add(i);
            if (rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
          }
        });
        const fs = c.fields.map((_, i) => (usedIdx.has(i) ? `f${i}__` : `_f${i}__`));
        out += `${ind}  ${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => {\n`;
        a?.binds.forEach((b, i) => {
          if (usedIdx.has(i))
            out += `${ind}    let ${b.n}: ${rsTy(b.ty)} = ${b.ty.k === 'nat' || b.ty.k === 'u32' || b.ty.k === 'bool' ? `*f${i}__` : `f${i}__.clone()`};\n`;
        });
        out += `${body(a, `${ind}    `, armMoves)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function rsShow(t: Ty, x: string): string {
  return `show_${tyName(t)}(&${x})`;
}

function rsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let o = `fn ${rtId('nat_add')}(a: u64, b: u64) -> u64 { let s = a + b; assert!(s < (1u64 << 48), "Nat past 2^48"); s }\n`;
  if (ops.has('double')) o += `fn ${rtId('nat_double')}(a: u64) -> u64 { ${rtId('nat_add')}(a, a) }\n`;
  if (ops.has('tri'))
    o += `fn ${rtId('nat_tri')}(a: u64) -> u64 { if a <= 1 { 0 } else if (a & 1) == 0 { (a >> 1).checked_mul(a - 1).expect("Nat overflow") } else { a.checked_mul((a - 1) >> 1).expect("Nat overflow") } }\n`;
  if (ops.has('sum_sq'))
    o += `fn ${rtId('nat_sum_sq')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 94519, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = (a << 1) - 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('tetra'))
    o += `fn ${rtId('nat_tetra')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 119086, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = a + 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('prefix_xor'))
    o += `fn ${rtId('nat_prefix_xor')}(a: u64) -> u64 { match a & 3 { 0 => 0, 1 => a - 1, 2 => 1, _ => a } }\n`;
  if (ops.has('sub')) o += `fn ${rtId('nat_sub')}(a: u64, b: u64) -> u64 { a.saturating_sub(b) }\n`;
  if (ops.has('mul'))
    o += `fn ${rtId('nat_mul')}(a: u64, b: u64) -> u64 { let p = a.checked_mul(b).expect("Nat past 2^48"); assert!(p < (1u64 << 48), "Nat past 2^48"); p }\n`;
  if (ops.has('div')) o += `fn ${rtId('nat_div')}(a: u64, b: u64) -> u64 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('nat_mod')}(a: u64, b: u64) -> u64 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('min')) o += `fn ${rtId('nat_min')}(a: u64, b: u64) -> u64 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('nat_max')}(a: u64, b: u64) -> u64 { if a < b { b } else { a } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('nat_bit_and')}(a: u64, b: u64) -> u64 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('nat_bit_or')}(a: u64, b: u64) -> u64 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('nat_bit_xor')}(a: u64, b: u64) -> u64 { a ^ b }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('nat_shl')}(a: u64, b: u64) -> u64 { if a == 0 { return 0; } assert!(b < 48, "Nat past 2^48"); let r = a << b; assert!(r < (1u64 << 48) && (r >> b) == a, "Nat past 2^48"); r }\n`;
  if (ops.has('shr')) o += `fn ${rtId('nat_shr')}(a: u64, b: u64) -> u64 { if b >= 48 { 0 } else { a >> b } }\n`;
  if (ops.has('pow'))
    o += `fn ${rtId('nat_pow')}(a: u64, b: u64) -> u64 { if b == 0 || a == 1 { return 1; } if a == 0 { return 0; } assert!(b <= 47, "Nat past 2^48"); let mut res = 1u64; let mut base = a; let mut exp = b; loop { if (exp & 1) != 0 { res = res.checked_mul(base).expect("Nat past 2^48"); assert!(res < (1u64 << 48), "Nat past 2^48"); } exp >>= 1; if exp == 0 { break; } base = base.checked_mul(base).expect("Nat past 2^48"); assert!(base < (1u64 << 48), "Nat past 2^48"); } res }\n`;
  if (ops.has('geom'))
    o += `fn ${rtId('nat_geom')}(a: u64, b: u64) -> u64 { if b == 0 { return 0; } if a == 0 { return 1; } if a == 1 { assert!(b < (1u64 << 48), "Nat past 2^48"); return b; } assert!(b <= 48, "Nat past 2^48"); if a == 2 { return (1u64 << b) - 1; } let mut s = 1u64; for _ in 1..b { s = s.checked_mul(a).and_then(|x| x.checked_add(1)).expect("Nat past 2^48"); assert!(s < (1u64 << 48), "Nat past 2^48"); } s }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('nat_popcount')}(a: u64) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz_z0'))
    o += `fn ${rtId('nat_ctz_z0')}(a: u64) -> u64 { if a == 0 { 0 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('ctz_z64'))
    o += `fn ${rtId('nat_ctz_z64')}(a: u64) -> u64 { if a == 0 { 64 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('bit_len')) o += `fn ${rtId('nat_bit_len')}(a: u64) -> u64 { (64 - a.leading_zeros()) as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('nat_log2')}(a: u64) -> u64 { if a == 0 { 0 } else { (63 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

function rsU32Helpers(ops: ReadonlySet<U32Op>): string {
  let o = '';
  if (ops.has('add')) o += `fn ${rtId('u32_add')}(a: u32, b: u32) -> u32 { a.wrapping_add(b) }\n`;
  if (ops.has('sub')) o += `fn ${rtId('u32_sub')}(a: u32, b: u32) -> u32 { a.wrapping_sub(b) }\n`;
  if (ops.has('mul')) o += `fn ${rtId('u32_mul')}(a: u32, b: u32) -> u32 { a.wrapping_mul(b) }\n`;
  if (ops.has('div')) o += `fn ${rtId('u32_div')}(a: u32, b: u32) -> u32 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('u32_mod')}(a: u32, b: u32) -> u32 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('u32_bit_and')}(a: u32, b: u32) -> u32 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('u32_bit_or')}(a: u32, b: u32) -> u32 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('u32_bit_xor')}(a: u32, b: u32) -> u32 { a ^ b }\n`;
  if (ops.has('min')) o += `fn ${rtId('u32_min')}(a: u32, b: u32) -> u32 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('u32_max')}(a: u32, b: u32) -> u32 { if a < b { b } else { a } }\n`;
  if (ops.has('inc')) o += `fn ${rtId('u32_inc')}(a: u32) -> u32 { a.wrapping_add(1) }\n`;
  if (ops.has('not')) o += `fn ${rtId('u32_not')}(a: u32) -> u32 { !a }\n`;
  if (ops.has('shl1')) o += `fn ${rtId('u32_shl1')}(a: u32) -> u32 { a << 1 }\n`;
  if (ops.has('shr1')) o += `fn ${rtId('u32_shr1')}(a: u32) -> u32 { a >> 1 }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('u32_shl')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a << (n as u32) } }\n`;
  if (ops.has('shr'))
    o += `fn ${rtId('u32_shr')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a >> (n as u32) } }\n`;
  if (ops.has('to_nat')) o += `fn ${rtId('u32_to_nat')}(a: u32) -> u64 { a as u64 }\n`;
  if (ops.has('from_nat')) o += `fn ${rtId('u32_from_nat')}(n: u64) -> u32 { n as u32 }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('u32_popcount')}(a: u32) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz')) o += `fn ${rtId('u32_ctz')}(a: u32) -> u64 { a.trailing_zeros() as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('u32_log2')}(a: u32) -> u64 { if a == 0 { 0 } else { (31 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

function emitRust(p: Program, module: string | null = null): string {
  let o =
    module !== null
      ? `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module}#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code, clippy::all, clippy::pedantic, clippy::nursery)]\nuse std::rc::Rc;\n\n`
      : '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code)]\nuse std::rc::Rc;\n\n';
  o += '#[derive(Clone, PartialEq)]\npub enum List<T> { Nil, Con(T, Rc<List<T>>) }\n\n';
  o += rsNatHelpers(p.natOps);
  o += rsU32Helpers(p.u32Ops);
  o += `fn ${rtId('list_append')}<T: Clone>(a: &Rc<List<T>>, b: Rc<List<T>>) -> Rc<List<T>> {\n  if matches!(&**a, List::Nil) { return b; }\n  let mut xs = Vec::new(); let mut c: &List<T> = &**a;\n  while let List::Con(h, t) = c { xs.push(h.clone()); c = &**t; }\n  let mut r = b; for h in xs.into_iter().rev() { r = Rc::new(List::Con(h, r)); } r\n}\n\n`;
  for (const a of p.adts) {
    const an = tyName(a);
    const rty = rsTy(a);
    const isRec = RECURSIVE_ADTS.has(an);
    const ctors = adtCtors(a);
    o += `#[derive(Clone, PartialEq)]\npub enum ${an} { ${ctors
      .map((c) => (c.fields.length ? `${id(c.name)}(${c.fields.map((f) => rsTy(f.ty)).join(', ')})` : id(c.name)))
      .join(', ')} }\n`;
    // Each ADT's text is written into one caller buffer (`write_*`), so a show allocates once, never a String per field.
    o += `pub fn write_${an}(x: &${rty}, out: &mut String) {\n  match ${isRec ? '&**x' : 'x'} {\n${ctors
      .map((c) => {
        const fs = c.fields.map((_, i) => `f${i}`);
        const body = fs.length
          ? `{ out.push_str("${c.name}("); ${c.fields.map((f, i) => `${i ? `out.push(','); ` : ''}write_${tyName(f.ty)}(f${i}, out);`).join(' ')} out.push(')'); }`
          : `out.push_str("${c.name}"),`;
        return `    ${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => ${body}\n`;
      })
      .join('')}  }\n}\n`;
    o += `pub fn show_${an}(x: &${rty}) -> String { let mut s = String::new(); write_${an}(x, &mut s); s }\n\n`;
  }
  o +=
    'pub fn write_Nat(x: &u64, out: &mut String) { out.push_str(&x.to_string()); }\npub fn write_Bool(x: &bool, out: &mut String) { out.push_str(if *x { "true" } else { "false" }); }\n';
  o += 'pub fn show_Nat(x: &u64) -> String { x.to_string() }\npub fn show_Bool(x: &bool) -> String { x.to_string() }\n';
  if (p.hasU32) {
    o +=
      'pub fn write_U32(x: &u32, out: &mut String) { out.push_str(&x.to_string()); }\npub fn show_U32(x: &u32) -> String { x.to_string() }\n';
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    o += `pub fn write_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>, out: &mut String) {\n  out.push('['); let mut c: &List<${rsTy(l.el)}> = &**x; let mut first = true;\n  while let List::Con(h, t) = c { if !first { out.push(','); } first = false; write_${tyName(l.el)}(h, out); c = &**t; }\n  out.push(']');\n}\n`;
    o += `pub fn show_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>) -> String { let mut s = String::new(); write_${tyName(l)}(x, &mut s); s }\n`;
  }
  for (const f of p.fns) {
    const mutatedParams = collectMutatedLoopParams(f);
    const fmtLoopParams = (): string =>
      f.params.map((x) => `${mutatedParams.has(x.name) ? 'mut ' : ''}${x.name}: ${rsTy(x.ty)}`).join(', ');
    if (f.tailRecursive) {
      const params = fmtLoopParams();
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let mut ${f.additiveAcc.name}: ${rsTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? `${(f.additiveAcc.init ?? 0) >>> 0}u32` : `${f.additiveAcc.init ?? 0}u64`};\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n${accDecl}  loop {\n${rsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const params = fmtLoopParams();
      const elTy = rsTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const params = fmtLoopParams();
      const decls = [
        ...f.recordTrmc.listFields.map((lf) => `  let mut __trmc_h_${lf.idx}: Vec<${rsTy(lf.elTy)}> = Vec::new();\n`),
        ...f.recordTrmc.addFields.map((af) => `  let mut __trmc_a_${af.idx}: ${rsTy(af.ty)} = 0;\n`),
      ].join('');
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n${decls}  loop {\n${rsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const params = fmtLoopParams();
      const elTy = rsTy(f.optionTrmc.elTy);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.rightFold !== undefined) {
      const params = fmtLoopParams();
      const frameTy =
        f.rightFold.captured.length === 1
          ? rsTy((f.rightFold.captured[0] ?? refuse('missing captured')).ty)
          : `(${f.rightFold.captured.map((c) => rsTy(c.ty)).join(', ')})`;
      const retRs = rsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retRs };
      o += `\npub fn ${id(f.name)}(${params}) -> ${retRs} {\n  let mut __rf_acc: Vec<${frameTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else {
      const initMoves = new Set<string>();
      for (const x of f.params) {
        if (rsCountVarUsesStmt(f.body, x.name, null) === 1) initMoves.add(x.name);
      }
      o += `\npub fn ${id(f.name)}(${f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ')}) -> ${rsTy(f.ret)} {\n${rsStmt(f.body, '  ', null, initMoves)}}\n`;
    }
  }
  for (const l of p.laws) {
    o += `\npub fn law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ')}) -> (bool, String) {\n`;
    for (const h of l.hyps)
      o += `  if ${rsShow(h.ty, `(${rsExpr(h.a)})`)} != ${rsShow(h.ty, `(${rsExpr(h.b)})`)} { return (true, "vacuous".to_string()); }\n`;
    o += `  let a = ${rsExpr(l.a)};\n  let b = ${rsExpr(l.b)};\n  let sa = ${rsShow(l.ty, 'a')};\n  (sa == ${rsShow(l.ty, 'b')}, sa)\n}\n`;
  }
  if (module !== null) return o + emitRustCorpus(p);
  o +=
    '\nfn main() {\n  let allow_vacuous = std::env::args().any(|a| a == "--allow-vacuous");\n  let mut failed = 0u64;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    o += `  {\n    let mut pass = 0u64; let mut tested = 0u64; let mut vacuous = 0u64; let n = ${cs.length}u64;\n`;
    cs.forEach((row, i) => {
      o += `    { let (ok, v) = law_${id(l.name)}(${row.map((v) => rsExpr(valExpr(v))).join(', ')}); println!("law ${l.name} ${i} {} {}", ok, v); if !ok { tested += 1; } else if v == "vacuous" { pass += 1; vacuous += 1; } else { pass += 1; tested += 1; } }\n`;
    });
    o += `    println!("summary ${l.name} {}/{} ${l.proven ? 'proven' : 'open'} tested={} vacuous={}", pass, n, tested, vacuous);\n`;
    o += `    ${l.params.length > 0 ? `let mut r = Rng(${seedOf(li)}); ` : ''}let mut ppass = 0u64; let mut ptested = 0u64; let mut pvacuous = 0u64;\n`;
    o += `    for i in 0..${p.props} { ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, ${p.propLen}); `).join('')}let (ok, v) = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')}); println!("prop ${l.name} {} {} {}", i, ok, v); if !ok { ptested += 1; } else if v == "vacuous" { ppass += 1; pvacuous += 1; } else { ppass += 1; ptested += 1; } }\n`;
    o += `    println!("propsummary ${l.name} {}/${p.props} tested={} vacuous={}", ppass, ptested, pvacuous);\n`;
    o += `    let tot = n + ${p.props}u64; let tot_tested = tested + ptested; let tot_vacuous = vacuous + pvacuous; let law_failed = (n - pass) + (${p.props}u64 - ppass);\n`;
    o += `    println!("definedness ${l.name} total={} tested={} vacuous={} failed={}", tot, tot_tested, tot_vacuous, law_failed);\n`;
    o += '    failed += law_failed; if !allow_vacuous && tot > 0 && tot_tested == 0 { failed += 1; }\n  }\n';
  });
  o += '  std::process::exit(if failed == 0 { 0 } else { 1 });\n}\n';
  o += `\nstruct Rng(u64);\nimpl Rng { fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  return o;
}

// Module mode: the model, its laws, the seeded generators and each law's
// enumerated corpus, as a Rust module a binding driver in the code's own crate
// includes. The driver runs the model and the code on the same inputs.
function emitRustCorpus(p: Program): string {
  let o = `\npub struct Rng(pub u64);\nimpl Rng { pub fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'pub fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'pub fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'pub fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `pub fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  if (p.laws.length > 0) {
    o +=
      '\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct LawStats { pub total: u64, pub tested: u64, pub vacuous: u64, pub failed: u64 }\nimpl LawStats {\n  pub fn is_vacuous(&self) -> bool { self.total > 0 && self.tested == 0 }\n  pub fn passed(&self) -> bool { self.failed == 0 && !self.is_vacuous() }\n}\n';
  }
  p.laws.forEach((l, li) => {
    const tys = l.params.map((x) => rsTy(x.ty));
    const tuple = tys.length === 1 ? `(${tys[0]},)` : `(${tys.join(', ')})`;
    const rows = p.cases.get(l.name) ?? [];
    const formatRow = (row: Val[]): string =>
      row.length === 0
        ? '()'
        : row.length === 1
          ? `(${rsExpr(valExpr(row[0] as Val))},)`
          : `(${row.map((v) => rsExpr(valExpr(v))).join(', ')})`;
    const corpusBlock =
      rows.length === 0 ? '{ vec![] }' : `{\n  vec![\n${rows.map((row) => `    ${formatRow(row)},\n`).join('')}  ]\n}`;
    o += `\n/// ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases.\npub fn corpus_${id(l.name)}() -> Vec<${tuple}> ${corpusBlock}\n`;
    o += `/// ${l.name}'s seed and draw size: the same stream every target draws.\npub const SEED_${id(l.name).toUpperCase()}: u64 = ${seedOf(li)};\npub const PROPS_${id(l.name).toUpperCase()}: u64 = ${p.props};\npub const PROP_LEN_${id(l.name).toUpperCase()}: u64 = ${p.propLen};\n`;
    const pat =
      l.params.length === 0
        ? '()'
        : l.params.length === 1
          ? `(${l.params[0]?.name},)`
          : `(${l.params.map((x) => x.name).join(', ')})`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let runs = (corpus_${id(l.name)}().len() as u64) + PROPS_${id(l.name).toUpperCase()};\n  if runs == 0 { return LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; }\n  let (ok, v) = law_${id(l.name)}();\n  if !ok { LawStats { total: runs, tested: runs, vacuous: 0, failed: runs } } else if v == "vacuous" { LawStats { total: runs, tested: 0, vacuous: runs, failed: 0 } } else { LawStats { total: runs, tested: runs, vacuous: 0, failed: 0 } }\n}\n`;
    } else {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let mut s = LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 };\n  for ${pat} in corpus_${id(l.name)}() {\n    let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  let mut r = Rng(SEED_${id(l.name).toUpperCase()});\n  for _ in 0..PROPS_${id(l.name).toUpperCase()} {\n    ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  s\n}\n`;
    }
  });
  return o;
}

// ---------- Goose

function gsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'i64';
    case 'u32':
      return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
    case 'bool':
      return 'bool';
    case 'list':
      return 'i64'; // an index into this list type's arena; -1 is Nil
    case 'adt':
      return tyName(t);
  }
}

function gsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
      return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${gsExpr(e.a)}, ${gsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${gsExpr(e.a)})`;
    case 'booltonat':
      return `${rtId('nat_from_bool')}(${gsExpr(e.a)})`;
    case 'cmp':
      if (e.ty === 'u32') {
        return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
      }
      return `(${gsExpr(e.a)} ${e.op} ${gsExpr(e.b)})`;
    case 'append':
      return `append_${tyName({ k: 'list', el: e.el })}(${gsExpr(e.a)}, ${gsExpr(e.b)})`;
    case 'nil':
      return '-1';
    case 'cons':
      return `cons_${tyName({ k: 'list', el: e.el })}(${gsExpr(e.h)}, ${gsExpr(e.t)})`;
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      const an = tyName(e.ty);
      const cn = id(e.ctor);
      return info.fields.length === 0
        ? `${an}.${cn}`
        : `${an}.${cn} { ${info.fields.map((f, i) => `${f.name}: ${gsExpr(e.args[i] ?? refuse('missing field'))}`).join(', ')} }`;
    }
    case 'call':
      return `${id(e.f)}(${e.args.map(gsExpr).join(', ')})`;
  }
}

function gsStmt(s: Stmt, ind: string): string {
  switch (s.k) {
    case 'ret':
      return `${ind}return ${gsExpr(s.e)};\n`;
    case 'let':
      return `${ind}let ${s.n}: ${gsTy(s.ty)} = ${gsExpr(s.e)};\n${gsStmt(s.body, ind)}`;
    case 'unreachable':
      return `${ind}abort("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? gsStmt(a.body, ind2)
          : s.dflt !== null
            ? gsStmt(s.dflt, ind2)
            : `${ind2}abort("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        return `${ind}if ${s.scrut} == 0 {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${pb !== undefined ? `${ind}  let ${pb.n}: i64 = ${s.scrut} - 1;\n` : ''}${body(arm('Succ'), `${ind}  `)}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32')
        return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
      if (t.k === 'list') {
        const c = arm('Con');
        const [hb, tb] = c?.binds ?? [];
        const ar = `ARENA_${tyName(t)}`;
        return `${ind}if ${s.scrut} < 0 {\n${body(arm('Nil'), `${ind}  `)}${ind}} else {\n${hb !== undefined ? `${ind}  let ${hb.n}: ${gsTy(hb.ty)} = ${ar}[${s.scrut}].head;\n` : ''}${tb !== undefined ? `${ind}  let ${tb.n}: i64 = ${ar}[${s.scrut}].tail;\n` : ''}${body(c, `${ind}  `)}${ind}}\n`;
      }
      let out = `${ind}match ${s.scrut} {\n`;
      for (const c of adtCtors(t)) {
        const a = arm(c.name);
        out += `${ind}  ${id(c.name)}${c.fields.length ? ' v__' : ''} => {\n`;
        a?.binds.forEach((b, i) => {
          out += `${ind}    let ${b.n}: ${gsTy(b.ty)} = v__.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${body(a, `${ind}    `)}${ind}  },\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function gsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let o = `fn ${rtId('nat_add')}(a: i64, b: i64) -> i64 { let s = a + b; assert(s < (1 << 48)); return s; }\n`;
  o += `fn ${rtId('nat_from_bool')}(b: bool) -> i64 { if b { return 1; } return 0; }\n`;
  if (ops.has('double')) o += `fn ${rtId('nat_double')}(a: i64) -> i64 { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `fn ${rtId('nat_tri')}(a: i64) -> i64 { if a <= 1 { return 0; } if a % 2 == 0 { return ${rtId('nat_mul')}(a / 2, a - 1); } return ${rtId('nat_mul')}(a, (a - 1) / 2); }\n`;
  if (ops.has('sum_sq'))
    o += `fn ${rtId('nat_sum_sq')}(a: i64) -> i64 { if a <= 1 { return 0; } assert(a <= 94519); var p = 0; if a % 2 == 0 { p = (a / 2) * (a - 1); } else { p = a * ((a - 1) / 2); } let q = 2 * a - 1; if p % 3 == 0 { return (p / 3) * q; } return p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `fn ${rtId('nat_tetra')}(a: i64) -> i64 { if a <= 1 { return 0; } assert(a <= 119086); var p = 0; if a % 2 == 0 { p = (a / 2) * (a - 1); } else { p = a * ((a - 1) / 2); } let q = a + 1; if p % 3 == 0 { return (p / 3) * q; } return p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `fn ${rtId('nat_prefix_xor')}(a: i64) -> i64 { if a <= 0 { return 0; } let r = a % 4; if r == 0 { return 0; } if r == 1 { return a - 1; } if r == 2 { return 1; } return a; }\n`;
  if (ops.has('sub')) o += `fn ${rtId('nat_sub')}(a: i64, b: i64) -> i64 { if a > b { return a - b; } return 0; }\n`;
  if (ops.has('mul') || ops.has('tri') || ops.has('pow') || ops.has('geom'))
    o += `fn ${rtId('nat_mul')}(a: i64, b: i64) -> i64 { if a != 0 && b > (((1 << 48) - 1) / a) { assert(false); } let p = a * b; assert(p < (1 << 48)); return p; }\n`;
  if (ops.has('div')) o += `fn ${rtId('nat_div')}(a: i64, b: i64) -> i64 { if b == 0 { return 0; } return a / b; }\n`;
  if (ops.has('mod')) o += `fn ${rtId('nat_mod')}(a: i64, b: i64) -> i64 { if b == 0 { return a; } return a % b; }\n`;
  if (ops.has('min')) o += `fn ${rtId('nat_min')}(a: i64, b: i64) -> i64 { if a < b { return a; } return b; }\n`;
  if (ops.has('max')) o += `fn ${rtId('nat_max')}(a: i64, b: i64) -> i64 { if a < b { return b; } return a; }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('nat_bit_and')}(a: i64, b: i64) -> i64 { return a & b; }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('nat_bit_or')}(a: i64, b: i64) -> i64 { return a | b; }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('nat_bit_xor')}(a: i64, b: i64) -> i64 { return a ^ b; }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('nat_shl')}(a: i64, b: i64) -> i64 { if a == 0 { return 0; } assert(b < 48); let r = a << b; assert(r < (1 << 48) && (r >> b) == a); return r; }\n`;
  if (ops.has('shr')) o += `fn ${rtId('nat_shr')}(a: i64, b: i64) -> i64 { if b >= 48 { return 0; } return a >> b; }\n`;
  if (ops.has('pow'))
    o += `fn ${rtId('nat_pow')}(a: i64, b: i64) -> i64 { if b == 0 || a == 1 { return 1; } if a == 0 { return 0; } assert(b <= 47); var res = 1; var base = a; var exp = b; while exp > 0 { if (exp & 1) != 0 { res = ${rtId('nat_mul')}(res, base); } exp = exp >> 1; if exp > 0 { base = ${rtId('nat_mul')}(base, base); } } return res; }\n`;
  if (ops.has('geom'))
    o += `fn ${rtId('nat_geom')}(a: i64, b: i64) -> i64 { if b == 0 { return 0; } if a == 0 { return 1; } if a == 1 { return b; } assert(b <= 48); var s = 1; var i = 1; while i < b { s = ${rtId('nat_add')}(${rtId('nat_mul')}(s, a), 1); i = i + 1; } return s; }\n`;
  if (ops.has('popcount'))
    o += `fn ${rtId('nat_popcount')}(a: i64) -> i64 { var x = a; var c = 0; while x != 0 { x = x & (x - 1); c = c + 1; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `fn ${rtId('nat_ctz_z0')}(a: i64) -> i64 { if a == 0 { return 0; } var x = a; var c = 0; while (x & 1) == 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `fn ${rtId('nat_ctz_z64')}(a: i64) -> i64 { if a == 0 { return 64; } var x = a; var c = 0; while (x & 1) == 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `fn ${rtId('nat_bit_len')}(a: i64) -> i64 { var x = a; var c = 0; while x > 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('nat_log2')}(a: i64) -> i64 { var x = a; var c = 0; while x > 1 { x = x >> 1; c = c + 1; } return c; }\n`;
  return `${o}\n`;
}

function emitGoose(p: Program): string {
  if (p.hasU32 || p.u32Ops.size > 0) {
    refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
  }
  let o = '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n\n';
  o += gsNatHelpers(p.natOps);
  for (const a of p.adts) {
    const an = tyName(a);
    o += `enum ${an} { ${adtCtors(a)
      .map((c) =>
        c.fields.length
          ? `${id(c.name)} { ${c.fields.map((f) => `${f.name}: ${gsTy(f.ty)}`).join(', ')} }`
          : id(c.name),
      )
      .join(', ')} }\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    const n = tyName(l);
    o += `struct Cell_${n} { head: ${gsTy(l.el)}, tail: i64 }\nvar ARENA_${n}: Cell_${n}[>..] = [];\n`;
    o += `fn cons_${n}(h: ${gsTy(l.el)}, t: i64) -> i64 { ARENA_${n}.push(Cell_${n} { head: h, tail: t }); return ARENA_${n}.len - 1; }\n`;
    o += `fn append_${n}(a: i64, b: i64) -> i64 {\n  var xs: ${gsTy(l.el)}[>..] = [];\n  var c = a;\n  while c >= 0 { xs.push(ARENA_${n}[c].head); c = ARENA_${n}[c].tail; }\n  var r = b;\n  var i = xs.len - 1;\n  while i >= 0 { r = cons_${n}(xs[i], r); i = i - 1; }\n  return r;\n}\n`;
  }
  o +=
    '\nfn show_Nat(x: i64, out: u8[>..]&) { format(out, x); }\nfn show_Bool(x: bool, out: u8[>..]&) { format(out, x); }\n';
  for (const a of p.adts) {
    const an = tyName(a);
    o += `fn show_${an}(x: ${an}, out: u8[>..]&) {\n  match x {\n${adtCtors(a)
      .map((c) =>
        c.fields.length
          ? `    ${id(c.name)} v => { format(out, "${c.name}("); ${c.fields.map((f, i) => `${i ? `format(out, ","); ` : ''}show_${tyName(f.ty)}(v.${f.name}, out);`).join(' ')} format(out, ")"); },\n`
          : `    ${id(c.name)} => { format(out, "${c.name}"); },\n`,
      )
      .join('')}  }\n}\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    const n = tyName(l);
    o += `fn show_${n}(x: i64, out: u8[>..]&) {\n  format(out, "[");\n  var c = x;\n  var first = true;\n  while c >= 0 { if !first { format(out, ","); } first = false; show_${tyName(l.el)}(ARENA_${n}[c].head, out); c = ARENA_${n}[c].tail; }\n  format(out, "]");\n}\n`;
  }
  for (const f of p.fns) {
    o += `\n${f.recursive ? 'recursive ' : ''}fn ${id(f.name)}(${f.params.map((x) => `${x.name}: ${gsTy(x.ty)}`).join(', ')}) -> ${gsTy(f.ret)} {\n${gsStmt(f.gooseBody ?? f.body, '  ')}}\n`;
  }
  for (const l of p.laws) {
    const params = [...l.params.map((x) => `${x.name}: ${gsTy(x.ty)}`), 'out: u8[>..]&'].join(', ');
    o += `\nfn law_${id(l.name)}(${params}) -> bool {\n`;
    l.hyps.forEach((h, i) => {
      o += `  var ha${i}: u8[>..] = [];\n  var hb${i}: u8[>..] = [];\n  show_${tyName(h.ty)}(${gsExpr(h.a)}, ha${i});\n  show_${tyName(h.ty)}(${gsExpr(h.b)}, hb${i});\n  if !eq_bytes(ha${i}, hb${i}) { format(out, "vacuous"); return true; }\n`;
    });
    o += `  var sb: u8[>..] = [];\n  show_${tyName(l.ty)}(${gsExpr(l.a)}, out);\n  show_${tyName(l.ty)}(${gsExpr(l.b)}, sb);\n  return eq_bytes(out, sb);\n}\n`;
  }
  o +=
    '\nfn eq_bytes(a: u8[:], b: u8[:]) -> bool {\n  if a.len != b.len { return false; }\n  for i in a.len { if a[i] != b[i] { return false; } }\n  return true;\n}\n';
  o +=
    'fn is_vacuous(v: u8[:]) -> bool {\n  return v.len == 7 && v[0] == 118 && v[1] == 97 && v[2] == 99 && v[3] == 117 && v[4] == 111 && v[5] == 117 && v[6] == 115;\n}\n';
  o += '\nfn main() {\n  var failed = 0;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    o += '  {\n    var pass = 0;\n    var tested = 0;\n    var vacuous = 0;\n';
    cs.forEach((row, i) => {
      o += `    { var v: u8[>..] = []; let ok = law_${id(l.name)}(${[...row.map((v) => gsExpr(valExpr(v))), 'v'].join(', ')}); print("law ${l.name} ${i} ", ok, " ", v); if !ok { tested++; } else if is_vacuous(v) { pass++; vacuous++; } else { pass++; tested++; } }\n`;
    });
    o += `    print("summary ${l.name} ", pass, "/", ${cs.length}, " ${l.proven ? 'proven' : 'open'} tested=", tested, " vacuous=", vacuous);\n`;
    o += `    var r = Rng { s: ${seedOf(li)} };\n    var ppass = 0;\n    var ptested = 0;\n    var pvacuous = 0;\n    for i in ${p.props} {\n${l.params.map((x) => `      let ${x.name} = gen_${tyName(x.ty)}(r, ${p.propLen});\n`).join('')}      var v: u8[>..] = [];\n      let ok = law_${id(l.name)}(${[...l.params.map((x) => x.name), 'v'].join(', ')});\n      print("prop ${l.name} ", i, " ", ok, " ", v);\n      if !ok { ptested++; } else if is_vacuous(v) { ppass++; pvacuous++; } else { ppass++; ptested++; }\n    }\n`;
    o += `    print("propsummary ${l.name} ", ppass, "/${p.props} tested=", ptested, " vacuous=", pvacuous);\n`;
    o += `    let tot = ${cs.length + p.props};\n    let tot_tested = tested + ptested;\n    let tot_vacuous = vacuous + pvacuous;\n    let law_failed = (${cs.length} - pass) + (${p.props} - ppass);\n    print("definedness ${l.name} total=", tot, " tested=", tot_tested, " vacuous=", tot_vacuous, " failed=", law_failed);\n    failed = failed + law_failed;\n    if tot > 0 && tot_tested == 0 { failed = failed + 1; }\n  }\n`;
  });
  o += '  if failed != 0 { exit(1); }\n}\n';
  o += `\nstruct Rng { s: u64 }\nfn rng_next(r: Rng&) -> u64 { r.s = r.s + ${MIX.inc}; var z = r.s; z = (z ^ (z >> 30)) * ${MIX.m1}; z = (z ^ (z >> 27)) * ${MIX.m2}; return z ^ (z >> 31); }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'fn gen_Nat(r: Rng&, m: i64) -> i64 { return (rng_next(r) % 3) as i64; }\n';
    else if (t.k === 'bool') o += 'fn gen_Bool(r: Rng&, m: i64) -> bool { return rng_next(r) % 2 == 0; }\n';
    else if (t.k === 'list')
      o += `fn gen_${n}(r: Rng&, m: i64) -> i64 {\n  let k = (rng_next(r) % ((m + 1) as u64)) as i64;\n  var xs: ${gsTy(t.el)}[>..] = [];\n  for j in k { xs.push(gen_${tyName(t.el)}(r, 3)); }\n  var l: i64 = -1;\n  var j = k - 1;\n  while j >= 0 { l = cons_${n}(xs[j], l); j = j - 1; }\n  return l;\n}\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(n);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}return ${c.fields.length ? `${n}.${id(c.name)} { ${c.fields.map((f, j) => `${f.name}: f${j}`).join(', ')} }` : `${n}.${id(c.name)}`};`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `fn gen_${n}(r: Rng&, m: i64) -> ${n} {\n  var d = m;\n  if d > 3 { d = 3; }\n  if d == 0 {\n    let c = rng_next(r) % ${base.length};\n${base.map((c, i) => `    if c == ${i} { ${arm(c, '0')} }\n`).join('')}    abort("gen");\n  }\n  let c = rng_next(r) % ${cs.length};\n${cs.map((c, i) => `  if c == ${i} { ${arm(c, 'd - 1')} }\n`).join('')}  abort("gen");\n}\n`;
      } else {
        o += `fn gen_${n}(r: Rng&, m: i64) -> ${n} {\n  let c = rng_next(r) % ${cs.length};\n${cs.map((c, i) => `  if c == ${i} { ${arm(c, '3')} }\n`).join('')}  abort("gen");\n}\n`;
      }
    }
  }
  return o;
}

// ---------- TypeScript

function tsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'number';
    case 'u32':
      return 'number';
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${tsTy(t.el)}>`;
    case 'adt':
      return tyName(t);
  }
}

function tsRel(op: Rel): string {
  if (op === '==') return '===';
  if (op === '!=') return '!==';
  return op;
}

function tsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32bin':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32shift':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${tsExpr(e.a)})`;
    case 'booltonat':
      return `(${tsExpr(e.a)} ? 1 : 0)`;
    case 'cmp':
      return e.ty === 'u32'
        ? `(((${tsExpr(e.a)}) >>> 0) ${tsRel(e.op)} ((${tsExpr(e.b)}) >>> 0))`
        : `(${tsExpr(e.a)} ${tsRel(e.op)} ${tsExpr(e.b)})`;
    case 'append':
      return `${rtId('list_append')}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'nil':
      return 'NIL';
    case 'cons':
      return `{ $: "Con", head: ${tsExpr(e.h)}, tail: ${tsExpr(e.t)} }`;
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${tsExpr(e.args[i] ?? refuse('missing field'))}`).join('')} } as const`;
    }
    case 'call':
      return `${id(e.f)}(${e.args.map(tsExpr).join(', ')})`;
  }
}

function tsEmitRecordTrmcStep(step: MatchedRecordTrmcStep, spec: RecordTrmcSpec, tco: TcoCtx, ind: string): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = tsTy(lf.elTy);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(up.elem)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${tsExpr(up.delta)});\n`
          : `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ((${tsExpr(up.delta)}) >>> 0)) >>> 0);\n`;
    }
  }
  code += tsEmitSelfStepAssigns(step.selfArgs, tco, ind);
  return `${code}${ind}continue tail;\n`;
}

function tsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string): string {
  let temps = '';
  let assigns = '';
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    temps += `${ind}const __t${i}: ${tsTy(p.ty)} = ${tsExpr(a)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  });
  return `${temps}${assigns}`;
}

function tsStmt(s: Stmt, ind: string, tco: TcoCtx | null): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return tsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind);
  }
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${tsEmitSelfStepAssigns(s.e.args, tco, ind)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const elTy = tco.trmcElTy;
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(s.e.h)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(s.e.t.args, tco, ind)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const elTy = tco.trmcElTy;
          const loopCode = `${ind}for (let __c: List<${elTy}> = ${tsExpr(s.e.a)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
          return `${loopCode}${tsEmitSelfStepAssigns(s.e.b.args, tco, ind)}${ind}continue tail;\n`;
        }
        return `${ind}const __res: List<${tco.trmcElTy}> = ${tsExpr(s.e)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.recordTrmc;
        const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
        if (singleLf !== undefined) {
          const rebuild = spec.fields
            .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
            .join('');
          return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
        }
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const elTy = tsTy(lf.elTy);
          mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
        }
        for (const af of spec.addFields) {
          const sumExpr =
            af.scalarKind === 'nat'
              ? `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`
              : `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
          mergeCode += `${ind}const __sum_${af.idx}: number = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
        }
        const rebuildFields = spec.fields
          .map(
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        const elTy = tsTy(spec.elTy);
        if (step !== null) {
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(step.elem)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
          return `${ind}return ${tsExpr(s.e)};\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
          return `${ind}const __tail: List<${elTy}> = ${tsExpr(s.e.args[0])};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
        }
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const fields = step.capturedExprs.map((ce, i) => `a${i}: ${tsExpr(ce)}, `).join('');
          const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
          return `${pushCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
        }
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_top.a${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
          const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
          foldExpr = `${rtId(`${spec.binKind === 'natbin' ? 'nat' : 'u32'}_${spec.op}`)}(${lhs}, ${rhs})`;
        }
        return `${ind}let __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      return `${ind}return ${tsExpr(s.e)};\n`;
    case 'let':
      return `${ind}const ${s.n} = ${tsExpr(s.e)};\n${tsStmt(s.body, ind, tco)}`;
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? tsStmt(a.body, ind2, tco)
          : s.dflt !== null
            ? tsStmt(s.dflt, ind2, tco)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succ = body(arm('Succ'), `${ind}  `);
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ) ? `${ind}  const ${pb.n} = ${s.scrut} - 1;\n` : '';
        return `${ind}if (${s.scrut} === 0) {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${s.scrut}) {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('TypeScript target does not support pattern matching directly on U32');
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      let out = `${ind}switch (${s.scrut}.$) {\n`;
      for (const c of ctors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        // a field the arm never reads is not bound: the emitted module compiles under noUnusedLocals
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n} = ${s.scrut}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function tsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, ex: string): string {
  let o = `${ex}function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `${ex}function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `${ex}function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `${ex}function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `${ex}function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${ex}function ${rtId('nat_prefix_xor')}(a: number): number { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('nat_sub')}(a: number, b: number): number { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 2 ** 48)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('nat_div')}(a: number, b: number): number { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('nat_mod')}(a: number, b: number): number { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${ex}function ${rtId('nat_min')}(a: number, b: number): number { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${ex}function ${rtId('nat_max')}(a: number, b: number): number { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('nat_bit_and')}(a: number, b: number): number { return Number(BigInt(a) & BigInt(b)); }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('nat_bit_or')}(a: number, b: number): number { return Number(BigInt(a) | BigInt(b)); }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('nat_bit_xor')}(a: number, b: number): number { return Number(BigInt(a) ^ BigInt(b)); }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = BigInt(a) << BigInt(b); if (r >= (1n << 48n)) throw new Error("Nat past 2^48"); return Number(r); }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('nat_shr')}(a: number, b: number): number { return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b)); }\n`;
  if (ops.has('pow'))
    o += `${ex}function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 2 ** 48)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 2 ** 48)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `${ex}function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('nat_popcount')}(a: number): number { let x = BigInt(a); let c = 0; while (x !== 0n) { x &= x - 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `${ex}function ${rtId('nat_ctz_z0')}(a: number): number { if (a === 0) return 0; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `${ex}function ${rtId('nat_ctz_z64')}(a: number): number { if (a === 0) return 64; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `${ex}function ${rtId('nat_bit_len')}(a: number): number { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('nat_log2')}(a: number): number { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

function tsU32Helpers(ops: ReadonlySet<U32Op>, ex: string): string {
  let o = '';
  if (ops.has('add'))
    o += `${ex}function ${rtId('u32_add')}(a: number, b: number): number { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('u32_sub')}(a: number, b: number): number { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('u32_mul')}(a: number, b: number): number { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('u32_div')}(a: number, b: number): number { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('u32_mod')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('u32_bit_and')}(a: number, b: number): number { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('u32_bit_or')}(a: number, b: number): number { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('u32_bit_xor')}(a: number, b: number): number { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${ex}function ${rtId('u32_min')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${ex}function ${rtId('u32_max')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${ex}function ${rtId('u32_inc')}(a: number): number { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${ex}function ${rtId('u32_not')}(a: number): number { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${ex}function ${rtId('u32_shl1')}(a: number): number { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${ex}function ${rtId('u32_shr1')}(a: number): number { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('u32_shl')}(a: number, n: number): number { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('u32_shr')}(a: number, n: number): number { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${ex}function ${rtId('u32_to_nat')}(a: number): number { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${ex}function ${rtId('u32_from_nat')}(n: number): number { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('u32_popcount')}(a: number): number { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${ex}function ${rtId('u32_ctz')}(a: number): number { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('u32_log2')}(a: number): number { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}

// The seeded generators, the same splitmix64 stream in every target.
function tsGens(p: Program, ex: string): string {
  let o = `\nconst M64 = (1n << 64n) - 1n;\n${ex}class Rng { s: bigint; constructor(seed: bigint) { this.s = seed; } next(): bigint { this.s = (this.s + ${MIX.inc}n) & M64; let z = this.s; z = ((z ^ (z >> 30n)) * ${MIX.m1}n) & M64; z = ((z ^ (z >> 27n)) * ${MIX.m2}n) & M64; return z ^ (z >> 31n); } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += `${ex}function gen_Nat(r: Rng, _m: number): number { return Number(r.next() % 3n); }\n`;
    else if (t.k === 'u32')
      o += `${ex}function gen_U32(r: Rng, _m: number): number { return Number(r.next() & 0xffffffffn); }\n`;
    else if (t.k === 'bool')
      o += `${ex}function gen_Bool(r: Rng, _m: number): boolean { return r.next() % 2n === 0n; }\n`;
    else if (t.k === 'list')
      o += `${ex}function gen_${n}(r: Rng, m: number): ${tsTy(t)} { const k = Number(r.next() % BigInt(m + 1)); const xs: ${tsTy(t.el)}[] = []; for (let j = 0; j < k; j++) xs.push(gen_${tyName(t.el)}(r, 3)); let l: ${tsTy(t)} = NIL; for (let j = xs.length - 1; j >= 0; j--) { const h = xs[j]; if (h === undefined) throw new Error("index"); l = { $: "Con", head: h, tail: l }; } return l; }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = RECURSIVE_ADTS.has(n);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `const f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}return { $: "${c.name}"${c.fields.map((f, j) => `, ${f.name}: f${j}`).join('')} };`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `${ex}function gen_${n}(r: Rng, m: number): ${n} {\n  const d = m > 3 ? 3 : m;\n  if (d === 0) {\n    const c = r.next() % ${base.length}n;\n${base.map((c, i) => `    if (c === ${i}n) { ${arm(c, '0')} }\n`).join('')}    throw new Error("gen");\n  }\n  const c = r.next() % ${cs.length}n;\n${cs.map((c, i) => `  if (c === ${i}n) { ${arm(c, 'd - 1')} }\n`).join('')}  throw new Error("gen");\n}\n`;
      } else {
        o += `${ex}function gen_${n}(r: Rng, _m: number): ${n} {\n  const c = r.next() % ${cs.length}n;\n${cs.map((c, i) => `  if (c === ${i}n) { ${arm(c, '3')} }\n`).join('')}  throw new Error("gen");\n}\n`;
      }
    }
  }
  return o;
}

// Module mode: each law's enumerated corpus, its seed and its draw size, beside the generators, for a
// binding driver that runs the model and the code on the same inputs.
function emitTsCorpus(p: Program): string {
  let o = '';
  if (p.laws.length > 0) {
    o +=
      '\nexport interface LawStats { readonly total: number; readonly tested: number; readonly vacuous: number; readonly failed: number; readonly isVacuous: boolean; readonly passed: boolean; }\n';
  }
  p.laws.forEach((l, li) => {
    const tuple = `[${l.params.map((x) => tsTy(x.ty)).join(', ')}]`;
    const rows = p.cases.get(l.name) ?? [];
    const corpusBlock =
      rows.length === 0
        ? '{ return []; }'
        : `{\n  return [\n${rows.map((row) => `    [${row.map((v) => tsExpr(valExpr(v))).join(', ')}],\n`).join('')}  ];\n}`;
    o += `\n/** ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases. */\nexport function corpus_${id(l.name)}(): ${tuple}[] ${corpusBlock}\n`;
    o += `/** ${l.name}'s seed and draw size: the same stream every target draws. */\nexport const SEED_${id(l.name).toUpperCase()} = ${seedOf(li)}n;\nexport const PROPS_${id(l.name).toUpperCase()} = ${p.props};\nexport const PROP_LEN_${id(l.name).toUpperCase()} = ${p.propLen};\n`;
    const pat = `[${l.params.map((x) => x.name).join(', ')}]`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      o += `export function check_${id(l.name)}_definedness(): LawStats {\n  const runs = corpus_${id(l.name)}().length + PROPS_${id(l.name).toUpperCase()};\n  if (runs === 0) return { total: 0, tested: 0, vacuous: 0, failed: 0, isVacuous: false, passed: true };\n  const [ok, v] = law_${id(l.name)}();\n  const total = runs;\n  const failed = !ok ? runs : 0;\n  const vacuous = ok && v === "vacuous" ? runs : 0;\n  const tested = !ok || v !== "vacuous" ? runs : 0;\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    } else {
      o += `export function check_${id(l.name)}_definedness(): LawStats {\n  let total = 0; let tested = 0; let vacuous = 0; let failed = 0;\n  for (const ${pat} of corpus_${id(l.name)}()) {\n    const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const r = new Rng(SEED_${id(l.name).toUpperCase()});\n  for (let i = 0; i < PROPS_${id(l.name).toUpperCase()}; i++) {\n    ${l.params.map((x) => `const ${x.name} = gen_${tyName(x.ty)}(r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    }
  });
  return o;
}

function emitTsMachines(p: Program): string {
  let o = '';
  for (const m of p.machines) {
    o += `\n/** Machine ${m.name}: ${m.inputs.length} enumerated inputs. */\nexport function inputs_${m.name}(): ${tsTy(m.inputTy)}[] {\n  return [\n${m.inputs.map((v) => `    ${tsExpr(valExpr(v))},\n`).join('')}  ];\n}\n`;
    o += `\nexport const machine_${m.name} = {\n  name: ${JSON.stringify(m.name)},\n  init: ${id(m.init.name)},\n  step: ${id(m.step.name)},\n  inputs: inputs_${m.name},\n  showState: show_${tyName(m.stateTy)},\n  showInput: show_${tyName(m.inputTy)},${m.handled !== null ? `\n  isHandledSelfLoop: ${id(m.handled.name)},` : ''}\n} as const;\n`;
  }
  return o;
}

// Pure Scoped TypeScript (STS) 48-bit exact Nat helpers with zero BigInt usage.
// Compiles cleanly under scriptc --tier static-only with zero dynamic fallbacks.
type StsNatRepr = 'u32' | 'u64' | 'f64';

interface StsCondInlineRule {
  readonly params: readonly Param[];
  readonly scrutIdx: number;
  readonly trueExpr: Expr;
  readonly falseExpr: Expr;
}

interface StsExprInlineRule {
  readonly params: readonly Param[];
  readonly bodyExpr: Expr;
}

interface StsUsedHelpers {
  readonly natOps: Set<NatBinOp | NatUnOp>;
  readonly u32Ops: Set<U32Op>;
  div: boolean;
  divNz: boolean;
  mod: boolean;
  modNz: boolean;
  readonly appendEls: Map<string, Ty>;
  usesMaxSafeNat: boolean;
}

interface StsEmitCtx {
  readonly isSts: boolean;
  readonly natRepr: StsNatRepr;
  readonly nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly u32VarMap: ReadonlyMap<string, string>;
  readonly knownU32Vars: ReadonlySet<string>;
  readonly varMaxBounds: ReadonlyMap<string, number>;
  readonly letEnv: ReadonlyMap<string, Expr>;
  readonly used: StsUsedHelpers;
}

function stsTy(t: Ty, ctx: Pick<StsEmitCtx, 'natRepr' | 'isSts'>): string {
  const u32Name = ctx.isSts ? 'UInt32' : 'number';
  switch (t.k) {
    case 'nat':
      return ctx.natRepr === 'u32' ? u32Name : ctx.natRepr === 'u64' ? 'bigint' : 'number';
    case 'u32':
      return u32Name;
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${stsTy(t.el, ctx)}>`;
    case 'adt':
      return tyName(t);
  }
}

function stsAmbientTypes(scriptcTypesImport: string, aspectsImport?: string): string {
  const aspectDecls =
    aspectsImport !== undefined
      ? `import type { AspectMarker, BoundedInt as _AspectsBoundedInt, CheckFree, NonEscaping as _AspectsNonEscaping, NonZero as _AspectsNonZero } from ${JSON.stringify(aspectsImport)};\n` +
        'export type { CheckFree };\n' +
        'export type BoundedInt<Min extends number, Max extends number> = AspectMarker<_AspectsBoundedInt<Min, Max>>;\n' +
        'export type NonZero = AspectMarker<_AspectsNonZero>;\n' +
        'export type NonEscaping = AspectMarker<_AspectsNonEscaping>;\n'
      : 'declare const ASPECT_BRAND: unique symbol;\n' +
        'export type CheckFree<T> = T;\n' +
        'export type BoundedInt<Min extends number, Max extends number> = { readonly [ASPECT_BRAND]: { readonly BoundedInt: readonly [Min, Max] } };\n' +
        'export type NonZero = { readonly [ASPECT_BRAND]: { readonly NonZero: true } };\n' +
        'export type NonEscaping = { readonly [ASPECT_BRAND]: { readonly NonEscaping: true } };\n';
  return (
    `import type { Int32, NoThrow } from ${JSON.stringify(scriptcTypesImport)};\n` +
    'export type { Int32, NoThrow };\n' +
    aspectDecls +
    'export type UInt32 = number & { readonly __uint32?: true };\n'
  );
}

function stsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, natRepr: StsNatRepr, isSts: boolean): string {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const ret = (t: string): string => (isSts ? `NoThrow<CheckFree<${t}>>` : t);
  let o = '';
  if (natRepr === 'u32') {
    const rU = ret(u32T);
    if (ops.has('add') || ops.has('double'))
      o += `${cf}function ${rtId('nat_add')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
    if (ops.has('double'))
      o += `${cf}function ${rtId('nat_double')}(a: ${u32T}): ${rU} { return ((a >>> 0) << 1) >>> 0; }\n`;
    if (ops.has('tri'))
      o += `${cf}function ${rtId('nat_tri')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; return (((x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1)) >>> 0); }\n`;
    if (ops.has('sum_sq'))
      o += `${cf}function ${rtId('nat_sum_sq')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, ((x << 1) - 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('tetra'))
      o += `${cf}function ${rtId('nat_tetra')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const t = (x & 1) === 0 ? Math.imul(x >>> 1, (x - 1) | 0) : Math.imul(x | 0, (x - 1) >>> 1); return Math.imul(Math.imul(t, (x + 1) | 0), -1431655765) >>> 0; }\n`;
    if (ops.has('prefix_xor'))
      o += `${cf}function ${rtId('nat_prefix_xor')}(a: ${u32T}): ${rU} { const x: ${u32T} = a >>> 0; const r = x & 3; return (r === 0 ? 0 : r === 1 ? (x - 1) >>> 0 : r === 2 ? 1 : x) >>> 0; }\n`;
    if (ops.has('sub'))
      o += `${cf}function ${rtId('nat_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x > y ? ((x - y) >>> 0) : 0; }\n`;
    if (ops.has('mul'))
      o += `${cf}function ${rtId('nat_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
    if (ops.has('div'))
      o += `${cf}function ${rtId('nat_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
    if (ops.has('mod'))
      o += `${cf}function ${rtId('nat_mod')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
    if (ops.has('min'))
      o += `${cf}function ${rtId('nat_min')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
    if (ops.has('max'))
      o += `${cf}function ${rtId('nat_max')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
    if (ops.has('bit_and'))
      o += `${cf}function ${rtId('nat_bit_and')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
    if (ops.has('bit_or'))
      o += `${cf}function ${rtId('nat_bit_or')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
    if (ops.has('bit_xor'))
      o += `${cf}function ${rtId('nat_bit_xor')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
    if (ops.has('shl'))
      o += `${cf}function ${rtId('nat_shl')}(a: ${u32T}, b: ${u32T}): ${rU} { const n = b >>> 0; return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
    if (ops.has('shr'))
      o += `${cf}function ${rtId('nat_shr')}(a: ${u32T}, b: ${u32T}): ${rU} { const n = b >>> 0; return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
    if (ops.has('pow'))
      o += `${cf}function ${rtId('nat_pow')}(a: ${u32T}, b: ${u32T}): ${rU} { let base: ${u32T} = a >>> 0; let exp: ${u32T} = b >>> 0; if (exp === 0 || base === 1) return 1; if (base === 0 || ((base & 1) === 0 && exp >= 32)) return 0; let res: ${u32T} = 1; while (exp > 0) { if ((exp & 1) !== 0) res = Math.imul(res | 0, base | 0) >>> 0; exp = exp >>> 1; if (exp > 0) base = Math.imul(base | 0, base | 0) >>> 0; } return res; }\n`;
    if (ops.has('geom'))
      o += `${cf}function ${rtId('nat_geom')}(a: ${u32T}, b: ${u32T}): ${rU} { const k: ${u32T} = a >>> 0; let exp: ${u32T} = b >>> 0; if (exp === 0) return 0; if (k === 0) return 1; if (k === 1) return exp; if (k === 2) return exp >= 32 ? 4294967295 : (((1 << exp) - 1) >>> 0); let acc: ${u32T} = 0; let bsum: ${u32T} = 1; let bpow: ${u32T} = k; while (exp > 0) { if ((exp & 1) !== 0) acc = ((Math.imul(acc | 0, bpow | 0) >>> 0) + bsum) >>> 0; exp = exp >>> 1; if (exp > 0) { bsum = Math.imul(bsum | 0, (1 + bpow) | 0) >>> 0; bpow = Math.imul(bpow | 0, bpow | 0) >>> 0; } } return acc; }\n`;
    if (ops.has('popcount'))
      o += `${cf}function ${rtId('nat_popcount')}(a: ${u32T}): ${rU} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
    if (ops.has('ctz_z0'))
      o += `${cf}function ${rtId('nat_ctz_z0')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('ctz_z64'))
      o += `${cf}function ${rtId('nat_ctz_z64')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 64 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
    if (ops.has('bit_len'))
      o += `${cf}function ${rtId('nat_bit_len')}(a: ${u32T}): ${rU} { return (32 - Math.clz32(a >>> 0)) >>> 0; }\n`;
    if (ops.has('log2'))
      o += `${cf}function ${rtId('nat_log2')}(a: ${u32T}): ${rU} { const x = a >>> 0; return x === 0 ? 0 : ((31 - Math.clz32(x)) >>> 0); }\n`;
    return o;
  }
  const rN = ret('number');
  if (ops.has('add') || ops.has('double'))
    o += `function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${cf}function ${rtId('nat_prefix_xor')}(a: number): ${rN} { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('nat_sub')}(a: number, b: number): ${rN} { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 281474976710656)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${cf}function ${rtId('nat_div')}(a: number, b: number): ${rN} { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${cf}function ${rtId('nat_mod')}(a: number, b: number): ${rN} { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${cf}function ${rtId('nat_min')}(a: number, b: number): ${rN} { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${cf}function ${rtId('nat_max')}(a: number, b: number): ${rN} { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${cf}function ${rtId('nat_bit_and')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi & bHi) >>> 0) * 16777216) + ((aLo & bLo) >>> 0); }\n`;
  if (ops.has('bit_or'))
    o += `${cf}function ${rtId('nat_bit_or')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi | bHi) >>> 0) * 16777216) + ((aLo | bLo) >>> 0); }\n`;
  if (ops.has('bit_xor'))
    o += `${cf}function ${rtId('nat_bit_xor')}(a: number, b: number): ${rN} { const aLo = a % 16777216; const bLo = b % 16777216; const aHi = Math.floor(a / 16777216); const bHi = Math.floor(b / 16777216); return (((aHi ^ bHi) >>> 0) * 16777216) + ((aLo ^ bLo) >>> 0); }\n`;
  if (ops.has('shl'))
    o += `function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = a * (2 ** b); if (!(r < 281474976710656)) throw new Error("Nat past 2^48"); return r; }\n`;
  if (ops.has('shr'))
    o += `${cf}function ${rtId('nat_shr')}(a: number, b: number): ${rN} { return b >= 48 ? 0 : Math.floor(a / (2 ** b)); }\n`;
  if (ops.has('pow'))
    o += `function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 281474976710656)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 281474976710656)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 281474976710656)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${cf}function ${rtId('nat_pop24')}(v: number): ${rN} { let x = v >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n${cf}function ${rtId('nat_popcount')}(a: number): ${rN} { return ${rtId('nat_pop24')}(a % 16777216) + ${rtId('nat_pop24')}(Math.floor(a / 16777216)); }\n`;
  if (ops.has('ctz_z0'))
    o += `${cf}function ${rtId('nat_ctz_z0')}(a: number): ${rN} { if (a === 0) return 0; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0)); }\n`;
  if (ops.has('ctz_z64'))
    o += `${cf}function ${rtId('nat_ctz_z64')}(a: number): ${rN} { if (a === 0) return 64; const lo = (a % 16777216) >>> 0; if (lo !== 0) return 31 - Math.clz32((lo & (-lo | 0)) >>> 0); const hi = Math.floor(a / 16777216) >>> 0; return 24 + (31 - Math.clz32((hi & (-hi | 0)) >>> 0)); }\n`;
  if (ops.has('bit_len'))
    o += `${cf}function ${rtId('nat_bit_len')}(a: number): ${rN} { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${cf}function ${rtId('nat_log2')}(a: number): ${rN} { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

function stsU32Helpers(
  ops: ReadonlySet<U32Op>,
  natRepr: StsNatRepr,
  usedDivMod: { readonly div: boolean; readonly divNz: boolean; readonly mod: boolean; readonly modNz: boolean },
  isSts: boolean,
): string {
  const cf = isSts ? '/** @checkfree */\n' : '';
  const u32T = isSts ? 'UInt32' : 'number';
  const nzU32T = isSts ? 'UInt32 & NonZero' : 'number';
  const natTy = natRepr === 'u32' ? u32T : 'number';
  const ret = (t: string): string => (isSts ? `NoThrow<CheckFree<${t}>>` : t);
  const rU = ret(u32T);
  const rN = ret(natTy);
  let o = '';
  if (ops.has('add'))
    o += `${cf}function ${rtId('u32_add')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${cf}function ${rtId('u32_sub')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${cf}function ${rtId('u32_mul')}(a: ${u32T}, b: ${u32T}): ${rU} { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (usedDivMod.div)
    o += `${cf}function ${rtId('u32_div')}(a: ${u32T}, b: ${u32T}): ${rU} { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (usedDivMod.divNz)
    o += `${cf}function ${rtId('u32_div_nz')}(a: ${u32T}, b: ${nzU32T}): ${rU} { return Math.floor((a >>> 0) / (b >>> 0)) >>> 0; }\n`;
  if (usedDivMod.mod)
    o += `${cf}function ${rtId('u32_mod')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (usedDivMod.modNz)
    o += `${cf}function ${rtId('u32_mod_nz')}(a: ${u32T}, b: ${nzU32T}): ${rU} { return ((a >>> 0) % (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${cf}function ${rtId('u32_bit_and')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${cf}function ${rtId('u32_bit_or')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${cf}function ${rtId('u32_bit_xor')}(a: ${u32T}, b: ${u32T}): ${rU} { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${cf}function ${rtId('u32_min')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${cf}function ${rtId('u32_max')}(a: ${u32T}, b: ${u32T}): ${rU} { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${cf}function ${rtId('u32_inc')}(a: ${u32T}): ${rU} { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${cf}function ${rtId('u32_not')}(a: ${u32T}): ${rU} { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${cf}function ${rtId('u32_shl1')}(a: ${u32T}): ${rU} { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${cf}function ${rtId('u32_shr1')}(a: ${u32T}): ${rU} { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${cf}function ${rtId('u32_shl')}(a: ${u32T}, n: ${natTy}): ${rU} { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${cf}function ${rtId('u32_shr')}(a: ${u32T}, n: ${natTy}): ${rU} { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${cf}function ${rtId('u32_to_nat')}(a: ${u32T}): ${rN} { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${cf}function ${rtId('u32_from_nat')}(n: ${natTy}): ${rU} { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += `${cf}function ${rtId('u32_popcount')}(a: ${u32T}): ${rN} { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${cf}function ${rtId('u32_ctz')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${cf}function ${rtId('u32_log2')}(a: ${u32T}): ${rN} { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}

function u32ModMaskExpr(e: Expr): string {
  if (e.k !== 'u32') return '';
  const divisor = e.v >>> 0;
  if (divisor === 0) return '';
  const shift = 31 - Math.clz32(divisor);
  return (1 << shift) >>> 0 === divisor ? String(divisor - 1) : '';
}

function powerOfTwoShiftU32(v0: number): number | null {
  const v = v0 >>> 0;
  if (v === 0) return null;
  const shift = 31 - Math.clz32(v);
  return (1 << shift) >>> 0 === v ? shift : null;
}

function countRawVarUsesExpr(root: Expr, target: string): number {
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

function expandStsInlineCall(
  e: Expr,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): { readonly cond: Expr; readonly trueExpr: Expr; readonly falseExpr: Expr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, Expr>();
  for (let i = 0; i < rule.params.length; i++) {
    const param = rule.params[i];
    const arg = e.args[i];
    if (param !== undefined && arg !== undefined) subst.set(param.name, arg);
  }
  return {
    cond,
    trueExpr: substExpr(rule.trueExpr, subst),
    falseExpr: substExpr(rule.falseExpr, subst),
  };
}

function isStsCheapAtom(e: Expr): boolean {
  return (
    e.k === 'var' ||
    e.k === 'nat' ||
    e.k === 'u32' ||
    e.k === 'bool' ||
    (e.k === 'u32tonat' && e.op === 'to_nat' && e.a.k === 'var') ||
    (e.k === 'u32fromnat' && e.a.k === 'var') ||
    (e.k === 'booltonat' && e.a.k === 'var')
  );
}

function stsNatMaxBound(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): number {
  switch (e.k) {
    case 'nat':
      return e.v;
    case 'u32':
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32fromnat':
      return 0xffffffff;
    case 'booltonat':
      return 1;
    case 'var': {
      const known = varBounds.get(e.n);
      if (known !== undefined) return known;
      return e.ty.k === 'u32' ? 0xffffffff : MAX_SAFE_NAT;
    }
    case 'u32tonat':
      if (e.op === 'to_nat') return 0xffffffff;
      if (e.op === 'log2') return 31;
      return 32;
    case 'natun':
      if (e.op === 'double') return 2 * stsNatMaxBound(e.a, varBounds, condRules);
      if (e.op === 'tri') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : (ba * (ba - 1)) / 2;
      }
      if (e.op === 'sum_sq') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (2 * ba - 1)) / 6;
      }
      if (e.op === 'tetra') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (ba + 1)) / 6;
      }
      if (e.op === 'prefix_xor') {
        return stsNatMaxBound(e.a, varBounds, condRules);
      }
      if (e.op === 'popcount') return 48;
      if (e.op === 'ctz_z0') return 47;
      if (e.op === 'bit_len') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 0 ? 0 : Math.min(48, Math.floor(Math.log2(ba)) + 1);
      }
      if (e.op === 'log2') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules);
        return ba <= 1 ? 0 : Math.min(47, Math.floor(Math.log2(ba)));
      }
      return 64;
    case 'natbin': {
      const ba = stsNatMaxBound(e.a, varBounds, condRules);
      const bb = stsNatMaxBound(e.b, varBounds, condRules);
      switch (e.op) {
        case 'add':
          return ba + bb;
        case 'sub':
          return ba;
        case 'mul':
          if (ba === 0 || bb === 0) return 0;
          return ba * bb;
        case 'min':
        case 'bit_and':
          return Math.min(ba, bb);
        case 'max':
          return Math.max(ba, bb);
        case 'div':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.floor(ba / e.b.v) : ba;
        case 'mod':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.min(ba, e.b.v - 1) : ba;
        case 'shr':
          return e.b.k === 'nat' ? (e.b.v >= 48 ? 0 : Math.floor(ba / 2 ** e.b.v)) : ba;
        case 'shl':
          if (ba === 0) return 0;
          return e.b.k === 'nat' && e.b.v < 48 ? ba * 2 ** e.b.v : Number.POSITIVE_INFINITY;
        case 'pow':
          if (bb === 0 || ba === 1) return 1;
          if (ba === 0) return 0;
          return bb <= 47 ? ba ** bb : Number.POSITIVE_INFINITY;
        case 'geom':
          if (bb === 0) return 0;
          if (ba === 0) return 1;
          if (ba === 1) return bb;
          return bb <= 48 ? (ba ** bb - 1) / (ba - 1) : Number.POSITIVE_INFINITY;
        case 'bit_or':
        case 'bit_xor':
          return ba <= 0xffffffff && bb <= 0xffffffff ? 0xffffffff : MAX_SAFE_NAT;
      }
    }
    case 'call': {
      const exp = expandStsInlineCall(e, condRules);
      if (exp !== null) {
        return Math.max(
          stsNatMaxBound(exp.trueExpr, varBounds, condRules),
          stsNatMaxBound(exp.falseExpr, varBounds, condRules),
        );
      }
      return MAX_SAFE_NAT;
    }
    default:
      return MAX_SAFE_NAT;
  }
}

function stsNatSubtreeMayOverflow(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  const exp = expandStsInlineCall(e, condRules);
  if (exp !== null) {
    return (
      stsNatSubtreeMayOverflow(exp.cond, varBounds, condRules) ||
      stsNatSubtreeMayOverflow(exp.trueExpr, varBounds, condRules) ||
      stsNatSubtreeMayOverflow(exp.falseExpr, varBounds, condRules)
    );
  }
  if (e.k === 'natbin' && (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom')) {
    if (stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT) return true;
  }
  if (e.k === 'natun' && (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra')) {
    if (stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT) return true;
  }
  return children(e).some((c) => stsNatSubtreeMayOverflow(c, varBounds, condRules));
}

function canSingleCheckMonotoneF64(
  root: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  if (stsNatMaxBound(root, varBounds, condRules) > Number.MAX_SAFE_INTEGER) return false;
  const check = (e: Expr): boolean => {
    if (!stsNatSubtreeMayOverflow(e, varBounds, condRules)) return true;
    if (e.k === 'natbin' && e.op === 'add') return check(e.a) && check(e.b);
    if (e.k === 'natun' && e.op === 'double') return check(e.a);
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 1) return check(e.b);
      if (e.b.k === 'nat' && e.b.v >= 1) return check(e.a);
    }
    return false;
  };
  return check(root);
}

function canEvalModU32(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): boolean {
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'booltonat':
    case 'var':
      return true;
    case 'u32tonat':
      return e.op === 'to_nat';
    case 'natun':
      return e.op === 'double' && canEvalModU32(e.a, varBounds, condRules);
    case 'natbin':
      if (e.op === 'add' || e.op === 'mul') {
        return canEvalModU32(e.a, varBounds, condRules) && canEvalModU32(e.b, varBounds, condRules);
      }
      if (
        e.op === 'min' ||
        e.op === 'max' ||
        e.op === 'sub' ||
        e.op === 'bit_and' ||
        e.op === 'bit_or' ||
        e.op === 'bit_xor'
      ) {
        return (
          stsNatMaxBound(e.a, varBounds, condRules) <= 0xffffffff &&
          stsNatMaxBound(e.b, varBounds, condRules) <= 0xffffffff &&
          canEvalModU32(e.a, varBounds, condRules) &&
          canEvalModU32(e.b, varBounds, condRules)
        );
      }
      if (e.op === 'shr' && e.b.k === 'nat' && e.b.v < 32) {
        return stsNatMaxBound(e.a, varBounds, condRules) <= 0xffffffff && canEvalModU32(e.a, varBounds, condRules);
      }
      return false;
    default:
      return false;
  }
}

function isGuaranteedStsU32Expr(root: Expr, ctx: StsEmitCtx): boolean {
  const stack: Expr[] = [root];
  for (;;) {
    const cur = stack.pop();
    if (cur === undefined) break;
    switch (cur.k) {
      case 'u32':
      case 'u32bin':
      case 'u32un':
      case 'u32shift':
      case 'u32fromnat':
        break;
      case 'u32tonat':
        if (cur.op !== 'to_nat') return false;
        break;
      case 'nat':
        if (ctx.natRepr !== 'u32' && (cur.v < 0 || cur.v > 0xffffffff)) return false;
        break;
      case 'natbin':
      case 'natun':
        if (ctx.natRepr !== 'u32') return false;
        break;
      case 'var':
        if (!ctx.u32VarMap.has(cur.n) && !ctx.knownU32Vars.has(cur.n)) return false;
        break;
      case 'call': {
        const exp = expandStsInlineCall(cur, ctx.condRules);
        if (exp === null) return false;
        stack.push(exp.trueExpr, exp.falseExpr);
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

function stsU32Operand(e: Expr, ctx: StsEmitCtx): string {
  return isGuaranteedStsU32Expr(e, ctx) ? stsExpr(e, ctx) : `((${stsExpr(e, ctx)}) >>> 0)`;
}

function stsU32MulCode(lhsCode: string, lhsExpr: Expr, rhsCode: string, rhsExpr: Expr): string {
  const cL = lhsExpr.k === 'nat' || lhsExpr.k === 'u32' ? lhsExpr.v >>> 0 : null;
  const cR = rhsExpr.k === 'nat' || rhsExpr.k === 'u32' ? rhsExpr.v >>> 0 : null;
  if (cL === 0 || cR === 0) return '0';
  if (cL !== null) {
    const sh = powerOfTwoShiftU32(cL);
    if (sh !== null) return sh === 0 ? rhsCode : `((${rhsCode} << ${sh}) >>> 0)`;
  }
  if (cR !== null) {
    const sh = powerOfTwoShiftU32(cR);
    if (sh !== null) return sh === 0 ? lhsCode : `((${lhsCode} << ${sh}) >>> 0)`;
  }
  return `(Math.imul(${lhsCode}, ${rhsCode}) >>> 0)`;
}

function stsModU32Expr(e: Expr, ctx: StsEmitCtx): string {
  switch (e.k) {
    case 'nat':
    case 'u32':
      return String(e.v >>> 0);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'var':
      return ctx.u32VarMap.get(e.n) ?? (ctx.knownU32Vars.has(e.n) ? e.n : `(${e.n} >>> 0)`);
    case 'u32tonat':
      return stsU32Operand(e.a, ctx);
    case 'natun':
      return `((${stsModU32Expr(e.a, ctx)} << 1) >>> 0)`;
    case 'natbin': {
      const aCode = stsModU32Expr(e.a, ctx);
      if (e.op === 'shr' && e.b.k === 'nat') {
        return e.b.v === 0 ? `(${aCode} >>> 0)` : `(${aCode} >>> ${e.b.v})`;
      }
      const bCode = stsModU32Expr(e.b, ctx);
      switch (e.op) {
        case 'add':
          return `((${aCode} + ${bCode}) >>> 0)`;
        case 'mul':
          return stsU32MulCode(aCode, e.a, bCode, e.b);
        case 'min':
          return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
        case 'max':
          return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
        case 'sub':
          return `(${aCode} > ${bCode} ? ((${aCode} - ${bCode}) >>> 0) : 0)`;
        case 'bit_and':
          return `((${aCode} & ${bCode}) >>> 0)`;
        case 'bit_or':
          return `((${aCode} | ${bCode}) >>> 0)`;
        case 'bit_xor':
          return `((${aCode} ^ ${bCode}) >>> 0)`;
        default:
          return `((${stsExpr(e, ctx)}) >>> 0)`;
      }
    }
    default:
      return stsU32Operand(e, ctx);
  }
}

function stsUncheckedF64MonotoneExpr(e: Expr, ctx: StsEmitCtx): string {
  if (e.k === 'natbin' && e.op === 'add') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} + ${stsUncheckedF64MonotoneExpr(e.b, ctx)})`;
  }
  if (e.k === 'natun' && e.op === 'double') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} * 2)`;
  }
  if (e.k === 'natbin' && e.op === 'mul') {
    if (e.a.k === 'nat' && e.a.v >= 1) return `(${e.a.v} * ${stsUncheckedF64MonotoneExpr(e.b, ctx)})`;
    if (e.b.k === 'nat' && e.b.v >= 1) return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} * ${e.b.v})`;
  }
  return stsExpr(e, ctx);
}

function extractVarEqConst(
  cond: Expr,
  natRepr: StsNatRepr,
): {
  readonly varExpr: { readonly k: 'var'; readonly n: string; readonly ty: Ty };
  readonly cmpTy: 'u32' | 'nat';
  readonly val: number;
} | null {
  if (cond.k !== 'cmp' || cond.op !== '==') return null;
  const parseLit = (x: Expr): number | null => {
    if (x.k === 'u32') return x.v >>> 0;
    if (x.k === 'nat') return natRepr === 'u32' ? x.v >>> 0 : x.v;
    return null;
  };
  if (cond.a.k === 'var' && (cond.a.ty.k === 'u32' || cond.a.ty.k === 'nat')) {
    const v = parseLit(cond.b);
    if (v !== null) return { varExpr: cond.a, cmpTy: cond.ty, val: v };
  }
  if (cond.b.k === 'var' && (cond.b.ty.k === 'u32' || cond.b.ty.k === 'nat')) {
    const v = parseLit(cond.a);
    if (v !== null) return { varExpr: cond.b, cmpTy: cond.ty, val: v };
  }
  return null;
}

function sameConstExpr(a: Expr, b: Expr, u32Mode: boolean): boolean {
  if (a.k === 'bool' && b.k === 'bool') return a.v === b.v;
  if ((a.k === 'nat' || a.k === 'u32') && (b.k === 'nat' || b.k === 'u32')) {
    return u32Mode ? a.v >>> 0 === b.v >>> 0 : a.v === b.v;
  }
  return false;
}

function tryCollapseStsContiguousEqChain(root: Expr, ctx: StsEmitCtx): string | null {
  const firstExp = expandStsInlineCall(root, ctx.condRules);
  if (firstExp === null) return null;
  const firstEq = extractVarEqConst(firstExp.cond, ctx.natRepr);
  if (firstEq === null) return null;

  const arms: { readonly val: number; readonly trueExpr: Expr }[] = [{ val: firstEq.val, trueExpr: firstExp.trueExpr }];
  let elseExpr: Expr = firstExp.falseExpr;
  for (;;) {
    const resolvedElse = elseExpr.k === 'var' ? (ctx.letEnv.get(elseExpr.n) ?? elseExpr) : elseExpr;
    const nxtExp = expandStsInlineCall(resolvedElse, ctx.condRules);
    if (nxtExp === null) break;
    const nxtEq = extractVarEqConst(nxtExp.cond, ctx.natRepr);
    if (
      nxtEq === null ||
      nxtEq.varExpr.n !== firstEq.varExpr.n ||
      nxtEq.cmpTy !== firstEq.cmpTy ||
      nxtEq.val !== firstEq.val + arms.length
    ) {
      break;
    }
    arms.push({ val: nxtEq.val, trueExpr: nxtExp.trueExpr });
    elseExpr = nxtExp.falseExpr;
  }

  if (arms.length < 3) return null;
  const k0 = firstEq.val;
  const span = arms.length - 1;
  const u32Mode = firstEq.cmpTy === 'u32' || ctx.natRepr === 'u32';
  if (k0 < 0) return null;
  if (u32Mode ? k0 + span >= 0xffffffff : k0 + span > MAX_SAFE_NAT) return null;

  const t0 = arms[0]?.trueExpr;
  if (t0 === undefined) return null;
  const isConst =
    ((t0.k === 'nat' || t0.k === 'u32' || t0.k === 'bool') &&
      arms.every((a) => sameConstExpr(a.trueExpr, t0, u32Mode))) ||
    (t0.k === 'var' &&
      t0.n !== firstEq.varExpr.n &&
      arms.every((a) => a.trueExpr.k === 'var' && a.trueExpr.n === t0.n));
  const isIdentity = arms.every((a) => {
    if (a.trueExpr.k === 'var' && a.trueExpr.n === firstEq.varExpr.n) return true;
    if (a.trueExpr.k === 'nat' || a.trueExpr.k === 'u32') {
      return u32Mode ? a.trueExpr.v >>> 0 === a.val >>> 0 : a.trueExpr.v === a.val;
    }
    return false;
  });
  if (!isConst && !isIdentity) return null;

  let rangeCond: string;
  if (u32Mode) {
    const xOp = stsU32Operand(firstEq.varExpr, ctx);
    rangeCond = k0 === 0 ? `(${xOp} <= ${span})` : `(((${xOp} - ${k0}) >>> 0) <= ${span})`;
  } else {
    const xOp = stsExpr(firstEq.varExpr, ctx);
    rangeCond = k0 === 0 ? `(${xOp} <= ${span})` : `((${xOp} >= ${k0}) && (${xOp} <= ${k0 + span}))`;
  }

  if (isConst && t0.k === 'bool' && elseExpr.k === 'bool') {
    if (t0.v && !elseExpr.v) return rangeCond;
    if (!t0.v && elseExpr.v) return `(!${rangeCond})`;
    return String(t0.v);
  }
  const thenCode = isConst
    ? stsExpr(t0, ctx)
    : u32Mode
      ? stsU32Operand(firstEq.varExpr, ctx)
      : stsExpr(firstEq.varExpr, ctx);
  const elseCode = stsExpr(elseExpr, ctx);
  return `(${rangeCond} ? ${thenCode} : ${elseCode})`;
}

function stsExpr(e: Expr, ctx: StsEmitCtx): string {
  switch (e.k) {
    case 'var':
      return ctx.u32VarMap.get(e.n) ?? e.n;
    case 'nat':
      return ctx.natRepr === 'u32' ? String(e.v >>> 0) : String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'natbin': {
      if (ctx.natRepr === 'u32') {
        const aCode = e.a.k === 'booltonat' ? stsExpr(e.a, ctx) : stsU32Operand(e.a, ctx);
        const bCode = e.b.k === 'booltonat' ? stsExpr(e.b, ctx) : stsU32Operand(e.b, ctx);
        switch (e.op) {
          case 'add':
            return `((${aCode} + ${bCode}) >>> 0)`;
          case 'sub': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} > ${ub} ? ((${ua} - ${ub}) >>> 0) : 0)`;
          }
          case 'min': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} < ${ub} ? ${ua} : ${ub})`;
          }
          case 'max': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} > ${ub} ? ${ua} : ${ub})`;
          }
          case 'mul':
            return stsU32MulCode(stsU32Operand(e.a, ctx), e.a, stsU32Operand(e.b, ctx), e.b);
          case 'bit_and':
            return `((${stsU32Operand(e.a, ctx)} & ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'bit_or':
            return `((${stsU32Operand(e.a, ctx)} | ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'bit_xor':
            return `((${stsU32Operand(e.a, ctx)} ^ ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'shl':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32Operand(e.a, ctx);
              return sh === 0 ? ua : `((${ua} << ${sh}) >>> 0)`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32Operand(e.a, ctx);
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} >= 32 ? 0 : ((${ua} << ${ub}) >>> 0))`;
            }
            ctx.used.natOps.add('shl');
            return `${rtId('nat_shl')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'shr':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32Operand(e.a, ctx);
              return sh === 0 ? ua : `(${ua} >>> ${sh})`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32Operand(e.a, ctx);
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} >= 32 ? 0 : (${ua} >>> ${ub}))`;
            }
            ctx.used.natOps.add('shr');
            return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'div':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32Operand(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? ua : `(${ua} >>> ${sh})`;
              return `(Math.floor(${ua} / ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('div');
            return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'mod':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32Operand(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? '0' : `((${ua} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
              return `((${ua} % ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('mod');
            return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'pow':
            ctx.used.natOps.add('pow');
            return `${rtId('nat_pow')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'geom':
            if (e.a.k === 'nat' && e.a.v >>> 0 === 2 && isStsCheapAtom(e.b)) {
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} === 0 ? 0 : (${ub} >= 32 ? 4294967295 : (((1 << ${ub}) - 1) >>> 0)))`;
            }
            ctx.used.natOps.add('geom');
            return `${rtId('nat_geom')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        }
      }
      const maxB = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules);
      switch (e.op) {
        case 'add':
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} + ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('add');
          return `${rtId('nat_add')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mul':
          if (e.a.k === 'nat' && e.a.v === 0 && !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (e.b.k === 'nat' && e.b.v === 0 && !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} * ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('mul');
          return `${rtId('nat_mul')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'sub': {
          const aCode = stsExpr(e.a, ctx);
          if (e.b.k === 'nat' && e.b.v === 1) {
            return `(${aCode} > 0 ? (${aCode} - 1) : 0)`;
          }
          const bCode = stsExpr(e.b, ctx);
          return `(${aCode} > ${bCode} ? (${aCode} - ${bCode}) : 0)`;
        }
        case 'min': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'max': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'shr':
          if (e.b.k === 'nat') {
            if (e.b.v >= 48) return '0';
            if (e.b.v === 0) return stsExpr(e.a, ctx);
            if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff && e.b.v < 32) {
              return `(${stsU32Operand(e.a, ctx)} >>> ${e.b.v})`;
            }
            return `Math.floor(${stsExpr(e.a, ctx)} / ${2 ** e.b.v})`;
          }
          ctx.used.natOps.add('shr');
          return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'div':
          if (e.b.k === 'nat' && e.b.v > 0) {
            return e.b.v === 1 ? stsExpr(e.a, ctx) : `Math.floor(${stsExpr(e.a, ctx)} / ${e.b.v})`;
          }
          ctx.used.natOps.add('div');
          return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mod':
          if (e.b.k === 'nat' && e.b.v > 0) {
            return e.b.v === 1 ? '0' : `(${stsExpr(e.a, ctx)} % ${e.b.v})`;
          }
          ctx.used.natOps.add('mod');
          return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'bit_and':
          if (e.b.k === 'nat' && e.b.v >= 0 && e.b.v <= 0xffffffff) {
            return e.b.v === 0 ? '0' : `((${stsU32Operand(e.a, ctx)} & ${e.b.v >>> 0}) >>> 0)`;
          }
          if (e.a.k === 'nat' && e.a.v >= 0 && e.a.v <= 0xffffffff) {
            return e.a.v === 0 ? '0' : `((${stsU32Operand(e.b, ctx)} & ${e.a.v >>> 0}) >>> 0)`;
          }
          ctx.used.natOps.add('bit_and');
          return `${rtId('nat_bit_and')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        default:
          ctx.used.natOps.add(e.op);
          return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
    }
    case 'natun': {
      if (ctx.natRepr === 'u32' && e.op === 'double') {
        return `((${stsU32Operand(e.a, ctx)} << 1) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'bit_len') {
        return `((32 - Math.clz32(${stsU32Operand(e.a, ctx)})) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'log2' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `(${ua} === 0 ? 0 : ((31 - Math.clz32(${ua})) >>> 0))`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'prefix_xor' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `(((${ua} & 3) === 0 ? 0 : (${ua} & 3) === 1 ? (${ua} - 1) >>> 0 : (${ua} & 3) === 2 ? 1 : ${ua}) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'tri' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `((((${ua} & 1) === 0 ? Math.imul(${ua} >>> 1, (${ua} - 1) | 0) : Math.imul(${ua} | 0, (${ua} - 1) >>> 1)) >>> 0))`;
      }
      if (ctx.natRepr !== 'u32' && e.op === 'double') {
        if (stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules) <= MAX_SAFE_NAT) {
          return `(${stsExpr(e.a, ctx)} * 2)`;
        }
      }
      ctx.used.natOps.add(e.op);
      return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    }
    case 'u32bin': {
      const maskCode = e.op === 'mod' ? u32ModMaskExpr(e.b) : '';
      if (maskCode !== '') {
        return `((${stsU32Operand(e.a, ctx)} & ${maskCode}) >>> 0)`;
      }
      if (e.op === 'div' || e.op === 'mod') {
        const isNz = e.b.k === 'u32' && e.b.v >>> 0 !== 0;
        if (e.op === 'div') {
          if (isNz) ctx.used.divNz = true;
          else ctx.used.div = true;
        } else if (isNz) {
          ctx.used.modNz = true;
        } else {
          ctx.used.mod = true;
        }
        if (isNz) {
          return `${rtId(`u32_${e.op}_nz`)}(${stsExpr(e.a, ctx)}, (${stsExpr(e.b, ctx)} as UInt32 & NonZero))`;
        }
        return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
      const ua = stsU32Operand(e.a, ctx);
      const ub = stsU32Operand(e.b, ctx);
      switch (e.op) {
        case 'add':
          return `((${ua} + ${ub}) >>> 0)`;
        case 'sub':
          return `((${ua} - ${ub}) >>> 0)`;
        case 'mul':
          return stsU32MulCode(ua, e.a, ub, e.b);
        case 'bit_and':
          return `((${ua} & ${ub}) >>> 0)`;
        case 'bit_or':
          return `((${ua} | ${ub}) >>> 0)`;
        case 'bit_xor':
          return `((${ua} ^ ${ub}) >>> 0)`;
        case 'min':
          return `(${ua} < ${ub} ? ${ua} : ${ub})`;
        case 'max':
          return `(${ua} > ${ub} ? ${ua} : ${ub})`;
      }
    }
    case 'u32un': {
      const ua = stsU32Operand(e.a, ctx);
      switch (e.op) {
        case 'inc':
          return `((${ua} + 1) >>> 0)`;
        case 'not':
          return `((~${ua}) >>> 0)`;
        case 'shl1':
          return `((${ua} << 1) >>> 0)`;
        case 'shr1':
          return `(${ua} >>> 1)`;
      }
    }
    case 'u32shift':
      if (e.b.k === 'nat') {
        if (e.b.v >= 32) return '0';
        const ua = stsU32Operand(e.a, ctx);
        if (e.b.v === 0) return ua;
        return e.op === 'shl' ? `((${ua} << ${e.b.v}) >>> 0)` : `(${ua} >>> ${e.b.v})`;
      }
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    case 'u32tonat':
      if (e.op === 'to_nat') return stsU32Operand(e.a, ctx);
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    case 'u32fromnat':
      if (ctx.natRepr === 'u32') return stsU32Operand(e.a, ctx);
      if (
        !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules) &&
        canEvalModU32(e.a, ctx.varMaxBounds, ctx.condRules)
      ) {
        return stsModU32Expr(e.a, ctx);
      }
      return stsU32Operand(e.a, ctx);
    case 'cmp':
      return e.ty === 'u32' || ctx.natRepr === 'u32'
        ? `(${stsU32Operand(e.a, ctx)} ${tsRel(e.op)} ${stsU32Operand(e.b, ctx)})`
        : `(${stsExpr(e.a, ctx)} ${tsRel(e.op)} ${stsExpr(e.b, ctx)})`;
    case 'append': {
      const elName = tyName(e.el);
      ctx.used.appendEls.set(elName, e.el);
      return `${rtId(`list_append_${elName}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    }
    case 'nil':
      return 'NIL';
    case 'cons':
      return `{ $: "Con", head: ${stsExpr(e.h, ctx)}, tail: ${stsExpr(e.t, ctx)} }`;
    case 'ctor': {
      const an = tyName(e.ty);
      const nullaryMap = ctx.nullaryAdts.get(an);
      if (nullaryMap !== undefined) {
        const tag = nullaryMap.get(e.ctor);
        if (tag !== undefined) return `(${tag} as ${an})`;
      }
      const info = ctorInfoFor(e.ctor, e.ty);
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${stsExpr(e.args[i] ?? refuse('missing field'), ctx)}`).join('')} }`;
    }
    case 'call': {
      const rangeCollapsed = tryCollapseStsContiguousEqChain(e, ctx);
      if (rangeCollapsed !== null) return rangeCollapsed;
      const exp = expandStsInlineCall(e, ctx.condRules);
      if (exp !== null) {
        const cCode = stsExpr(exp.cond, ctx);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${stsExpr(exp.trueExpr, ctx)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${stsExpr(exp.falseExpr, ctx)})`;
        }
        return `(${cCode} ? ${stsExpr(exp.trueExpr, ctx)} : ${stsExpr(exp.falseExpr, ctx)})`;
      }
      return `${id(e.f)}(${e.args.map((a) => stsExpr(a, ctx)).join(', ')})`;
    }
  }
}

function stsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
  ctx: StsEmitCtx,
): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = stsTy(lf.elTy, ctx);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(up.elem, ctx)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
        code += `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ${stsU32Operand(up.delta, ctx)}) >>> 0);\n`;
      } else {
        ctx.used.natOps.add('add');
        code += `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${stsExpr(up.delta, ctx)});\n`;
      }
    }
  }
  code += stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx);
  return `${code}${ind}continue tail;\n`;
}

function stsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string, ctx: StsEmitCtx): string {
  let temps = '';
  let assigns = '';
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    temps += `${ind}const __t${i}: ${stsTy(p.ty, ctx)} = ${stsExpr(a, ctx)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  });
  return `${temps}${assigns}`;
}

function stsStmt(s: Stmt, ind: string, tco: TcoCtx | null, ctx: StsEmitCtx): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return stsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, ctx);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${stsEmitSelfStepAssigns(s.e.args, tco, ind, ctx)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const elTy = tco.trmcElTy;
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(s.e.h, ctx)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(s.e.t.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const elTy = tco.trmcElTy;
          const loopCode = `${ind}for (let __c: List<${elTy}> = ${stsExpr(s.e.a, ctx)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
          return `${loopCode}${stsEmitSelfStepAssigns(s.e.b.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        return `${ind}const __res: List<${tco.trmcElTy}> = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.recordTrmc;
        const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
        if (singleLf !== undefined) {
          const rebuild = spec.fields
            .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
            .join('');
          return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
        }
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const elTy = stsTy(lf.elTy, ctx);
          mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
        }
        for (const af of spec.addFields) {
          const scTy = stsTy(af.ty, ctx);
          let sumExpr: string;
          if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
            sumExpr = `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
          } else {
            ctx.used.natOps.add('add');
            sumExpr = `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`;
          }
          mergeCode += `${ind}const __sum_${af.idx}: ${scTy} = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
        }
        const rebuildFields = spec.fields
          .map(
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        const elTy = stsTy(spec.elTy, ctx);
        if (step !== null) {
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(step.elem, ctx)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
          return `${ind}return ${stsExpr(s.e, ctx)};\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
          return `${ind}const __tail: List<${elTy}> = ${stsExpr(s.e.args[0], ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
        }
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const fields = step.capturedExprs.map((ce, i) => `a${i}: ${stsExpr(ce, ctx)}, `).join('');
          const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
          return `${pushCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_top.a${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
          const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
          if (spec.binKind === 'natbin') {
            ctx.used.natOps.add(spec.op);
            foldExpr = `${rtId(`nat_${spec.op}`)}(${lhs}, ${rhs})`;
          } else {
            ctx.used.u32Ops.add(spec.op);
            foldExpr = `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
          }
        }
        return `${ind}let __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      if (
        ctx.natRepr !== 'u32' &&
        stsNatSubtreeMayOverflow(s.e, ctx.varMaxBounds, ctx.condRules) &&
        canSingleCheckMonotoneF64(s.e, ctx.varMaxBounds, ctx.condRules)
      ) {
        ctx.used.usesMaxSafeNat = true;
        const rawCode = stsUncheckedF64MonotoneExpr(s.e, ctx);
        return `${ind}const __r: number = ${rawCode};\n${ind}if (!(__r <= MAX_SAFE_NAT)) throw new Error("Nat past 2^48");\n${ind}return __r;\n`;
      }
      return `${ind}return ${stsExpr(s.e, ctx)};\n`;
    }
    case 'let': {
      const nextKnown =
        (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32')) && isGuaranteedStsU32Expr(s.e, ctx)
          ? new Set([...ctx.knownU32Vars, s.n])
          : ctx.knownU32Vars;
      const nextBounds = new Map(ctx.varMaxBounds);
      if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat') {
        nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, ctx.varMaxBounds, ctx.condRules)));
      }
      const inlinedLet = expandStsInlineCall(s.e, ctx.condRules);
      const isAtom = (x: Expr): boolean => x.k === 'var' || x.k === 'nat' || x.k === 'u32' || x.k === 'bool';
      const pureCondLet =
        inlinedLet !== null &&
        inlinedLet.cond.k === 'cmp' &&
        isAtom(inlinedLet.cond.a) &&
        isAtom(inlinedLet.cond.b) &&
        isAtom(inlinedLet.trueExpr) &&
        isAtom(inlinedLet.falseExpr);
      const nextLetEnv = new Map(ctx.letEnv);
      if (pureCondLet) nextLetEnv.set(s.n, s.e);
      else nextLetEnv.delete(s.n);
      const nextCtx: StsEmitCtx = { ...ctx, knownU32Vars: nextKnown, varMaxBounds: nextBounds, letEnv: nextLetEnv };
      const bodyCode = stsStmt(s.body, ind, tco, nextCtx);
      if (pureCondLet && !new RegExp(`\\b${s.n}\\b`).test(bodyCode)) {
        return bodyCode;
      }
      const initCode = stsExpr(s.e, ctx);
      return `${ind}const ${s.n}: ${stsTy(s.ty, ctx)} = ${initCode};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const scrutExpr = ctx.u32VarMap.get(s.scrut) ?? s.scrut;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? stsStmt(a.body, ind2, tco, ctx)
          : s.dflt !== null
            ? stsStmt(s.dflt, ind2, tco, ctx)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succ = body(arm('Succ'), `${ind}  `);
        const predInit =
          ctx.natRepr === 'u32'
            ? ctx.u32VarMap.has(s.scrut) || ctx.knownU32Vars.has(s.scrut)
              ? `(${scrutExpr} - 1) >>> 0`
              : `((${scrutExpr} >>> 0) - 1) >>> 0`
            : `${scrutExpr} - 1`;
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ)
            ? `${ind}  const ${pb.n}: ${stsTy(NAT, ctx)} = ${predInit};\n`
            : '';
        return `${ind}if (${scrutExpr} === 0) {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${scrutExpr}) {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      if (t.k === 'adt') {
        const nullaryMap = ctx.nullaryAdts.get(tyName(t));
        if (nullaryMap !== undefined) {
          const ctors = adtCtors(t);
          let out = `${ind}switch (${scrutExpr}) {\n`;
          ctors.forEach((c, ci) => {
            const tag = nullaryMap.get(c.name) ?? 0;
            const label = ci === ctors.length - 1 ? 'default' : `case ${tag}`;
            out += `${ind}  ${label}: {\n${body(arm(c.name), `${ind}    `)}${ind}  }\n`;
          });
          return `${out}${ind}}\n`;
        }
      }
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const [onlyCtor] = ctors;
      if (ctors.length === 1 && onlyCtor !== undefined) {
        const c = onlyCtor;
        const a = arm(c.name);
        const arms = body(a, ind);
        let out = '';
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        return `${out}${arms}`;
      }
      let out = `${ind}switch (${scrutExpr}.$) {\n`;
      for (const c of ctors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function isPureStsArithExpr(e: Expr): boolean {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
      return true;
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return isPureStsArithExpr(e.a) && isPureStsArithExpr(e.b);
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return isPureStsArithExpr(e.a);
    default:
      return false;
  }
}

function inlineStsPureScalarFns(fns: readonly Fn[]): Fn[] {
  let cur = [...fns];
  const rfStepFns = new Set<string>();
  for (const f of cur) {
    if (f.rightFold?.k === 'call') rfStepFns.add(f.rightFold.stepFn);
  }
  for (let pass = 0; pass < 3; pass++) {
    const rules = new Map<string, StsExprInlineRule>();
    for (const f of cur) {
      if (f.recursive || rfStepFns.has(f.name)) continue;
      if (f.ret.k !== 'nat' && f.ret.k !== 'u32') continue;
      if (f.params.some((p) => p.ty.k !== 'nat' && p.ty.k !== 'u32' && p.ty.k !== 'bool')) continue;
      if (f.body.k === 'ret' && isPureStsArithExpr(f.body.e)) {
        rules.set(f.name, { params: f.params, bodyExpr: f.body.e });
      }
    }
    if (rules.size === 0) break;
    const expandExpr = (e: Expr): Expr => {
      const stepped = withChildren(e, expandExpr);
      if (stepped.k !== 'call') return stepped;
      const rule = rules.get(stepped.f);
      if (rule === undefined || rule.params.length !== stepped.args.length) return stepped;
      const safe = rule.params.every((p, idx) => {
        const arg = stepped.args[idx];
        return countRawVarUsesExpr(rule.bodyExpr, p.name) <= 1 || (arg !== undefined && isStsCheapAtom(arg));
      });
      if (!safe) return stepped;
      const subst = new Map<string, Expr>();
      rule.params.forEach((p, idx) => {
        const arg = stepped.args[idx];
        if (arg !== undefined) subst.set(p.name, arg);
      });
      return simplifyLinearNatExpr(substExpr(rule.bodyExpr, subst));
    };
    const expandStmt = (s: Stmt): Stmt => {
      switch (s.k) {
        case 'ret':
          return { k: 'ret', e: simplifyLinearNatExpr(expandExpr(s.e)) };
        case 'let':
          return { ...s, e: simplifyLinearNatExpr(expandExpr(s.e)), body: expandStmt(s.body) };
        case 'unreachable':
          return s;
        case 'match':
          return {
            ...s,
            arms: s.arms.map((a) => ({ ...a, body: expandStmt(a.body) })),
            dflt: s.dflt !== null ? expandStmt(s.dflt) : null,
          };
      }
    };
    cur = cur.map((f) => ({ ...f, body: expandStmt(f.body) }));
  }
  return cur;
}

function hoistStsTernaryOperands(f: Fn, condRules: ReadonlyMap<string, StsCondInlineRule>): Fn {
  let tempIdx = 0;
  const hoistInStrictExpr = (e: Expr, lets: { n: string; ty: Ty; e: Expr }[]): Expr => {
    if (e.k === 'call' && condRules.has(e.f)) {
      return e;
    }
    const stepped = withChildren(e, (ch) => hoistInStrictExpr(ch, lets));
    const isNatTernary =
      stepped.k === 'natbin' && (stepped.op === 'min' || stepped.op === 'max' || stepped.op === 'sub');
    const isU32Ternary = stepped.k === 'u32bin' && (stepped.op === 'min' || stepped.op === 'max');
    if (!isNatTernary && !isU32Ternary) return stepped;
    const elemTy: Ty = isU32Ternary ? U32 : NAT;
    let lhs = stepped.a;
    let rhs = stepped.b;
    if (!isStsCheapAtom(lhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: lhs });
      lhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    if (!isStsCheapAtom(rhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: rhs });
      rhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    return { ...stepped, a: lhs, b: rhs };
  };
  const wrapLets = (lets: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
    lets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
  const walkStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret': {
        if (f.tailRecursive && s.e.k === 'call' && s.e.f === f.name) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const args = s.e.args.map((a) => hoistInStrictExpr(a, lets));
          return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
        }
        if (f.rightFold !== undefined && matchRightFoldStep(s.e, f.name, f.rightFold) !== null) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const rfRecIdx = f.rightFold.recIdx;
          if (s.e.k === 'call') {
            const args = s.e.args.map((a, idx) =>
              idx === rfRecIdx && a.k === 'call'
                ? { ...a, args: a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(a, lets),
            );
            return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
          }
          if (s.e.k === 'natbin' || s.e.k === 'u32bin') {
            const a =
              rfRecIdx === 0 && s.e.a.k === 'call'
                ? { ...s.e.a, args: s.e.a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.a, lets);
            const b =
              rfRecIdx === 1 && s.e.b.k === 'call'
                ? { ...s.e.b, args: s.e.b.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.b, lets);
            return wrapLets(lets, { k: 'ret', e: { ...s.e, a, b } });
          }
        }
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const bodyExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { k: 'ret', e: bodyExpr });
      }
      case 'let': {
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const initExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { ...s, e: initExpr, body: walkStmt(s.body) });
      }
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: walkStmt(a.body) })),
          dflt: s.dflt !== null ? walkStmt(s.dflt) : null,
        };
    }
  };
  return { ...f, body: walkStmt(f.body) };
}

function initialFnVarBounds(f: Fn): Map<string, number> {
  const bounds = new Map<string, number>();
  for (const param of f.params) {
    if (param.ty.k === 'u32') bounds.set(param.name, 0xffffffff);
    else if (param.ty.k === 'nat') bounds.set(param.name, MAX_SAFE_NAT);
  }
  return bounds;
}

function isHeapAdtTy(t: Ty, nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>): boolean {
  return t.k === 'list' || (t.k === 'adt' && !nullaryAdts.has(tyName(t)));
}

function computeNoThrowFns(
  fns: readonly Fn[],
  natRepr: StsNatRepr,
  nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): Set<string> {
  const noThrow = new Set<string>();
  const mayThrowExpr = (e: Expr, current: ReadonlySet<string>, varBounds: ReadonlyMap<string, number>): boolean => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      return (
        mayThrowExpr(exp.cond, current, varBounds) ||
        mayThrowExpr(exp.trueExpr, current, varBounds) ||
        mayThrowExpr(exp.falseExpr, current, varBounds)
      );
    }
    switch (e.k) {
      case 'natbin':
        if (
          natRepr !== 'u32' &&
          (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom') &&
          stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'natun':
        if (
          natRepr !== 'u32' &&
          (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra') &&
          stsNatMaxBound(e, varBounds, condRules) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds);
      case 'append':
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'call':
        if (!current.has(e.f)) return true;
        return e.args.some((a) => mayThrowExpr(a, current, varBounds));
      default:
        return children(e).some((c) => mayThrowExpr(c, current, varBounds));
    }
  };
  const mayThrowStmt = (
    s: Stmt,
    current: ReadonlySet<string>,
    fnItem: Fn,
    isLoop: boolean,
    varBounds: ReadonlyMap<string, number>,
  ): boolean => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons' && mayThrowExpr(u.elem, current, varBounds)) return true;
          if (u.k === 'add') {
            if (u.scalarKind === 'nat' && natRepr !== 'u32') return true;
            if (mayThrowExpr(u.delta, current, varBounds)) return true;
          }
        }
        return step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds));
      }
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'ret': {
        if (isLoop && s.e.k === 'call' && s.e.f === fnItem.name) {
          return s.e.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === fnItem.name) {
          return mayThrowExpr(s.e.h, current, varBounds) || s.e.t.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === fnItem.name) {
          return mayThrowExpr(s.e.a, current, varBounds) || s.e.b.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, fnItem.name, fnItem.optionTrmc);
          if (step !== null) {
            return (
              mayThrowExpr(step.elem, current, varBounds) ||
              step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds))
            );
          }
        }
        return mayThrowExpr(s.e, current, varBounds);
      }
      case 'let': {
        if (mayThrowExpr(s.e, current, varBounds)) return true;
        const nextBounds = new Map(varBounds);
        if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
        else if (s.ty.k === 'nat')
          nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules)));
        return mayThrowStmt(s.body, current, fnItem, isLoop, nextBounds);
      }
      case 'match': {
        for (const a of s.arms) {
          if (mayThrowStmt(a.body, current, fnItem, isLoop, varBounds)) return true;
        }
        if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds)) return true;
        return false;
      }
    }
  };
  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (noThrow.has(f.name)) continue;
      const isLoop = f.tailRecursive || f.trmc === true || f.recordTrmc !== undefined || f.optionTrmc !== undefined;
      if (f.recursive && !isLoop) continue;
      if (f.params.some((p) => isHeapAdtTy(p.ty, nullaryAdts))) continue;
      if (!mayThrowStmt(f.body, noThrow, f, isLoop, initialFnVarBounds(f))) {
        noThrow.add(f.name);
        changed = true;
      }
    }
  }
  return noThrow;
}

function emitSts(
  p: Pick<Program, 'fns' | 'adts' | 'lists' | 'natOps' | 'u32Ops'>,
  meta: {
    readonly targetLabel: 'sts-module' | 'ts-module';
    readonly modelName: string;
    readonly emittedBy: string;
    readonly closureDigest: string;
    readonly provenLaws: readonly string[];
    readonly negativeChecks: readonly string[];
    readonly exportedNames: ReadonlySet<string>;
    readonly natRepr?: StsNatRepr;
    readonly scriptcTypesImport?: string;
    readonly aspectsImport?: string;
  },
): string {
  const natRepr: StsNatRepr = meta.natRepr ?? 'f64';
  const nullaryAdts = new Map<string, Map<string, number>>();
  if (natRepr === 'u32') {
    for (const a of p.adts) {
      const ctors = adtCtors(a);
      if (ctors.length > 0 && ctors.every((c) => c.fields.length === 0)) {
        const tagMap = new Map<string, number>();
        ctors.forEach((c, idx) => tagMap.set(c.name, idx));
        nullaryAdts.set(tyName(a), tagMap);
      }
    }
  }

  const preFoldMap = new Map(p.fns.map((fn) => [fn.name, fn]));
  const preFoldedFns = p.fns.map((f) => {
    const tailCand = structuralNatTailOrPolyMulti(f, true);
    if (tailCand !== undefined && verifyMultiNatExprCandidate(preFoldMap, f, tailCand)) {
      const simp = simplifyLinearNatExpr(tailCand);
      return {
        ...f,
        recursive: false,
        tailRecursive: false,
        additiveAcc: undefined,
        body: { k: 'ret' as const, e: simp },
      };
    }
    return f;
  });
  const preparedFns = inlineStsPureScalarFns(preFoldedFns);
  const condRules = new Map<string, StsCondInlineRule>();
  let noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules);
  for (const f of preparedFns) {
    if (f.recursive || !noThrowFns.has(f.name) || f.body.k !== 'match' || f.body.ty.k !== 'bool') continue;
    const matchStmt = f.body;
    const scrutIdx = f.params.findIndex((param) => param.name === matchStmt.scrut && param.ty.k === 'bool');
    if (scrutIdx < 0) continue;
    const trueArm = matchStmt.arms.find((a) => a.ctor === 'True')?.body ?? matchStmt.dflt;
    const falseArm = matchStmt.arms.find((a) => a.ctor === 'False')?.body ?? matchStmt.dflt;
    if (trueArm === null || falseArm === null || trueArm.k !== 'ret' || falseArm.k !== 'ret') continue;
    const trueExpr = trueArm.e;
    const falseExpr = falseArm.e;
    if (countRawVarUsesExpr(trueExpr, matchStmt.scrut) > 0 || countRawVarUsesExpr(falseExpr, matchStmt.scrut) > 0) {
      continue;
    }
    const linearInOtherParams = f.params.every(
      (param, idx) =>
        idx === scrutIdx || countRawVarUsesExpr(trueExpr, param.name) + countRawVarUsesExpr(falseExpr, param.name) <= 1,
    );
    if (!linearInOtherParams) continue;
    condRules.set(f.name, { params: f.params, scrutIdx, trueExpr, falseExpr });
  }
  if (condRules.size > 0) {
    noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules);
  }

  const hoistedFns = preparedFns.map((f) => hoistStsTernaryOperands(f, condRules));
  const fnByName = new Map(hoistedFns.map((f) => [f.name, f]));
  const liveFnNames = new Set<string>();
  const reachQueue: string[] = [];
  for (const expName of meta.exportedNames) {
    if (fnByName.has(expName) && !liveFnNames.has(expName)) {
      liveFnNames.add(expName);
      reachQueue.push(expName);
    }
  }
  const markCallsInExpr = (e: Expr): void => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      markCallsInExpr(exp.cond);
      markCallsInExpr(exp.trueExpr);
      markCallsInExpr(exp.falseExpr);
      return;
    }
    if (e.k === 'call' && fnByName.has(e.f) && !liveFnNames.has(e.f)) {
      liveFnNames.add(e.f);
      reachQueue.push(e.f);
    }
    for (const ch of children(e)) markCallsInExpr(ch);
  };
  const markCallsInStmt = (s: Stmt, ownerFn: Fn): void => {
    if (ownerFn.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, ownerFn.name, ownerFn.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') markCallsInExpr(u.elem);
          else if (u.k === 'add') markCallsInExpr(u.delta);
        }
        for (const arg of step.selfArgs) markCallsInExpr(arg);
        return;
      }
    }
    if (s.k === 'ret') {
      if (ownerFn.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, ownerFn.name, ownerFn.optionTrmc);
        if (step !== null) {
          markCallsInExpr(step.elem);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      if (ownerFn.rightFold !== undefined) {
        const step = matchRightFoldStep(s.e, ownerFn.name, ownerFn.rightFold);
        if (step !== null) {
          if (
            ownerFn.rightFold.k === 'call' &&
            fnByName.has(ownerFn.rightFold.stepFn) &&
            !liveFnNames.has(ownerFn.rightFold.stepFn)
          ) {
            liveFnNames.add(ownerFn.rightFold.stepFn);
            reachQueue.push(ownerFn.rightFold.stepFn);
          }
          for (const ce of step.capturedExprs) markCallsInExpr(ce);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      markCallsInExpr(s.e);
    } else if (s.k === 'let') {
      markCallsInExpr(s.e);
      markCallsInStmt(s.body, ownerFn);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCallsInStmt(a.body, ownerFn);
      if (s.dflt !== null) markCallsInStmt(s.dflt, ownerFn);
    }
  };
  while (reachQueue.length > 0) {
    const nextName = reachQueue.pop();
    if (nextName === undefined) continue;
    const fn = fnByName.get(nextName);
    if (fn !== undefined) markCallsInStmt(fn.body, fn);
  }
  const emittedFns = hoistedFns.filter((f) => liveFnNames.has(f.name));

  const usedHelpers: StsUsedHelpers = {
    natOps: new Set<NatBinOp | NatUnOp>(),
    u32Ops: new Set<U32Op>(),
    div: false,
    divNz: false,
    mod: false,
    modNz: false,
    appendEls: new Map<string, Ty>(),
    usesMaxSafeNat: false,
  };
  const isSts = meta.targetLabel === 'sts-module';
  const tyCtx = { natRepr, isSts };
  const hoistedU32Ty = isSts ? 'UInt32' : 'number';

  let fnOut = '';
  for (const f of emittedFns) {
    const exp = meta.exportedNames.has(f.name) ? 'export ' : '';
    const isNoThrow = noThrowFns.has(f.name);
    const checkFreeDoc = isSts && isNoThrow ? '/** @checkfree */\n' : '';
    const rawRet = stsTy(f.ret, tyCtx);
    const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${rawRet}>>` : rawRet;
    const paramsStr = f.params.map((x) => `${x.name}: ${stsTy(x.ty, tyCtx)}`).join(', ');
    const varMaxBounds = initialFnVarBounds(f);
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let ${f.additiveAcc.name}: ${stsTy(f.additiveAcc.ty, tyCtx)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)};\n`
          : '';
      if (f.additiveAcc !== undefined) {
        varMaxBounds.set(
          f.additiveAcc.name,
          f.additiveAcc.ty.k === 'u32' || natRepr === 'u32' ? 0xffffffff : MAX_SAFE_NAT,
        );
      }
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      const tcoCtx: StsEmitCtx = {
        isSts,
        natRepr,
        nullaryAdts,
        condRules,
        u32VarMap: new Map(),
        knownU32Vars: new Set(
          f.additiveAcc !== undefined && (f.additiveAcc.ty.k === 'u32' || natRepr === 'u32')
            ? [f.additiveAcc.name]
            : [],
        ),
        varMaxBounds,
        letEnv: new Map(),
        used: usedHelpers,
      };
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${accDecl}  tail: for (;;) {\n${stsStmt(f.body, '    ', tco, tcoCtx)}  }\n}\n`;
    } else {
      const varUses = new Map<string, number>();
      const countExpandedVarExpr = (e: Expr, weight: number): void => {
        const inlined = expandStsInlineCall(e, condRules);
        if (inlined !== null) {
          countExpandedVarExpr(inlined.cond, weight);
          countExpandedVarExpr(inlined.trueExpr, weight);
          countExpandedVarExpr(inlined.falseExpr, weight);
          return;
        }
        if (e.k === 'var') {
          varUses.set(e.n, (varUses.get(e.n) ?? 0) + weight);
          return;
        }
        const isInlineTernary =
          (e.k === 'natbin' && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) ||
          (e.k === 'u32bin' && (e.op === 'min' || e.op === 'max'));
        if (isInlineTernary) {
          countExpandedVarExpr(e.a, weight * 2);
          countExpandedVarExpr(e.b, weight * 2);
          return;
        }
        for (const ch of children(e)) countExpandedVarExpr(ch, weight);
      };
      const countExpandedVarStmt = (s: Stmt): void => {
        if (s.k === 'ret') countExpandedVarExpr(s.e, 1);
        else if (s.k === 'let') {
          countExpandedVarExpr(s.e, 1);
          countExpandedVarStmt(s.body);
        } else if (s.k === 'match') {
          varUses.set(s.scrut, (varUses.get(s.scrut) ?? 0) + 1);
          for (const a of s.arms) countExpandedVarStmt(a.body);
          if (s.dflt !== null) countExpandedVarStmt(s.dflt);
        }
      };
      countExpandedVarStmt(f.body);
      const u32VarMap = new Map<string, string>();
      const knownU32Vars = new Set<string>();
      let hoisted = '';
      for (const param of f.params) {
        if (
          (param.ty.k === 'u32' || (param.ty.k === 'nat' && natRepr === 'u32')) &&
          (varUses.get(param.name) ?? 0) >= 2
        ) {
          const alias = `__u_${param.name}`;
          u32VarMap.set(param.name, alias);
          knownU32Vars.add(alias);
          varMaxBounds.set(alias, 0xffffffff);
          hoisted += `  const ${alias}: ${hoistedU32Ty} = ${param.name} >>> 0;\n`;
        }
      }
      const fnCtx: StsEmitCtx = {
        isSts,
        natRepr,
        nullaryAdts,
        condRules,
        u32VarMap,
        knownU32Vars,
        varMaxBounds,
        letEnv: new Map(),
        used: usedHelpers,
      };
      let customBody: string | null = null;
      if (
        f.recursive &&
        f.params.length === 1 &&
        f.params[0]?.ty.k === 'nat' &&
        f.ret.k === 'list' &&
        f.body.k === 'match' &&
        f.body.scrut === f.params[0].name &&
        isExhaustiveNatMatch(f.body)
      ) {
        const zArm = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
        const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
        const pb = sArm?.binds[0];
        if (
          zArm?.k === 'ret' &&
          zArm.e.k === 'nil' &&
          sArm?.body.k === 'ret' &&
          sArm.body.e.k === 'cons' &&
          pb !== undefined &&
          sArm.body.e.t.k === 'call' &&
          sArm.body.e.t.f === f.name &&
          sArm.body.e.t.args.length === 1 &&
          sArm.body.e.t.args[0]?.k === 'var' &&
          sArm.body.e.t.args[0].n === pb.n &&
          !exprReadsVar(sArm.body.e.h, pb.n) &&
          !exprCalls(sArm.body.e.h, f.name)
        ) {
          const nCode = fnCtx.u32VarMap.get(f.params[0].name) ?? f.params[0].name;
          const hCode = stsExpr(sArm.body.e.h, fnCtx);
          const idxTy = stsTy(NAT, tyCtx);
          customBody = `  let __acc: ${rawRet} = NIL;\n  for (let __i: ${idxTy} = 0; __i < ${nCode}; __i = (__i + 1)${natRepr === 'u32' ? ' >>> 0' : ''}) {\n    __acc = { $: "Con", head: ${hCode}, tail: __acc };\n  }\n  return __acc;\n`;
        }
      }
      if (customBody === null && f.trmc === true && f.ret.k === 'list') {
        const elTy = stsTy(f.ret.el, tyCtx);
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.recordTrmc !== undefined) {
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          recordTrmc: f.recordTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = [
          ...f.recordTrmc.listFields.map((lf) => {
            const elTy = stsTy(lf.elTy, tyCtx);
            return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
          }),
          ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: ${stsTy(af.ty, tyCtx)} = 0;\n`),
        ].join('');
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.optionTrmc !== undefined) {
        const elTy = stsTy(f.optionTrmc.elTy, tyCtx);
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          optionTrmc: f.optionTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.rightFold !== undefined) {
        const rfTyName = `__Rf_${id(f.name)}`;
        const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${stsTy(c.ty, tyCtx)}; `).join('');
        const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
        const rfCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const rfTco: TcoCtx = {
          name: f.name,
          params: f.params,
          rightFold: f.rightFold,
          recordRetTy: rawRet,
        };
        fnOut += `\n${rfTypeDecl}${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      } else {
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${hoisted}${customBody ?? stsStmt(f.body, '  ', null, fnCtx)}}\n`;
      }
    }
  }

  const usesLists = p.lists.length > 0;
  let o = `// GENERATED by bend-emit (${meta.targetLabel}) from a checked Bend book. Do not edit.\n`;
  o += `// Model: ${meta.modelName}, checked by bend2 (${BEND_REVISION}) before emission.\n`;
  o += `// Closure digest (blake3): ${meta.closureDigest}\n`;
  o += `// Proven laws: ${meta.provenLaws.length > 0 ? meta.provenLaws.join(', ') : 'none'}\n`;
  o += `// Negative counterexample checks: ${meta.negativeChecks.length > 0 ? meta.negativeChecks.join(', ') : 'none'}\n`;
  o += `// ${meta.emittedBy}`;
  if (isSts) {
    o += stsAmbientTypes(meta.scriptcTypesImport ?? '@scriptc/types', meta.aspectsImport);
  }
  o += `export const BEND_MODEL_NAME: string = ${JSON.stringify(meta.modelName)};\n`;
  o += `export const BEND_CLOSURE_DIGEST: string = ${JSON.stringify(meta.closureDigest)};\n`;
  o += `export const BEND_PROVEN_LAWS: readonly string[] = [${meta.provenLaws.map((l) => JSON.stringify(l)).join(', ')}];\n`;
  o += `export const BEND_NEGATIVE_CHECKS: readonly string[] = [${meta.negativeChecks.map((n) => JSON.stringify(n)).join(', ')}];\n`;
  if (usedHelpers.usesMaxSafeNat) {
    o += `const MAX_SAFE_NAT: number = ${MAX_SAFE_NAT};\n`;
  }
  if (usesLists) {
    o +=
      'export type List<T> = { readonly $: "Nil" } | { readonly $: "Con"; readonly head: T; readonly tail: List<T> };\n';
    o += 'export const NIL: { readonly $: "Nil" } = { $: "Nil" };\n';
  }
  o += stsNatHelpers(usedHelpers.natOps, natRepr, isSts);
  o += stsU32Helpers(usedHelpers.u32Ops, natRepr, usedHelpers, isSts);
  for (const a of p.adts) {
    const an = tyName(a);
    const ctors = adtCtors(a);
    const nullaryMap = nullaryAdts.get(an);
    if (nullaryMap !== undefined) {
      const unionLits = ctors.map((_, idx) => String(idx)).join(' | ');
      const maxTag = ctors.length - 1;
      o += isSts
        ? `export type ${an} = (${unionLits}) & Int32 & BoundedInt<0, ${maxTag}>;\n`
        : `export type ${an} = ${unionLits};\n`;
      o += `export const ${an}: { ${ctors.map((c) => `readonly ${c.name}: ${an}`).join('; ')} } = { ${ctors.map((c, idx) => `${c.name}: ${idx} as ${an}`).join(', ')} };\n`;
    } else {
      o += `export type ${an} = ${ctors
        .map(
          (c) =>
            `{ readonly $: "${c.name}"${c.fields.map((f) => `; readonly ${f.name}: ${stsTy(f.ty, tyCtx)}`).join('')} }`,
        )
        .join(' | ')};\n`;
    }
  }
  if (usesLists) {
    for (const [elName, elTy] of usedHelpers.appendEls) {
      const elTs = stsTy(elTy, tyCtx);
      const cfApp = isSts ? '/** @checkfree */\n' : '';
      const appRet = isSts ? `NoThrow<CheckFree<List<${elTs}>>>` : `List<${elTs}>`;
      o += `${cfApp}function ${rtId(`list_append_${elName}`)}(a: List<${elTs}>, b: List<${elTs}>): ${appRet} { if (a.$ === "Nil") return b; const root: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: a.head, tail: b }; let last: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = root; let c: List<${elTs}> = a.tail; for (; c.$ === "Con"; c = c.tail) { const next: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: c.head, tail: b }; last.tail = next; last = next; } return root; }\n`;
    }
  }
  o += fnOut;
  return o;
}

function emitTs(p: Program, module: string | null = null): string {
  const ex = module !== null ? 'export ' : '';
  let o = `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module ?? ''}`;
  o += `export type List<T> = { readonly $: "Nil" } | { readonly $: "Con"; readonly head: T; readonly tail: List<T> };\n${ex}const NIL: { readonly $: "Nil" } = { $: "Nil" };\n`;
  o += tsNatHelpers(p.natOps, ex);
  o += tsU32Helpers(p.u32Ops, ex);
  o += `${ex}function ${rtId('list_append')}<T>(a: List<T>, b: List<T>): List<T> { if (a.$ === "Nil") return b; const root: { $: "Con"; head: T; tail: List<T> } = { $: "Con", head: a.head, tail: b }; let last = root; for (let c = a.tail; c.$ === "Con"; c = c.tail) { const next: { $: "Con"; head: T; tail: List<T> } = { $: "Con", head: c.head, tail: b }; last.tail = next; last = next; } return root; }\n`;
  o += `${ex}function show_Nat(x: number): string { return String(x); }\n${ex}function show_Bool(x: boolean): string { return String(x); }\n`;
  if (p.hasU32) {
    o += `${ex}function show_U32(x: number): string { return String(x >>> 0); }\n`;
  }
  for (const a of p.adts) {
    const an = tyName(a);
    const ctors = adtCtors(a);
    o += `export type ${an} = ${ctors
      .map((c) => `{ readonly $: "${c.name}"${c.fields.map((f) => `; readonly ${f.name}: ${tsTy(f.ty)}`).join('')} }`)
      .join(' | ')};\n`;
    o += `${ex}function show_${an}(x: ${an}): string {\n  switch (x.$) {\n${ctors
      .map(
        (c) =>
          `    case "${c.name}": return ${c.fields.length ? `"${c.name}(" + ${c.fields.map((f) => `show_${tyName(f.ty)}(x.${f.name})`).join(` + "," + `)} + ")"` : `"${c.name}"`};\n`,
      )
      .join('')}  }\n}\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    o += `${ex}function show_${tyName(l)}(x: ${tsTy(l)}): string { const xs: string[] = []; for (let c = x; c.$ === "Con"; c = c.tail) xs.push(show_${tyName(l.el)}(c.head)); return "[" + xs.join(",") + "]"; }\n`;
  }
  for (const f of p.fns) {
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let ${f.additiveAcc.name}: ${tsTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)};\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${accDecl}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const elTy = tsTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const retTs = tsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc, recordRetTy: retTs };
      const trmcDecls = [
        ...f.recordTrmc.listFields.map((lf) => {
          const elTy = tsTy(lf.elTy);
          return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        }),
        ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: number = 0;\n`),
      ].join('');
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const elTy = tsTy(f.optionTrmc.elTy);
      const retTs = tsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc, recordRetTy: retTs };
      const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.rightFold !== undefined) {
      const retTs = tsTy(f.ret);
      const rfTyName = `__Rf_${id(f.name)}`;
      const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${tsTy(c.ty)}; `).join('');
      const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retTs };
      o += `\n${rfTypeDecl}export function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else {
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${tsStmt(f.body, '  ', null)}}\n`;
    }
  }
  for (const l of p.laws) {
    o += `\nexport function law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): [boolean, string] {\n`;
    for (const h of l.hyps)
      o += `  if (show_${tyName(h.ty)}(${tsExpr(h.a)}) !== show_${tyName(h.ty)}(${tsExpr(h.b)})) return [true, "vacuous"];\n`;
    o += `  const sa = show_${tyName(l.ty)}(${tsExpr(l.a)});\n  return [sa === show_${tyName(l.ty)}(${tsExpr(l.b)}), sa];\n}\n`;
  }
  if (module !== null) return o + tsGens(p, ex) + emitTsCorpus(p) + emitTsMachines(p);
  let m =
    '\nif (import.meta.main) {\n  const allowVacuous = process.argv.includes("--allow-vacuous");\n  let failed = 0;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    m += '  {\n    let pass = 0; let tested = 0; let vacuous = 0;\n';
    cs.forEach((row, i) => {
      m += `    { const [ok, v] = law_${id(l.name)}(${row.map((v) => tsExpr(valExpr(v))).join(', ')}); console.log(\`law ${l.name} ${i} \${ok} \${v}\${ok ? "" : " | args ${row.map(showVal).join(' ; ')}"}\`); if (!ok) { tested++; } else if (v === "vacuous") { pass++; vacuous++; } else { pass++; tested++; } }\n`;
    });
    m += `    console.log(\`summary ${l.name} \${pass}/${cs.length} tested=\${tested} vacuous=\${vacuous}\`);\n`;
    m += `    const r = new Rng(${seedOf(li)}n);\n    let ppass = 0; let ptested = 0; let pvacuous = 0;\n    for (let i = 0; i < ${p.props}; i++) {\n${l.params.map((x) => `      const ${x.name} = gen_${tyName(x.ty)}(r, ${p.propLen});\n`).join('')}      const [ok, v] = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')});\n      console.log(\`prop ${l.name} \${i} \${ok} \${v}\${ok ? "" : " | args " + [${l.params.map((x) => `show_${tyName(x.ty)}(${x.name})`).join(', ')}].join(" ; ")}\`);\n      if (!ok) { ptested++; } else if (v === "vacuous") { ppass++; pvacuous++; } else { ppass++; ptested++; }\n    }\n    console.log(\`propsummary ${l.name} \${ppass}/${p.props} tested=\${ptested} vacuous=\${pvacuous}\`);\n`;
    m += `    const tot = ${cs.length + p.props}; const totTested = tested + ptested; const totVacuous = vacuous + pvacuous; const lawFailed = (${cs.length} - pass) + (${p.props} - ppass);\n    console.log(\`definedness ${l.name} total=\${tot} tested=\${totTested} vacuous=\${totVacuous} failed=\${lawFailed}\`);\n    failed += lawFailed;\n    if (!allowVacuous && tot > 0 && totTested === 0) failed++;\n  }\n`;
  });
  m += '  process.exit(failed === 0 ? 0 : 1);\n}\n';
  o += tsGens(p, '');
  return `${o}${m}`;
}

// ---------- Go

// Leave ordinary model names readable; encode qualified names in a disjoint namespace.
function goName(role: string, name: string): string {
  return /^[A-Za-z0-9_]+$/.test(name)
    ? `${role}_${name}`
    : `${role}Q_${name.replace(/[^a-zA-Z0-9]/gu, (c) => `_${c.codePointAt(0)?.toString(16)}_`)}`;
}

function goCtorName(t: AdtTy, ctorName: string): string {
  return t.args.length === 0 ? goName('Ctor', ctorName) : goName('Ctor', `${tyName(t)}_${ctorName}`);
}

function goTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'uint64';
    case 'u32':
      return 'uint32';
    case 'bool':
      return 'bool';
    case 'list':
      return `*List[${goTy(t.el)}]`;
    case 'adt':
      return goName('Type', tyName(t));
  }
}

function goHelper(op: string, t: Ty): string {
  switch (t.k) {
    case 'nat':
      return `${op}Nat`;
    case 'u32':
      return `${op}U32`;
    case 'bool':
      return `${op}Bool`;
    case 'list':
      return goHelper(`${op}List`, t.el);
    case 'adt':
      return goName(`${op}Type`, tyName(t));
  }
}

function goNatBinFn(op: NatBinOp): string {
  switch (op) {
    case 'add':
      return 'natAdd';
    case 'sub':
      return 'natSub';
    case 'mul':
      return 'natMul';
    case 'div':
      return 'natDiv';
    case 'mod':
      return 'natMod';
    case 'min':
      return 'natMin';
    case 'max':
      return 'natMax';
    case 'bit_and':
      return 'natBitAnd';
    case 'bit_or':
      return 'natBitOr';
    case 'bit_xor':
      return 'natBitXor';
    case 'shl':
      return 'natShl';
    case 'shr':
      return 'natShr';
    case 'pow':
      return 'natPow';
    case 'geom':
      return 'natGeom';
  }
}

function goNatUnFn(op: NatUnOp): string {
  switch (op) {
    case 'double':
      return 'natDouble';
    case 'tri':
      return 'natTri';
    case 'sum_sq':
      return 'natSumSq';
    case 'tetra':
      return 'natTetra';
    case 'prefix_xor':
      return 'natPrefixXor';
    case 'popcount':
      return 'natPopcount';
    case 'ctz_z0':
      return 'natCtzZ0';
    case 'ctz_z64':
      return 'natCtzZ64';
    case 'bit_len':
      return 'natBitLen';
    case 'log2':
      return 'natLog2';
  }
}

function goU32OpFn(op: U32Op): string {
  switch (op) {
    case 'add':
      return 'u32Add';
    case 'sub':
      return 'u32Sub';
    case 'mul':
      return 'u32Mul';
    case 'div':
      return 'u32Div';
    case 'mod':
      return 'u32Mod';
    case 'bit_and':
      return 'u32BitAnd';
    case 'bit_or':
      return 'u32BitOr';
    case 'bit_xor':
      return 'u32BitXor';
    case 'min':
      return 'u32Min';
    case 'max':
      return 'u32Max';
    case 'inc':
      return 'u32Inc';
    case 'not':
      return 'u32Not';
    case 'shl1':
      return 'u32Shl1';
    case 'shr1':
      return 'u32Shr1';
    case 'shl':
      return 'u32Shl';
    case 'shr':
      return 'u32Shr';
    case 'to_nat':
      return 'u32ToNat';
    case 'from_nat':
      return 'u32FromNat';
    case 'popcount':
      return 'u32Popcount';
    case 'ctz':
      return 'u32Ctz';
    case 'log2':
      return 'u32Log2';
  }
}

function goExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return `uint64(${e.v})`;
    case 'u32':
      return `uint32(${e.v >>> 0})`;
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${goNatBinFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'natun':
      return `${goNatUnFn(e.op)}(${goExpr(e.a)})`;
    case 'u32bin':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'u32un':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32shift':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'u32tonat':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32fromnat':
      return `u32FromNat(${goExpr(e.a)})`;
    case 'booltonat':
      return `(func() uint64 { if ${goExpr(e.a)} { return 1 }; return 0 }())`;
    case 'cmp':
      return `(${goExpr(e.a)} ${e.op} ${goExpr(e.b)})`;
    case 'nil':
      return `(*List[${goTy(e.el)}])(nil)`;
    case 'cons':
      return `&List[${goTy(e.el)}]{${goExpr(e.h)}, ${goExpr(e.t)}}`;
    case 'append':
      return `listAppend(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'ctor':
      return `${goCtorName(e.ty, e.ctor)}{${e.args.map(goExpr).join(', ')}}`;
    case 'call':
      return `${goName('Fn', e.f)}(${e.args.map(goExpr).join(', ')})`;
  }
}

// Only live pattern variables are legal Go locals. IR binders are already unique within a function.
function goReads(s: Stmt, used: Set<string>): void {
  const walk = (e: Expr): void => {
    if (e.k === 'var') used.add(e.n);
    else for (const child of children(e)) walk(child);
  };
  switch (s.k) {
    case 'ret':
      walk(s.e);
      break;
    case 'unreachable':
      break;
    case 'let':
      walk(s.e);
      goReads(s.body, used);
      break;
    case 'match':
      used.add(s.scrut);
      for (const a of s.arms) goReads(a.body, used);
      if (s.dflt !== null) goReads(s.dflt, used);
  }
}

function goStmt(s: Stmt, used: ReadonlySet<string>, ind: string, tco: TcoCtx | null): string {
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        const lhsParts: string[] = [];
        const rhsParts: string[] = [];
        s.e.args.forEach((a, i) => {
          const p = tco.params[i];
          if (p === undefined) {
            refuse('tail call arity');
            return;
          }
          if (a.k === 'var' && a.n === p.name) return;
          lhsParts.push(p.name);
          rhsParts.push(goExpr(a));
        });
        const assignLine = lhsParts.length > 0 ? `${ind}${lhsParts.join(', ')} = ${rhsParts.join(', ')}\n` : '';
        return `${assignLine}${ind}continue tail\n`;
      }
      return `${ind}return ${goExpr(s.e)}\n`;
    case 'unreachable':
      return `${ind}panic("unreachable Bend pattern")\n`;
    case 'let':
      return `${ind}${s.n} := ${goExpr(s.e)}\n${goStmt(s.body, used, ind, tco)}`;
    case 'match': {
      if (s.ty.k === 'u32') return refuse('Go target does not support pattern matching directly on U32');
      const x = s.scrut;
      const bindVariant = s.arms.some((a) => a.binds.some((b) => used.has(b.n)));
      const on =
        s.ty.k === 'nat'
          ? `${x} == 0`
          : s.ty.k === 'list'
            ? `${x} == nil`
            : s.ty.k === 'bool'
              ? x
              : `${bindVariant ? 'variant := ' : ''}${x}.(type)`;
      let out = `${ind}switch ${on} {\n`;
      for (const a of s.arms) {
        const pattern = s.ty.k === 'adt' ? goCtorName(s.ty, a.ctor) : String(['Zero', 'True', 'Nil'].includes(a.ctor));
        out += `${ind}case ${pattern}:\n`;
        a.binds.forEach((b, i) => {
          if (!used.has(b.n)) return;
          const field =
            s.ty.k === 'nat' ? `${x} - 1` : s.ty.k === 'list' ? `${x}.${i === 0 ? 'Head' : 'Tail'}` : `variant.F${i}`;
          out += `${ind}\t${b.n} := ${field}\n`;
        });
        out += goStmt(a.body, used, `${ind}\t`, tco);
      }
      return `${out}${ind}default:\n${goStmt(s.dflt ?? { k: 'unreachable' }, used, `${ind}\t`, tco)}${ind}}\n`;
    }
  }
}

function goNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let out = `func natAdd(a, b uint64) uint64 {
  if a >= 1 << 48 || b >= (1 << 48) - a { panic("Nat past 2^48") }
  return a + b
}
`;
  if (ops.has('double')) out += 'func natDouble(a uint64) uint64 { return natAdd(a, a) }\n';
  if (ops.has('tri'))
    out +=
      'func natTri(a uint64) uint64 { if a <= 1 { return 0 }; if (a & 1) == 0 { return natMul(a>>1, a-1) }; return natMul(a, (a-1)>>1) }\n';
  if (ops.has('sum_sq'))
    out +=
      'func natSumSq(a uint64) uint64 { if a <= 1 { return 0 }; if a > 94519 { panic("Nat past 2^48") }; var p uint64; if (a & 1) == 0 { p = (a >> 1) * (a - 1) } else { p = a * ((a - 1) >> 1) }; q := (a << 1) - 1; if p%3 == 0 { return (p / 3) * q }; return p * (q / 3) }\n';
  if (ops.has('tetra'))
    out +=
      'func natTetra(a uint64) uint64 { if a <= 1 { return 0 }; if a > 119086 { panic("Nat past 2^48") }; var p uint64; if (a & 1) == 0 { p = (a >> 1) * (a - 1) } else { p = a * ((a - 1) >> 1) }; q := a + 1; if p%3 == 0 { return (p / 3) * q }; return p * (q / 3) }\n';
  if (ops.has('prefix_xor'))
    out +=
      'func natPrefixXor(a uint64) uint64 { switch a & 3 { case 0: return 0; case 1: return a - 1; case 2: return 1; default: return a } }\n';
  if (ops.has('sub')) out += 'func natSub(a, b uint64) uint64 { if a > b { return a - b }; return 0 }\n';
  if (ops.has('mul') || ops.has('tri') || ops.has('pow') || ops.has('geom'))
    out +=
      'func natMul(a, b uint64) uint64 { if a >= (1<<48) || b >= (1<<48) || (a != 0 && b > ((1<<48)-1)/a) { panic("Nat past 2^48") }; return a * b }\n';
  if (ops.has('div')) out += 'func natDiv(a, b uint64) uint64 { if b == 0 { return 0 }; return a / b }\n';
  if (ops.has('mod')) out += 'func natMod(a, b uint64) uint64 { if b == 0 { return a }; return a % b }\n';
  if (ops.has('min')) out += 'func natMin(a, b uint64) uint64 { if a < b { return a }; return b }\n';
  if (ops.has('max')) out += 'func natMax(a, b uint64) uint64 { if a < b { return b }; return a }\n';
  if (ops.has('bit_and')) out += 'func natBitAnd(a, b uint64) uint64 { return a & b }\n';
  if (ops.has('bit_or')) out += 'func natBitOr(a, b uint64) uint64 { return a | b }\n';
  if (ops.has('bit_xor')) out += 'func natBitXor(a, b uint64) uint64 { return a ^ b }\n';
  if (ops.has('shl'))
    out +=
      'func natShl(a, b uint64) uint64 { if a == 0 { return 0 }; if b >= 48 { panic("Nat past 2^48") }; r := a << b; if r >= (1<<48) || (r>>b) != a { panic("Nat past 2^48") }; return r }\n';
  if (ops.has('shr')) out += 'func natShr(a, b uint64) uint64 { if b >= 48 { return 0 }; return a >> b }\n';
  if (ops.has('pow'))
    out +=
      'func natPow(a, b uint64) uint64 { if b == 0 || a == 1 { return 1 }; if a == 0 { return 0 }; if b > 47 { panic("Nat past 2^48") }; res := uint64(1); base := a; exp := b; for { if (exp & 1) != 0 { res = natMul(res, base) }; exp >>= 1; if exp == 0 { return res }; base = natMul(base, base) } }\n';
  if (ops.has('geom'))
    out +=
      'func natGeom(a, b uint64) uint64 { if b == 0 { return 0 }; if a == 0 { return 1 }; if a == 1 { return b }; if b > 48 { panic("Nat past 2^48") }; if a == 2 { return (uint64(1) << b) - 1 }; s := uint64(1); for i := uint64(1); i < b; i++ { s = natAdd(natMul(s, a), 1) }; return s }\n';
  if (ops.has('popcount')) out += 'func natPopcount(a uint64) uint64 { return uint64(bits.OnesCount64(a)) }\n';
  if (ops.has('ctz_z0'))
    out += 'func natCtzZ0(a uint64) uint64 { if a == 0 { return 0 }; return uint64(bits.TrailingZeros64(a)) }\n';
  if (ops.has('ctz_z64'))
    out += 'func natCtzZ64(a uint64) uint64 { if a == 0 { return 64 }; return uint64(bits.TrailingZeros64(a)) }\n';
  if (ops.has('bit_len')) out += 'func natBitLen(a uint64) uint64 { return uint64(bits.Len64(a)) }\n';
  if (ops.has('log2'))
    out += 'func natLog2(a uint64) uint64 { if a == 0 { return 0 }; return uint64(bits.Len64(a) - 1) }\n';
  return out;
}

function goU32Helpers(ops: ReadonlySet<U32Op>): string {
  let out = '';
  if (ops.has('add')) out += 'func u32Add(a, b uint32) uint32 { return a + b }\n';
  if (ops.has('sub')) out += 'func u32Sub(a, b uint32) uint32 { return a - b }\n';
  if (ops.has('mul')) out += 'func u32Mul(a, b uint32) uint32 { return a * b }\n';
  if (ops.has('div')) out += 'func u32Div(a, b uint32) uint32 { if b == 0 { return 0 }; return a / b }\n';
  if (ops.has('mod')) out += 'func u32Mod(a, b uint32) uint32 { if b == 0 { return a }; return a % b }\n';
  if (ops.has('bit_and')) out += 'func u32BitAnd(a, b uint32) uint32 { return a & b }\n';
  if (ops.has('bit_or')) out += 'func u32BitOr(a, b uint32) uint32 { return a | b }\n';
  if (ops.has('bit_xor')) out += 'func u32BitXor(a, b uint32) uint32 { return a ^ b }\n';
  if (ops.has('min')) out += 'func u32Min(a, b uint32) uint32 { if a < b { return a }; return b }\n';
  if (ops.has('max')) out += 'func u32Max(a, b uint32) uint32 { if a < b { return b }; return a }\n';
  if (ops.has('inc')) out += 'func u32Inc(a uint32) uint32 { return a + 1 }\n';
  if (ops.has('not')) out += 'func u32Not(a uint32) uint32 { return ^a }\n';
  if (ops.has('shl1')) out += 'func u32Shl1(a uint32) uint32 { return a << 1 }\n';
  if (ops.has('shr1')) out += 'func u32Shr1(a uint32) uint32 { return a >> 1 }\n';
  if (ops.has('shl')) out += 'func u32Shl(a uint32, n uint64) uint32 { if n >= 32 { return 0 }; return a << n }\n';
  if (ops.has('shr')) out += 'func u32Shr(a uint32, n uint64) uint32 { if n >= 32 { return 0 }; return a >> n }\n';
  if (ops.has('to_nat')) out += 'func u32ToNat(a uint32) uint64 { return uint64(a) }\n';
  if (ops.has('from_nat')) out += 'func u32FromNat(n uint64) uint32 { return uint32(n) }\n';
  if (ops.has('popcount')) out += 'func u32Popcount(a uint32) uint64 { return uint64(bits.OnesCount32(a)) }\n';
  if (ops.has('ctz')) out += 'func u32Ctz(a uint32) uint64 { return uint64(bits.TrailingZeros32(a)) }\n';
  if (ops.has('log2'))
    out += 'func u32Log2(a uint32) uint64 { if a == 0 { return 0 }; return uint64(31 - bits.LeadingZeros32(a)) }\n';
  return out;
}

function goData(p: Program): string {
  let out = `type List[T any] struct { Head T; Tail *List[T] }

func listAppend[T any](a, b *List[T]) *List[T] {
  var head *List[T]
  end := &head
  for ; a != nil; a = a.Tail { *end = &List[T]{Head: a.Head}; end = &(*end).Tail }
  *end = b
  return head
}

${goNatHelpers(p.natOps)}${goU32Helpers(p.u32Ops)}`;
  for (const adt of p.adts) {
    const an = tyName(adt);
    const marker = goName('is', an);
    out += `\ntype ${goName('Type', an)} interface { ${marker}() }\n`;
    for (const c of adtCtors(adt)) {
      const name = goCtorName(adt, c.name);
      out += `type ${name} struct { ${c.fields.map((f, i) => `F${i} ${goTy(f.ty)}`).join('; ')} }\nfunc (${name}) ${marker}() {}\n`;
    }
  }
  for (const f of p.fns) {
    const used = new Set<string>();
    goReads(f.body, used);
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `\tvar ${f.additiveAcc.name} ${goTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)}\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      out += `\nfunc ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)} {\n${accDecl}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else {
      out += `\nfunc ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)} {\n${goStmt(f.body, used, '\t', null)}}\n`;
    }
  }
  return out;
}

function goValues(p: Program): string {
  let out = `
func writeNat(s *strings.Builder, x uint64) { s.WriteString(strconv.FormatUint(x, 10)) }${p.hasU32 ? '\nfunc writeU32(s *strings.Builder, x uint32) { s.WriteString(strconv.FormatUint(uint64(x), 10)) }' : ''}
func writeBool(s *strings.Builder, x bool) { s.WriteString(strconv.FormatBool(x)) }
func display[T any](x T, write func(*strings.Builder, T)) string {
  var s strings.Builder
  write(&s, x)
  return s.String()
}

type rng uint64
func (r *rng) next() uint64 {
  *r += ${MIX.inc}
  z := uint64(*r)
  z = (z ^ (z >> 30)) * ${MIX.m1}
  z = (z ^ (z >> 27)) * ${MIX.m2}
  return z ^ (z >> 31)
}
func genNat(r *rng, _ uint64) uint64 { return r.next() % 3 }${p.hasU32 ? '\nfunc genU32(r *rng, _ uint64) uint32 { return uint32(r.next()) }' : ''}
func genBool(r *rng, _ uint64) bool { return r.next() % 2 == 0 }
`;
  for (const t of genTys(p)) {
    if (t.k !== 'list' && t.k !== 'adt') continue;
    const ty = goTy(t);
    const writer = `func ${goHelper('write', t)}(s *strings.Builder, x ${ty})`;
    const gen = `func ${goHelper('gen', t)}(r *rng, m uint64) ${ty}`;
    if (t.k === 'list') {
      out += `\n${writer} {\n  s.WriteByte('[')\n  for ; x != nil; x = x.Tail { ${goHelper('write', t.el)}(s, x.Head); if x.Tail != nil { s.WriteByte(',') } }\n  s.WriteByte(']')\n}\n`;
      out += `${gen} {\n  var head ${ty}\n  end := &head\n  for n := r.next() % (m + 1); n != 0; n-- { *end = &List[${goTy(t.el)}]{Head: ${goHelper('gen', t.el)}(r, 3)}; end = &(*end).Tail }\n  return head\n}\n`;
    } else {
      const cs = adtCtors(t);
      const binding = cs.some((c) => c.fields.length > 0) ? 'v := ' : '';
      out += `\n${writer} {\n  switch ${binding}x.(type) {\n`;
      for (const c of cs) {
        out += `  case ${goCtorName(t, c.name)}:\n    s.WriteString(${JSON.stringify(c.name + (c.fields.length ? '(' : ''))})\n`;
        c.fields.forEach((f, i) => {
          if (i > 0) out += `    s.WriteByte(',')\n`;
          out += `    ${goHelper('write', f.ty)}(s, v.F${i})\n`;
        });
        if (c.fields.length) out += `    s.WriteByte(')')\n`;
      }
      const isRec = RECURSIVE_ADTS.has(tyName(t));
      const goGenArm = (c: CtorInfo, dExpr: string): string =>
        `${goCtorName(t, c.name)}{${c.fields.map((f) => `${goHelper('gen', f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'})`).join(', ')}}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        out += `  default: panic("invalid Bend value")\n  }\n}\n${gen} {\n  d := m\n  if d > 3 { d = 3 }\n  if d == 0 {\n    switch r.next() % ${base.length} {\n`;
        base.forEach((c, i) => {
          out += `    ${i === base.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, '0')}\n`;
        });
        out += `    }\n  }\n  switch r.next() % ${cs.length} {\n`;
        cs.forEach((c, i) => {
          out += `  ${i === cs.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, 'd - 1')}\n`;
        });
        out += '  }\n}\n';
      } else {
        out += `  default: panic("invalid Bend value")\n  }\n}\n${gen} {\n  switch r.next() % ${cs.length} {\n`;
        cs.forEach((c, i) => {
          out += `  ${i === cs.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, '3')}\n`;
        });
        out += '  }\n}\n';
      }
    }
  }
  return out;
}

function goShow(t: Ty, x: string): string {
  switch (t.k) {
    case 'nat':
      return `strconv.FormatUint(${x}, 10)`;
    case 'u32':
      return `strconv.FormatUint(uint64(${x}), 10)`;
    case 'bool':
      return `strconv.FormatBool(${x})`;
    default:
      return `display[${goTy(t)}](${x}, ${goHelper('write', t)})`;
  }
}

function goLaw(p: Program, law: Law, index: number, includeDefinedness: boolean): string {
  const params = law.params.map((x) => `${x.name} ${goTy(x.ty)}`);
  const args = law.params.map((x) => x.name);
  const name = goName('Law', law.name);
  let out = `\nfunc ${name}(${params.join(', ')}) (bool, string) {\n`;
  for (const h of law.hyps) {
    const atom = h.ty.k === 'nat' || h.ty.k === 'u32' || h.ty.k === 'bool';
    const a = goExpr(h.a);
    const b = goExpr(h.b);
    out += `  if ${atom ? a : goShow(h.ty, a)} != ${atom ? b : goShow(h.ty, b)} { return true, "vacuous" }\n`;
  }
  const atom = law.ty.k === 'nat' || law.ty.k === 'u32' || law.ty.k === 'bool';
  if (atom) out += `  a := ${goExpr(law.a)}\n  return a == ${goExpr(law.b)}, ${goShow(law.ty, 'a')}\n}\n`;
  else out += `  lhs := ${goShow(law.ty, goExpr(law.a))}\n  return lhs == ${goShow(law.ty, goExpr(law.b))}, lhs\n}\n`;
  const visit = ['kind string', 'index int', 'ok bool', 'lhs string', ...params].join(', ');
  out += `\nfunc ${goName('Drive', law.name)}(visit func(${visit})) {\n`;
  out += `  run := func(${['kind string', 'index int', ...params].join(', ')}) {\n    ok, lhs := ${name}(${args.join(', ')})\n    visit(${['kind', 'index', 'ok', 'lhs', ...args].join(', ')})\n  }\n`;
  (p.cases.get(law.name) ?? []).forEach((row, i) => {
    out += `  run(${['"law"', i, ...row.map((v) => goExpr(valExpr(v)))].join(', ')})\n`;
  });
  if (args.length > 0) out += `  r := rng(${seedOf(index)})\n`;
  const draws = law.params.map((x) => `${goHelper('gen', x.ty)}(&r, ${p.propLen})`);
  out += `  for i := 0; i < ${p.props}; i++ { run(${['"prop"', 'i', ...draws].join(', ')}) }\n}\n`;
  if (includeDefinedness) {
    const ignored = law.params.map((x) => `_ ${goTy(x.ty)}`);
    out += `\nfunc ${goName('Check', `${law.name}_definedness`)}() LawStats {\n  var s LawStats\n  ${goName('Drive', law.name)}(func(${['_ string', '_ int', 'ok bool', 'lhs string', ...ignored].join(', ')}) {\n    s.Total++\n    if !ok { s.Failed++; s.Tested++ } else if lhs == "vacuous" { s.Vacuous++ } else { s.Tested++ }\n  })\n  return s\n}\n`;
  }
  return out;
}

function emitGo(p: Program, module: string | null = null): string {
  const needBits =
    p.natOps.has('popcount') ||
    p.natOps.has('ctz_z0') ||
    p.natOps.has('ctz_z64') ||
    p.natOps.has('bit_len') ||
    p.natOps.has('log2') ||
    p.u32Ops.has('popcount') ||
    p.u32Ops.has('ctz') ||
    p.u32Ops.has('log2');
  let out = `// Code generated by bend-emit from a checked Bend book. DO NOT EDIT.\n${module ?? ''}package ${module === null ? 'main' : 'bendmodel'}\n`;
  const imports: string[] = [];
  if (needBits) imports.push('"math/bits"');
  if (p.laws.length > 0) {
    imports.push('"strconv"', '"strings"');
    if (module === null) imports.push('"fmt"', '"os"');
  }
  if (imports.length > 0) {
    out += `\nimport (\n${imports.map((imp) => `  ${imp}\n`).join('')})\n`;
  }
  out += `\n${goData(p)}`;
  if (p.laws.length > 0) out += goValues(p);
  if (module !== null && p.laws.length > 0) {
    out +=
      '\ntype LawStats struct { Total int; Tested int; Vacuous int; Failed int }\nfunc (s LawStats) IsVacuous() bool { return s.Total > 0 && s.Tested == 0 }\nfunc (s LawStats) Passed() bool { return s.Failed == 0 && !s.IsVacuous() }\n';
  }
  p.laws.forEach((l, i) => {
    out += goLaw(p, l, i, module !== null);
  });
  if (module !== null) return out;
  if (p.laws.length === 0) return `${out}\nfunc main() {}\n`;
  out +=
    '\nfunc main() {\n  allowVacuous := false\n  for _, arg := range os.Args[1:] { if arg == "--allow-vacuous" { allowVacuous = true } }\n  failed := false\n';
  for (const l of p.laws) {
    const params = l.params.map((x) => `${x.name} ${goTy(x.ty)}`);
    const show = l.params.map((x) => goShow(x.ty, x.name)).join(', ');
    out += `  {\n    total, tested, vacuous, lawFailed := 0, 0, 0, 0\n    ${goName('Drive', l.name)}(func(${['kind string', 'index int', 'ok bool', 'lhs string', ...params].join(', ')}) {\n      fmt.Printf("%s %s %d %t %s", kind, ${JSON.stringify(l.name)}, index, ok, lhs)\n      total++\n      if !ok { failed = true; lawFailed++; tested++; fmt.Print(" | args ", strings.Join([]string{${show}}, " ; ")) } else if lhs == "vacuous" { vacuous++ } else { tested++ }\n      fmt.Println()\n    })\n    fmt.Printf("definedness %s total=%d tested=%d vacuous=%d failed=%d\\n", ${JSON.stringify(l.name)}, total, tested, vacuous, lawFailed)\n    if !allowVacuous && total > 0 && tested == 0 { failed = true }\n  }\n`;
  }
  return `${out}  if failed { os.Exit(1) }\n}\n`;
}

// ---- package entry ------------------------------------------------------------

type Target =
  | { readonly kind: 'all'; readonly stem: string }
  | {
      readonly kind: 'rust-module' | 'ts-module' | 'sts-module' | 'go-module';
      readonly natRepr?: 'u32' | 'u64' | 'f64';
      readonly scriptcTypesImport?: string;
      readonly aspectsImport?: string;
      readonly modelName: string;
      readonly flags: readonly string[];
    }
  | {
      readonly kind: 'c-module';
      readonly modelName: string;
      readonly flags: readonly string[];
      readonly prefix?: string;
      readonly targetTriple?: string;
      readonly thinLto?: boolean;
      readonly arena?: boolean;
      readonly optLevel?: '0' | '1' | '2' | '3' | 's' | 'z';
    };

export type ClaimMode = 'claimed' | 'proven-kernel' | 'code-only';

export interface TargetManifestBinding {
  readonly kind: Target['kind'];
  readonly prefix?: string;
  readonly targetTriple?: string;
  readonly thinLto?: boolean;
  readonly arena?: boolean;
  readonly optLevel?: string;
  readonly cap: number;
  readonly listLength: number;
  readonly adtDepth: number;
  readonly properties: number;
  readonly propertyLength: number;
}

export interface RootManifestEntry {
  readonly name: string;
  readonly closureDigest: string;
  readonly coveredByLaws: readonly string[];
}

export interface ArtifactManifestEntry {
  readonly kind:
    | 'c-source'
    | 'c-header'
    | 'bitcode'
    | 'rust-module'
    | 'ts-module'
    | 'sts-module'
    | 'go-module'
    | 'rust'
    | 'goose'
    | 'go'
    | 'typescript'
    | 'runner';
  readonly file?: string;
  readonly digest: string;
}

export interface LawManifestEntry {
  readonly name: string;
  readonly proven: boolean;
  readonly digest: string;
  readonly closureDigest: string;
  readonly params: readonly { readonly name: string; readonly type: string }[];
  readonly hypsCount: number;
  readonly corpusCount: number;
  readonly propsCount: number;
  readonly reachedFns: readonly string[];
  readonly coveredRoots: readonly string[];
}

export interface MachineSpec {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly input: string;
  readonly handled?: string;
}

export interface MachineManifestEntry {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly stateType: string;
  readonly inputType: string;
  readonly handled: string | null;
  readonly inputCount: number;
}

export interface NegativeCounterexampleResult {
  readonly file: string;
  readonly digest: string;
  readonly rejectedDef: string;
  readonly diagnostic: string;
}

export interface NegativeCheckEntry {
  readonly kind: 'falsified-law' | 'counterexample-book';
  readonly name: string;
  readonly rejectedDef: string;
  readonly digest: string;
  readonly passed: true;
}

export interface EmitManifest {
  readonly modelName: string;
  readonly bendRevision: string;
  readonly hashAlgorithm: 'blake3';
  readonly claimMode: ClaimMode;
  readonly closureDigest: string;
  readonly target: TargetManifestBinding;
  readonly roots: readonly RootManifestEntry[];
  readonly laws: readonly LawManifestEntry[];
  readonly negativeChecks: readonly NegativeCheckEntry[];
  readonly machines: readonly MachineManifestEntry[];
  readonly artifacts: readonly ArtifactManifestEntry[];
}

export interface EmitOptions {
  readonly target: Target;
  readonly modelName?: string;
  readonly functions?: readonly string[];
  readonly laws?: readonly string[];
  readonly claimMode?: ClaimMode;
  readonly counterexamples?: readonly NegativeCounterexampleResult[];
  readonly machines?: readonly MachineSpec[];
  readonly cap?: number;
  readonly listLength?: number;
  readonly adtDepth?: number;
  readonly properties?: number;
  readonly propertyLength?: number;
  readonly noCorpus?: readonly string[];
}

export type Emission = {
  readonly functions: number;
  readonly laws: number;
  readonly manifest: EmitManifest;
} & (
  | { readonly kind: 'module'; readonly source: string }
  | {
      readonly kind: 'c-module';
      readonly source: string;
      readonly header: string;
      readonly prefix: string;
      readonly exportedFunctions: readonly string[];
    }
  | {
      readonly kind: 'all';
      readonly rust: string;
      readonly goose: string;
      readonly go: string;
      readonly typescript: string;
      readonly runner: string;
      readonly cases: number;
      readonly properties: number;
    }
);

export interface CheckedBendBook {
  /** Emit from the checked book without writing files or reading process arguments. */
  emit(options: EmitOptions): Emission;
  /** Generate proof skeletons for unfilled or single-hole laws and proof lemmas in dependency order. */
  skeleton(options?: SkeletonOptions): SkeletonResult;
}

function exprDirectCalls(e: Expr): string[] {
  return [...(e.k === 'call' ? [e.f] : []), ...children(e).flatMap(exprDirectCalls)];
}

function lawReachedFns(law: Law, fns: ReadonlyMap<string, Fn>): string[] {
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

function checkIdCollisions(
  fns: readonly Fn[],
  laws: readonly Law[],
  adts: readonly AdtTy[],
  targetKind: Target['kind'],
): void {
  const fnIds = new Map<string, string>();
  for (const f of fns) {
    const emitted = id(f.name);
    const prev = fnIds.get(emitted);
    if (prev !== undefined && prev !== f.name) {
      refuse(`emitted identifier collision: ${prev} and ${f.name} both map to ${emitted}`);
    }
    fnIds.set(emitted, f.name);
  }
  const lawIds = new Map<string, string>();
  const lawUpperIds = new Map<string, string>();
  const checkUpper = targetKind === 'rust-module' || targetKind === 'ts-module';
  for (const l of laws) {
    const emitted = id(l.name);
    const prev = lawIds.get(emitted);
    if (prev !== undefined && prev !== l.name) {
      refuse(`emitted law identifier collision: ${prev} and ${l.name} both map to law_${emitted}`);
    }
    lawIds.set(emitted, l.name);
    if (checkUpper) {
      const upper = emitted.toUpperCase();
      const prevUpper = lawUpperIds.get(upper);
      if (prevUpper !== undefined && prevUpper !== l.name) {
        refuse(`emitted law constant collision: ${prevUpper} and ${l.name} both map to SEED_${upper}`);
      }
      lawUpperIds.set(upper, l.name);
    }
  }
  for (const a of adts) {
    const an = tyName(a);
    const ctorIds = new Map<string, string>();
    for (const c of adtCtors(a)) {
      const emitted = id(c.name);
      const prev = ctorIds.get(emitted);
      if (prev !== undefined && prev !== c.name) {
        refuse(`emitted constructor identifier collision on ${an}: ${prev} and ${c.name} both map to ${emitted}`);
      }
      ctorIds.set(emitted, c.name);
    }
  }
}

function emitBook({
  target,
  modelName,
  functions = [],
  laws: names = [],
  claimMode,
  counterexamples = [],
  machines: machineSpecs = [],
  cap = 400,
  properties = 200,
  propertyLength = 12,
  noCorpus = [],
}: EmitOptions): Emission {
  if (claimMode === 'code-only' && names.length > 0) {
    refuse('--code-only cannot be combined with --laws');
  }
  if (claimMode === 'claimed' && names.length === 0) {
    refuse('--require-laws requires at least one proven law (--laws)');
  }
  if (claimMode === 'proven-kernel' && names.length === 0) {
    refuse('--proven-kernel requires at least one proven law (--laws)');
  }
  if (claimMode === 'proven-kernel' && functions.length === 0) {
    refuse('--proven-kernel requires at least one exported function (--fns)');
  }
  if (machineSpecs.length > 0 && target.kind !== 'ts-module') {
    refuse(`machines are only supported for ts-module, not ${target.kind}`);
  }
  const seenMachineNames = new Set<string>();
  const machineFns: string[] = [];
  for (const m of machineSpecs) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(m.name)) {
      refuse(`machine name ${JSON.stringify(m.name)} is not a valid identifier`);
    }
    if (seenMachineNames.has(m.name)) {
      refuse(`duplicate machine name ${m.name}`);
    }
    seenMachineNames.add(m.name);
    machineFns.push(m.init, m.step);
    if (m.handled !== undefined) machineFns.push(m.handled);
  }
  const laws = names.map(compileLaw);
  // close the set of defs the laws, machines and requested functions reach
  const todo = [...functions, ...machineFns, ...USED];
  const fns = new Map<string, Fn>();
  while (todo.length) {
    const k = todo.pop();
    if (k === undefined || fns.has(k) || INTRINSIC.has(k)) continue;
    fns.set(k, compileFn(k));
    for (const u of USED) if (!fns.has(u)) todo.push(u);
  }
  verifyUsedBaseNatIntrinsics();
  verifyUsedBaseU32Intrinsics();
  // callee before caller, so Goose and readers see definitions in order
  const order: Fn[] = [];
  const seen = new Set<string>();
  const visit = (k: string): void => {
    if (seen.has(k)) return;
    seen.add(k);
    const f = fns.get(k);
    if (f === undefined) return;
    for (const c of calls(f.body)) if (c !== k) visit(c);
    order.push(f);
  };
  for (const k of fns.keys()) visit(k);
  const lowered = lower(order);
  const loweredMap = new Map(lowered.map((f) => [f.name, f]));
  const types = collectTypes({ fns: lowered, laws, cases: new Map() });
  checkIdCollisions(lowered, laws, types.adts, target.kind);
  RECURSIVE_ADTS = computeRecursiveAdts(types.adts);
  USER_FN_IDS = new Set(lowered.map((f) => id(f.name)));
  const machines: CompiledMachine[] = machineSpecs.map((m) => {
    const initFn = loweredMap.get(m.init);
    if (initFn === undefined) refuse(`machine ${m.name}: init function ${m.init} not found`);
    if (initFn.params.length !== 0) {
      refuse(`machine ${m.name}: init function ${m.init} must take 0 parameters, got ${initFn.params.length}`);
    }
    const stepFn = loweredMap.get(m.step);
    if (stepFn === undefined) refuse(`machine ${m.name}: step function ${m.step} not found`);
    const [pState, pInput] = stepFn.params;
    if (stepFn.params.length !== 2 || pState === undefined || pInput === undefined) {
      refuse(`machine ${m.name}: step function ${m.step} must take 2 parameters, got ${stepFn.params.length}`);
    }
    const stateTy = initFn.ret;
    if (tyName(pState.ty) !== tyName(stateTy) || tyName(stepFn.ret) !== tyName(stateTy)) {
      refuse(
        `machine ${m.name}: step function ${m.step} must map (${tyName(stateTy)}, ${tyName(pInput.ty)}) -> ${tyName(stateTy)}, got (${tyName(pState.ty)}, ${tyName(pInput.ty)}) -> ${tyName(stepFn.ret)}`,
      );
    }
    const inputTy = pInput.ty;
    if (tyName(inputTy) !== m.input) {
      refuse(`machine ${m.name}: input type ${m.input} does not match step parameter type ${tyName(inputTy)}`);
    }
    let handledFn: Fn | null = null;
    if (m.handled !== undefined) {
      const found = loweredMap.get(m.handled);
      if (found === undefined) refuse(`machine ${m.name}: handled function ${m.handled} not found`);
      const [hState, hInput] = found.params;
      if (
        found.params.length !== 2 ||
        hState === undefined ||
        hInput === undefined ||
        tyName(hState.ty) !== tyName(stateTy) ||
        tyName(hInput.ty) !== tyName(inputTy) ||
        found.ret.k !== 'bool'
      ) {
        refuse(
          `machine ${m.name}: handled function ${m.handled} must have signature (${tyName(stateTy)}, ${tyName(inputTy)}) -> Bool`,
        );
      }
      handledFn = found;
    }
    const inputs = enumerate(inputTy, 0);
    if (inputs.length === 0) {
      refuse(`machine ${m.name}: input type ${tyName(inputTy)} enumerated 0 values`);
    }
    if (inputs.length > cap) {
      refuse(`machine ${m.name}: enumerated ${inputs.length} inputs for ${tyName(inputTy)}, exceeding --cap ${cap}`);
    }
    return { name: m.name, init: initFn, step: stepFn, handled: handledFn, stateTy, inputTy, inputs };
  });
  // A law whose arguments are structured data the driver builds itself lists no enumerated rows.
  const skipAllCorpus = noCorpus.includes('*') || (noCorpus.includes('all') && !laws.some((l) => l.name === 'all'));
  const cases = new Map(
    laws.map((l) => [l.name, skipAllCorpus || noCorpus.includes(l.name) ? [] : corpus(l.params, cap)]),
  );
  const base = { fns: lowered, laws, cases };
  const prog: Program = {
    ...base,
    machines,
    ...types,
    props: properties,
    propLen: propertyLength,
    natOps: collectNatOps(base),
    u32Ops: collectU32Ops(base),
  };

  // Compute canonical implementation closure digests once across all selected roots, laws, and machines.
  const selectedRoots = [...new Set(functions)].sort();
  const selectedRootSet = new Set(selectedRoots);
  const closureSeedDefs = [...new Set([...selectedRoots, ...machineFns, ...order.map((f) => f.name)])];
  const closureDigests = computeClosureDigests(
    closureSeedDefs,
    laws.map((l) => l.name),
  );

  const lawEntries: LawManifestEntry[] = laws.map((l) => {
    const reachedFns = lawReachedFns(l, fns);
    const coveredRoots = selectedRoots.length > 0 ? reachedFns.filter((fn) => selectedRootSet.has(fn)) : reachedFns;
    return {
      name: l.name,
      proven: l.proven,
      digest: l.digest,
      closureDigest: closureDigests.lawClosureDigest(l.name),
      params: l.params.map((p) => ({ name: p.rawName, type: tyName(p.ty) })),
      hypsCount: l.hyps.length,
      corpusCount: (cases.get(l.name) ?? []).length,
      propsCount: properties,
      reachedFns,
      coveredRoots,
    };
  });

  const provenLawsByRoot = new Map<string, string[]>();
  for (const r of selectedRoots) provenLawsByRoot.set(r, []);
  for (const l of lawEntries) {
    if (!l.proven) continue;
    for (const r of l.coveredRoots) {
      const list = provenLawsByRoot.get(r);
      if (list !== undefined) list.push(l.name);
    }
  }
  const rootEntries: RootManifestEntry[] = selectedRoots.map((r) => ({
    name: r,
    closureDigest: closureDigests.rootClosureDigest(r),
    coveredByLaws: [...(provenLawsByRoot.get(r) ?? [])].sort(),
  }));

  if (claimMode === 'claimed' || claimMode === 'proven-kernel') {
    const flagName = claimMode === 'proven-kernel' ? '--proven-kernel' : '--require-laws';
    const unproven = lawEntries.filter((l) => !l.proven).map((l) => l.name);
    if (unproven.length > 0) {
      refuse(`${flagName} refuses unproven law(s): ${unproven.join(', ')}`);
    }
    const uncovered = rootEntries.filter((r) => r.coveredByLaws.length === 0).map((r) => r.name);
    if (uncovered.length > 0) {
      refuse(`${flagName} refuses selected root function(s) not covered by any proven law: ${uncovered.join(', ')}`);
    }
  }

  const negativeChecks: NegativeCheckEntry[] = [];
  if (claimMode === 'proven-kernel') {
    for (const l of laws) {
      negativeChecks.push(verifyFalsifiedLaw(BOOK, l));
    }
  }
  for (const ce of counterexamples) {
    negativeChecks.push({
      kind: 'counterexample-book',
      name: basename(ce.file),
      rejectedDef: ce.rejectedDef,
      digest: ce.digest,
      passed: true,
    });
  }

  const allProven = lawEntries.length > 0 && lawEntries.every((l) => l.proven);
  const allRootsCovered = rootEntries.every((r) => r.coveredByLaws.length > 0);
  const resolvedClaimMode: ClaimMode =
    claimMode === 'code-only'
      ? 'code-only'
      : claimMode === 'proven-kernel'
        ? 'proven-kernel'
        : claimMode === 'claimed'
          ? 'claimed'
          : allProven && allRootsCovered
            ? 'claimed'
            : 'code-only';

  const emissionClosureDigest = blake3Hex(
    JSON.stringify([
      'EmitClosure',
      rootEntries.map((r) => [r.name, r.closureDigest]),
      [...lawEntries].sort((a, b) => a.name.localeCompare(b.name)).map((l) => [l.name, l.proven, l.closureDigest]),
      [...machines]
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((m) => [
          m.name,
          closureDigests.rootClosureDigest(m.init.name),
          closureDigests.rootClosureDigest(m.step.name),
          m.handled !== null ? closureDigests.rootClosureDigest(m.handled.name) : null,
        ]),
    ]),
  );

  const resolvedModelName = modelName ?? (target.kind === 'all' ? `${target.stem}.bend` : target.modelName);
  const resolvedCPrefix =
    target.kind === 'c-module' ? resolveCPrefix(target.prefix, target.modelName, refuse) : undefined;
  const targetBinding: TargetManifestBinding = {
    kind: target.kind,
    ...(resolvedCPrefix !== undefined ? { prefix: resolvedCPrefix } : {}),
    ...(target.kind === 'c-module' && target.targetTriple !== undefined && target.targetTriple !== ''
      ? { targetTriple: target.targetTriple }
      : {}),
    ...(target.kind === 'c-module' && target.thinLto ? { thinLto: true } : {}),
    ...(target.kind === 'c-module' && target.arena ? { arena: true } : {}),
    ...(target.kind === 'c-module' && target.optLevel !== undefined ? { optLevel: target.optLevel } : {}),
    cap,
    listLength: LIST_LEN,
    adtDepth: ADT_DEPTH,
    properties,
    propertyLength,
  };
  const machineEntries: MachineManifestEntry[] = machines.map((m) => ({
    name: m.name,
    init: m.init.name,
    step: m.step.name,
    stateType: tyName(m.stateTy),
    inputType: tyName(m.inputTy),
    handled: m.handled?.name ?? null,
    inputCount: m.inputs.length,
  }));
  const buildManifest = (artifacts: readonly ArtifactManifestEntry[]): EmitManifest => ({
    modelName: resolvedModelName,
    bendRevision: BEND_REVISION,
    hashAlgorithm: 'blake3',
    claimMode: resolvedClaimMode,
    closureDigest: emissionClosureDigest,
    target: targetBinding,
    roots: rootEntries,
    laws: lawEntries,
    negativeChecks,
    machines: machineEntries,
    artifacts,
  });

  if (target.kind === 'all') {
    const rust = emitRust(prog);
    const goose = emitGoose(prog);
    const go = emitGo(prog);
    const typescript = emitTs(prog);
    const runner = emitRunner(target.stem, prog);
    const manifest = buildManifest([
      { kind: 'rust', file: `${target.stem}.rs`, digest: blake3Hex(rust) },
      { kind: 'goose', file: `${target.stem}.goose`, digest: blake3Hex(goose) },
      { kind: 'go', file: `${target.stem}.go`, digest: blake3Hex(go) },
      { kind: 'typescript', file: `${target.stem}.ts`, digest: blake3Hex(typescript) },
      { kind: 'runner', file: `run_${target.stem}.ts`, digest: blake3Hex(runner) },
    ]);
    return {
      kind: 'all',
      functions: order.length,
      laws: laws.length,
      manifest,
      rust,
      goose,
      go,
      typescript,
      runner,
      cases: [...cases.values()].reduce((n, c) => n + c.length, 0),
      properties,
    };
  }
  const emittedBy = `Emitted by: bend-emit ${target.flags.join(' ')}\n`;
  if (target.kind === 'c-module') {
    if (functions.length === 0) {
      refuse('C11 target requires at least one exported function (--fns)');
    }
    const cExported = new Set<string>();
    const cReachable = new Set<string>();
    const cTodo: string[] = [];
    for (const fnName of functions) {
      if (INTRINSIC.has(fnName)) {
        refuse(`C11 target cannot export intrinsic ${fnName} directly (wrap it in a def)`);
      }
      if (!loweredMap.has(fnName)) {
        refuse(`C11 target: function ${fnName} not found`);
      }
      cExported.add(fnName);
      if (!cReachable.has(fnName)) {
        cReachable.add(fnName);
        cTodo.push(fnName);
      }
    }
    while (cTodo.length > 0) {
      const k = cTodo.pop();
      if (k === undefined) continue;
      const f = loweredMap.get(k);
      if (f === undefined) continue;
      for (const callee of calls(f.body)) {
        if (!cReachable.has(callee) && loweredMap.has(callee)) {
          cReachable.add(callee);
          cTodo.push(callee);
        }
      }
    }
    const cFns = lowered.filter((f) => cReachable.has(f.name));
    const cTypes = collectTypes({ fns: cFns, laws: [], cases: new Map() });
    const cRecursiveAdts = computeRecursiveAdts(cTypes.adts);
    const cNatOps = collectNatOps({ fns: cFns, laws: [] });
    const cU32Ops = collectU32Ops({ fns: cFns, laws: [] });
    const prefix = resolvedCPrefix ?? resolveCPrefix(target.prefix, target.modelName, refuse);
    const cResult = emitC11({
      prefix,
      modelName: target.modelName,
      emittedBy,
      ...(target.arena ? { arena: true } : {}),
      closureDigest: emissionClosureDigest,
      provenLaws: lawEntries.filter((l) => l.proven).map((l) => l.name),
      fns: cFns,
      exportedNames: cExported,
      adts: cTypes.adts,
      adtCtors,
      recursiveAdts: cRecursiveAdts,
      lists: cTypes.lists,
      natOps: cNatOps,
      u32Ops: cU32Ops,
      id,
      tyName,
      showRawTy,
      refuse,
    });
    const manifest = buildManifest([
      { kind: 'c-source', digest: blake3Hex(cResult.source) },
      { kind: 'c-header', digest: blake3Hex(cResult.header) },
    ]);
    return {
      kind: 'c-module',
      functions: cFns.length,
      laws: laws.length,
      manifest,
      ...cResult,
    };
  }
  const model = `Model: ${target.modelName}, checked by bend2 before emission.\n`;
  const selectKernelClosure = (
    targetLabel: string,
  ): {
    fns: Fn[];
    exported: Set<string>;
    types: ReturnType<typeof collectTypes>;
    natOps: Set<NatBinOp | NatUnOp>;
    u32Ops: Set<U32Op>;
  } => {
    if (functions.length === 0) {
      refuse(`${targetLabel} requires at least one exported function (--fns)`);
    }
    const exported = new Set<string>();
    const reachable = new Set<string>();
    const q: string[] = [];
    for (const fnName of functions) {
      if (INTRINSIC.has(fnName)) {
        refuse(`${targetLabel} cannot export intrinsic ${fnName} directly (wrap it in a def)`);
      }
      if (!loweredMap.has(fnName)) {
        refuse(`${targetLabel}: function ${fnName} not found`);
      }
      exported.add(fnName);
      if (!reachable.has(fnName)) {
        reachable.add(fnName);
        q.push(fnName);
      }
    }
    const supportsRecTrmc =
      target.kind === 'sts-module' || target.kind === 'ts-module' || target.kind === 'rust-module';
    const runtimeCallsOf = (fnItem: Fn): Set<string> => {
      if (
        !supportsRecTrmc ||
        (fnItem.recordTrmc === undefined && fnItem.optionTrmc === undefined && fnItem.rightFold === undefined)
      ) {
        return new Set(calls(fnItem.body));
      }
      const acc = new Set<string>();
      const walkE = (e: Expr): void => {
        if (e.k === 'call') acc.add(e.f);
        for (const ch of children(e)) walkE(ch);
      };
      const walkS = (st: Stmt): void => {
        if (fnItem.recordTrmc !== undefined) {
          const step = matchRecordTrmcStmt(st, fnItem.name, fnItem.recordTrmc);
          if (step !== null) {
            for (const u of step.updates) {
              if (u.k === 'cons') walkE(u.elem);
              else if (u.k === 'add') walkE(u.delta);
            }
            for (const arg of step.selfArgs) walkE(arg);
            return;
          }
        }
        if (st.k === 'ret') {
          if (fnItem.optionTrmc !== undefined) {
            const step = matchOptionTrmcStep(st.e, fnItem.name, fnItem.optionTrmc);
            if (step !== null) {
              walkE(step.elem);
              for (const arg of step.selfArgs) walkE(arg);
              return;
            }
          }
          if (fnItem.rightFold !== undefined) {
            const step = matchRightFoldStep(st.e, fnItem.name, fnItem.rightFold);
            if (step !== null) {
              if (fnItem.rightFold.k === 'call') acc.add(fnItem.rightFold.stepFn);
              for (const ce of step.capturedExprs) walkE(ce);
              for (const arg of step.selfArgs) walkE(arg);
              return;
            }
          }
          walkE(st.e);
        } else if (st.k === 'let') {
          walkE(st.e);
          walkS(st.body);
        } else if (st.k === 'match') {
          for (const a of st.arms) walkS(a.body);
          if (st.dflt !== null) walkS(st.dflt);
        }
      };
      walkS(fnItem.body);
      return acc;
    };
    while (q.length > 0) {
      const k = q.pop();
      if (k === undefined) continue;
      const f = loweredMap.get(k);
      if (f === undefined) continue;
      for (const callee of runtimeCallsOf(f)) {
        if (!reachable.has(callee) && loweredMap.has(callee)) {
          reachable.add(callee);
          q.push(callee);
        }
      }
    }
    const kFns = lowered.filter((f) => reachable.has(f.name));
    const kTypes = collectTypes({ fns: kFns, laws: [], cases: new Map() });
    const kNatOps = collectNatOps({ fns: kFns, laws: [] });
    const kU32Ops = collectU32Ops({ fns: kFns, laws: [] });
    return { fns: kFns, exported, types: kTypes, natOps: kNatOps, u32Ops: kU32Ops };
  };

  if (target.kind === 'sts-module' || (target.kind === 'ts-module' && claimMode === 'proven-kernel')) {
    const targetLabel = target.kind === 'sts-module' ? 'STS target' : 'ts-module (--proven-kernel)';
    const k = selectKernelClosure(targetLabel);
    const source = emitSts(
      { fns: k.fns, adts: k.types.adts, lists: k.types.lists, natOps: k.natOps, u32Ops: k.u32Ops },
      {
        targetLabel: target.kind,
        modelName: resolvedModelName,
        emittedBy,
        closureDigest: emissionClosureDigest,
        provenLaws: lawEntries.filter((l) => l.proven).map((l) => l.name),
        negativeChecks: negativeChecks.map((c) => `${c.kind}:${c.rejectedDef}`),
        exportedNames: k.exported,
        natRepr: target.natRepr ?? 'f64',
        ...(target.scriptcTypesImport !== undefined ? { scriptcTypesImport: target.scriptcTypesImport } : {}),
        ...(target.aspectsImport !== undefined ? { aspectsImport: target.aspectsImport } : {}),
      },
    );
    const manifest = buildManifest([{ kind: target.kind, digest: blake3Hex(source) }]);
    return { kind: 'module', functions: k.fns.length, laws: laws.length, manifest, source };
  }

  const kernelOnly = claimMode === 'proven-kernel';
  const emitProg: Program = kernelOnly
    ? (() => {
        const k = selectKernelClosure(target.kind);
        return {
          ...prog,
          fns: k.fns,
          laws: [],
          cases: new Map(),
          machines: [],
          adts: k.types.adts,
          lists: k.types.lists,
          hasU32: k.types.hasU32,
          natOps: k.natOps,
          u32Ops: k.u32Ops,
        };
      })()
    : prog;

  if (target.kind === 'go-module') {
    const source = emitGo(emitProg, `// ${model}// ${emittedBy}`);
    const manifest = buildManifest([{ kind: 'go-module', digest: blake3Hex(source) }]);
    return { kind: 'module', functions: emitProg.fns.length, laws: laws.length, manifest, source };
  }
  const source =
    target.kind === 'rust-module'
      ? emitRust(emitProg, `//! ${model}//! ${emittedBy}`)
      : emitTs(
          emitProg,
          `/* eslint-disable -- generated by bend-emit from a book bend2 checked; the repository lints its drivers, not the emitter's code */\n// ${model}// ${emittedBy}`,
        );
  const manifest = buildManifest([{ kind: target.kind, digest: blake3Hex(source) }]);
  return { kind: 'module', functions: emitProg.fns.length, laws: laws.length, manifest, source };
}

// The generated runner: builds each target (its own step; a check never builds),
// runs the drivers, and reports by law: pass counts per target, vacuity counts,
// and the first case where the targets disagree or a law fails, with its counterexample.
function emitRunner(stem: string, p: Program): string {
  const laws = p.laws.map((l) => ({ name: l.name, cases: p.cases.get(l.name)?.length ?? 0, proven: l.proven }));
  return `// GENERATED by bend-emit. Compare the checked laws on Rust, Goose, Go and TypeScript.
import { spawnSync } from "node:child_process";
const here = import.meta.dir;
const sh = (cmd: string, args: string[]) => {
  const t0 = performance.now();
  const r = spawnSync(cmd, args, { cwd: here, encoding: "utf8", maxBuffer: 1 << 28 });
  return { code: r.status ?? -1, out: r.stdout ?? "", err: r.error?.message ?? r.stderr ?? "", ms: performance.now() - t0 };
};
const build = process.argv.includes("--build");
const allowVacuous = process.argv.includes("--allow-vacuous");
const extra = allowVacuous ? ["--allow-vacuous"] : [];
if (build) {
  const rs = sh("rustc", ["-C", "opt-level=1", "--edition", "2021", "${stem}.rs", "-o", "${stem}_rs"]);
  if (rs.code !== 0) { console.error(rs.err); process.exit(2); }
  const gs = sh(process.env.GOOSE ?? "goose", ["build", "${stem}.goose"]);
  if (gs.code !== 0) { console.error(gs.err + gs.out); process.exit(2); }
  const go = sh("go", ["build", "-o", "${stem}_go", "${stem}.go"]);
  if (go.code !== 0) { console.error(go.err); process.exit(2); }
}
const runs = {
  rust: sh("./${stem}_rs", extra),
  goose: sh("./${stem}", []),
  go: sh("./${stem}_go", extra),
  ts: sh("bun", ["${stem}.ts", ...extra]),
};
type Row = { law: string; i: string; ok: string; v: string; args: string; kind: string };
const parse = (out: string): Row[] => out.split("\\n").filter((l) => l.startsWith("law ") || l.startsWith("prop ")).map((l) => {
  const [kind = "", law = "", i = "", ok = "", ...rest] = l.split(" ");
  const [v = "", args = ""] = rest.join(" ").split(" | args ");
  return { kind, law, i, ok, v, args };
});
const targets = ["rust", "goose", "go", "ts"] as const;
const rows = { rust: parse(runs.rust.out), goose: parse(runs.goose.out), go: parse(runs.go.out), ts: parse(runs.ts.out) };
const laws: { name: string; cases: number; proven: boolean }[] = ${JSON.stringify(laws)};
const isLawVacuous = (xs: Row[]): boolean => xs.length > 0 && xs.every((r) => r.ok === "true" && r.v === "vacuous");
let bad = 0;
for (const t of targets) {
  const anyVac = laws.some((l) => isLawVacuous(rows[t].filter((r) => r.law === l.name)));
  const vacFail = anyVac && (t === "goose" || !allowVacuous);
  const code = rows[t].some((r) => r.ok === "false") || vacFail ? 1 : 0;
  if (runs[t].code !== code || rows[t].length !== ${laws.reduce((n, l) => n + l.cases + p.props, 0)}) {
    console.error(t + ": unexpected exit or row count", runs[t].code, rows[t].length, runs[t].err);
    process.exit(2);
  }
}
for (const { name: law, cases, proven } of laws) {
  const per = targets.map((t) => rows[t].filter((r) => r.law === law));
  const ts = rows.ts.filter((r) => r.law === law);
  let disagree = -1;
  for (let k = 0; k < Math.max(cases + ${p.props}, ...per.map((xs) => xs.length)); k++) {
    const ref = ts[k];
    const kind = k < cases ? "law" : "prop";
    const i = String(k < cases ? k : k - cases);
    if (!ref || (ref.ok !== "true" && ref.ok !== "false") || per.some((xs, t) => {
      const r = xs[k];
      return !r || r.kind !== kind || r.i !== i || r.ok !== ref.ok || r.v !== ref.v
        || (targets[t] === "go" && r.args !== ref.args);
    })) { disagree = k; break; }
  }
  const fail = ts.find((r) => r.ok !== "true");
  const vacuous = ts.filter((r) => r.ok === "true" && r.v === "vacuous").length;
  const tested = ts.length - vacuous;
  const counts = per.map((xs, i) => targets[i] + " " + xs.filter((r) => r.ok === "true").length + "/" + xs.length);
  const vacFail = !allowVacuous && ts.length > 0 && tested === 0;
  const verdict = disagree < 0 && !fail && !vacFail ? "PASS" : vacFail && disagree < 0 && !fail ? "VACUOUS" : "FAIL";
  if (verdict !== "PASS") bad++;
  console.log(verdict + " " + law + " [" + (proven ? "proven" : "open") + "]: " + counts.join("  ") + "  tested=" + tested + " vacuous=" + vacuous + "  targets " + (disagree < 0 ? "agree" : "DISAGREE at row " + disagree));
  if (fail !== undefined) console.log(\`  counterexample (\${fail.kind} \${fail.i}): args \${fail.args}  lhs = \${fail.v}\`);
  if (disagree >= 0) for (const [i, xs] of per.entries()) console.log("  " + targets[i] + ": " + JSON.stringify(xs[disagree] ?? "missing"));
}
console.log("runtime ms: " + targets.map((t) => t + " " + runs[t].ms.toFixed(0)).join("  "));
process.exit(bad === 0 ? 0 : 1);
`;
}

function calls(s: Stmt): string[] {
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

function isBendErr(err: unknown): err is Bend.Err {
  return (
    typeof err === 'object' &&
    err !== null &&
    '$' in err &&
    err.$ === 'Err' &&
    'bok' in err &&
    'exp' in err &&
    'ctx' in err
  );
}

function formatBendError(err: unknown): unknown {
  return isBendErr(err) ? new Error(Bend.err_show(err)) : err;
}

function falsifyLawType(book: Bend.Book, tel: H): H {
  const t = Bend.term_force(tel);
  if (t.$ === 'All') {
    return Bend.All(t.q, t.k, t.i, t.A, (x) => falsifyLawType(book, t.B(x)), t.s);
  }
  if (t.$ === 'Eql') {
    const eqTy = Bend.term_wnf(book, t.T);
    if (eqTy.$ === 'ADT' && eqTy.k === 'Bool' && 'Bool.not' in book.tlds) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('Bool.not'), t.b), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'Nat') {
      return Bend.Eql(t.a, Bend.Ctr('Succ', [t.b]), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'U32' && 'U32.inc' in book.tlds) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('U32.inc'), t.b), t.T, t.s);
    }
    return Bend.ADT('Empty', [], t.s);
  }
  if (t.$ === 'App' && 'Bool.not' in book.tlds) {
    const [head, args] = Bend.term_unapply(t);
    const h = Bend.term_force(head);
    if (h.$ === 'Ref' && args.length === 1 && args[0] !== undefined) {
      return Bend.App(head, Bend.App(Bend.Ref('Bool.not'), args[0]), t.s);
    }
  }
  return Bend.ADT('Empty', [], t.s);
}

function verifyFalsifiedLaw(book: Bend.Book, law: Law): NegativeCheckEntry {
  const orig = book.tlds[law.name];
  if (orig === undefined || orig.$ !== 'Def' || orig.v === null) {
    refuse(`--proven-kernel cannot run negative counterexample check on unproven law ${law.name}`);
  }
  const falsifiedT = falsifyLawType(book, orig.T);
  const scratchTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(book.tlds)) {
    const entry = book.tlds[key];
    if (entry !== undefined) scratchTlds[key] = entry;
  }
  const falsifiedDef: Bend.Def = { ...orig, T: falsifiedT };
  scratchTlds[law.name] = { ...falsifiedDef, v: null };
  const scratchTmps: Record<string, Map<string, string>> = Object.create(null);
  const scratch: Bend.Book = {
    tlds: scratchTlds,
    ctrs: book.ctrs,
    order: book.order,
    tmps: scratchTmps,
    hols: 0,
  };
  try {
    Bend.term_check(
      scratch,
      { t: Bend.Ref(law.name), n: 0, def: law.name, qs: [], u: orig.u },
      falsifiedT,
      Bend.None(),
      Bend.Typ(Bend.Qua(Bend.Lone())),
      Bend.ctx_nil(),
      0,
    );
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample type construction failed for law ${law.name}:\n${msg}`);
  }
  let rejected = false;
  try {
    Bend.def_check(scratch, law.name, falsifiedDef);
  } catch (err) {
    if (!isBendErr(err)) throw err;
    rejected = true;
  }
  if (!rejected) {
    refuse(
      `--proven-kernel negative counterexample check failed for law ${law.name}: falsified claim unexpectedly passed Bend2 verification (law may be vacuous)`,
    );
  }
  return {
    kind: 'falsified-law',
    name: law.name,
    rejectedDef: law.name,
    digest: law.digest,
    passed: true,
  };
}

/**
 * Verify that a negative counterexample Bend book parses, validates its imports and root claim signatures,
 * and fails Bend2 proof checking cleanly on at least one well-typed root proof attempt.
 */
export async function verifyNegativeCounterexample(file: string): Promise<NegativeCounterexampleResult> {
  let rawSource: string;
  try {
    rawSource = readFileSync(file, 'utf8');
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    refuse(`negative counterexample file could not be read (${file}): ${msg}`);
  }
  const digest = blake3Hex(rawSource);
  const book = Bend.book_nil();
  let rootStart: number;
  try {
    rootStart = await Bend.book_load(book, file, '', new Map());
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample ${file} failed to parse/load:\n${msg}`);
  }
  const rootOrder = book.order.slice(rootStart);
  if (rootOrder.length === 0) {
    refuse(`negative counterexample ${file} declares no definitions to falsify`);
  }

  const allTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(book.tlds)) {
    const entry = book.tlds[key];
    if (entry !== undefined) allTlds[key] = entry;
  }
  const rootKeys = new Set(rootOrder);
  const importTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(allTlds)) {
    if (rootKeys.has(key)) continue;
    const entry = allTlds[key];
    if (entry !== undefined) importTlds[key] = entry;
  }
  const importTmps: Record<string, Map<string, string>> = Object.create(null);
  const importBook: Bend.Book = {
    tlds: importTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importTmps,
    hols: 0,
  };
  try {
    Bend.book_valid(importBook, 0);
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample ${file} failed while checking imported dependencies:\n${msg}`);
  }

  const last = new Map<string, number>();
  for (let i = 0; i < book.order.length; i++) {
    const key = book.order[i];
    if (key !== undefined) last.set(key, i);
  }
  const checkTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(importBook.tlds)) {
    const entry = importBook.tlds[key];
    if (entry !== undefined) checkTlds[key] = entry;
  }
  for (const key of Object.keys(allTlds)) {
    if (key in checkTlds) continue;
    const entry = allTlds[key];
    if (entry === undefined) continue;
    checkTlds[key] = last.has(key) && entry.$ === 'Def' ? { ...entry, v: null } : entry;
  }
  const checkBook: Bend.Book = {
    tlds: checkTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importBook.tmps,
    hols: 0,
  };

  let checkedProofAttempts = 0;
  for (let i = rootStart; i < book.order.length; i++) {
    const k = book.order[i];
    if (k === undefined) continue;
    const tld = allTlds[k];
    if (tld === undefined) continue;
    const fin = last.get(k) === i;
    if (tld.$ === 'ADT') {
      const adtTlds: Record<string, Bend.TLD> = Object.create(null);
      for (const key of Object.keys(checkBook.tlds)) {
        const entry = checkBook.tlds[key];
        if (entry !== undefined) adtTlds[key] = entry;
      }
      const adtBook: Bend.Book = {
        tlds: adtTlds,
        ctrs: book.ctrs,
        order: [...checkBook.order, k],
        tmps: checkBook.tmps,
        hols: 0,
      };
      try {
        Bend.book_valid(adtBook, checkBook.order.length);
      } catch (err) {
        const formatted = formatBendError(err);
        const msg = formatted instanceof Error ? formatted.message : String(formatted);
        refuse(`negative counterexample ${file} has an invalid ADT declaration ${k}:\n${msg}`);
      }
      checkBook.order.push(k);
      continue;
    }

    try {
      Bend.term_check(
        checkBook,
        { t: Bend.Ref(k), n: 0, def: k, qs: [], u: tld.u },
        tld.T,
        Bend.None(),
        Bend.Typ(Bend.Qua(Bend.Lone())),
        Bend.ctx_nil(),
        0,
      );
    } catch (err) {
      const formatted = formatBendError(err);
      const msg = formatted instanceof Error ? formatted.message : String(formatted);
      refuse(
        `negative counterexample ${file} has an ill-typed declaration ${k} (a negative theorem statement must typecheck before its proof fails):\n${msg}`,
      );
    }

    if (fin && tld.v !== null) {
      const proofDef = isProofDef(checkBook, tld);
      if (proofDef) checkedProofAttempts += 1;
      try {
        tld.e = Bend.def_check(checkBook, k, tld);
      } catch (err) {
        if (proofDef && isBendErr(err)) {
          return {
            file,
            digest,
            rejectedDef: Bend.name_key(k),
            diagnostic: Bend.err_show(err),
          };
        }
        const formatted = formatBendError(err);
        const msg = formatted instanceof Error ? formatted.message : String(formatted);
        refuse(`negative counterexample ${file} failed in non-proof helper ${k}:\n${msg}`);
      }
      checkBook.tlds[k] = tld;
    }
    checkBook.order.push(k);
  }

  if (checkedProofAttempts === 0) {
    refuse(`negative counterexample ${file} declares no proof attempt (add a proof body such as \`{==}\` to falsify)`);
  }
  refuse(`negative counterexample ${file} unexpectedly passed Bend2 verification (no falsified proof was rejected)`);
}

/** Load a model and its imports, and accept it only after the bundled checker validates the book. */
export async function checkBendFile(file: string): Promise<CheckedBendBook> {
  const book = Bend.book_nil();
  try {
    await Bend.book_load(book, file, '', new Map());
    Bend.book_valid(book, 0);
  } catch (err) {
    throw formatBendError(err);
  }
  return {
    emit(options) {
      // The original emitter's synchronous scratch belongs to this call, never to asynchronous file loading.
      BOOK = book;
      LIST_LEN = options.listLength ?? 3;
      ADT_DEPTH = options.adtDepth ?? 2;
      try {
        return emitBook(options);
      } finally {
        BOOK = EMPTY_BOOK;
        fresh = 0;
        ADT_DEPTH = 2;
        RECURSIVE_ADTS = new Set();
        USER_FN_IDS = new Set();
        SIGS.clear();
        SPECIALIZED.clear();
        USED.clear();
        USED_BASE_NAT.clear();
        USED_BASE_U32.clear();
      }
    },
    skeleton(options) {
      try {
        return generateSkeletons(book, options);
      } catch (err) {
        throw formatBendError(err);
      }
    },
  };
}
