// De-Bruijn term canonicalization and BLAKE3 implementation/law closure digests.
import * as Bend from '../../../vendor/bend2/bend.js';
import { blake3Hex } from '../../blake3.js';
import { compilerState, type H, refuse, showRawTy } from '../ir.js';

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
