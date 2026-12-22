// Bend2 elaborated-core term compiler to canonical statement/expression IR.
import * as Bend from '../../../vendor/bend2/bend.js';
import { defIsProven } from '../../skeleton.js';
import {
  type Arm,
  BOOL,
  compilerState,
  type Expr,
  type Fn,
  type H,
  id,
  type Law,
  NAT,
  type NatBinOp,
  type NatUnOp,
  refuse,
  type Rel,
  sameTy,
  showRawTy,
  type Sig,
  type Stmt,
  type Ty,
  tyName,
  U32,
  type U32BinOp,
  type U32ShiftOp,
  type U32ToNatOp,
  type U32UnOp,
} from '../ir.js';
import { ctorFieldsForScrut, ctorInfoFor } from './adt-types.js';
import { lawDigest } from './closure-digest.js';
import { mkVar, named, sigOf, tyOf, varName } from './types-sig.js';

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

export const BASE_NAT_BIN: ReadonlyMap<string, NatBinOp> = new Map([
  ['Nat.add', 'add'],
  ['Nat.sub', 'sub'],
  ['Nat.mul', 'mul'],
  ['Nat.div', 'div'],
  ['Nat.mod', 'mod'],
]);

export const BASE_NAT_UN: ReadonlyMap<string, NatUnOp> = new Map([['Nat.double', 'double']]);

export const BASE_NAT_CMP: ReadonlyMap<string, Rel> = new Map([
  ['Nat.is_eq', '=='],
  ['Nat.is_ne', '!='],
  ['Nat.is_le', '<='],
  ['Nat.is_lt', '<'],
  ['Nat.is_ge', '>='],
  ['Nat.is_gt', '>'],
]);

export const BASE_U32_BIN: ReadonlyMap<string, U32BinOp> = new Map([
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

export const BASE_U32_UN: ReadonlyMap<string, U32UnOp> = new Map([
  ['U32.inc', 'inc'],
  ['U32.not', 'not'],
  ['U32.shl', 'shl1'],
  ['U32.shr', 'shr1'],
]);

export const BASE_U32_SHIFT: ReadonlyMap<string, U32ShiftOp> = new Map([
  ['U32.shln', 'shl'],
  ['U32.shrn', 'shr'],
]);

export const BASE_U32_CMP: ReadonlyMap<string, Rel> = new Map([
  ['U32.is_eq', '=='],
  ['U32.is_ne', '!='],
  ['U32.is_lt', '<'],
  ['U32.is_le', '<='],
  ['U32.is_gt', '>'],
  ['U32.is_ge', '>='],
]);

export const BASE_U32_TO_NAT: ReadonlyMap<string, U32ToNatOp> = new Map([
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
