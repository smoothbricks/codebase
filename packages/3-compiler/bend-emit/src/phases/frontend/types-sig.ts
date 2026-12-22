// Bend2 elaborated-core type and signature lifting.
import * as Bend from '../../../vendor/bend2/bend.js';
import { BOOL, compilerState, type H, NAT, refuse, type Sig, type Ty, U32 } from '../ir.js';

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

export function mkVar(k: string): H {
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

export function varName(v: H): string {
  const t = Bend.term_force(v);
  if (t.$ !== 'Var') refuse('binder that is not a variable');
  return t.k;
}
