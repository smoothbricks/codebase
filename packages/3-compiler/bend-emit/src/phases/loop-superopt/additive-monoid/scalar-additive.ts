// Generalized scalar Nat/U32 additive tail-recursion modulo cons/associativity (arbitrary nested add/inc chains).
import { type Arm, type Expr, exprCalls, type Fn, type Stmt, type Ty } from '../../ir.js';

export function tryPromoteAdditiveTailRec(f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const addKind = isNat ? 'natbin' : 'u32bin';
  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty } = { name: accName, rawName: accName, ty: f.ret };
  const accVar: Expr = { k: 'var', n: accName, ty: f.ret };
  const isZero = (e: Expr): boolean => (e.k === 'nat' || e.k === 'u32') && e.v === 0;
  const mkAdd = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: 'add', a, b } : { k: 'u32bin', op: 'add', a, b };
  const addDelta = (cur: Expr | null, extra: Expr): Expr | null => {
    if (isZero(extra)) return cur;
    return cur === null ? extra : mkAdd(cur, extra);
  };

  // Peel nested associative `add` chains (`a + (b + f(args))`, `(f(args) + a) + b`) and `u32_inc(f(args))`.
  const extractRecAddChain = (e: Expr): { readonly recArgs: readonly Expr[]; readonly delta: Expr | null } | null => {
    if (e.k === 'call' && e.f === f.name && !e.args.some((a) => exprCalls(a, f.name))) {
      return { recArgs: e.args, delta: null };
    }
    if (!isNat && e.k === 'u32un' && e.op === 'inc') {
      const sub = extractRecAddChain(e.a);
      if (sub === null) return null;
      return { recArgs: sub.recArgs, delta: addDelta(sub.delta, { k: 'u32', v: 1 }) };
    }
    if (e.k === addKind && e.op === 'add') {
      if (!exprCalls(e.b, f.name)) {
        const sub = extractRecAddChain(e.a);
        if (sub !== null) return { recArgs: sub.recArgs, delta: addDelta(sub.delta, e.b) };
      }
      if (!exprCalls(e.a, f.name)) {
        const sub = extractRecAddChain(e.b);
        if (sub !== null)
          return {
            recArgs: sub.recArgs,
            delta: isZero(e.a) ? sub.delta : sub.delta === null ? e.a : mkAdd(e.a, sub.delta),
          };
      }
    }
    return null;
  };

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
        const peeled = extractRecAddChain(s.e);
        if (peeled !== null) {
          sawRecStep = true;
          const nextAcc = peeled.delta === null ? accVar : mkAdd(accVar, peeled.delta);
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...peeled.recArgs, nextAcc] } };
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
