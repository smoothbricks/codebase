// Generalized single-field scalar bump promotion across arbitrary multi-field ADT constructors.
import { adtCtors } from '../../frontend.js';
import {
  type Arm,
  type Expr,
  exprCalls,
  extractPlusConst,
  type Fn,
  NAT,
  type Stmt,
  type Ty,
  tyName,
  U32,
} from '../../ir.js';

export type AdtScalarBumpHelper = {
  readonly adtName: string;
  readonly hitCtor: string;
  readonly fieldIdx: number;
  readonly arity: number;
  readonly scalarTy: Ty;
  readonly delta: number;
};

export function detectAdtScalarBumpHelpers(fns: ReadonlyMap<string, Fn>): Map<string, AdtScalarBumpHelper> {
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
    let hitFieldIdx = -1;
    let hitArity = 0;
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
      const changedIndices: number[] = [];
      for (let i = 0; i < retE.args.length; i++) {
        const arg = retE.args[i];
        const b = arm.binds[i];
        if (arg === undefined || b === undefined || !(arg.k === 'var' && arg.n === b.n)) {
          changedIndices.push(i);
        }
      }
      if (changedIndices.length === 0) continue;
      const modIdx = changedIndices[0];
      if (hitCtor !== null || changedIndices.length !== 1 || modIdx === undefined) {
        valid = false;
        break;
      }
      const fTy = ctorInfo.fields[modIdx]?.ty;
      const rBind = arm.binds[modIdx];
      const modArg = retE.args[modIdx];
      if (fTy === undefined || rBind === undefined || modArg === undefined) {
        valid = false;
        break;
      }
      if (fTy.k === 'nat') {
        const pc = extractPlusConst(modArg);
        if (pc === null || pc.offset < 1 || pc.offset > 65536 || pc.base.k !== 'var' || pc.base.n !== rBind.n) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        hitFieldIdx = modIdx;
        hitArity = ctorInfo.fields.length;
        scalarTy = NAT;
        delta = pc.offset;
      } else if (fTy.k === 'u32') {
        let uDelta = 0;
        if (modArg.k === 'u32un' && modArg.op === 'inc' && modArg.a.k === 'var' && modArg.a.n === rBind.n) {
          uDelta = 1;
        } else if (modArg.k === 'u32bin' && modArg.op === 'add') {
          if (modArg.a.k === 'var' && modArg.a.n === rBind.n && modArg.b.k === 'u32') uDelta = modArg.b.v >>> 0;
          else if (modArg.b.k === 'var' && modArg.b.n === rBind.n && modArg.a.k === 'u32') uDelta = modArg.a.v >>> 0;
        }
        if (uDelta < 1) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        hitFieldIdx = modIdx;
        hitArity = ctorInfo.fields.length;
        scalarTy = U32;
        delta = uDelta;
      } else {
        valid = false;
        break;
      }
    }
    if (valid && hitCtor !== null && hitFieldIdx >= 0 && scalarTy !== null && delta >= 1) {
      out.set(f.name, { adtName: adtN, hitCtor, fieldIdx: hitFieldIdx, arity: hitArity, scalarTy, delta });
    }
  }
  return out;
}

export function tryPromoteAdtAdditiveTailRec(bumpHelpers: ReadonlyMap<string, AdtScalarBumpHelper>, f: Fn): Fn {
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
  const { hitCtor, fieldIdx, arity, scalarTy } = foundTarget;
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
            const payload = s.e.args[fieldIdx];
            if (s.e.args.length !== arity || payload === undefined) return null;
            const nextArgs = s.e.args.map((arg, idx) =>
              idx === fieldIdx ? (isZero(payload) ? accVar : mkAdd(accVar, payload)) : arg,
            );
            return { k: 'ret', e: { ...s.e, args: nextArgs } };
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
            bInfo.fieldIdx === fieldIdx &&
            bInfo.arity === arity &&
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
