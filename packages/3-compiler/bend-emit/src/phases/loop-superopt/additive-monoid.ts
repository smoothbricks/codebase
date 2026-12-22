// Tail-recursion modulo scalar/monoid/ADT-field associative accumulation.
import { adtCtors } from '../frontend.js';
import {
  type Arm,
  BOOL,
  type Expr,
  exprCalls,
  extractPlusConst,
  type Fn,
  MAX_SAFE_NAT,
  NAT,
  nextTempUidForFn,
  type Stmt,
  type Ty,
  tyName,
  U32,
} from '../ir.js';

export function tryPromoteAdditiveTailRec(f: Fn): Fn {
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

export function tryPromoteAssociativeMonoidTailRec(fnsMap: ReadonlyMap<string, Fn>, f: Fn): Fn {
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

  const uid = { n: nextTempUidForFn(f) };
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

export type AdtScalarBumpHelper = {
  readonly adtName: string;
  readonly hitCtor: string;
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
