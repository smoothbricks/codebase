// Generalized associative scalar monoid tail-recursion promotion (`mul`, `min`, `max`, `bit_and`, `bit_or`, `bit_xor`).
import {
  type Arm,
  BOOL,
  type Expr,
  exprCalls,
  type Fn,
  MAX_SAFE_NAT,
  nextTempUidForFn,
  type Stmt,
  type Ty,
} from '../../ir.js';

export function exprCannotThrowNatOverflow(e: Expr, fnsMap: ReadonlyMap<string, Fn>, depth = 0): boolean {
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

type MonoidOp = 'mul' | 'min' | 'max' | 'bit_and' | 'bit_or' | 'bit_xor';

type AssociativeMonoidSpec = {
  readonly op: MonoidOp;
  readonly identity: number;
  readonly absorbent: number | null;
};

function asSupportedMonoidOp(op: string): MonoidOp | null {
  switch (op) {
    case 'mul':
    case 'min':
    case 'max':
    case 'bit_and':
    case 'bit_or':
    case 'bit_xor':
      return op;
    default:
      return null;
  }
}

export function tryPromoteAssociativeMonoidTailRec(fnsMap: ReadonlyMap<string, Fn>, f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const binKind = isNat ? 'natbin' : 'u32bin';

  const extractRecMonoidChain = (
    e: Expr,
    expectedOp: MonoidOp | null,
  ): { readonly op: MonoidOp; readonly recArgs: readonly Expr[]; readonly factors: readonly Expr[] } | null => {
    if (e.k !== binKind) return null;
    const curOp = asSupportedMonoidOp(e.op);
    if (curOp === null) return null;
    if (expectedOp !== null && curOp !== expectedOp) return null;
    if (isNat && (curOp === 'mul' || curOp === 'bit_and')) return null;
    if (!exprCalls(e.b, f.name)) {
      if (e.a.k === 'call' && e.a.f === f.name && !e.a.args.some((x) => exprCalls(x, f.name))) {
        return { op: curOp, recArgs: e.a.args, factors: [e.b] };
      }
      const sub = extractRecMonoidChain(e.a, curOp);
      if (sub !== null) return { op: curOp, recArgs: sub.recArgs, factors: [...sub.factors, e.b] };
    }
    if (!exprCalls(e.a, f.name)) {
      if (e.b.k === 'call' && e.b.f === f.name && !e.b.args.some((x) => exprCalls(x, f.name))) {
        return { op: curOp, recArgs: e.b.args, factors: [e.a] };
      }
      const sub = extractRecMonoidChain(e.b, curOp);
      if (sub !== null) return { op: curOp, recArgs: sub.recArgs, factors: [e.a, ...sub.factors] };
    }
    return null;
  };

  let detectedOp: MonoidOp | null = null;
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
        const peeled = extractRecMonoidChain(s.e, detectedOp);
        if (peeled !== null) {
          detectedOp = peeled.op;
          if (
            !peeled.factors.every((x) => exprCannotThrowNatOverflow(x, fnsMap)) ||
            !peeled.recArgs.every((x) => exprCannotThrowNatOverflow(x, fnsMap))
          ) {
            allExprsSafe = false;
          }
          return true;
        }
        return false;
      }
    }
  };
  if (!scan(f.body) || detectedOp === null) return f;
  if (isNat && !allExprsSafe) return f;

  const chosenOp: MonoidOp = detectedOp;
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
  const emitStep = (factors: readonly Expr[], recArgs: readonly Expr[]): Stmt => {
    sawStep = true;
    const nonIdentity = factors.filter((x) => !isConst(x, spec.identity));
    if (nonIdentity.length === 0) {
      return { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, accVar] } };
    }
    const absVal = spec.absorbent;
    if (absVal !== null && nonIdentity.some((x) => isConst(x, absVal))) {
      return { k: 'ret', e: mkLit(absVal) };
    }
    const combinedOther = nonIdentity.slice(1).reduce<Expr>((acc, x) => mkOp(acc, x), nonIdentity[0] ?? accVar);
    const nextAcc = mkOp(accVar, combinedOther);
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
        const peeled = extractRecMonoidChain(s.e, spec.op);
        if (peeled !== null) {
          return emitStep(peeled.factors, peeled.recArgs);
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
