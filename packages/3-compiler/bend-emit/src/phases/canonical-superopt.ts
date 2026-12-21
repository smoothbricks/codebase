// Generalized Canonical IR Super-Optimizer: algebraic identities, list-append cons-prefix folding,
// cross-wrapper pure expression inlining, context-sensitive match folding, and constructor eta-reduction.
import { adtCtors, evalNatBin } from './frontend.js';
import {
  type AdtTy,
  type Arm,
  BOOL,
  children,
  countRawVarUsesExpr,
  countVarReadsInStmt,
  type Expr,
  exprCalls,
  exprNodeCount,
  exprReadsVar,
  exprStructEq,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  isTotalPureExpr,
  MAX_SAFE_NAT,
  NAT,
  natPowerOfTwoLog,
  powerOfTwoShiftU32,
  type RecordFieldStepOp,
  type Rel,
  type Stmt,
  stmtNodeCount,
  stmtReadsVar,
  stmtReturnsSuccOfPredOrOrig,
  stmtStructEq,
  substAndAlphaStmt,
  substExpr,
  type Ty,
  tyName,
  type U32BinOp,
  withChildren,
} from './ir.js';

export function shareCalls(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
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

export function simplifyLinearNatExpr(root: Expr): Expr {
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

export function cancelPredPlusOneInStmt(s: Stmt, predName: string, scrutName: string): Stmt {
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
        if (b.k === 'natbin' && b.op === 'max' && isTotalPureExpr(a) && isTotalPureExpr(b)) {
          if (exprStructEq(a, b.a) || exprStructEq(a, b.b)) return a;
        }
        if (a.k === 'natbin' && a.op === 'max' && isTotalPureExpr(a) && isTotalPureExpr(b)) {
          if (exprStructEq(b, a.a) || exprStructEq(b, a.b)) return b;
        }
        break;
      case 'max':
        if (b.k === 'nat' && b.v === 0) return a;
        if (a.k === 'nat' && a.v === 0) return b;
        if (isTotalPureExpr(a) && exprStructEq(a, b)) return a;
        if (b.k === 'natbin' && b.op === 'min' && isTotalPureExpr(a) && isTotalPureExpr(b)) {
          if (exprStructEq(a, b.a) || exprStructEq(a, b.b)) return a;
        }
        if (a.k === 'natbin' && a.op === 'min' && isTotalPureExpr(a) && isTotalPureExpr(b)) {
          if (exprStructEq(b, a.a) || exprStructEq(b, a.b)) return b;
        }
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
        if (a.k === 'u32bin' && a.op === 'add' && isTotalPureExpr(b)) {
          if (exprStructEq(a.b, b)) return a.a;
          if (exprStructEq(a.a, b)) return a.b;
        }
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
        if (a.k === 'u32bin' && a.op === 'bit_xor' && isTotalPureExpr(b)) {
          if (exprStructEq(a.b, b)) return a.a;
          if (exprStructEq(a.a, b)) return a.b;
        }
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
    const aZero =
      (e.ty === 'nat' && e.a.k === 'nat' && e.a.v === 0) || (e.ty === 'u32' && e.a.k === 'u32' && e.a.v >>> 0 === 0);
    const bZero =
      (e.ty === 'nat' && e.b.k === 'nat' && e.b.v === 0) || (e.ty === 'u32' && e.b.k === 'u32' && e.b.v >>> 0 === 0);
    if (bZero && isTotalPureExpr(e.a)) {
      if (e.op === '<') return { k: 'bool', v: false };
      if (e.op === '>=') return { k: 'bool', v: true };
      if (e.op === '<=') return { ...e, op: '==' };
    }
    if (aZero && isTotalPureExpr(e.b)) {
      if (e.op === '>') return { k: 'bool', v: false };
      if (e.op === '<=') return { k: 'bool', v: true };
      if (e.op === '>=') return { ...e, op: '==' };
    }
    return e;
  }

  if (e.k === 'booltonat' && e.a.k === 'bool') {
    return { k: 'nat', v: e.a.v ? 1 : 0 };
  }

  if (e.k === 'append') {
    if (e.a.k === 'nil') return e.b;
    if (e.b.k === 'nil') return e.a;
    if (e.a.k === 'cons') {
      return {
        k: 'cons',
        el: e.el,
        h: e.a.h,
        t: simplifyAlgebraicNode({ k: 'append', el: e.el, a: e.a.t, b: e.b }),
      };
    }
    return e;
  }

  return e;
}

export function simplifyAlgebraicExpr(root: Expr): Expr {
  const step = withChildren(root, simplifyAlgebraicExpr);
  return simplifyAlgebraicNode(step);
}

export function simplifyNatAndU32Expr(e: Expr): Expr {
  return simplifyAlgebraicExpr(simplifyLinearNatExpr(simplifyAlgebraicExpr(e)));
}

export function simplifyLinearNatFn(f: Fn): Fn {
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

function invertRelOp(op: Rel): Rel {
  switch (op) {
    case '<':
      return '>=';
    case '<=':
      return '>';
    case '>':
      return '<=';
    case '>=':
      return '<';
    case '==':
      return '!=';
    case '!=':
      return '==';
  }
}

function detectBoolNotFn(f: Fn): boolean {
  const p0 = f.params[0];
  if (f.recursive || f.params.length !== 1 || p0 === undefined || p0.ty.k !== 'bool' || f.ret.k !== 'bool') {
    return false;
  }
  if (f.body.k !== 'match' || f.body.scrut !== p0.name || !isExhaustiveBoolMatch(f.body)) return false;
  const tArm = f.body.arms.find((a) => a.ctor === 'True')?.body;
  const fArm = f.body.arms.find((a) => a.ctor === 'False')?.body;
  return tArm?.k === 'ret' && tArm.e.k === 'bool' && !tArm.e.v && fArm?.k === 'ret' && fArm.e.k === 'bool' && fArm.e.v;
}

export function inlineTrivialPrimCalls(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  const muxRules = new Map<string, BoolMuxRule>();
  const notFns = new Set<string>();
  for (const [fnName, cand] of fns) {
    const rule = detectBoolMuxRule(cand);
    if (rule !== null) muxRules.set(fnName, rule);
    if (detectBoolNotFn(cand)) notFns.add(fnName);
  }
  const callCounts = new Map<string, number>();
  const countCallsExpr = (node: Expr): void => {
    if (node.k === 'call') callCounts.set(node.f, (callCounts.get(node.f) ?? 0) + 1);
    for (const c of children(node)) countCallsExpr(c);
  };
  const countCallsStmt = (s: Stmt): void => {
    if (s.k === 'ret') countCallsExpr(s.e);
    else if (s.k === 'let') {
      countCallsExpr(s.e);
      countCallsStmt(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) countCallsStmt(a.body);
      if (s.dflt !== null) countCallsStmt(s.dflt);
    }
  };
  countCallsStmt(f.body);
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
        if (notFns.has(e.f) && args.length === 1 && args[0] !== undefined) {
          const a0 = args[0];
          if (a0.k === 'bool') return { k: 'bool', v: !a0.v };
          if (a0.k === 'cmp') return { ...a0, op: invertRelOp(a0.op) };
          if (a0.k === 'call' && notFns.has(a0.f) && a0.args.length === 1 && a0.args[0] !== undefined) {
            return a0.args[0];
          }
        }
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
        const exprHasCallOrAlloc = (node: Expr): boolean =>
          node.k === 'call' || node.k === 'ctor' || node.k === 'cons' || children(node).some(exprHasCallOrAlloc);
        const exprHasAppend = (node: Expr): boolean => node.k === 'append' || children(node).some(exprHasAppend);
        const bodyNodes = bodyExpr !== null ? exprNodeCount(bodyExpr) : 999;
        const isPurePrimWrapper =
          bodyExpr !== null &&
          !exprHasCallOrAlloc(bodyExpr) &&
          (bodyNodes <= 3 || bodyExpr.k === 'append' || (bodyNodes <= 7 && (callCounts.get(e.f) ?? 0) <= 1));
        if (callee !== undefined && isPurePrimWrapper && bodyExpr !== null && callee.params.length === args.length) {
          const hasApp = exprHasAppend(bodyExpr);
          const safeToInline = callee.params.every((p, idx) => {
            const arg = args[idx];
            if (arg === undefined) return false;
            const uses = countRawVarUsesExpr(bodyExpr, p.name);
            if (uses === 0) return isTotalPureExpr(arg);
            if (uses === 1) return true;
            if (hasApp) return false;
            return arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool' || arg.k === 'nil';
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
      case 'let': {
        const nextE = inlineExpr(s.e);
        const nextBody = inlineStmt(s.body);
        if (
          s.ty.k === 'bool' &&
          nextE.k === 'call' &&
          notFns.has(nextE.f) &&
          nextE.args.length === 1 &&
          nextE.args[0] !== undefined &&
          nextBody.k === 'match' &&
          nextBody.ty.k === 'bool' &&
          nextBody.scrut === s.n &&
          isExhaustiveBoolMatch(nextBody) &&
          !nextBody.arms.some((a) => stmtReadsVar(a.body, s.n)) &&
          (nextBody.dflt === null || !stmtReadsVar(nextBody.dflt, s.n))
        ) {
          const swappedArms = nextBody.arms.map((a) => ({
            ...a,
            ctor: a.ctor === 'True' ? 'False' : a.ctor === 'False' ? 'True' : a.ctor,
          }));
          return { ...s, e: nextE.args[0], body: { ...nextBody, arms: swappedArms } };
        }
        return { ...s, e: nextE, body: nextBody };
      }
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

export type RecordProjectionInfo = {
  readonly adtName: string;
  readonly ctor: string;
  readonly fieldIdx: number;
};

export function detectRecordProjections(fns: ReadonlyMap<string, Fn>): Map<string, RecordProjectionInfo> {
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

export function extractCtorFieldStepUpdates(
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

export function inlineLazyBoolMuxCalls(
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

interface KnownCtorBinding {
  readonly ctor: string;
  readonly args: readonly Expr[];
}

interface EtaCtorRule {
  readonly adtKey: string;
  readonly ctor: string;
  readonly bindNames: readonly string[];
  readonly scrutVar: Expr;
}

function isCanonicalCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function etaRuleMatchesCtorArgs(rule: EtaCtorRule, args: readonly Expr[]): boolean {
  if (rule.bindNames.length !== args.length) return false;
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === undefined || arg.k !== 'var' || arg.n !== rule.bindNames[i]) return false;
  }
  return true;
}

function etaReduceExpr(root: Expr, rules: ReadonlyMap<string, EtaCtorRule>): Expr {
  if (rules.size === 0) return root;
  const step = withChildren(root, (ch) => etaReduceExpr(ch, rules));
  if (step.k === 'ctor' && step.args.length > 0) {
    const rule = rules.get(`${tyName(step.ty)}::${step.ctor}`);
    if (rule !== undefined && etaRuleMatchesCtorArgs(rule, step.args)) {
      return rule.scrutVar;
    }
  }
  if (step.k === 'cons') {
    const rule = rules.get(`List${tyName(step.el)}::Con`);
    if (rule !== undefined && etaRuleMatchesCtorArgs(rule, [step.h, step.t])) {
      return rule.scrutVar;
    }
  }
  return step;
}

function countRawVarUsesStmt(s: Stmt, name: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, name);
    case 'let':
      return countRawVarUsesExpr(s.e, name) + (s.n === name ? 0 : countRawVarUsesStmt(s.body, name));
    case 'match': {
      let total = s.scrut === name ? 1 : 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === name)) {
          total += countRawVarUsesStmt(a.body, name);
        }
      }
      if (s.dflt !== null) total += countRawVarUsesStmt(s.dflt, name);
      return total;
    }
  }
}

function knownCtorForExpr(e: Expr, known: ReadonlyMap<string, KnownCtorBinding>): KnownCtorBinding | undefined {
  if (e.k === 'var') return known.get(e.n);
  if (e.k === 'ctor' && e.args.every(isCanonicalCheapAtom)) return { ctor: e.ctor, args: e.args };
  if (e.k === 'bool') return { ctor: e.v ? 'True' : 'False', args: [] };
  if (e.k === 'nil') return { ctor: 'Nil', args: [] };
  if (e.k === 'cons' && isCanonicalCheapAtom(e.h) && isCanonicalCheapAtom(e.t)) {
    return { ctor: 'Con', args: [e.h, e.t] };
  }
  return undefined;
}

function stmtMatchesScrut(s: Stmt, name: string): boolean {
  switch (s.k) {
    case 'unreachable':
    case 'ret':
      return false;
    case 'let':
      return s.n === name ? false : stmtMatchesScrut(s.body, name);
    case 'match': {
      if (s.scrut === name) return true;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (!bound.has(name) && stmtMatchesScrut(a.body, name)) return true;
      }
      return s.dflt !== null && stmtMatchesScrut(s.dflt, name);
    }
  }
}

function trySpecializeKnownCtorCall(
  activeCallees: ReadonlySet<string>,
  callExpr: Expr & { readonly k: 'call' },
  known: ReadonlyMap<string, KnownCtorBinding>,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
): Stmt | null {
  if (fns === undefined || activeCallees.has(callExpr.f)) return null;
  const callee = fns.get(callExpr.f);
  if (
    callee === undefined ||
    callee.recursive ||
    callee.params.length !== callExpr.args.length ||
    callee.body.k !== 'match' ||
    callee.body.ty.k === 'nat'
  ) {
    return null;
  }
  const matchScrut = callee.body.scrut;
  const scrutIdx = callee.params.findIndex((p) => p.name === matchScrut);
  const scrutArg = scrutIdx >= 0 ? callExpr.args[scrutIdx] : undefined;
  const kc = scrutArg !== undefined ? knownCtorForExpr(scrutArg, known) : undefined;
  if (kc === undefined) return null;

  const hit = callee.body.arms.find((a) => a.ctor === kc.ctor);
  let selectedStmt: Stmt | null = null;
  let armBinds: readonly { readonly n: string; readonly ty: Ty }[] = [];
  if (hit !== undefined && hit.binds.length === kc.args.length) {
    selectedStmt = hit.body;
    armBinds = hit.binds;
  } else if (hit === undefined && callee.body.dflt !== null) {
    selectedStmt = callee.body.dflt;
  }
  if (selectedStmt === null || stmtNodeCount(selectedStmt) > 24) return null;

  const armBindNames = new Set(armBinds.map((b) => b.n));
  for (let j = 0; j < callee.params.length; j++) {
    const param = callee.params[j];
    const arg = callExpr.args[j];
    if (param === undefined || arg === undefined) return null;
    const uses = armBindNames.has(param.name) ? 0 : countRawVarUsesStmt(selectedStmt, param.name);
    if (uses === 0 && !isTotalPureExpr(arg)) return null;
    if (uses >= 2 && !isCanonicalCheapAtom(arg)) return null;
  }

  const subst = new Map<string, Expr>();
  callee.params.forEach((p, idx) => {
    const arg = callExpr.args[idx];
    if (arg !== undefined) subst.set(p.name, arg);
  });
  armBinds.forEach((b, idx) => {
    const fieldAtom = kc.args[idx];
    if (fieldAtom !== undefined) subst.set(b.n, fieldAtom);
  });
  return substAndAlphaStmt(selectedStmt, subst, uid);
}

export function simplifyCanonicalFn(f: Fn, fns?: ReadonlyMap<string, Fn>): Fn {
  const uid = { n: 0 };
  const specializeExpr = (
    root: Expr,
    known: ReadonlyMap<string, KnownCtorBinding>,
    active: ReadonlySet<string>,
  ): Expr => {
    if (fns === undefined) return root;
    const step = withChildren(root, (ch) => specializeExpr(ch, known, active));
    if (step.k === 'call' && (!f.recursive || !step.args.some((a) => exprCalls(a, f.name)))) {
      const sp = trySpecializeKnownCtorCall(active, step, known, fns, uid);
      if (sp !== null && sp.k === 'ret') {
        const nextActive = new Set(active);
        nextActive.add(step.f);
        return specializeExpr(sp.e, known, nextActive);
      }
    }
    return step;
  };
  const simp = (
    s: Stmt,
    known: ReadonlyMap<string, KnownCtorBinding>,
    eta: ReadonlyMap<string, EtaCtorRule>,
    active: ReadonlySet<string>,
  ): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'ret': {
        const pre = etaReduceExpr(s.e, eta);
        if (pre.k === 'call' && (!f.recursive || !pre.args.some((a) => exprCalls(a, f.name)))) {
          const sp = trySpecializeKnownCtorCall(active, pre, known, fns, uid);
          if (sp !== null) {
            const nextActive = new Set(active);
            nextActive.add(pre.f);
            return simp(sp, known, eta, nextActive);
          }
        }
        return { k: 'ret', e: simplifyNatAndU32Expr(specializeExpr(pre, known, active)) };
      }
      case 'let': {
        const nextE = simplifyNatAndU32Expr(specializeExpr(etaReduceExpr(s.e, eta), known, active));
        if (nextE.k === 'var' || (isCanonicalCheapAtom(nextE) && !stmtMatchesScrut(s.body, s.n))) {
          const subst = new Map<string, Expr>([[s.n, nextE]]);
          return simp(substAndAlphaStmt(s.body, subst, uid), known, eta, active);
        }
        const nextKnown = new Map<string, KnownCtorBinding>();
        for (const [k, v] of known) {
          if (k !== s.n && !v.args.some((a) => exprReadsVar(a, s.n))) nextKnown.set(k, v);
        }
        if (nextE.k === 'ctor' && nextE.args.every(isCanonicalCheapAtom)) {
          nextKnown.set(s.n, { ctor: nextE.ctor, args: nextE.args });
        } else if (nextE.k === 'bool') {
          nextKnown.set(s.n, { ctor: nextE.v ? 'True' : 'False', args: [] });
        } else if (nextE.k === 'nil') {
          nextKnown.set(s.n, { ctor: 'Nil', args: [] });
        } else if (nextE.k === 'nat') {
          nextKnown.set(
            s.n,
            nextE.v === 0 ? { ctor: 'Zero', args: [] } : { ctor: 'Succ', args: [{ k: 'nat', v: nextE.v - 1 }] },
          );
        } else if (nextE.k === 'cons' && isCanonicalCheapAtom(nextE.h) && isCanonicalCheapAtom(nextE.t)) {
          nextKnown.set(s.n, { ctor: 'Con', args: [nextE.h, nextE.t] });
        }
        const nextEta = new Map<string, EtaCtorRule>();
        for (const [k, r] of eta) {
          if (!exprReadsVar(r.scrutVar, s.n) && !r.bindNames.includes(s.n)) nextEta.set(k, r);
        }
        const nextBody = simp(s.body, nextKnown, nextEta, active);
        if (nextBody.k === 'ret' && nextBody.e.k === 'var' && nextBody.e.n === s.n) {
          return { k: 'ret', e: nextE };
        }
        if (!stmtReadsVar(nextBody, s.n) && isTotalPureExpr(nextE)) {
          return nextBody;
        }
        return { ...s, e: nextE, body: nextBody };
      }
      case 'match': {
        const kc = known.get(s.scrut);
        if (kc !== undefined) {
          const hit = s.arms.find((a) => a.ctor === kc.ctor);
          if (hit !== undefined && hit.binds.length === kc.args.length) {
            const subst = new Map<string, Expr>();
            hit.binds.forEach((b, idx) => {
              const arg = kc.args[idx];
              if (arg !== undefined) subst.set(b.n, arg);
            });
            return simp(substAndAlphaStmt(hit.body, subst, uid), known, eta, active);
          }
          if (hit === undefined && s.dflt !== null) {
            return simp(s.dflt, known, eta, active);
          }
        }

        const arms: Arm[] = s.arms.map((a) => {
          let armBody = a.body;
          if (s.ty.k === 'nat' && a.ctor === 'Succ') {
            const pb = a.binds[0];
            if (pb !== undefined && pb.n !== s.scrut) {
              armBody = cancelPredPlusOneInStmt(armBody, pb.n, s.scrut);
            }
          }
          const boundNames = new Set(a.binds.map((b) => b.n));
          const armKnown = new Map<string, KnownCtorBinding>();
          for (const [k, v] of known) {
            if (!boundNames.has(k) && !v.args.some((arg) => boundNames.has(arg.k === 'var' ? arg.n : ''))) {
              armKnown.set(k, v);
            }
          }
          const armEta = new Map<string, EtaCtorRule>();
          for (const [k, r] of eta) {
            const scrutShadowed = r.scrutVar.k === 'var' && boundNames.has(r.scrutVar.n);
            if (!scrutShadowed && !r.bindNames.some((bn) => boundNames.has(bn))) {
              armEta.set(k, r);
            }
          }
          if (!boundNames.has(s.scrut)) {
            if (s.ty.k !== 'nat') {
              armKnown.set(s.scrut, {
                ctor: a.ctor,
                args: a.binds.map((b): Expr => ({ k: 'var', n: b.n, ty: b.ty })),
              });
            }
            if ((s.ty.k === 'adt' || s.ty.k === 'list') && a.binds.length > 0) {
              const adtKey = tyName(s.ty);
              armEta.set(`${adtKey}::${a.ctor}`, {
                adtKey,
                ctor: a.ctor,
                bindNames: a.binds.map((b) => b.n),
                scrutVar: { k: 'var', n: s.scrut, ty: s.ty },
              });
            }
          }
          return { ...a, body: simp(armBody, armKnown, armEta, active) };
        });

        const dflt = s.dflt !== null ? simp(s.dflt, known, eta, active) : null;

        const onlyArm = arms[0];
        if (
          s.ty.k === 'adt' &&
          dflt === null &&
          arms.length === 1 &&
          onlyArm !== undefined &&
          adtCtors(s.ty).length === 1
        ) {
          if (onlyArm.binds.every((b) => !stmtReadsVar(onlyArm.body, b.n))) {
            return onlyArm.body;
          }
        }

        const firstArm = arms[0];
        if (firstArm !== undefined) {
          const totalCtors = s.ty.k === 'adt' ? adtCtors(s.ty).length : 2;
          if (
            firstArm.body.k !== 'unreachable' &&
            (dflt !== null || arms.length >= totalCtors) &&
            arms.every(
              (a) => a.binds.every((b) => !stmtReadsVar(a.body, b.n)) && stmtStructEq(a.body, firstArm.body),
            ) &&
            (dflt === null || stmtStructEq(dflt, firstArm.body))
          ) {
            return firstArm.body;
          }
        }

        const nextMatch: Stmt = { ...s, arms, dflt };
        if (isExhaustiveBoolMatch(nextMatch)) {
          const tArm = arms.find((a) => a.ctor === 'True')?.body ?? dflt;
          const fArm = arms.find((a) => a.ctor === 'False')?.body ?? dflt;
          if (tArm?.k === 'ret' && fArm?.k === 'ret') {
            if (tArm.e.k === 'bool' && fArm.e.k === 'bool' && tArm.e.v && !fArm.e.v) {
              return { k: 'ret', e: { k: 'var', n: s.scrut, ty: BOOL } };
            }
            if (tArm.e.k === 'nat' && tArm.e.v === 1 && fArm.e.k === 'nat' && fArm.e.v === 0) {
              return { k: 'ret', e: { k: 'booltonat', a: { k: 'var', n: s.scrut, ty: BOOL } } };
            }
          }
        }
        return nextMatch;
      }
    }
  };
  return { ...f, body: simp(f.body, new Map(), new Map(), new Set([f.name])) };
}
