// Linear Nat/U32 algebraic normalization, constant folding, and pred+1 cancellation.
import { evalNatBin } from '../frontend.js';
import {
  type Expr,
  exprStructEq,
  type Fn,
  isTotalPureExpr,
  MAX_SAFE_NAT,
  NAT,
  natPowerOfTwoLog,
  powerOfTwoShiftU32,
  type Rel,
  type Stmt,
  type U32BinOp,
  withChildren,
} from '../ir.js';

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
