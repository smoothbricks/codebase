import type { Expr, Fn, Stmt } from './types-state.js';

export const MAX_SAFE_NAT = 281474976710655; // 2^48 - 1

export function evalConstNatExpr(e: Expr | undefined): number | null {
  if (e === undefined) return null;
  if (e.k === 'nat') return e.v;
  if (e.k === 'natbin' && e.op === 'add') {
    const la = evalConstNatExpr(e.a);
    const lb = evalConstNatExpr(e.b);
    if (la !== null && lb !== null && la + lb <= MAX_SAFE_NAT) return la + lb;
  }
  return null;
}

export function extractPlusConst(e: Expr): { readonly base: Expr; readonly offset: number } | null {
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

export function exprEqualsVarPlusConst(e: Expr | undefined, varName: string, offset: number): boolean {
  if (e === undefined) return false;
  const pc = extractPlusConst(e);
  return pc !== null && pc.offset === offset && pc.base.k === 'var' && pc.base.n === varName;
}

export function isExhaustiveNatMatch(s: Stmt | undefined): boolean {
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

export function isExhaustiveBoolMatch(s: Stmt | undefined): boolean {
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

export function stmtConstNat(s: Stmt | undefined): number | null {
  if (s === undefined) return null;
  if (s.k === 'ret') return evalConstNatExpr(s.e);
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstNat(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstNat(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

export function stmtConstBool(s: Stmt | undefined): boolean | null {
  if (s === undefined) return null;
  if (s.k === 'ret' && s.e.k === 'bool') return s.e.v;
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstBool(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstBool(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

export function stmtReturnsVarPlusConst(s: Stmt | undefined, varName: string, offset: number): boolean {
  return s?.k === 'ret' && exprEqualsVarPlusConst(s.e, varName, offset);
}

export function stmtReturnsSuccOfPredOrOrig(s: Stmt | undefined, predName: string, origName: string): boolean {
  return stmtReturnsVarPlusConst(s, predName, 1) || stmtReturnsVarPlusConst(s, origName, 0);
}

export function stmtIsIdentityOf(s: Stmt | undefined, varName: string): boolean {
  if (s === undefined) return false;
  if (stmtReturnsVarPlusConst(s, varName, 0)) return true;
  if (s.k === 'match' && s.scrut === varName && isExhaustiveNatMatch(s)) {
    const zArm = s.arms.find((x) => x.ctor === 'Zero')?.body;
    const sArm = s.arms.find((x) => x.ctor === 'Succ');
    const q = sArm?.binds[0];
    if (stmtConstNat(zArm) === 0 && sArm !== undefined) {
      if (stmtReturnsVarPlusConst(sArm.body, varName, 0)) return true;
      if (q !== undefined && stmtReturnsVarPlusConst(sArm.body, q.n, 1)) return true;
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
export function* pairs(seed: bigint, n: number, below: bigint): Generator<[number, number]> {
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

export function exprReadsVar(e: Expr, target: string): boolean {
  if (e.k === 'var') return e.n === target;
  return children(e).some((c) => exprReadsVar(c, target));
}

export function stmtReadsVar(s: Stmt | undefined, target: string): boolean {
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

export function children(e: Expr): Expr[] {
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

export function withChildren(e: Expr, f: (x: Expr) => Expr): Expr {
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

export function exprCalls(e: Expr, target: string): boolean {
  if (e.k === 'call' && e.f === target) return true;
  return children(e).some((c) => exprCalls(c, target));
}

export function isSelfTailRecursive(f: Fn): boolean {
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

export interface BoolIfDecomposition {
  readonly condExpr: Expr;
  readonly letName: string | null;
  readonly matchStmt: Stmt & { readonly k: 'match' };
  readonly tArm: Stmt;
  readonly fArm: Stmt;
}

function countVarInExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  let total = 0;
  for (const c of children(e)) total += countVarInExpr(c, target);
  return total;
}

function substLocalInExpr(e: Expr, target: string, repl: Expr): Expr {
  if (e.k === 'var') return e.n === target ? repl : e;
  return withChildren(e, (c) => substLocalInExpr(c, target, repl));
}

export function extractBoolIfStmt(s: Stmt): BoolIfDecomposition | null {
  if (s.k === 'let' && (s.ty.k === 'nat' || s.ty.k === 'u32' || s.ty.k === 'bool')) {
    const inner = extractBoolIfStmt(s.body);
    if (
      inner !== null &&
      !stmtReadsVar(inner.tArm, s.n) &&
      !stmtReadsVar(inner.fArm, s.n) &&
      countVarInExpr(inner.condExpr, s.n) <= 1
    ) {
      return {
        condExpr: substLocalInExpr(inner.condExpr, s.n, s.e),
        letName: inner.letName,
        matchStmt: inner.matchStmt,
        tArm: inner.tArm,
        fArm: inner.fArm,
      };
    }
  }
  if (s.k === 'let' && s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
    const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
    const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
    if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
      return { condExpr: s.e, letName: s.n, matchStmt: s.body, tArm, fArm };
    }
  }
  if (s.k === 'match' && s.ty.k === 'bool') {
    const tArm = s.arms.find((a) => a.ctor === 'True')?.body ?? s.dflt;
    const fArm = s.arms.find((a) => a.ctor === 'False')?.body ?? s.dflt;
    if (tArm !== null && fArm !== null) {
      return { condExpr: { k: 'var', n: s.scrut, ty: s.ty }, letName: null, matchStmt: s, tArm, fArm };
    }
  }
  return null;
}
