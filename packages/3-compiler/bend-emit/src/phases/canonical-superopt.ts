// Generalized Canonical IR Super-Optimizer: algebraic identities, list-append cons-prefix folding,
// cross-wrapper pure expression inlining, context-sensitive match folding, and constructor eta-reduction.
import { adtCtors, ctorInfoFor, evalNatBin } from './frontend.js';
import {
  type Arm,
  BOOL,
  children,
  countRawVarUsesExpr,
  type Expr,
  exprCalls,
  exprNodeCount,
  exprReadsVar,
  exprStructEq,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  MAX_SAFE_NAT,
  NAT,
  natPowerOfTwoLog,
  nextTempUidForFn,
  powerOfTwoShiftU32,
  type Rel,
  type Stmt,
  stmtNodeCount,
  stmtReadsVar,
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
  const noteName = (name: string): void => {
    const m = /^c(\d+)__$/.exec(name);
    if (m?.[1] !== undefined) {
      const idx = Number(m[1]) + 1;
      if (idx > bound) bound = idx;
    }
  };
  for (const p of f.params) noteName(p.name);
  const scanNames = (s: Stmt): void => {
    if (s.k === 'let') {
      noteName(s.n);
      scanNames(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) {
        for (const b of a.binds) noteName(b.n);
        scanNames(a.body);
      }
      if (s.dflt !== null) scanNames(s.dflt);
    }
  };
  scanNames(f.body);

  const shareInExpr = (e: Expr, allowSelfCalls: boolean, buildTail: (sharedExpr: Expr) => Stmt): Stmt => {
    const seen = new Map<string, number>();
    const count = (x: Expr): void => {
      if (x.k === 'call' && (allowSelfCalls || !exprCalls(x, f.name))) {
        const key = JSON.stringify(x);
        seen.set(key, (seen.get(key) ?? 0) + 1);
      }
      children(x).forEach(count);
    };
    count(e);
    const nonSelfLets: { n: string; ty: Ty; e: Expr }[] = [];
    const selfLets: { n: string; ty: Ty; e: Expr }[] = [];
    const names = new Map<string, Expr>();
    const share = (x: Expr): Expr => {
      const y = withChildren(x, share);
      if (x.k !== 'call' || (!allowSelfCalls && exprCalls(x, f.name))) return y;
      const key = JSON.stringify(x);
      if ((seen.get(key) ?? 0) < 2) return y;
      const named = names.get(key);
      if (named !== undefined) return named;
      const ty = fns.get(x.f)?.ret;
      if (ty === undefined) throw new Error(`no def ${x.f}`);
      const v: Expr = { k: 'var', n: `c${bound++}__`, ty };
      if (f.recursive && x.f === f.name) selfLets.push({ n: v.n, ty, e: y });
      else nonSelfLets.push({ n: v.n, ty, e: y });
      names.set(key, v);
      return v;
    };
    const body = share(e);
    const lets = [...nonSelfLets, ...selfLets];
    return lets.reduceRight<Stmt>((s, l) => ({ k: 'let', ...l, body: s }), buildTail(body));
  };
  interface AvailCallEntry {
    readonly expr: Expr;
    readonly varExpr: Expr & { readonly k: 'var' };
  }
  const replaceAvailInExpr = (e: Expr, avail: ReadonlyMap<string, AvailCallEntry>): Expr => {
    if (avail.size === 0) return e;
    const step = withChildren(e, (ch) => replaceAvailInExpr(ch, avail));
    if (step.k === 'call') {
      const hit = avail.get(JSON.stringify(step));
      if (hit !== undefined) return hit.varExpr;
    }
    return step;
  };
  const filterAvailForShadow = (
    avail: ReadonlyMap<string, AvailCallEntry>,
    shadowed: ReadonlySet<string>,
  ): Map<string, AvailCallEntry> => {
    const next = new Map<string, AvailCallEntry>();
    for (const [k, entry] of avail) {
      if (shadowed.has(entry.varExpr.n)) continue;
      let readsShadowed = false;
      for (const sh of shadowed) {
        if (exprReadsVar(entry.expr, sh)) {
          readsShadowed = true;
          break;
        }
      }
      if (!readsShadowed) next.set(k, entry);
    }
    return next;
  };
  const isStrictCallArg = (calleeName: string, argIdx: number): boolean => {
    const callee = fns.get(calleeName);
    if (callee === undefined) return true;
    const cBody = callee.body;
    if (!callee.recursive && cBody.k === 'match' && cBody.ty.k === 'bool') {
      const scrutIdx = callee.params.findIndex((param) => param.name === cBody.scrut);
      return argIdx === scrutIdx;
    }
    return true;
  };
  const collectUncondSubCalls = (e: Expr, allowSelfCalls: boolean, out: (Expr & { readonly k: 'call' })[]): void => {
    if (e.k === 'call') {
      e.args.forEach((arg, idx) => {
        if (isStrictCallArg(e.f, idx)) collectUncondSubCalls(arg, allowSelfCalls, out);
      });
      if (allowSelfCalls || !exprCalls(e, f.name)) out.push(e);
      return;
    }
    for (const ch of children(e)) collectUncondSubCalls(ch, allowSelfCalls, out);
  };
  const stmtHasCallKey = (st: Stmt, targetKey: string, shadowed: ReadonlySet<string>, entryExpr: Expr): boolean => {
    for (const sh of shadowed) {
      if (exprReadsVar(entryExpr, sh)) return false;
    }
    const exprHas = (e: Expr): boolean => {
      if (e.k === 'call' && JSON.stringify(e) === targetKey) return true;
      return children(e).some(exprHas);
    };
    switch (st.k) {
      case 'unreachable':
        return false;
      case 'ret':
        return exprHas(st.e);
      case 'let': {
        if (exprHas(st.e)) return true;
        if (exprReadsVar(entryExpr, st.n)) return false;
        return stmtHasCallKey(st.body, targetKey, shadowed, entryExpr);
      }
      case 'match': {
        for (const a of st.arms) {
          const armShadow = new Set(a.binds.map((b) => b.n));
          if (stmtHasCallKey(a.body, targetKey, armShadow, entryExpr)) return true;
        }
        return st.dflt !== null && stmtHasCallKey(st.dflt, targetKey, new Set(), entryExpr);
      }
    }
  };
  const stmt = (s: Stmt, avail: ReadonlyMap<string, AvailCallEntry>): Stmt => {
    switch (s.k) {
      case 'ret':
        return shareInExpr(replaceAvailInExpr(s.e, avail), true, (body) => ({ k: 'ret', e: body }));
      case 'let': {
        const preE = replaceAvailInExpr(s.e, avail);
        const allowSelf = !f.recursive;
        return shareInExpr(preE, allowSelf, (initE) => {
          const subCalls: (Expr & { readonly k: 'call' })[] = [];
          collectUncondSubCalls(initE, allowSelf, subCalls);
          const hoisted: { n: string; ty: Ty; e: Expr; key: string }[] = [];
          const seenKeys = new Set<string>();
          for (const sc of subCalls) {
            if (sc === initE) continue;
            const key = JSON.stringify(sc);
            if (seenKeys.has(key) || avail.has(key)) continue;
            seenKeys.add(key);
            if (!stmtHasCallKey(s.body, key, new Set([s.n]), sc)) continue;
            const ty = fns.get(sc.f)?.ret;
            if (ty === undefined) continue;
            hoisted.push({ n: `c${bound++}__`, ty, e: sc, key });
          }
          let curAvail = new Map(avail);
          let curInit = initE;
          const resolvedHoists: { n: string; ty: Ty; e: Expr }[] = [];
          for (const h of hoisted) {
            const hExpr = replaceAvailInExpr(h.e, curAvail);
            const varExpr: Expr & { readonly k: 'var' } = { k: 'var', n: h.n, ty: h.ty };
            curAvail.set(h.key, { expr: hExpr, varExpr });
            resolvedHoists.push({ n: h.n, ty: h.ty, e: hExpr });
          }
          curInit = replaceAvailInExpr(curInit, curAvail);
          curAvail = filterAvailForShadow(curAvail, new Set([s.n]));
          if (curInit.k === 'call' && (allowSelf || !exprCalls(curInit, f.name))) {
            curAvail.set(JSON.stringify(curInit), {
              expr: curInit,
              varExpr: { k: 'var', n: s.n, ty: s.ty },
            });
          }
          const nextBody = stmt(s.body, curAvail);
          const innerLet: Stmt = { ...s, e: curInit, body: nextBody };
          return resolvedHoists.reduceRight<Stmt>(
            (acc, h) => ({ k: 'let', n: h.n, ty: h.ty, e: h.e, body: acc }),
            innerLet,
          );
        });
      }
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({
            ...a,
            body: stmt(a.body, filterAvailForShadow(avail, new Set(a.binds.map((b) => b.n)))),
          })),
          dflt: s.dflt === null ? null : stmt(s.dflt, avail),
        };
    }
  };
  return { ...f, body: stmt(f.body, new Map()) };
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

function etaRuleKey(adtKey: string, ctor: string, bindNames: readonly string[]): string {
  return `${adtKey}::${ctor}::${bindNames.join(',')}`;
}

function etaReduceExpr(root: Expr, rules: ReadonlyMap<string, EtaCtorRule>): Expr {
  if (rules.size === 0) return root;
  const step = withChildren(root, (ch) => etaReduceExpr(ch, rules));
  if (step.k === 'ctor' && step.args.length > 0 && step.args.every((a) => a.k === 'var')) {
    const key = etaRuleKey(
      tyName(step.ty),
      step.ctor,
      step.args.map((a) => (a.k === 'var' ? a.n : '')),
    );
    const rule = rules.get(key);
    if (rule !== undefined && etaRuleMatchesCtorArgs(rule, step.args)) {
      return rule.scrutVar;
    }
  }
  if (step.k === 'cons' && step.h.k === 'var' && step.t.k === 'var') {
    const key = etaRuleKey(`List${tyName(step.el)}`, 'Con', [step.h.n, step.t.n]);
    const rule = rules.get(key);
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

export function extractSingleLeafRecordChain(
  s: Stmt,
): { readonly wrap: (inner: Stmt) => Stmt; readonly leaf: Expr } | null {
  switch (s.k) {
    case 'ret':
      return { wrap: (inner) => inner, leaf: s.e };
    case 'let': {
      const sub = extractSingleLeafRecordChain(s.body);
      if (sub === null) return null;
      return { wrap: (inner) => ({ ...s, body: sub.wrap(inner) }), leaf: sub.leaf };
    }
    case 'match': {
      const onlyArm = s.arms[0];
      if (
        s.ty.k !== 'adt' ||
        s.dflt !== null ||
        s.arms.length !== 1 ||
        onlyArm === undefined ||
        adtCtors(s.ty).length !== 1
      ) {
        return null;
      }
      const sub = extractSingleLeafRecordChain(onlyArm.body);
      if (sub === null) return null;
      return {
        wrap: (inner) => ({ ...s, arms: [{ ...onlyArm, body: sub.wrap(inner) }] }),
        leaf: sub.leaf,
      };
    }
    case 'unreachable':
      return null;
  }
}

function countBoolStmtLeaves(
  s: Stmt,
): { readonly tConst: number; readonly fConst: number; readonly other: number } | null {
  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret':
      if (s.e.k === 'bool') {
        return s.e.v ? { tConst: 1, fConst: 0, other: 0 } : { tConst: 0, fConst: 1, other: 0 };
      }
      return { tConst: 0, fConst: 0, other: 1 };
    case 'let':
      return countBoolStmtLeaves(s.body);
    case 'match': {
      let tConst = 0;
      let fConst = 0;
      let other = 0;
      for (const a of s.arms) {
        const sub = countBoolStmtLeaves(a.body);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      if (s.dflt !== null) {
        const sub = countBoolStmtLeaves(s.dflt);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      return { tConst, fConst, other };
    }
  }
}

function spliceBoolStmtIntoBranches(s: Stmt, tBranch: Stmt, fBranch: Stmt, uid: { n: number }): Stmt {
  const cloneBranch = (b: Stmt): Stmt => substAndAlphaStmt(b, new Map(), uid);
  switch (s.k) {
    case 'unreachable':
      return s;
    case 'ret': {
      if (s.e.k === 'bool') return cloneBranch(s.e.v ? tBranch : fBranch);
      const tmp = `__bc_${uid.n++}`;
      return {
        k: 'let',
        n: tmp,
        ty: BOOL,
        e: s.e,
        body: {
          k: 'match',
          scrut: tmp,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: cloneBranch(tBranch) },
            { ctor: 'False', binds: [], body: cloneBranch(fBranch) },
          ],
          dflt: null,
        },
      };
    }
    case 'let':
      return { ...s, body: spliceBoolStmtIntoBranches(s.body, tBranch, fBranch, uid) };
    case 'match':
      return {
        ...s,
        arms: s.arms.map((a) => ({ ...a, body: spliceBoolStmtIntoBranches(a.body, tBranch, fBranch, uid) })),
        dflt: s.dflt !== null ? spliceBoolStmtIntoBranches(s.dflt, tBranch, fBranch, uid) : null,
      };
  }
}

export function simplifyCanonicalFn(f: Fn, fns?: ReadonlyMap<string, Fn>): Fn {
  const uid = { n: nextTempUidForFn(f) };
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
  const hoistChainCallsInExpr = (
    root: Expr,
    known: ReadonlyMap<string, KnownCtorBinding>,
    active: ReadonlySet<string>,
    wrappers: ((inner: Stmt) => Stmt)[],
  ): Expr => {
    if (fns === undefined) return root;
    if (root.k === 'call') {
      if (f.recursive && (root.f === f.name || root.args.some((a) => exprCalls(a, f.name)))) {
        return root;
      }
      const callee = fns.get(root.f);
      if (callee !== undefined && callee.body.k === 'match' && isExhaustiveBoolMatch(callee.body)) {
        const scrutN = callee.body.scrut;
        if (callee.params.some((p) => p.ty.k === 'bool' && p.name === scrutN)) return root;
      }
    }
    const step = withChildren(root, (ch) => hoistChainCallsInExpr(ch, known, active, wrappers));
    if (step.k === 'call' && (!f.recursive || !step.args.some((a) => exprCalls(a, f.name)))) {
      const callee = fns.get(step.f);
      const sp = trySpecializeKnownCtorCall(active, step, known, fns, uid);
      if (sp !== null && sp.k !== 'ret' && callee !== undefined) {
        const chain = extractSingleLeafRecordChain(sp);
        if (chain !== null) {
          const tmp = `__sp_${uid.n++}`;
          wrappers.push((inner) => chain.wrap({ k: 'let', n: tmp, ty: callee.ret, e: chain.leaf, body: inner }));
          return { k: 'var', n: tmp, ty: callee.ret };
        }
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
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(pre, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { k: 'ret', e: hoisted });
          return simp(wrapped, known, eta, active);
        }
        return { k: 'ret', e: simplifyNatAndU32Expr(specializeExpr(pre, known, active)) };
      }
      case 'let': {
        const preLet = etaReduceExpr(s.e, eta);
        if (
          s.ty.k === 'bool' &&
          preLet.k === 'call' &&
          (!f.recursive || !preLet.args.some((a) => exprCalls(a, f.name))) &&
          s.body.k === 'match' &&
          s.body.scrut === s.n &&
          isExhaustiveBoolMatch(s.body)
        ) {
          const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
          const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
          if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
            const sp = trySpecializeKnownCtorCall(active, preLet, known, fns, uid);
            if (sp !== null) {
              const lc = countBoolStmtLeaves(sp);
              if (lc !== null) {
                const tCopies = lc.tConst + lc.other;
                const fCopies = lc.fConst + lc.other;
                const extraNodes =
                  Math.max(0, tCopies - 1) * stmtNodeCount(tArm) + Math.max(0, fCopies - 1) * stmtNodeCount(fArm);
                if (extraNodes <= 24) {
                  const nextActive = new Set(active);
                  nextActive.add(preLet.f);
                  return simp(spliceBoolStmtIntoBranches(sp, tArm, fArm, uid), known, eta, nextActive);
                }
              }
            }
          }
        }
        if (preLet.k === 'call' && (!f.recursive || !preLet.args.some((a) => exprCalls(a, f.name)))) {
          const sp = trySpecializeKnownCtorCall(active, preLet, known, fns, uid);
          if (sp !== null && sp.k !== 'ret') {
            const chain = extractSingleLeafRecordChain(sp);
            if (chain !== null) {
              const nextActive = new Set(active);
              nextActive.add(preLet.f);
              return simp(chain.wrap({ ...s, e: chain.leaf }), known, eta, nextActive);
            }
          }
        }
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(preLet, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { ...s, e: hoisted });
          return simp(wrapped, known, eta, active);
        }
        const nextE = simplifyNatAndU32Expr(specializeExpr(preLet, known, active));
        if (nextE.k === 'var' || (isCanonicalCheapAtom(nextE) && !stmtMatchesScrut(s.body, s.n))) {
          const subst = new Map<string, Expr>([[s.n, nextE]]);
          return simp(substAndAlphaStmt(s.body, subst, uid), known, eta, active);
        }
        if (
          nextE.k === 'ctor' &&
          nextE.args.length > 0 &&
          !nextE.args.every(isCanonicalCheapAtom) &&
          stmtMatchesScrut(s.body, s.n)
        ) {
          const cInfo = ctorInfoFor(nextE.ctor, nextE.ty);
          if (cInfo.fields.length === nextE.args.length) {
            const liftedLets: { n: string; ty: Ty; e: Expr }[] = [];
            const atomArgs = nextE.args.map((arg, idx) => {
              if (isCanonicalCheapAtom(arg)) return arg;
              const fTy = cInfo.fields[idx]?.ty;
              if (fTy === undefined) return arg;
              const tmp = `__ca_${uid.n++}`;
              liftedLets.push({ n: tmp, ty: fTy, e: arg });
              return { k: 'var' as const, n: tmp, ty: fTy };
            });
            if (liftedLets.length > 0 && atomArgs.every(isCanonicalCheapAtom)) {
              const innerLet: Stmt = { ...s, e: { ...nextE, args: atomArgs } };
              const wrapped = liftedLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                innerLet,
              );
              return simp(wrapped, known, eta, active);
            }
          }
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
              const bindNames = a.binds.map((b) => b.n);
              armEta.set(etaRuleKey(adtKey, a.ctor, bindNames), {
                adtKey,
                ctor: a.ctor,
                bindNames,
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

        if (s.ty.k === 'adt') {
          const selfIdIndices: number[] = [];
          arms.forEach((a, idx) => {
            if (
              a.binds.length === 0 &&
              a.body.k === 'ret' &&
              a.body.e.k === 'ctor' &&
              a.body.e.ctor === a.ctor &&
              a.body.e.args.length === 0
            ) {
              const sharedWithOther = arms.some((other, oIdx) => oIdx !== idx && stmtStructEq(other.body, a.body));
              if (!sharedWithOther) selfIdIndices.push(idx);
            }
          });
          if (selfIdIndices.length >= 2) {
            const scrutRet: Stmt = { k: 'ret', e: { k: 'var', n: s.scrut, ty: s.ty } };
            for (const idx of selfIdIndices) {
              const targetArm = arms[idx];
              if (targetArm !== undefined) arms[idx] = { ...targetArm, body: scrutRet };
            }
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
