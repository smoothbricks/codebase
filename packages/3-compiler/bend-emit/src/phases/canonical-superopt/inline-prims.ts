// Trivial scalar/boolean mux, inversion, and pure wrapper call inlining.
import {
  children,
  countRawVarUsesExpr,
  type Expr,
  exprNodeCount,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  type Rel,
  type Stmt,
  stmtReadsVar,
  substExpr,
} from '../ir.js';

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
