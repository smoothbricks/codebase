// Bit-width interval upper-bound analysis and path-sensitive guard upper-bound refinement for STS/TS.
import { type Expr, MAX_SAFE_NAT, type Rel, substExpr } from '../../ir.js';
import type { StsCondInlineRule } from '../types-and-helpers.js';

export function expandStsInlineCall(
  e: Expr,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
): { readonly cond: Expr; readonly trueExpr: Expr; readonly falseExpr: Expr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, Expr>();
  for (let i = 0; i < rule.params.length; i++) {
    const param = rule.params[i];
    const arg = e.args[i];
    if (param !== undefined && arg !== undefined) subst.set(param.name, arg);
  }
  return {
    cond,
    trueExpr: substExpr(rule.trueExpr, subst),
    falseExpr: substExpr(rule.falseExpr, subst),
  };
}

export function isStsCheapAtom(e: Expr): boolean {
  return (
    e.k === 'var' ||
    e.k === 'nat' ||
    e.k === 'u32' ||
    e.k === 'bool' ||
    (e.k === 'u32tonat' && e.op === 'to_nat' && e.a.k === 'var') ||
    (e.k === 'u32fromnat' && e.a.k === 'var') ||
    (e.k === 'booltonat' && e.a.k === 'var')
  );
}

function bitwiseJoinUpperBound(ba: number, bb: number): number {
  const m = Math.max(ba, bb);
  if (m <= 0) return 0;
  if (m <= 0xffffffff) {
    const bits = 32 - Math.clz32(m >>> 0);
    return bits >= 32 ? 0xffffffff : ((1 << bits) - 1) >>> 0;
  }
  if (m <= MAX_SAFE_NAT) {
    const hi = Math.floor(m / 4_294_967_296) >>> 0;
    const hiBits = 32 - Math.clz32(hi);
    return Math.min(MAX_SAFE_NAT, 2 ** (32 + hiBits) - 1);
  }
  return MAX_SAFE_NAT;
}

export function stsNatMaxBound(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): number {
  switch (e.k) {
    case 'nat':
      return e.v;
    case 'u32':
      return e.v >>> 0;
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32fromnat':
      return 0xffffffff;
    case 'booltonat':
      return 1;
    case 'var': {
      const known = varBounds.get(e.n);
      if (known !== undefined) return known;
      return e.ty.k === 'u32' ? 0xffffffff : MAX_SAFE_NAT;
    }
    case 'u32tonat':
      if (e.op === 'to_nat') return stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
      if (e.op === 'log2') return 31;
      return 32;
    case 'natun':
      if (e.op === 'double') return 2 * stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
      if (e.op === 'tri') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
        return ba <= 1 ? 0 : (ba * (ba - 1)) / 2;
      }
      if (e.op === 'sum_sq') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (2 * ba - 1)) / 6;
      }
      if (e.op === 'tetra') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
        return ba <= 1 ? 0 : ((ba - 1) * ba * (ba + 1)) / 6;
      }
      if (e.op === 'prefix_xor') {
        return stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
      }
      if (e.op === 'popcount') return 48;
      if (e.op === 'ctz_z0') return 47;
      if (e.op === 'bit_len') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
        return ba <= 0 ? 0 : Math.min(48, Math.floor(Math.log2(ba)) + 1);
      }
      if (e.op === 'log2') {
        const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
        return ba <= 1 ? 0 : Math.min(47, Math.floor(Math.log2(ba)));
      }
      return 64;
    case 'natbin': {
      const ba = stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds);
      const bb = stsNatMaxBound(e.b, varBounds, condRules, fnReturnBounds);
      switch (e.op) {
        case 'add':
          return ba + bb;
        case 'sub':
          return e.b.k === 'nat' && e.b.v <= 0xffffffff ? Math.max(0, ba - e.b.v) : ba;
        case 'mul':
          if (ba === 0 || bb === 0) return 0;
          return ba * bb;
        case 'min':
        case 'bit_and':
          return Math.min(ba, bb);
        case 'max':
          return Math.max(ba, bb);
        case 'div':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.floor(ba / e.b.v) : ba;
        case 'mod':
          return e.b.k === 'nat' && e.b.v > 0 ? Math.min(ba, e.b.v - 1) : ba;
        case 'shr':
          return e.b.k === 'nat' ? (e.b.v >= 48 ? 0 : Math.floor(ba / 2 ** e.b.v)) : ba;
        case 'shl':
          if (ba === 0) return 0;
          return e.b.k === 'nat' && e.b.v < 48 ? ba * 2 ** e.b.v : Number.POSITIVE_INFINITY;
        case 'pow':
          if (bb === 0 || ba === 1) return 1;
          if (ba === 0) return 0;
          return bb <= 47 ? ba ** bb : Number.POSITIVE_INFINITY;
        case 'geom':
          if (bb === 0) return 0;
          if (ba === 0) return 1;
          if (ba === 1) return bb;
          return bb <= 48 ? (ba ** bb - 1) / (ba - 1) : Number.POSITIVE_INFINITY;
        case 'bit_or':
        case 'bit_xor':
          return bitwiseJoinUpperBound(ba, bb);
      }
    }
    case 'call': {
      const exp = expandStsInlineCall(e, condRules);
      if (exp !== null) {
        const tB = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
        const fB = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
        return Math.max(
          stsNatMaxBound(exp.trueExpr, tB, condRules, fnReturnBounds),
          stsNatMaxBound(exp.falseExpr, fB, condRules, fnReturnBounds),
        );
      }
      return fnReturnBounds?.get(e.f) ?? MAX_SAFE_NAT;
    }
    default:
      return MAX_SAFE_NAT;
  }
}

export function invertStsRel(op: Rel): Rel {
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

export function flipStsRel(op: Rel): Rel {
  switch (op) {
    case '<':
      return '>';
    case '<=':
      return '>=';
    case '>':
      return '<';
    case '>=':
      return '<=';
    case '==':
    case '!=':
      return op;
  }
}

function clampBoundMap(
  base: ReadonlyMap<string, number>,
  varName: string,
  newCap: number,
): ReadonlyMap<string, number> {
  const safeCap = Math.max(0, Math.min(MAX_SAFE_NAT, Math.floor(newCap)));
  const prev = base.get(varName) ?? MAX_SAFE_NAT;
  if (safeCap >= prev) return base;
  const next = new Map(base);
  next.set(varName, safeCap);
  return next;
}

export function refineStsBoundsForCond(
  cond: Expr,
  whenTrue: boolean,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): ReadonlyMap<string, number> {
  const exp = expandStsInlineCall(cond, condRules);
  if (exp !== null) {
    if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool' && exp.trueExpr.v !== exp.falseExpr.v) {
      const effectiveTrue = exp.trueExpr.v ? whenTrue : !whenTrue;
      return refineStsBoundsForCond(exp.cond, effectiveTrue, varBounds, condRules, fnReturnBounds);
    }
    if (whenTrue && exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
      const b1 = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
      return refineStsBoundsForCond(exp.trueExpr, true, b1, condRules, fnReturnBounds);
    }
    if (!whenTrue && exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
      const b1 = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
      return refineStsBoundsForCond(exp.falseExpr, false, b1, condRules, fnReturnBounds);
    }
    return varBounds;
  }
  if (cond.k !== 'cmp') return varBounds;

  const effectiveOp = whenTrue ? cond.op : invertStsRel(cond.op);
  const applyVarVsExpr = (
    lhs: Expr,
    op: Rel,
    rhs: Expr,
    cur: ReadonlyMap<string, number>,
  ): ReadonlyMap<string, number> => {
    if (lhs.k !== 'var') return cur;
    const rhsMax = stsNatMaxBound(rhs, cur, condRules, fnReturnBounds);
    if (!Number.isFinite(rhsMax)) return cur;
    if (op === '<') {
      return rhsMax <= 0 ? clampBoundMap(cur, lhs.n, 0) : clampBoundMap(cur, lhs.n, rhsMax - 1);
    }
    if (op === '<=' || op === '==') {
      return clampBoundMap(cur, lhs.n, rhsMax);
    }
    return cur;
  };

  let out = applyVarVsExpr(cond.a, effectiveOp, cond.b, varBounds);
  out = applyVarVsExpr(cond.b, flipStsRel(effectiveOp), cond.a, out);
  return out;
}

export function refineStsBoundsForNatMatch(
  scrut: string,
  predBind: string | undefined,
  arm: 'Zero' | 'Succ',
  varBounds: ReadonlyMap<string, number>,
): ReadonlyMap<string, number> {
  if (arm === 'Zero') {
    return clampBoundMap(varBounds, scrut, 0);
  }
  if (predBind === undefined) return varBounds;
  const scrutMax = varBounds.get(scrut) ?? MAX_SAFE_NAT;
  const next = new Map(varBounds);
  next.set(predBind, Math.max(0, Math.min(MAX_SAFE_NAT, scrutMax - 1)));
  return next;
}
