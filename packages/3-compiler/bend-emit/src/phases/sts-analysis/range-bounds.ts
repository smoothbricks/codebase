// Bit-width interval upper-bound analysis and path-sensitive guard bound refinement for STS/TS.
import { children, type Expr, MAX_SAFE_NAT, type Rel, substExpr } from '../ir.js';
import type { StsCondInlineRule, StsEmitCtx } from './types-and-helpers.js';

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
      if (e.op === 'to_nat') return 0xffffffff;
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
          return ba;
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
        return Math.max(
          stsNatMaxBound(exp.trueExpr, varBounds, condRules, fnReturnBounds),
          stsNatMaxBound(exp.falseExpr, varBounds, condRules, fnReturnBounds),
        );
      }
      return fnReturnBounds?.get(e.f) ?? MAX_SAFE_NAT;
    }
    default:
      return MAX_SAFE_NAT;
  }
}

function invertRel(op: Rel): Rel {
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

function flipRel(op: Rel): Rel {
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

/**
 * Path-sensitively refine variable upper bounds when `cond` evaluates to `whenTrue` (`true` or `false`).
 * Soundly handles `x < E`, `x <= E`, `x === E`, swapped `E > x` / `E >= x` / `E === x`,
 * and boolean negation wrappers (`condRules` `Bool.not` -> `cond ? False : True`).
 */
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
      // Logical AND (`a ? b : false` is true => BOTH `a` and `b` are true!)
      const b1 = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
      return refineStsBoundsForCond(exp.trueExpr, true, b1, condRules, fnReturnBounds);
    }
    if (!whenTrue && exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
      // Logical OR (`a ? true : b` is false => BOTH `a` and `b` are false!)
      const b1 = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
      return refineStsBoundsForCond(exp.falseExpr, false, b1, condRules, fnReturnBounds);
    }
    return varBounds;
  }
  if (cond.k !== 'cmp') return varBounds;

  const effectiveOp = whenTrue ? cond.op : invertRel(cond.op);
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
  out = applyVarVsExpr(cond.b, flipRel(effectiveOp), cond.a, out);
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

export function exprReadsVarName(e: Expr, name: string): boolean {
  if (e.k === 'var') return e.n === name;
  return children(e).some((c) => exprReadsVarName(c, name));
}

export function stsNatSubtreeMayOverflow(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): boolean {
  const exp = expandStsInlineCall(e, condRules);
  if (exp !== null) {
    if (stsNatSubtreeMayOverflow(exp.cond, varBounds, condRules, fnReturnBounds)) return true;
    const tB = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
    const fB = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
    return (
      stsNatSubtreeMayOverflow(exp.trueExpr, tB, condRules, fnReturnBounds) ||
      stsNatSubtreeMayOverflow(exp.falseExpr, fB, condRules, fnReturnBounds)
    );
  }
  if (e.k === 'natbin' && (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom')) {
    if (stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT) return true;
  }
  if (e.k === 'natun' && (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra')) {
    if (stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT) return true;
  }
  return children(e).some((c) => stsNatSubtreeMayOverflow(c, varBounds, condRules, fnReturnBounds));
}

export function canSingleCheckMonotoneF64(
  root: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): boolean {
  if (stsNatMaxBound(root, varBounds, condRules, fnReturnBounds) > Number.MAX_SAFE_INTEGER) return false;
  const check = (e: Expr): boolean => {
    if (!stsNatSubtreeMayOverflow(e, varBounds, condRules, fnReturnBounds)) return true;
    if (e.k === 'natbin' && e.op === 'add') return check(e.a) && check(e.b);
    if (e.k === 'natun' && e.op === 'double') return check(e.a);
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 1) return check(e.b);
      if (e.b.k === 'nat' && e.b.v >= 1) return check(e.a);
    }
    return false;
  };
  return check(root);
}

export function canEvalModU32(
  e: Expr,
  varBounds: ReadonlyMap<string, number>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): boolean {
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'booltonat':
    case 'var':
      return true;
    case 'u32tonat':
      return e.op === 'to_nat';
    case 'natun':
      return e.op === 'double' && canEvalModU32(e.a, varBounds, condRules, fnReturnBounds);
    case 'natbin':
      if (e.op === 'add' || e.op === 'mul') {
        return (
          canEvalModU32(e.a, varBounds, condRules, fnReturnBounds) &&
          canEvalModU32(e.b, varBounds, condRules, fnReturnBounds)
        );
      }
      if (
        e.op === 'min' ||
        e.op === 'max' ||
        e.op === 'sub' ||
        e.op === 'bit_and' ||
        e.op === 'bit_or' ||
        e.op === 'bit_xor'
      ) {
        return (
          stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds) <= 0xffffffff &&
          stsNatMaxBound(e.b, varBounds, condRules, fnReturnBounds) <= 0xffffffff &&
          canEvalModU32(e.a, varBounds, condRules, fnReturnBounds) &&
          canEvalModU32(e.b, varBounds, condRules, fnReturnBounds)
        );
      }
      if (e.op === 'shr' && e.b.k === 'nat' && e.b.v < 32) {
        return (
          stsNatMaxBound(e.a, varBounds, condRules, fnReturnBounds) <= 0xffffffff &&
          canEvalModU32(e.a, varBounds, condRules, fnReturnBounds)
        );
      }
      return false;
    default:
      return false;
  }
}

export function isGuaranteedStsU32Expr(root: Expr, ctx: StsEmitCtx): boolean {
  const stack: Expr[] = [root];
  for (;;) {
    const cur = stack.pop();
    if (cur === undefined) break;
    switch (cur.k) {
      case 'u32':
      case 'u32bin':
      case 'u32un':
      case 'u32shift':
      case 'u32fromnat':
      case 'booltonat':
        break;
      case 'u32tonat':
        if (cur.op !== 'to_nat') return false;
        break;
      case 'nat':
        if (ctx.natRepr !== 'u32' && (cur.v < 0 || cur.v > 0xffffffff)) return false;
        break;
      case 'natbin':
      case 'natun':
        if (ctx.natRepr !== 'u32') return false;
        break;
      case 'var':
        if (!ctx.u32VarMap.has(cur.n) && !ctx.knownU32Vars.has(cur.n)) return false;
        break;
      case 'call': {
        if (ctx.u32RetFns?.has(cur.f) === true) break;
        const exp = expandStsInlineCall(cur, ctx.condRules);
        if (exp === null) return false;
        stack.push(exp.trueExpr, exp.falseExpr);
        break;
      }
      default:
        return false;
    }
  }
  return true;
}
