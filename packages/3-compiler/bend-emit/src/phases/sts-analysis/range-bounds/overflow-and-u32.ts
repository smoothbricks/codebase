// Nat 2^48 overflow detection, mod-2^32 algebraic equivalence, and guaranteed-UInt32 checks for STS/TS.
import { children, type Expr, MAX_SAFE_NAT } from '../../ir.js';
import type { StsCondInlineRule, StsEmitCtx } from '../types-and-helpers.js';
import { expandStsInlineCall, refineStsBoundsForCond, stsNatMaxBound } from './upper-bounds.js';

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

export function stsExprMayThrow(e: Expr, ctx: StsEmitCtx): boolean {
  const exp = expandStsInlineCall(e, ctx.condRules);
  if (exp !== null) {
    return stsExprMayThrow(exp.cond, ctx) || stsExprMayThrow(exp.trueExpr, ctx) || stsExprMayThrow(exp.falseExpr, ctx);
  }
  if (e.k === 'call') {
    if (
      ctx.noThrowFns?.has(e.f) !== true &&
      ctx.tagPredRules?.has(e.f) !== true &&
      ctx.nullaryEqRules?.has(e.f) !== true
    ) {
      return true;
    }
    return e.args.some((a) => stsExprMayThrow(a, ctx));
  }
  if (
    ctx.natRepr !== 'u32' &&
    ((e.k === 'natbin' && (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom')) ||
      (e.k === 'natun' && (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra'))) &&
    stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) > MAX_SAFE_NAT
  ) {
    return true;
  }
  return children(e).some((c) => stsExprMayThrow(c, ctx));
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
