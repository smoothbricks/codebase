// First-class U32 binary, unary, shift, and conversion lowering with NonZero aspect promotion for STS/TS.
import { type Expr, powerOfTwoShiftU32, rtId } from '../../../phases/ir.js';
import {
  canEvalModU32,
  type StsEmitCtx,
  stsExprMayThrow,
  stsExprProvenGe,
  stsLowerEnvFromCtx,
  stsNatMinBound,
  stsNatSubtreeMayOverflow,
  u32ModMaskExpr,
} from '../../../phases/sts-analysis.js';
import { stsModU32Expr, stsU32MulCode } from '../u32-expr.js';

export function stsEmitU32BinExpr(
  e: Expr & { readonly k: 'u32bin' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
  u32CmpOp: (x: Expr, c: StsEmitCtx) => string = u32Op,
): string {
  if (e.op === 'div' && e.b.k === 'u32' && e.b.v >>> 0 > 0) {
    const sh = powerOfTwoShiftU32(e.b.v);
    if (sh !== null) {
      const ua = u32Op(e.a, ctx);
      return sh === 0 ? ua : `(${ua} >>> ${sh})`;
    }
  }
  const maskCode = e.op === 'mod' ? u32ModMaskExpr(e.b) : '';
  if (maskCode !== '') {
    return `((${u32Op(e.a, ctx)} & ${maskCode}) >>> 0)`;
  }
  if (e.op === 'div' || e.op === 'mod') {
    const bMin = stsNatMinBound(e.b, stsLowerEnvFromCtx(ctx));
    const isNz = (e.b.k === 'u32' && e.b.v >>> 0 !== 0) || bMin >= 1;
    if (e.op === 'div') {
      if (isNz) ctx.used.divNz = true;
      else ctx.used.div = true;
    } else if (isNz) {
      ctx.used.modNz = true;
    } else {
      ctx.used.mod = true;
    }
    if (isNz) {
      return `${rtId(`u32_${e.op}_nz`)}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    }
    return `${rtId(`u32_${e.op}`)}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
  }
  if (e.op === 'min') {
    if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return u32Op(e.a, ctx);
    if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.a, ctx)) return u32Op(e.b, ctx);
  }
  if (e.op === 'max') {
    if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.b, ctx)) return u32Op(e.a, ctx);
    if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx)) return u32Op(e.b, ctx);
  }
  const ua = u32Op(e.a, ctx);
  const ub = u32Op(e.b, ctx);
  switch (e.op) {
    case 'add':
      return `((${ua} + ${ub}) >>> 0)`;
    case 'sub':
      return `((${ua} - ${ub}) >>> 0)`;
    case 'mul':
      return stsU32MulCode(ua, e.a, ub, e.b);
    case 'bit_and': {
      const cA = /^\d+$/.test(ua) ? Number(ua) >>> 0 : e.a.k === 'u32' || e.a.k === 'nat' ? e.a.v >>> 0 : null;
      const cB = /^\d+$/.test(ub) ? Number(ub) >>> 0 : e.b.k === 'u32' || e.b.k === 'nat' ? e.b.v >>> 0 : null;
      if ((cA === 0 && !stsExprMayThrow(e.b, ctx)) || (cB === 0 && !stsExprMayThrow(e.a, ctx))) return '0';
      if (cA === 0xffffffff) return ub;
      if (cB === 0xffffffff) return ua;
      if (
        cB !== null &&
        (e.a.k === 'u32bin' || e.a.k === 'natbin') &&
        e.a.op === 'bit_and' &&
        (e.a.b.k === 'u32' || e.a.b.k === 'nat') &&
        (e.a.b.v & cB) >>> 0 === e.a.b.v >>> 0
      ) {
        return ua;
      }
      return `((${ua} & ${ub}) >>> 0)`;
    }
    case 'bit_or': {
      const cA = e.a.k === 'u32' || e.a.k === 'nat' ? e.a.v >>> 0 : null;
      const cB = e.b.k === 'u32' || e.b.k === 'nat' ? e.b.v >>> 0 : null;
      if (cA === 0) return ub;
      if (cB === 0) return ua;
      return `((${ua} | ${ub}) >>> 0)`;
    }
    case 'bit_xor': {
      const cA = e.a.k === 'u32' || e.a.k === 'nat' ? e.a.v >>> 0 : null;
      const cB = e.b.k === 'u32' || e.b.k === 'nat' ? e.b.v >>> 0 : null;
      if (cA === 0) return ub;
      if (cB === 0) return ua;
      return `((${ua} ^ ${ub}) >>> 0)`;
    }
    case 'min':
      return `(${u32CmpOp(e.a, ctx)} < ${u32CmpOp(e.b, ctx)} ? ${ua} : ${ub})`;
    case 'max':
      return `(${u32CmpOp(e.a, ctx)} > ${u32CmpOp(e.b, ctx)} ? ${ua} : ${ub})`;
  }
}

export function stsEmitU32UnExpr(
  e: Expr & { readonly k: 'u32un' },
  ctx: StsEmitCtx,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
): string {
  const ua = u32Op(e.a, ctx);
  switch (e.op) {
    case 'inc':
      return `((${ua} + 1) >>> 0)`;
    case 'not':
      return `((~${ua}) >>> 0)`;
    case 'shl1':
      return `((${ua} << 1) >>> 0)`;
    case 'shr1':
      return `(${ua} >>> 1)`;
  }
}

export function stsEmitU32ShiftExpr(
  e: Expr & { readonly k: 'u32shift' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
): string {
  if (e.b.k === 'nat') {
    if (e.b.v >= 32) return '0';
    const ua = u32Op(e.a, ctx);
    if (e.b.v === 0) return ua;
    return e.op === 'shl' ? `((${ua} << ${e.b.v}) >>> 0)` : `(${ua} >>> ${e.b.v})`;
  }
  ctx.used.u32Ops.add(e.op);
  return `${rtId(`u32_${e.op}`)}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
}

export function stsEmitU32FromNatExpr(
  e: Expr & { readonly k: 'u32fromnat' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
): string {
  if (ctx.natRepr === 'u32') return u32Op(e.a, ctx);
  if (
    !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules) &&
    canEvalModU32(e.a, ctx.varMaxBounds, ctx.condRules)
  ) {
    return stsModU32Expr(e.a, ctx, emitExpr);
  }
  return u32Op(e.a, ctx);
}
