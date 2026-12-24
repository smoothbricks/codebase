// Nat binary and unary expression code generation with NonZero & relational-guard strength reduction for STS/TS.
import { type Expr, MAX_SAFE_NAT, powerOfTwoShiftU32, type Rel, rtId, tsRel } from '../../../phases/ir.js';
import {
  flipStsRel,
  isStsCheapAtom,
  type StsEmitCtx,
  stsExprMayThrow,
  stsExprProvenGe,
  stsLowerEnvFromCtx,
  stsNatMaxBound,
  stsNatMinBound,
  stsNatSubtreeMayOverflow,
} from '../../../phases/sts-analysis.js';
import { stsU32MulCode } from '../u32-expr.js';

export function stsEmitNatBinExpr(
  e: Expr & { readonly k: 'natbin' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
  u32CmpOp: (x: Expr, c: StsEmitCtx) => string = u32Op,
): string {
  const bMin = stsNatMinBound(e.b, stsLowerEnvFromCtx(ctx));
  if (ctx.natRepr === 'u32') {
    const aCode = e.a.k === 'booltonat' ? emitExpr(e.a, ctx) : u32Op(e.a, ctx);
    const bCode = e.b.k === 'booltonat' ? emitExpr(e.b, ctx) : u32Op(e.b, ctx);
    switch (e.op) {
      case 'add':
        return `((${aCode} + ${bCode}) >>> 0)`;
      case 'sub': {
        if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return '0';
        const ua = u32Op(e.a, ctx);
        if (e.b.k === 'nat' && e.b.v >>> 0 === 0) return ua;
        const ub = u32Op(e.b, ctx);
        if (stsExprProvenGe(e.a, e.b, ctx)) return `((${ua} - ${ub}) >>> 0)`;
        return `(${u32CmpOp(e.a, ctx)} > ${u32CmpOp(e.b, ctx)} ? ((${ua} - ${ub}) >>> 0) : 0)`;
      }
      case 'min': {
        if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return u32Op(e.a, ctx);
        if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.a, ctx)) return u32Op(e.b, ctx);
        const ua = u32Op(e.a, ctx);
        const ub = u32Op(e.b, ctx);
        return `(${u32CmpOp(e.a, ctx)} < ${u32CmpOp(e.b, ctx)} ? ${ua} : ${ub})`;
      }
      case 'max': {
        if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.b, ctx)) return u32Op(e.a, ctx);
        if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx)) return u32Op(e.b, ctx);
        const ua = u32Op(e.a, ctx);
        const ub = u32Op(e.b, ctx);
        return `(${u32CmpOp(e.a, ctx)} > ${u32CmpOp(e.b, ctx)} ? ${ua} : ${ub})`;
      }
      case 'mul':
        return stsU32MulCode(u32Op(e.a, ctx), e.a, u32Op(e.b, ctx), e.b);
      case 'bit_and':
        return `((${u32Op(e.a, ctx)} & ${u32Op(e.b, ctx)}) >>> 0)`;
      case 'bit_or':
        return `((${u32Op(e.a, ctx)} | ${u32Op(e.b, ctx)}) >>> 0)`;
      case 'bit_xor':
        return `((${u32Op(e.a, ctx)} ^ ${u32Op(e.b, ctx)}) >>> 0)`;
      case 'shl':
        if (e.b.k === 'nat') {
          const sh = e.b.v >>> 0;
          if (sh >= 32) return '0';
          const ua = u32Op(e.a, ctx);
          return sh === 0 ? ua : `((${ua} << ${sh}) >>> 0)`;
        }
        if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
          const ua = u32Op(e.a, ctx);
          const ub = u32Op(e.b, ctx);
          return `(${u32CmpOp(e.b, ctx)} >= 32 ? 0 : ((${ua} << ${ub}) >>> 0))`;
        }
        ctx.used.natOps.add('shl');
        return `${rtId('nat_shl')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
      case 'shr':
        if (e.b.k === 'nat') {
          const sh = e.b.v >>> 0;
          if (sh >= 32) return '0';
          const ua = u32Op(e.a, ctx);
          return sh === 0 ? ua : `(${ua} >>> ${sh})`;
        }
        if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
          const ua = u32Op(e.a, ctx);
          const ub = u32Op(e.b, ctx);
          return `(${u32CmpOp(e.b, ctx)} >= 32 ? 0 : (${ua} >>> ${ub}))`;
        }
        ctx.used.natOps.add('shr');
        return `${rtId('nat_shr')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
      case 'div':
        if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
          const ua = u32Op(e.a, ctx);
          const sh = powerOfTwoShiftU32(e.b.v);
          if (sh !== null) return sh === 0 ? ua : `(${ua} >>> ${sh})`;
          return `(Math.floor(${ua} / ${e.b.v >>> 0}) >>> 0)`;
        }
        if (bMin >= 1) {
          return `(Math.floor(${u32Op(e.a, ctx)} / ${u32Op(e.b, ctx)}) >>> 0)`;
        }
        ctx.used.natOps.add('div');
        return `${rtId('nat_div')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
      case 'mod':
        if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
          const ua = u32Op(e.a, ctx);
          const sh = powerOfTwoShiftU32(e.b.v);
          if (sh !== null) return sh === 0 ? '0' : `((${ua} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
          return `((${ua} % ${e.b.v >>> 0}) >>> 0)`;
        }
        if (bMin >= 1) {
          return `((${u32Op(e.a, ctx)} % ${u32Op(e.b, ctx)}) >>> 0)`;
        }
        ctx.used.natOps.add('mod');
        return `${rtId('nat_mod')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
      case 'pow':
        ctx.used.natOps.add('pow');
        return `${rtId('nat_pow')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
      case 'geom':
        if (e.a.k === 'nat' && e.a.v >>> 0 === 2 && isStsCheapAtom(e.b)) {
          const ub = u32Op(e.b, ctx);
          const cb = u32CmpOp(e.b, ctx);
          return `(${cb} === 0 ? 0 : (${cb} >= 32 ? 4294967295 : (((1 << ${ub}) - 1) >>> 0)))`;
        }
        ctx.used.natOps.add('geom');
        return `${rtId('nat_geom')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    }
  }
  const maxB = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
  switch (e.op) {
    case 'add':
      if (ctx.isSts && maxB <= 0x7fffffff && isInt32StsOperand(e.a, ctx) && isInt32StsOperand(e.b, ctx)) {
        return `((${emitExpr(e.a, ctx)} + ${emitExpr(e.b, ctx)}) | 0)`;
      }
      if (maxB <= MAX_SAFE_NAT) return `(${emitExpr(e.a, ctx)} + ${emitExpr(e.b, ctx)})`;
      ctx.used.natOps.add('add');
      return `${rtId('nat_add')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'mul':
      if (
        e.a.k === 'nat' &&
        e.a.v === 0 &&
        !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)
      )
        return '0';
      if (
        e.b.k === 'nat' &&
        e.b.v === 0 &&
        !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)
      )
        return '0';
      if (maxB <= MAX_SAFE_NAT) return `(${emitExpr(e.a, ctx)} * ${emitExpr(e.b, ctx)})`;
      ctx.used.natOps.add('mul');
      return `${rtId('nat_mul')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'sub': {
      if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return '0';
      const aCode = emitExpr(e.a, ctx);
      if (e.b.k === 'nat' && e.b.v === 0) return aCode;
      if (stsExprProvenGe(e.a, e.b, ctx)) {
        const bCode = e.b.k === 'nat' && e.b.v === 1 ? '1' : emitExpr(e.b, ctx);
        return `(${aCode} - ${bCode})`;
      }
      if (!ctx.isSts && !isStsCheapAtom(e.a)) {
        const bCode = e.b.k === 'nat' && e.b.v === 1 ? '1' : emitExpr(e.b, ctx);
        return `Math.max(0, ${aCode} - ${bCode})`;
      }
      if (e.b.k === 'nat' && e.b.v === 1) {
        return `(${aCode} > 0 ? (${aCode} - 1) : 0)`;
      }
      const bCode = emitExpr(e.b, ctx);
      if (!ctx.isSts && !isStsCheapAtom(e.b)) return `Math.max(0, ${aCode} - ${bCode})`;
      return `(${aCode} > ${bCode} ? (${aCode} - ${bCode}) : 0)`;
    }
    case 'min': {
      if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return emitExpr(e.a, ctx);
      if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.a, ctx)) return emitExpr(e.b, ctx);
      const aCode = emitExpr(e.a, ctx);
      const bCode = emitExpr(e.b, ctx);
      if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.min(${aCode}, ${bCode})`;
      return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
    }
    case 'max': {
      if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.b, ctx)) return emitExpr(e.a, ctx);
      if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx)) return emitExpr(e.b, ctx);
      const aCode = emitExpr(e.a, ctx);
      const bCode = emitExpr(e.b, ctx);
      if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.max(${aCode}, ${bCode})`;
      return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
    }
    case 'shr':
      if (e.b.k === 'nat') {
        if (e.b.v >= 48) return '0';
        if (e.b.v === 0) return emitExpr(e.a, ctx);
        if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff && e.b.v < 32) {
          return `(${u32Op(e.a, ctx)} >>> ${e.b.v})`;
        }
        return `Math.floor(${emitExpr(e.a, ctx)} / ${2 ** e.b.v})`;
      }
      ctx.used.natOps.add('shr');
      return `${rtId('nat_shr')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'div':
      if (e.b.k === 'nat' && e.b.v > 0) {
        if (e.b.v === 1) return emitExpr(e.a, ctx);
        if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff) {
          const sh = powerOfTwoShiftU32(e.b.v);
          if (sh !== null) return `(${u32Op(e.a, ctx)} >>> ${sh})`;
        }
        return `Math.floor(${emitExpr(e.a, ctx)} / ${e.b.v})`;
      }
      if (bMin >= 1) {
        return `Math.floor(${emitExpr(e.a, ctx)} / ${emitExpr(e.b, ctx)})`;
      }
      ctx.used.natOps.add('div');
      return `${rtId('nat_div')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'mod':
      if (e.b.k === 'nat' && e.b.v > 0) {
        if (e.b.v === 1) return '0';
        if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff) {
          const sh = powerOfTwoShiftU32(e.b.v);
          if (sh !== null) return `((${u32Op(e.a, ctx)} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
        }
        return `(${emitExpr(e.a, ctx)} % ${e.b.v})`;
      }
      if (bMin >= 1) {
        return `(${emitExpr(e.a, ctx)} % ${emitExpr(e.b, ctx)})`;
      }
      ctx.used.natOps.add('mod');
      return `${rtId('nat_mod')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'shl':
      if (e.b.k === 'nat') {
        if (e.b.v === 0) return emitExpr(e.a, ctx);
        if (maxB <= 0xffffffff && e.b.v < 32) {
          return `((${u32Op(e.a, ctx)} << ${e.b.v}) >>> 0)`;
        }
        if (maxB <= MAX_SAFE_NAT && e.b.v < 48) {
          return `(${emitExpr(e.a, ctx)} * ${2 ** e.b.v})`;
        }
      }
      ctx.used.natOps.add('shl');
      return `${rtId('nat_shl')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'bit_and':
      if (
        e.b.k === 'nat' &&
        e.b.v === 0 &&
        !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)
      )
        return '0';
      if (
        e.a.k === 'nat' &&
        e.a.v === 0 &&
        !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)
      )
        return '0';
      if (
        stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff ||
        stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff
      ) {
        return `((${u32Op(e.a, ctx)} & ${u32Op(e.b, ctx)}) >>> 0)`;
      }
      ctx.used.natOps.add('bit_and');
      return `${rtId('nat_bit_and')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'bit_or':
      if (
        stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff &&
        stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff
      ) {
        return `((${u32Op(e.a, ctx)} | ${u32Op(e.b, ctx)}) >>> 0)`;
      }
      ctx.used.natOps.add('bit_or');
      return `${rtId('nat_bit_or')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    case 'bit_xor':
      if (
        stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff &&
        stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) <= 0xffffffff
      ) {
        return `((${u32Op(e.a, ctx)} ^ ${u32Op(e.b, ctx)}) >>> 0)`;
      }
      ctx.used.natOps.add('bit_xor');
      return `${rtId('nat_bit_xor')}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
    default:
      ctx.used.natOps.add(e.op);
      return `${rtId(`nat_${e.op}`)}(${emitExpr(e.a, ctx)}, ${emitExpr(e.b, ctx)})`;
  }
}

export function stsEmitNatUnExpr(
  e: Expr & { readonly k: 'natun' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
  u32Op: (x: Expr, c: StsEmitCtx) => string,
): string {
  const aMin = stsNatMinBound(e.a, stsLowerEnvFromCtx(ctx));
  if (ctx.natRepr === 'u32' && e.op === 'double') {
    return `((${u32Op(e.a, ctx)} << 1) >>> 0)`;
  }
  if (ctx.natRepr === 'u32' && e.op === 'bit_len') {
    return `((32 - Math.clz32(${u32Op(e.a, ctx)})) >>> 0)`;
  }
  if (ctx.natRepr === 'u32' && e.op === 'log2' && isStsCheapAtom(e.a)) {
    const ua = u32Op(e.a, ctx);
    if (aMin >= 1) return `((31 - Math.clz32(${ua})) >>> 0)`;
    return `(${ua} === 0 ? 0 : ((31 - Math.clz32(${ua})) >>> 0))`;
  }
  if (ctx.natRepr === 'u32' && e.op === 'prefix_xor' && isStsCheapAtom(e.a)) {
    const ua = u32Op(e.a, ctx);
    return `(((${ua} & 3) === 0 ? 0 : (${ua} & 3) === 1 ? (${ua} - 1) >>> 0 : (${ua} & 3) === 2 ? 1 : ${ua}) >>> 0)`;
  }
  if (ctx.natRepr === 'u32' && e.op === 'tri' && isStsCheapAtom(e.a)) {
    const ua = u32Op(e.a, ctx);
    return `((((${ua} & 1) === 0 ? Math.imul(${ua} >>> 1, (${ua} - 1) | 0) : Math.imul(${ua} | 0, (${ua} - 1) >>> 1)) >>> 0))`;
  }
  if (ctx.natRepr !== 'u32') {
    const aMax = stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
    const eMax = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
    if (e.op === 'double' && eMax <= MAX_SAFE_NAT) {
      return `(${emitExpr(e.a, ctx)} * 2)`;
    }
    if (e.op === 'tri' && eMax <= MAX_SAFE_NAT && isStsCheapAtom(e.a)) {
      const ac = emitExpr(e.a, ctx);
      if (aMin >= 1) return `((${ac} * (${ac} - 1)) / 2)`;
      return `(${ac} <= 1 ? 0 : ((${ac} * (${ac} - 1)) / 2))`;
    }
    if (e.op === 'bit_len' && aMax <= 0xffffffff) {
      return `(32 - Math.clz32(${u32Op(e.a, ctx)}))`;
    }
    if (e.op === 'log2' && aMax <= 0xffffffff && isStsCheapAtom(e.a)) {
      const ua = u32Op(e.a, ctx);
      if (aMin >= 1) return `(31 - Math.clz32(${ua}))`;
      return `(${ua} === 0 ? 0 : (31 - Math.clz32(${ua})))`;
    }
  }
  ctx.used.natOps.add(e.op);
  return `${rtId(`nat_${e.op}`)}(${emitExpr(e.a, ctx)})`;
}

function isInt32StsOperand(e: Expr, ctx: StsEmitCtx): boolean {
  if (e.k === 'nat') return e.v >= 0 && e.v <= 0x7fffffff;
  if (e.k === 'var') {
    const resolved = ctx.varCopyMap?.get(e.n) ?? e.n;
    return ctx.int32LocalVars?.has(resolved) === true;
  }
  return false;
}

function tryReduceNatSubCmp(
  lhs: Expr,
  op: Rel,
  rhs: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string | null {
  if (lhs.k !== 'natbin' || lhs.op !== 'sub') return null;
  if (stsExprMayThrow(lhs.a, ctx) || stsExprMayThrow(lhs.b, ctx) || stsExprMayThrow(rhs, ctx)) return null;
  const yMax = stsNatMaxBound(lhs.b, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
  const bMax = stsNatMaxBound(rhs, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds);
  if (yMax + bMax > Number.MAX_SAFE_INTEGER) return null;
  const rhsIsZero = rhs.k === 'nat' && rhs.v === 0;
  if (rhsIsZero) {
    if (op === '>' || op === '!=') return `(${emitExpr(lhs.a, ctx)} > ${emitExpr(lhs.b, ctx)})`;
    if (op === '<=' || op === '==') return `(${emitExpr(lhs.a, ctx)} <= ${emitExpr(lhs.b, ctx)})`;
    return null;
  }
  const sumRhs = `(${emitExpr(lhs.b, ctx)} + ${emitExpr(rhs, ctx)})`;
  if (op === '>' || op === '<=') return `(${emitExpr(lhs.a, ctx)} ${tsRel(op)} ${sumRhs})`;
  const bMin = stsNatMinBound(rhs, stsLowerEnvFromCtx(ctx));
  if (bMin >= 1 && (op === '>=' || op === '<')) {
    return `(${emitExpr(lhs.a, ctx)} ${tsRel(op)} ${sumRhs})`;
  }
  return null;
}

export function stsEmitNatCmpExpr(
  e: Expr & { readonly k: 'cmp' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string {
  const r1 = tryReduceNatSubCmp(e.a, e.op, e.b, ctx, emitExpr);
  if (r1 !== null) return r1;
  const r2 = tryReduceNatSubCmp(e.b, flipStsRel(e.op), e.a, ctx, emitExpr);
  if (r2 !== null) return r2;
  return `(${emitExpr(e.a, ctx)} ${tsRel(e.op)} ${emitExpr(e.b, ctx)})`;
}
