// UInt32 / monotone-F64 arithmetic lowering and contiguous equality-chain range collapse for STS/TS.
import { type Expr, MAX_SAFE_NAT, powerOfTwoShiftU32, type Ty } from '../../phases/ir.js';
import {
  expandStsInlineCall,
  isGuaranteedStsU32Expr,
  type StsEmitCtx,
  type StsNatRepr,
} from '../../phases/sts-analysis.js';

export function stsU32Operand(e: Expr, ctx: StsEmitCtx, emitExpr: (x: Expr, c: StsEmitCtx) => string): string {
  return isGuaranteedStsU32Expr(e, ctx) ? emitExpr(e, ctx) : `((${emitExpr(e, ctx)}) >>> 0)`;
}

export function stsU32CmpOperand(e: Expr, ctx: StsEmitCtx, emitExpr: (x: Expr, c: StsEmitCtx) => string): string {
  if (!ctx.isSts) return stsU32Operand(e, ctx, emitExpr);
  if (e.k === 'u32' || e.k === 'nat') {
    const v = e.v >>> 0;
    return v <= 0x7fffffff ? String(v) : `(${v} >>> 0)`;
  }
  const code = stsU32Operand(e, ctx, emitExpr);
  return / >>> \d+\)$/.test(code) ? code : `(${code} >>> 0)`;
}

export function stsU32MulCode(lhsCode: string, lhsExpr: Expr, rhsCode: string, rhsExpr: Expr): string {
  const cL = lhsExpr.k === 'nat' || lhsExpr.k === 'u32' ? lhsExpr.v >>> 0 : null;
  const cR = rhsExpr.k === 'nat' || rhsExpr.k === 'u32' ? rhsExpr.v >>> 0 : null;
  if (cL === 0 || cR === 0) return '0';
  if (cL !== null) {
    const sh = powerOfTwoShiftU32(cL);
    if (sh !== null) return sh === 0 ? rhsCode : `((${rhsCode} << ${sh}) >>> 0)`;
  }
  if (cR !== null) {
    const sh = powerOfTwoShiftU32(cR);
    if (sh !== null) return sh === 0 ? lhsCode : `((${lhsCode} << ${sh}) >>> 0)`;
  }
  return `(Math.imul(${lhsCode}, ${rhsCode}) >>> 0)`;
}

export function stsModU32Expr(e: Expr, ctx: StsEmitCtx, emitExpr: (x: Expr, c: StsEmitCtx) => string): string {
  switch (e.k) {
    case 'nat':
    case 'u32':
      return String(e.v >>> 0);
    case 'booltonat':
      return `(${emitExpr(e.a, ctx)} ? 1 : 0)`;
    case 'var': {
      const resolved = ctx.varCopyMap?.get(e.n) ?? e.n;
      const vCode = ctx.fieldAccessMap?.get(resolved)?.expr ?? ctx.u32VarMap.get(resolved) ?? resolved;
      return ctx.u32VarMap.has(resolved) || ctx.knownU32Vars.has(resolved) ? vCode : `(${vCode} >>> 0)`;
    }
    case 'u32tonat':
      return stsU32Operand(e.a, ctx, emitExpr);
    case 'natun':
      return `((${stsModU32Expr(e.a, ctx, emitExpr)} << 1) >>> 0)`;
    case 'natbin': {
      const aCode = stsModU32Expr(e.a, ctx, emitExpr);
      if (e.op === 'shr' && e.b.k === 'nat') {
        return e.b.v === 0 ? `(${aCode} >>> 0)` : `(${aCode} >>> ${e.b.v})`;
      }
      const bCode = stsModU32Expr(e.b, ctx, emitExpr);
      switch (e.op) {
        case 'add':
          return `((${aCode} + ${bCode}) >>> 0)`;
        case 'mul':
          return stsU32MulCode(aCode, e.a, bCode, e.b);
        case 'min':
          return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
        case 'max':
          return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
        case 'sub':
          return `(${aCode} > ${bCode} ? ((${aCode} - ${bCode}) >>> 0) : 0)`;
        case 'bit_and':
          return `((${aCode} & ${bCode}) >>> 0)`;
        case 'bit_or':
          return `((${aCode} | ${bCode}) >>> 0)`;
        case 'bit_xor':
          return `((${aCode} ^ ${bCode}) >>> 0)`;
        default:
          return `((${emitExpr(e, ctx)}) >>> 0)`;
      }
    }
    default:
      return stsU32Operand(e, ctx, emitExpr);
  }
}

export function stsUncheckedF64MonotoneExpr(
  e: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string {
  if (e.k === 'natbin' && e.op === 'add') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx, emitExpr)} + ${stsUncheckedF64MonotoneExpr(e.b, ctx, emitExpr)})`;
  }
  if (e.k === 'natun' && e.op === 'double') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx, emitExpr)} * 2)`;
  }
  if (e.k === 'natbin' && e.op === 'mul') {
    if (e.a.k === 'nat' && e.a.v >= 1) return `(${e.a.v} * ${stsUncheckedF64MonotoneExpr(e.b, ctx, emitExpr)})`;
    if (e.b.k === 'nat' && e.b.v >= 1) return `(${stsUncheckedF64MonotoneExpr(e.a, ctx, emitExpr)} * ${e.b.v})`;
  }
  return emitExpr(e, ctx);
}

function extractVarEqConst(
  cond: Expr,
  natRepr: StsNatRepr,
): {
  readonly varExpr: { readonly k: 'var'; readonly n: string; readonly ty: Ty };
  readonly cmpTy: 'u32' | 'nat';
  readonly val: number;
} | null {
  if (cond.k !== 'cmp' || cond.op !== '==') return null;
  const parseLit = (x: Expr): number | null => {
    if (x.k === 'u32') return x.v >>> 0;
    if (x.k === 'nat') return natRepr === 'u32' ? x.v >>> 0 : x.v;
    return null;
  };
  if (cond.a.k === 'var' && (cond.a.ty.k === 'u32' || cond.a.ty.k === 'nat')) {
    const v = parseLit(cond.b);
    if (v !== null) return { varExpr: cond.a, cmpTy: cond.ty, val: v };
  }
  if (cond.b.k === 'var' && (cond.b.ty.k === 'u32' || cond.b.ty.k === 'nat')) {
    const v = parseLit(cond.a);
    if (v !== null) return { varExpr: cond.b, cmpTy: cond.ty, val: v };
  }
  return null;
}

function sameConstExpr(a: Expr, b: Expr, u32Mode: boolean): boolean {
  if (a.k === 'bool' && b.k === 'bool') return a.v === b.v;
  if ((a.k === 'nat' || a.k === 'u32') && (b.k === 'nat' || b.k === 'u32')) {
    return u32Mode ? a.v >>> 0 === b.v >>> 0 : a.v === b.v;
  }
  return false;
}

export function tryCollapseStsContiguousEqChain(
  root: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string | null {
  const firstExp = expandStsInlineCall(root, ctx.condRules);
  if (firstExp === null) return null;
  const firstEq = extractVarEqConst(firstExp.cond, ctx.natRepr);
  if (firstEq === null) return null;

  const arms: { readonly val: number; readonly trueExpr: Expr }[] = [{ val: firstEq.val, trueExpr: firstExp.trueExpr }];
  let elseExpr: Expr = firstExp.falseExpr;
  for (;;) {
    const resolvedElse = elseExpr.k === 'var' ? (ctx.letEnv.get(elseExpr.n) ?? elseExpr) : elseExpr;
    const nxtExp = expandStsInlineCall(resolvedElse, ctx.condRules);
    if (nxtExp === null) break;
    const nxtEq = extractVarEqConst(nxtExp.cond, ctx.natRepr);
    if (
      nxtEq === null ||
      nxtEq.varExpr.n !== firstEq.varExpr.n ||
      nxtEq.cmpTy !== firstEq.cmpTy ||
      nxtEq.val !== firstEq.val + arms.length
    ) {
      break;
    }
    arms.push({ val: nxtEq.val, trueExpr: nxtExp.trueExpr });
    elseExpr = nxtExp.falseExpr;
  }

  if (arms.length < 3) return null;
  const k0 = firstEq.val;
  const span = arms.length - 1;
  const u32Mode = firstEq.cmpTy === 'u32' || ctx.natRepr === 'u32';
  if (k0 < 0) return null;
  if (u32Mode ? k0 + span >= 0xffffffff : k0 + span > MAX_SAFE_NAT) return null;

  const t0 = arms[0]?.trueExpr;
  if (t0 === undefined) return null;
  const isConst =
    ((t0.k === 'nat' || t0.k === 'u32' || t0.k === 'bool') &&
      arms.every((a) => sameConstExpr(a.trueExpr, t0, u32Mode))) ||
    (t0.k === 'var' &&
      t0.n !== firstEq.varExpr.n &&
      arms.every((a) => a.trueExpr.k === 'var' && a.trueExpr.n === t0.n));
  const isIdentity = arms.every((a) => {
    if (a.trueExpr.k === 'var' && a.trueExpr.n === firstEq.varExpr.n) return true;
    if (a.trueExpr.k === 'nat' || a.trueExpr.k === 'u32') {
      return u32Mode ? a.trueExpr.v >>> 0 === a.val >>> 0 : a.trueExpr.v === a.val;
    }
    return false;
  });
  if (!isConst && !isIdentity) return null;

  let rangeCond: string;
  if (u32Mode) {
    const xOp = stsU32Operand(firstEq.varExpr, ctx, emitExpr);
    const xCmp = stsU32CmpOperand(firstEq.varExpr, ctx, emitExpr);
    const spanCode = ctx.isSts && span > 0x7fffffff ? `(${span} >>> 0)` : String(span);
    rangeCond = k0 === 0 ? `(${xCmp} <= ${spanCode})` : `(((${xOp} - ${k0}) >>> 0) <= ${spanCode})`;
  } else {
    const xOp = emitExpr(firstEq.varExpr, ctx);
    rangeCond = k0 === 0 ? `(${xOp} <= ${span})` : `((${xOp} >= ${k0}) && (${xOp} <= ${k0 + span}))`;
  }

  if (isConst && t0.k === 'bool' && elseExpr.k === 'bool') {
    if (t0.v && !elseExpr.v) return rangeCond;
    if (!t0.v && elseExpr.v) return `(!${rangeCond})`;
    return String(t0.v);
  }
  const thenCode = isConst
    ? emitExpr(t0, ctx)
    : u32Mode
      ? stsU32Operand(firstEq.varExpr, ctx, emitExpr)
      : emitExpr(firstEq.varExpr, ctx);
  const elseCode = emitExpr(elseExpr, ctx);
  return `(${rangeCond} ? ${thenCode} : ${elseCode})`;
}

function extractBitAndMaskTest(
  cond: Expr,
  ctx: StsEmitCtx,
): {
  readonly varExpr: { readonly k: 'var'; readonly n: string; readonly ty: Ty };
  readonly bitShift: number;
  readonly bitMask: number;
  readonly zeroBranchIsTrue: boolean;
} | null {
  if (cond.k !== 'cmp') return null;
  if (cond.ty !== 'u32' && ctx.natRepr !== 'u32') return null;
  const isZeroLit = (x: Expr): boolean => (x.k === 'u32' || x.k === 'nat') && x.v >>> 0 === 0;
  let andExpr: Expr | null = null;
  let zeroBranchIsTrue: boolean | null = null;
  if (cond.op === '==' || cond.op === '!=') {
    if (isZeroLit(cond.b)) {
      andExpr = cond.a;
      zeroBranchIsTrue = cond.op === '==';
    } else if (isZeroLit(cond.a)) {
      andExpr = cond.b;
      zeroBranchIsTrue = cond.op === '==';
    }
  } else if (cond.op === '>' && isZeroLit(cond.b)) {
    andExpr = cond.a;
    zeroBranchIsTrue = false;
  } else if (cond.op === '<' && isZeroLit(cond.a)) {
    andExpr = cond.b;
    zeroBranchIsTrue = false;
  }
  if (andExpr === null || zeroBranchIsTrue === null) return null;
  if ((andExpr.k !== 'u32bin' && andExpr.k !== 'natbin') || andExpr.op !== 'bit_and') return null;
  const parsePow2 = (x: Expr): { readonly sh: number; readonly mask: number } | null => {
    if (x.k !== 'u32' && x.k !== 'nat') return null;
    const sh = powerOfTwoShiftU32(x.v >>> 0);
    return sh === null ? null : { sh, mask: (1 << sh) >>> 0 };
  };
  if (andExpr.a.k === 'var') {
    const p = parsePow2(andExpr.b);
    if (p !== null) return { varExpr: andExpr.a, bitShift: p.sh, bitMask: p.mask, zeroBranchIsTrue };
  }
  if (andExpr.b.k === 'var') {
    const p = parsePow2(andExpr.a);
    if (p !== null) return { varExpr: andExpr.b, bitShift: p.sh, bitMask: p.mask, zeroBranchIsTrue };
  }
  return null;
}

export function tryCollapseStsBitImplicationParts(
  cond: Expr,
  trueExpr: Expr,
  falseExpr: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string | null {
  if (!ctx.isSts) return null;
  const test = extractBitAndMaskTest(cond, ctx);
  if (test === null) return null;
  const targetName = ctx.varCopyMap?.get(test.varExpr.n) ?? test.varExpr.n;
  const isTargetVar = (x: Expr): boolean => x.k === 'var' && (ctx.varCopyMap?.get(x.n) ?? x.n) === targetName;
  const zeroExpr = test.zeroBranchIsTrue ? trueExpr : falseExpr;
  const setExpr = test.zeroBranchIsTrue ? falseExpr : trueExpr;
  if (!isTargetVar(zeroExpr)) return null;
  if ((setExpr.k !== 'u32bin' && setExpr.k !== 'natbin') || setExpr.op !== 'bit_or') return null;
  let maskLit: number | null = null;
  if (isTargetVar(setExpr.a) && (setExpr.b.k === 'u32' || setExpr.b.k === 'nat')) {
    maskLit = setExpr.b.v >>> 0;
  } else if (isTargetVar(setExpr.b) && (setExpr.a.k === 'u32' || setExpr.a.k === 'nat')) {
    maskLit = setExpr.a.v >>> 0;
  }
  if (maskLit === null) return null;
  const impliedMask = (maskLit & ~test.bitMask) >>> 0;
  const xCode = stsU32Operand(test.varExpr, ctx, emitExpr);
  if (impliedMask === 0) return xCode;
  const bitExtract = test.bitShift === 0 ? `(${xCode} & 1)` : `((${xCode} >>> ${test.bitShift}) & 1)`;
  const singleImpliedShift = powerOfTwoShiftU32(impliedMask);
  if (singleImpliedShift !== null) {
    const shifted = singleImpliedShift === 0 ? bitExtract : `(${bitExtract} << ${singleImpliedShift})`;
    return `((${xCode} | ${shifted}) >>> 0)`;
  }
  const maskCode = impliedMask <= 0x7fffffff ? String(impliedMask) : `(${impliedMask} >>> 0)`;
  return `((${xCode} | ((0 - ${bitExtract}) & ${maskCode})) >>> 0)`;
}

export function tryCollapseStsBitImplication(
  root: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string | null {
  const exp = expandStsInlineCall(root, ctx.condRules);
  if (exp === null) return null;
  return tryCollapseStsBitImplicationParts(exp.cond, exp.trueExpr, exp.falseExpr, ctx, emitExpr);
}
