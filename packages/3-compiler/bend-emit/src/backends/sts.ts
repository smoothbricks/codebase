// Scoped TypeScript (--sts-module) and Production TypeScript (--proven-kernel --ts-module) code emitter.
import { simplifyLinearNatExpr } from '../phases/canonical-superopt.js';
import { adtCtors, ctorInfoFor } from '../phases/frontend.js';
import {
  type AdtTagPredRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  type NullaryAdtEqRule,
} from '../phases/interproc-superopt.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  BEND_REVISION,
  children,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  id,
  isExhaustiveNatMatch,
  MAX_SAFE_NAT,
  NAT,
  type NatBinOp,
  type NatUnOp,
  powerOfTwoShiftU32,
  type Program,
  type RecordTrmcSpec,
  refuse,
  rtId,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tsRel,
  type Ty,
  tyName,
  type U32Op,
} from '../phases/ir.js';
import {
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../phases/loop-superopt.js';
import { structuralNatTailOrPolyMulti, verifyMultiNatExprCandidate } from '../phases/recurrence-superopt.js';
import {
  canEvalModU32,
  canSingleCheckMonotoneF64,
  computeNoThrowFns,
  expandStsInlineCall,
  hoistStsTernaryOperands,
  initialFnVarBounds,
  inlineStsPureScalarFns,
  isGuaranteedStsU32Expr,
  isStsCheapAtom,
  stsAmbientTypes,
  type StsCondInlineRule,
  type StsEmitCtx,
  stsNatHelpers,
  stsNatMaxBound,
  type StsNatRepr,
  stsNatSubtreeMayOverflow,
  stsTy,
  stsU32Helpers,
  type StsUsedHelpers,
  u32ModMaskExpr,
} from '../phases/sts-analysis.js';

function stsU32Operand(e: Expr, ctx: StsEmitCtx): string {
  return isGuaranteedStsU32Expr(e, ctx) ? stsExpr(e, ctx) : `((${stsExpr(e, ctx)}) >>> 0)`;
}

function stsU32MulCode(lhsCode: string, lhsExpr: Expr, rhsCode: string, rhsExpr: Expr): string {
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

function stsModU32Expr(e: Expr, ctx: StsEmitCtx): string {
  switch (e.k) {
    case 'nat':
    case 'u32':
      return String(e.v >>> 0);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'var':
      return ctx.u32VarMap.get(e.n) ?? (ctx.knownU32Vars.has(e.n) ? e.n : `(${e.n} >>> 0)`);
    case 'u32tonat':
      return stsU32Operand(e.a, ctx);
    case 'natun':
      return `((${stsModU32Expr(e.a, ctx)} << 1) >>> 0)`;
    case 'natbin': {
      const aCode = stsModU32Expr(e.a, ctx);
      if (e.op === 'shr' && e.b.k === 'nat') {
        return e.b.v === 0 ? `(${aCode} >>> 0)` : `(${aCode} >>> ${e.b.v})`;
      }
      const bCode = stsModU32Expr(e.b, ctx);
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
          return `((${stsExpr(e, ctx)}) >>> 0)`;
      }
    }
    default:
      return stsU32Operand(e, ctx);
  }
}

function stsUncheckedF64MonotoneExpr(e: Expr, ctx: StsEmitCtx): string {
  if (e.k === 'natbin' && e.op === 'add') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} + ${stsUncheckedF64MonotoneExpr(e.b, ctx)})`;
  }
  if (e.k === 'natun' && e.op === 'double') {
    return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} * 2)`;
  }
  if (e.k === 'natbin' && e.op === 'mul') {
    if (e.a.k === 'nat' && e.a.v >= 1) return `(${e.a.v} * ${stsUncheckedF64MonotoneExpr(e.b, ctx)})`;
    if (e.b.k === 'nat' && e.b.v >= 1) return `(${stsUncheckedF64MonotoneExpr(e.a, ctx)} * ${e.b.v})`;
  }
  return stsExpr(e, ctx);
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

function tryCollapseStsContiguousEqChain(root: Expr, ctx: StsEmitCtx): string | null {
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
    const xOp = stsU32Operand(firstEq.varExpr, ctx);
    rangeCond = k0 === 0 ? `(${xOp} <= ${span})` : `(((${xOp} - ${k0}) >>> 0) <= ${span})`;
  } else {
    const xOp = stsExpr(firstEq.varExpr, ctx);
    rangeCond = k0 === 0 ? `(${xOp} <= ${span})` : `((${xOp} >= ${k0}) && (${xOp} <= ${k0 + span}))`;
  }

  if (isConst && t0.k === 'bool' && elseExpr.k === 'bool') {
    if (t0.v && !elseExpr.v) return rangeCond;
    if (!t0.v && elseExpr.v) return `(!${rangeCond})`;
    return String(t0.v);
  }
  const thenCode = isConst
    ? stsExpr(t0, ctx)
    : u32Mode
      ? stsU32Operand(firstEq.varExpr, ctx)
      : stsExpr(firstEq.varExpr, ctx);
  const elseCode = stsExpr(elseExpr, ctx);
  return `(${rangeCond} ? ${thenCode} : ${elseCode})`;
}

function stsExpr(e: Expr, ctx: StsEmitCtx): string {
  switch (e.k) {
    case 'var':
      return ctx.u32VarMap.get(e.n) ?? e.n;
    case 'nat':
      return ctx.natRepr === 'u32' ? String(e.v >>> 0) : String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'natbin': {
      if (ctx.natRepr === 'u32') {
        const aCode = e.a.k === 'booltonat' ? stsExpr(e.a, ctx) : stsU32Operand(e.a, ctx);
        const bCode = e.b.k === 'booltonat' ? stsExpr(e.b, ctx) : stsU32Operand(e.b, ctx);
        switch (e.op) {
          case 'add':
            return `((${aCode} + ${bCode}) >>> 0)`;
          case 'sub': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} > ${ub} ? ((${ua} - ${ub}) >>> 0) : 0)`;
          }
          case 'min': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} < ${ub} ? ${ua} : ${ub})`;
          }
          case 'max': {
            const ua = stsU32Operand(e.a, ctx);
            const ub = stsU32Operand(e.b, ctx);
            return `(${ua} > ${ub} ? ${ua} : ${ub})`;
          }
          case 'mul':
            return stsU32MulCode(stsU32Operand(e.a, ctx), e.a, stsU32Operand(e.b, ctx), e.b);
          case 'bit_and':
            return `((${stsU32Operand(e.a, ctx)} & ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'bit_or':
            return `((${stsU32Operand(e.a, ctx)} | ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'bit_xor':
            return `((${stsU32Operand(e.a, ctx)} ^ ${stsU32Operand(e.b, ctx)}) >>> 0)`;
          case 'shl':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32Operand(e.a, ctx);
              return sh === 0 ? ua : `((${ua} << ${sh}) >>> 0)`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32Operand(e.a, ctx);
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} >= 32 ? 0 : ((${ua} << ${ub}) >>> 0))`;
            }
            ctx.used.natOps.add('shl');
            return `${rtId('nat_shl')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'shr':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32Operand(e.a, ctx);
              return sh === 0 ? ua : `(${ua} >>> ${sh})`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32Operand(e.a, ctx);
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} >= 32 ? 0 : (${ua} >>> ${ub}))`;
            }
            ctx.used.natOps.add('shr');
            return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'div':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32Operand(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? ua : `(${ua} >>> ${sh})`;
              return `(Math.floor(${ua} / ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('div');
            return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'mod':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32Operand(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? '0' : `((${ua} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
              return `((${ua} % ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('mod');
            return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'pow':
            ctx.used.natOps.add('pow');
            return `${rtId('nat_pow')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'geom':
            if (e.a.k === 'nat' && e.a.v >>> 0 === 2 && isStsCheapAtom(e.b)) {
              const ub = stsU32Operand(e.b, ctx);
              return `(${ub} === 0 ? 0 : (${ub} >= 32 ? 4294967295 : (((1 << ${ub}) - 1) >>> 0)))`;
            }
            ctx.used.natOps.add('geom');
            return `${rtId('nat_geom')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        }
      }
      const maxB = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules);
      switch (e.op) {
        case 'add':
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} + ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('add');
          return `${rtId('nat_add')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mul':
          if (e.a.k === 'nat' && e.a.v === 0 && !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (e.b.k === 'nat' && e.b.v === 0 && !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} * ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('mul');
          return `${rtId('nat_mul')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'sub': {
          const aCode = stsExpr(e.a, ctx);
          if (!ctx.isSts && !isStsCheapAtom(e.a)) {
            const bCode = e.b.k === 'nat' && e.b.v === 1 ? '1' : stsExpr(e.b, ctx);
            return `Math.max(0, ${aCode} - ${bCode})`;
          }
          if (e.b.k === 'nat' && e.b.v === 1) {
            return `(${aCode} > 0 ? (${aCode} - 1) : 0)`;
          }
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && !isStsCheapAtom(e.b)) return `Math.max(0, ${aCode} - ${bCode})`;
          return `(${aCode} > ${bCode} ? (${aCode} - ${bCode}) : 0)`;
        }
        case 'min': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.min(${aCode}, ${bCode})`;
          return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'max': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.max(${aCode}, ${bCode})`;
          return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'shr':
          if (e.b.k === 'nat') {
            if (e.b.v >= 48) return '0';
            if (e.b.v === 0) return stsExpr(e.a, ctx);
            if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff && e.b.v < 32) {
              return `(${stsU32Operand(e.a, ctx)} >>> ${e.b.v})`;
            }
            return `Math.floor(${stsExpr(e.a, ctx)} / ${2 ** e.b.v})`;
          }
          ctx.used.natOps.add('shr');
          return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'div':
          if (e.b.k === 'nat' && e.b.v > 0) {
            return e.b.v === 1 ? stsExpr(e.a, ctx) : `Math.floor(${stsExpr(e.a, ctx)} / ${e.b.v})`;
          }
          ctx.used.natOps.add('div');
          return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mod':
          if (e.b.k === 'nat' && e.b.v > 0) {
            return e.b.v === 1 ? '0' : `(${stsExpr(e.a, ctx)} % ${e.b.v})`;
          }
          ctx.used.natOps.add('mod');
          return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'bit_and':
          if (e.b.k === 'nat' && e.b.v >= 0 && e.b.v <= 0xffffffff) {
            return e.b.v === 0 ? '0' : `((${stsU32Operand(e.a, ctx)} & ${e.b.v >>> 0}) >>> 0)`;
          }
          if (e.a.k === 'nat' && e.a.v >= 0 && e.a.v <= 0xffffffff) {
            return e.a.v === 0 ? '0' : `((${stsU32Operand(e.b, ctx)} & ${e.a.v >>> 0}) >>> 0)`;
          }
          ctx.used.natOps.add('bit_and');
          return `${rtId('nat_bit_and')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        default:
          ctx.used.natOps.add(e.op);
          return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
    }
    case 'natun': {
      if (ctx.natRepr === 'u32' && e.op === 'double') {
        return `((${stsU32Operand(e.a, ctx)} << 1) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'bit_len') {
        return `((32 - Math.clz32(${stsU32Operand(e.a, ctx)})) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'log2' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `(${ua} === 0 ? 0 : ((31 - Math.clz32(${ua})) >>> 0))`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'prefix_xor' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `(((${ua} & 3) === 0 ? 0 : (${ua} & 3) === 1 ? (${ua} - 1) >>> 0 : (${ua} & 3) === 2 ? 1 : ${ua}) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'tri' && isStsCheapAtom(e.a)) {
        const ua = stsU32Operand(e.a, ctx);
        return `((((${ua} & 1) === 0 ? Math.imul(${ua} >>> 1, (${ua} - 1) | 0) : Math.imul(${ua} | 0, (${ua} - 1) >>> 1)) >>> 0))`;
      }
      if (ctx.natRepr !== 'u32' && e.op === 'double') {
        if (stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules) <= MAX_SAFE_NAT) {
          return `(${stsExpr(e.a, ctx)} * 2)`;
        }
      }
      ctx.used.natOps.add(e.op);
      return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    }
    case 'u32bin': {
      const maskCode = e.op === 'mod' ? u32ModMaskExpr(e.b) : '';
      if (maskCode !== '') {
        return `((${stsU32Operand(e.a, ctx)} & ${maskCode}) >>> 0)`;
      }
      if (e.op === 'div' || e.op === 'mod') {
        const isNz = e.b.k === 'u32' && e.b.v >>> 0 !== 0;
        if (e.op === 'div') {
          if (isNz) ctx.used.divNz = true;
          else ctx.used.div = true;
        } else if (isNz) {
          ctx.used.modNz = true;
        } else {
          ctx.used.mod = true;
        }
        if (isNz) {
          return `${rtId(`u32_${e.op}_nz`)}(${stsExpr(e.a, ctx)}, (${stsExpr(e.b, ctx)} as UInt32 & NonZero))`;
        }
        return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
      const ua = stsU32Operand(e.a, ctx);
      const ub = stsU32Operand(e.b, ctx);
      switch (e.op) {
        case 'add':
          return `((${ua} + ${ub}) >>> 0)`;
        case 'sub':
          return `((${ua} - ${ub}) >>> 0)`;
        case 'mul':
          return stsU32MulCode(ua, e.a, ub, e.b);
        case 'bit_and':
          return `((${ua} & ${ub}) >>> 0)`;
        case 'bit_or':
          return `((${ua} | ${ub}) >>> 0)`;
        case 'bit_xor':
          return `((${ua} ^ ${ub}) >>> 0)`;
        case 'min':
          return `(${ua} < ${ub} ? ${ua} : ${ub})`;
        case 'max':
          return `(${ua} > ${ub} ? ${ua} : ${ub})`;
      }
    }
    case 'u32un': {
      const ua = stsU32Operand(e.a, ctx);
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
    case 'u32shift':
      if (e.b.k === 'nat') {
        if (e.b.v >= 32) return '0';
        const ua = stsU32Operand(e.a, ctx);
        if (e.b.v === 0) return ua;
        return e.op === 'shl' ? `((${ua} << ${e.b.v}) >>> 0)` : `(${ua} >>> ${e.b.v})`;
      }
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    case 'u32tonat':
      if (e.op === 'to_nat') return stsU32Operand(e.a, ctx);
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    case 'u32fromnat':
      if (ctx.natRepr === 'u32') return stsU32Operand(e.a, ctx);
      if (
        !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules) &&
        canEvalModU32(e.a, ctx.varMaxBounds, ctx.condRules)
      ) {
        return stsModU32Expr(e.a, ctx);
      }
      return stsU32Operand(e.a, ctx);
    case 'cmp':
      return e.ty === 'u32' || ctx.natRepr === 'u32'
        ? `(${stsU32Operand(e.a, ctx)} ${tsRel(e.op)} ${stsU32Operand(e.b, ctx)})`
        : `(${stsExpr(e.a, ctx)} ${tsRel(e.op)} ${stsExpr(e.b, ctx)})`;
    case 'append': {
      const elName = tyName(e.el);
      ctx.used.appendEls.set(elName, e.el);
      return `${rtId(`list_append_${elName}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    }
    case 'nil':
      return 'NIL';
    case 'cons':
      return `{ $: "Con", head: ${stsExpr(e.h, ctx)}, tail: ${stsExpr(e.t, ctx)} }`;
    case 'ctor': {
      const an = tyName(e.ty);
      const nullaryMap = ctx.nullaryAdts.get(an);
      if (nullaryMap !== undefined) {
        const tag = nullaryMap.get(e.ctor);
        if (tag !== undefined) return `(${tag} as ${an})`;
      }
      const info = ctorInfoFor(e.ctor, e.ty);
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${stsExpr(e.args[i] ?? refuse('missing field'), ctx)}`).join('')} }`;
    }
    case 'call': {
      const eqRule = ctx.nullaryEqRules?.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhsArg = e.args[eqRule.lhsIdx];
        const rhsArg = e.args[eqRule.rhsIdx];
        if (lhsArg !== undefined && rhsArg !== undefined) {
          const lhs = stsExpr(lhsArg, ctx);
          const rhs = stsExpr(rhsArg, ctx);
          const op = eqRule.invert ? '!==' : '===';
          return ctx.nullaryAdts.has(eqRule.adtName) ? `(${lhs} ${op} ${rhs})` : `((${lhs}).$ ${op} (${rhs}).$)`;
        }
      }
      const tpRule = ctx.tagPredRules?.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const argCode = stsExpr(e.args[0], ctx);
        const op = tpRule.invert ? '!==' : '===';
        const nullaryMap = ctx.nullaryAdts.get(tpRule.adtName);
        if (nullaryMap !== undefined) {
          const tag = nullaryMap.get(tpRule.targetCtor);
          if (tag !== undefined) return `(${argCode} ${op} (${tag} as ${tpRule.adtName}))`;
        }
        return `((${argCode}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
      }
      const rangeCollapsed = tryCollapseStsContiguousEqChain(e, ctx);
      if (rangeCollapsed !== null) return rangeCollapsed;
      const exp = expandStsInlineCall(e, ctx.condRules);
      if (exp !== null) {
        const cCode = stsExpr(exp.cond, ctx);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${stsExpr(exp.trueExpr, ctx)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${stsExpr(exp.falseExpr, ctx)})`;
        }
        return `(${cCode} ? ${stsExpr(exp.trueExpr, ctx)} : ${stsExpr(exp.falseExpr, ctx)})`;
      }
      return `${id(e.f)}(${e.args.map((a) => stsExpr(a, ctx)).join(', ')})`;
    }
  }
}

function stsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
  ctx: StsEmitCtx,
): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = stsTy(lf.elTy, ctx);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(up.elem, ctx)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
        code += `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ${stsU32Operand(up.delta, ctx)}) >>> 0);\n`;
      } else {
        ctx.used.natOps.add('add');
        code += `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${stsExpr(up.delta, ctx)});\n`;
      }
    }
  }
  code += stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx);
  return `${code}${ind}continue tail;\n`;
}

function stsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string, ctx: StsEmitCtx): string {
  let temps = '';
  let assigns = '';
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    temps += `${ind}const __t${i}: ${stsTy(p.ty, ctx)} = ${stsExpr(a, ctx)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  });
  return `${temps}${assigns}`;
}

function stsStmt(s: Stmt, ind: string, tco: TcoCtx | null, ctx: StsEmitCtx): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return stsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, ctx);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${stsEmitSelfStepAssigns(s.e.args, tco, ind, ctx)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const elTy = tco.trmcElTy;
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(s.e.h, ctx)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(s.e.t.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const elTy = tco.trmcElTy;
          const loopCode = `${ind}for (let __c: List<${elTy}> = ${stsExpr(s.e.a, ctx)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
          return `${loopCode}${stsEmitSelfStepAssigns(s.e.b.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'nil') return `${ind}return __trmc_head;\n`;
        return `${ind}const __res: List<${tco.trmcElTy}> = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.recordTrmc;
        if (s.e.k === 'ctor' && s.e.ctor === spec.ctor && s.e.args.length === spec.fields.length) {
          const listMap = new Map(spec.listFields.map((lf) => [lf.idx, lf]));
          const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
          let prep = '';
          const fieldPairs: string[] = [];
          s.e.args.forEach((arg, idx) => {
            const fname = spec.fields[idx]?.name ?? `f${idx}`;
            const lf = listMap.get(idx);
            const af = addMap.get(idx);
            if (lf !== undefined) {
              if (arg.k === 'nil') {
                fieldPairs.push(`, ${fname}: __trmc_head_${idx}`);
              } else {
                const elTy = stsTy(lf.elTy, ctx);
                prep += `${ind}let __out_${idx}: List<${elTy}> = ${stsExpr(arg, ctx)};\n${ind}if (__trmc_last_${idx} !== null) { __trmc_last_${idx}.tail = __out_${idx}; __out_${idx} = __trmc_head_${idx}; }\n`;
                fieldPairs.push(`, ${fname}: __out_${idx}`);
              }
            } else if (af !== undefined) {
              const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
              if (isZeroLit) {
                fieldPairs.push(`, ${fname}: __trmc_a_${idx}`);
              } else {
                const scTy = stsTy(af.ty, ctx);
                prep += `${ind}const __af_${idx}: ${scTy} = ${stsExpr(arg, ctx)};\n`;
                let sumCode: string;
                if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
                  sumCode = `((__trmc_a_${idx} + (__af_${idx} >>> 0)) >>> 0)`;
                } else {
                  ctx.used.natOps.add('add');
                  sumCode = `${rtId('nat_add')}(__trmc_a_${idx}, __af_${idx})`;
                }
                fieldPairs.push(`, ${fname}: (__trmc_a_${idx} === 0 ? __af_${idx} : ${sumCode})`);
              }
            } else {
              fieldPairs.push(`, ${fname}: ${stsExpr(arg, ctx)}`);
            }
          });
          return `${prep}${ind}return { $: "${spec.ctor}"${fieldPairs.join('')} };\n`;
        }
        const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
        if (singleLf !== undefined) {
          const rebuild = spec.fields
            .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
            .join('');
          return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
        }
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const elTy = stsTy(lf.elTy, ctx);
          mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
        }
        for (const af of spec.addFields) {
          const scTy = stsTy(af.ty, ctx);
          let sumExpr: string;
          if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
            sumExpr = `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
          } else {
            ctx.used.natOps.add('add');
            sumExpr = `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`;
          }
          mergeCode += `${ind}const __sum_${af.idx}: ${scTy} = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
        }
        const rebuildFields = spec.fields
          .map(
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        const elTy = stsTy(spec.elTy, ctx);
        if (step !== null) {
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(step.elem, ctx)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
          return `${ind}return ${stsExpr(s.e, ctx)};\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
          return `${ind}const __tail: List<${elTy}> = ${stsExpr(s.e.args[0], ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
        }
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const fields = step.capturedExprs.map((ce, i) => `a${i}: ${stsExpr(ce, ctx)}, `).join('');
          const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
          return `${pushCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_top.a${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
          const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
          if (spec.binKind === 'natbin') {
            ctx.used.natOps.add(spec.op);
            foldExpr = `${rtId(`nat_${spec.op}`)}(${lhs}, ${rhs})`;
          } else {
            ctx.used.u32Ops.add(spec.op);
            foldExpr = `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
          }
        }
        return `${ind}let __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      if (
        ctx.natRepr !== 'u32' &&
        stsNatSubtreeMayOverflow(s.e, ctx.varMaxBounds, ctx.condRules) &&
        canSingleCheckMonotoneF64(s.e, ctx.varMaxBounds, ctx.condRules)
      ) {
        ctx.used.usesMaxSafeNat = true;
        const rawCode = stsUncheckedF64MonotoneExpr(s.e, ctx);
        return `${ind}const __r: number = ${rawCode};\n${ind}if (!(__r <= MAX_SAFE_NAT)) throw new Error("Nat past 2^48");\n${ind}return __r;\n`;
      }
      return `${ind}return ${stsExpr(s.e, ctx)};\n`;
    }
    case 'let': {
      const nextKnown =
        (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32')) && isGuaranteedStsU32Expr(s.e, ctx)
          ? new Set([...ctx.knownU32Vars, s.n])
          : ctx.knownU32Vars;
      const nextBounds = new Map(ctx.varMaxBounds);
      if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat') {
        nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, ctx.varMaxBounds, ctx.condRules)));
      }
      const inlinedLet = expandStsInlineCall(s.e, ctx.condRules);
      const isAtom = (x: Expr): boolean => x.k === 'var' || x.k === 'nat' || x.k === 'u32' || x.k === 'bool';
      const pureCondLet =
        inlinedLet !== null &&
        inlinedLet.cond.k === 'cmp' &&
        isAtom(inlinedLet.cond.a) &&
        isAtom(inlinedLet.cond.b) &&
        isAtom(inlinedLet.trueExpr) &&
        isAtom(inlinedLet.falseExpr);
      const nextLetEnv = new Map(ctx.letEnv);
      if (pureCondLet) nextLetEnv.set(s.n, s.e);
      else nextLetEnv.delete(s.n);
      const nextCtx: StsEmitCtx = { ...ctx, knownU32Vars: nextKnown, varMaxBounds: nextBounds, letEnv: nextLetEnv };
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const condCode = stsExpr(s.e, ctx);
          const tCode = stsStmt(tArm, `${ind}  `, tco, nextCtx);
          const fCode = stsStmt(fArm, `${ind}  `, tco, nextCtx);
          return `${ind}if (${condCode}) {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
        }
      }
      const bodyCode = stsStmt(s.body, ind, tco, nextCtx);
      if (pureCondLet && !new RegExp(`\\b${s.n}\\b`).test(bodyCode)) {
        return bodyCode;
      }
      const initCode = stsExpr(s.e, ctx);
      return `${ind}const ${s.n}: ${stsTy(s.ty, ctx)} = ${initCode};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const scrutExpr = ctx.u32VarMap.get(s.scrut) ?? s.scrut;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? stsStmt(a.body, ind2, tco, ctx)
          : s.dflt !== null
            ? stsStmt(s.dflt, ind2, tco, ctx)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succ = body(arm('Succ'), `${ind}  `);
        const predInit =
          ctx.natRepr === 'u32'
            ? ctx.u32VarMap.has(s.scrut) || ctx.knownU32Vars.has(s.scrut)
              ? `(${scrutExpr} - 1) >>> 0`
              : `((${scrutExpr} >>> 0) - 1) >>> 0`
            : `${scrutExpr} - 1`;
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ)
            ? `${ind}  const ${pb.n}: ${stsTy(NAT, ctx)} = ${predInit};\n`
            : '';
        return `${ind}if (${scrutExpr} === 0) {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${scrutExpr}) {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      if (t.k === 'adt') {
        const nullaryMap = ctx.nullaryAdts.get(tyName(t));
        if (nullaryMap !== undefined) {
          const ctors = adtCtors(t);
          const collapse = analyzeAdtMatchCollapse(s, ctors);
          let out = `${ind}switch (${scrutExpr}) {\n`;
          if (collapse !== null) {
            for (const c of collapse.explicitCtors) {
              const tag = nullaryMap.get(c.name) ?? 0;
              out += `${ind}  case ${tag}: {\n${body(arm(c.name), `${ind}    `)}${ind}  }\n`;
            }
            out += `${ind}  default: {\n${stsStmt(collapse.majorityStmt, `${ind}    `, tco, ctx)}${ind}  }\n`;
            return `${out}${ind}}\n`;
          }
          ctors.forEach((c, ci) => {
            const tag = nullaryMap.get(c.name) ?? 0;
            const label = ci === ctors.length - 1 ? 'default' : `case ${tag}`;
            out += `${ind}  ${label}: {\n${body(arm(c.name), `${ind}    `)}${ind}  }\n`;
          });
          return `${out}${ind}}\n`;
        }
      }
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const [onlyCtor] = ctors;
      if (ctors.length === 1 && onlyCtor !== undefined) {
        const c = onlyCtor;
        const a = arm(c.name);
        const arms = body(a, ind);
        let out = '';
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        return `${out}${arms}`;
      }
      const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}switch (${scrutExpr}.$) {\n`;
      for (const c of iterCtors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      if (collapse !== null) {
        out += `${ind}  default: {\n${stsStmt(collapse.majorityStmt, `${ind}    `, tco, ctx)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

export function emitSts(
  p: Pick<Program, 'fns' | 'adts' | 'lists' | 'natOps' | 'u32Ops'>,
  meta: {
    readonly targetLabel: 'sts-module' | 'ts-module';
    readonly modelName: string;
    readonly emittedBy: string;
    readonly closureDigest: string;
    readonly provenLaws: readonly string[];
    readonly negativeChecks: readonly string[];
    readonly exportedNames: ReadonlySet<string>;
    readonly natRepr?: StsNatRepr;
    readonly scriptcTypesImport?: string;
    readonly aspectsImport?: string;
  },
): string {
  const natRepr: StsNatRepr = meta.natRepr ?? 'f64';
  const nullaryAdts = new Map<string, Map<string, number>>();
  if (natRepr === 'u32') {
    for (const a of p.adts) {
      const ctors = adtCtors(a);
      if (ctors.length > 0 && ctors.every((c) => c.fields.length === 0)) {
        const tagMap = new Map<string, number>();
        ctors.forEach((c, idx) => tagMap.set(c.name, idx));
        nullaryAdts.set(tyName(a), tagMap);
      }
    }
  }

  const preFoldMap = new Map(p.fns.map((fn) => [fn.name, fn]));
  const preFoldedFns = p.fns.map((f) => {
    const tailCand = structuralNatTailOrPolyMulti(f, true);
    if (tailCand !== undefined && verifyMultiNatExprCandidate(preFoldMap, f, tailCand)) {
      const simp = simplifyLinearNatExpr(tailCand);
      return {
        ...f,
        recursive: false,
        tailRecursive: false,
        additiveAcc: undefined,
        body: { k: 'ret' as const, e: simp },
      };
    }
    return f;
  });
  const preparedFns = inlineStsPureScalarFns(preFoldedFns);
  const tagPredRules: ReadonlyMap<string, AdtTagPredRule> = collectAdtTagPredRules(preparedFns);
  const nullaryEqRules: ReadonlyMap<string, NullaryAdtEqRule> = collectNullaryAdtEqRules(preparedFns, tagPredRules);
  const inlineBoolCalls = new Set<string>([...tagPredRules.keys(), ...nullaryEqRules.keys()]);
  let condRules: Map<string, StsCondInlineRule> = new Map();
  let noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules, inlineBoolCalls);
  condRules = collectCondInlineRules(preparedFns, (fn) => noThrowFns.has(fn.name));
  if (condRules.size > 0) {
    noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules, inlineBoolCalls);
  }

  const hoistedFns = preparedFns.map((f) => hoistStsTernaryOperands(f, condRules));
  const fnByName = new Map(hoistedFns.map((f) => [f.name, f]));
  const liveFnNames = new Set<string>();
  const reachQueue: string[] = [];
  for (const expName of meta.exportedNames) {
    if (fnByName.has(expName) && !liveFnNames.has(expName)) {
      liveFnNames.add(expName);
      reachQueue.push(expName);
    }
  }
  const markCallsInExpr = (e: Expr): void => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      markCallsInExpr(exp.cond);
      markCallsInExpr(exp.trueExpr);
      markCallsInExpr(exp.falseExpr);
      return;
    }
    if (e.k === 'call' && inlineBoolCalls.has(e.f)) {
      for (const ch of e.args) markCallsInExpr(ch);
      return;
    }
    if (e.k === 'call' && fnByName.has(e.f) && !liveFnNames.has(e.f)) {
      liveFnNames.add(e.f);
      reachQueue.push(e.f);
    }
    for (const ch of children(e)) markCallsInExpr(ch);
  };
  const markCallsInStmt = (s: Stmt, ownerFn: Fn): void => {
    if (ownerFn.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, ownerFn.name, ownerFn.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') markCallsInExpr(u.elem);
          else if (u.k === 'add') markCallsInExpr(u.delta);
        }
        for (const arg of step.selfArgs) markCallsInExpr(arg);
        return;
      }
    }
    if (s.k === 'ret') {
      if (ownerFn.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, ownerFn.name, ownerFn.optionTrmc);
        if (step !== null) {
          markCallsInExpr(step.elem);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      if (ownerFn.rightFold !== undefined) {
        const step = matchRightFoldStep(s.e, ownerFn.name, ownerFn.rightFold);
        if (step !== null) {
          if (
            ownerFn.rightFold.k === 'call' &&
            fnByName.has(ownerFn.rightFold.stepFn) &&
            !liveFnNames.has(ownerFn.rightFold.stepFn)
          ) {
            liveFnNames.add(ownerFn.rightFold.stepFn);
            reachQueue.push(ownerFn.rightFold.stepFn);
          }
          for (const ce of step.capturedExprs) markCallsInExpr(ce);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      markCallsInExpr(s.e);
    } else if (s.k === 'let') {
      markCallsInExpr(s.e);
      markCallsInStmt(s.body, ownerFn);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCallsInStmt(a.body, ownerFn);
      if (s.dflt !== null) markCallsInStmt(s.dflt, ownerFn);
    }
  };
  while (reachQueue.length > 0) {
    const nextName = reachQueue.pop();
    if (nextName === undefined) continue;
    const fn = fnByName.get(nextName);
    if (fn !== undefined) markCallsInStmt(fn.body, fn);
  }
  const emittedFns = hoistedFns.filter((f) => liveFnNames.has(f.name));

  const usedHelpers: StsUsedHelpers = {
    natOps: new Set<NatBinOp | NatUnOp>(),
    u32Ops: new Set<U32Op>(),
    div: false,
    divNz: false,
    mod: false,
    modNz: false,
    appendEls: new Map<string, Ty>(),
    usesMaxSafeNat: false,
  };
  const isSts = meta.targetLabel === 'sts-module';
  const tyCtx = { natRepr, isSts };
  const hoistedU32Ty = isSts ? 'UInt32' : 'number';

  let fnOut = '';
  for (const f of emittedFns) {
    const exp = meta.exportedNames.has(f.name) ? 'export ' : '';
    const isNoThrow = noThrowFns.has(f.name);
    const checkFreeDoc = isSts && isNoThrow ? '/** @checkfree */\n' : '';
    const rawRet = stsTy(f.ret, tyCtx);
    const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${rawRet}>>` : rawRet;
    const paramsStr = f.params.map((x) => `${x.name}: ${stsTy(x.ty, tyCtx)}`).join(', ');
    const varMaxBounds = initialFnVarBounds(f);
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let ${f.additiveAcc.name}: ${stsTy(f.additiveAcc.ty, tyCtx)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)};\n`
          : '';
      if (f.additiveAcc !== undefined) {
        varMaxBounds.set(
          f.additiveAcc.name,
          f.additiveAcc.ty.k === 'u32' || natRepr === 'u32' ? 0xffffffff : MAX_SAFE_NAT,
        );
      }
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      const tcoCtx: StsEmitCtx = {
        isSts,
        natRepr,
        nullaryAdts,
        condRules,
        tagPredRules,
        nullaryEqRules,
        u32VarMap: new Map(),
        knownU32Vars: new Set(
          f.additiveAcc !== undefined && (f.additiveAcc.ty.k === 'u32' || natRepr === 'u32')
            ? [f.additiveAcc.name]
            : [],
        ),
        varMaxBounds,
        letEnv: new Map(),
        used: usedHelpers,
      };
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${accDecl}  tail: for (;;) {\n${stsStmt(f.body, '    ', tco, tcoCtx)}  }\n}\n`;
    } else {
      const varUses = new Map<string, number>();
      const countExpandedVarExpr = (e: Expr, weight: number): void => {
        const inlined = expandStsInlineCall(e, condRules);
        if (inlined !== null) {
          countExpandedVarExpr(inlined.cond, weight);
          countExpandedVarExpr(inlined.trueExpr, weight);
          countExpandedVarExpr(inlined.falseExpr, weight);
          return;
        }
        if (e.k === 'var') {
          varUses.set(e.n, (varUses.get(e.n) ?? 0) + weight);
          return;
        }
        const isInlineTernary =
          (e.k === 'natbin' && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) ||
          (e.k === 'u32bin' && (e.op === 'min' || e.op === 'max'));
        if (isInlineTernary) {
          countExpandedVarExpr(e.a, weight * 2);
          countExpandedVarExpr(e.b, weight * 2);
          return;
        }
        for (const ch of children(e)) countExpandedVarExpr(ch, weight);
      };
      const countExpandedVarStmt = (s: Stmt): void => {
        if (s.k === 'ret') countExpandedVarExpr(s.e, 1);
        else if (s.k === 'let') {
          countExpandedVarExpr(s.e, 1);
          countExpandedVarStmt(s.body);
        } else if (s.k === 'match') {
          varUses.set(s.scrut, (varUses.get(s.scrut) ?? 0) + 1);
          for (const a of s.arms) countExpandedVarStmt(a.body);
          if (s.dflt !== null) countExpandedVarStmt(s.dflt);
        }
      };
      countExpandedVarStmt(f.body);
      const u32VarMap = new Map<string, string>();
      const knownU32Vars = new Set<string>();
      let hoisted = '';
      for (const param of f.params) {
        if (
          (param.ty.k === 'u32' || (param.ty.k === 'nat' && natRepr === 'u32')) &&
          (varUses.get(param.name) ?? 0) >= 2
        ) {
          const alias = `__u_${param.name}`;
          u32VarMap.set(param.name, alias);
          knownU32Vars.add(alias);
          varMaxBounds.set(alias, 0xffffffff);
          hoisted += `  const ${alias}: ${hoistedU32Ty} = ${param.name} >>> 0;\n`;
        }
      }
      const fnCtx: StsEmitCtx = {
        isSts,
        natRepr,
        nullaryAdts,
        condRules,
        tagPredRules,
        nullaryEqRules,
        u32VarMap,
        knownU32Vars,
        varMaxBounds,
        letEnv: new Map(),
        used: usedHelpers,
      };
      let customBody: string | null = null;
      if (
        f.recursive &&
        f.params.length === 1 &&
        f.params[0]?.ty.k === 'nat' &&
        f.ret.k === 'list' &&
        f.body.k === 'match' &&
        f.body.scrut === f.params[0].name &&
        isExhaustiveNatMatch(f.body)
      ) {
        const zArm = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
        const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
        const pb = sArm?.binds[0];
        if (
          zArm?.k === 'ret' &&
          zArm.e.k === 'nil' &&
          sArm?.body.k === 'ret' &&
          sArm.body.e.k === 'cons' &&
          pb !== undefined &&
          sArm.body.e.t.k === 'call' &&
          sArm.body.e.t.f === f.name &&
          sArm.body.e.t.args.length === 1 &&
          sArm.body.e.t.args[0]?.k === 'var' &&
          sArm.body.e.t.args[0].n === pb.n &&
          !exprReadsVar(sArm.body.e.h, pb.n) &&
          !exprCalls(sArm.body.e.h, f.name)
        ) {
          const nCode = fnCtx.u32VarMap.get(f.params[0].name) ?? f.params[0].name;
          const hCode = stsExpr(sArm.body.e.h, fnCtx);
          const idxTy = stsTy(NAT, tyCtx);
          customBody = `  let __acc: ${rawRet} = NIL;\n  for (let __i: ${idxTy} = 0; __i < ${nCode}; __i = (__i + 1)${natRepr === 'u32' ? ' >>> 0' : ''}) {\n    __acc = { $: "Con", head: ${hCode}, tail: __acc };\n  }\n  return __acc;\n`;
        }
      }
      if (customBody === null && f.trmc === true && f.ret.k === 'list') {
        const elTy = stsTy(f.ret.el, tyCtx);
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.recordTrmc !== undefined) {
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          recordTrmc: f.recordTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = [
          ...f.recordTrmc.listFields.map((lf) => {
            const elTy = stsTy(lf.elTy, tyCtx);
            return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
          }),
          ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: ${stsTy(af.ty, tyCtx)} = 0;\n`),
        ].join('');
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.optionTrmc !== undefined) {
        const elTy = stsTy(f.optionTrmc.elTy, tyCtx);
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          optionTrmc: f.optionTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.rightFold !== undefined) {
        const rfTyName = `__Rf_${id(f.name)}`;
        const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${stsTy(c.ty, tyCtx)}; `).join('');
        const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
        const rfCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const rfTco: TcoCtx = {
          name: f.name,
          params: f.params,
          rightFold: f.rightFold,
          recordRetTy: rawRet,
        };
        fnOut += `\n${rfTypeDecl}${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      } else {
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${hoisted}${customBody ?? stsStmt(f.body, '  ', null, fnCtx)}}\n`;
      }
    }
  }

  const usesLists = p.lists.length > 0;
  let o = `// GENERATED by bend-emit (${meta.targetLabel}) from a checked Bend book. Do not edit.\n`;
  o += `// Model: ${meta.modelName}, checked by bend2 (${BEND_REVISION}) before emission.\n`;
  o += `// Closure digest (blake3): ${meta.closureDigest}\n`;
  o += `// Proven laws: ${meta.provenLaws.length > 0 ? meta.provenLaws.join(', ') : 'none'}\n`;
  o += `// Negative counterexample checks: ${meta.negativeChecks.length > 0 ? meta.negativeChecks.join(', ') : 'none'}\n`;
  o += `// ${meta.emittedBy}`;
  if (isSts) {
    o += stsAmbientTypes(meta.scriptcTypesImport ?? '@scriptc/types', meta.aspectsImport);
  }
  o += `export const BEND_MODEL_NAME: string = ${JSON.stringify(meta.modelName)};\n`;
  o += `export const BEND_CLOSURE_DIGEST: string = ${JSON.stringify(meta.closureDigest)};\n`;
  o += `export const BEND_PROVEN_LAWS: readonly string[] = [${meta.provenLaws.map((l) => JSON.stringify(l)).join(', ')}];\n`;
  o += `export const BEND_NEGATIVE_CHECKS: readonly string[] = [${meta.negativeChecks.map((n) => JSON.stringify(n)).join(', ')}];\n`;
  if (usedHelpers.usesMaxSafeNat) {
    o += `const MAX_SAFE_NAT: number = ${MAX_SAFE_NAT};\n`;
  }
  if (usesLists) {
    o +=
      'export type List<T> = { readonly $: "Nil" } | { readonly $: "Con"; readonly head: T; readonly tail: List<T> };\n';
    o += 'export const NIL: { readonly $: "Nil" } = { $: "Nil" };\n';
  }
  o += stsNatHelpers(usedHelpers.natOps, natRepr, isSts);
  o += stsU32Helpers(usedHelpers.u32Ops, natRepr, usedHelpers, isSts);
  for (const a of p.adts) {
    const an = tyName(a);
    const ctors = adtCtors(a);
    const nullaryMap = nullaryAdts.get(an);
    if (nullaryMap !== undefined) {
      const unionLits = ctors.map((_, idx) => String(idx)).join(' | ');
      const maxTag = ctors.length - 1;
      o += isSts
        ? `export type ${an} = (${unionLits}) & Int32 & BoundedInt<0, ${maxTag}>;\n`
        : `export type ${an} = ${unionLits};\n`;
      o += `export const ${an}: { ${ctors.map((c) => `readonly ${c.name}: ${an}`).join('; ')} } = { ${ctors.map((c, idx) => `${c.name}: ${idx} as ${an}`).join(', ')} };\n`;
    } else {
      o += `export type ${an} = ${ctors
        .map(
          (c) =>
            `{ readonly $: "${c.name}"${c.fields.map((f) => `; readonly ${f.name}: ${stsTy(f.ty, tyCtx)}`).join('')} }`,
        )
        .join(' | ')};\n`;
    }
  }
  if (usesLists) {
    for (const [elName, elTy] of usedHelpers.appendEls) {
      const elTs = stsTy(elTy, tyCtx);
      const cfApp = isSts ? '/** @checkfree */\n' : '';
      const appRet = isSts ? `NoThrow<CheckFree<List<${elTs}>>>` : `List<${elTs}>`;
      o += `${cfApp}function ${rtId(`list_append_${elName}`)}(a: List<${elTs}>, b: List<${elTs}>): ${appRet} { if (a.$ === "Nil") return b; const root: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: a.head, tail: b }; let last: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = root; let c: List<${elTs}> = a.tail; for (; c.$ === "Con"; c = c.tail) { const next: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: c.head, tail: b }; last.tail = next; last = next; } return root; }\n`;
    }
  }
  o += fnOut;
  return o;
}
