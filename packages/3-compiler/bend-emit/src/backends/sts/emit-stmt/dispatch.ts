// Main statement, TCO, and TRMC loop code generator dispatcher for STS/TS modules.
import {
  type Arm,
  type Expr,
  MAX_SAFE_NAT,
  NAT,
  refuse,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
} from '../../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import {
  canSingleCheckMonotoneF64,
  expandStsInlineCall,
  exprReadsVarName,
  isGuaranteedStsU32Expr,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  type StsEmitCtx,
  stsNatMaxBound,
  stsNatSubtreeMayOverflow,
  stsTy,
} from '../../../phases/sts-analysis.js';
import { stsExpr, stsU32OperandWith } from '../emit-expr.js';
import { stsUncheckedF64MonotoneExpr } from '../u32-expr.js';
import { stsEmitAdtOrListMatch } from './match-adt.js';
import { stsEmitRecordTrmcStep, stsEmitRetTrmcOrFold } from './trmc-steps.js';

export function stsStmt(s: Stmt, ind: string, tco: TcoCtx | null, ctx: StsEmitCtx): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return stsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, ctx);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null) {
        const loopRet = stsEmitRetTrmcOrFold(s, ind, tco, ctx);
        if (loopRet !== null) return loopRet;
      }
      if (
        ctx.natRepr !== 'u32' &&
        stsNatSubtreeMayOverflow(s.e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds) &&
        canSingleCheckMonotoneF64(s.e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)
      ) {
        ctx.used.usesMaxSafeNat = true;
        const rawCode = stsUncheckedF64MonotoneExpr(s.e, ctx, stsExpr);
        return `${ind}const __r: number = ${rawCode};\n${ind}if (!(__r <= MAX_SAFE_NAT)) throw new Error("Nat past 2^48");\n${ind}return __r;\n`;
      }
      const retCode = ctx.mustReturnU32 === true ? stsU32OperandWith(s.e, ctx) : stsExpr(s.e, ctx);
      return `${ind}return ${retCode};\n`;
    }
    case 'let': {
      const nextKnown =
        (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32')) && isGuaranteedStsU32Expr(s.e, ctx)
          ? new Set([...ctx.knownU32Vars, s.n])
          : ctx.knownU32Vars;
      const nextBounds = new Map(ctx.varMaxBounds);
      if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat') {
        nextBounds.set(
          s.n,
          Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)),
        );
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
      if (s.ty.k !== 'u32' && s.ty.k !== 'nat') nextBounds.delete(s.n);
      const nextLetEnv = new Map(ctx.letEnv);
      if (pureCondLet) nextLetEnv.set(s.n, s.e);
      else nextLetEnv.delete(s.n);
      const nextCondEnv = new Map<string, Expr>();
      for (const [k, expr] of ctx.boolCondEnv ?? []) {
        if (k !== s.n && !exprReadsVarName(expr, s.n)) nextCondEnv.set(k, expr);
      }
      if (s.ty.k === 'bool') nextCondEnv.set(s.n, s.e);
      const nextCtx: StsEmitCtx = {
        ...ctx,
        knownU32Vars: nextKnown,
        varMaxBounds: nextBounds,
        letEnv: nextLetEnv,
        boolCondEnv: nextCondEnv,
      };
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const armMap = new Map<string, Arm>(s.body.arms.map((a) => [a.ctor, a]));
        const tArm = armMap.get('True')?.body ?? s.body.dflt;
        const fArm = armMap.get('False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const condCode = stsExpr(s.e, ctx);
          const tCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, true, nextBounds, ctx.condRules, ctx.fnReturnMaxBounds),
          };
          const fCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, false, nextBounds, ctx.condRules, ctx.fnReturnMaxBounds),
          };
          const tCode = stsStmt(tArm, `${ind}  `, tco, tCtx);
          const fCode = stsStmt(fArm, `${ind}  `, tco, fCtx);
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
      const armMap = new Map<string, Arm>(s.arms.map((a) => [a.ctor, a]));
      const bodyWith = (a: Arm | undefined, ind2: string, armCtx: StsEmitCtx): string =>
        a !== undefined
          ? stsStmt(a.body, ind2, tco, armCtx)
          : s.dflt !== null
            ? stsStmt(s.dflt, ind2, tco, armCtx)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const succArm = armMap.get('Succ');
        const pb = succArm?.binds[0];
        const zCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', ctx.varMaxBounds),
        };
        const succKnown =
          ctx.natRepr === 'u32' && pb !== undefined ? new Set([...ctx.knownU32Vars, pb.n]) : ctx.knownU32Vars;
        const sCtx: StsEmitCtx = {
          ...ctx,
          knownU32Vars: succKnown,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, pb?.n, 'Succ', ctx.varMaxBounds),
        };
        const succ = bodyWith(succArm, `${ind}  `, sCtx);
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
        return `${ind}if (${scrutExpr} === 0) {\n${bodyWith(armMap.get('Zero'), `${ind}  `, zCtx)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool') {
        const condExpr = ctx.boolCondEnv?.get(s.scrut);
        const tCtx: StsEmitCtx =
          condExpr !== undefined
            ? {
                ...ctx,
                varMaxBounds: refineStsBoundsForCond(
                  condExpr,
                  true,
                  ctx.varMaxBounds,
                  ctx.condRules,
                  ctx.fnReturnMaxBounds,
                ),
              }
            : ctx;
        const fCtx: StsEmitCtx =
          condExpr !== undefined
            ? {
                ...ctx,
                varMaxBounds: refineStsBoundsForCond(
                  condExpr,
                  false,
                  ctx.varMaxBounds,
                  ctx.condRules,
                  ctx.fnReturnMaxBounds,
                ),
              }
            : ctx;
        return `${ind}if (${scrutExpr}) {\n${bodyWith(armMap.get('True'), `${ind}  `, tCtx)}${ind}} else {\n${bodyWith(armMap.get('False'), `${ind}  `, fCtx)}${ind}}\n`;
      }
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      return stsEmitAdtOrListMatch(s, scrutExpr, ind, tco, ctx, stsStmt);
    }
  }
}
