// Main statement, TCO, TRMC, and path-sensitive NonZero dead-branch pruning dispatcher for STS/TS modules.
import {
  type Arm,
  MAX_SAFE_NAT,
  narrowAdtFactsForTagCond,
  NAT,
  refuse,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tyName,
} from '../../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import {
  canSingleCheckMonotoneF64,
  evalStaticStsCond,
  killStsFieldAccessVars,
  killVarInStsGePairs,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  refineStsGePairsForCond,
  refineStsMinBoundsForCond,
  refineStsMinBoundsForNatMatch,
  type StsEmitCtx,
  stsExprMayThrow,
  stsLowerEnvFromCtx,
  stsNatSubtreeMayOverflow,
  stsTy,
} from '../../../phases/sts-analysis.js';
import { stsExpr, stsU32CmpOperandWith, stsU32OperandWith } from '../emit-expr.js';
import { stsUncheckedF64MonotoneExpr, tryCollapseStsBitImplicationParts } from '../u32-expr.js';
import {
  emitFoldedStsEarlyReturnIf,
  splitTopLevelStsTernary,
  tryCollapseStsBoolIfReturn,
} from './bool-short-circuit.js';
import { buildStsLetTransition } from './let-ctx.js';
import { stsEmitAdtOrListMatch } from './match-adt.js';
import { collapseStsRelationalExpr, extractStsMinMaxOperands, trySplitStsRetInlineCondCall } from './step-cse.js';
import { stsEmitRecordTrmcStep, stsEmitRetTrmcOrFold } from './trmc-steps.js';

function codeReadsLocalIdent(code: string, ident: string): boolean {
  return new RegExp(`(?<!\\.)\\b${ident}\\b`).test(code);
}

function isStsNumericScalarRetCtx(ctx: StsEmitCtx): boolean {
  return ctx.isSts && ctx.nullaryRetAdt === undefined && (ctx.baseRetTy === 'UInt32' || ctx.baseRetTy === 'number');
}

function isStsInt32AssignSafeAtom(code: string): boolean {
  if (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(code)) return true;
  if (/^\d+$/.test(code)) {
    const n = Number(code);
    return Number.isSafeInteger(n) && n >= 0 && n <= 0x7fffffff;
  }
  return false;
}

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
      if (ctx.nullaryRetAdt !== undefined) {
        if (s.e.k === 'ctor' && tyName(s.e.ty) === ctx.nullaryRetAdt) {
          const tag = ctx.nullaryAdts.get(ctx.nullaryRetAdt)?.get(s.e.ctor);
          if (tag !== undefined) return `${ind}return ${tag};\n`;
        }
        if (s.e.k === 'var') {
          const resolved = ctx.varCopyMap?.get(s.e.n) ?? s.e.n;
          if (ctx.int32NullaryVars?.get(resolved) === ctx.nullaryRetAdt) {
            return `${ind}return ${resolved};\n`;
          }
        }
      }
      if (tco === null && ctx.isSts) {
        const collapsedTop = collapseStsRelationalExpr(s.e, ctx);
        if (collapsedTop !== s.e) return stsStmt({ k: 'ret', e: collapsedTop }, ind, null, ctx);
        const splitCall = trySplitStsRetInlineCondCall(s.e, ctx, stsExpr);
        if (splitCall !== null) {
          const staticCond = evalStaticStsCond(splitCall.cond, ctx);
          const lowerEnv = stsLowerEnvFromCtx(ctx);
          const mkBranchCtx = (pol: boolean): StsEmitCtx => ({
            ...ctx,
            varMaxBounds: refineStsBoundsForCond(
              splitCall.cond,
              pol,
              ctx.varMaxBounds,
              ctx.condRules,
              ctx.fnReturnMaxBounds,
            ),
            varMinBounds: refineStsMinBoundsForCond(splitCall.cond, pol, lowerEnv),
            varGeVars: refineStsGePairsForCond(splitCall.cond, pol, ctx.varGeVars, ctx.condRules),
            possibleAdtCtors: narrowAdtFactsForTagCond(
              splitCall.cond,
              pol,
              ctx.possibleAdtCtors,
              ctx.tagPredRules,
              ctx.nullaryAdts,
              ctx.nullaryEqRules,
            ),
          });
          if (staticCond === true) return stsStmt({ k: 'ret', e: splitCall.trueRoot }, ind, null, mkBranchCtx(true));
          if (staticCond === false) return stsStmt({ k: 'ret', e: splitCall.falseRoot }, ind, null, mkBranchCtx(false));
          const tRetCode = stsStmt({ k: 'ret', e: splitCall.trueRoot }, `${ind}  `, null, mkBranchCtx(true));
          const fRetCode = stsStmt({ k: 'ret', e: splitCall.falseRoot }, ind, null, mkBranchCtx(false));
          return emitFoldedStsEarlyReturnIf(stsExpr(splitCall.cond, ctx), tRetCode, fRetCode, ind);
        }
        if (
          isStsNumericScalarRetCtx(ctx) &&
          (s.e.k === 'u32bin' || (s.e.k === 'natbin' && ctx.natRepr === 'u32')) &&
          (s.e.op === 'min' || s.e.op === 'max')
        ) {
          const cmpOp = s.e.op === 'min' ? '<' : '>';
          const condCode = `${stsU32CmpOperandWith(s.e.a, ctx)} ${cmpOp} ${stsU32CmpOperandWith(s.e.b, ctx)}`;
          const tRet = `${ind}  return ${stsU32OperandWith(s.e.a, ctx)};
`;
          const fRet = `${ind}return ${stsU32OperandWith(s.e.b, ctx)};
`;
          return emitFoldedStsEarlyReturnIf(condCode, tRet, fRet, ind);
        }
      }
      const rawRetCode = ctx.mustReturnU32 === true ? stsU32OperandWith(s.e, ctx) : stsExpr(s.e, ctx);
      if (tco === null && isStsNumericScalarRetCtx(ctx)) {
        const retTern = splitTopLevelStsTernary(rawRetCode);
        if (retTern !== null) {
          return emitFoldedStsEarlyReturnIf(
            retTern.cond,
            `${ind}  return ${retTern.yes};\n`,
            `${ind}return ${retTern.no};\n`,
            ind,
          );
        }
      }
      return `${ind}return ${rawRetCode};\n`;
    }
    case 'let': {
      const { effE, nextCtx } = buildStsLetTransition(s, tco, ctx);
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const armMap = new Map<string, Arm>(s.body.arms.map((a) => [a.ctor, a]));
        const tArm = armMap.get('True')?.body ?? s.body.dflt;
        const fArm = armMap.get('False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const nextLowerEnv = stsLowerEnvFromCtx(nextCtx);
          const baseFacts = nextCtx.possibleAdtCtors;
          const tCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, true, nextCtx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds),
            varMinBounds: refineStsMinBoundsForCond(s.e, true, nextLowerEnv),
            varGeVars: refineStsGePairsForCond(s.e, true, nextCtx.varGeVars, ctx.condRules),
            possibleAdtCtors: narrowAdtFactsForTagCond(
              s.e,
              true,
              baseFacts,
              ctx.tagPredRules,
              ctx.nullaryAdts,
              ctx.nullaryEqRules,
            ),
          };
          const fCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(
              s.e,
              false,
              nextCtx.varMaxBounds,
              ctx.condRules,
              ctx.fnReturnMaxBounds,
            ),
            varMinBounds: refineStsMinBoundsForCond(s.e, false, nextLowerEnv),
            varGeVars: refineStsGePairsForCond(s.e, false, nextCtx.varGeVars, ctx.condRules),
            possibleAdtCtors: narrowAdtFactsForTagCond(
              s.e,
              false,
              baseFacts,
              ctx.tagPredRules,
              ctx.nullaryAdts,
              ctx.nullaryEqRules,
            ),
          };
          const staticCond = evalStaticStsCond(s.e, ctx);
          if (staticCond === true) return stsStmt(tArm, ind, tco, tCtx);
          if (staticCond === false) return stsStmt(fArm, ind, tco, fCtx);
          const condCode = stsExpr(s.e, ctx);
          const tCode = stsStmt(tArm, `${ind}  `, tco, tCtx);
          const fCode = stsStmt(fArm, tco === null ? ind : `${ind}  `, tco, fCtx);
          if (tco === null && tArm.k === 'ret' && fArm.k === 'ret') {
            const swarImpl = tryCollapseStsBitImplicationParts(s.e, tArm.e, fArm.e, ctx, stsExpr);
            if (swarImpl !== null) return `${ind}return ${swarImpl};\n`;
          }
          if (tco === null && isStsNumericScalarRetCtx(ctx)) {
            return emitFoldedStsEarlyReturnIf(condCode, tCode, fCode, ind);
          }
          if (tco === null && tCtx.possibleAdtCtors === baseFacts && fCtx.possibleAdtCtors === baseFacts) {
            const collapsed = tryCollapseStsBoolIfReturn(condCode, tCode, fCode, ind);
            if (collapsed !== null) return collapsed;
          }
          return tco === null
            ? `${ind}if (${condCode}) {\n${tCode}${ind}}\n${fCode}`
            : `${ind}if (${condCode}) {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
        }
      }
      const bodyCode = stsStmt(s.body, ind, tco, nextCtx);
      if (!codeReadsLocalIdent(bodyCode, s.n)) {
        if (!stsExprMayThrow(effE, ctx)) return bodyCode;
        return `${ind}void (${stsExpr(effE, ctx)});\n${bodyCode}`;
      }
      if (ctx.isSts && (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32'))) {
        const mm = extractStsMinMaxOperands(effE, ctx);
        if (mm !== null) {
          const ua = stsU32OperandWith(mm.a, ctx);
          const ub = stsU32OperandWith(mm.b, ctx);
          if (isStsInt32AssignSafeAtom(ua) && isStsInt32AssignSafeAtom(ub)) {
            const cmpOp = mm.kind === 'min' ? '<' : '>';
            const condCode = `${stsU32CmpOperandWith(mm.a, ctx)} ${cmpOp} ${stsU32CmpOperandWith(mm.b, ctx)}`;
            return `${ind}let ${s.n}: ${stsTy(s.ty, ctx)} = ${ub};\n${ind}if (${condCode}) {\n${ind}  ${s.n} = ${ua};\n${ind}}\n${bodyCode}`;
          }
        }
      }
      const initCode = stsExpr(effE, ctx);
      return `${ind}const ${s.n}: ${stsTy(s.ty, ctx)} = ${initCode};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const rawScrut = ctx.varCopyMap?.get(s.scrut) ?? s.scrut;
      const scrutExpr = ctx.fieldAccessMap?.get(rawScrut)?.expr ?? ctx.u32VarMap.get(rawScrut) ?? rawScrut;
      const armMap = new Map<string, Arm>(s.arms.map((a) => [a.ctor, a]));
      const bodyWith = (a: Arm | undefined, ind2: string, armCtx: StsEmitCtx): string =>
        a !== undefined
          ? stsStmt(a.body, ind2, tco, armCtx)
          : s.dflt !== null
            ? stsStmt(s.dflt, ind2, tco, armCtx)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const scrutMin = ctx.varMinBounds?.get(rawScrut) ?? ctx.varMinBounds?.get(s.scrut) ?? 0;
        const scrutMax = ctx.varMaxBounds.get(rawScrut) ?? ctx.varMaxBounds.get(s.scrut) ?? MAX_SAFE_NAT;
        const succArm = armMap.get('Succ');
        const pb = succArm?.binds[0];
        const zCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', ctx.varMaxBounds),
        };
        if (scrutMax === 0) {
          return bodyWith(armMap.get('Zero'), ind, zCtx);
        }
        const succKnown =
          ctx.natRepr === 'u32' && pb !== undefined ? new Set([...ctx.knownU32Vars, pb.n]) : ctx.knownU32Vars;
        const succGe = pb !== undefined ? killVarInStsGePairs(ctx.varGeVars, pb.n) : ctx.varGeVars;
        const succFieldAccess =
          pb !== undefined ? killStsFieldAccessVars(ctx.fieldAccessMap, [pb.n]) : ctx.fieldAccessMap;
        const succNe =
          pb !== undefined && ctx.nonEmptyListVars?.has(pb.n) === true
            ? new Set([...ctx.nonEmptyListVars].filter((x) => x !== pb.n))
            : ctx.nonEmptyListVars;
        const isScrutI32 =
          ctx.isSts &&
          ctx.natRepr !== 'u32' &&
          (ctx.int32LocalVars?.has(rawScrut) === true || ctx.int32LocalVars?.has(s.scrut) === true);
        const succI32 =
          isScrutI32 && pb !== undefined ? new Set([...(ctx.int32LocalVars ?? []), pb.n]) : ctx.int32LocalVars;
        const sCtx: StsEmitCtx = {
          ...ctx,
          knownU32Vars: succKnown,
          int32LocalVars: succI32,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, pb?.n, 'Succ', ctx.varMaxBounds),
          varMinBounds: refineStsMinBoundsForNatMatch(s.scrut, pb?.n, 'Succ', ctx.varMinBounds ?? new Map()),
          varGeVars: succGe,
          fieldAccessMap: succFieldAccess,
          nonEmptyListVars: succNe,
        };
        const predTy = isScrutI32 ? 'Int32' : stsTy(NAT, ctx);
        const predInit =
          ctx.natRepr === 'u32'
            ? ctx.u32VarMap.has(s.scrut) || ctx.knownU32Vars.has(s.scrut)
              ? `(${scrutExpr} - 1) >>> 0`
              : `((${scrutExpr} >>> 0) - 1) >>> 0`
            : isScrutI32
              ? `(${scrutExpr} - 1) | 0`
              : `${scrutExpr} - 1`;
        if (scrutMin >= 1) {
          const succFlat = bodyWith(succArm, ind, sCtx);
          const boundFlat =
            pb !== undefined && codeReadsLocalIdent(succFlat, pb.n)
              ? `${ind}const ${pb.n}: ${predTy} = ${predInit};\n`
              : '';
          return `${boundFlat}${succFlat}`;
        }
        const zCode = bodyWith(armMap.get('Zero'), `${ind}  `, zCtx);
        const succInd = tco === null ? ind : `${ind}  `;
        const succ = bodyWith(succArm, succInd, sCtx);
        const bound =
          pb !== undefined && codeReadsLocalIdent(succ, pb.n)
            ? `${succInd}const ${pb.n}: ${predTy} = ${predInit};\n`
            : '';
        const fullSucc = `${bound}${succ}`;
        if (tco === null && bound === '') {
          if (isStsNumericScalarRetCtx(ctx)) {
            return emitFoldedStsEarlyReturnIf(`${scrutExpr} === 0`, zCode, fullSucc, ind);
          }
          const collapsed = tryCollapseStsBoolIfReturn(`${scrutExpr} === 0`, zCode, fullSucc, ind);
          if (collapsed !== null) return collapsed;
        }
        return tco === null
          ? `${ind}if (${scrutExpr} === 0) {\n${zCode}${ind}}\n${fullSucc}`
          : `${ind}if (${scrutExpr} === 0) {\n${zCode}${ind}} else {\n${fullSucc}${ind}}\n`;
      }
      if (t.k === 'bool') {
        const condExpr = ctx.boolCondEnv?.get(s.scrut) ?? ctx.boolCondEnv?.get(rawScrut);
        const lowerEnv = stsLowerEnvFromCtx(ctx);
        const baseFacts = ctx.possibleAdtCtors;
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
                varMinBounds: refineStsMinBoundsForCond(condExpr, true, lowerEnv),
                varGeVars: refineStsGePairsForCond(condExpr, true, ctx.varGeVars, ctx.condRules),
                possibleAdtCtors: narrowAdtFactsForTagCond(
                  condExpr,
                  true,
                  baseFacts,
                  ctx.tagPredRules,
                  ctx.nullaryAdts,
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
                varMinBounds: refineStsMinBoundsForCond(condExpr, false, lowerEnv),
                varGeVars: refineStsGePairsForCond(condExpr, false, ctx.varGeVars, ctx.condRules),
                possibleAdtCtors: narrowAdtFactsForTagCond(
                  condExpr,
                  false,
                  baseFacts,
                  ctx.tagPredRules,
                  ctx.nullaryAdts,
                ),
              }
            : ctx;
        if (condExpr !== undefined) {
          const staticCond = evalStaticStsCond(condExpr, ctx);
          if (staticCond === true) return bodyWith(armMap.get('True'), ind, tCtx);
          if (staticCond === false) return bodyWith(armMap.get('False'), ind, fCtx);
        }
        const tCode = bodyWith(armMap.get('True'), `${ind}  `, tCtx);
        const fCode = bodyWith(armMap.get('False'), tco === null ? ind : `${ind}  `, fCtx);
        if (tco === null && isStsNumericScalarRetCtx(ctx)) {
          return emitFoldedStsEarlyReturnIf(scrutExpr, tCode, fCode, ind);
        }
        if (tco === null && tCtx.possibleAdtCtors === baseFacts && fCtx.possibleAdtCtors === baseFacts) {
          const collapsed = tryCollapseStsBoolIfReturn(scrutExpr, tCode, fCode, ind);
          if (collapsed !== null) return collapsed;
        }
        return tco === null
          ? `${ind}if (${scrutExpr}) {\n${tCode}${ind}}\n${fCode}`
          : `${ind}if (${scrutExpr}) {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
      }
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      return stsEmitAdtOrListMatch(s, scrutExpr, ind, tco, ctx, stsStmt);
    }
  }
}
