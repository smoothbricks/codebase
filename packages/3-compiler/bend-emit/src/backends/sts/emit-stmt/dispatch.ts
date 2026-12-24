// Main statement, TCO, TRMC, and path-sensitive NonZero dead-branch pruning dispatcher for STS/TS modules.
import {
  type Arm,
  type Expr,
  killAdtFactVars,
  MAX_SAFE_NAT,
  narrowAdtFactsForTagCond,
  NAT,
  refuse,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  U32,
} from '../../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import {
  canSingleCheckMonotoneF64,
  evalStaticStsCond,
  expandStsInlineCall,
  exprReadsVarName,
  isGuaranteedStsU32Expr,
  killVarInStsGePairs,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  refineStsGePairsForCond,
  refineStsMinBoundsForCond,
  refineStsMinBoundsForNatMatch,
  type StsEmitCtx,
  stsExprMayThrow,
  stsLowerEnvFromCtx,
  stsNatMaxBound,
  stsNatMinBound,
  stsNatSubtreeMayOverflow,
  stsTy,
} from '../../../phases/sts-analysis.js';
import { stsExpr, stsU32OperandWith } from '../emit-expr.js';
import { stsUncheckedF64MonotoneExpr } from '../u32-expr.js';
import { stsEmitAdtOrListMatch } from './match-adt.js';
import { collapseStsRelationalExpr, killVarInStsCseMap, stsScalarCseKeyAndDeps } from './step-cse.js';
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
        const sfx = ctx.returnAspectSuffix ?? (ctx.mustReturnNonZero === true ? ' & NonZero' : '');
        const retR = sfx !== '' ? `(__r as ${ctx.baseRetTy ?? 'number'}${sfx})` : '__r';
        return `${ind}const __r: number = ${rawCode};\n${ind}if (!(__r <= MAX_SAFE_NAT)) throw new Error("Nat past 2^48");\n${ind}return ${retR};\n`;
      }
      const rawRetCode = ctx.mustReturnU32 === true ? stsU32OperandWith(s.e, ctx) : stsExpr(s.e, ctx);
      const sfx = ctx.returnAspectSuffix ?? (ctx.mustReturnNonZero === true ? ' & NonZero' : '');
      const retBase = ctx.baseRetTy ?? stsTy(ctx.mustReturnU32 === true ? U32 : NAT, ctx);
      const retCode = sfx !== '' ? `(${rawRetCode} as ${retBase}${sfx})` : rawRetCode;
      return `${ind}return ${retCode};\n`;
    }
    case 'let': {
      let effE = collapseStsRelationalExpr(s.e, ctx);
      if (s.ty.k === 'nat' || s.ty.k === 'u32' || s.ty.k === 'bool') {
        const preCse = stsScalarCseKeyAndDeps(effE, ctx);
        const hit = preCse !== null ? ctx.cseExprToVar?.get(preCse.key) : undefined;
        if (hit !== undefined) effE = { k: 'var', n: hit.varName, ty: s.ty };
      }
      const nextKnown =
        (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32')) && isGuaranteedStsU32Expr(effE, ctx)
          ? new Set([...ctx.knownU32Vars, s.n])
          : ctx.knownU32Vars;
      const lowerEnv = stsLowerEnvFromCtx(ctx);
      const nextBounds = new Map(ctx.varMaxBounds);
      const nextMinBounds = new Map(ctx.varMinBounds ?? []);
      if (s.ty.k === 'u32') {
        nextBounds.set(s.n, 0xffffffff);
        nextMinBounds.set(s.n, stsNatMinBound(effE, lowerEnv));
      } else if (s.ty.k === 'nat') {
        nextBounds.set(
          s.n,
          Math.min(MAX_SAFE_NAT, stsNatMaxBound(effE, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds)),
        );
        nextMinBounds.set(s.n, stsNatMinBound(effE, lowerEnv));
      } else {
        nextBounds.delete(s.n);
        nextMinBounds.delete(s.n);
      }
      let nextGeVars = killVarInStsGePairs(ctx.varGeVars, s.n);
      if (s.ty.k === 'nat' || s.ty.k === 'u32') {
        const cmpTy = s.ty.k === 'u32' ? ('u32' as const) : ('nat' as const);
        const selfVar: Expr = { k: 'var', n: s.n, ty: s.ty };
        if (effE.k === 'var' && effE.n !== s.n) {
          nextGeVars = refineStsGePairsForCond(
            { k: 'cmp', op: '==', ty: cmpTy, a: selfVar, b: effE },
            true,
            nextGeVars,
            ctx.condRules,
          );
        } else if ((s.e.k === 'natbin' || s.e.k === 'u32bin') && s.e.op === 'min') {
          if (s.e.a.k === 'var' && s.e.a.n !== s.n) {
            nextGeVars = refineStsGePairsForCond(
              { k: 'cmp', op: '>=', ty: cmpTy, a: s.e.a, b: selfVar },
              true,
              nextGeVars,
              ctx.condRules,
            );
          }
          if (s.e.b.k === 'var' && s.e.b.n !== s.n) {
            nextGeVars = refineStsGePairsForCond(
              { k: 'cmp', op: '>=', ty: cmpTy, a: s.e.b, b: selfVar },
              true,
              nextGeVars,
              ctx.condRules,
            );
          }
        } else if ((s.e.k === 'natbin' || s.e.k === 'u32bin') && s.e.op === 'max') {
          if (s.e.a.k === 'var' && s.e.a.n !== s.n) {
            nextGeVars = refineStsGePairsForCond(
              { k: 'cmp', op: '>=', ty: cmpTy, a: selfVar, b: s.e.a },
              true,
              nextGeVars,
              ctx.condRules,
            );
          }
          if (s.e.b.k === 'var' && s.e.b.n !== s.n) {
            nextGeVars = refineStsGePairsForCond(
              { k: 'cmp', op: '>=', ty: cmpTy, a: selfVar, b: s.e.b },
              true,
              nextGeVars,
              ctx.condRules,
            );
          }
        }
      }
      const nextNonEmpty = new Set(ctx.nonEmptyListVars ?? []);
      if (s.ty.k === 'list' && (s.e.k === 'cons' || (s.e.k === 'var' && ctx.nonEmptyListVars?.has(s.e.n) === true))) {
        nextNonEmpty.add(s.n);
      } else {
        nextNonEmpty.delete(s.n);
      }
      const inlinedLet = expandStsInlineCall(effE, ctx.condRules);
      if (
        (s.ty.k === 'nat' || s.ty.k === 'u32') &&
        inlinedLet !== null &&
        inlinedLet.cond.k === 'cmp' &&
        inlinedLet.trueExpr.k === 'var' &&
        inlinedLet.falseExpr.k === 'var'
      ) {
        const cmpTy = s.ty.k === 'u32' ? ('u32' as const) : ('nat' as const);
        const selfVar: Expr = { k: 'var', n: s.n, ty: s.ty };
        const { op, a: ca, b: cb } = inlinedLet.cond;
        const tN = inlinedLet.trueExpr.n;
        const fN = inlinedLet.falseExpr.n;
        const isMin =
          ((op === '<' || op === '<=') && ca.k === 'var' && cb.k === 'var' && ca.n === tN && cb.n === fN) ||
          ((op === '>' || op === '>=') && ca.k === 'var' && cb.k === 'var' && cb.n === tN && ca.n === fN);
        const isMax =
          ((op === '>' || op === '>=') && ca.k === 'var' && cb.k === 'var' && ca.n === tN && cb.n === fN) ||
          ((op === '<' || op === '<=') && ca.k === 'var' && cb.k === 'var' && cb.n === tN && ca.n === fN);
        if (isMin) {
          if (tN !== s.n)
            nextGeVars = refineStsGePairsForCond(
              {
                k: 'cmp',
                op: '>=',
                ty: cmpTy,
                a: inlinedLet.trueExpr,
                b: selfVar,
              },
              true,
              nextGeVars,
              ctx.condRules,
            );
          if (fN !== s.n)
            nextGeVars = refineStsGePairsForCond(
              {
                k: 'cmp',
                op: '>=',
                ty: cmpTy,
                a: inlinedLet.falseExpr,
                b: selfVar,
              },
              true,
              nextGeVars,
              ctx.condRules,
            );
        } else if (isMax) {
          if (tN !== s.n)
            nextGeVars = refineStsGePairsForCond(
              {
                k: 'cmp',
                op: '>=',
                ty: cmpTy,
                a: selfVar,
                b: inlinedLet.trueExpr,
              },
              true,
              nextGeVars,
              ctx.condRules,
            );
          if (fN !== s.n)
            nextGeVars = refineStsGePairsForCond(
              {
                k: 'cmp',
                op: '>=',
                ty: cmpTy,
                a: selfVar,
                b: inlinedLet.falseExpr,
              },
              true,
              nextGeVars,
              ctx.condRules,
            );
        }
      }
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
      const nextCondEnv = new Map<string, Expr>();
      for (const [k, expr] of ctx.boolCondEnv ?? []) {
        if (k !== s.n && !exprReadsVarName(expr, s.n)) nextCondEnv.set(k, expr);
      }
      if (s.ty.k === 'bool') nextCondEnv.set(s.n, s.e);
      const nextCopyMap = new Map<string, string>();
      for (const [k, v] of ctx.varCopyMap ?? []) {
        if (k !== s.n && v !== s.n) nextCopyMap.set(k, v);
      }
      if (
        (s.ty.k === 'nat' || s.ty.k === 'u32' || s.ty.k === 'bool') &&
        effE.k === 'var' &&
        effE.n !== s.n &&
        !(tco?.params.some((p) => p.name === s.n || p.name === (effE.k === 'var' ? effE.n : '')) === true)
      ) {
        const rootTarget = ctx.varCopyMap?.get(effE.n) ?? effE.n;
        if (!(tco?.params.some((p) => p.name === rootTarget) === true)) {
          nextCopyMap.set(s.n, rootTarget);
        }
      }
      const nextCseMap = killVarInStsCseMap(ctx.cseExprToVar, s.n);
      if (s.ty.k === 'nat' || s.ty.k === 'u32' || s.ty.k === 'bool') {
        const cseInfo = stsScalarCseKeyAndDeps(effE, ctx);
        if (cseInfo !== null && !cseInfo.deps.has(s.n)) {
          const targetVar = nextCopyMap.get(s.n) ?? s.n;
          if (!(tco?.params.some((p) => p.name === targetVar) === true)) {
            nextCseMap.set(cseInfo.key, {
              varName: targetVar,
              deps: cseInfo.deps,
            });
          }
        }
      }
      const nextAdtFacts = killAdtFactVars(ctx.possibleAdtCtors, [s.n]);
      const nextCtx: StsEmitCtx = {
        ...ctx,
        knownU32Vars: nextKnown,
        varMaxBounds: nextBounds,
        varMinBounds: nextMinBounds,
        varGeVars: nextGeVars,
        nonEmptyListVars: nextNonEmpty,
        possibleAdtCtors: nextAdtFacts,
        varCopyMap: nextCopyMap,
        cseExprToVar: nextCseMap,
        letEnv: nextLetEnv,
        boolCondEnv: nextCondEnv,
      };
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const armMap = new Map<string, Arm>(s.body.arms.map((a) => [a.ctor, a]));
        const tArm = armMap.get('True')?.body ?? s.body.dflt;
        const fArm = armMap.get('False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const nextLowerEnv = stsLowerEnvFromCtx(nextCtx);
          const tCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, true, nextBounds, ctx.condRules, ctx.fnReturnMaxBounds),
            varMinBounds: refineStsMinBoundsForCond(s.e, true, nextLowerEnv),
            varGeVars: refineStsGePairsForCond(s.e, true, nextGeVars, ctx.condRules),
            possibleAdtCtors: narrowAdtFactsForTagCond(s.e, true, nextAdtFacts, ctx.tagPredRules, ctx.nullaryAdts),
          };
          const fCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, false, nextBounds, ctx.condRules, ctx.fnReturnMaxBounds),
            varMinBounds: refineStsMinBoundsForCond(s.e, false, nextLowerEnv),
            varGeVars: refineStsGePairsForCond(s.e, false, nextGeVars, ctx.condRules),
            possibleAdtCtors: narrowAdtFactsForTagCond(s.e, false, nextAdtFacts, ctx.tagPredRules, ctx.nullaryAdts),
          };
          const staticCond = evalStaticStsCond(s.e, ctx);
          if (staticCond === true) return stsStmt(tArm, ind, tco, tCtx);
          if (staticCond === false) return stsStmt(fArm, ind, tco, fCtx);
          const condCode = stsExpr(s.e, ctx);
          const tCode = stsStmt(tArm, `${ind}  `, tco, tCtx);
          const fCode = stsStmt(fArm, `${ind}  `, tco, fCtx);
          return `${ind}if (${condCode}) {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
        }
      }
      const bodyCode = stsStmt(s.body, ind, tco, nextCtx);
      if (!new RegExp(`\\b${s.n}\\b`).test(bodyCode)) {
        if (!stsExprMayThrow(effE, ctx)) return bodyCode;
        return `${ind}void (${stsExpr(effE, ctx)});\n${bodyCode}`;
      }
      const initCode = stsExpr(effE, ctx);
      return `${ind}const ${s.n}: ${stsTy(s.ty, ctx)} = ${initCode};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const rawScrut = ctx.varCopyMap?.get(s.scrut) ?? s.scrut;
      const scrutExpr = ctx.u32VarMap.get(rawScrut) ?? rawScrut;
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
            pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succFlat)
              ? `${ind}const ${pb.n}: ${predTy} = ${predInit};\n`
              : '';
          return `${boundFlat}${succFlat}`;
        }
        const succ = bodyWith(succArm, `${ind}  `, sCtx);
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ)
            ? `${ind}  const ${pb.n}: ${predTy} = ${predInit};\n`
            : '';
        return `${ind}if (${scrutExpr} === 0) {\n${bodyWith(armMap.get('Zero'), `${ind}  `, zCtx)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool') {
        const condExpr = ctx.boolCondEnv?.get(s.scrut) ?? ctx.boolCondEnv?.get(rawScrut);
        const lowerEnv = stsLowerEnvFromCtx(ctx);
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
                  ctx.possibleAdtCtors,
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
                  ctx.possibleAdtCtors,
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
        return `${ind}if (${scrutExpr}) {\n${bodyWith(armMap.get('True'), `${ind}  `, tCtx)}${ind}} else {\n${bodyWith(armMap.get('False'), `${ind}  `, fCtx)}${ind}}\n`;
      }
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      return stsEmitAdtOrListMatch(s, scrutExpr, ind, tco, ctx, stsStmt);
    }
  }
}
