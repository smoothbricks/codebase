// Let-binding range, relational, CSE, copy-propagation, and AdtCtorFacts context builder for STS/TS statements.
import { adtCtors } from '../../../phases/frontend.js';
import { type Expr, killAdtFactVars, MAX_SAFE_NAT, type Stmt, type TcoCtx } from '../../../phases/ir.js';
import {
  expandStsInlineCall,
  exprReadsVarName,
  isGuaranteedStsU32Expr,
  killStsFieldAccessVars,
  killVarInStsGePairs,
  refineStsGePairsForCond,
  type StsEmitCtx,
  stsExprPossibleAdtCtors,
  stsLowerEnvFromCtx,
  stsNatMaxBound,
  stsNatMinBound,
} from '../../../phases/sts-analysis.js';
import { collapseStsRelationalExpr, killVarInStsCseMap, stsScalarCseKeyAndDeps } from './step-cse.js';

export interface StsLetTransition {
  readonly effE: Expr;
  readonly nextCtx: StsEmitCtx;
}

export function buildStsLetTransition(
  s: Extract<Stmt, { readonly k: 'let' }>,
  tco: TcoCtx | null,
  ctx: StsEmitCtx,
): StsLetTransition {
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
      if (tN !== s.n) {
        nextGeVars = refineStsGePairsForCond(
          { k: 'cmp', op: '>=', ty: cmpTy, a: inlinedLet.trueExpr, b: selfVar },
          true,
          nextGeVars,
          ctx.condRules,
        );
      }
      if (fN !== s.n) {
        nextGeVars = refineStsGePairsForCond(
          { k: 'cmp', op: '>=', ty: cmpTy, a: inlinedLet.falseExpr, b: selfVar },
          true,
          nextGeVars,
          ctx.condRules,
        );
      }
    } else if (isMax) {
      if (tN !== s.n) {
        nextGeVars = refineStsGePairsForCond(
          { k: 'cmp', op: '>=', ty: cmpTy, a: selfVar, b: inlinedLet.trueExpr },
          true,
          nextGeVars,
          ctx.condRules,
        );
      }
      if (fN !== s.n) {
        nextGeVars = refineStsGePairsForCond(
          { k: 'cmp', op: '>=', ty: cmpTy, a: selfVar, b: inlinedLet.falseExpr },
          true,
          nextGeVars,
          ctx.condRules,
        );
      }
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
  const nextFieldAccess = killStsFieldAccessVars(ctx.fieldAccessMap, [s.n]);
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
    if (!(tco?.params.some((p) => p.name === rootTarget) === true) && nextFieldAccess?.has(rootTarget) !== true) {
      nextCopyMap.set(s.n, rootTarget);
    }
  }
  const nextCseMap = killVarInStsCseMap(ctx.cseExprToVar, s.n);
  if (s.ty.k === 'nat' || s.ty.k === 'u32' || s.ty.k === 'bool') {
    const cseInfo = stsScalarCseKeyAndDeps(effE, ctx);
    if (cseInfo !== null && !cseInfo.deps.has(s.n)) {
      const targetVar = nextCopyMap.get(s.n) ?? s.n;
      if (!(tco?.params.some((p) => p.name === targetVar) === true) && nextFieldAccess?.has(targetVar) !== true) {
        nextCseMap.set(cseInfo.key, {
          varName: targetVar,
          deps: cseInfo.deps,
        });
      }
    }
  }
  let nextAdtFacts = killAdtFactVars(ctx.possibleAdtCtors, [s.n]);
  if (s.ty.k === 'adt' && !(tco?.params.some((p) => p.name === s.n) === true)) {
    const possible = stsExprPossibleAdtCtors(effE, ctx);
    if (possible !== undefined && possible.size < adtCtors(s.ty).length) {
      const updated = new Map(nextAdtFacts ?? []);
      updated.set(s.n, possible);
      nextAdtFacts = updated;
    }
  }
  let nextInt32Nullary = ctx.int32NullaryVars;
  if (nextInt32Nullary?.has(s.n) === true) {
    const m = new Map(nextInt32Nullary);
    m.delete(s.n);
    nextInt32Nullary = m;
  }
  return {
    effE,
    nextCtx: {
      ...ctx,
      int32NullaryVars: nextInt32Nullary,
      knownU32Vars: nextKnown,
      varMaxBounds: nextBounds,
      varMinBounds: nextMinBounds,
      varGeVars: nextGeVars,
      nonEmptyListVars: nextNonEmpty,
      possibleAdtCtors: nextAdtFacts,
      varCopyMap: nextCopyMap,
      fieldAccessMap: nextFieldAccess,
      cseExprToVar: nextCseMap,
      letEnv: nextLetEnv,
      boolCondEnv: nextCondEnv,
    },
  };
}
