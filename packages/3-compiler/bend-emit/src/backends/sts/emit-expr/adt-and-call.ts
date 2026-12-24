// ADT/List constructor singletons, constant-replicate unrolling, and path-refined inline call emission for STS/TS.
import { ctorInfoFor } from '../../../phases/frontend.js';
import { type Expr, id, narrowAdtFactsForTagCond, refuse, tyName } from '../../../phases/ir.js';
import {
  evalStaticStsCond,
  expandStsInlineCall,
  fmtStsInt32Arg,
  refineStsBoundsForCond,
  refineStsGePairsForCond,
  refineStsMinBoundsForCond,
  type StsEmitCtx,
  stsExprPossibleAdtCtors,
  stsLowerEnvFromCtx,
  stsTy,
} from '../../../phases/sts-analysis.js';
import { collapseStsRelationalExpr } from '../emit-stmt/step-cse.js';
import { tryCollapseStsContiguousEqChain } from '../u32-expr.js';

function closedConstAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args.length === 0 ? e.ctor : null;
  return closedConstListTail(e);
}

function closedConstListTail(e: Expr): string | null {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (closedConstAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

export function stsEmitConsExpr(
  e: Expr & { readonly k: 'cons' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string {
  const hCode = emitExpr(e.h, ctx);
  const tCode = emitExpr(e.t, ctx);
  const rhs = `{ $: "Con", head: ${hCode}, tail: ${tCode} }`;
  if (ctx.used.constListSingletons !== undefined && closedConstListTail(e) !== null) {
    const key = `${stsTy(e.el, ctx)}::${rhs}`;
    let entry = ctx.used.constListSingletons.get(key);
    if (entry === undefined) {
      entry = { constName: `__L${ctx.used.constListSingletons.size}`, elTy: e.el, rhs };
      ctx.used.constListSingletons.set(key, entry);
    }
    return entry.constName;
  }
  return rhs;
}

export function stsEmitCtorExpr(
  e: Expr & { readonly k: 'ctor' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string {
  const an = tyName(e.ty);
  const nullaryMap = ctx.nullaryAdts.get(an);
  if (nullaryMap !== undefined) {
    const tag = nullaryMap.get(e.ctor);
    if (tag !== undefined) return `(${tag} as ${an})`;
  }
  const info = ctorInfoFor(e.ctor, e.ty);
  if (info.fields.length === 0 && ctx.used.zeroCtorSingletons !== undefined) {
    const key = `${an}::${e.ctor}`;
    let entry = ctx.used.zeroCtorSingletons.get(key);
    if (entry === undefined) {
      entry = { constName: `__C_${an}_${id(e.ctor)}`, adtName: an, ctorName: e.ctor };
      ctx.used.zeroCtorSingletons.set(key, entry);
    }
    return entry.constName;
  }
  return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${emitExpr(e.args[i] ?? refuse('missing field'), ctx)}`).join('')} }`;
}

export function stsEmitCallExpr(
  e: Expr & { readonly k: 'call' },
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): string {
  const repRule = ctx.constReplicateRules?.get(e.f);
  if (repRule !== undefined && e.args.length === 1 && e.args[0]?.k === 'nat') {
    const n = ctx.natRepr === 'u32' ? e.args[0].v >>> 0 : e.args[0].v;
    if (n >= 0 && n <= 4 && ctx.used.constListSingletons !== undefined) {
      let acc: Expr = { k: 'nil', el: repRule.elTy };
      for (let i = 0; i < n; i++) {
        acc = { k: 'cons', el: repRule.elTy, h: repRule.elemExpr, t: acc };
      }
      return emitExpr(acc, ctx);
    }
  }
  const eqRule = ctx.nullaryEqRules?.get(e.f);
  if (eqRule !== undefined && e.args.length === 2) {
    const lhsArg = e.args[eqRule.lhsIdx];
    const rhsArg = e.args[eqRule.rhsIdx];
    if (lhsArg !== undefined && rhsArg !== undefined) {
      const pL = stsExprPossibleAdtCtors(lhsArg, ctx);
      const pR = stsExprPossibleAdtCtors(rhsArg, ctx);
      if (pL !== undefined && pR !== undefined) {
        if ([...pL].every((c) => !pR.has(c))) return String(eqRule.invert);
        if (pL.size === 1 && pR.size === 1) return String(!eqRule.invert);
      }
      const lhs = emitExpr(lhsArg, ctx);
      const rhs = emitExpr(rhsArg, ctx);
      const op = eqRule.invert ? '!==' : '===';
      return ctx.nullaryAdts.has(eqRule.adtName) ? `(${lhs} ${op} ${rhs})` : `((${lhs}).$ ${op} (${rhs}).$)`;
    }
  }
  const tpRule = ctx.tagPredRules?.get(e.f);
  if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
    const p0 = stsExprPossibleAdtCtors(e.args[0], ctx);
    if (p0 !== undefined) {
      if (!p0.has(tpRule.targetCtor)) return String(tpRule.invert);
      if (p0.size === 1) return String(!tpRule.invert);
    }
    const argCode = emitExpr(e.args[0], ctx);
    const op = tpRule.invert ? '!==' : '===';
    const nullaryMap = ctx.nullaryAdts.get(tpRule.adtName);
    if (nullaryMap !== undefined) {
      const tag = nullaryMap.get(tpRule.targetCtor);
      if (tag !== undefined) return `(${argCode} ${op} (${tag} as ${tpRule.adtName}))`;
    }
    return `((${argCode}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
  }
  const rangeCollapsed = tryCollapseStsContiguousEqChain(e, ctx, emitExpr);
  if (rangeCollapsed !== null) return rangeCollapsed;
  const exp = expandStsInlineCall(e, ctx.condRules);
  if (exp !== null) {
    const lowerEnv = stsLowerEnvFromCtx(ctx);
    const tCtx: StsEmitCtx = {
      ...ctx,
      varMaxBounds: refineStsBoundsForCond(exp.cond, true, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds),
      varMinBounds: refineStsMinBoundsForCond(exp.cond, true, lowerEnv),
      varGeVars: refineStsGePairsForCond(exp.cond, true, ctx.varGeVars, ctx.condRules),
      possibleAdtCtors: narrowAdtFactsForTagCond(
        exp.cond,
        true,
        ctx.possibleAdtCtors,
        ctx.tagPredRules,
        ctx.nullaryAdts,
        ctx.nullaryEqRules,
      ),
    };
    const fCtx: StsEmitCtx = {
      ...ctx,
      varMaxBounds: refineStsBoundsForCond(exp.cond, false, ctx.varMaxBounds, ctx.condRules, ctx.fnReturnMaxBounds),
      varMinBounds: refineStsMinBoundsForCond(exp.cond, false, lowerEnv),
      varGeVars: refineStsGePairsForCond(exp.cond, false, ctx.varGeVars, ctx.condRules),
      possibleAdtCtors: narrowAdtFactsForTagCond(
        exp.cond,
        false,
        ctx.possibleAdtCtors,
        ctx.tagPredRules,
        ctx.nullaryAdts,
        ctx.nullaryEqRules,
      ),
    };
    const collapsed = collapseStsRelationalExpr(e, ctx);
    if (collapsed !== e) return emitExpr(collapsed, ctx);
    const staticCond = evalStaticStsCond(exp.cond, ctx);
    if (staticCond === true) return emitExpr(exp.trueExpr, tCtx);
    if (staticCond === false) return emitExpr(exp.falseExpr, fCtx);
    const cCode = emitExpr(exp.cond, ctx);
    if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
      if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
      if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
      return String(exp.trueExpr.v);
    }
    if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
      return `(${cCode} && ${emitExpr(exp.trueExpr, tCtx)})`;
    }
    if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
      return `(${cCode} || ${emitExpr(exp.falseExpr, fCtx)})`;
    }
    if (exp.falseExpr.k === 'bool' && exp.falseExpr.v) {
      return `((!${cCode}) || ${emitExpr(exp.trueExpr, tCtx)})`;
    }
    if (exp.trueExpr.k === 'bool' && !exp.trueExpr.v) {
      return `((!${cCode}) && ${emitExpr(exp.falseExpr, fCtx)})`;
    }
    return `(${cCode} ? ${emitExpr(exp.trueExpr, tCtx)} : ${emitExpr(exp.falseExpr, fCtx)})`;
  }
  const i32Slots = ctx.int32ParamFns?.get(e.f);
  const fmtArgs = e.args.map((a, idx) => {
    const code = emitExpr(a, ctx);
    return i32Slots?.has(idx) === true ? fmtStsInt32Arg(a, code, ctx) : code;
  });
  return `${id(e.f)}(${fmtArgs.join(', ')})`;
}
