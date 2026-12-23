// Multi-backend short-circuit conditional, nullary-ADT equality, and ADT tag-predicate rules.
import { adtCtors } from '../frontend.js';
import {
  type AdtTy,
  countRawVarUsesExpr,
  type CtorInfo,
  type Expr,
  type Fn,
  isExhaustiveBoolMatch,
  type Param,
  type Stmt,
  substExpr,
  tyName,
} from '../ir.js';
import { countTotalVarUsesStmt } from './tail-helpers.js';

export interface CondInlineRule {
  readonly params: readonly Param[];
  readonly scrutIdx: number;
  readonly trueExpr: Expr;
  readonly falseExpr: Expr;
}

export interface NullaryAdtEqRule {
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly lhsIdx: 0 | 1;
  readonly rhsIdx: 0 | 1;
  readonly invert: boolean;
}

export interface AdtTagPredRule {
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly targetCtor: string;
  readonly targetHasFields: boolean;
  readonly isNullaryAdt: boolean;
  readonly invert: boolean;
}

export function expandCondInlineCall(
  e: Expr,
  condRules: ReadonlyMap<string, CondInlineRule>,
): { readonly cond: Expr; readonly trueExpr: Expr; readonly falseExpr: Expr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, Expr>();
  for (let i = 0; i < rule.params.length; i++) {
    const param = rule.params[i];
    const arg = e.args[i];
    if (param !== undefined && arg !== undefined) subst.set(param.name, arg);
  }
  return {
    cond,
    trueExpr: substExpr(rule.trueExpr, subst),
    falseExpr: substExpr(rule.falseExpr, subst),
  };
}

export function collectCondInlineRules(
  fns: readonly Fn[],
  allowFn?: (f: Fn, rule: CondInlineRule) => boolean,
): Map<string, CondInlineRule> {
  const out = new Map<string, CondInlineRule>();
  const tryEnroll = (f: Fn, scrutIdx: number, trueExpr: Expr, falseExpr: Expr): boolean => {
    const scrutParam = f.params[scrutIdx];
    if (scrutParam === undefined) return false;
    if (countRawVarUsesExpr(trueExpr, scrutParam.name) > 0 || countRawVarUsesExpr(falseExpr, scrutParam.name) > 0) {
      return false;
    }
    const linearInOtherParams = f.params.every(
      (param, idx) =>
        idx === scrutIdx ||
        countRawVarUsesExpr(trueExpr, param.name) + countRawVarUsesExpr(falseExpr, param.name) === 1,
    );
    if (!linearInOtherParams) return false;
    const rule: CondInlineRule = { params: f.params, scrutIdx, trueExpr, falseExpr };
    if (allowFn !== undefined && !allowFn(f, rule)) return false;
    out.set(f.name, rule);
    return true;
  };

  for (const f of fns) {
    if (f.recursive) continue;
    if (f.body.k !== 'match' || f.body.ty.k !== 'bool' || !isExhaustiveBoolMatch(f.body)) continue;
    const matchStmt = f.body;
    const scrutIdx = f.params.findIndex((param) => param.name === matchStmt.scrut && param.ty.k === 'bool');
    if (scrutIdx < 0) continue;
    const trueArm = matchStmt.arms.find((a) => a.ctor === 'True')?.body ?? matchStmt.dflt;
    const falseArm = matchStmt.arms.find((a) => a.ctor === 'False')?.body ?? matchStmt.dflt;
    if (trueArm === null || falseArm === null || trueArm.k !== 'ret' || falseArm.k !== 'ret') continue;
    tryEnroll(f, scrutIdx, trueArm.e, falseArm.e);
  }

  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (f.recursive || out.has(f.name) || f.body.k !== 'ret') continue;
      const exp = expandCondInlineCall(f.body.e, out);
      if (exp === null) continue;
      let condName: string | null = exp.cond.k === 'var' ? exp.cond.n : null;
      let trueExpr = exp.trueExpr;
      let falseExpr = exp.falseExpr;
      if (condName === null) {
        const innerCond = expandCondInlineCall(exp.cond, out);
        if (
          innerCond !== null &&
          innerCond.cond.k === 'var' &&
          innerCond.trueExpr.k === 'bool' &&
          innerCond.falseExpr.k === 'bool' &&
          innerCond.trueExpr.v !== innerCond.falseExpr.v
        ) {
          condName = innerCond.cond.n;
          if (!innerCond.trueExpr.v) {
            trueExpr = exp.falseExpr;
            falseExpr = exp.trueExpr;
          }
        }
      }
      if (condName === null) continue;
      const scrutIdx = f.params.findIndex((param) => param.name === condName && param.ty.k === 'bool');
      if (scrutIdx < 0) continue;
      if (tryEnroll(f, scrutIdx, trueExpr, falseExpr)) changed = true;
    }
  }
  return out;
}

export function collectAdtTagPredRules(fns: readonly Fn[]): Map<string, AdtTagPredRule> {
  const out = new Map<string, AdtTagPredRule>();
  for (const f of fns) {
    const p0 = f.params[0];
    if (f.recursive || f.params.length !== 1 || p0 === undefined || p0.ty.k !== 'adt' || f.ret.k !== 'bool') {
      continue;
    }
    const ctors = adtCtors(p0.ty);
    if (ctors.length < 2) continue;
    if (f.body.k !== 'match' || f.body.scrut !== p0.name || f.body.ty.k !== 'adt') continue;
    const dfltVal =
      f.body.dflt === null ? null : f.body.dflt.k === 'ret' && f.body.dflt.e.k === 'bool' ? f.body.dflt.e.v : undefined;
    if (dfltVal === undefined) continue;
    const trueCtors: CtorInfo[] = [];
    const falseCtors: CtorInfo[] = [];
    let ok = true;
    const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = armByCtor.get(c.name);
      let val: boolean | null = null;
      if (arm !== undefined) {
        if (
          arm.body.k !== 'ret' ||
          arm.body.e.k !== 'bool' ||
          arm.binds.some((b) => countTotalVarUsesStmt(arm.body, b.n) > 0)
        ) {
          ok = false;
          break;
        }
        val = arm.body.e.v;
      } else if (dfltVal !== null) {
        val = dfltVal;
      } else {
        ok = false;
        break;
      }
      if (val) trueCtors.push(c);
      else falseCtors.push(c);
    }
    if (!ok) continue;
    const isNullaryAdt = ctors.every((c) => c.fields.length === 0);
    if (trueCtors.length === 1 && trueCtors[0] !== undefined) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: tyName(p0.ty),
        targetCtor: trueCtors[0].name,
        targetHasFields: trueCtors[0].fields.length > 0,
        isNullaryAdt,
        invert: false,
      });
    } else if (falseCtors.length === 1 && falseCtors[0] !== undefined) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: tyName(p0.ty),
        targetCtor: falseCtors[0].name,
        targetHasFields: falseCtors[0].fields.length > 0,
        isNullaryAdt,
        invert: true,
      });
    }
  }
  return out;
}

export function collectNullaryAdtEqRules(
  fns: readonly Fn[],
  tagPreds?: ReadonlyMap<string, AdtTagPredRule>,
): Map<string, NullaryAdtEqRule> {
  const preds = tagPreds ?? collectAdtTagPredRules(fns);
  const out = new Map<string, NullaryAdtEqRule>();
  const evalInnerArm = (
    s: Stmt,
    innerParam: string,
    outerCtor: string,
    ctors: readonly CtorInfo[],
  ): 'eq' | 'neq' | null => {
    if (s.k === 'ret' && s.e.k === 'call' && s.e.args.length === 1) {
      const a0 = s.e.args[0];
      const tp = preds.get(s.e.f);
      if (a0?.k === 'var' && a0.n === innerParam && tp !== undefined && tp.targetCtor === outerCtor) {
        return tp.invert ? 'neq' : 'eq';
      }
    }
    if (s.k !== 'match' || s.scrut !== innerParam || s.ty.k !== 'adt') return null;
    const dfltVal = s.dflt === null ? null : s.dflt.k === 'ret' && s.dflt.e.k === 'bool' ? s.dflt.e.v : undefined;
    if (dfltVal === undefined) return null;
    let mode: 'eq' | 'neq' | null = null;
    const innerArmByCtor = new Map(s.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = innerArmByCtor.get(c.name);
      let v: boolean | null = null;
      if (arm !== undefined) {
        if (arm.body.k !== 'ret' || arm.body.e.k !== 'bool') return null;
        v = arm.body.e.v;
      } else if (dfltVal !== null) {
        v = dfltVal;
      } else {
        return null;
      }
      const expectedEq = c.name === outerCtor;
      const cand: 'eq' | 'neq' = v === expectedEq ? 'eq' : 'neq';
      if (mode === null) mode = cand;
      else if (mode !== cand) return null;
    }
    return mode;
  };

  for (const f of fns) {
    const [p0, p1] = f.params;
    if (
      f.recursive ||
      f.params.length !== 2 ||
      p0 === undefined ||
      p1 === undefined ||
      p0.ty.k !== 'adt' ||
      p1.ty.k !== 'adt' ||
      f.ret.k !== 'bool'
    ) {
      continue;
    }
    const an = tyName(p0.ty);
    if (an !== tyName(p1.ty)) continue;
    const ctors = adtCtors(p0.ty);
    if (ctors.length < 2 || ctors.some((c) => c.fields.length > 0)) continue;
    if (f.body.k !== 'match' || f.body.dflt !== null || f.body.arms.length !== ctors.length) continue;
    const outerIs0 = f.body.scrut === p0.name;
    const outerIs1 = f.body.scrut === p1.name;
    if (!outerIs0 && !outerIs1) continue;
    const innerName = outerIs0 ? p1.name : p0.name;
    let overall: 'eq' | 'neq' | null = null;
    let ok = true;
    const outerArmByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = outerArmByCtor.get(c.name);
      if (arm === undefined) {
        ok = false;
        break;
      }
      const sub = evalInnerArm(arm.body, innerName, c.name, ctors);
      if (sub === null || (overall !== null && overall !== sub)) {
        ok = false;
        break;
      }
      overall = sub;
    }
    if (ok && overall !== null) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: an,
        lhsIdx: 0,
        rhsIdx: 1,
        invert: overall === 'neq',
      });
    }
  }
  return out;
}
