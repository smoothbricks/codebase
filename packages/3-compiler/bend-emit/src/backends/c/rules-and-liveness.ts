// C11 inline conditional, tag-predicate, and nullary-enum equality rule extraction plus live-function pruning.
import type { AdtLayout, CExpr, CFn, CParam, CStmt, CTy } from './types-and-layout.js';

export interface CCondRule {
  readonly params: readonly CParam[];
  readonly scrutIdx: number;
  readonly tExpr: CExpr;
  readonly fExpr: CExpr;
}

export interface CTagRule {
  readonly layout: AdtLayout;
  readonly constName: string;
  readonly invert: boolean;
}

export interface CEqRule {
  readonly invert: boolean;
}

export interface CFunctionAnalysis {
  readonly condRules: ReadonlyMap<string, CCondRule>;
  readonly tagRules: ReadonlyMap<string, CTagRule>;
  readonly eqRules: ReadonlyMap<string, CEqRule>;
  readonly activeFns: readonly CFn[];
  readonly fnCName: ReadonlyMap<string, string>;
  readonly exportedFunctions: readonly string[];
}

export function cCountVarExpr(e: CExpr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return 0;
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return cCountVarExpr(e.a, target);
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return cCountVarExpr(e.a, target) + cCountVarExpr(e.b, target);
    case 'cons':
      return cCountVarExpr(e.h, target) + cCountVarExpr(e.t, target);
    case 'ctor':
    case 'call':
      return e.args.reduce((s, a) => s + cCountVarExpr(a, target), 0);
  }
}

export function cSubstExpr(e: CExpr, subst: ReadonlyMap<string, CExpr>): CExpr {
  if (e.k === 'var') return subst.get(e.n) ?? e;
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return { ...e, a: cSubstExpr(e.a, subst) };
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return { ...e, a: cSubstExpr(e.a, subst), b: cSubstExpr(e.b, subst) };
    case 'cons':
      return { ...e, h: cSubstExpr(e.h, subst), t: cSubstExpr(e.t, subst) };
    case 'ctor':
      return { ...e, args: e.args.map((a) => cSubstExpr(a, subst)) };
    case 'call':
      return { ...e, args: e.args.map((a) => cSubstExpr(a, subst)) };
  }
}

export function expandCCond(
  e: CExpr,
  condRules: ReadonlyMap<string, CCondRule>,
): { readonly cond: CExpr; readonly tExpr: CExpr; readonly fExpr: CExpr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, CExpr>();
  rule.params.forEach((p, idx) => {
    const a = e.args[idx];
    if (a !== undefined) subst.set(p.name, a);
  });
  return { cond, tExpr: cSubstExpr(rule.tExpr, subst), fExpr: cSubstExpr(rule.fExpr, subst) };
}

export interface AnalyzeCFunctionsInput {
  readonly prefix: string;
  readonly fns: readonly CFn[];
  readonly exportedNames: ReadonlySet<string>;
  readonly layoutMap: ReadonlyMap<string, AdtLayout>;
  readonly isRecAdt: (t: CTy) => boolean;
  readonly tyName: (t: CTy) => string;
  readonly id: (k: string) => string;
  readonly claimGlobal: (cName: string, desc: string) => void;
}

export function analyzeCProgramFunctions(inp: AnalyzeCFunctionsInput): CFunctionAnalysis {
  const { prefix, fns, exportedNames, layoutMap, isRecAdt, tyName, id, claimGlobal } = inp;
  const condRules = new Map<string, CCondRule>();
  const tagRules = new Map<string, CTagRule>();
  const eqRules = new Map<string, CEqRule>();

  for (const f of fns) {
    if (f.recursive) continue;
    const fBody = f.body;
    if (fBody.k === 'match' && fBody.ty.k === 'bool') {
      const bArms = new Map(fBody.arms.map((a) => [a.ctor, a]));
      if (fBody.dflt !== null || (bArms.has('True') && bArms.has('False'))) {
        const scrutN = fBody.scrut;
        const sIdx = f.params.findIndex((p) => p.ty.k === 'bool' && p.name === scrutN);
        const tArm = bArms.get('True')?.body ?? fBody.dflt;
        const fArm = bArms.get('False')?.body ?? fBody.dflt;
        if (sIdx >= 0 && tArm?.k === 'ret' && fArm?.k === 'ret') {
          if (cCountVarExpr(tArm.e, scrutN) === 0 && cCountVarExpr(fArm.e, scrutN) === 0) {
            const exactOne = f.params.every(
              (p, idx) => idx === sIdx || cCountVarExpr(tArm.e, p.name) + cCountVarExpr(fArm.e, p.name) === 1,
            );
            if (exactOne) {
              condRules.set(f.name, { params: f.params, scrutIdx: sIdx, tExpr: tArm.e, fExpr: fArm.e });
            }
          }
        }
      }
    }
    const p0 = f.params[0];
    if (f.params.length === 1 && p0?.ty.k === 'adt' && f.ret.k === 'bool' && !isRecAdt(p0.ty)) {
      const layout = layoutMap.get(tyName(p0.ty));
      if (
        layout !== undefined &&
        (layout.kind === 'enum' || layout.kind === 'tagged') &&
        layout.ctors.length >= 2 &&
        f.body.k === 'match' &&
        f.body.scrut === p0.name
      ) {
        const dVal =
          f.body.dflt === null
            ? null
            : f.body.dflt.k === 'ret' && f.body.dflt.e.k === 'bool'
              ? f.body.dflt.e.v
              : undefined;
        if (dVal !== undefined) {
          const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
          const tConsts: string[] = [];
          const fConsts: string[] = [];
          let ok = true;
          for (const lc of layout.ctors) {
            const arm = armByCtor.get(lc.name);
            let v: boolean | null = null;
            if (arm !== undefined) {
              if (arm.body.k !== 'ret' || arm.body.e.k !== 'bool') {
                ok = false;
                break;
              }
              v = arm.body.e.v;
            } else if (dVal !== null) v = dVal;
            else {
              ok = false;
              break;
            }
            if (v) tConsts.push(lc.constName);
            else fConsts.push(lc.constName);
          }
          if (ok && tConsts.length === 1 && tConsts[0] !== undefined) {
            tagRules.set(f.name, { layout, constName: tConsts[0], invert: false });
          } else if (ok && fConsts.length === 1 && fConsts[0] !== undefined) {
            tagRules.set(f.name, { layout, constName: fConsts[0], invert: true });
          }
        }
      }
    }
    const p1 = f.params[1];
    if (
      f.params.length === 2 &&
      p0?.ty.k === 'adt' &&
      p1?.ty.k === 'adt' &&
      f.ret.k === 'bool' &&
      tyName(p0.ty) === tyName(p1.ty)
    ) {
      const layout = layoutMap.get(tyName(p0.ty));
      if (
        layout?.kind === 'enum' &&
        layout.ctors.length >= 2 &&
        f.body.k === 'match' &&
        f.body.dflt === null &&
        f.body.arms.length === layout.ctors.length &&
        (f.body.scrut === p0.name || f.body.scrut === p1.name)
      ) {
        const innerParam = f.body.scrut === p0.name ? p1.name : p0.name;
        let mode: 'eq' | 'neq' | null = null;
        let ok = true;
        const outerArms = new Map(f.body.arms.map((a) => [a.ctor, a]));
        for (const lc of layout.ctors) {
          const arm = outerArms.get(lc.name);
          if (arm === undefined || arm.body.k !== 'match' || arm.body.scrut !== innerParam || arm.body.dflt !== null) {
            ok = false;
            break;
          }
          const innerArms = new Map(arm.body.arms.map((a) => [a.ctor, a]));
          for (const ic of layout.ctors) {
            const ia = innerArms.get(ic.name);
            if (ia?.body.k !== 'ret' || ia.body.e.k !== 'bool') {
              ok = false;
              break;
            }
            const cand: 'eq' | 'neq' = ia.body.e.v === (ic.name === lc.name) ? 'eq' : 'neq';
            if (mode === null) mode = cand;
            else if (mode !== cand) {
              ok = false;
              break;
            }
          }
          if (!ok) break;
        }
        if (ok && mode !== null) eqRules.set(f.name, { invert: mode === 'neq' });
      }
    }
  }

  const fnByNameC = new Map(fns.map((f) => [f.name, f]));
  const liveCFnSet = new Set<string>();
  const cQueue: string[] = [];
  for (const expN of exportedNames) {
    if (fnByNameC.has(expN) && !liveCFnSet.has(expN)) {
      liveCFnSet.add(expN);
      cQueue.push(expN);
    }
  }
  const markCExprCalls = (e: CExpr): void => {
    const exp = expandCCond(e, condRules);
    if (exp !== null) {
      markCExprCalls(exp.cond);
      markCExprCalls(exp.tExpr);
      markCExprCalls(exp.fExpr);
      return;
    }
    if (e.k === 'call') {
      if (!tagRules.has(e.f) && !eqRules.has(e.f) && fnByNameC.has(e.f) && !liveCFnSet.has(e.f)) {
        liveCFnSet.add(e.f);
        cQueue.push(e.f);
      }
      for (const a of e.args) markCExprCalls(a);
      return;
    }
    switch (e.k) {
      case 'nat':
      case 'u32':
      case 'bool':
      case 'nil':
      case 'var':
        return;
      case 'natun':
      case 'u32un':
      case 'u32tonat':
      case 'u32fromnat':
      case 'booltonat':
        markCExprCalls(e.a);
        return;
      case 'natbin':
      case 'u32bin':
      case 'u32shift':
      case 'cmp':
      case 'append':
        markCExprCalls(e.a);
        markCExprCalls(e.b);
        return;
      case 'cons':
        markCExprCalls(e.h);
        markCExprCalls(e.t);
        return;
      case 'ctor':
        for (const a of e.args) markCExprCalls(a);
        return;
    }
  };
  const markCStmtCalls = (s: CStmt): void => {
    if (s.k === 'ret') markCExprCalls(s.e);
    else if (s.k === 'let') {
      markCExprCalls(s.e);
      markCStmtCalls(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCStmtCalls(a.body);
      if (s.dflt !== null) markCStmtCalls(s.dflt);
    }
  };
  while (cQueue.length > 0) {
    const fnN = cQueue.pop();
    const fnObj = fnN !== undefined ? fnByNameC.get(fnN) : undefined;
    if (fnObj !== undefined) markCStmtCalls(fnObj.body);
  }
  const activeFns = fns.filter((f) => liveCFnSet.has(f.name));

  const fnCName = new Map<string, string>();
  const exportedFunctions: string[] = [];
  for (const f of activeFns) {
    const isExported = exportedNames.has(f.name);
    const name = isExported ? `${prefix}_${id(f.name)}` : `bend_fn_${id(f.name)}`;
    claimGlobal(name, `${isExported ? 'exported' : 'internal'} function ${f.name}`);
    fnCName.set(f.name, name);
    if (isExported) exportedFunctions.push(name);
  }

  return { condRules, tagRules, eqRules, activeFns, fnCName, exportedFunctions };
}
