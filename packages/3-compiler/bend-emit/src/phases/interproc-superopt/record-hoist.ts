// Single-constructor record projection hoisting and recursive-ADT discovery.
import { extractSingleLeafRecordChain, simplifyCanonicalFn } from '../canonical-superopt.js';
import { adtCtors, collectTypes, computeRecursiveAdts } from '../frontend.js';
import {
  type Arm,
  children,
  type CtorInfo,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  nextTempUidForFn,
  type Stmt,
  stmtNodeCount,
  type Ty,
  tyName,
} from '../ir.js';
import { countTotalVarUsesStmt, isInlineCheapAtom } from './tail-helpers.js';

function singleCtorNonRecRecordOf(t: Ty, recAdts: ReadonlySet<string>): CtorInfo | null {
  if (t.k !== 'adt') return null;
  const an = tyName(t);
  if (recAdts.has(an)) return null;
  const ctors = adtCtors(t);
  const only = ctors[0];
  if (ctors.length !== 1 || only === undefined || only.fields.length === 0) return null;
  if (only.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === an)) return null;
  return only;
}

type HoistableCallHit = {
  readonly varName: string;
  readonly isSmallAccessor: boolean;
};

function classifySpecializableRecordCall(
  ce: Expr & { readonly k: 'call' },
  allowBranchingBody: boolean,
  origFn: Fn,
  fns: ReadonlyMap<string, Fn>,
  inScopeVars: ReadonlyMap<string, Ty>,
  alreadyMatched: ReadonlySet<string>,
  excludedVars: ReadonlySet<string>,
  recAdts: ReadonlySet<string>,
): HoistableCallHit | null {
  if (ce.f === origFn.name) return null;
  if (origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name))) return null;
  const callee = fns.get(ce.f);
  if (
    callee === undefined ||
    callee.recursive ||
    callee.params.length !== ce.args.length ||
    callee.body.k !== 'match' ||
    callee.body.ty.k !== 'adt'
  ) {
    return null;
  }
  const matchScrut = callee.body.scrut;
  const scrutIdx = callee.params.findIndex((p) => p.name === matchScrut);
  const scrutArg = scrutIdx >= 0 ? ce.args[scrutIdx] : undefined;
  if (scrutArg === undefined || scrutArg.k !== 'var') return null;
  const vName = scrutArg.n;
  if (alreadyMatched.has(vName) || excludedVars.has(vName)) return null;
  const vTy = inScopeVars.get(vName);
  if (vTy === undefined) return null;
  const onlyCtor = singleCtorNonRecRecordOf(vTy, recAdts);
  if (onlyCtor === null) return null;

  const hit = callee.body.arms.find((a) => a.ctor === onlyCtor.name);
  let selectedStmt: Stmt | null = null;
  let armBinds: readonly { readonly n: string; readonly ty: Ty }[] = [];
  if (hit !== undefined && hit.binds.length === onlyCtor.fields.length) {
    selectedStmt = hit.body;
    armBinds = hit.binds;
  } else if (hit === undefined && callee.body.dflt !== null) {
    selectedStmt = callee.body.dflt;
  }
  if (selectedStmt === null) return null;
  const isSingleLeaf = extractSingleLeafRecordChain(selectedStmt) !== null;
  if (!allowBranchingBody && !isSingleLeaf) return null;
  const nodes = stmtNodeCount(selectedStmt);
  if (nodes > 24) return null;

  const armBindNames = new Set(armBinds.map((b) => b.n));
  for (let j = 0; j < callee.params.length; j++) {
    const param = callee.params[j];
    const arg = ce.args[j];
    if (param === undefined || arg === undefined) return null;
    const uses = armBindNames.has(param.name) ? 0 : countTotalVarUsesStmt(selectedStmt, param.name);
    if (uses === 0 && !isTotalPureExpr(arg)) return null;
    if (uses >= 2 && !isInlineCheapAtom(arg)) return null;
  }
  return { varName: vName, isSmallAccessor: nodes <= 10 && isSingleLeaf };
}

export function hoistSingleCtorRecordMatches(
  fns: ReadonlyMap<string, Fn>,
  recAdts: ReadonlySet<string>,
  origFn: Fn,
  allowSelfCallVars = false,
): Fn {
  const uid = { n: nextTempUidForFn(origFn) };
  let didHoist = false;

  const collectExprHits = (
    e: Expr,
    allowBranching: boolean,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
    outOrder: string[],
    totals: Map<string, number>,
    smalls: Map<string, number>,
  ): void => {
    for (const ch of children(e)) {
      collectExprHits(ch, false, inScopeVars, alreadyMatched, excludedVars, outOrder, totals, smalls);
    }
    if (e.k === 'call') {
      const hit = classifySpecializableRecordCall(
        e,
        allowBranching,
        origFn,
        fns,
        inScopeVars,
        alreadyMatched,
        excludedVars,
        recAdts,
      );
      if (hit !== null) {
        if (!totals.has(hit.varName)) outOrder.push(hit.varName);
        totals.set(hit.varName, (totals.get(hit.varName) ?? 0) + 1);
        if (hit.isSmallAccessor) smalls.set(hit.varName, (smalls.get(hit.varName) ?? 0) + 1);
      }
    }
  };

  const isBoolGuardLet = (s: Stmt & { readonly k: 'let' }): boolean =>
    s.ty.k === 'bool' &&
    s.e.k === 'call' &&
    s.body.k === 'match' &&
    s.body.scrut === s.n &&
    isExhaustiveBoolMatch(s.body);

  const countSubtreeHitsForVar = (
    s: Stmt,
    targetVar: string,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
  ): { total: number; small: number } => {
    if (alreadyMatched.has(targetVar) || excludedVars.has(targetVar) || !inScopeVars.has(targetVar)) {
      return { total: 0, small: 0 };
    }
    switch (s.k) {
      case 'unreachable':
        return { total: 0, small: 0 };
      case 'ret': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, true, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        return { total: tot.get(targetVar) ?? 0, small: sm.get(targetVar) ?? 0 };
      }
      case 'let': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, isBoolGuardLet(s), inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        let total = tot.get(targetVar) ?? 0;
        let small = sm.get(targetVar) ?? 0;
        if (s.n !== targetVar) {
          const sub = countSubtreeHitsForVar(s.body, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        return { total, small };
      }
      case 'match': {
        if (s.scrut === targetVar) return { total: 0, small: 0 };
        let total = 0;
        let small = 0;
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === targetVar)) continue;
          const sub = countSubtreeHitsForVar(a.body, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        if (s.dflt !== null) {
          const sub = countSubtreeHitsForVar(s.dflt, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        return { total, small };
      }
    }
  };

  const wrapWithRecordMatches = (vars: readonly string[], inScopeVars: ReadonlyMap<string, Ty>, inner: Stmt): Stmt => {
    let cur = inner;
    for (let i = vars.length - 1; i >= 0; i--) {
      const v = vars[i];
      if (v === undefined) continue;
      const vTy = inScopeVars.get(v);
      if (vTy === undefined) continue;
      const onlyCtor = singleCtorNonRecRecordOf(vTy, recAdts);
      if (onlyCtor === null) continue;
      const prefix = uid.n++;
      const binds = onlyCtor.fields.map((fl, fi) => ({
        n: `__rp_${prefix}_${fi}`,
        ty: fl.ty,
      }));
      didHoist = true;
      const arm: Arm = { ctor: onlyCtor.name, binds, body: cur };
      cur = { k: 'match', scrut: v, ty: vTy, arms: [arm], dflt: null };
    }
    return cur;
  };

  const walk = (
    s: Stmt,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
  ): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'ret': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, true, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        const chosen = ord.filter((v) => (sm.get(v) ?? 0) >= 1 || (tot.get(v) ?? 0) >= 2);
        return chosen.length > 0 ? wrapWithRecordMatches(chosen, inScopeVars, s) : s;
      }
      case 'let': {
        const isSelfCallLet = origFn.recursive && s.e.k === 'call' && s.e.f === origFn.name;
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, isBoolGuardLet(s), inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        if (isSelfCallLet) {
          for (const v of inScopeVars.keys()) {
            if (v !== s.n && !alreadyMatched.has(v) && !excludedVars.has(v) && !tot.has(v)) {
              const sub = countSubtreeHitsForVar(s.body, v, inScopeVars, alreadyMatched, excludedVars);
              if (sub.total > 0) {
                ord.push(v);
                tot.set(v, sub.total);
                if (sub.small > 0) sm.set(v, sub.small);
              }
            }
          }
        }
        const chosen: string[] = [];
        for (const v of ord) {
          let vTot = tot.get(v) ?? 0;
          let vSm = sm.get(v) ?? 0;
          if (!isSelfCallLet && vSm < 1 && vTot < 2 && s.n !== v) {
            const sub = countSubtreeHitsForVar(s.body, v, inScopeVars, alreadyMatched, excludedVars);
            vTot += sub.total;
            vSm += sub.small;
          }
          if (vSm >= 1 || vTot >= 2) chosen.push(v);
        }
        const nextMatched = new Set(alreadyMatched);
        for (const v of chosen) nextMatched.add(v);
        nextMatched.delete(s.n);

        const nextScope = new Map(inScopeVars);
        nextScope.set(s.n, s.ty);

        const nextExcluded = new Set(excludedVars);
        if (!allowSelfCallVars && isSelfCallLet) {
          nextExcluded.add(s.n);
        } else {
          nextExcluded.delete(s.n);
        }

        const nextBody = walk(s.body, nextScope, nextMatched, nextExcluded);
        const rebuilt: Stmt = { ...s, body: nextBody };
        return chosen.length > 0 ? wrapWithRecordMatches(chosen, inScopeVars, rebuilt) : rebuilt;
      }
      case 'match': {
        const arms = s.arms.map((a) => {
          const nextScope = new Map(inScopeVars);
          const nextMatched = new Set(alreadyMatched);
          const nextExcluded = new Set(excludedVars);
          if (!a.binds.some((b) => b.n === s.scrut) && s.ty.k !== 'nat') {
            nextMatched.add(s.scrut);
          }
          for (const b of a.binds) {
            nextScope.set(b.n, b.ty);
            nextMatched.delete(b.n);
            nextExcluded.delete(b.n);
          }
          return { ...a, body: walk(a.body, nextScope, nextMatched, nextExcluded) };
        });
        const dflt = s.dflt !== null ? walk(s.dflt, inScopeVars, alreadyMatched, excludedVars) : null;
        return { ...s, arms, dflt };
      }
    }
  };

  const initScope = new Map<string, Ty>();
  for (const p of origFn.params) initScope.set(p.name, p.ty);
  const nextBody = walk(origFn.body, initScope, new Set(), new Set());
  if (!didHoist) return origFn;
  return simplifyCanonicalFn({ ...origFn, body: nextBody }, fns);
}

export function computeProgramRecursiveAdts(fns: readonly Fn[]): Set<string> {
  const types = collectTypes({ fns: [...fns], laws: [], cases: new Map() });
  return computeRecursiveAdts(types.adts);
}
