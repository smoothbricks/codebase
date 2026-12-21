import { cancelPredPlusOneInStmt, simplifyCanonicalFn } from './canonical-superopt.js';
import { adtCtors, collectTypes, computeRecursiveAdts } from './frontend.js';
import {
  type Arm,
  children,
  countRawVarUsesExpr,
  type CtorInfo,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  type Stmt,
  stmtNodeCount,
  substAndAlphaStmt,
  type Ty,
  tyName,
} from './ir.js';

function isInlineCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function isPureBoolDecisionStmt(callee: Fn, s: Stmt): boolean {
  if (s.k === 'ret') return true;
  if (s.k !== 'match' || !isExhaustiveBoolMatch(s)) return false;
  const isBoolParam = callee.params.some((p) => p.ty.k === 'bool' && p.name === s.scrut);
  if (!isBoolParam) return false;
  return (
    s.arms.every((a) => isPureBoolDecisionStmt(callee, a.body)) &&
    (s.dflt === null || isPureBoolDecisionStmt(callee, s.dflt))
  );
}

function countVarUsesOnAnyPath(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countVarUsesOnAnyPath(s.body, target));
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? countVarUsesOnAnyPath(s.dflt, target) : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (bound.has(target)) continue;
        const u = countVarUsesOnAnyPath(a.body, target);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
  }
}

function countTotalVarUsesStmt(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countTotalVarUsesStmt(s.body, target));
    case 'match': {
      let total = s.scrut === target ? 1 : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (!bound.has(target)) total += countTotalVarUsesStmt(a.body, target);
      }
      if (s.dflt !== null) total += countTotalVarUsesStmt(s.dflt, target);
      return total;
    }
  }
}

function collectGlobalCallCounts(fns: readonly Fn[]): Map<string, number> {
  const counts = new Map<string, number>();
  const walkE = (e: Expr): void => {
    if (e.k === 'call') counts.set(e.f, (counts.get(e.f) ?? 0) + 1);
    for (const c of children(e)) walkE(c);
  };
  const walkS = (s: Stmt): void => {
    if (s.k === 'ret') walkE(s.e);
    else if (s.k === 'let') {
      walkE(s.e);
      walkS(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) walkS(a.body);
      if (s.dflt !== null) walkS(s.dflt);
    }
  };
  for (const f of fns) walkS(f.body);
  return counts;
}

function exprHasPlusOneOnVar(e: Expr, v: string): boolean {
  if (
    e.k === 'natbin' &&
    e.op === 'add' &&
    ((e.a.k === 'var' && e.a.n === v && e.b.k === 'nat' && e.b.v >= 1) ||
      (e.b.k === 'var' && e.b.n === v && e.a.k === 'nat' && e.a.v >= 1))
  ) {
    return true;
  }
  return children(e).some((c) => exprHasPlusOneOnVar(c, v));
}

function stmtHasPlusOneOnVar(s: Stmt, v: string): boolean {
  switch (s.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprHasPlusOneOnVar(s.e, v);
    case 'let':
      return exprHasPlusOneOnVar(s.e, v) || (s.n !== v && stmtHasPlusOneOnVar(s.body, v));
    case 'match':
      return (
        s.arms.some((a) => !a.binds.some((b) => b.n === v) && stmtHasPlusOneOnVar(a.body, v)) ||
        (s.dflt !== null && stmtHasPlusOneOnVar(s.dflt, v))
      );
  }
}

export function inlineSingleUseTailHelpers(order: readonly Fn[]): Fn[] {
  const globalCounts = collectGlobalCallCounts(order);
  const resolved = new Map<string, Fn>();
  const out: Fn[] = [];

  for (const origFn of order) {
    const uid = { n: 0 };
    let didInline = false;
    const inlineTail = (
      s: Stmt,
      depth: number,
      succPreds: ReadonlyMap<string, string>,
      knownVars: ReadonlySet<string>,
    ): Stmt => {
      if (depth > 6) return s;
      switch (s.k) {
        case 'unreachable':
          return s;
        case 'let': {
          const nextPreds = new Map(succPreds);
          nextPreds.delete(s.n);
          const nextKnown = new Set(knownVars);
          if (s.e.k === 'ctor' || s.e.k === 'cons' || s.e.k === 'nil' || s.e.k === 'bool' || s.e.k === 'nat') {
            nextKnown.add(s.n);
          } else {
            nextKnown.delete(s.n);
          }
          return { ...s, body: inlineTail(s.body, depth, nextPreds, nextKnown) };
        }
        case 'match': {
          const arms = s.arms.map((a) => {
            const bound = new Set(a.binds.map((b) => b.n));
            const nextPreds = new Map<string, string>();
            for (const [pred, orig] of succPreds) {
              if (!bound.has(pred) && !bound.has(orig)) nextPreds.set(pred, orig);
            }
            if (s.ty.k === 'nat' && a.ctor === 'Succ') {
              const pb = a.binds[0];
              if (pb !== undefined && pb.n !== s.scrut) nextPreds.set(pb.n, s.scrut);
            }
            const nextKnown = new Set<string>();
            for (const kv of knownVars) if (!bound.has(kv)) nextKnown.add(kv);
            if (!bound.has(s.scrut) && s.ty.k !== 'nat') nextKnown.add(s.scrut);
            return { ...a, body: inlineTail(a.body, depth, nextPreds, nextKnown) };
          });
          const dflt = s.dflt !== null ? inlineTail(s.dflt, depth, succPreds, knownVars) : null;
          return { ...s, arms, dflt };
        }
        case 'ret': {
          const ce = s.e;
          if (ce.k !== 'call' || ce.f === origFn.name) return s;
          if (origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name))) return s;
          const callee = resolved.get(ce.f);
          if (callee === undefined || callee.recursive || callee.params.length !== ce.args.length) {
            return s;
          }
          if (isPureBoolDecisionStmt(callee, callee.body)) return s;
          const nodes = stmtNodeCount(callee.body);
          const totalCalls = globalCounts.get(callee.name) ?? 0;
          if (nodes > 32 || (totalCalls > 1 && nodes > 12)) return s;

          // Inline when at least one call argument enables call-site specialization or pred+1 cancellation!
          const enablesSpecialization = ce.args.some((arg, idx) => {
            const p = callee.params[idx];
            if (p === undefined) return false;
            if (
              arg.k === 'nat' ||
              arg.k === 'u32' ||
              arg.k === 'bool' ||
              arg.k === 'nil' ||
              arg.k === 'ctor' ||
              arg.k === 'cons'
            ) {
              return countTotalVarUsesStmt(callee.body, p.name) > 0;
            }
            if (arg.k === 'var' && succPreds.has(arg.n) && stmtHasPlusOneOnVar(callee.body, p.name)) {
              return true;
            }
            if (arg.k === 'var' && knownVars.has(arg.n) && callee.body.k === 'match' && callee.body.scrut === p.name) {
              return true;
            }
            return false;
          });
          if (!enablesSpecialization) return s;

          for (let i = 0; i < callee.params.length; i++) {
            const p = callee.params[i];
            const arg = ce.args[i];
            if (p === undefined || arg === undefined) return s;
            if (countTotalVarUsesStmt(callee.body, p.name) === 0 && !isTotalPureExpr(arg)) return s;
          }

          const preLets: { readonly n: string; readonly ty: Ty; readonly e: Expr }[] = [];
          const subst = new Map<string, Expr>();
          callee.params.forEach((p, idx) => {
            const arg = ce.args[idx];
            if (arg === undefined) return;
            const pathUses = countVarUsesOnAnyPath(callee.body, p.name);
            const totalUses = countTotalVarUsesStmt(callee.body, p.name);
            if (totalUses === 0) return;
            if (isInlineCheapAtom(arg) || (pathUses <= 1 && totalUses <= 1)) {
              subst.set(p.name, arg);
            } else {
              const tmp = `__it_${uid.n++}`;
              preLets.push({ n: tmp, ty: p.ty, e: arg });
              subst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
            }
          });

          didInline = true;
          let expanded = substAndAlphaStmt(callee.body, subst, uid);
          for (const [pred, orig] of succPreds) {
            expanded = cancelPredPlusOneInStmt(expanded, pred, orig);
          }
          expanded = inlineTail(expanded, depth + 1, succPreds, knownVars);
          return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), expanded);
        }
      }
    };

    const nextBody = inlineTail(origFn.body, 0, new Map(), new Set());
    const nextFn = !didInline ? origFn : simplifyCanonicalFn({ ...origFn, body: nextBody }, resolved);
    resolved.set(nextFn.name, nextFn);
    out.push(nextFn);
  }

  return out;
}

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
  if (!allowBranchingBody && selectedStmt.k !== 'ret') return null;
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
  return { varName: vName, isSmallAccessor: nodes <= 8 && selectedStmt.k === 'ret' };
}

export function hoistSingleCtorRecordMatches(
  fns: ReadonlyMap<string, Fn>,
  recAdts: ReadonlySet<string>,
  origFn: Fn,
): Fn {
  const uid = { n: 0 };
  let didHoist = false;

  const collectExprHits = (
    e: Expr,
    isTopRet: boolean,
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
        isTopRet,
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
        collectExprHits(s.e, false, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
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
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, false, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        const chosen: string[] = [];
        for (const v of ord) {
          let vTot = tot.get(v) ?? 0;
          let vSm = sm.get(v) ?? 0;
          if (vSm < 1 && vTot < 2 && s.n !== v) {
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
        if (origFn.recursive && s.e.k === 'call' && s.e.f === origFn.name) {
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
