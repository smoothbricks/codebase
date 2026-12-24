// Path-sensitive ADT constructor narrowing synchronized with TypeScript control-flow narrowing.
import { adtCtors } from '../frontend.js';
import type { AdtTagPredRule, NullaryAdtEqRule } from '../interproc-superopt.js';
import type { Expr } from './types-state.js';

export type AdtCtorFacts = ReadonlyMap<string, ReadonlySet<string>>;

export function filterPossibleCtors<TCtor extends { readonly name: string }>(
  varName: string,
  allCtors: readonly TCtor[],
  facts?: AdtCtorFacts,
): readonly TCtor[] {
  const allowed = facts?.get(varName);
  if (allowed === undefined) return allCtors;
  return allCtors.filter((c) => allowed.has(c.name));
}

export function killAdtFactVars(facts: AdtCtorFacts | undefined, varNames: Iterable<string>): AdtCtorFacts | undefined {
  if (facts === undefined || facts.size === 0) return undefined;
  let next: Map<string, ReadonlySet<string>> | undefined;
  for (const n of varNames) {
    if (facts.has(n)) {
      next ??= new Map(facts);
      next.delete(n);
    }
  }
  return next ?? facts;
}

export function narrowAdtFactOnly(facts: AdtCtorFacts | undefined, varName: string, ctorName: string): AdtCtorFacts {
  const next = new Map(facts ?? []);
  next.set(varName, new Set([ctorName]));
  return next;
}

export function narrowAdtFactExclude(
  facts: AdtCtorFacts | undefined,
  varName: string,
  activeCtorNames: readonly string[],
  excluded: ReadonlySet<string>,
): AdtCtorFacts {
  const next = new Map(facts ?? []);
  const base = facts?.get(varName);
  const kept = new Set<string>();
  for (const c of activeCtorNames) {
    if ((base === undefined || base.has(c)) && !excluded.has(c)) kept.add(c);
  }
  next.set(varName, kept);
  return next;
}

function singleKnownCtor(arg: Expr, facts: AdtCtorFacts | undefined): string | null {
  if (arg.k === 'ctor') return arg.ctor;
  if (arg.k === 'var') {
    const s = facts?.get(arg.n);
    if (s?.size === 1) return [...s][0] ?? null;
  }
  return null;
}

function applySingleCtorNarrow(
  varArg: Expr & { readonly k: 'var' },
  targetCtor: string,
  isTarget: boolean,
  facts: AdtCtorFacts | undefined,
): AdtCtorFacts | undefined {
  if (varArg.ty.k !== 'adt') return facts;
  if (isTarget) {
    const allowed = facts?.get(varArg.n);
    if (allowed !== undefined && !allowed.has(targetCtor)) {
      const empty = new Map(facts ?? []);
      empty.set(varArg.n, new Set());
      return empty;
    }
    return narrowAdtFactOnly(facts, varArg.n, targetCtor);
  }
  const allNames = adtCtors(varArg.ty).map((c) => c.name);
  return narrowAdtFactExclude(facts, varArg.n, allNames, new Set([targetCtor]));
}

export function narrowAdtFactsForTagCond(
  cond: Expr,
  branchVal: boolean,
  facts: AdtCtorFacts | undefined,
  tagPreds?: ReadonlyMap<string, AdtTagPredRule>,
  nullaryAdts?: ReadonlyMap<string, ReadonlyMap<string, number>>,
  nullaryEqs?: ReadonlyMap<string, NullaryAdtEqRule>,
): AdtCtorFacts | undefined {
  if (cond.k !== 'call') return facts;
  if (cond.args.length === 1 && tagPreds !== undefined) {
    const arg0 = cond.args[0];
    if (arg0?.k !== 'var' || arg0.ty.k !== 'adt') return facts;
    const tp = tagPreds.get(cond.f);
    if (tp === undefined || nullaryAdts?.has(tp.adtName) === true) return facts;
    const isTarget = tp.invert ? !branchVal : branchVal;
    return applySingleCtorNarrow(arg0, tp.targetCtor, isTarget, facts);
  }
  if (cond.args.length === 2 && nullaryEqs !== undefined) {
    const eq = nullaryEqs.get(cond.f);
    if (eq === undefined || nullaryAdts?.has(eq.adtName) === true) return facts;
    const lhs = cond.args[eq.lhsIdx];
    const rhs = cond.args[eq.rhsIdx];
    if (lhs === undefined || rhs === undefined) return facts;
    const isEq = eq.invert ? !branchVal : branchVal;
    const rhsSingle = singleKnownCtor(rhs, facts);
    if (lhs.k === 'var' && rhsSingle !== null) {
      return applySingleCtorNarrow(lhs, rhsSingle, isEq, facts);
    }
    const lhsSingle = singleKnownCtor(lhs, facts);
    if (rhs.k === 'var' && lhsSingle !== null) {
      return applySingleCtorNarrow(rhs, lhsSingle, isEq, facts);
    }
  }
  return facts;
}
