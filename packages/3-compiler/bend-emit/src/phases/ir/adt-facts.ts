// Path-sensitive ADT constructor narrowing synchronized with TypeScript control-flow narrowing.
import { adtCtors } from '../frontend.js';
import type { AdtTagPredRule } from '../interproc-superopt.js';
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

export function narrowAdtFactsForTagCond(
  cond: Expr,
  branchVal: boolean,
  facts: AdtCtorFacts | undefined,
  tagPreds?: ReadonlyMap<string, AdtTagPredRule>,
  nullaryAdts?: ReadonlyMap<string, ReadonlyMap<string, number>>,
): AdtCtorFacts | undefined {
  if (cond.k !== 'call' || cond.args.length !== 1 || tagPreds === undefined) return facts;
  const arg0 = cond.args[0];
  if (arg0?.k !== 'var' || arg0.ty.k !== 'adt') return facts;
  const tp = tagPreds.get(cond.f);
  if (tp === undefined || nullaryAdts?.has(tp.adtName) === true) return facts;
  const isTarget = tp.invert ? !branchVal : branchVal;
  if (isTarget) {
    const allowed = facts?.get(arg0.n);
    if (allowed !== undefined && !allowed.has(tp.targetCtor)) {
      const empty = new Map(facts ?? []);
      empty.set(arg0.n, new Set());
      return empty;
    }
    return narrowAdtFactOnly(facts, arg0.n, tp.targetCtor);
  }
  const allNames = adtCtors(arg0.ty).map((c) => c.name);
  return narrowAdtFactExclude(facts, arg0.n, allNames, new Set([tp.targetCtor]));
}
