// Pre-emission recurrence folding, scalar helper inlining, NoThrow/NonZero fixed-points, and reachability pruning for STS/TS.
import { simplifyLinearNatExpr } from '../../../phases/canonical-superopt.js';
import { adtCtors } from '../../../phases/frontend.js';
import {
  type AdtTagPredRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  type NullaryAdtEqRule,
} from '../../../phases/interproc-superopt.js';
import { children, type Expr, type Fn, type Program, type Stmt, tyName } from '../../../phases/ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../../../phases/loop-superopt.js';
import { structuralNatTailOrPolyMulti, verifyMultiNatExprCandidate } from '../../../phases/recurrence-superopt.js';
import {
  computeConstReplicateRules,
  computeExactListLenFns,
  computeFnNatReturnBounds,
  computeFnNatReturnMinBounds,
  computeNonEmptyListPosFns,
  computeNoThrowFns,
  computeSteadyFns,
  computeStsLoopVarBounds,
  computeStsLoopVarMinBounds,
  expandStsInlineCall,
  hoistStsTernaryOperands,
  inlineStsPureScalarFns,
  type StsCondInlineRule,
  type StsConstReplicateRule,
  type StsNatRepr,
} from '../../../phases/sts-analysis.js';

export interface StsPreparedModule {
  readonly natRepr: StsNatRepr;
  readonly nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly condRules: ReadonlyMap<string, StsCondInlineRule>;
  readonly tagPredRules: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqRules: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly constReplicateRules: ReadonlyMap<string, StsConstReplicateRule>;
  readonly nonEmptyListPosFns: ReadonlySet<string>;
  readonly exactListLenFns: ReadonlySet<string>;
  readonly noThrowFns: ReadonlySet<string>;
  readonly steadyFns: ReadonlySet<string>;
  readonly u32RetFns: ReadonlySet<string>;
  readonly fnReturnMaxBounds: ReadonlyMap<string, number>;
  readonly fnReturnMinBounds: ReadonlyMap<string, number>;
  readonly fnLoopVarBounds: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly fnLoopVarMinBounds: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly emittedFns: readonly Fn[];
}

export function prepareStsModule(
  p: Pick<Program, 'fns' | 'adts'>,
  exportedNames: ReadonlySet<string>,
  natRepr: StsNatRepr,
): StsPreparedModule {
  const nullaryAdts = new Map<string, Map<string, number>>();
  if (natRepr === 'u32') {
    for (const a of p.adts) {
      const ctors = adtCtors(a);
      if (ctors.length > 0 && ctors.every((c) => c.fields.length === 0)) {
        const tagMap = new Map<string, number>();
        ctors.forEach((c, idx) => tagMap.set(c.name, idx));
        nullaryAdts.set(tyName(a), tagMap);
      }
    }
  }

  const preFoldMap = new Map(p.fns.map((fn) => [fn.name, fn]));
  const preFoldedFns = p.fns.map((f) => {
    const tailCand = structuralNatTailOrPolyMulti(f, true);
    if (tailCand !== undefined && verifyMultiNatExprCandidate(preFoldMap, f, tailCand)) {
      const simp = simplifyLinearNatExpr(tailCand);
      return {
        ...f,
        recursive: false,
        tailRecursive: false,
        additiveAcc: undefined,
        body: { k: 'ret' as const, e: simp },
      };
    }
    return f;
  });
  const preparedFns = inlineStsPureScalarFns(preFoldedFns);
  const constReplicateRules = computeConstReplicateRules(preparedFns);
  const nonEmptyListPosFns = computeNonEmptyListPosFns(preparedFns, natRepr);
  const exactListLenFns = computeExactListLenFns(preparedFns);
  const tagPredRules: ReadonlyMap<string, AdtTagPredRule> = collectAdtTagPredRules(preparedFns);
  const nullaryEqRules: ReadonlyMap<string, NullaryAdtEqRule> = collectNullaryAdtEqRules(preparedFns, tagPredRules);
  const inlineBoolCalls = new Set<string>([...tagPredRules.keys(), ...nullaryEqRules.keys()]);

  let condRules: Map<string, StsCondInlineRule> = new Map();
  let fnLoopVarBounds = computeStsLoopVarBounds(preparedFns, exportedNames, condRules, new Map());
  let fnReturnMaxBounds = computeFnNatReturnBounds(preparedFns, condRules, fnLoopVarBounds);
  fnLoopVarBounds = computeStsLoopVarBounds(preparedFns, exportedNames, condRules, fnReturnMaxBounds, fnLoopVarBounds);
  fnReturnMaxBounds = computeFnNatReturnBounds(preparedFns, condRules, fnLoopVarBounds);

  let fnReturnMinBounds = computeFnNatReturnMinBounds(
    preparedFns,
    natRepr,
    condRules,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    undefined,
    nonEmptyListPosFns,
    exactListLenFns,
    constReplicateRules,
  );
  let fnLoopVarMinBounds = computeStsLoopVarMinBounds(
    preparedFns,
    exportedNames,
    natRepr,
    condRules,
    fnReturnMinBounds,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    nonEmptyListPosFns,
    exactListLenFns,
    constReplicateRules,
  );
  fnReturnMinBounds = computeFnNatReturnMinBounds(
    preparedFns,
    natRepr,
    condRules,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    fnLoopVarMinBounds,
    nonEmptyListPosFns,
    exactListLenFns,
    constReplicateRules,
  );

  let noThrowFns = computeNoThrowFns(
    preparedFns,
    natRepr,
    nullaryAdts,
    condRules,
    inlineBoolCalls,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    fnReturnMinBounds,
    fnLoopVarMinBounds,
  );
  condRules = collectCondInlineRules(preparedFns, (fn) => noThrowFns.has(fn.name));
  if (condRules.size > 0) {
    fnLoopVarBounds = computeStsLoopVarBounds(
      preparedFns,
      exportedNames,
      condRules,
      fnReturnMaxBounds,
      fnLoopVarBounds,
    );
    fnReturnMaxBounds = computeFnNatReturnBounds(preparedFns, condRules, fnLoopVarBounds);
    fnLoopVarBounds = computeStsLoopVarBounds(
      preparedFns,
      exportedNames,
      condRules,
      fnReturnMaxBounds,
      fnLoopVarBounds,
    );
    fnReturnMaxBounds = computeFnNatReturnBounds(preparedFns, condRules, fnLoopVarBounds);
    fnReturnMinBounds = computeFnNatReturnMinBounds(
      preparedFns,
      natRepr,
      condRules,
      fnReturnMaxBounds,
      fnLoopVarBounds,
      fnLoopVarMinBounds,
      nonEmptyListPosFns,
      exactListLenFns,
      constReplicateRules,
    );
    fnLoopVarMinBounds = computeStsLoopVarMinBounds(
      preparedFns,
      exportedNames,
      natRepr,
      condRules,
      fnReturnMinBounds,
      fnReturnMaxBounds,
      fnLoopVarBounds,
      nonEmptyListPosFns,
      exactListLenFns,
      constReplicateRules,
    );
    fnReturnMinBounds = computeFnNatReturnMinBounds(
      preparedFns,
      natRepr,
      condRules,
      fnReturnMaxBounds,
      fnLoopVarBounds,
      fnLoopVarMinBounds,
      nonEmptyListPosFns,
      exactListLenFns,
      constReplicateRules,
    );
    noThrowFns = computeNoThrowFns(
      preparedFns,
      natRepr,
      nullaryAdts,
      condRules,
      inlineBoolCalls,
      fnReturnMaxBounds,
      fnLoopVarBounds,
      fnReturnMinBounds,
      fnLoopVarMinBounds,
    );
  }
  const steadyFns = computeSteadyFns(preparedFns, condRules, inlineBoolCalls, constReplicateRules);

  const hoistedFns = preparedFns.map((f) => hoistStsTernaryOperands(f, condRules));
  const fnByName = new Map(hoistedFns.map((f) => [f.name, f]));
  const liveFnNames = new Set<string>();
  const reachQueue: string[] = [];
  for (const expName of exportedNames) {
    if (fnByName.has(expName) && !liveFnNames.has(expName)) {
      liveFnNames.add(expName);
      reachQueue.push(expName);
    }
  }
  const markCallsInExpr = (e: Expr): void => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      markCallsInExpr(exp.cond);
      markCallsInExpr(exp.trueExpr);
      markCallsInExpr(exp.falseExpr);
      return;
    }
    if (e.k === 'call' && inlineBoolCalls.has(e.f)) {
      for (const ch of e.args) markCallsInExpr(ch);
      return;
    }
    if (e.k === 'call' && fnByName.has(e.f) && !liveFnNames.has(e.f)) {
      liveFnNames.add(e.f);
      reachQueue.push(e.f);
    }
    for (const ch of children(e)) markCallsInExpr(ch);
  };
  const markCallsInStmt = (s: Stmt, ownerFn: Fn): void => {
    if (ownerFn.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, ownerFn.name, ownerFn.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') markCallsInExpr(u.elem);
          else if (u.k === 'add') markCallsInExpr(u.delta);
        }
        for (const arg of step.selfArgs) markCallsInExpr(arg);
        return;
      }
    }
    if (s.k === 'ret') {
      if (ownerFn.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, ownerFn.name, ownerFn.optionTrmc);
        if (step !== null) {
          markCallsInExpr(step.elem);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      if (ownerFn.rightFold !== undefined) {
        const step = matchRightFoldStep(s.e, ownerFn.name, ownerFn.rightFold);
        if (step !== null) {
          if (
            ownerFn.rightFold.k === 'call' &&
            fnByName.has(ownerFn.rightFold.stepFn) &&
            !liveFnNames.has(ownerFn.rightFold.stepFn)
          ) {
            liveFnNames.add(ownerFn.rightFold.stepFn);
            reachQueue.push(ownerFn.rightFold.stepFn);
          }
          for (const ce of step.capturedExprs) markCallsInExpr(ce);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      markCallsInExpr(s.e);
    } else if (s.k === 'let') {
      markCallsInExpr(s.e);
      markCallsInStmt(s.body, ownerFn);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCallsInStmt(a.body, ownerFn);
      if (s.dflt !== null) markCallsInStmt(s.dflt, ownerFn);
    }
  };
  while (reachQueue.length > 0) {
    const nextName = reachQueue.pop();
    if (nextName === undefined) continue;
    const fn = fnByName.get(nextName);
    if (fn !== undefined) markCallsInStmt(fn.body, fn);
  }
  const emittedFns = hoistedFns.filter((f) => liveFnNames.has(f.name));
  const u32RetFns = new Set<string>();
  for (const f of hoistedFns) {
    if (f.ret.k === 'u32' || (f.ret.k === 'nat' && natRepr === 'u32')) {
      u32RetFns.add(f.name);
    }
  }
  return {
    natRepr,
    nullaryAdts,
    condRules,
    tagPredRules,
    nullaryEqRules,
    constReplicateRules,
    nonEmptyListPosFns,
    exactListLenFns,
    noThrowFns,
    steadyFns,
    u32RetFns,
    fnReturnMaxBounds,
    fnReturnMinBounds,
    fnLoopVarBounds,
    fnLoopVarMinBounds,
    emittedFns,
  };
}
