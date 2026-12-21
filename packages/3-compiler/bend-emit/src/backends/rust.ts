// Rust target emitter (with single-use moves, Copy-field derefs, and direct Record-TRMC base construction).
import { adtCtors, baseCtorsOf } from '../phases/frontend.js';
import {
  type AdtTagPredRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../phases/interproc-superopt.js';
import {
  type Arm,
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  exprReadsVar,
  genTys,
  id,
  MIX,
  type NatBinOp,
  type NatUnOp,
  type Program,
  type RecordTrmcSpec,
  refuse,
  rtId,
  seedOf,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  type Ty,
  tyHasRecAdt,
  tyName,
  type U32Op,
  type Val,
  valExpr,
} from '../phases/ir.js';
import {
  collectMutatedLoopParams,
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../phases/loop-superopt.js';

function rsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'u64';
    case 'u32':
      return 'u32';
    case 'bool':
      return 'bool';
    case 'list':
      return `Rc<List<${rsTy(t.el)}>>`;
    case 'adt': {
      const an = tyName(t);
      return compilerState.recursiveAdts.has(an) ? `Rc<${an}>` : an;
    }
  }
}

function rsNatBin(op: NatBinOp, a: string, b: string): string {
  return `${rtId(`nat_${op}`)}(${a}, ${b})`;
}

type RsInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
};

let activeRsRules: RsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

function rsIsBorrowedAppendLhs(e: Expr & { readonly k: 'append' }): boolean {
  return e.a.k === 'var' && !exprReadsVar(e.b, e.a.n);
}

function rsIsBorrowedNullaryEqArgs(
  e: Expr & { readonly k: 'call' },
  rule: NullaryAdtEqRule,
): { readonly borrowLhs: boolean; readonly borrowRhs: boolean } {
  const lhs = e.args[rule.lhsIdx];
  const rhs = e.args[rule.rhsIdx];
  if (lhs === undefined || rhs === undefined) return { borrowLhs: false, borrowRhs: false };
  return {
    borrowLhs: lhs.k === 'var' && !exprReadsVar(rhs, lhs.n),
    borrowRhs: rhs.k === 'var',
  };
}

function rsCountVarUsesExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  if (e.k === 'call') {
    const exp = expandCondInlineCall(e, activeRsRules.conds);
    if (exp !== null) {
      return (
        rsCountVarUsesExpr(exp.cond, target) +
        Math.max(rsCountVarUsesExpr(exp.trueExpr, target), rsCountVarUsesExpr(exp.falseExpr, target))
      );
    }
  }
  let total = 0;
  for (const ch of children(e)) total += rsCountVarUsesExpr(ch, target);
  return total;
}

function rsHasBorrowAfterOwnedUse(exprs: readonly Expr[], target: string): boolean {
  let sawOwned = false;
  const walk = (e: Expr): boolean => {
    if (e.k === 'var') {
      if (e.n === target) sawOwned = true;
      return false;
    }
    if (e.k === 'append' && rsIsBorrowedAppendLhs(e) && e.a.k === 'var') {
      if (e.a.n === target && sawOwned) return true;
      return walk(e.b);
    }
    if (e.k === 'call') {
      const eqRule = activeRsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
          if (b.borrowLhs) {
            if (lhs.k === 'var' && lhs.n === target && sawOwned) return true;
          } else if (walk(lhs)) {
            return true;
          }
          if (b.borrowRhs) {
            if (rhs.k === 'var' && rhs.n === target && sawOwned) return true;
          } else if (walk(rhs)) {
            return true;
          }
          return false;
        }
      }
      const tpRule = activeRsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        if (e.args[0].k === 'var') return e.args[0].n === target && sawOwned;
        return walk(e.args[0]);
      }
      const exp = expandCondInlineCall(e, activeRsRules.conds);
      if (exp !== null) {
        if (walk(exp.cond)) return true;
        const baseOwned = sawOwned;
        if (walk(exp.trueExpr)) return true;
        const trueOwned = sawOwned;
        sawOwned = baseOwned;
        if (walk(exp.falseExpr)) return true;
        sawOwned = sawOwned || trueOwned;
        return false;
      }
    }
    for (const ch of children(e)) {
      if (walk(ch)) return true;
    }
    return false;
  };
  for (const ex of exprs) {
    if (walk(ex)) return true;
  }
  return false;
}

function rsCountRawOwnedExpr(e: Expr, target: string): number {
  if (e.k === 'var') return e.n === target ? 1 : 0;
  if (e.k === 'append' && rsIsBorrowedAppendLhs(e)) {
    return rsCountRawOwnedExpr(e.b, target);
  }
  if (e.k === 'call') {
    const eqRule = activeRsRules.nullaryEqs.get(e.f);
    if (eqRule !== undefined && e.args.length === 2) {
      const lhs = e.args[eqRule.lhsIdx];
      const rhs = e.args[eqRule.rhsIdx];
      if (lhs !== undefined && rhs !== undefined) {
        const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
        return (
          (b.borrowLhs ? 0 : rsCountRawOwnedExpr(lhs, target)) + (b.borrowRhs ? 0 : rsCountRawOwnedExpr(rhs, target))
        );
      }
    }
    const tpRule = activeRsRules.tagPreds.get(e.f);
    if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
      return e.args[0].k === 'var' ? 0 : rsCountRawOwnedExpr(e.args[0], target);
    }
    const exp = expandCondInlineCall(e, activeRsRules.conds);
    if (exp !== null) {
      return (
        rsCountRawOwnedExpr(exp.cond, target) +
        rsCountRawOwnedExpr(exp.trueExpr, target) +
        rsCountRawOwnedExpr(exp.falseExpr, target)
      );
    }
  }
  let total = 0;
  for (const ch of children(e)) total += rsCountRawOwnedExpr(ch, target);
  return total;
}

function rsCountChangedSelfArgs(
  args: readonly Expr[],
  tco: TcoCtx,
  target: string,
  includeUnchangedSelf: boolean,
): number {
  let total = 0;
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (!includeUnchangedSelf && p !== undefined && a.k === 'var' && a.n === p.name) return;
    total += rsCountVarUsesExpr(a, target);
  });
  return total;
}

function rsCountVarUsesStmt(
  s: Stmt | undefined,
  target: string,
  tco: TcoCtx | null,
  includeUnchangedSelf = false,
): number {
  if (s === undefined) return 0;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) {
      let total = rsCountChangedSelfArgs(recStep.selfArgs, tco, target, includeUnchangedSelf);
      for (const u of recStep.updates) {
        if (u.k === 'cons') total += rsCountVarUsesExpr(u.elem, target);
        else if (u.k === 'add') total += rsCountVarUsesExpr(u.delta, target);
      }
      return total;
    }
  }
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'let':
      return (
        rsCountVarUsesExpr(s.e, target) +
        (s.n === target ? 0 : rsCountVarUsesStmt(s.body, target, tco, includeUnchangedSelf))
      );
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? rsCountVarUsesStmt(s.dflt, target, tco, includeUnchangedSelf) : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (bound.has(target)) continue;
        const u = rsCountVarUsesStmt(a.body, target, tco, includeUnchangedSelf);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return rsCountChangedSelfArgs(s.e.args, tco, target, includeUnchangedSelf);
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          return (
            rsCountVarUsesExpr(s.e.h, target) + rsCountChangedSelfArgs(s.e.t.args, tco, target, includeUnchangedSelf)
          );
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          return (
            rsCountVarUsesExpr(s.e.a, target) + rsCountChangedSelfArgs(s.e.b.args, tco, target, includeUnchangedSelf)
          );
        }
      }
      if (tco?.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, tco.name, tco.optionTrmc);
        if (step !== null) {
          return (
            rsCountVarUsesExpr(step.elem, target) +
            rsCountChangedSelfArgs(step.selfArgs, tco, target, includeUnchangedSelf)
          );
        }
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const step = matchRightFoldStep(s.e, tco.name, tco.rightFold);
        if (step !== null) {
          let total = rsCountChangedSelfArgs(step.selfArgs, tco, target, includeUnchangedSelf);
          for (const ce of step.capturedExprs) total += rsCountVarUsesExpr(ce, target);
          return total;
        }
      }
      return rsCountVarUsesExpr(s.e, target);
    }
  }
}

type RsScope = {
  readonly ownedVars: ReadonlySet<string>;
  readonly loopCarryParams: ReadonlySet<string>;
  readonly mutatedParams: ReadonlySet<string>;
  readonly refVars: ReadonlySet<string>;
  readonly refRoots: ReadonlyMap<string, string>;
};

const EMPTY_RS_SCOPE: RsScope = {
  ownedVars: new Set(),
  loopCarryParams: new Set(),
  mutatedParams: new Set(),
  refVars: new Set(),
  refRoots: new Map(),
};

function rsIsScalarTy(t: Ty): boolean {
  return t.k === 'nat' || t.k === 'u32' || t.k === 'bool';
}

function rsCountTotalOwnedStmt(s: Stmt | undefined, target: string, tco: TcoCtx | null): number {
  if (s === undefined) return 0;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) {
      let total = 0;
      recStep.selfArgs.forEach((a, i) => {
        const p = tco.params[i];
        if (p !== undefined && a.k === 'var' && a.n === p.name) return;
        total += rsCountRawOwnedExpr(a, target);
      });
      for (const u of recStep.updates) {
        if (u.k === 'cons') total += rsCountRawOwnedExpr(u.elem, target);
        else if (u.k === 'add') total += rsCountRawOwnedExpr(u.delta, target);
      }
      return total;
    }
  }
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'let':
      return rsCountRawOwnedExpr(s.e, target) + (s.n === target ? 0 : rsCountTotalOwnedStmt(s.body, target, tco));
    case 'match': {
      let total = 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === target)) total += rsCountTotalOwnedStmt(a.body, target, tco);
      }
      if (s.dflt !== null) total += rsCountTotalOwnedStmt(s.dflt, target, tco);
      return total;
    }
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        let total = 0;
        s.e.args.forEach((a, i) => {
          const p = tco.params[i];
          if (p !== undefined && a.k === 'var' && a.n === p.name) return;
          total += rsCountRawOwnedExpr(a, target);
        });
        return total;
      }
      return rsCountRawOwnedExpr(s.e, target);
    }
  }
}

function rsReadsOwnedOnEveryPath(s: Stmt | undefined, target: string, tco: TcoCtx | null): boolean {
  if (s === undefined) return false;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsCountTotalOwnedStmt(s, target, tco) > 0;
  }
  switch (s.k) {
    case 'unreachable':
      return true;
    case 'ret':
      return rsCountTotalOwnedStmt(s, target, tco) > 0;
    case 'let':
      if (rsCountVarUsesExpr(s.e, target) > 0) return true;
      return s.n !== target && rsReadsOwnedOnEveryPath(s.body, target, tco);
    case 'match': {
      let sawBranch = false;
      for (const a of s.arms) {
        sawBranch = true;
        if (a.binds.some((b) => b.n === target)) return false;
        if (!rsReadsOwnedOnEveryPath(a.body, target, tco)) return false;
      }
      if (s.dflt !== null) {
        sawBranch = true;
        if (!rsReadsOwnedOnEveryPath(s.dflt, target, tco)) return false;
      }
      return sawBranch;
    }
  }
}

function rsCanBindAsRef(s: Stmt | undefined, target: string, tco: TcoCtx | null): boolean {
  if (!stmtReadsVar(s, target)) return false;
  const totalOwned = rsCountTotalOwnedStmt(s, target, tco);
  if (totalOwned === 0) return true;
  return totalOwned === 1 && !rsReadsOwnedOnEveryPath(s, target, tco);
}

function rsHasLiveRefBorrow(s: Stmt, rootVar: string, refRoots: ReadonlyMap<string, string>): boolean {
  for (const [rv, root] of refRoots) {
    if (root === rootVar && stmtReadsVar(s, rv)) return true;
  }
  return false;
}

function rsEvaluatedSelfArgs(
  args: readonly Expr[],
  tco: TcoCtx,
): { readonly exprs: Expr[]; readonly reassigned: Set<string> } {
  const exprs: Expr[] = [];
  const reassigned = new Set<string>();
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined || (a.k === 'var' && a.n === p.name)) return;
    exprs.push(a);
    reassigned.add(p.name);
  });
  return { exprs, reassigned };
}

function rsBuildRemMoves(
  exprs: readonly Expr[],
  after: Stmt | 'continue' | 'exit',
  tco: TcoCtx | null,
  scope: RsScope,
  reassignedOnContinue?: ReadonlySet<string>,
  shadowedInAfter?: string,
): Map<string, number> {
  const rem = new Map<string, number>();
  if (scope.ownedVars.size === 0 || exprs.length === 0) return rem;
  const candidateVars = new Set<string>();
  const collectVars = (node: Expr): void => {
    if (node.k === 'var') candidateVars.add(node.n);
    else {
      const exp = expandCondInlineCall(node, activeRsRules.conds);
      if (exp !== null) {
        collectVars(exp.cond);
        collectVars(exp.trueExpr);
        collectVars(exp.falseExpr);
      } else {
        for (const c of children(node)) collectVars(c);
      }
    }
  };
  for (const ex of exprs) collectVars(ex);
  const counts = new Map<string, number>();
  for (const v of candidateVars) {
    let c = 0;
    for (const ex of exprs) c += rsCountRawOwnedExpr(ex, v);
    if (c > 0) counts.set(v, c);
  }
  for (const [v, cnt] of counts) {
    if (cnt < 1 || !scope.ownedVars.has(v) || scope.refVars.has(v) || rsHasBorrowAfterOwnedUse(exprs, v)) continue;
    if (after === 'exit') {
      rem.set(v, cnt);
      continue;
    }
    if (after === 'continue') {
      if (!scope.loopCarryParams.has(v) || reassignedOnContinue?.has(v) === true) {
        rem.set(v, cnt);
      }
      continue;
    }
    if (shadowedInAfter === v && tco !== null && scope.loopCarryParams.has(v)) continue;
    if (rsHasLiveRefBorrow(after, v, scope.refRoots)) continue;
    const includeUnchanged = tco !== null && scope.loopCarryParams.has(v);
    if (rsCountVarUsesStmt(after, v, tco, includeUnchanged) === 0) {
      rem.set(v, cnt);
    }
  }
  return rem;
}

function rsExpr(
  e: Expr,
  moveSet: ReadonlySet<string> = new Set(),
  remMoves?: Map<string, number>,
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  switch (e.k) {
    case 'var': {
      if (rsIsScalarTy(e.ty)) return e.n;
      if (scope.refVars.has(e.n)) return `${e.n}.clone()`;
      if (remMoves !== undefined) {
        const rem = remMoves.get(e.n);
        if (rem !== undefined) {
          if (rem <= 1) {
            remMoves.delete(e.n);
            return e.n;
          }
          remMoves.set(e.n, rem - 1);
          return `${e.n}.clone()`;
        }
      }
      return moveSet.has(e.n) ? e.n : `${e.n}.clone()`;
    }
    case 'nat':
      return `${e.v}u64`;
    case 'u32':
      return `${e.v}u32`;
    case 'bool':
      return String(e.v);
    case 'natbin': {
      const a = rsExpr(e.a, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return rsNatBin(e.op, a, b);
    }
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${rsExpr(e.a, moveSet, remMoves, scope)})`;
    case 'u32bin': {
      const a = rsExpr(e.a, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `${rtId(`u32_${e.op}`)}(${a}, ${b})`;
    }
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet, remMoves, scope)})`;
    case 'u32shift': {
      const a = rsExpr(e.a, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `${rtId(`u32_${e.op}`)}(${a}, ${b})`;
    }
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${rsExpr(e.a, moveSet, remMoves, scope)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${rsExpr(e.a, moveSet, remMoves, scope)})`;
    case 'booltonat':
      return `(if ${rsExpr(e.a, moveSet, remMoves, scope)} { 1u64 } else { 0u64 })`;
    case 'cmp': {
      const a = rsExpr(e.a, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `(${a} ${e.op} ${b})`;
    }
    case 'append': {
      if (rsIsBorrowedAppendLhs(e) && e.a.k === 'var') {
        const aRef = scope.refVars.has(e.a.n) ? e.a.n : `&${e.a.n}`;
        const b = rsExpr(e.b, moveSet, remMoves, scope);
        return `${rtId('list_append')}(${aRef}, ${b})`;
      }
      const a = rsExpr(e.a, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `${rtId('list_append')}(&${a}, ${b})`;
    }
    case 'nil':
      return 'Rc::new(List::Nil)';
    case 'cons': {
      const h = rsExpr(e.h, moveSet, remMoves, scope);
      const t = rsExpr(e.t, moveSet, remMoves, scope);
      return `Rc::new(List::Con(${h}, ${t}))`;
    }
    case 'ctor': {
      const an = tyName(e.ty);
      const cn = id(e.ctor);
      const raw =
        e.args.length === 0
          ? `${an}::${cn}`
          : `${an}::${cn}(${e.args.map((a) => rsExpr(a, moveSet, remMoves, scope)).join(', ')})`;
      return compilerState.recursiveAdts.has(an) ? `Rc::new(${raw})` : raw;
    }
    case 'call': {
      const eqRule = activeRsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const b = rsIsBorrowedNullaryEqArgs(e, eqRule);
          const lhsRef =
            b.borrowLhs && lhs.k === 'var'
              ? scope.refVars.has(lhs.n)
                ? lhs.n
                : `&${lhs.n}`
              : `&(${rsExpr(lhs, moveSet, remMoves, scope)})`;
          const rhsRef =
            b.borrowRhs && rhs.k === 'var'
              ? scope.refVars.has(rhs.n)
                ? rhs.n
                : `&${rhs.n}`
              : `&(${rsExpr(rhs, moveSet, remMoves, scope)})`;
          const op = eqRule.invert ? '!=' : '==';
          return `(${lhsRef} ${op} ${rhsRef})`;
        }
      }
      const tpRule = activeRsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const arg = e.args[0];
        if (tpRule.isNullaryAdt) {
          const aRef =
            arg.k === 'var'
              ? scope.refVars.has(arg.n)
                ? arg.n
                : `&${arg.n}`
              : `&(${rsExpr(arg, moveSet, remMoves, scope)})`;
          const op = tpRule.invert ? '!=' : '==';
          return `(${aRef} ${op} &${tpRule.adtName}::${id(tpRule.targetCtor)})`;
        }
        const isRec = compilerState.recursiveAdts.has(tpRule.adtName);
        const mTarget =
          arg.k === 'var'
            ? isRec
              ? scope.refVars.has(arg.n)
                ? `${arg.n}.as_ref()`
                : `&*${arg.n}`
              : scope.refVars.has(arg.n)
                ? arg.n
                : `&${arg.n}`
            : isRec
              ? `&*(${rsExpr(arg, moveSet, remMoves, scope)})`
              : `&(${rsExpr(arg, moveSet, remMoves, scope)})`;
        return `${tpRule.invert ? '!' : ''}matches!(${mTarget}, ${tpRule.adtName}::${id(tpRule.targetCtor)}${tpRule.targetHasFields ? '(..)' : ''})`;
      }
      const exp = expandCondInlineCall(e, activeRsRules.conds);
      if (exp !== null) {
        const condRem = new Map<string, number>();
        const trueRem = new Map<string, number>();
        const falseRem = new Map<string, number>();
        if (remMoves !== undefined) {
          const remKeys: string[] = [];
          for (const k of remMoves.keys()) remKeys.push(k);
          for (const v of remKeys) {
            const remCnt = remMoves.get(v);
            if (remCnt === undefined) continue;
            const cTot = rsCountRawOwnedExpr(exp.cond, v);
            const tTot = rsCountRawOwnedExpr(exp.trueExpr, v);
            const fTot = rsCountRawOwnedExpr(exp.falseExpr, v);
            const subTot = cTot + tTot + fTot;
            if (subTot === 0) continue;
            const afterCond = remCnt - subTot;
            if (afterCond > 0) {
              remMoves.set(v, afterCond);
            } else {
              remMoves.delete(v);
              if (tTot === 0 && fTot === 0) {
                if (cTot > 0) condRem.set(v, cTot);
              } else {
                if (tTot > 0) trueRem.set(v, tTot);
                if (fTot > 0) falseRem.set(v, fTot);
              }
            }
          }
        }
        const emptyMove = new Set<string>();
        const cCode = rsExpr(
          exp.cond,
          remMoves !== undefined ? emptyMove : moveSet,
          remMoves !== undefined ? condRem : undefined,
          scope,
        );
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          const tCode = rsExpr(
            exp.trueExpr,
            remMoves !== undefined ? emptyMove : moveSet,
            remMoves !== undefined ? trueRem : undefined,
            scope,
          );
          return `(${cCode} && ${tCode})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          const fCode = rsExpr(
            exp.falseExpr,
            remMoves !== undefined ? emptyMove : moveSet,
            remMoves !== undefined ? falseRem : undefined,
            scope,
          );
          return `(${cCode} || ${fCode})`;
        }
        const tCode = rsExpr(
          exp.trueExpr,
          remMoves !== undefined ? emptyMove : moveSet,
          remMoves !== undefined ? trueRem : undefined,
          scope,
        );
        const fCode = rsExpr(
          exp.falseExpr,
          remMoves !== undefined ? emptyMove : moveSet,
          remMoves !== undefined ? falseRem : undefined,
          scope,
        );
        return `(if ${cCode} { ${tCode} } else { ${fCode} })`;
      }
      return `${id(e.f)}(${e.args.map((a) => rsExpr(a, moveSet, remMoves, scope)).join(', ')})`;
    }
  }
}

function rsEmitSelfStepAssigns(
  args: readonly Expr[],
  tco: TcoCtx,
  ind: string,
  moveSet: ReadonlySet<string>,
  remMoves?: Map<string, number>,
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  let temps = '';
  let assigns = '';
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    temps += `${ind}let __t${i} = ${rsExpr(a, moveSet, remMoves, scope)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  });
  return `${temps}${assigns}`;
}

function rsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
  moveSet: ReadonlySet<string>,
  scope: RsScope,
): string {
  const stepExprs: Expr[] = [];
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') stepExprs.push(up.elem);
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') stepExprs.push(up.delta);
  }
  const sa = rsEvaluatedSelfArgs(step.selfArgs, tco);
  stepExprs.push(...sa.exprs);
  const rem = rsBuildRemMoves(stepExprs, 'continue', tco, scope, sa.reassigned);

  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') code += `${ind}__trmc_h_${lf.idx}.push(${rsExpr(up.elem, moveSet, rem, scope)});\n`;
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${rsExpr(up.delta, moveSet, rem, scope)});\n`
          : `${ind}__trmc_a_${af.idx} = __trmc_a_${af.idx}.wrapping_add(${rsExpr(up.delta, moveSet, rem, scope)});\n`;
    }
  }
  code += rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet, rem, scope);
  return `${code}${ind}continue;\n`;
}

function rsStmt(
  s: Stmt,
  ind: string,
  tco: TcoCtx | null,
  moveSet: ReadonlySet<string> = new Set(),
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, moveSet, scope);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        const sa = rsEvaluatedSelfArgs(s.e.args, tco);
        const rem = rsBuildRemMoves(sa.exprs, 'continue', tco, scope, sa.reassigned);
        return `${rsEmitSelfStepAssigns(s.e.args, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.t.args, tco);
          const rem = rsBuildRemMoves([s.e.h, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(s.e.h, moveSet, rem, scope)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.t.args, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.b.args, tco);
          const rem = rsBuildRemMoves([s.e.a, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}{ let mut __c = ${rsExpr(s.e.a, moveSet, rem, scope)}; while let List::Con(__h, __t) = &*__c { __trmc_acc.push(__h.clone()); let __n = __t.clone(); __c = __n; } }\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.b.args, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
        return `${ind}let mut __res: Rc<List<${tco.trmcElTy}>> = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}while let Some(__h) = __trmc_acc.pop() { __res = Rc::new(List::Con(__h, __res)); }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined) {
        const spec = tco.recordTrmc;
        const an = tyName(spec.adt);
        const cn = id(spec.ctor);
        if (
          s.e.k === 'ctor' &&
          s.e.ctor === spec.ctor &&
          s.e.args.length === spec.fields.length &&
          !compilerState.recursiveAdts.has(an)
        ) {
          const listSet = new Set(spec.listFields.map((lf) => lf.idx));
          const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
          const prepOrder: Expr[] = [];
          const inlineOrder: Expr[] = [];
          s.e.args.forEach((arg, idx) => {
            const af = addMap.get(idx);
            if (listSet.has(idx)) {
              prepOrder.push(arg);
            } else if (af !== undefined) {
              const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
              if (!isZeroLit) prepOrder.push(arg);
            } else {
              inlineOrder.push(arg);
            }
          });
          const rem = rsBuildRemMoves([...prepOrder, ...inlineOrder], 'exit', tco, scope);
          let prep = '';
          const fieldEntries: { idx: number; expr: Expr | null; fixed?: string }[] = [];
          s.e.args.forEach((arg, idx) => {
            const af = addMap.get(idx);
            if (listSet.has(idx)) {
              prep += `${ind}let mut __list_${idx} = ${rsExpr(arg, moveSet, rem, scope)};\n${ind}while let Some(__h) = __trmc_h_${idx}.pop() { __list_${idx} = Rc::new(List::Con(__h, __list_${idx})); }\n`;
              fieldEntries.push({ idx, expr: null, fixed: `__list_${idx}` });
            } else if (af !== undefined) {
              const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
              if (isZeroLit) {
                fieldEntries.push({ idx, expr: null, fixed: `__trmc_a_${idx}` });
              } else {
                const fv = `__af_${idx}`;
                prep += `${ind}let ${fv} = ${rsExpr(arg, moveSet, rem, scope)};\n`;
                const sumCode =
                  af.scalarKind === 'nat'
                    ? `${rtId('nat_add')}(__trmc_a_${idx}, ${fv})`
                    : `__trmc_a_${idx}.wrapping_add(${fv})`;
                fieldEntries.push({ idx, expr: null, fixed: `if __trmc_a_${idx} == 0 { ${fv} } else { ${sumCode} }` });
              }
            } else {
              fieldEntries.push({ idx, expr: arg });
            }
          });
          const fieldExprs = fieldEntries.map((fe) =>
            fe.expr !== null ? rsExpr(fe.expr, moveSet, rem, scope) : (fe.fixed ?? ''),
          );
          return `${prep}${ind}return ${an}::${cn}(${fieldExprs.join(', ')});\n`;
        }
        const fVars = spec.fields.map((_, i) => `__rf${i}`);
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_h_${lf.idx}.is_empty()`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} == 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const fv = fVars[lf.idx] ?? '__rf0';
          mergeCode += `let mut __list_${lf.idx} = ${fv}; while let Some(__h) = __trmc_h_${lf.idx}.pop() { __list_${lf.idx} = Rc::new(List::Con(__h, __list_${lf.idx})); } `;
        }
        for (const af of spec.addFields) {
          const fv = fVars[af.idx] ?? '__rf0';
          const sumExpr =
            af.scalarKind === 'nat'
              ? `${rtId('nat_add')}(__trmc_a_${af.idx}, ${fv})`
              : `__trmc_a_${af.idx}.wrapping_add(${fv})`;
          mergeCode += `let __sum_${af.idx} = if __trmc_a_${af.idx} == 0 { ${fv} } else { ${sumExpr} }; `;
        }
        const rebuilt = fVars
          .map((v, i) => (listSet.has(i) ? `__list_${i}` : addMap.has(i) ? `__sum_${i}` : v))
          .join(', ');
        const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
        return `${ind}let __res: ${an} = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}if ${emptyCond} { return __res; }\n${ind}match __res { ${an}::${cn}(${fVars.join(', ')}) => { ${mergeCode}return ${an}::${cn}(${rebuilt}); } }\n`;
      }
      if (tco?.optionTrmc !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        if (step !== null) {
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco);
          const rem = rsBuildRemMoves([step.elem, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(step.elem, moveSet, rem, scope)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        const an = tyName(spec.adt);
        const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
        return `${ind}let __res: ${an} = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}if __trmc_acc.is_empty() { return __res; }\n${ind}match __res { ${an}::${id(spec.noneCtor)} => return ${an}::${id(spec.noneCtor)}, ${an}::${id(spec.someCtor)}(__rf0) => { let mut __list = __rf0; while let Some(__h) = __trmc_acc.pop() { __list = Rc::new(List::Con(__h, __list)); } return ${an}::${id(spec.someCtor)}(__list); } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco);
          const rem = rsBuildRemMoves([...step.capturedExprs, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const frameVal =
            step.capturedExprs.length === 1
              ? rsExpr(step.capturedExprs[0] ?? refuse('missing capturedExpr'), moveSet, rem, scope)
              : `(${step.capturedExprs.map((ce) => rsExpr(ce, moveSet, rem, scope)).join(', ')})`;
          const pushCode = `${ind}__rf_acc.push(${frameVal});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        const pat = spec.captured.length === 1 ? '__rf_0' : `(${spec.captured.map((_, i) => `__rf_${i}`).join(', ')})`;
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_0';
          const rhs = spec.recIdx === 0 ? '__rf_0' : '__res';
          foldExpr =
            spec.binKind === 'natbin' ? rsNatBin(spec.op, lhs, rhs) : `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
        }
        const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
        return `${ind}let mut __res: ${tco.recordRetTy} = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}while let Some(${pat}) = __rf_acc.pop() { __res = ${foldExpr}; }\n${ind}return __res;\n`;
      }
      const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
      return `${ind}return ${rsExpr(s.e, moveSet, rem, scope)};\n`;
    }
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const rem = rsBuildRemMoves([s.e], s.body, tco, scope, undefined, s.n);
          const movedNow = [...rem.keys()];
          const cond = rsExpr(s.e, moveSet, rem, scope);
          const nextMove = new Set(moveSet);
          const nextOwned = new Set(scope.ownedVars);
          for (const mv of movedNow) {
            nextMove.delete(mv);
            nextOwned.delete(mv);
          }
          const nextScope: RsScope = { ...scope, ownedVars: nextOwned };
          return `${ind}if ${cond} {\n${rsStmt(tArm, `${ind}  `, tco, nextMove, nextScope)}${ind}} else {\n${rsStmt(fArm, `${ind}  `, tco, nextMove, nextScope)}${ind}}\n`;
        }
      }
      const rem = rsBuildRemMoves([s.e], s.body, tco, scope, undefined, s.n);
      const movedNow = [...rem.keys()];
      const rhs = rsExpr(s.e, moveSet, rem, scope);
      const nextMove = new Set(moveSet);
      const nextOwned = new Set(scope.ownedVars);
      for (const mv of movedNow) {
        nextMove.delete(mv);
        nextOwned.delete(mv);
      }
      nextMove.delete(s.n);
      if (rsCountVarUsesStmt(s.body, s.n, tco) === 1) nextMove.add(s.n);
      nextOwned.add(s.n);
      const nextRefVars = new Set(scope.refVars);
      nextRefVars.delete(s.n);
      const nextRefRoots = new Map(scope.refRoots);
      nextRefRoots.delete(s.n);
      const nextScope: RsScope = {
        ...scope,
        ownedVars: nextOwned,
        refVars: nextRefVars,
        refRoots: nextRefRoots,
      };
      return `${ind}let ${s.n}: ${rsTy(s.ty)} = ${rhs};\n${rsStmt(s.body, ind, tco, nextMove, nextScope)}`;
    }
    case 'unreachable':
      return `${ind}unreachable!()\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (
        a: Arm | undefined,
        ind2: string,
        armMoves: ReadonlySet<string> = moveSet,
        armScope: RsScope = scope,
      ): string =>
        a !== undefined
          ? rsStmt(a.body, ind2, tco, armMoves, armScope)
          : s.dflt !== null
            ? rsStmt(s.dflt, ind2, tco, armMoves, armScope)
            : `${ind2}unreachable!()\n`;
      if (t.k === 'nat') {
        const z = arm('Zero');
        const p = arm('Succ');
        const pb = p?.binds[0];
        const usePred = pb !== undefined && stmtReadsVar(p?.body ?? s.dflt ?? undefined, pb.n);
        return `${ind}if ${s.scrut} == 0 {\n${body(z, `${ind}  `)}${ind}} else {\n${usePred && pb !== undefined ? `${ind}  let ${pb.n}: u64 = ${s.scrut} - 1;\n` : ''}${body(p, `${ind}  `)}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('Rust target does not support pattern matching directly on U32');
      const scrutRoot = scope.refRoots.get(s.scrut) ?? s.scrut;
      if (t.k === 'list') {
        const c = arm('Con');
        const [hb, tb] = c?.binds ?? [];
        const cBody = c?.body ?? s.dflt ?? undefined;
        const useH = hb !== undefined && stmtReadsVar(cBody, hb.n);
        const useT = tb !== undefined && stmtReadsVar(cBody, tb.n);
        const conMoves = new Set(moveSet);
        const conOwned = new Set(scope.ownedVars);
        const conRefVars = new Set(scope.refVars);
        const conRefRoots = new Map(scope.refRoots);
        let hDecl = '';
        let tDecl = '';
        if (hb !== undefined) {
          conMoves.delete(hb.n);
          conOwned.delete(hb.n);
          conRefVars.delete(hb.n);
          conRefRoots.delete(hb.n);
          if (useH) {
            if (rsIsScalarTy(hb.ty)) {
              conOwned.add(hb.n);
              hDecl = `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = *h__;\n`;
            } else if (!scope.mutatedParams.has(hb.n) && rsCanBindAsRef(cBody, hb.n, tco)) {
              conRefVars.add(hb.n);
              conRefRoots.set(hb.n, scrutRoot);
              hDecl = `${ind}    let ${hb.n}: &${rsTy(hb.ty)} = h__;\n`;
            } else {
              conOwned.add(hb.n);
              if (rsCountVarUsesStmt(cBody, hb.n, tco) === 1) conMoves.add(hb.n);
              hDecl = `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = h__.clone();\n`;
            }
          }
        }
        if (tb !== undefined) {
          conMoves.delete(tb.n);
          conOwned.delete(tb.n);
          conRefVars.delete(tb.n);
          conRefRoots.delete(tb.n);
          if (useT) {
            if (!scope.mutatedParams.has(tb.n) && rsCanBindAsRef(cBody, tb.n, tco)) {
              conRefVars.add(tb.n);
              conRefRoots.set(tb.n, scrutRoot);
              tDecl = `${ind}    let ${tb.n}: &${rsTy(tb.ty)} = t__;\n`;
            } else {
              conOwned.add(tb.n);
              if (rsCountVarUsesStmt(cBody, tb.n, tco) === 1) conMoves.add(tb.n);
              tDecl = `${ind}    let ${tb.n}: ${rsTy(tb.ty)} = t__.clone();\n`;
            }
          }
        }
        const conScope: RsScope = {
          ...scope,
          ownedVars: conOwned,
          refVars: conRefVars,
          refRoots: conRefRoots,
        };
        const listTarget = scope.refVars.has(s.scrut) ? `${s.scrut}.as_ref()` : `&*${s.scrut}`;
        return `${ind}match ${listTarget} {\n${ind}  List::Nil => {\n${body(arm('Nil'), `${ind}    `, moveSet, scope)}${ind}  }\n${ind}  List::Con(${useH ? 'h__' : '_h__'}, ${useT ? 't__' : '_t__'}) => {\n${hDecl}${tDecl}${body(c, `${ind}    `, conMoves, conScope)}${ind}  }\n${ind}}\n`;
      }
      const an = tyName(t);
      const ctors = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(an);
      const isRefScrut = scope.refVars.has(s.scrut);
      const includeUnchanged = tco !== null && scope.loopCarryParams.has(s.scrut);
      const moveMatch =
        !isRec &&
        !isRefScrut &&
        scope.ownedVars.has(s.scrut) &&
        !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
        rsCountVarUsesStmt(s, s.scrut, tco, includeUnchanged) === 1;
      const target = isRec
        ? isRefScrut
          ? `${s.scrut}.as_ref()`
          : `&*${s.scrut}`
        : isRefScrut || moveMatch
          ? s.scrut
          : `&${s.scrut}`;
      let out = `${ind}match ${target} {\n`;
      for (const c of ctors) {
        const a = arm(c.name);
        const aBody = a?.body ?? s.dflt ?? undefined;
        const usedIdx = new Set<number>();
        const armMoves = new Set(moveSet);
        const armOwned = new Set(scope.ownedVars);
        const armRefVars = new Set(scope.refVars);
        const armRefRoots = new Map(scope.refRoots);
        if (moveMatch) {
          armMoves.delete(s.scrut);
          armOwned.delete(s.scrut);
        }
        let bindDecls = '';
        a?.binds.forEach((b, i) => {
          armMoves.delete(b.n);
          armOwned.delete(b.n);
          armRefVars.delete(b.n);
          armRefRoots.delete(b.n);
          if (stmtReadsVar(aBody, b.n)) {
            usedIdx.add(i);
            if (moveMatch) {
              armOwned.add(b.n);
              if (rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
              bindDecls += `${ind}    let ${b.n}: ${rsTy(b.ty)} = f${i}__;\n`;
            } else if (rsIsScalarTy(b.ty)) {
              armOwned.add(b.n);
              bindDecls += `${ind}    let ${b.n}: ${rsTy(b.ty)} = *f${i}__;\n`;
            } else if (!scope.mutatedParams.has(b.n) && rsCanBindAsRef(aBody, b.n, tco)) {
              armRefVars.add(b.n);
              armRefRoots.set(b.n, scrutRoot);
              bindDecls += `${ind}    let ${b.n}: &${rsTy(b.ty)} = f${i}__;\n`;
            } else {
              armOwned.add(b.n);
              if (rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
              bindDecls += `${ind}    let ${b.n}: ${rsTy(b.ty)} = f${i}__.clone();\n`;
            }
          }
        });
        const fs = c.fields.map((_, i) => (usedIdx.has(i) ? `f${i}__` : `_f${i}__`));
        const armScope: RsScope = {
          ...scope,
          ownedVars: armOwned,
          refVars: armRefVars,
          refRoots: armRefRoots,
        };
        out += `${ind}  ${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => {\n${bindDecls}${body(a, `${ind}    `, armMoves, armScope)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function rsShow(t: Ty, x: string): string {
  return `show_${tyName(t)}(&${x})`;
}

function rsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let o = `fn ${rtId('nat_add')}(a: u64, b: u64) -> u64 { let s = a + b; assert!(s < (1u64 << 48), "Nat past 2^48"); s }\n`;
  if (ops.has('double')) o += `fn ${rtId('nat_double')}(a: u64) -> u64 { ${rtId('nat_add')}(a, a) }\n`;
  if (ops.has('tri'))
    o += `fn ${rtId('nat_tri')}(a: u64) -> u64 { if a <= 1 { 0 } else if (a & 1) == 0 { (a >> 1).checked_mul(a - 1).expect("Nat overflow") } else { a.checked_mul((a - 1) >> 1).expect("Nat overflow") } }\n`;
  if (ops.has('sum_sq'))
    o += `fn ${rtId('nat_sum_sq')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 94519, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = (a << 1) - 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('tetra'))
    o += `fn ${rtId('nat_tetra')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 119086, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = a + 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('prefix_xor'))
    o += `fn ${rtId('nat_prefix_xor')}(a: u64) -> u64 { match a & 3 { 0 => 0, 1 => a - 1, 2 => 1, _ => a } }\n`;
  if (ops.has('sub')) o += `fn ${rtId('nat_sub')}(a: u64, b: u64) -> u64 { a.saturating_sub(b) }\n`;
  if (ops.has('mul'))
    o += `fn ${rtId('nat_mul')}(a: u64, b: u64) -> u64 { let p = a.checked_mul(b).expect("Nat past 2^48"); assert!(p < (1u64 << 48), "Nat past 2^48"); p }\n`;
  if (ops.has('div')) o += `fn ${rtId('nat_div')}(a: u64, b: u64) -> u64 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('nat_mod')}(a: u64, b: u64) -> u64 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('min')) o += `fn ${rtId('nat_min')}(a: u64, b: u64) -> u64 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('nat_max')}(a: u64, b: u64) -> u64 { if a < b { b } else { a } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('nat_bit_and')}(a: u64, b: u64) -> u64 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('nat_bit_or')}(a: u64, b: u64) -> u64 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('nat_bit_xor')}(a: u64, b: u64) -> u64 { a ^ b }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('nat_shl')}(a: u64, b: u64) -> u64 { if a == 0 { return 0; } assert!(b < 48, "Nat past 2^48"); let r = a << b; assert!(r < (1u64 << 48) && (r >> b) == a, "Nat past 2^48"); r }\n`;
  if (ops.has('shr')) o += `fn ${rtId('nat_shr')}(a: u64, b: u64) -> u64 { if b >= 48 { 0 } else { a >> b } }\n`;
  if (ops.has('pow'))
    o += `fn ${rtId('nat_pow')}(a: u64, b: u64) -> u64 { if b == 0 || a == 1 { return 1; } if a == 0 { return 0; } assert!(b <= 47, "Nat past 2^48"); let mut res = 1u64; let mut base = a; let mut exp = b; loop { if (exp & 1) != 0 { res = res.checked_mul(base).expect("Nat past 2^48"); assert!(res < (1u64 << 48), "Nat past 2^48"); } exp >>= 1; if exp == 0 { break; } base = base.checked_mul(base).expect("Nat past 2^48"); assert!(base < (1u64 << 48), "Nat past 2^48"); } res }\n`;
  if (ops.has('geom'))
    o += `fn ${rtId('nat_geom')}(a: u64, b: u64) -> u64 { if b == 0 { return 0; } if a == 0 { return 1; } if a == 1 { assert!(b < (1u64 << 48), "Nat past 2^48"); return b; } assert!(b <= 48, "Nat past 2^48"); if a == 2 { return (1u64 << b) - 1; } let mut s = 1u64; for _ in 1..b { s = s.checked_mul(a).and_then(|x| x.checked_add(1)).expect("Nat past 2^48"); assert!(s < (1u64 << 48), "Nat past 2^48"); } s }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('nat_popcount')}(a: u64) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz_z0'))
    o += `fn ${rtId('nat_ctz_z0')}(a: u64) -> u64 { if a == 0 { 0 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('ctz_z64'))
    o += `fn ${rtId('nat_ctz_z64')}(a: u64) -> u64 { if a == 0 { 64 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('bit_len')) o += `fn ${rtId('nat_bit_len')}(a: u64) -> u64 { (64 - a.leading_zeros()) as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('nat_log2')}(a: u64) -> u64 { if a == 0 { 0 } else { (63 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

function rsU32Helpers(ops: ReadonlySet<U32Op>): string {
  let o = '';
  if (ops.has('add')) o += `fn ${rtId('u32_add')}(a: u32, b: u32) -> u32 { a.wrapping_add(b) }\n`;
  if (ops.has('sub')) o += `fn ${rtId('u32_sub')}(a: u32, b: u32) -> u32 { a.wrapping_sub(b) }\n`;
  if (ops.has('mul')) o += `fn ${rtId('u32_mul')}(a: u32, b: u32) -> u32 { a.wrapping_mul(b) }\n`;
  if (ops.has('div')) o += `fn ${rtId('u32_div')}(a: u32, b: u32) -> u32 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('u32_mod')}(a: u32, b: u32) -> u32 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('u32_bit_and')}(a: u32, b: u32) -> u32 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('u32_bit_or')}(a: u32, b: u32) -> u32 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('u32_bit_xor')}(a: u32, b: u32) -> u32 { a ^ b }\n`;
  if (ops.has('min')) o += `fn ${rtId('u32_min')}(a: u32, b: u32) -> u32 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('u32_max')}(a: u32, b: u32) -> u32 { if a < b { b } else { a } }\n`;
  if (ops.has('inc')) o += `fn ${rtId('u32_inc')}(a: u32) -> u32 { a.wrapping_add(1) }\n`;
  if (ops.has('not')) o += `fn ${rtId('u32_not')}(a: u32) -> u32 { !a }\n`;
  if (ops.has('shl1')) o += `fn ${rtId('u32_shl1')}(a: u32) -> u32 { a << 1 }\n`;
  if (ops.has('shr1')) o += `fn ${rtId('u32_shr1')}(a: u32) -> u32 { a >> 1 }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('u32_shl')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a << (n as u32) } }\n`;
  if (ops.has('shr'))
    o += `fn ${rtId('u32_shr')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a >> (n as u32) } }\n`;
  if (ops.has('to_nat')) o += `fn ${rtId('u32_to_nat')}(a: u32) -> u64 { a as u64 }\n`;
  if (ops.has('from_nat')) o += `fn ${rtId('u32_from_nat')}(n: u64) -> u32 { n as u32 }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('u32_popcount')}(a: u32) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz')) o += `fn ${rtId('u32_ctz')}(a: u32) -> u64 { a.trailing_zeros() as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('u32_log2')}(a: u32) -> u64 { if a == 0 { 0 } else { (31 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

export function emitRust(p: Program, module: string | null = null): string {
  const tagPreds = collectAdtTagPredRules(p.fns);
  const nullaryEqs = collectNullaryAdtEqRules(p.fns, tagPreds);
  const conds = collectCondInlineRules(p.fns);
  activeRsRules = { conds, tagPreds, nullaryEqs };
  let o =
    module !== null
      ? `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module}#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code, clippy::all, clippy::pedantic, clippy::nursery)]\nuse std::rc::Rc;\n\n`
      : '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code)]\nuse std::rc::Rc;\n\n';
  o += '#[derive(Clone, PartialEq)]\npub enum List<T> { Nil, Con(T, Rc<List<T>>) }\n\n';
  o += rsNatHelpers(p.natOps);
  o += rsU32Helpers(p.u32Ops);
  o += `fn ${rtId('list_append')}<T: Clone>(a: &Rc<List<T>>, b: Rc<List<T>>) -> Rc<List<T>> {\n  if matches!(&**a, List::Nil) { return b; }\n  let mut xs = Vec::new(); let mut c: &List<T> = &**a;\n  while let List::Con(h, t) = c { xs.push(h.clone()); c = &**t; }\n  let mut r = b; for h in xs.into_iter().rev() { r = Rc::new(List::Con(h, r)); } r\n}\n\n`;
  for (const a of p.adts) {
    const an = tyName(a);
    const rty = rsTy(a);
    const isRec = compilerState.recursiveAdts.has(an);
    const ctors = adtCtors(a);
    o += `#[derive(Clone, PartialEq)]\npub enum ${an} { ${ctors
      .map((c) => (c.fields.length ? `${id(c.name)}(${c.fields.map((f) => rsTy(f.ty)).join(', ')})` : id(c.name)))
      .join(', ')} }\n`;
    // Each ADT's text is written into one caller buffer (`write_*`), so a show allocates once, never a String per field.
    o += `pub fn write_${an}(x: &${rty}, out: &mut String) {\n  match ${isRec ? '&**x' : 'x'} {\n${ctors
      .map((c) => {
        const fs = c.fields.map((_, i) => `f${i}`);
        const body = fs.length
          ? `{ out.push_str("${c.name}("); ${c.fields.map((f, i) => `${i ? `out.push(','); ` : ''}write_${tyName(f.ty)}(f${i}, out);`).join(' ')} out.push(')'); }`
          : `out.push_str("${c.name}"),`;
        return `    ${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => ${body}\n`;
      })
      .join('')}  }\n}\n`;
    o += `pub fn show_${an}(x: &${rty}) -> String { let mut s = String::new(); write_${an}(x, &mut s); s }\n\n`;
  }
  o +=
    'pub fn write_Nat(x: &u64, out: &mut String) { out.push_str(&x.to_string()); }\npub fn write_Bool(x: &bool, out: &mut String) { out.push_str(if *x { "true" } else { "false" }); }\n';
  o += 'pub fn show_Nat(x: &u64) -> String { x.to_string() }\npub fn show_Bool(x: &bool) -> String { x.to_string() }\n';
  if (p.hasU32) {
    o +=
      'pub fn write_U32(x: &u32, out: &mut String) { out.push_str(&x.to_string()); }\npub fn show_U32(x: &u32) -> String { x.to_string() }\n';
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    o += `pub fn write_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>, out: &mut String) {\n  out.push('['); let mut c: &List<${rsTy(l.el)}> = &**x; let mut first = true;\n  while let List::Con(h, t) = c { if !first { out.push(','); } first = false; write_${tyName(l.el)}(h, out); c = &**t; }\n  out.push(']');\n}\n`;
    o += `pub fn show_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>) -> String { let mut s = String::new(); write_${tyName(l)}(x, &mut s); s }\n`;
  }
  for (const f of p.fns) {
    const mutatedParams = collectMutatedLoopParams(f);
    const paramOwned = new Set(f.params.map((x) => x.name));
    const loopScope: RsScope = {
      ownedVars: paramOwned,
      loopCarryParams: paramOwned,
      mutatedParams,
      refVars: new Set(),
      refRoots: new Map(),
    };
    const nonLoopScope: RsScope = {
      ownedVars: paramOwned,
      loopCarryParams: new Set(),
      mutatedParams: new Set(),
      refVars: new Set(),
      refRoots: new Map(),
    };
    const calcLoopMoves = (tco: TcoCtx): Set<string> => {
      const m = new Set<string>();
      for (const x of f.params) {
        if (rsCountVarUsesStmt(f.body, x.name, tco, true) === 1) m.add(x.name);
      }
      return m;
    };
    const fmtLoopParams = (): string =>
      f.params.map((x) => `${mutatedParams.has(x.name) ? 'mut ' : ''}${x.name}: ${rsTy(x.ty)}`).join(', ');
    if (f.tailRecursive) {
      const params = fmtLoopParams();
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let mut ${f.additiveAcc.name}: ${rsTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? `${(f.additiveAcc.init ?? 0) >>> 0}u32` : `${f.additiveAcc.init ?? 0}u64`};\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n${accDecl}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const params = fmtLoopParams();
      const elTy = rsTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const params = fmtLoopParams();
      const decls = [
        ...f.recordTrmc.listFields.map((lf) => `  let mut __trmc_h_${lf.idx}: Vec<${rsTy(lf.elTy)}> = Vec::new();\n`),
        ...f.recordTrmc.addFields.map((af) => `  let mut __trmc_a_${af.idx}: ${rsTy(af.ty)} = 0;\n`),
      ].join('');
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n${decls}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const params = fmtLoopParams();
      const elTy = rsTy(f.optionTrmc.elTy);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
      o += `\npub fn ${id(f.name)}(${params}) -> ${rsTy(f.ret)} {\n  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
    } else if (f.rightFold !== undefined) {
      const params = fmtLoopParams();
      const frameTy =
        f.rightFold.captured.length === 1
          ? rsTy((f.rightFold.captured[0] ?? refuse('missing captured')).ty)
          : `(${f.rightFold.captured.map((c) => rsTy(c.ty)).join(', ')})`;
      const retRs = rsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retRs };
      o += `\npub fn ${id(f.name)}(${params}) -> ${retRs} {\n  let mut __rf_acc: Vec<${frameTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
    } else {
      const initMoves = new Set<string>();
      for (const x of f.params) {
        if (rsCountVarUsesStmt(f.body, x.name, null) === 1) initMoves.add(x.name);
      }
      o += `\npub fn ${id(f.name)}(${f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ')}) -> ${rsTy(f.ret)} {\n${rsStmt(f.body, '  ', null, initMoves, nonLoopScope)}}\n`;
    }
  }
  for (const l of p.laws) {
    o += `\npub fn law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ')}) -> (bool, String) {\n`;
    for (const h of l.hyps)
      o += `  if ${rsShow(h.ty, `(${rsExpr(h.a)})`)} != ${rsShow(h.ty, `(${rsExpr(h.b)})`)} { return (true, "vacuous".to_string()); }\n`;
    o += `  let a = ${rsExpr(l.a)};\n  let b = ${rsExpr(l.b)};\n  let sa = ${rsShow(l.ty, 'a')};\n  (sa == ${rsShow(l.ty, 'b')}, sa)\n}\n`;
  }
  if (module !== null) return o + emitRustCorpus(p);
  o +=
    '\nfn main() {\n  let allow_vacuous = std::env::args().any(|a| a == "--allow-vacuous");\n  let mut failed = 0u64;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    o += `  {\n    let mut pass = 0u64; let mut tested = 0u64; let mut vacuous = 0u64; let n = ${cs.length}u64;\n`;
    cs.forEach((row, i) => {
      o += `    { let (ok, v) = law_${id(l.name)}(${row.map((v) => rsExpr(valExpr(v))).join(', ')}); println!("law ${l.name} ${i} {} {}", ok, v); if !ok { tested += 1; } else if v == "vacuous" { pass += 1; vacuous += 1; } else { pass += 1; tested += 1; } }\n`;
    });
    o += `    println!("summary ${l.name} {}/{} ${l.proven ? 'proven' : 'open'} tested={} vacuous={}", pass, n, tested, vacuous);\n`;
    o += `    ${l.params.length > 0 ? `let mut r = Rng(${seedOf(li)}); ` : ''}let mut ppass = 0u64; let mut ptested = 0u64; let mut pvacuous = 0u64;\n`;
    o += `    for i in 0..${p.props} { ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, ${p.propLen}); `).join('')}let (ok, v) = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')}); println!("prop ${l.name} {} {} {}", i, ok, v); if !ok { ptested += 1; } else if v == "vacuous" { ppass += 1; pvacuous += 1; } else { ppass += 1; ptested += 1; } }\n`;
    o += `    println!("propsummary ${l.name} {}/${p.props} tested={} vacuous={}", ppass, ptested, pvacuous);\n`;
    o += `    let tot = n + ${p.props}u64; let tot_tested = tested + ptested; let tot_vacuous = vacuous + pvacuous; let law_failed = (n - pass) + (${p.props}u64 - ppass);\n`;
    o += `    println!("definedness ${l.name} total={} tested={} vacuous={} failed={}", tot, tot_tested, tot_vacuous, law_failed);\n`;
    o += '    failed += law_failed; if !allow_vacuous && tot > 0 && tot_tested == 0 { failed += 1; }\n  }\n';
  });
  o += '  std::process::exit(if failed == 0 { 0 } else { 1 });\n}\n';
  o += `\nstruct Rng(u64);\nimpl Rng { fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  return o;
}

// Module mode: the model, its laws, the seeded generators and each law's
// enumerated corpus, as a Rust module a binding driver in the code's own crate
// includes. The driver runs the model and the code on the same inputs.
export function emitRustCorpus(p: Program): string {
  let o = `\npub struct Rng(pub u64);\nimpl Rng { pub fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'pub fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'pub fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'pub fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `pub fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  if (p.laws.length > 0) {
    o +=
      '\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct LawStats { pub total: u64, pub tested: u64, pub vacuous: u64, pub failed: u64 }\nimpl LawStats {\n  pub fn is_vacuous(&self) -> bool { self.total > 0 && self.tested == 0 }\n  pub fn passed(&self) -> bool { self.failed == 0 && !self.is_vacuous() }\n}\n';
  }
  p.laws.forEach((l, li) => {
    const tys = l.params.map((x) => rsTy(x.ty));
    const tuple = tys.length === 1 ? `(${tys[0]},)` : `(${tys.join(', ')})`;
    const rows = p.cases.get(l.name) ?? [];
    const formatRow = (row: Val[]): string =>
      row.length === 0
        ? '()'
        : row.length === 1
          ? `(${row[0] !== undefined ? rsExpr(valExpr(row[0])) : ''},)`
          : `(${row.map((v) => rsExpr(valExpr(v))).join(', ')})`;
    const corpusBlock =
      rows.length === 0 ? '{ vec![] }' : `{\n  vec![\n${rows.map((row) => `    ${formatRow(row)},\n`).join('')}  ]\n}`;
    o += `\n/// ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases.\npub fn corpus_${id(l.name)}() -> Vec<${tuple}> ${corpusBlock}\n`;
    o += `/// ${l.name}'s seed and draw size: the same stream every target draws.\npub const SEED_${id(l.name).toUpperCase()}: u64 = ${seedOf(li)};\npub const PROPS_${id(l.name).toUpperCase()}: u64 = ${p.props};\npub const PROP_LEN_${id(l.name).toUpperCase()}: u64 = ${p.propLen};\n`;
    const pat =
      l.params.length === 0
        ? '()'
        : l.params.length === 1
          ? `(${l.params[0]?.name},)`
          : `(${l.params.map((x) => x.name).join(', ')})`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let runs = (corpus_${id(l.name)}().len() as u64) + PROPS_${id(l.name).toUpperCase()};\n  if runs == 0 { return LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; }\n  let (ok, v) = law_${id(l.name)}();\n  if !ok { LawStats { total: runs, tested: runs, vacuous: 0, failed: runs } } else if v == "vacuous" { LawStats { total: runs, tested: 0, vacuous: runs, failed: 0 } } else { LawStats { total: runs, tested: runs, vacuous: 0, failed: 0 } }\n}\n`;
    } else {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let mut s = LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 };\n  for ${pat} in corpus_${id(l.name)}() {\n    let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  let mut r = Rng(SEED_${id(l.name).toUpperCase()});\n  for _ in 0..PROPS_${id(l.name).toUpperCase()} {\n    ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  s\n}\n`;
    }
  });
  return o;
}

// ---------- Goose
