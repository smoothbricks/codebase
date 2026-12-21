// Rust expression, statement, and zero-clone &'a List<T> worker function emission.
import { adtCtors } from '../../phases/frontend.js';
import { expandCondInlineCall } from '../../phases/interproc-superopt.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  compilerState,
  type Expr,
  type Fn,
  id,
  type RecordTrmcSpec,
  refuse,
  rtId,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tyName,
} from '../../phases/ir.js';
import {
  collectMutatedLoopParams,
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';
import {
  activeRsRules,
  EMPTY_RS_SCOPE,
  rsBuildRemMoves,
  rsCanBindAsRef,
  rsCountRawOwnedExpr,
  rsCountVarUsesStmt,
  rsEvaluatedSelfArgs,
  rsHasLiveRefBorrow,
  rsIsBorrowedAppendLhs,
  rsIsBorrowedCallArgWith,
  rsIsBorrowedNullaryEqArgs,
  rsIsCopyTy,
  rsNatBin,
  type RsScope,
  rsTy,
  rsVarValidAsSliceInStmt,
} from './analysis.js';

function rsFormatBorrowedListArg(
  arg: Expr,
  borrowedVarOk: boolean,
  moveSet: ReadonlySet<string>,
  remMoves: Map<string, number> | undefined,
  scope: RsScope,
): string {
  if (arg.k === 'nil') return '&List::Nil';
  if (arg.k === 'var') {
    if (scope.sliceVars.has(arg.n)) return arg.n;
    if (scope.refVars.has(arg.n)) return `&**${arg.n}`;
    if (borrowedVarOk) return `&*${arg.n}`;
  }
  return `&*(${rsExpr(arg, moveSet, remMoves, scope)})`;
}

export function rsExpr(
  e: Expr,
  moveSet: ReadonlySet<string> = new Set(),
  remMoves?: Map<string, number>,
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  switch (e.k) {
    case 'var': {
      if (rsIsCopyTy(e.ty)) return e.n;
      if (scope.sliceVars.has(e.n)) return refuse(`internal: sliceVar ${e.n} reached owned rsExpr`);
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
        const aRef = scope.sliceVars.has(e.a.n) ? e.a.n : scope.refVars.has(e.a.n) ? `&**${e.a.n}` : `&*${e.a.n}`;
        const b = rsExpr(e.b, moveSet, remMoves, scope);
        return `${rtId('list_append')}(${aRef}, ${b})`;
      }
      const a = e.a.k === 'nil' ? '&List::Nil' : `&*(${rsExpr(e.a, moveSet, remMoves, scope)})`;
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `${rtId('list_append')}(${a}, ${b})`;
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
          const op = eqRule.invert ? '!=' : '==';
          if (activeRsRules.copyAdts.has(eqRule.adtName)) {
            return `(${rsExpr(lhs, moveSet, remMoves, scope)} ${op} ${rsExpr(rhs, moveSet, remMoves, scope)})`;
          }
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
          return `(${lhsRef} ${op} ${rhsRef})`;
        }
      }
      const tpRule = activeRsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const arg = e.args[0];
        if (tpRule.isNullaryAdt) {
          const op = tpRule.invert ? '!=' : '==';
          if (activeRsRules.copyAdts.has(tpRule.adtName)) {
            return `(${rsExpr(arg, moveSet, remMoves, scope)} ${op} ${tpRule.adtName}::${id(tpRule.targetCtor)})`;
          }
          const aRef =
            arg.k === 'var'
              ? scope.refVars.has(arg.n)
                ? arg.n
                : `&${arg.n}`
              : `&(${rsExpr(arg, moveSet, remMoves, scope)})`;
          return `(${aRef} ${op} &${tpRule.adtName}::${id(tpRule.targetCtor)})`;
        }
        if (activeRsRules.copyAdts.has(tpRule.adtName)) {
          return `${tpRule.invert ? '!' : ''}matches!(${rsExpr(arg, moveSet, remMoves, scope)}, ${tpRule.adtName}::${id(tpRule.targetCtor)}${tpRule.targetHasFields ? '(..)' : ''})`;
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
      const calleeRo = activeRsRules.roWorkerFns.has(e.f) ? activeRsRules.roParams.get(e.f) : undefined;
      if (calleeRo !== undefined && calleeRo.size > 0) {
        const renderedArgs = e.args.map((a, idx) =>
          calleeRo.has(idx)
            ? rsFormatBorrowedListArg(a, rsIsBorrowedCallArgWith(e.args, idx, calleeRo), moveSet, remMoves, scope)
            : rsExpr(a, moveSet, remMoves, scope),
        );
        return `__ro_${id(e.f)}(${renderedArgs.join(', ')})`;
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
    if (scope.selfRoSlots.has(i)) {
      if (a.k !== 'var') {
        refuse(`internal: non-var ${a.k} passed to borrowed slice loop slot ${p.name}`);
        return;
      }
      const sliceRhs = scope.sliceVars.has(a.n) ? a.n : scope.refVars.has(a.n) ? `&**${a.n}` : `&*${a.n}`;
      temps += `${ind}let __t${i} = ${sliceRhs};\n`;
      assigns += `${ind}${p.name} = __t${i};\n`;
      return;
    }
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
  const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, scope.selfRoSlots);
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

export function rsStmt(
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
        const sa = rsEvaluatedSelfArgs(s.e.args, tco, scope.selfRoSlots);
        const rem = rsBuildRemMoves(sa.exprs, 'continue', tco, scope, sa.reassigned);
        return `${rsEmitSelfStepAssigns(s.e.args, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.t.args, tco, scope.selfRoSlots);
          const rem = rsBuildRemMoves([s.e.h, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(s.e.h, moveSet, rem, scope)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.t.args, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.b.args, tco, scope.selfRoSlots);
          const isSliceLhs = s.e.a.k === 'var' && scope.sliceVars.has(s.e.a.n);
          const remExprs = isSliceLhs ? sa.exprs : [s.e.a, ...sa.exprs];
          const rem = rsBuildRemMoves(remExprs, 'continue', tco, scope, sa.reassigned);
          const pushCode =
            isSliceLhs && s.e.a.k === 'var'
              ? `${ind}{ let mut __c: &List<${tco.trmcElTy}> = ${s.e.a.n}; while let List::Con(__h, __t) = __c { __trmc_acc.push(__h.clone()); __c = &**__t; } }\n`
              : `${ind}{ let __src = ${rsExpr(s.e.a, moveSet, rem, scope)}; let mut __c: &List<${tco.trmcElTy}> = &*__src; while let List::Con(__h, __t) = __c { __trmc_acc.push(__h.clone()); __c = &**__t; } }\n`;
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
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, scope.selfRoSlots);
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
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, scope.selfRoSlots);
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
      if (!rsIsCopyTy(s.ty) && rsCountVarUsesStmt(s.body, s.n, tco) === 1) nextMove.add(s.n);
      nextOwned.add(s.n);
      const nextRefVars = new Set(scope.refVars);
      nextRefVars.delete(s.n);
      const nextRefRoots = new Map(scope.refRoots);
      nextRefRoots.delete(s.n);
      const nextSliceVars = new Set(scope.sliceVars);
      nextSliceVars.delete(s.n);
      const nextExtRoots = new Set(scope.extRoots);
      nextExtRoots.delete(s.n);
      const nextScope: RsScope = {
        ...scope,
        ownedVars: nextOwned,
        refVars: nextRefVars,
        refRoots: nextRefRoots,
        sliceVars: nextSliceVars,
        extRoots: nextExtRoots,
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
      const formatMatchArm = (pat: string, decls: string, renderedBody: string): string => {
        if (decls === '') {
          const trimmed = renderedBody.trim();
          if (!trimmed.includes('\n') && (trimmed.startsWith('return ') || trimmed === 'unreachable!()')) {
            return `${ind}  ${pat} => ${trimmed.endsWith(';') ? trimmed.slice(0, -1) : trimmed},\n`;
          }
        }
        return `${ind}  ${pat} => {\n${decls}${renderedBody}${ind}  }\n`;
      };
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
        const conSliceVars = new Set(scope.sliceVars);
        const conExtRoots = new Set(scope.extRoots);
        const scrutIsExt =
          scope.sliceVars.has(s.scrut) || (scope.refVars.has(s.scrut) && scope.extRoots.has(scrutRoot));
        let hDecl = '';
        let tDecl = '';
        if (hb !== undefined) {
          conMoves.delete(hb.n);
          conOwned.delete(hb.n);
          conRefVars.delete(hb.n);
          conRefRoots.delete(hb.n);
          conSliceVars.delete(hb.n);
          conExtRoots.delete(hb.n);
          if (useH) {
            if (rsIsCopyTy(hb.ty)) {
              conOwned.add(hb.n);
              hDecl = `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = *h__;\n`;
            } else if (!scope.mutatedParams.has(hb.n) && rsCanBindAsRef(cBody, hb.n, tco, scope.selfRoSlots)) {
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
          conSliceVars.delete(tb.n);
          conExtRoots.delete(tb.n);
          if (useT) {
            if (
              scrutIsExt &&
              !scope.mutatedParams.has(tb.n) &&
              rsVarValidAsSliceInStmt(cBody, tb.n, tco, scope.selfRoSlots)
            ) {
              conSliceVars.add(tb.n);
              conExtRoots.add(tb.n);
              tDecl = `${ind}    let ${tb.n}: &${scope.sliceLifetime}List<${rsTy(t.el)}> = &**t__;\n`;
            } else if (!scope.mutatedParams.has(tb.n) && rsCanBindAsRef(cBody, tb.n, tco, scope.selfRoSlots)) {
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
          sliceVars: conSliceVars,
          extRoots: conExtRoots,
        };
        const listTarget = scope.sliceVars.has(s.scrut)
          ? s.scrut
          : scope.refVars.has(s.scrut)
            ? `${s.scrut}.as_ref()`
            : `&*${s.scrut}`;
        const nilArm = formatMatchArm('List::Nil', '', body(arm('Nil'), `${ind}    `, moveSet, scope));
        const conArm = formatMatchArm(
          `List::Con(${useH ? 'h__' : '_h__'}, ${useT ? 't__' : '_t__'})`,
          `${hDecl}${tDecl}`,
          body(c, `${ind}    `, conMoves, conScope),
        );
        return `${ind}match ${listTarget} {\n${nilArm}${conArm}${ind}}\n`;
      }
      const an = tyName(t);
      const ctors = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(an);
      const isCopyAdt = rsIsCopyTy(t);
      const isRefScrut = scope.refVars.has(s.scrut);
      const includeUnchanged = tco !== null && scope.loopCarryParams.has(s.scrut);
      const moveMatch =
        !isRec &&
        !isRefScrut &&
        (isCopyAdt ||
          (scope.ownedVars.has(s.scrut) &&
            !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
            rsCountVarUsesStmt(s, s.scrut, tco, includeUnchanged) === 1));
      const target = isRec
        ? isRefScrut
          ? `${s.scrut}.as_ref()`
          : `&*${s.scrut}`
        : isRefScrut || moveMatch
          ? s.scrut
          : `&${s.scrut}`;
      const collapse = analyzeAdtMatchCollapse(s, ctors);
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}match ${target} {\n`;
      for (const c of iterCtors) {
        const a = arm(c.name);
        const aBody = a?.body ?? s.dflt ?? undefined;
        const usedIdx = new Set<number>();
        const armMoves = new Set(moveSet);
        const armOwned = new Set(scope.ownedVars);
        const armRefVars = new Set(scope.refVars);
        const armRefRoots = new Map(scope.refRoots);
        const armSliceVars = new Set(scope.sliceVars);
        const armExtRoots = new Set(scope.extRoots);
        if (moveMatch && !isCopyAdt) {
          armMoves.delete(s.scrut);
          armOwned.delete(s.scrut);
        }
        let bindDecls = '';
        a?.binds.forEach((b, i) => {
          armMoves.delete(b.n);
          armOwned.delete(b.n);
          armRefVars.delete(b.n);
          armRefRoots.delete(b.n);
          armSliceVars.delete(b.n);
          armExtRoots.delete(b.n);
          if (stmtReadsVar(aBody, b.n)) {
            usedIdx.add(i);
            if (moveMatch) {
              armOwned.add(b.n);
              if (!rsIsCopyTy(b.ty) && rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
              bindDecls += `${ind}    let ${b.n}: ${rsTy(b.ty)} = f${i}__;\n`;
            } else if (rsIsCopyTy(b.ty)) {
              armOwned.add(b.n);
              bindDecls += `${ind}    let ${b.n}: ${rsTy(b.ty)} = *f${i}__;\n`;
            } else if (!scope.mutatedParams.has(b.n) && rsCanBindAsRef(aBody, b.n, tco, scope.selfRoSlots)) {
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
          sliceVars: armSliceVars,
          extRoots: armExtRoots,
        };
        out += formatMatchArm(
          `${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''}`,
          bindDecls,
          body(a, `${ind}    `, armMoves, armScope),
        );
      }
      if (collapse !== null) {
        const dfltMoves = new Set(moveSet);
        const dfltOwned = new Set(scope.ownedVars);
        if (moveMatch && !isCopyAdt) {
          dfltMoves.delete(s.scrut);
          dfltOwned.delete(s.scrut);
        }
        const dfltScope: RsScope = { ...scope, ownedVars: dfltOwned };
        out += formatMatchArm('_', '', rsStmt(collapse.majorityStmt, `${ind}    `, tco, dfltMoves, dfltScope));
      }
      return `${out}${ind}}\n`;
    }
  }
}

export function rsEmitFunction(f: Fn): string {
  const roSlots = activeRsRules.roParams.get(f.name) ?? new Set<number>();
  const hasRo = roSlots.size > 0;
  const splitRoWorker = hasRo && activeRsRules.roWorkerFns.has(f.name);
  const sliceLifetime = splitRoWorker ? "'a " : '';
  const mutatedParams = collectMutatedLoopParams(f);
  const ownedParams = new Set<string>();
  const sliceParams = new Set<string>();
  f.params.forEach((x, idx) => {
    if (roSlots.has(idx)) sliceParams.add(x.name);
    else ownedParams.add(x.name);
  });

  const loopScope: RsScope = {
    ownedVars: ownedParams,
    loopCarryParams: ownedParams,
    mutatedParams,
    refVars: new Set(),
    refRoots: new Map(),
    sliceVars: sliceParams,
    extRoots: sliceParams,
    selfRoSlots: roSlots,
    sliceLifetime,
  };
  const nonLoopScope: RsScope = {
    ownedVars: ownedParams,
    loopCarryParams: new Set(),
    mutatedParams: new Set(),
    refVars: new Set(),
    refRoots: new Map(),
    sliceVars: sliceParams,
    extRoots: sliceParams,
    selfRoSlots: new Set(),
    sliceLifetime,
  };
  const calcLoopMoves = (tco: TcoCtx): Set<string> => {
    const m = new Set<string>();
    f.params.forEach((x, idx) => {
      if (roSlots.has(idx) || rsIsCopyTy(x.ty)) return;
      if (rsCountVarUsesStmt(f.body, x.name, tco, true) === 1) m.add(x.name);
    });
    return m;
  };
  const fmtParamType = (idx: number, ty: Fn['params'][number]['ty']): string =>
    splitRoWorker && roSlots.has(idx) && ty.k === 'list' ? `&'a List<${rsTy(ty.el)}>` : rsTy(ty);
  const fmtLoopParams = (): string =>
    f.params
      .map(
        (x, idx) =>
          `${mutatedParams.has(x.name) && (splitRoWorker || !roSlots.has(idx)) ? 'mut ' : ''}${x.name}: ${fmtParamType(idx, x.ty)}`,
      )
      .join(', ');
  const fmtNonLoopParams = (): string => f.params.map((x, idx) => `${x.name}: ${fmtParamType(idx, x.ty)}`).join(', ');

  const inlineSliceRebinds =
    !splitRoWorker && hasRo
      ? f.params
          .map((x, idx) =>
            roSlots.has(idx) && x.ty.k === 'list'
              ? `  let ${mutatedParams.has(x.name) ? 'mut ' : ''}${x.name}: &List<${rsTy(x.ty.el)}> = &*${x.name};\n`
              : '',
          )
          .join('')
      : '';

  const fnHeader = (paramsStr: string): string =>
    splitRoWorker
      ? `\n#[inline]\nfn __ro_${id(f.name)}<'a>(${paramsStr}) -> ${rsTy(f.ret)}`
      : `\npub fn ${id(f.name)}(${paramsStr}) -> ${rsTy(f.ret)}`;

  let o = '';
  if (f.tailRecursive) {
    const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    const accDecl =
      f.additiveAcc !== undefined
        ? `  let mut ${f.additiveAcc.name}: ${rsTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? `${(f.additiveAcc.init ?? 0) >>> 0}u32` : `${f.additiveAcc.init ?? 0}u64`};\n`
        : '';
    const tco: TcoCtx = { name: f.name, params: tcoParams };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineSliceRebinds}${accDecl}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.trmc === true && f.ret.k === 'list') {
    const elTy = rsTy(f.ret.el);
    const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineSliceRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.recordTrmc !== undefined) {
    const decls = [
      ...f.recordTrmc.listFields.map((lf) => `  let mut __trmc_h_${lf.idx}: Vec<${rsTy(lf.elTy)}> = Vec::new();\n`),
      ...f.recordTrmc.addFields.map((af) => `  let mut __trmc_a_${af.idx}: ${rsTy(af.ty)} = 0;\n`),
    ].join('');
    const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineSliceRebinds}${decls}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.optionTrmc !== undefined) {
    const elTy = rsTy(f.optionTrmc.elTy);
    const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineSliceRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.rightFold !== undefined) {
    const frameTy =
      f.rightFold.captured.length === 1
        ? rsTy((f.rightFold.captured[0] ?? refuse('missing captured')).ty)
        : `(${f.rightFold.captured.map((c) => rsTy(c.ty)).join(', ')})`;
    const retRs = rsTy(f.ret);
    const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retRs };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineSliceRebinds}  let mut __rf_acc: Vec<${frameTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else {
    const initMoves = new Set<string>();
    f.params.forEach((x, idx) => {
      if (roSlots.has(idx) || rsIsCopyTy(x.ty)) return;
      if (rsCountVarUsesStmt(f.body, x.name, null) === 1) initMoves.add(x.name);
    });
    o += `${fnHeader(fmtNonLoopParams())} {\n${inlineSliceRebinds}${rsStmt(f.body, '  ', null, initMoves, nonLoopScope)}}\n`;
  }

  if (splitRoWorker) {
    const pubParams = f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ');
    const callArgs = f.params.map((x, idx) => (roSlots.has(idx) ? `&*${x.name}` : x.name)).join(', ');
    o += `pub fn ${id(f.name)}(${pubParams}) -> ${rsTy(f.ret)} {\n  __ro_${id(f.name)}(${callArgs})\n}\n`;
  }
  return o;
}
