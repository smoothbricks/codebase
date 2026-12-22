// Rust statement and zero-clone &'a List<T> / &'a Adt worker function emission.
import { adtCtors } from '../../phases/frontend.js';
import {
  type AdtTy,
  analyzeAdtMatchCollapse,
  type Arm,
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  type Fn,
  id,
  type RecordTrmcSpec,
  refuse,
  rtId,
  type Stmt,
  stmtReadsVar,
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
  rsCountTotalOwnedStmt,
  rsCountVarUsesStmt,
  rsEvaluatedSelfArgs,
  rsHasLiveRefBorrow,
  rsIsCopyTy,
  rsMaxOwnedPathUsesStmt,
  rsNatBin,
  type RsScope,
  type RsTcoCtx,
  rsTy,
  rsVarValidAsSliceInStmt,
} from './analysis.js';
import { rsExpr } from './emit-expr.js';
import { rsTcoCtxForFn } from './types.js';

export { rsExpr } from './emit-expr.js';

function substVarInExpr(e: Expr, target: string, repl: Expr): Expr {
  switch (e.k) {
    case 'var':
      return e.n === target ? repl : e;
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
    case 'natbin':
      return { k: 'natbin', op: e.op, a: substVarInExpr(e.a, target, repl), b: substVarInExpr(e.b, target, repl) };
    case 'natun':
      return { k: 'natun', op: e.op, a: substVarInExpr(e.a, target, repl) };
    case 'u32bin':
      return { k: 'u32bin', op: e.op, a: substVarInExpr(e.a, target, repl), b: substVarInExpr(e.b, target, repl) };
    case 'u32un':
      return { k: 'u32un', op: e.op, a: substVarInExpr(e.a, target, repl) };
    case 'u32shift':
      return { k: 'u32shift', op: e.op, a: substVarInExpr(e.a, target, repl), b: substVarInExpr(e.b, target, repl) };
    case 'u32tonat':
      return { k: 'u32tonat', op: e.op, a: substVarInExpr(e.a, target, repl) };
    case 'u32fromnat':
      return { k: 'u32fromnat', a: substVarInExpr(e.a, target, repl) };
    case 'booltonat':
      return { k: 'booltonat', a: substVarInExpr(e.a, target, repl) };
    case 'cmp':
      return {
        k: 'cmp',
        op: e.op,
        ty: e.ty,
        a: substVarInExpr(e.a, target, repl),
        b: substVarInExpr(e.b, target, repl),
      };
    case 'append':
      return { k: 'append', el: e.el, a: substVarInExpr(e.a, target, repl), b: substVarInExpr(e.b, target, repl) };
    case 'cons':
      return { k: 'cons', el: e.el, h: substVarInExpr(e.h, target, repl), t: substVarInExpr(e.t, target, repl) };
    case 'ctor':
      return { k: 'ctor', ty: e.ty, ctor: e.ctor, args: e.args.map((a) => substVarInExpr(a, target, repl)) };
    case 'call':
      return { k: 'call', f: e.f, args: e.args.map((a) => substVarInExpr(a, target, repl)) };
  }
}

function substFreeScrutInStmt(st: Stmt, scrut: string, recon: Expr, bindNames: ReadonlySet<string>): Stmt | null {
  switch (st.k) {
    case 'unreachable':
      return st;
    case 'ret':
      return { k: 'ret', e: substVarInExpr(st.e, scrut, recon) };
    case 'let': {
      const nextE = substVarInExpr(st.e, scrut, recon);
      if (st.n === scrut) return { ...st, e: nextE };
      if (bindNames.has(st.n) && stmtReadsVar(st.body, scrut)) return null;
      const nextBody = substFreeScrutInStmt(st.body, scrut, recon, bindNames);
      if (nextBody === null) return null;
      return { ...st, e: nextE, body: nextBody };
    }
    case 'match': {
      if (st.scrut === scrut) return null;
      let nextDflt: Stmt | null = null;
      if (st.dflt !== null) {
        nextDflt = substFreeScrutInStmt(st.dflt, scrut, recon, bindNames);
        if (nextDflt === null) return null;
      }
      const nextArms: Arm[] = [];
      for (const a of st.arms) {
        if (a.binds.some((b) => b.n === scrut)) {
          nextArms.push(a);
          continue;
        }
        if (a.binds.some((b) => bindNames.has(b.n)) && stmtReadsVar(a.body, scrut)) {
          return null;
        }
        const nb = substFreeScrutInStmt(a.body, scrut, recon, bindNames);
        if (nb === null) return null;
        nextArms.push({ ...a, body: nb });
      }
      return { ...st, arms: nextArms, dflt: nextDflt };
    }
  }
}

function tryUnEtaOwnedAdtMatch(
  s: Stmt & { readonly k: 'match' },
  adtTy: AdtTy,
  ctors: readonly CtorInfo[],
  tco: RsTcoCtx | null,
  selfRoSlots: ReadonlySet<number>,
): (Stmt & { readonly k: 'match' }) | null {
  if (s.dflt !== null && stmtReadsVar(s.dflt, s.scrut)) return null;
  const ctorByName = new Map<string, CtorInfo>();
  for (const c of ctors) ctorByName.set(c.name, c);
  let changed = false;
  const newArms: Arm[] = [];
  for (const a of s.arms) {
    if (!stmtReadsVar(a.body, s.scrut) || a.binds.some((b) => b.n === s.scrut)) {
      newArms.push(a);
      continue;
    }
    const cInfo = ctorByName.get(a.ctor);
    if (cInfo === undefined || a.binds.length !== cInfo.fields.length) return null;
    const recon: Expr = {
      k: 'ctor',
      ty: adtTy,
      ctor: a.ctor,
      args: a.binds.map((b): Expr => ({ k: 'var', n: b.n, ty: b.ty })),
    };
    const bindNameSet = new Set(a.binds.map((b) => b.n));
    const nextBody = substFreeScrutInStmt(a.body, s.scrut, recon, bindNameSet);
    if (nextBody === null || stmtReadsVar(nextBody, s.scrut)) return null;
    for (const b of a.binds) {
      if (!rsIsCopyTy(b.ty) && rsMaxOwnedPathUsesStmt(nextBody, b.n, tco, selfRoSlots) > 1) {
        return null;
      }
    }
    changed = true;
    newArms.push({ ...a, body: nextBody });
  }
  return changed ? { ...s, arms: newArms } : null;
}

function collectExprVarNames(e: Expr, out: Set<string>): void {
  if (e.k === 'var') out.add(e.n);
  else for (const ch of children(e)) collectExprVarNames(ch, out);
}

function rsBorrowStepSlots(scope: RsScope): ReadonlySet<number> {
  if (scope.selfRefCursorSlots === undefined || scope.selfRefCursorSlots.size === 0) return scope.selfRoSlots;
  const u = new Set<number>(scope.selfRoSlots);
  for (const s of scope.selfRefCursorSlots) u.add(s);
  return u;
}

function rsEmitSelfStepAssigns(
  args: readonly Expr[],
  orderedIndices: readonly number[],
  tco: RsTcoCtx,
  ind: string,
  moveSet: ReadonlySet<string>,
  remMoves?: Map<string, number>,
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  let temps = '';
  let assigns = '';
  const selfKinds = activeRsRules.roParamKinds.get(tco.name);
  for (const i of orderedIndices) {
    const a = args[i];
    const p = tco.params[i];
    if (a === undefined || p === undefined) {
      refuse('tail call arity');
      return '';
    }
    if (a.k === 'var' && a.n === p.name) continue;
    if (scope.selfRefCursorSlots?.has(i) === true) {
      if (a.k !== 'var' || !scope.refVars.has(a.n)) {
        refuse(`internal: non-ref ${a.k} passed to ref-cursor loop slot ${p.name}`);
        return '';
      }
      temps += `${ind}let __t${i} = ${a.n};\n`;
      assigns += `${ind}${p.name} = __t${i};\n`;
      continue;
    }
    if (scope.selfRoSlots.has(i)) {
      const kind = selfKinds?.get(i) ?? 'list';
      if (a.k === 'nil' && kind === 'list' && p.ty.k === 'list') {
        temps += `${ind}let __t${i}: &List<${rsTy(p.ty.el)}> = &List::Nil;\n`;
        assigns += `${ind}${p.name} = __t${i};\n`;
        continue;
      }
      if (a.k !== 'var') {
        refuse(`internal: non-var ${a.k} passed to borrowed loop slot ${p.name}`);
        return '';
      }
      const roRhs =
        kind === 'adt'
          ? scope.refVars.has(a.n)
            ? a.n
            : `&${a.n}`
          : scope.sliceVars.has(a.n)
            ? a.n
            : scope.refVars.has(a.n)
              ? `&**${a.n}`
              : `&*${a.n}`;
      temps += `${ind}let __t${i} = ${roRhs};\n`;
      assigns += `${ind}${p.name} = __t${i};\n`;
      continue;
    }
    temps += `${ind}let __t${i} = ${rsExpr(a, moveSet, remMoves, scope)};\n`;
    assigns += `${ind}${p.name} = __t${i};\n`;
  }
  return `${temps}${assigns}`;
}

function rsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: RsTcoCtx,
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
  const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, rsBorrowStepSlots(scope), scope.refRoots);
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
  code += rsEmitSelfStepAssigns(step.selfArgs, sa.indices, tco, ind, moveSet, rem, scope);
  return `${code}${ind}continue;\n`;
}

export function rsStmt(
  s: Stmt,
  ind: string,
  tco: RsTcoCtx | null,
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
        const sa = rsEvaluatedSelfArgs(s.e.args, tco, rsBorrowStepSlots(scope), scope.refRoots);
        const rem = rsBuildRemMoves(sa.exprs, 'continue', tco, scope, sa.reassigned);
        return `${rsEmitSelfStepAssigns(s.e.args, sa.indices, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.t.args, tco, rsBorrowStepSlots(scope), scope.refRoots);
          const rem = rsBuildRemMoves([s.e.h, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(s.e.h, moveSet, rem, scope)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.t.args, sa.indices, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const sa = rsEvaluatedSelfArgs(s.e.b.args, tco, rsBorrowStepSlots(scope), scope.refRoots);
          const lhsVar = s.e.a.k === 'var' ? s.e.a.n : null;
          const borrowedLhs =
            lhsVar !== null
              ? scope.sliceVars.has(lhsVar)
                ? lhsVar
                : scope.refVars.has(lhsVar)
                  ? `&**${lhsVar}`
                  : sa.exprs.every((ex) => rsCountRawOwnedExpr(ex, lhsVar) === 0)
                    ? `&*${lhsVar}`
                    : null
              : null;
          const remExprs = borrowedLhs !== null ? sa.exprs : [s.e.a, ...sa.exprs];
          const rem = rsBuildRemMoves(remExprs, 'continue', tco, scope, sa.reassigned);
          const pushElem = tco.trmcElCopy === true ? '*__h' : '__h.clone()';
          const pushCode =
            borrowedLhs !== null
              ? `${ind}{ let mut __c: &List<${tco.trmcElTy}> = ${borrowedLhs}; while let List::Con(__h, __t) = __c { __trmc_acc.push(${pushElem}); __c = &**__t; } }\n`
              : `${ind}{ let __src = ${rsExpr(s.e.a, moveSet, rem, scope)}; let mut __c: &List<${tco.trmcElTy}> = &*__src; while let List::Con(__h, __t) = __c { __trmc_acc.push(${pushElem}); __c = &**__t; } }\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(s.e.b.args, sa.indices, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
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
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, rsBorrowStepSlots(scope), scope.refRoots);
          const rem = rsBuildRemMoves([step.elem, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const pushCode = `${ind}__trmc_acc.push(${rsExpr(step.elem, moveSet, rem, scope)});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, sa.indices, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
        }
        const an = tyName(spec.adt);
        const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
        return `${ind}let __res: ${an} = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}if __trmc_acc.is_empty() { return __res; }\n${ind}match __res { ${an}::${id(spec.noneCtor)} => return ${an}::${id(spec.noneCtor)}, ${an}::${id(spec.someCtor)}(__rf0) => { let mut __list = __rf0; while let Some(__h) = __trmc_acc.pop() { __list = Rc::new(List::Con(__h, __list)); } return ${an}::${id(spec.someCtor)}(__list); } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const sa = rsEvaluatedSelfArgs(step.selfArgs, tco, rsBorrowStepSlots(scope), scope.refRoots);
          const rem = rsBuildRemMoves([...step.capturedExprs, ...sa.exprs], 'continue', tco, scope, sa.reassigned);
          const frameVal =
            step.capturedExprs.length === 1
              ? rsExpr(step.capturedExprs[0] ?? refuse('missing capturedExpr'), moveSet, rem, scope)
              : `(${step.capturedExprs.map((ce) => rsExpr(ce, moveSet, rem, scope)).join(', ')})`;
          const pushCode = `${ind}__rf_acc.push(${frameVal});\n`;
          return `${pushCode}${rsEmitSelfStepAssigns(step.selfArgs, sa.indices, tco, ind, moveSet, rem, scope)}${ind}continue;\n`;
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
      // Single-use owned `let`-before-`ret` sink/inline when `s.e` moves a var `v` that `s.body` only borrows.
      if (
        s.body.k === 'ret' &&
        rsCountVarUsesStmt(s.body, s.n, tco, true) === 1 &&
        rsCountTotalOwnedStmt(s.body, s.n, tco, scope.selfRoSlots) === 1
      ) {
        const rhsVars = new Set<string>();
        collectExprVarNames(s.e, rhsVars);
        let unlocksBorrowBeforeMove = false;
        for (const v of rhsVars) {
          if (
            v !== s.n &&
            scope.ownedVars.has(v) &&
            !scope.refVars.has(v) &&
            !scope.sliceVars.has(v) &&
            rsCountRawOwnedExpr(s.e, v) > 0 &&
            stmtReadsVar(s.body, v) &&
            rsCountTotalOwnedStmt(s.body, v, tco, scope.selfRoSlots) === 0
          ) {
            unlocksBorrowBeforeMove = true;
            break;
          }
        }
        if (unlocksBorrowBeforeMove) {
          return rsStmt({ k: 'ret', e: substVarInExpr(s.body.e, s.n, s.e) }, ind, tco, moveSet, scope);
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
        const extLt = scrutIsExt ? scope.sliceLifetime : '';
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
            } else if (!scope.mutatedParams.has(hb.n) && rsCanBindAsRef(cBody, hb.n, tco, rsBorrowStepSlots(scope))) {
              conRefVars.add(hb.n);
              conRefRoots.set(hb.n, scrutRoot);
              if (scrutIsExt) conExtRoots.add(hb.n);
              hDecl = `${ind}    let ${hb.n}: &${extLt}${rsTy(hb.ty)} = h__;\n`;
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
            } else if (!scope.mutatedParams.has(tb.n) && rsCanBindAsRef(cBody, tb.n, tco, rsBorrowStepSlots(scope))) {
              conRefVars.add(tb.n);
              conRefRoots.set(tb.n, scrutRoot);
              if (scrutIsExt) conExtRoots.add(tb.n);
              tDecl = `${ind}    let ${tb.n}: &${extLt}${rsTy(tb.ty)} = t__;\n`;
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
            ? `&**${s.scrut}`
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
      const scrutIsExt = isRefScrut && scope.extRoots.has(scrutRoot);
      const extLt = scrutIsExt ? scope.sliceLifetime : '';
      const includeUnchanged = tco !== null && scope.loopCarryParams.has(s.scrut);
      if (
        !isRec &&
        !isCopyAdt &&
        !isRefScrut &&
        !includeUnchanged &&
        scope.ownedVars.has(s.scrut) &&
        !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
        rsCountVarUsesStmt(s, s.scrut, tco, false) > 1
      ) {
        const unEta = tryUnEtaOwnedAdtMatch(s, t, ctors, tco, scope.selfRoSlots);
        if (unEta !== null) return rsStmt(unEta, ind, tco, moveSet, scope);
      }
      const moveMatch =
        !isRec &&
        !isRefScrut &&
        (isCopyAdt ||
          (scope.ownedVars.has(s.scrut) &&
            !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
            rsCountVarUsesStmt(s, s.scrut, tco, includeUnchanged) === 1));
      const target = isRec
        ? isRefScrut
          ? `&**${s.scrut}`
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
              if (scrutIsExt) armExtRoots.add(b.n);
              bindDecls += `${ind}    let ${b.n}: &${extLt}${rsTy(b.ty)} = f${i}__;\n`;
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

function detectRefCursorLoopSlots(
  f: Fn,
  tco: RsTcoCtx | null,
  roSlots: ReadonlySet<number>,
  mutatedParams: ReadonlySet<string>,
): Set<number> {
  const out = new Set<number>();
  if (tco === null) return out;
  f.params.forEach((param, idx) => {
    if (roSlots.has(idx) || param.ty.k !== 'list' || !mutatedParams.has(param.name)) return;
    let valid = true;
    let sawTailStep = false;
    const checkSelfArgs = (selfArgs: readonly Expr[], tails: ReadonlySet<string>): void => {
      const arg = selfArgs[idx];
      if (arg === undefined || arg.k !== 'var' || !tails.has(arg.n)) {
        valid = false;
        return;
      }
      if (arg.n !== param.name) sawTailStep = true;
    };
    const walk = (st: Stmt | undefined, tails: ReadonlySet<string>): void => {
      if (!valid || st === undefined) return;
      if (tco.recordTrmc !== undefined) {
        const recStep = matchRecordTrmcStmt(st, tco.name, tco.recordTrmc);
        if (recStep !== null) {
          checkSelfArgs(recStep.selfArgs, tails);
          return;
        }
      }
      switch (st.k) {
        case 'unreachable':
          return;
        case 'let':
          if (st.n === param.name || tails.has(st.n)) {
            valid = false;
            return;
          }
          walk(st.body, tails);
          return;
        case 'match': {
          const scrutInTails = tails.has(st.scrut) && st.ty.k === 'list';
          for (const a of st.arms) {
            if (a.binds.some((b) => b.n === param.name || tails.has(b.n))) {
              valid = false;
              return;
            }
            let nextTails = tails;
            if (scrutInTails && a.ctor === 'Con' && a.binds[1] !== undefined && !mutatedParams.has(a.binds[1].n)) {
              const s = new Set(tails);
              s.add(a.binds[1].n);
              nextTails = s;
            }
            walk(a.body, nextTails);
          }
          if (st.dflt !== null) walk(st.dflt, tails);
          return;
        }
        case 'ret': {
          if (st.e.k === 'call' && st.e.f === tco.name) {
            checkSelfArgs(st.e.args, tails);
            return;
          }
          if (tco.trmcElTy !== undefined) {
            if (st.e.k === 'cons' && st.e.t.k === 'call' && st.e.t.f === tco.name) {
              checkSelfArgs(st.e.t.args, tails);
              return;
            }
            if (st.e.k === 'append' && st.e.b.k === 'call' && st.e.b.f === tco.name) {
              checkSelfArgs(st.e.b.args, tails);
              return;
            }
          }
          if (tco.optionTrmc !== undefined) {
            const step = matchOptionTrmcStep(st.e, tco.name, tco.optionTrmc);
            if (step !== null) {
              checkSelfArgs(step.selfArgs, tails);
              return;
            }
          }
          if (tco.rightFold !== undefined && tco.recordRetTy !== undefined) {
            const step = matchRightFoldStep(st.e, tco.name, tco.rightFold);
            if (step !== null) {
              checkSelfArgs(step.selfArgs, tails);
              return;
            }
          }
          return;
        }
      }
    };
    walk(f.body, new Set([param.name]));
    if (!valid || !sawTailStep) return;
    const probeBorrowSlots = new Set<number>(roSlots);
    probeBorrowSlots.add(idx);
    if (rsCountTotalOwnedStmt(f.body, param.name, tco, probeBorrowSlots) <= 1) {
      out.add(idx);
    }
  });
  return out;
}

export function rsEmitFunction(f: Fn): string {
  const roSlots = activeRsRules.roParams.get(f.name) ?? new Set<number>();
  const roKinds = activeRsRules.roParamKinds.get(f.name);
  const hasRo = roSlots.size > 0;
  const splitRoWorker = hasRo && activeRsRules.roWorkerFns.has(f.name);
  const sliceLifetime = splitRoWorker ? "'a " : '';
  const mutatedParams = collectMutatedLoopParams(f);
  const refCursorSlots = detectRefCursorLoopSlots(f, rsTcoCtxForFn(f), roSlots, mutatedParams);
  const ownedParams = new Set<string>();
  const loopOwnedParams = new Set<string>();
  const sliceParams = new Set<string>();
  const adtRefParams = new Set<string>();
  const loopRefParams = new Set<string>();
  const initRefRoots = new Map<string, string>();
  const loopRefRoots = new Map<string, string>();
  const extRoots = new Set<string>();
  f.params.forEach((x, idx) => {
    if (roSlots.has(idx)) {
      const kind = roKinds?.get(idx) ?? 'list';
      if (kind === 'adt') {
        adtRefParams.add(x.name);
        loopRefParams.add(x.name);
        initRefRoots.set(x.name, x.name);
        loopRefRoots.set(x.name, x.name);
      } else {
        sliceParams.add(x.name);
      }
      extRoots.add(x.name);
    } else if (refCursorSlots.has(idx)) {
      ownedParams.add(x.name);
      loopRefParams.add(x.name);
      loopRefRoots.set(x.name, x.name);
    } else {
      ownedParams.add(x.name);
      loopOwnedParams.add(x.name);
    }
  });

  const loopScope: RsScope = {
    ownedVars: loopOwnedParams,
    loopCarryParams: loopOwnedParams,
    mutatedParams,
    refVars: loopRefParams,
    refRoots: loopRefRoots,
    sliceVars: sliceParams,
    extRoots,
    selfRoSlots: roSlots,
    selfRefCursorSlots: refCursorSlots,
    sliceLifetime,
  };
  const nonLoopScope: RsScope = {
    ownedVars: ownedParams,
    loopCarryParams: new Set(),
    mutatedParams: new Set(),
    refVars: adtRefParams,
    refRoots: initRefRoots,
    sliceVars: sliceParams,
    extRoots,
    selfRoSlots: new Set(),
    sliceLifetime,
  };
  const calcLoopMoves = (tco: RsTcoCtx): Set<string> => {
    const m = new Set<string>();
    f.params.forEach((x, idx) => {
      if (roSlots.has(idx) || refCursorSlots.has(idx) || rsIsCopyTy(x.ty)) return;
      if (rsCountVarUsesStmt(f.body, x.name, tco, true) === 1) m.add(x.name);
    });
    return m;
  };
  const fmtParamType = (idx: number, ty: Fn['params'][number]['ty']): string => {
    if (!splitRoWorker || !roSlots.has(idx)) return rsTy(ty);
    const kind = roKinds?.get(idx) ?? 'list';
    if (kind === 'adt') return `&'a ${rsTy(ty)}`;
    return ty.k === 'list' ? `&'a List<${rsTy(ty.el)}>` : rsTy(ty);
  };
  const fmtLoopParams = (): string =>
    f.params
      .map(
        (x, idx) =>
          `${mutatedParams.has(x.name) && !refCursorSlots.has(idx) && (splitRoWorker || !roSlots.has(idx)) ? 'mut ' : ''}${x.name}: ${fmtParamType(idx, x.ty)}`,
      )
      .join(', ');
  const fmtNonLoopParams = (): string => f.params.map((x, idx) => `${x.name}: ${fmtParamType(idx, x.ty)}`).join(', ');

  const inlineRoRebinds =
    !splitRoWorker && hasRo
      ? f.params
          .map((x, idx) => {
            if (!roSlots.has(idx)) return '';
            const mutKw = mutatedParams.has(x.name) ? 'mut ' : '';
            const kind = roKinds?.get(idx) ?? 'list';
            if (kind === 'adt') return `  let ${mutKw}${x.name}: &${rsTy(x.ty)} = &${x.name};\n`;
            return x.ty.k === 'list' ? `  let ${mutKw}${x.name}: &List<${rsTy(x.ty.el)}> = &*${x.name};\n` : '';
          })
          .join('')
      : '';

  const refCursorRebinds =
    refCursorSlots.size > 0
      ? f.params
          .map((x, idx) =>
            refCursorSlots.has(idx) && x.ty.k === 'list'
              ? `  let mut ${x.name}: &Rc<List<${rsTy(x.ty.el)}>> = &${x.name};\n`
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
    const tco: RsTcoCtx = { name: f.name, params: tcoParams };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${accDecl}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.trmc === true && f.ret.k === 'list') {
    const elTy = rsTy(f.ret.el);
    const tco: RsTcoCtx = { name: f.name, params: f.params, trmcElTy: elTy, trmcElCopy: rsIsCopyTy(f.ret.el) };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.recordTrmc !== undefined) {
    const decls = [
      ...f.recordTrmc.listFields.map((lf) => `  let mut __trmc_h_${lf.idx}: Vec<${rsTy(lf.elTy)}> = Vec::new();\n`),
      ...f.recordTrmc.addFields.map((af) => `  let mut __trmc_a_${af.idx}: ${rsTy(af.ty)} = 0;\n`),
    ].join('');
    const tco: RsTcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${decls}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.optionTrmc !== undefined) {
    const elTy = rsTy(f.optionTrmc.elTy);
    const tco: RsTcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else if (f.rightFold !== undefined) {
    const frameTy =
      f.rightFold.captured.length === 1
        ? rsTy((f.rightFold.captured[0] ?? refuse('missing captured')).ty)
        : `(${f.rightFold.captured.map((c) => rsTy(c.ty)).join(', ')})`;
    const retRs = rsTy(f.ret);
    const tco: RsTcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retRs };
    o += `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __rf_acc: Vec<${frameTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  } else {
    const initMoves = new Set<string>();
    f.params.forEach((x, idx) => {
      if (roSlots.has(idx) || rsIsCopyTy(x.ty)) return;
      if (rsCountVarUsesStmt(f.body, x.name, null) === 1) initMoves.add(x.name);
    });
    o += `${fnHeader(fmtNonLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${rsStmt(f.body, '  ', null, initMoves, nonLoopScope)}}\n`;
  }

  if (splitRoWorker) {
    const pubParams = f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ');
    const callArgs = f.params
      .map((x, idx) => {
        if (!roSlots.has(idx)) return x.name;
        return (roKinds?.get(idx) ?? 'list') === 'adt' ? `&${x.name}` : `&*${x.name}`;
      })
      .join(', ');
    o += `pub fn ${id(f.name)}(${pubParams}) -> ${rsTy(f.ret)} {\n  __ro_${id(f.name)}(${callArgs})\n}\n`;
  }
  return o;
}
