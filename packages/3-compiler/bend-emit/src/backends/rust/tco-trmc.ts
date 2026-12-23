// Rust TCO / TRMC loop step emitters, parallel-move elision, and owned-ADT un-eta helpers.
import {
  type AdtTy,
  type Arm,
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  id,
  type RecordTrmcSpec,
  refuse,
  rtId,
  type Stmt,
  stmtReadsVar,
  tyName,
} from '../../phases/ir.js';
import { type MatchedRecordTrmcStep, matchOptionTrmcStep, matchRightFoldStep } from '../../phases/loop-superopt.js';
import {
  activeRsRules,
  EMPTY_RS_SCOPE,
  rsBuildRemMoves,
  rsCountRawOwnedExpr,
  rsEvaluatedSelfArgs,
  rsIsCopyTy,
  rsMaxOwnedPathUsesStmt,
  rsNatBin,
  type RsScope,
  type RsTcoCtx,
  rsTy,
} from './analysis.js';
import { rsExpr } from './emit-expr.js';

export function substVarInExpr(e: Expr, target: string, repl: Expr): Expr {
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

export function tryUnEtaOwnedAdtMatch(
  s: Stmt & { readonly k: 'match' },
  adtTy: AdtTy,
  ctors: readonly CtorInfo[],
  tco: RsTcoCtx | null,
  selfRoSlots: ReadonlySet<number>,
): (Stmt & { readonly k: 'match' }) | null {
  if (s.dflt !== null && stmtReadsVar(s.dflt, s.scrut)) return null;
  if (
    !s.arms.some(
      (a) => stmtReadsVar(a.body, s.scrut) && a.binds.some((b) => !rsIsCopyTy(b.ty) && stmtReadsVar(a.body, b.n)),
    )
  ) {
    return null;
  }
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

export function collectExprVarNames(e: Expr, out: Set<string>): void {
  if (e.k === 'var') out.add(e.n);
  else for (const ch of children(e)) collectExprVarNames(ch, out);
}

export function rsBorrowStepSlots(scope: RsScope): ReadonlySet<number> {
  if (scope.selfRefCursorSlots === undefined || scope.selfRefCursorSlots.size === 0) return scope.selfRoSlots;
  const u = new Set<number>(scope.selfRoSlots);
  for (const s of scope.selfRefCursorSlots) u.add(s);
  return u;
}

function exprReadsParamOrRoot(
  e: Expr,
  paramName: string,
  refRoots: ReadonlyMap<string, string>,
  paramIsExtBorrow: boolean,
): boolean {
  if (e.k === 'var') {
    if (e.n === paramName) return true;
    if (!paramIsExtBorrow && (refRoots.get(e.n) ?? e.n) === paramName) return true;
    return false;
  }
  return children(e).some((ch) => exprReadsParamOrRoot(ch, paramName, refRoots, paramIsExtBorrow));
}

export function rsEmitSelfStepAssigns(
  args: readonly Expr[],
  orderedIndices: readonly number[],
  tco: RsTcoCtx,
  ind: string,
  moveSet: ReadonlySet<string>,
  remMoves?: Map<string, number>,
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  let body = '';
  let deferredAssigns = '';
  const selfKinds = activeRsRules.roParamKinds.get(tco.name);
  for (let pos = 0; pos < orderedIndices.length; pos++) {
    const i = orderedIndices[pos];
    if (i === undefined) continue;
    const a = args[i];
    const p = tco.params[i];
    if (a === undefined || p === undefined) {
      refuse('tail call arity');
      return '';
    }
    if (a.k === 'var' && a.n === p.name) continue;
    let needTemp = false;
    for (let later = pos + 1; later < orderedIndices.length; later++) {
      const j = orderedIndices[later];
      const laterArg = j !== undefined ? args[j] : undefined;
      if (laterArg !== undefined && !(laterArg.k === 'var' && laterArg.n === tco.params[j]?.name)) {
        if (exprReadsParamOrRoot(laterArg, p.name, scope.refRoots, scope.extRoots.has(p.name))) {
          needTemp = true;
          break;
        }
      }
    }
    let rhs: string;
    let tempTyAnnot = '';
    if (scope.selfRefCursorSlots?.has(i) === true) {
      if (a.k !== 'var' || !scope.refVars.has(a.n)) {
        refuse(`internal: non-ref ${a.k} passed to ref-cursor loop slot ${p.name}`);
        return '';
      }
      rhs = a.n;
    } else if (scope.selfRoSlots.has(i)) {
      const kind = selfKinds?.get(i) ?? 'list';
      if (a.k === 'nil' && kind === 'list' && p.ty.k === 'list') {
        rhs = '&List::Nil';
        tempTyAnnot = `: &List<${rsTy(p.ty.el)}>`;
      } else {
        if (a.k !== 'var') {
          refuse(`internal: non-var ${a.k} passed to borrowed loop slot ${p.name}`);
          return '';
        }
        rhs =
          kind === 'adt'
            ? scope.refVars.has(a.n)
              ? a.n
              : `&${a.n}`
            : scope.sliceVars.has(a.n)
              ? a.n
              : scope.refVars.has(a.n)
                ? `&**${a.n}`
                : `&*${a.n}`;
      }
    } else {
      rhs = rsExpr(a, moveSet, remMoves, scope);
    }
    if (needTemp) {
      body += `${ind}let __t${i}${tempTyAnnot} = ${rhs};\n`;
      deferredAssigns += `${ind}${p.name} = __t${i};\n`;
    } else {
      body += `${ind}${p.name} = ${rhs};\n`;
    }
  }
  return `${body}${deferredAssigns}`;
}

export function rsEmitRecordTrmcStep(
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
  const stepScope: RsScope = scope.loopCarryParams.size > 0 ? { ...scope, allowLoopCarryMove: sa.reassigned } : scope;
  code += rsEmitSelfStepAssigns(step.selfArgs, sa.indices, tco, ind, moveSet, rem, stepScope);
  return `${code}${ind}continue;\n`;
}

export function rsEmitRetTcoOrTrmc(
  s: Stmt & { readonly k: 'ret' },
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string>,
  scope: RsScope,
): string | null {
  if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
    const sa = rsEvaluatedSelfArgs(s.e.args, tco, rsBorrowStepSlots(scope), scope.refRoots);
    const rem = rsBuildRemMoves(sa.exprs, 'continue', tco, scope, sa.reassigned);
    const stepScope: RsScope = scope.loopCarryParams.size > 0 ? { ...scope, allowLoopCarryMove: sa.reassigned } : scope;
    return `${rsEmitSelfStepAssigns(s.e.args, sa.indices, tco, ind, moveSet, rem, stepScope)}${ind}continue;\n`;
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
    const rebuilt = fVars.map((v, i) => (listSet.has(i) ? `__list_${i}` : addMap.has(i) ? `__sum_${i}` : v)).join(', ');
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
      for (const inv of spec.invariantArgs ?? []) {
        argsArr[inv.argIdx] = tco.params[inv.paramIdx]?.name ?? inv.paramName;
      }
      foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
    } else {
      const lhs = spec.recIdx === 0 ? '__res' : '__rf_0';
      const rhs = spec.recIdx === 0 ? '__rf_0' : '__res';
      foldExpr = spec.binKind === 'natbin' ? rsNatBin(spec.op, lhs, rhs) : `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
    }
    const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
    return `${ind}let mut __res: ${tco.recordRetTy} = ${rsExpr(s.e, moveSet, rem, scope)};\n${ind}while let Some(${pat}) = __rf_acc.pop() { __res = ${foldExpr}; }\n${ind}return __res;\n`;
  }
  return null;
}
