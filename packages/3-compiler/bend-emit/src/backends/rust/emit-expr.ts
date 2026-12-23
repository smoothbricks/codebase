// Rust expression emitter with zero-clone &'a List<T> / &'a Adt borrows and topological call-arg hoisting.
import { expandCondInlineCall } from '../../phases/interproc-superopt.js';
import { compilerState, type Expr, id, refuse, rtId, tyName } from '../../phases/ir.js';
import {
  activeRsRules,
  EMPTY_RS_SCOPE,
  rsCallEvalOrder,
  rsCountRawOwnedExpr,
  rsIsBorrowedAppendLhs,
  rsIsBorrowedNullaryEqArgs,
  rsIsCopyTy,
  rsNatBin,
  type RsParamRoKind,
  type RsScope,
  rsTupleEvalOrder,
} from './analysis.js';

function rsFormatBorrowedArg(
  arg: Expr,
  kind: RsParamRoKind,
  borrowedVarOk: boolean,
  moveSet: ReadonlySet<string>,
  remMoves: Map<string, number> | undefined,
  scope: RsScope,
): string {
  if (kind === 'adt') {
    if (arg.k === 'var') {
      if (scope.refVars.has(arg.n)) return arg.n;
      if (borrowedVarOk) return `&${arg.n}`;
    }
    return `&(${rsExpr(arg, moveSet, remMoves, scope)})`;
  }
  if (arg.k === 'nil') return '&List::Nil';
  if (arg.k === 'cons') {
    const pair = [arg.h, arg.t];
    const plan = rsTupleEvalOrder(pair, scope.refRoots);
    if (!plan.reordered) {
      const h = rsExpr(arg.h, moveSet, remMoves, scope);
      const t = rsExpr(arg.t, moveSet, remMoves, scope);
      return `&List::Con(${h}, ${t})`;
    }
  }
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
      const a = rsFormatBorrowedArg(e.a, 'list', false, moveSet, remMoves, scope);
      const b = rsExpr(e.b, moveSet, remMoves, scope);
      return `${rtId('list_append')}(${a}, ${b})`;
    }
    case 'nil':
      return 'Rc::new(List::Nil)';
    case 'cons': {
      const pair = [e.h, e.t];
      const plan = rsTupleEvalOrder(pair, scope.refRoots);
      if (!plan.reordered) {
        const h = rsExpr(e.h, moveSet, remMoves, scope);
        const t = rsExpr(e.t, moveSet, remMoves, scope);
        return `Rc::new(List::Con(${h}, ${t}))`;
      }
      const hoistStmts = plan.orderedIdx.map(
        (idx) => `let __hoist_${idx}__ = ${rsExpr(pair[idx] ?? e.h, moveSet, remMoves, scope)};`,
      );
      return `{ ${hoistStmts.join(' ')} Rc::new(List::Con(__hoist_0__, __hoist_1__)) }`;
    }
    case 'ctor': {
      const an = tyName(e.ty);
      const cn = id(e.ctor);
      const isRec = compilerState.recursiveAdts.has(an);
      if (e.args.length >= 2) {
        const plan = rsTupleEvalOrder(e.args, scope.refRoots);
        if (plan.reordered) {
          const hoistStmts: string[] = [];
          for (const idx of plan.orderedIdx) {
            const arg = e.args[idx];
            if (arg === undefined) continue;
            hoistStmts.push(`let __hoist_${idx}__ = ${rsExpr(arg, moveSet, remMoves, scope)};`);
          }
          const argNames = e.args.map((_, idx) => `__hoist_${idx}__`).join(', ');
          const rawCtor = `${an}::${cn}(${argNames})`;
          return `{ ${hoistStmts.join(' ')} ${isRec ? `Rc::new(${rawCtor})` : rawCtor} }`;
        }
      }
      const raw =
        e.args.length === 0
          ? `${an}::${cn}`
          : `${an}::${cn}(${e.args.map((a) => rsExpr(a, moveSet, remMoves, scope)).join(', ')})`;
      return isRec ? `Rc::new(${raw})` : raw;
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
                ? `&**${arg.n}`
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
        if (exp.falseExpr.k === 'bool' && exp.falseExpr.v) {
          const tCode = rsExpr(
            exp.trueExpr,
            remMoves !== undefined ? emptyMove : moveSet,
            remMoves !== undefined ? trueRem : undefined,
            scope,
          );
          return `((!${cCode}) || ${tCode})`;
        }
        if (exp.trueExpr.k === 'bool' && !exp.trueExpr.v) {
          const fCode = rsExpr(
            exp.falseExpr,
            remMoves !== undefined ? emptyMove : moveSet,
            remMoves !== undefined ? falseRem : undefined,
            scope,
          );
          return `((!${cCode}) && ${fCode})`;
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
      const plan = rsCallEvalOrder(e, scope.refRoots);
      const coldSlots = activeRsRules.coldCloneRoParams?.get(e.f);
      const preferOwnedColdCall =
        coldSlots !== undefined &&
        plan.calleeRo !== undefined &&
        plan.calleeRo.size === coldSlots.size &&
        plan.directBorrowSlots.size === 0;
      const cowSpec = activeRsRules.cowListSpecs?.get(e.f);
      const cowArg = cowSpec !== undefined ? e.args[cowSpec.listIdx] : undefined;
      const preferOwnedCowCall =
        cowSpec !== undefined &&
        cowArg !== undefined &&
        !plan.reordered &&
        (plan.calleeRo === undefined || (plan.calleeRo.size === 1 && plan.calleeRo.has(cowSpec.listIdx))) &&
        (cowArg.k !== 'var'
          ? cowArg.k !== 'nil'
          : scope.ownedVars.has(cowArg.n) &&
            !scope.refVars.has(cowArg.n) &&
            !scope.sliceVars.has(cowArg.n) &&
            moveSet.has(cowArg.n) &&
            (remMoves?.get(cowArg.n) ?? 1) <= 1 &&
            (!scope.loopCarryParams.has(cowArg.n) ||
              scope.allowLoopCarryMove === 'all' ||
              scope.allowLoopCarryMove?.has(cowArg.n) === true));
      const isRoCall =
        !preferOwnedColdCall && !preferOwnedCowCall && plan.calleeRo !== undefined && plan.calleeRo.size > 0;
      const fnName = isRoCall ? `__ro_${id(e.f)}` : id(e.f);
      if (!plan.reordered) {
        const renderedArgs = e.args.map((a, idx) =>
          isRoCall && plan.calleeRo?.has(idx) === true
            ? rsFormatBorrowedArg(
                a,
                plan.calleeRoKinds?.get(idx) ?? 'list',
                plan.directBorrowSlots.has(idx),
                moveSet,
                remMoves,
                scope,
              )
            : rsExpr(a, moveSet, remMoves, scope),
        );
        return `${fnName}(${renderedArgs.join(', ')})`;
      }
      const hoistStmts: string[] = [];
      for (const idx of plan.orderedEvalIdx) {
        const arg = e.args[idx];
        if (arg === undefined) continue;
        hoistStmts.push(`let __hoist_${idx}__ = ${rsExpr(arg, moveSet, remMoves, scope)};`);
      }
      const callArgs = e.args.map((a, idx) => {
        const kind = plan.calleeRoKinds?.get(idx) ?? 'list';
        if (isRoCall && plan.directBorrowSlots.has(idx)) {
          return rsFormatBorrowedArg(a, kind, true, moveSet, remMoves, scope);
        }
        if (isRoCall && plan.calleeRo?.has(idx) === true) {
          return kind === 'adt' ? `&__hoist_${idx}__` : `&*__hoist_${idx}__`;
        }
        return `__hoist_${idx}__`;
      });
      return `{ ${hoistStmts.join(' ')} ${fnName}(${callArgs.join(', ')}) }`;
    }
  }
}
