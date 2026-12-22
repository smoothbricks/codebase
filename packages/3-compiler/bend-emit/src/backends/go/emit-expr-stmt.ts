// Go expression, statement, and zero-stack TRMC / Record-TRMC / Option-TRMC / Right-Fold loop emission.
import { adtCtors } from '../../phases/frontend.js';
import { expandCondInlineCall } from '../../phases/interproc-superopt.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  children,
  type Expr,
  type Fn,
  natPowerOfTwoLog,
  powerOfTwoShiftU32,
  type Program,
  type RecordTrmcSpec,
  refuse,
  type Stmt,
  type TcoCtx,
  tyName,
} from '../../phases/ir.js';
import {
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';
import {
  goCtorName,
  type GoInlineRules,
  goName,
  goNatBinFn,
  goNatHelpers,
  goNatUnFn,
  goTy,
  goU32Helpers,
  goU32OpFn,
} from './names-and-helpers.js';

let activeGoRules: GoInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

export function setActiveGoRules(rules: GoInlineRules): void {
  activeGoRules = rules;
}

export function goExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return `uint64(${e.v})`;
    case 'u32':
      return `uint32(${e.v >>> 0})`;
    case 'bool':
      return String(e.v);
    case 'natbin': {
      if (e.op === 'bit_and') return `(${goExpr(e.a)} & ${goExpr(e.b)})`;
      if (e.op === 'bit_or') return `(${goExpr(e.a)} | ${goExpr(e.b)})`;
      if (e.op === 'bit_xor') return `(${goExpr(e.a)} ^ ${goExpr(e.b)})`;
      if (e.op === 'div' && e.b.k === 'nat' && e.b.v >= 1) {
        const k = natPowerOfTwoLog(e.b.v);
        if (k === 0) return goExpr(e.a);
        if (k !== null) return `(${goExpr(e.a)} >> ${k})`;
        return `(${goExpr(e.a)} / uint64(${e.b.v}))`;
      }
      if (e.op === 'mod' && e.b.k === 'nat' && e.b.v >= 2) {
        const k = natPowerOfTwoLog(e.b.v);
        if (k !== null) return `(${goExpr(e.a)} & uint64(${e.b.v - 1}))`;
        return `(${goExpr(e.a)} % uint64(${e.b.v}))`;
      }
      if (e.op === 'shr' && e.b.k === 'nat' && e.b.v >= 0 && e.b.v < 48) {
        return e.b.v === 0 ? goExpr(e.a) : `(${goExpr(e.a)} >> ${e.b.v})`;
      }
      return `${goNatBinFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    }
    case 'natun':
      return `${goNatUnFn(e.op)}(${goExpr(e.a)})`;
    case 'u32bin': {
      if (e.op === 'add') return `(${goExpr(e.a)} + ${goExpr(e.b)})`;
      if (e.op === 'sub') return `(${goExpr(e.a)} - ${goExpr(e.b)})`;
      if (e.op === 'mul') return `(${goExpr(e.a)} * ${goExpr(e.b)})`;
      if (e.op === 'bit_and') return `(${goExpr(e.a)} & ${goExpr(e.b)})`;
      if (e.op === 'bit_or') return `(${goExpr(e.a)} | ${goExpr(e.b)})`;
      if (e.op === 'bit_xor') return `(${goExpr(e.a)} ^ ${goExpr(e.b)})`;
      if (e.op === 'div' && e.b.k === 'u32' && e.b.v >>> 0 >= 1) {
        const d = e.b.v >>> 0;
        const sh = powerOfTwoShiftU32(d);
        if (sh === 0) return goExpr(e.a);
        if (sh !== null) return `(${goExpr(e.a)} >> ${sh})`;
        return `(${goExpr(e.a)} / uint32(${d}))`;
      }
      if (e.op === 'mod' && e.b.k === 'u32' && e.b.v >>> 0 >= 2) {
        const d = e.b.v >>> 0;
        const sh = powerOfTwoShiftU32(d);
        if (sh !== null) return `(${goExpr(e.a)} & uint32(${(d - 1) >>> 0}))`;
        return `(${goExpr(e.a)} % uint32(${d}))`;
      }
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    }
    case 'u32un':
      if (e.op === 'inc') return `(${goExpr(e.a)} + 1)`;
      if (e.op === 'not') return `(^${goExpr(e.a)})`;
      if (e.op === 'shl1') return `(${goExpr(e.a)} << 1)`;
      if (e.op === 'shr1') return `(${goExpr(e.a)} >> 1)`;
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32shift':
      if (e.b.k === 'nat' && e.b.v >= 0 && e.b.v < 32) {
        return e.b.v === 0 ? goExpr(e.a) : `(${goExpr(e.a)} ${e.op === 'shl' ? '<<' : '>>'} ${e.b.v})`;
      }
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'u32tonat':
      if (e.op === 'to_nat') return `uint64(${goExpr(e.a)})`;
      if (e.op === 'popcount') return `uint64(bits.OnesCount32(${goExpr(e.a)}))`;
      if (e.op === 'ctz') return `uint64(bits.TrailingZeros32(${goExpr(e.a)}))`;
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32fromnat':
      return `uint32(${goExpr(e.a)})`;
    case 'booltonat':
      return `boolToNat(${goExpr(e.a)})`;
    case 'cmp':
      return `(${goExpr(e.a)} ${e.op} ${goExpr(e.b)})`;
    case 'nil':
      return `(*List[${goTy(e.el)}])(nil)`;
    case 'cons':
      return `&List[${goTy(e.el)}]{${goExpr(e.h)}, ${goExpr(e.t)}}`;
    case 'append':
      return `listAppend(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'ctor':
      return `${goCtorName(e.ty, e.ctor)}{${e.args.map(goExpr).join(', ')}}`;
    case 'call': {
      const eqRule = activeGoRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const op = eqRule.invert ? '!=' : '==';
          return `(${goExpr(lhs)} ${op} ${goExpr(rhs)})`;
        }
      }
      const tpRule = activeGoRules.tagPreds.get(e.f);
      if (tpRule !== undefined && tpRule.isNullaryAdt && e.args.length === 1 && e.args[0] !== undefined) {
        const op = tpRule.invert ? '!=' : '==';
        return `(${goExpr(e.args[0])} ${op} ${goCtorName(tpRule.adt, tpRule.targetCtor)}{})`;
      }
      const exp = expandCondInlineCall(e, activeGoRules.conds);
      if (exp !== null) {
        const cCode = goExpr(exp.cond);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${goExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${goExpr(exp.falseExpr)})`;
        }
      }
      return `${goName('Fn', e.f)}(${e.args.map(goExpr).join(', ')})`;
    }
  }
}

// Only live pattern variables are legal Go locals. IR binders are already unique within a function.
export function goReads(s: Stmt, used: Set<string>, fnCtx: Fn | null = null): void {
  const walk = (e: Expr): void => {
    if (e.k === 'var') used.add(e.n);
    else for (const child of children(e)) walk(child);
  };
  if (fnCtx?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, fnCtx.name, fnCtx.recordTrmc);
    if (recStep !== null) {
      for (const up of recStep.updates) {
        if (up.k === 'cons') walk(up.elem);
        else if (up.k === 'add') walk(up.delta);
      }
      for (const arg of recStep.selfArgs) walk(arg);
      return;
    }
  }
  switch (s.k) {
    case 'ret':
      walk(s.e);
      break;
    case 'unreachable':
      break;
    case 'let':
      walk(s.e);
      goReads(s.body, used, fnCtx);
      break;
    case 'match':
      used.add(s.scrut);
      for (const a of s.arms) goReads(a.body, used, fnCtx);
      if (s.dflt !== null) goReads(s.dflt, used, fnCtx);
  }
}

function stripOuterParens(raw: string): string {
  if (!raw.startsWith('(') || !raw.endsWith(')')) return raw;
  let depth = 0;
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i];
    if (ch === '(') depth++;
    else if (ch === ')') depth--;
    if (depth === 0 && i < raw.length - 1) return raw;
  }
  return raw.slice(1, -1);
}

function goEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string): string {
  const lhsParts: string[] = [];
  const rhsParts: string[] = [];
  args.forEach((a, i) => {
    const p = tco.params[i];
    if (p === undefined) {
      refuse('tail call arity');
      return;
    }
    if (a.k === 'var' && a.n === p.name) return;
    lhsParts.push(p.name);
    rhsParts.push(goExpr(a));
  });
  return lhsParts.length > 0 ? `${ind}${lhsParts.join(', ')} = ${rhsParts.join(', ')}\n` : '';
}

function goEmitRecordTrmcStep(step: MatchedRecordTrmcStep, spec: RecordTrmcSpec, tco: TcoCtx, ind: string): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = goTy(lf.elTy);
      code += `${ind}*__trmcEnd_${lf.idx} = &List[${elTy}]{Head: ${goExpr(up.elem)}}\n${ind}__trmcEnd_${lf.idx} = &(*__trmcEnd_${lf.idx}).Tail\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmcA_${af.idx} = natAdd(__trmcA_${af.idx}, ${goExpr(up.delta)})\n`
          : `${ind}__trmcA_${af.idx} = __trmcA_${af.idx} + ${goExpr(up.delta)}\n`;
    }
  }
  code += goEmitSelfStepAssigns(step.selfArgs, tco, ind);
  return `${code}${ind}continue tail\n`;
}

export function goStmt(
  s: Stmt,
  used: ReadonlySet<string>,
  ind: string,
  tco: TcoCtx | null,
  fnCtx: Fn | null = null,
): string {
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return goEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${goEmitSelfStepAssigns(s.e.args, tco, ind)}${ind}continue tail\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        const elTy = tco.trmcElTy;
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const link = `${ind}*__trmcEnd = &List[${elTy}]{Head: ${goExpr(s.e.h)}}\n${ind}__trmcEnd = &(*__trmcEnd).Tail\n`;
          return `${link}${goEmitSelfStepAssigns(s.e.t.args, tco, ind)}${ind}continue tail\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const loop = `${ind}for __c := ${goExpr(s.e.a)}; __c != nil; __c = __c.Tail { *__trmcEnd = &List[${elTy}]{Head: __c.Head}; __trmcEnd = &(*__trmcEnd).Tail }\n`;
          return `${loop}${goEmitSelfStepAssigns(s.e.b.args, tco, ind)}${ind}continue tail\n`;
        }
        return `${ind}*__trmcEnd = ${goExpr(s.e)}\n${ind}return __trmcHead\n`;
      }
      if (tco?.recordTrmc !== undefined) {
        const spec = tco.recordTrmc;
        const ctorGo = goCtorName(spec.adt, spec.ctor);
        const listMap = new Map(spec.listFields.map((lf) => [lf.idx, lf]));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        if (s.e.k === 'ctor' && s.e.ctor === spec.ctor && s.e.args.length === spec.fields.length) {
          let prep = '';
          const fieldExprs: string[] = [];
          s.e.args.forEach((arg, idx) => {
            const lf = listMap.get(idx);
            const af = addMap.get(idx);
            if (lf !== undefined) {
              prep += `${ind}*__trmcEnd_${idx} = ${goExpr(arg)}\n`;
              fieldExprs.push(`__trmcHead_${idx}`);
            } else if (af !== undefined) {
              const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
              if (isZeroLit) {
                fieldExprs.push(`__trmcA_${idx}`);
              } else {
                const baseCode = goExpr(arg);
                fieldExprs.push(
                  af.scalarKind === 'nat' ? `natAdd(__trmcA_${idx}, ${baseCode})` : `(__trmcA_${idx} + ${baseCode})`,
                );
              }
            } else {
              fieldExprs.push(goExpr(arg));
            }
          });
          return `${prep}${ind}return ${ctorGo}{${fieldExprs.join(', ')}}\n`;
        }
        let merge = `${ind}__rec := ${goExpr(s.e)}.(${ctorGo})\n`;
        for (const lf of spec.listFields) {
          merge += `${ind}*__trmcEnd_${lf.idx} = __rec.F${lf.idx}\n`;
        }
        const rebuildArgs = spec.fields.map((_, idx) => {
          if (listMap.has(idx)) return `__trmcHead_${idx}`;
          const af = addMap.get(idx);
          if (af !== undefined) {
            return af.scalarKind === 'nat'
              ? `natAdd(__trmcA_${idx}, __rec.F${idx})`
              : `(__trmcA_${idx} + __rec.F${idx})`;
          }
          return `__rec.F${idx}`;
        });
        return `${merge}${ind}return ${ctorGo}{${rebuildArgs.join(', ')}}\n`;
      }
      if (tco?.optionTrmc !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        const elTy = goTy(spec.elTy);
        const noneGo = goCtorName(spec.adt, spec.noneCtor);
        const someGo = goCtorName(spec.adt, spec.someCtor);
        if (step !== null) {
          const link = `${ind}*__trmcEnd = &List[${elTy}]{Head: ${goExpr(step.elem)}}\n${ind}__trmcEnd = &(*__trmcEnd).Tail\n`;
          return `${link}${goEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
          return `${ind}return ${goExpr(s.e)}\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
          return `${ind}*__trmcEnd = ${goExpr(s.e.args[0])}\n${ind}return ${someGo}{__trmcHead}\n`;
        }
        return `${ind}switch __v := ${goExpr(s.e)}.(type) {\n${ind}case ${noneGo}:\n${ind}\treturn __v\n${ind}case ${someGo}:\n${ind}\t*__trmcEnd = __v.F0\n${ind}\treturn ${someGo}{__trmcHead}\n${ind}default:\n${ind}\tpanic("unreachable Option-TRMC")\n${ind}}\n`;
      }
      if (tco?.rightFold !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const pushCode =
            spec.captured.length === 0
              ? `${ind}__rfDepth++\n`
              : `${ind}__rfStack = append(__rfStack, __rfFrame{${step.capturedExprs.map(goExpr).join(', ')}})\n`;
          return `${pushCode}${goEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail\n`;
        }
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__top.a${i}`;
          });
          foldExpr = `${goName('Fn', spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__top.a0';
          const rhs = spec.recIdx === 0 ? '__top.a0' : '__res';
          foldExpr =
            spec.binKind === 'natbin'
              ? goExpr({
                  k: 'natbin',
                  op: spec.op,
                  a: { k: 'var', n: lhs, ty: { k: 'nat' } },
                  b: { k: 'var', n: rhs, ty: { k: 'nat' } },
                })
              : goExpr({
                  k: 'u32bin',
                  op: spec.op,
                  a: { k: 'var', n: lhs, ty: { k: 'u32' } },
                  b: { k: 'var', n: rhs, ty: { k: 'u32' } },
                });
        }
        if (spec.captured.length === 0) {
          return `${ind}__res := ${goExpr(s.e)}\n${ind}for ; __rfDepth > 0; __rfDepth-- { __res = ${foldExpr} }\n${ind}return __res\n`;
        }
        return `${ind}__res := ${goExpr(s.e)}\n${ind}for __i := len(__rfStack) - 1; __i >= 0; __i-- {\n${ind}\t__top := __rfStack[__i]\n${ind}\t__res = ${foldExpr}\n${ind}}\n${ind}return __res\n`;
      }
      return `${ind}return ${goExpr(s.e)}\n`;
    }
    case 'unreachable':
      return `${ind}panic("unreachable Bend pattern")\n`;
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        const armReadsTarget = (st: Stmt): boolean => {
          const tmp = new Set<string>();
          goReads(st, tmp, fnCtx);
          return tmp.has(s.n);
        };
        if (tArm !== null && fArm !== null && !armReadsTarget(tArm) && !armReadsTarget(fArm)) {
          const cond = stripOuterParens(goExpr(s.e));
          return `${ind}if ${cond} {\n${goStmt(tArm, used, `${ind}\t`, tco, fnCtx)}${ind}} else {\n${goStmt(fArm, used, `${ind}\t`, tco, fnCtx)}${ind}}\n`;
        }
      }
      return `${ind}${s.n} := ${goExpr(s.e)}\n${goStmt(s.body, used, ind, tco, fnCtx)}`;
    }
    case 'match': {
      if (s.ty.k === 'u32') return refuse('Go target does not support pattern matching directly on U32');
      const x = s.scrut;
      const emitArmBranch = (arm: Arm | undefined, branchInd: string): string => {
        if (arm === undefined) {
          return s.dflt !== null
            ? goStmt(s.dflt, used, branchInd, tco, fnCtx)
            : `${branchInd}panic("unreachable Bend pattern")\n`;
        }
        let bindsOut = '';
        arm.binds.forEach((b, i) => {
          if (!used.has(b.n)) return;
          const field =
            s.ty.k === 'nat' ? `${x} - 1` : s.ty.k === 'list' ? `${x}.${i === 0 ? 'Head' : 'Tail'}` : `variant.F${i}`;
          bindsOut += `${branchInd}${b.n} := ${field}\n`;
        });
        return `${bindsOut}${goStmt(arm.body, used, branchInd, tco, fnCtx)}`;
      };

      if (s.ty.k === 'bool') {
        const tArm = s.arms.find((a) => a.ctor === 'True');
        const fArm = s.arms.find((a) => a.ctor === 'False');
        return `${ind}if ${x} {\n${emitArmBranch(tArm, `${ind}\t`)}${ind}} else {\n${emitArmBranch(fArm, `${ind}\t`)}${ind}}\n`;
      }
      if (s.ty.k === 'nat') {
        const zArm = s.arms.find((a) => a.ctor === 'Zero');
        const sArm = s.arms.find((a) => a.ctor === 'Succ');
        return `${ind}if ${x} == 0 {\n${emitArmBranch(zArm, `${ind}\t`)}${ind}} else {\n${emitArmBranch(sArm, `${ind}\t`)}${ind}}\n`;
      }
      if (s.ty.k === 'list') {
        const nilArm = s.arms.find((a) => a.ctor === 'Nil');
        const conArm = s.arms.find((a) => a.ctor === 'Con');
        return `${ind}if ${x} == nil {\n${emitArmBranch(nilArm, `${ind}\t`)}${ind}} else {\n${emitArmBranch(conArm, `${ind}\t`)}${ind}}\n`;
      }

      const goCollapse = analyzeAdtMatchCollapse(s, adtCtors(s.ty));
      const explicitSet = goCollapse !== null ? new Set(goCollapse.explicitCtors.map((c) => c.name)) : null;
      const bindVariant = s.arms.some(
        (a) => (explicitSet === null || explicitSet.has(a.ctor)) && a.binds.some((b) => used.has(b.n)),
      );
      let out = `${ind}switch ${bindVariant ? 'variant := ' : ''}${x}.(type) {\n`;
      for (const a of s.arms) {
        if (explicitSet !== null && !explicitSet.has(a.ctor)) continue;
        out += `${ind}case ${goCtorName(s.ty, a.ctor)}:\n${emitArmBranch(a, `${ind}\t`)}`;
      }
      const goDflt = goCollapse !== null ? goCollapse.majorityStmt : (s.dflt ?? { k: 'unreachable' });
      return `${out}${ind}default:\n${goStmt(goDflt, used, `${ind}\t`, tco, fnCtx)}${ind}}\n`;
    }
  }
}

export function goData(p: Program): string {
  let out = `type List[T any] struct { Head T; Tail *List[T] }

func listAppend[T any](a, b *List[T]) *List[T] {
  var head *List[T]
  end := &head
  for ; a != nil; a = a.Tail { *end = &List[T]{Head: a.Head}; end = &(*end).Tail }
  *end = b
  return head
}

${goNatHelpers(p.natOps)}${goU32Helpers(p.u32Ops)}`;
  for (const adt of p.adts) {
    const an = tyName(adt);
    const marker = goName('is', an);
    out += `\ntype ${goName('Type', an)} interface { ${marker}() }\n`;
    for (const c of adtCtors(adt)) {
      const name = goCtorName(adt, c.name);
      out += `type ${name} struct { ${c.fields.map((f, i) => `F${i} ${goTy(f.ty)}`).join('; ')} }\nfunc (${name}) ${marker}() {}\n`;
    }
  }
  for (const f of p.fns) {
    const used = new Set<string>();
    goReads(f.body, used, f);
    const sig = `func ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)}`;
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `\tvar ${f.additiveAcc.name} ${goTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)}\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      out += `\n${sig} {\n${accDecl}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco, f)}\t}\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const elTy = goTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      const decls = `\tvar __trmcHead *List[${elTy}]\n\t__trmcEnd := &__trmcHead\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco, f)}\t}\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc, recordRetTy: retGo };
      const decls = [
        ...f.recordTrmc.listFields.map((lf) => {
          const elTy = goTy(lf.elTy);
          return `\tvar __trmcHead_${lf.idx} *List[${elTy}]\n\t__trmcEnd_${lf.idx} := &__trmcHead_${lf.idx}\n`;
        }),
        ...f.recordTrmc.addFields.map((af) => `\tvar __trmcA_${af.idx} ${goTy(af.ty)}\n`),
      ].join('');
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco, f)}\t}\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const elTy = goTy(f.optionTrmc.elTy);
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc, recordRetTy: retGo };
      const decls = `\tvar __trmcHead *List[${elTy}]\n\t__trmcEnd := &__trmcHead\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco, f)}\t}\n}\n`;
    } else if (f.rightFold !== undefined) {
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retGo };
      const decls =
        f.rightFold.captured.length === 0
          ? '\t__rfDepth := 0\n'
          : `\ttype __rfFrame struct { ${f.rightFold.captured.map((c, i) => `a${i} ${goTy(c.ty)}`).join('; ')} }\n\tvar __rfStack []__rfFrame\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco, f)}\t}\n}\n`;
    } else {
      out += `\n${sig} {\n${goStmt(f.body, used, '\t', null, f)}}\n`;
    }
  }
  return out;
}
