// TCO parallel-move scheduling and List/Record/Option-TRMC & flat-array Right-Fold emission for STS/TS.
import {
  type Expr,
  id,
  type RecordTrmcSpec,
  rtId,
  scheduleIrTcoMoves,
  type Stmt,
  type TcoCtx,
} from '../../../phases/ir.js';
import { type MatchedRecordTrmcStep, matchOptionTrmcStep, matchRightFoldStep } from '../../../phases/loop-superopt.js';
import { type StsEmitCtx, stsTy } from '../../../phases/sts-analysis.js';
import { stsExpr, stsU32OperandWith } from '../emit-expr.js';

export function stsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string, ctx: StsEmitCtx): string {
  let out = '';
  for (const op of scheduleIrTcoMoves(tco.params, args)) {
    const p = op.param;
    const keepU32 = ctx.knownU32Vars.has(p.name) && (p.ty.k === 'u32' || (p.ty.k === 'nat' && ctx.natRepr === 'u32'));
    if (op.k === 'direct') {
      const rhs = keepU32 ? stsU32OperandWith(op.expr, ctx) : stsExpr(op.expr, ctx);
      out += `${ind}${p.name} = ${rhs};\n`;
    } else if (op.k === 'save_temp') {
      const rhs = keepU32 ? stsU32OperandWith(op.expr, ctx) : stsExpr(op.expr, ctx);
      out += `${ind}const __t${op.slot}: ${stsTy(p.ty, ctx)} = ${rhs};\n`;
    } else {
      out += `${ind}${p.name} = __t${op.slot};\n`;
    }
  }
  return out;
}

export function stsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
  ctx: StsEmitCtx,
): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = stsTy(lf.elTy, ctx);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(up.elem, ctx)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
        code += `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ${stsU32OperandWith(up.delta, ctx)}) >>> 0);\n`;
      } else {
        ctx.used.natOps.add('add');
        code += `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${stsExpr(up.delta, ctx)});\n`;
      }
    }
  }
  code += stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx);
  return `${code}${ind}continue tail;\n`;
}

export function stsEmitRetTrmcOrFold(
  s: Stmt & { readonly k: 'ret' },
  ind: string,
  tco: TcoCtx,
  ctx: StsEmitCtx,
): string | null {
  if (s.e.k === 'call' && s.e.f === tco.name) {
    return `${stsEmitSelfStepAssigns(s.e.args, tco, ind, ctx)}${ind}continue tail;\n`;
  }
  if (tco.trmcElTy !== undefined) {
    if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
      const elTy = tco.trmcElTy;
      const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(s.e.h, ctx)}, tail: NIL };\n`;
      const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
      return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(s.e.t.args, tco, ind, ctx)}${ind}continue tail;\n`;
    }
    if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
      const elTy = tco.trmcElTy;
      const loopCond = ctx.isSts ? '"head" in __c' : '__c.$ === "Con"';
      const loopCode = `${ind}for (let __c: List<${elTy}> = ${stsExpr(s.e.a, ctx)}; ${loopCond}; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
      return `${loopCode}${stsEmitSelfStepAssigns(s.e.b.args, tco, ind, ctx)}${ind}continue tail;\n`;
    }
    if (s.e.k === 'nil') return `${ind}return __trmc_head;\n`;
    return `${ind}const __res: List<${tco.trmcElTy}> = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
  }
  if (tco.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const spec = tco.recordTrmc;
    if (s.e.k === 'ctor' && s.e.ctor === spec.ctor && s.e.args.length === spec.fields.length) {
      const listMap = new Map(spec.listFields.map((lf) => [lf.idx, lf]));
      const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
      let prep = '';
      const fieldPairs: string[] = [];
      s.e.args.forEach((arg, idx) => {
        const fname = spec.fields[idx]?.name ?? `f${idx}`;
        const lf = listMap.get(idx);
        const af = addMap.get(idx);
        if (lf !== undefined) {
          if (arg.k === 'nil') {
            fieldPairs.push(`, ${fname}: __trmc_head_${idx}`);
          } else {
            const elTy = stsTy(lf.elTy, ctx);
            prep += `${ind}let __out_${idx}: List<${elTy}> = ${stsExpr(arg, ctx)};\n${ind}if (__trmc_last_${idx} !== null) { __trmc_last_${idx}.tail = __out_${idx}; __out_${idx} = __trmc_head_${idx}; }\n`;
            fieldPairs.push(`, ${fname}: __out_${idx}`);
          }
        } else if (af !== undefined) {
          const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
          if (isZeroLit) {
            fieldPairs.push(`, ${fname}: __trmc_a_${idx}`);
          } else {
            const scTy = stsTy(af.ty, ctx);
            prep += `${ind}const __af_${idx}: ${scTy} = ${stsExpr(arg, ctx)};\n`;
            let sumCode: string;
            if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
              sumCode = `((__trmc_a_${idx} + (__af_${idx} >>> 0)) >>> 0)`;
            } else {
              ctx.used.natOps.add('add');
              sumCode = `${rtId('nat_add')}(__trmc_a_${idx}, __af_${idx})`;
            }
            fieldPairs.push(`, ${fname}: (__trmc_a_${idx} === 0 ? __af_${idx} : ${sumCode})`);
          }
        } else {
          fieldPairs.push(`, ${fname}: ${stsExpr(arg, ctx)}`);
        }
      });
      return `${prep}${ind}return { $: "${spec.ctor}"${fieldPairs.join('')} };\n`;
    }
    const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
    if (singleLf !== undefined) {
      const rebuild = spec.fields
        .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
        .join('');
      return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
    }
    const emptyCond = [
      ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
      ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
    ].join(' && ');
    let mergeCode = '';
    const listSet = new Set(spec.listFields.map((lf) => lf.idx));
    const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
    for (const lf of spec.listFields) {
      const elTy = stsTy(lf.elTy, ctx);
      mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
    }
    for (const af of spec.addFields) {
      const scTy = stsTy(af.ty, ctx);
      let sumExpr: string;
      if (af.scalarKind === 'u32' || ctx.natRepr === 'u32') {
        sumExpr = `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
      } else {
        ctx.used.natOps.add('add');
        sumExpr = `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`;
      }
      mergeCode += `${ind}const __sum_${af.idx}: ${scTy} = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
    }
    const rebuildFields = spec.fields
      .map(
        (fl, i) => `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
      )
      .join('');
    return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
  }
  if (tco.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
    const spec = tco.optionTrmc;
    const step = matchOptionTrmcStep(s.e, tco.name, spec);
    const elTy = stsTy(spec.elTy, ctx);
    if (step !== null) {
      const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(step.elem, ctx)}, tail: NIL };\n`;
      const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
      return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
    }
    if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
      return `${ind}return ${stsExpr(s.e, ctx)};\n`;
    }
    if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
      return `${ind}const __tail: List<${elTy}> = ${stsExpr(s.e.args[0], ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
    }
    if (ctx.isSts) {
      return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last === null) return __res;\n${ind}if (${JSON.stringify(spec.someFieldName)} in __res) { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return __res;\n`;
    }
    return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
  }
  if (tco.rightFold !== undefined && tco.recordRetTy !== undefined) {
    const spec = tco.rightFold;
    const step = matchRightFoldStep(s.e, tco.name, spec);
    if (ctx.scalarRightFold === true) {
      if (step !== null) {
        let pushCode = '';
        step.capturedExprs.forEach((ce, i) => {
          const capTy = spec.captured[i]?.ty;
          const isU32Slot = capTy?.k === 'u32' || (capTy?.k === 'nat' && ctx.natRepr === 'u32');
          const pushVal = isU32Slot ? `(${stsU32OperandWith(ce, ctx)} | 0)` : stsExpr(ce, ctx);
          pushCode += `${ind}__rf_${i}.push(${pushVal});\n`;
        });
        return `${pushCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
      }
      const slotRead = (i: number): string => {
        const capTy = spec.captured[i]?.ty;
        const isU32Slot = capTy?.k === 'u32' || (capTy?.k === 'nat' && ctx.natRepr === 'u32');
        return isU32Slot ? `(__rf_${i}[__rf_i]! >>> 0)` : `__rf_${i}[__rf_i]!`;
      };
      let foldExpr: string;
      if (spec.k === 'call') {
        const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
        spec.captured.forEach((c, i) => {
          argsArr[c.argIdx] = slotRead(i);
        });
        for (const inv of spec.invariantArgs ?? []) {
          argsArr[inv.argIdx] = tco.params[inv.paramIdx]?.name ?? inv.paramName;
        }
        foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
      } else {
        const a0Code = slotRead(0);
        const lhs = spec.recIdx === 0 ? '__res' : a0Code;
        const rhs = spec.recIdx === 0 ? a0Code : '__res';
        if (spec.binKind === 'natbin') {
          ctx.used.natOps.add(spec.op);
          foldExpr = `${rtId(`nat_${spec.op}`)}(${lhs}, ${rhs})`;
        } else {
          ctx.used.u32Ops.add(spec.op);
          foldExpr = `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
        }
      }
      const baseCode = ctx.mustReturnU32 === true ? stsU32OperandWith(s.e, ctx) : stsExpr(s.e, ctx);
      return `${ind}let __res: ${tco.recordRetTy} = ${baseCode};\n${ind}for (let __rf_i: Int32 = (__rf_0.length - 1) | 0; __rf_i >= 0; __rf_i = (__rf_i - 1) | 0) { __res = ${foldExpr}; }\n${ind}return __res;\n`;
    }
    if (step !== null) {
      const fields = step.capturedExprs.map((ce, i) => `a${i}: ${stsExpr(ce, ctx)}, `).join('');
      const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
      return `${pushCode}${stsEmitSelfStepAssigns(step.selfArgs, tco, ind, ctx)}${ind}continue tail;\n`;
    }
    let foldExpr: string;
    if (spec.k === 'call') {
      const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
      spec.captured.forEach((c, i) => {
        argsArr[c.argIdx] = `__rf_top.a${i}`;
      });
      for (const inv of spec.invariantArgs ?? []) {
        argsArr[inv.argIdx] = tco.params[inv.paramIdx]?.name ?? inv.paramName;
      }
      foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
    } else {
      const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
      const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
      if (spec.binKind === 'natbin') {
        ctx.used.natOps.add(spec.op);
        foldExpr = `${rtId(`nat_${spec.op}`)}(${lhs}, ${rhs})`;
      } else {
        ctx.used.u32Ops.add(spec.op);
        foldExpr = `${rtId(`u32_${spec.op}`)}(${lhs}, ${rhs})`;
      }
    }
    const baseCode = ctx.mustReturnU32 === true ? stsU32OperandWith(s.e, ctx) : stsExpr(s.e, ctx);
    return `${ind}let __res: ${tco.recordRetTy} = ${baseCode};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
  }
  return null;
}
