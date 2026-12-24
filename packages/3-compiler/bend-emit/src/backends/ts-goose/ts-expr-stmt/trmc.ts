// TCO, TRMC, Option-TRMC, and Right-Fold loop step emitters for TypeScript modules.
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
import { tsExpr, tsTy } from './expr.js';

export function tsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string): string {
  let out = '';
  for (const op of scheduleIrTcoMoves(tco.params, args)) {
    const p = op.param;
    if (op.k === 'direct') {
      out += `${ind}${p.name} = ${tsExpr(op.expr)};\n`;
    } else if (op.k === 'save_temp') {
      out += `${ind}const __t${op.slot}: ${tsTy(p.ty)} = ${tsExpr(op.expr)};\n`;
    } else {
      out += `${ind}${p.name} = __t${op.slot};\n`;
    }
  }
  return out;
}

export function tsEmitRecordTrmcStep(
  step: MatchedRecordTrmcStep,
  spec: RecordTrmcSpec,
  tco: TcoCtx,
  ind: string,
): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = tsTy(lf.elTy);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(up.elem)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${tsExpr(up.delta)});\n`
          : `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ((${tsExpr(up.delta)}) >>> 0)) >>> 0);\n`;
    }
  }
  code += tsEmitSelfStepAssigns(step.selfArgs, tco, ind);
  return `${code}${ind}continue tail;\n`;
}

export function tsEmitLoopRet(s: Stmt & { readonly k: 'ret' }, ind: string, tco: TcoCtx): string | null {
  if (s.e.k === 'call' && s.e.f === tco.name) {
    return `${tsEmitSelfStepAssigns(s.e.args, tco, ind)}${ind}continue tail;\n`;
  }
  if (tco.trmcElTy !== undefined) {
    if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
      const elTy = tco.trmcElTy;
      const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(s.e.h)}, tail: NIL };\n`;
      const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
      return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(s.e.t.args, tco, ind)}${ind}continue tail;\n`;
    }
    if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
      const elTy = tco.trmcElTy;
      const loopCode = `${ind}for (let __c: List<${elTy}> = ${tsExpr(s.e.a)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
      return `${loopCode}${tsEmitSelfStepAssigns(s.e.b.args, tco, ind)}${ind}continue tail;\n`;
    }
    return `${ind}const __res: List<${tco.trmcElTy}> = ${tsExpr(s.e)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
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
            const elTy = tsTy(lf.elTy);
            prep += `${ind}let __out_${idx}: List<${elTy}> = ${tsExpr(arg)};\n${ind}if (__trmc_last_${idx} !== null) { __trmc_last_${idx}.tail = __out_${idx}; __out_${idx} = __trmc_head_${idx}; }\n`;
            fieldPairs.push(`, ${fname}: __out_${idx}`);
          }
        } else if (af !== undefined) {
          const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
          if (isZeroLit) {
            fieldPairs.push(`, ${fname}: __trmc_a_${idx}`);
          } else {
            prep += `${ind}const __af_${idx}: number = ${tsExpr(arg)};\n`;
            const sumCode =
              af.scalarKind === 'nat'
                ? `${rtId('nat_add')}(__trmc_a_${idx}, __af_${idx})`
                : `((__trmc_a_${idx} + (__af_${idx} >>> 0)) >>> 0)`;
            fieldPairs.push(`, ${fname}: (__trmc_a_${idx} === 0 ? __af_${idx} : ${sumCode})`);
          }
        } else {
          fieldPairs.push(`, ${fname}: ${tsExpr(arg)}`);
        }
      });
      return `${prep}${ind}return { $: "${spec.ctor}"${fieldPairs.join('')} };\n`;
    }
    const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
    if (singleLf !== undefined) {
      const rebuild = spec.fields
        .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
        .join('');
      return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
    }
    const emptyCond = [
      ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
      ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
    ].join(' && ');
    let mergeCode = '';
    const listSet = new Set(spec.listFields.map((lf) => lf.idx));
    const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
    for (const lf of spec.listFields) {
      const elTy = tsTy(lf.elTy);
      mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
    }
    for (const af of spec.addFields) {
      const sumExpr =
        af.scalarKind === 'nat'
          ? `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`
          : `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
      mergeCode += `${ind}const __sum_${af.idx}: number = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
    }
    const rebuildFields = spec.fields
      .map(
        (fl, i) => `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
      )
      .join('');
    return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
  }
  if (tco.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
    const spec = tco.optionTrmc;
    const step = matchOptionTrmcStep(s.e, tco.name, spec);
    const elTy = tsTy(spec.elTy);
    if (step !== null) {
      const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(step.elem)}, tail: NIL };\n`;
      const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
      return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
    }
    if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
      return `${ind}return ${tsExpr(s.e)};\n`;
    }
    if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
      return `${ind}const __tail: List<${elTy}> = ${tsExpr(s.e.args[0])};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
    }
    return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; default: { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
  }
  if (tco.rightFold !== undefined && tco.recordRetTy !== undefined) {
    const spec = tco.rightFold;
    const step = matchRightFoldStep(s.e, tco.name, spec);
    if (tco.rfScalarPrefix !== undefined) {
      const prefix = tco.rfScalarPrefix;
      const rfTa = (k: string): string => (k === 'u32' ? 'Uint32Array' : k === 'bool' ? 'Uint8Array' : 'Float64Array');
      if (step !== null) {
        const growLines = spec.captured
          .map((c, i) => {
            const ta = rfTa(c.ty.k);
            return `const __n${i}: ${ta} = new ${ta}(__rf_b${i}.length << 1); __n${i}.set(__rf_b${i}); ${prefix}_${i} = __n${i}; __rf_b${i} = __n${i};`;
          })
          .join(` `);
        const writeLines = step.capturedExprs
          .map((ce, i) => {
            const cTy = spec.captured[i]?.ty.k;
            const valCode = cTy === 'bool' ? `(${tsExpr(ce)} ? 1 : 0)` : tsExpr(ce);
            return `${ind}__rf_b${i}[__rf_sp] = ${valCode};\n`;
          })
          .join('');
        const pushCode = `${ind}if (__rf_sp === __rf_b0.length) { ${growLines} }\n${writeLines}${ind}__rf_sp += 1;\n`;
        return `${pushCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
      }
      const readSlot = (i: number): string =>
        spec.captured[i]?.ty.k === 'bool' ? `((__rf_b${i}[__rf_sp] ?? 0) !== 0)` : `(__rf_b${i}[__rf_sp] ?? 0)`;
      let foldExpr: string;
      if (spec.k === 'call') {
        const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
        spec.captured.forEach((c, i) => {
          argsArr[c.argIdx] = readSlot(i);
        });
        for (const inv of spec.invariantArgs ?? []) {
          argsArr[inv.argIdx] = tco.params[inv.paramIdx]?.name ?? inv.paramName;
        }
        foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
      } else {
        const lhs = spec.recIdx === 0 ? '__res' : readSlot(0);
        const rhs = spec.recIdx === 0 ? readSlot(0) : '__res';
        foldExpr = `${rtId(`${spec.binKind === 'natbin' ? 'nat' : 'u32'}_${spec.op}`)}(${lhs}, ${rhs})`;
      }
      return `${ind}let __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}while (__rf_sp > 0) { __rf_sp -= 1; __res = ${foldExpr}; }\n${ind}return __res;\n`;
    }
    if (step !== null) {
      const fields = step.capturedExprs.map((ce, i) => `a${i}: ${tsExpr(ce)}, `).join('');
      const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
      return `${pushCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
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
      foldExpr = `${rtId(`${spec.binKind === 'natbin' ? 'nat' : 'u32'}_${spec.op}`)}(${lhs}, ${rhs})`;
    }
    return `${ind}let __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
  }
  return null;
}
