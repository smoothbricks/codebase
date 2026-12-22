// TypeScript expression, statement, and 48-bit Nat / U32 runtime helper emitters.
import { adtCtors, ctorInfoFor } from '../../phases/frontend.js';
import {
  type AdtTagPredRule,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../../phases/interproc-superopt.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  type Expr,
  id,
  type NatBinOp,
  type NatUnOp,
  type RecordTrmcSpec,
  refuse,
  rtId,
  scheduleIrTcoMoves,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tsRel,
  type Ty,
  tyName,
  type U32Op,
} from '../../phases/ir.js';
import {
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';

export function tsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'number';
    case 'u32':
      return 'number';
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${tsTy(t.el)}>`;
    case 'adt':
      return tyName(t);
  }
}

export type TsInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly zeroCtors?: Map<string, { readonly constName: string; readonly adtName: string; readonly ctorName: string }>;
  readonly constLists?: Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>;
};

export let activeTsRules: TsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

function tsClosedAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args.length === 0 ? e.ctor : null;
  return tsClosedListTail(e);
}

function tsClosedListTail(e: Expr): string | null {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (tsClosedAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

export function setActiveTsRules(rules: TsInlineRules): void {
  activeTsRules = rules;
}

export function tsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32bin':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32shift':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${tsExpr(e.a)})`;
    case 'booltonat':
      return `(${tsExpr(e.a)} ? 1 : 0)`;
    case 'cmp':
      return e.ty === 'u32'
        ? `(((${tsExpr(e.a)}) >>> 0) ${tsRel(e.op)} ((${tsExpr(e.b)}) >>> 0))`
        : `(${tsExpr(e.a)} ${tsRel(e.op)} ${tsExpr(e.b)})`;
    case 'append':
      return `${rtId('list_append')}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'nil':
      return 'NIL';
    case 'cons': {
      const hCode = tsExpr(e.h);
      const tCode = tsExpr(e.t);
      const rhs = `{ $: "Con", head: ${hCode}, tail: ${tCode} }`;
      if (activeTsRules.constLists !== undefined && tsClosedListTail(e) !== null) {
        const key = `${tsTy(e.el)}::${rhs}`;
        let entry = activeTsRules.constLists.get(key);
        if (entry === undefined) {
          entry = { constName: `__L${activeTsRules.constLists.size}`, elTy: e.el, rhs };
          activeTsRules.constLists.set(key, entry);
        }
        return entry.constName;
      }
      return rhs;
    }
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      if (info.fields.length === 0 && activeTsRules.zeroCtors !== undefined) {
        const an = tyName(e.ty);
        const key = `${an}::${e.ctor}`;
        let entry = activeTsRules.zeroCtors.get(key);
        if (entry === undefined) {
          entry = { constName: `__C_${an}_${id(e.ctor)}`, adtName: an, ctorName: e.ctor };
          activeTsRules.zeroCtors.set(key, entry);
        }
        return entry.constName;
      }
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${tsExpr(e.args[i] ?? refuse('missing field'))}`).join('')} } as const`;
    }
    case 'call': {
      const eqRule = activeTsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const op = eqRule.invert ? '!==' : '===';
          return `((${tsExpr(lhs)}).$ ${op} (${tsExpr(rhs)}).$)`;
        }
      }
      const tpRule = activeTsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const op = tpRule.invert ? '!==' : '===';
        return `((${tsExpr(e.args[0])}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
      }
      const exp = expandCondInlineCall(e, activeTsRules.conds);
      if (exp !== null) {
        const cCode = tsExpr(exp.cond);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${tsExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${tsExpr(exp.falseExpr)})`;
        }
      }
      return `${id(e.f)}(${e.args.map(tsExpr).join(', ')})`;
    }
  }
}

function tsEmitRecordTrmcStep(step: MatchedRecordTrmcStep, spec: RecordTrmcSpec, tco: TcoCtx, ind: string): string {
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

function tsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string): string {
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

export function tsStmt(s: Stmt, ind: string, tco: TcoCtx | null): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return tsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind);
  }
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${tsEmitSelfStepAssigns(s.e.args, tco, ind)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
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
      if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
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
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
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
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (tco.rfScalarPrefix !== undefined) {
          const prefix = tco.rfScalarPrefix;
          const rfTa = (k: string): string =>
            k === 'u32' ? 'Uint32Array' : k === 'bool' ? 'Uint8Array' : 'Float64Array';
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
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
          const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
          foldExpr = `${rtId(`${spec.binKind === 'natbin' ? 'nat' : 'u32'}_${spec.op}`)}(${lhs}, ${rhs})`;
        }
        return `${ind}let __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      return `${ind}return ${tsExpr(s.e)};\n`;
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          return `${ind}if (${tsExpr(s.e)}) {\n${tsStmt(tArm, `${ind}  `, tco)}${ind}} else {\n${tsStmt(fArm, `${ind}  `, tco)}${ind}}\n`;
        }
      }
      return `${ind}const ${s.n} = ${tsExpr(s.e)};\n${tsStmt(s.body, ind, tco)}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? tsStmt(a.body, ind2, tco)
          : s.dflt !== null
            ? tsStmt(s.dflt, ind2, tco)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succ = body(arm('Succ'), `${ind}  `);
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ) ? `${ind}  const ${pb.n} = ${s.scrut} - 1;\n` : '';
        return `${ind}if (${s.scrut} === 0) {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${s.scrut}) {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('TypeScript target does not support pattern matching directly on U32');
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}switch (${s.scrut}.$) {\n`;
      for (const c of iterCtors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        // a field the arm never reads is not bound: the emitted module compiles under noUnusedLocals
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n} = ${s.scrut}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      if (collapse !== null) {
        out += `${ind}  default: {\n${tsStmt(collapse.majorityStmt, `${ind}    `, tco)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

export function tsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, ex: string): string {
  let o = `${ex}function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `${ex}function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `${ex}function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `${ex}function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `${ex}function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${ex}function ${rtId('nat_prefix_xor')}(a: number): number { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('nat_sub')}(a: number, b: number): number { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 2 ** 48)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('nat_div')}(a: number, b: number): number { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('nat_mod')}(a: number, b: number): number { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${ex}function ${rtId('nat_min')}(a: number, b: number): number { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${ex}function ${rtId('nat_max')}(a: number, b: number): number { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('nat_bit_and')}(a: number, b: number): number { return Number(BigInt(a) & BigInt(b)); }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('nat_bit_or')}(a: number, b: number): number { return Number(BigInt(a) | BigInt(b)); }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('nat_bit_xor')}(a: number, b: number): number { return Number(BigInt(a) ^ BigInt(b)); }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = BigInt(a) << BigInt(b); if (r >= (1n << 48n)) throw new Error("Nat past 2^48"); return Number(r); }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('nat_shr')}(a: number, b: number): number { return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b)); }\n`;
  if (ops.has('pow'))
    o += `${ex}function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 2 ** 48)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 2 ** 48)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `${ex}function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('nat_popcount')}(a: number): number { let x = BigInt(a); let c = 0; while (x !== 0n) { x &= x - 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `${ex}function ${rtId('nat_ctz_z0')}(a: number): number { if (a === 0) return 0; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `${ex}function ${rtId('nat_ctz_z64')}(a: number): number { if (a === 0) return 64; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `${ex}function ${rtId('nat_bit_len')}(a: number): number { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('nat_log2')}(a: number): number { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

export function tsU32Helpers(ops: ReadonlySet<U32Op>, ex: string): string {
  let o = '';
  if (ops.has('add'))
    o += `${ex}function ${rtId('u32_add')}(a: number, b: number): number { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('u32_sub')}(a: number, b: number): number { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('u32_mul')}(a: number, b: number): number { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('u32_div')}(a: number, b: number): number { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('u32_mod')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('u32_bit_and')}(a: number, b: number): number { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('u32_bit_or')}(a: number, b: number): number { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('u32_bit_xor')}(a: number, b: number): number { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${ex}function ${rtId('u32_min')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${ex}function ${rtId('u32_max')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${ex}function ${rtId('u32_inc')}(a: number): number { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${ex}function ${rtId('u32_not')}(a: number): number { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${ex}function ${rtId('u32_shl1')}(a: number): number { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${ex}function ${rtId('u32_shr1')}(a: number): number { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('u32_shl')}(a: number, n: number): number { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('u32_shr')}(a: number, n: number): number { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${ex}function ${rtId('u32_to_nat')}(a: number): number { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${ex}function ${rtId('u32_from_nat')}(n: number): number { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('u32_popcount')}(a: number): number { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${ex}function ${rtId('u32_ctz')}(a: number): number { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('u32_log2')}(a: number): number { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}
