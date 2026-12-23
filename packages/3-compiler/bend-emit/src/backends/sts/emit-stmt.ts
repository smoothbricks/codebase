// Statement, TCO, and TRMC loop code generator for STS/TS modules.
import { adtCtors } from '../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  type Expr,
  id,
  MAX_SAFE_NAT,
  NAT,
  type RecordTrmcSpec,
  refuse,
  rtId,
  scheduleIrTcoMoves,
  type Stmt,
  stmtReadsVar,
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
  canSingleCheckMonotoneF64,
  expandStsInlineCall,
  exprReadsVarName,
  isGuaranteedStsU32Expr,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  type StsEmitCtx,
  stsNatMaxBound,
  stsNatSubtreeMayOverflow,
  stsTy,
} from '../../phases/sts-analysis.js';
import { stsExpr, stsU32OperandWith } from './emit-expr.js';
import { stsUncheckedF64MonotoneExpr } from './u32-expr.js';

function stsEmitRecordTrmcStep(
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

function stsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string, ctx: StsEmitCtx): string {
  let out = '';
  for (const op of scheduleIrTcoMoves(tco.params, args)) {
    const p = op.param;
    if (op.k === 'direct') {
      out += `${ind}${p.name} = ${stsExpr(op.expr, ctx)};\n`;
    } else if (op.k === 'save_temp') {
      out += `${ind}const __t${op.slot}: ${stsTy(p.ty, ctx)} = ${stsExpr(op.expr, ctx)};\n`;
    } else {
      out += `${ind}${p.name} = __t${op.slot};\n`;
    }
  }
  return out;
}

export function stsStmt(s: Stmt, ind: string, tco: TcoCtx | null, ctx: StsEmitCtx): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return stsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, ctx);
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${stsEmitSelfStepAssigns(s.e.args, tco, ind, ctx)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const elTy = tco.trmcElTy;
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${stsExpr(s.e.h, ctx)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${stsEmitSelfStepAssigns(s.e.t.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const elTy = tco.trmcElTy;
          const loopCode = `${ind}for (let __c: List<${elTy}> = ${stsExpr(s.e.a, ctx)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
          return `${loopCode}${stsEmitSelfStepAssigns(s.e.b.args, tco, ind, ctx)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'nil') return `${ind}return __trmc_head;\n`;
        return `${ind}const __res: List<${tco.trmcElTy}> = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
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
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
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
        return `${ind}const __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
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
        return `${ind}let __res: ${tco.recordRetTy} = ${stsExpr(s.e, ctx)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      if (
        ctx.natRepr !== 'u32' &&
        stsNatSubtreeMayOverflow(s.e, ctx.varMaxBounds, ctx.condRules) &&
        canSingleCheckMonotoneF64(s.e, ctx.varMaxBounds, ctx.condRules)
      ) {
        ctx.used.usesMaxSafeNat = true;
        const rawCode = stsUncheckedF64MonotoneExpr(s.e, ctx, stsExpr);
        return `${ind}const __r: number = ${rawCode};\n${ind}if (!(__r <= MAX_SAFE_NAT)) throw new Error("Nat past 2^48");\n${ind}return __r;\n`;
      }
      return `${ind}return ${stsExpr(s.e, ctx)};\n`;
    }
    case 'let': {
      const nextKnown =
        (s.ty.k === 'u32' || (s.ty.k === 'nat' && ctx.natRepr === 'u32')) && isGuaranteedStsU32Expr(s.e, ctx)
          ? new Set([...ctx.knownU32Vars, s.n])
          : ctx.knownU32Vars;
      const nextBounds = new Map(ctx.varMaxBounds);
      if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
      else if (s.ty.k === 'nat') {
        nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, ctx.varMaxBounds, ctx.condRules)));
      }
      const inlinedLet = expandStsInlineCall(s.e, ctx.condRules);
      const isAtom = (x: Expr): boolean => x.k === 'var' || x.k === 'nat' || x.k === 'u32' || x.k === 'bool';
      const pureCondLet =
        inlinedLet !== null &&
        inlinedLet.cond.k === 'cmp' &&
        isAtom(inlinedLet.cond.a) &&
        isAtom(inlinedLet.cond.b) &&
        isAtom(inlinedLet.trueExpr) &&
        isAtom(inlinedLet.falseExpr);
      if (s.ty.k !== 'u32' && s.ty.k !== 'nat') nextBounds.delete(s.n);
      const nextLetEnv = new Map(ctx.letEnv);
      if (pureCondLet) nextLetEnv.set(s.n, s.e);
      else nextLetEnv.delete(s.n);
      const nextCondEnv = new Map<string, Expr>();
      for (const [k, expr] of ctx.boolCondEnv ?? []) {
        if (k !== s.n && !exprReadsVarName(expr, s.n)) nextCondEnv.set(k, expr);
      }
      if (s.ty.k === 'bool') nextCondEnv.set(s.n, s.e);
      const nextCtx: StsEmitCtx = {
        ...ctx,
        knownU32Vars: nextKnown,
        varMaxBounds: nextBounds,
        letEnv: nextLetEnv,
        boolCondEnv: nextCondEnv,
      };
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const condCode = stsExpr(s.e, ctx);
          const tCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, true, nextBounds, ctx.condRules),
          };
          const fCtx: StsEmitCtx = {
            ...nextCtx,
            varMaxBounds: refineStsBoundsForCond(s.e, false, nextBounds, ctx.condRules),
          };
          const tCode = stsStmt(tArm, `${ind}  `, tco, tCtx);
          const fCode = stsStmt(fArm, `${ind}  `, tco, fCtx);
          return `${ind}if (${condCode}) {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
        }
      }
      const bodyCode = stsStmt(s.body, ind, tco, nextCtx);
      if (pureCondLet && !new RegExp(`\\b${s.n}\\b`).test(bodyCode)) {
        return bodyCode;
      }
      const initCode = stsExpr(s.e, ctx);
      return `${ind}const ${s.n}: ${stsTy(s.ty, ctx)} = ${initCode};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const scrutExpr = ctx.u32VarMap.get(s.scrut) ?? s.scrut;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const bodyWith = (a: Arm | undefined, ind2: string, armCtx: StsEmitCtx): string =>
        a !== undefined
          ? stsStmt(a.body, ind2, tco, armCtx)
          : s.dflt !== null
            ? stsStmt(s.dflt, ind2, tco, armCtx)
            : `${ind2}throw new Error("unreachable");\n`;
      const body = (a: Arm | undefined, ind2: string): string => bodyWith(a, ind2, ctx);
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const zCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', ctx.varMaxBounds),
        };
        const sCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForNatMatch(s.scrut, pb?.n, 'Succ', ctx.varMaxBounds),
        };
        const succ = bodyWith(arm('Succ'), `${ind}  `, sCtx);
        const predInit =
          ctx.natRepr === 'u32'
            ? ctx.u32VarMap.has(s.scrut) || ctx.knownU32Vars.has(s.scrut)
              ? `(${scrutExpr} - 1) >>> 0`
              : `((${scrutExpr} >>> 0) - 1) >>> 0`
            : `${scrutExpr} - 1`;
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ)
            ? `${ind}  const ${pb.n}: ${stsTy(NAT, ctx)} = ${predInit};\n`
            : '';
        return `${ind}if (${scrutExpr} === 0) {\n${bodyWith(arm('Zero'), `${ind}  `, zCtx)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool') {
        const condExpr = ctx.boolCondEnv?.get(s.scrut);
        const tCtx: StsEmitCtx =
          condExpr !== undefined
            ? { ...ctx, varMaxBounds: refineStsBoundsForCond(condExpr, true, ctx.varMaxBounds, ctx.condRules) }
            : ctx;
        const fCtx: StsEmitCtx =
          condExpr !== undefined
            ? { ...ctx, varMaxBounds: refineStsBoundsForCond(condExpr, false, ctx.varMaxBounds, ctx.condRules) }
            : ctx;
        return `${ind}if (${scrutExpr}) {\n${bodyWith(arm('True'), `${ind}  `, tCtx)}${ind}} else {\n${bodyWith(arm('False'), `${ind}  `, fCtx)}${ind}}\n`;
      }
      if (t.k === 'u32') return refuse('STS target does not support pattern matching directly on U32');
      if (t.k === 'adt') {
        const nullaryMap = ctx.nullaryAdts.get(tyName(t));
        if (nullaryMap !== undefined) {
          const ctors = adtCtors(t);
          const collapse = analyzeAdtMatchCollapse(s, ctors);
          let out = `${ind}switch (${scrutExpr}) {\n`;
          if (collapse !== null) {
            for (const c of collapse.explicitCtors) {
              const tag = nullaryMap.get(c.name) ?? 0;
              out += `${ind}  case ${tag}: {\n${body(arm(c.name), `${ind}    `)}${ind}  }\n`;
            }
            out += `${ind}  default: {\n${stsStmt(collapse.majorityStmt, `${ind}    `, tco, ctx)}${ind}  }\n`;
            return `${out}${ind}}\n`;
          }
          ctors.forEach((c, ci) => {
            const tag = nullaryMap.get(c.name) ?? 0;
            const label = ci === ctors.length - 1 ? 'default' : `case ${tag}`;
            out += `${ind}  ${label}: {\n${body(arm(c.name), `${ind}    `)}${ind}  }\n`;
          });
          return `${out}${ind}}\n`;
        }
      }
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const [onlyCtor] = ctors;
      if (ctors.length === 1 && onlyCtor !== undefined) {
        const c = onlyCtor;
        const a = arm(c.name);
        const arms = body(a, ind);
        let out = '';
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        return `${out}${arms}`;
      }
      const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}switch (${scrutExpr}.$) {\n`;
      for (const c of iterCtors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n}: ${stsTy(b.ty, ctx)} = ${scrutExpr}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      if (collapse !== null) {
        out += `${ind}  default: {\n${stsStmt(collapse.majorityStmt, `${ind}    `, tco, ctx)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}
