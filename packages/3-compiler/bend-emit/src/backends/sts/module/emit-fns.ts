// Per-function code emission (TCO, zero-mutation Acyclic TRMC, flat-array Right-Fold, and UInt32 hoisting) for STS/TS.
import {
  type Arm,
  children,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  id,
  isExhaustiveNatMatch,
  MAX_SAFE_NAT,
  NAT,
  type Stmt,
  type TcoCtx,
} from '../../../phases/ir.js';
import {
  expandStsInlineCall,
  initialFnVarBounds,
  type StsEmitCtx,
  stsTy,
  type StsUsedHelpers,
} from '../../../phases/sts-analysis.js';
import { stsExpr } from '../emit-expr.js';
import { stsStmt } from '../emit-stmt.js';
import { maxPathU32Coercions } from '../emit-stmt/match-adt.js';
import { stsTrmcBufSpec } from '../emit-stmt/trmc-steps.js';
import type { emitSts } from '../module.js';
type StsModuleMeta = Parameters<typeof emitSts>[1];
import type { StsPreparedModule } from './reachability.js';

function normalizeLoopU32Params(
  f: Fn,
  prep: StsPreparedModule,
): { readonly initLines: string; readonly knownVars: Set<string> } {
  let initLines = '';
  const knownVars = new Set<string>();
  for (const param of f.params) {
    const isU32Param = param.ty.k === 'u32' || (param.ty.k === 'nat' && prep.natRepr === 'u32');
    if (isU32Param && maxPathU32Coercions(f.body, param.name, prep.natRepr, prep.condRules) >= 1) {
      initLines += `  ${param.name} = ${param.name} >>> 0;\n`;
      knownVars.add(param.name);
    }
  }
  return { initLines, knownVars };
}

export function emitStsFunctions(prep: StsPreparedModule, meta: StsModuleMeta, usedHelpers: StsUsedHelpers): string {
  const isSts = meta.targetLabel === 'sts-module';
  const hasMem = isSts && (meta.scriptcMemoryContracts ?? true);
  const {
    natRepr,
    nullaryAdts,
    condRules,
    tagPredRules,
    nullaryEqRules,
    noThrowFns,
    steadyFns,
    u32RetFns,
    fnReturnMaxBounds,
    fnLoopVarBounds,
    emittedFns,
  } = prep;
  const tyCtx = { natRepr, isSts };
  const hoistedU32Ty = isSts ? 'UInt32' : 'number';

  let fnOut = '';
  for (const f of emittedFns) {
    const exp = meta.exportedNames.has(f.name) ? 'export ' : '';
    const isNoThrow = noThrowFns.has(f.name);
    const isSteady = steadyFns.has(f.name);
    const useSteady = isSts && meta.aspectsImport !== undefined && isSteady;
    const checkFreeDoc = isNoThrow ? '/** @checkfree */\n' : '';
    const rawRet = stsTy(f.ret, tyCtx);
    const innerRet = useSteady ? `Steady<${rawRet}>` : rawRet;
    const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${innerRet}>>` : innerRet;
    const paramsStr = f.params.map((x) => `${x.name}: ${stsTy(x.ty, tyCtx)}`).join(', ');
    const loopOverrides = fnLoopVarBounds.get(f.name);
    const varMaxBounds = initialFnVarBounds(f, loopOverrides);
    const mustReturnU32 = f.ret.k === 'u32' || (f.ret.k === 'nat' && natRepr === 'u32');

    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const isScalarAcc = f.additiveAcc !== undefined && (f.additiveAcc.ty.k === 'nat' || f.additiveAcc.ty.k === 'u32');
      if (f.additiveAcc !== undefined && isScalarAcc) {
        varMaxBounds.set(
          f.additiveAcc.name,
          f.additiveAcc.ty.k === 'u32' || natRepr === 'u32'
            ? 0xffffffff
            : (loopOverrides?.get(f.additiveAcc.name) ?? MAX_SAFE_NAT),
        );
      }
      const norm = normalizeLoopU32Params(f, prep);
      if (f.additiveAcc !== undefined && isScalarAcc && (f.additiveAcc.ty.k === 'u32' || natRepr === 'u32')) {
        norm.knownVars.add(f.additiveAcc.name);
      }
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      const tcoCtx: StsEmitCtx = {
        isSts,
        hasMemoryContracts: hasMem,
        natRepr,
        nullaryAdts,
        condRules,
        tagPredRules,
        nullaryEqRules,
        u32VarMap: new Map(),
        knownU32Vars: norm.knownVars,
        u32RetFns,
        mustReturnU32,
        varMaxBounds,
        fnReturnMaxBounds,
        letEnv: new Map(),
        used: usedHelpers,
      };
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let ${f.additiveAcc.name}: ${stsTy(f.additiveAcc.ty, tyCtx)} = ${
              f.additiveAcc.initExpr !== undefined
                ? stsExpr(f.additiveAcc.initExpr, tcoCtx)
                : f.additiveAcc.ty.k === 'u32'
                  ? (f.additiveAcc.init ?? 0) >>> 0
                  : (f.additiveAcc.init ?? 0)
            };\n`
          : '';
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${norm.initLines}${accDecl}  tail: for (;;) {\n${stsStmt(f.body, '    ', tco, tcoCtx)}  }\n}\n`;
      continue;
    }

    const varUses = new Map<string, number>();
    const countExpandedVarExpr = (e: Expr, weight: number): void => {
      const inlined = expandStsInlineCall(e, condRules);
      if (inlined !== null) {
        countExpandedVarExpr(inlined.cond, weight);
        countExpandedVarExpr(inlined.trueExpr, weight);
        countExpandedVarExpr(inlined.falseExpr, weight);
        return;
      }
      if (e.k === 'var') {
        varUses.set(e.n, (varUses.get(e.n) ?? 0) + weight);
        return;
      }
      const isInlineTernary =
        (e.k === 'natbin' && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) ||
        (e.k === 'u32bin' && (e.op === 'min' || e.op === 'max'));
      if (isInlineTernary) {
        countExpandedVarExpr(e.a, weight * 2);
        countExpandedVarExpr(e.b, weight * 2);
        return;
      }
      for (const ch of children(e)) countExpandedVarExpr(ch, weight);
    };
    const countExpandedVarStmt = (s: Stmt): void => {
      if (s.k === 'ret') countExpandedVarExpr(s.e, 1);
      else if (s.k === 'let') {
        countExpandedVarExpr(s.e, 1);
        countExpandedVarStmt(s.body);
      } else if (s.k === 'match') {
        varUses.set(s.scrut, (varUses.get(s.scrut) ?? 0) + 1);
        for (const a of s.arms) countExpandedVarStmt(a.body);
        if (s.dflt !== null) countExpandedVarStmt(s.dflt);
      }
    };
    countExpandedVarStmt(f.body);

    const u32VarMap = new Map<string, string>();
    const knownU32Vars = new Set<string>();
    let hoisted = '';
    for (const param of f.params) {
      if (
        (param.ty.k === 'u32' || (param.ty.k === 'nat' && natRepr === 'u32')) &&
        (varUses.get(param.name) ?? 0) >= 2
      ) {
        const alias = `__u_${param.name}`;
        u32VarMap.set(param.name, alias);
        knownU32Vars.add(alias);
        varMaxBounds.set(alias, 0xffffffff);
        hoisted += `  const ${alias}: ${hoistedU32Ty} = ${param.name} >>> 0;\n`;
      }
    }
    const fnCtx: StsEmitCtx = {
      isSts,
      hasMemoryContracts: hasMem,
      natRepr,
      nullaryAdts,
      condRules,
      tagPredRules,
      nullaryEqRules,
      u32VarMap,
      knownU32Vars,
      u32RetFns,
      mustReturnU32,
      varMaxBounds,
      fnReturnMaxBounds,
      letEnv: new Map(),
      used: usedHelpers,
    };

    let customBody: string | null = null;
    if (
      f.recursive &&
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'nat' &&
      f.ret.k === 'list' &&
      f.body.k === 'match' &&
      f.body.scrut === f.params[0].name &&
      isExhaustiveNatMatch(f.body)
    ) {
      const armMap = new Map<string, Arm>(f.body.arms.map((a) => [a.ctor, a]));
      const zArm = armMap.get('Zero')?.body;
      const sArm = armMap.get('Succ');
      const pb = sArm?.binds[0];
      if (
        zArm?.k === 'ret' &&
        zArm.e.k === 'nil' &&
        sArm?.body.k === 'ret' &&
        sArm.body.e.k === 'cons' &&
        pb !== undefined &&
        sArm.body.e.t.k === 'call' &&
        sArm.body.e.t.f === f.name &&
        sArm.body.e.t.args.length === 1 &&
        sArm.body.e.t.args[0]?.k === 'var' &&
        sArm.body.e.t.args[0].n === pb.n &&
        !exprReadsVar(sArm.body.e.h, pb.n) &&
        !exprCalls(sArm.body.e.h, f.name)
      ) {
        const nCode = fnCtx.u32VarMap.get(f.params[0].name) ?? f.params[0].name;
        const hCode = stsExpr(sArm.body.e.h, fnCtx);
        const idxTy = stsTy(NAT, tyCtx);
        customBody = `  let __acc: ${rawRet} = NIL;\n  for (let __i: ${idxTy} = 0; __i < ${nCode}; __i = (__i + 1)${natRepr === 'u32' ? ' >>> 0' : ''}) {\n    __acc = { $: "Con", head: ${hCode}, tail: __acc };\n  }\n  return __acc;\n`;
      }
    }

    if (customBody === null && f.trmc === true && f.ret.k === 'list') {
      const elTy = stsTy(f.ret.el, tyCtx);
      const norm = normalizeLoopU32Params(f, prep);
      const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map(), knownU32Vars: norm.knownVars };
      const trmcTco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy, trmcElIrTy: f.ret.el };
      const trmcDecls = isSts
        ? `${norm.initLines}  const __trmc_buf: ${stsTrmcBufSpec(f.ret.el, elTy, natRepr, nullaryAdts).arrElemTy}[] = [];\n`
        : `${norm.initLines}  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    } else if (customBody === null && f.recordTrmc !== undefined) {
      const norm = normalizeLoopU32Params(f, prep);
      const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map(), knownU32Vars: norm.knownVars };
      const trmcTco: TcoCtx = {
        name: f.name,
        params: f.params,
        recordTrmc: f.recordTrmc,
        recordRetTy: rawRet,
      };
      const trmcDecls = [
        norm.initLines,
        ...f.recordTrmc.listFields.map((lf) => {
          const elTy = stsTy(lf.elTy, tyCtx);
          if (isSts) {
            const bSpec = stsTrmcBufSpec(lf.elTy, elTy, natRepr, nullaryAdts);
            return `  const __trmc_buf_${lf.idx}: ${bSpec.arrElemTy}[] = [];\n`;
          }
          return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        }),
        ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: ${stsTy(af.ty, tyCtx)} = 0;\n`),
      ].join('');
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    } else if (customBody === null && f.optionTrmc !== undefined) {
      const elTy = stsTy(f.optionTrmc.elTy, tyCtx);
      const norm = normalizeLoopU32Params(f, prep);
      const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map(), knownU32Vars: norm.knownVars };
      const trmcTco: TcoCtx = {
        name: f.name,
        params: f.params,
        optionTrmc: f.optionTrmc,
        recordRetTy: rawRet,
      };
      const trmcDecls = isSts
        ? `${norm.initLines}  const __trmc_buf: ${stsTrmcBufSpec(f.optionTrmc.elTy, elTy, natRepr, nullaryAdts).arrElemTy}[] = [];\n`
        : `${norm.initLines}  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    } else if (customBody === null && f.rightFold !== undefined) {
      const norm = normalizeLoopU32Params(f, prep);
      const useScalarArrays =
        isSts &&
        f.rightFold.captured.length > 0 &&
        f.rightFold.captured.every((c) => c.ty.k === 'u32' || c.ty.k === 'nat' || c.ty.k === 'bool');
      const rfCtx: StsEmitCtx = {
        ...fnCtx,
        u32VarMap: new Map(),
        knownU32Vars: norm.knownVars,
        scalarRightFold: useScalarArrays,
      };
      const rfTco: TcoCtx = {
        name: f.name,
        params: f.params,
        rightFold: f.rightFold,
        recordRetTy: rawRet,
      };
      if (useScalarArrays) {
        const arrDecls = f.rightFold.captured
          .map((c, i) => {
            const elT =
              c.ty.k === 'u32' || (c.ty.k === 'nat' && natRepr === 'u32')
                ? 'Int32'
                : c.ty.k === 'bool'
                  ? 'boolean'
                  : 'number';
            return `  const __rf_${i}: ${elT}[] = [];\n`;
          })
          .join('');
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${norm.initLines}${arrDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      } else {
        const rfTyName = `__Rf_${id(f.name)}`;
        const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${stsTy(c.ty, tyCtx)}; `).join('');
        const rfBodyShape = `{ ${rfFields}readonly prev: ${rfTyName} | null }`;
        const rfTypeDecl = `type ${rfTyName} = ${hasMem ? `Acyclic<${rfBodyShape}>` : rfBodyShape};\n`;
        fnOut += `\n${rfTypeDecl}${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${norm.initLines}  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      }
    } else {
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${hoisted}${customBody ?? stsStmt(f.body, '  ', null, fnCtx)}}\n`;
    }
  }
  return fnOut;
}
