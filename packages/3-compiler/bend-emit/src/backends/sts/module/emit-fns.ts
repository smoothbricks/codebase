// Per-function code emission (TCO, Acyclic TRMC, Int32 bounded accumulators, NonZero returns, and demand pruning) for STS/TS.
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
  initialFnVarMinBounds,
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
    constReplicateRules,
    nonEmptyListPosFns,
    exactListLenFns,
    noThrowFns,
    steadyFns,
    u32RetFns,
    fnReturnMaxBounds,
    fnReturnMinBounds,
    fnLoopVarBounds,
    fnLoopVarMinBounds,
    emittedFns,
  } = prep;
  const tyCtx = { natRepr, isSts };
  const hoistedU32Ty = isSts ? 'UInt32' : 'number';

  const renderOneFn = (f: Fn): string => {
    const isExported = meta.exportedNames.has(f.name);
    const exp = isExported ? 'export ' : '';
    const fnIdent = id(f.name);
    const isNoThrow = noThrowFns.has(f.name);
    const isSteady = steadyFns.has(f.name);
    const hasAspects = isSts && meta.aspectsImport !== undefined;
    const useSteady = hasAspects && isSteady;
    const isScalarRet = f.ret.k === 'nat' || f.ret.k === 'u32';
    const retMinB = fnReturnMinBounds.get(f.name) ?? 0;
    const retMaxB = fnReturnMaxBounds.get(f.name);
    const mustReturnNonZero = hasAspects && isScalarRet && retMinB >= 1;
    const mustReturnBoundedInt =
      hasAspects &&
      isScalarRet &&
      retMaxB !== undefined &&
      Number.isSafeInteger(retMaxB) &&
      retMaxB >= 0 &&
      retMaxB <= 0x7fffffff &&
      retMinB >= 0 &&
      retMinB <= retMaxB;
    const returnAspectSuffix =
      (mustReturnNonZero ? ' & NonZero' : '') + (mustReturnBoundedInt ? ` & BoundedInt<${retMinB}, ${retMaxB}>` : '');
    const checkFreeDoc = isNoThrow ? '/** @checkfree */\n' : '';
    const baseRet = stsTy(f.ret, tyCtx);
    const rawRet = `${baseRet}${returnAspectSuffix}`;
    const innerRet = useSteady ? `Steady<${rawRet}>` : rawRet;
    const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${innerRet}>>` : innerRet;
    const paramsStr = f.params.map((x) => `${x.name}: ${stsTy(x.ty, tyCtx)}`).join(', ');
    const loopOverrides = fnLoopVarBounds.get(f.name);
    const loopMinOverrides = fnLoopVarMinBounds.get(f.name);
    const varMaxBounds = initialFnVarBounds(f, loopOverrides);
    const varMinBounds = initialFnVarMinBounds(f, loopMinOverrides);
    const mustReturnU32 = f.ret.k === 'u32' || (f.ret.k === 'nat' && natRepr === 'u32');

    const sharedCtxBase = {
      isSts,
      hasMemoryContracts: hasMem,
      natRepr,
      nullaryAdts,
      condRules,
      tagPredRules,
      nullaryEqRules,
      constReplicateRules,
      nonEmptyListPosFns,
      exactListLenFns,
      noThrowFns,
      u32RetFns,
      mustReturnU32,
      mustReturnNonZero,
      returnAspectSuffix,
      fnReturnMaxBounds,
      fnReturnMinBounds,
      used: usedHelpers,
    };

    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const isScalarAcc = f.additiveAcc !== undefined && (f.additiveAcc.ty.k === 'nat' || f.additiveAcc.ty.k === 'u32');
      const int32LocalVars = new Set<string>();
      let paramUnboxDecls = '';
      const tcoParamsStr = f.params
        .map((p) => {
          if (
            !isExported &&
            isSts &&
            natRepr !== 'u32' &&
            p.ty.k === 'nat' &&
            (varMaxBounds.get(p.name) ?? MAX_SAFE_NAT) <= 0x7fffffff
          ) {
            int32LocalVars.add(p.name);
            paramUnboxDecls += `  let ${p.name}: Int32 = (__in_${p.name} | 0);\n`;
            return `__in_${p.name}: ${stsTy(p.ty, tyCtx)}`;
          }
          return `${p.name}: ${stsTy(p.ty, tyCtx)}`;
        })
        .join(', ');
      if (f.additiveAcc !== undefined && isScalarAcc) {
        const accBound =
          f.additiveAcc.ty.k === 'u32' || natRepr === 'u32'
            ? 0xffffffff
            : (loopOverrides?.get(f.additiveAcc.name) ?? MAX_SAFE_NAT);
        varMaxBounds.set(f.additiveAcc.name, accBound);
        if (isSts && natRepr !== 'u32' && f.additiveAcc.ty.k === 'nat' && accBound <= 0x7fffffff) {
          int32LocalVars.add(f.additiveAcc.name);
        }
      }
      const norm = normalizeLoopU32Params(f, prep);
      if (f.additiveAcc !== undefined && isScalarAcc && (f.additiveAcc.ty.k === 'u32' || natRepr === 'u32')) {
        norm.knownVars.add(f.additiveAcc.name);
      }
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      const tcoCtx: StsEmitCtx = {
        ...sharedCtxBase,
        u32VarMap: new Map(),
        knownU32Vars: norm.knownVars,
        int32LocalVars,
        varMaxBounds,
        varMinBounds,
        letEnv: new Map(),
      };
      let accDecl = '';
      if (f.additiveAcc !== undefined) {
        const useI32 = int32LocalVars.has(f.additiveAcc.name);
        const accTy = useI32 ? 'Int32' : stsTy(f.additiveAcc.ty, tyCtx);
        const rawInit =
          f.additiveAcc.initExpr !== undefined
            ? stsExpr(f.additiveAcc.initExpr, tcoCtx)
            : String(f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0));
        const accInit = useI32 ? `(${rawInit} | 0)` : rawInit;
        accDecl = `  let ${f.additiveAcc.name}: ${accTy} = ${accInit};\n`;
      }
      return `\n${checkFreeDoc}${exp}function ${fnIdent}(${tcoParamsStr}): ${retTy} {\n${norm.initLines}${paramUnboxDecls}${accDecl}  tail: for (;;) {\n${stsStmt(f.body, '    ', tco, tcoCtx)}  }\n}\n`;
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
    const hoistedAliases: { readonly alias: string; readonly decl: string }[] = [];
    for (const param of f.params) {
      if (
        (param.ty.k === 'u32' || (param.ty.k === 'nat' && natRepr === 'u32')) &&
        (varUses.get(param.name) ?? 0) >= 2
      ) {
        const alias = `__u_${param.name}`;
        u32VarMap.set(param.name, alias);
        knownU32Vars.add(alias);
        varMaxBounds.set(alias, 0xffffffff);
        const pMin = varMinBounds.get(param.name);
        if (pMin !== undefined) varMinBounds.set(alias, pMin);
        hoistedAliases.push({ alias, decl: `  const ${alias}: ${hoistedU32Ty} = ${param.name} >>> 0;\n` });
      }
    }
    const fnCtx: StsEmitCtx = {
      ...sharedCtxBase,
      u32VarMap,
      knownU32Vars,
      varMaxBounds,
      varMinBounds,
      letEnv: new Map(),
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
        const paramName = f.params[0].name;
        const nCode = fnCtx.u32VarMap.get(paramName) ?? paramName;
        const hCode = stsExpr(sArm.body.e.h, fnCtx);
        const useI32Idx = isSts && natRepr !== 'u32' && (varMaxBounds.get(paramName) ?? MAX_SAFE_NAT) <= 0x7fffffff;
        const idxTy = useI32Idx ? 'Int32' : stsTy(NAT, tyCtx);
        const stepExpr = useI32Idx ? '(__i + 1) | 0' : natRepr === 'u32' ? '(__i + 1) >>> 0' : '__i + 1';
        customBody = `  let __acc: ${baseRet} = NIL;\n  for (let __i: ${idxTy} = 0; __i < ${nCode}; __i = ${stepExpr}) {\n    __acc = { $: "Con", head: ${hCode}, tail: __acc };\n  }\n  return __acc;\n`;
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
      return `\n${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    }
    if (customBody === null && f.recordTrmc !== undefined) {
      const norm = normalizeLoopU32Params(f, prep);
      const int32LocalVars = new Set<string>();
      for (const af of f.recordTrmc.addFields) {
        const afVar = `__trmc_a_${af.idx}`;
        if (
          isSts &&
          natRepr !== 'u32' &&
          af.scalarKind === 'nat' &&
          (varMaxBounds.get(afVar) ?? MAX_SAFE_NAT) <= 0x7fffffff
        ) {
          int32LocalVars.add(afVar);
        }
      }
      const trmcCtx: StsEmitCtx = {
        ...fnCtx,
        u32VarMap: new Map(),
        knownU32Vars: norm.knownVars,
        int32LocalVars,
      };
      const trmcTco: TcoCtx = {
        name: f.name,
        params: f.params,
        recordTrmc: f.recordTrmc,
        recordRetTy: baseRet,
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
        ...f.recordTrmc.addFields.map((af) => {
          const afVar = `__trmc_a_${af.idx}`;
          const afTy = int32LocalVars.has(afVar) ? 'Int32' : stsTy(af.ty, tyCtx);
          return `  let ${afVar}: ${afTy} = 0;\n`;
        }),
      ].join('');
      return `\n${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    }
    if (customBody === null && f.optionTrmc !== undefined) {
      const elTy = stsTy(f.optionTrmc.elTy, tyCtx);
      const norm = normalizeLoopU32Params(f, prep);
      const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map(), knownU32Vars: norm.knownVars };
      const trmcTco: TcoCtx = {
        name: f.name,
        params: f.params,
        optionTrmc: f.optionTrmc,
        recordRetTy: baseRet,
      };
      const trmcDecls = isSts
        ? `${norm.initLines}  const __trmc_buf: ${stsTrmcBufSpec(f.optionTrmc.elTy, elTy, natRepr, nullaryAdts).arrElemTy}[] = [];\n`
        : `${norm.initLines}  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      return `\n${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
    }
    if (customBody === null && f.rightFold !== undefined) {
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
        recordRetTy: baseRet,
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
        return `\n${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${norm.initLines}${arrDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      }
      const rfTyName = `__Rf_${fnIdent}`;
      const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${stsTy(c.ty, tyCtx)}; `).join('');
      const rfBodyShape = `{ ${rfFields}readonly prev: ${rfTyName} | null }`;
      const rfTypeDecl = `type ${rfTyName} = ${hasMem ? `Acyclic<${rfBodyShape}>` : rfBodyShape};\n`;
      return `\n${rfTypeDecl}${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${norm.initLines}  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
    }

    const bodyStr = customBody ?? stsStmt(f.body, '  ', null, fnCtx);
    const hoisted = hoistedAliases
      .filter((h) => new RegExp(`\\b${h.alias}\\b`).test(bodyStr))
      .map((h) => h.decl)
      .join('');
    return `\n${checkFreeDoc}${exp}function ${fnIdent}(${paramsStr}): ${retTy} {\n${hoisted}${bodyStr}}\n`;
  };

  const fnByName = new Map(emittedFns.map((f) => [f.name, f]));
  const callRegexByName = new Map(emittedFns.map((f) => [f.name, new RegExp(`\\b${id(f.name)}\\s*\\(`)]));
  const renderedByName = new Map<string, string>();
  const queue: string[] = [];
  for (const f of emittedFns) {
    if (meta.exportedNames.has(f.name)) queue.push(f.name);
  }
  while (queue.length > 0) {
    const curName = queue.pop();
    if (curName === undefined || renderedByName.has(curName)) continue;
    const fnObj = fnByName.get(curName);
    if (fnObj === undefined) continue;
    const code = renderOneFn(fnObj);
    renderedByName.set(curName, code);
    for (const cand of emittedFns) {
      if (!renderedByName.has(cand.name) && callRegexByName.get(cand.name)?.test(code) === true) {
        queue.push(cand.name);
      }
    }
  }
  return emittedFns
    .filter((f) => renderedByName.has(f.name))
    .map((f) => renderedByName.get(f.name) ?? '')
    .join('');
}
