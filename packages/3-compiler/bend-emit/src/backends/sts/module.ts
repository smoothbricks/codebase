// Module driver and header/runtime assembly for --sts-module and --proven-kernel --ts-module.
import { simplifyLinearNatExpr } from '../../phases/canonical-superopt.js';
import { adtCtors } from '../../phases/frontend.js';
import {
  type AdtTagPredRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  type NullaryAdtEqRule,
} from '../../phases/interproc-superopt.js';
import {
  BEND_REVISION,
  children,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  id,
  isExhaustiveNatMatch,
  MAX_SAFE_NAT,
  NAT,
  type NatBinOp,
  type NatUnOp,
  type Program,
  rtId,
  type Stmt,
  type TcoCtx,
  type Ty,
  tyName,
  type U32Op,
} from '../../phases/ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../../phases/loop-superopt.js';
import { structuralNatTailOrPolyMulti, verifyMultiNatExprCandidate } from '../../phases/recurrence-superopt.js';
import {
  computeNoThrowFns,
  expandStsInlineCall,
  hoistStsTernaryOperands,
  initialFnVarBounds,
  inlineStsPureScalarFns,
  stsAmbientTypes,
  type StsCondInlineRule,
  type StsEmitCtx,
  stsNatHelpers,
  type StsNatRepr,
  stsTy,
  stsU32Helpers,
  type StsUsedHelpers,
} from '../../phases/sts-analysis.js';
import { stsExpr } from './emit-expr.js';
import { stsStmt } from './emit-stmt.js';

export function emitSts(
  p: Pick<Program, 'fns' | 'adts' | 'lists' | 'natOps' | 'u32Ops'>,
  meta: {
    readonly targetLabel: 'sts-module' | 'ts-module';
    readonly modelName: string;
    readonly emittedBy: string;
    readonly closureDigest: string;
    readonly provenLaws: readonly string[];
    readonly negativeChecks: readonly string[];
    readonly exportedNames: ReadonlySet<string>;
    readonly natRepr?: StsNatRepr;
    readonly scriptcTypesImport?: string;
    readonly aspectsImport?: string;
  },
): string {
  const natRepr: StsNatRepr = meta.natRepr ?? 'f64';
  const nullaryAdts = new Map<string, Map<string, number>>();
  if (natRepr === 'u32') {
    for (const a of p.adts) {
      const ctors = adtCtors(a);
      if (ctors.length > 0 && ctors.every((c) => c.fields.length === 0)) {
        const tagMap = new Map<string, number>();
        ctors.forEach((c, idx) => tagMap.set(c.name, idx));
        nullaryAdts.set(tyName(a), tagMap);
      }
    }
  }

  const preFoldMap = new Map(p.fns.map((fn) => [fn.name, fn]));
  const preFoldedFns = p.fns.map((f) => {
    const tailCand = structuralNatTailOrPolyMulti(f, true);
    if (tailCand !== undefined && verifyMultiNatExprCandidate(preFoldMap, f, tailCand)) {
      const simp = simplifyLinearNatExpr(tailCand);
      return {
        ...f,
        recursive: false,
        tailRecursive: false,
        additiveAcc: undefined,
        body: { k: 'ret' as const, e: simp },
      };
    }
    return f;
  });
  const preparedFns = inlineStsPureScalarFns(preFoldedFns);
  const tagPredRules: ReadonlyMap<string, AdtTagPredRule> = collectAdtTagPredRules(preparedFns);
  const nullaryEqRules: ReadonlyMap<string, NullaryAdtEqRule> = collectNullaryAdtEqRules(preparedFns, tagPredRules);
  const inlineBoolCalls = new Set<string>([...tagPredRules.keys(), ...nullaryEqRules.keys()]);
  let condRules: Map<string, StsCondInlineRule> = new Map();
  let noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules, inlineBoolCalls);
  condRules = collectCondInlineRules(preparedFns, (fn) => noThrowFns.has(fn.name));
  if (condRules.size > 0) {
    noThrowFns = computeNoThrowFns(preparedFns, natRepr, nullaryAdts, condRules, inlineBoolCalls);
  }

  const hoistedFns = preparedFns.map((f) => hoistStsTernaryOperands(f, condRules));
  const fnByName = new Map(hoistedFns.map((f) => [f.name, f]));
  const liveFnNames = new Set<string>();
  const reachQueue: string[] = [];
  for (const expName of meta.exportedNames) {
    if (fnByName.has(expName) && !liveFnNames.has(expName)) {
      liveFnNames.add(expName);
      reachQueue.push(expName);
    }
  }
  const markCallsInExpr = (e: Expr): void => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      markCallsInExpr(exp.cond);
      markCallsInExpr(exp.trueExpr);
      markCallsInExpr(exp.falseExpr);
      return;
    }
    if (e.k === 'call' && inlineBoolCalls.has(e.f)) {
      for (const ch of e.args) markCallsInExpr(ch);
      return;
    }
    if (e.k === 'call' && fnByName.has(e.f) && !liveFnNames.has(e.f)) {
      liveFnNames.add(e.f);
      reachQueue.push(e.f);
    }
    for (const ch of children(e)) markCallsInExpr(ch);
  };
  const markCallsInStmt = (s: Stmt, ownerFn: Fn): void => {
    if (ownerFn.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, ownerFn.name, ownerFn.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') markCallsInExpr(u.elem);
          else if (u.k === 'add') markCallsInExpr(u.delta);
        }
        for (const arg of step.selfArgs) markCallsInExpr(arg);
        return;
      }
    }
    if (s.k === 'ret') {
      if (ownerFn.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(s.e, ownerFn.name, ownerFn.optionTrmc);
        if (step !== null) {
          markCallsInExpr(step.elem);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      if (ownerFn.rightFold !== undefined) {
        const step = matchRightFoldStep(s.e, ownerFn.name, ownerFn.rightFold);
        if (step !== null) {
          if (
            ownerFn.rightFold.k === 'call' &&
            fnByName.has(ownerFn.rightFold.stepFn) &&
            !liveFnNames.has(ownerFn.rightFold.stepFn)
          ) {
            liveFnNames.add(ownerFn.rightFold.stepFn);
            reachQueue.push(ownerFn.rightFold.stepFn);
          }
          for (const ce of step.capturedExprs) markCallsInExpr(ce);
          for (const arg of step.selfArgs) markCallsInExpr(arg);
          return;
        }
      }
      markCallsInExpr(s.e);
    } else if (s.k === 'let') {
      markCallsInExpr(s.e);
      markCallsInStmt(s.body, ownerFn);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCallsInStmt(a.body, ownerFn);
      if (s.dflt !== null) markCallsInStmt(s.dflt, ownerFn);
    }
  };
  while (reachQueue.length > 0) {
    const nextName = reachQueue.pop();
    if (nextName === undefined) continue;
    const fn = fnByName.get(nextName);
    if (fn !== undefined) markCallsInStmt(fn.body, fn);
  }
  const emittedFns = hoistedFns.filter((f) => liveFnNames.has(f.name));

  const usedHelpers: StsUsedHelpers = {
    natOps: new Set<NatBinOp | NatUnOp>(),
    u32Ops: new Set<U32Op>(),
    div: false,
    divNz: false,
    mod: false,
    modNz: false,
    appendEls: new Map<string, Ty>(),
    usesMaxSafeNat: false,
    zeroCtorSingletons: new Map(),
    constListSingletons: new Map(),
  };
  const isSts = meta.targetLabel === 'sts-module';
  const tyCtx = { natRepr, isSts };
  const hoistedU32Ty = isSts ? 'UInt32' : 'number';

  let fnOut = '';
  for (const f of emittedFns) {
    const exp = meta.exportedNames.has(f.name) ? 'export ' : '';
    const isNoThrow = noThrowFns.has(f.name);
    const checkFreeDoc = isSts && isNoThrow ? '/** @checkfree */\n' : '';
    const rawRet = stsTy(f.ret, tyCtx);
    const retTy = isSts && isNoThrow ? `NoThrow<CheckFree<${rawRet}>>` : rawRet;
    const paramsStr = f.params.map((x) => `${x.name}: ${stsTy(x.ty, tyCtx)}`).join(', ');
    const varMaxBounds = initialFnVarBounds(f);
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const isScalarAcc = f.additiveAcc !== undefined && (f.additiveAcc.ty.k === 'nat' || f.additiveAcc.ty.k === 'u32');
      if (f.additiveAcc !== undefined && isScalarAcc) {
        varMaxBounds.set(
          f.additiveAcc.name,
          f.additiveAcc.ty.k === 'u32' || natRepr === 'u32' ? 0xffffffff : MAX_SAFE_NAT,
        );
      }
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      const tcoCtx: StsEmitCtx = {
        isSts,
        natRepr,
        nullaryAdts,
        condRules,
        tagPredRules,
        nullaryEqRules,
        u32VarMap: new Map(),
        knownU32Vars: new Set(
          f.additiveAcc !== undefined && isScalarAcc && (f.additiveAcc.ty.k === 'u32' || natRepr === 'u32')
            ? [f.additiveAcc.name]
            : [],
        ),
        varMaxBounds,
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
      fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${accDecl}  tail: for (;;) {\n${stsStmt(f.body, '    ', tco, tcoCtx)}  }\n}\n`;
    } else {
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
        natRepr,
        nullaryAdts,
        condRules,
        tagPredRules,
        nullaryEqRules,
        u32VarMap,
        knownU32Vars,
        varMaxBounds,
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
        const zArm = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
        const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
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
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.recordTrmc !== undefined) {
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          recordTrmc: f.recordTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = [
          ...f.recordTrmc.listFields.map((lf) => {
            const elTy = stsTy(lf.elTy, tyCtx);
            return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
          }),
          ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: ${stsTy(af.ty, tyCtx)} = 0;\n`),
        ].join('');
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.optionTrmc !== undefined) {
        const elTy = stsTy(f.optionTrmc.elTy, tyCtx);
        const trmcCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const trmcTco: TcoCtx = {
          name: f.name,
          params: f.params,
          optionTrmc: f.optionTrmc,
          recordRetTy: rawRet,
        };
        const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${trmcDecls}  tail: for (;;) {\n${stsStmt(f.body, '    ', trmcTco, trmcCtx)}  }\n}\n`;
      } else if (customBody === null && f.rightFold !== undefined) {
        const rfTyName = `__Rf_${id(f.name)}`;
        const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${stsTy(c.ty, tyCtx)}; `).join('');
        const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
        const rfCtx: StsEmitCtx = { ...fnCtx, u32VarMap: new Map() };
        const rfTco: TcoCtx = {
          name: f.name,
          params: f.params,
          rightFold: f.rightFold,
          recordRetTy: rawRet,
        };
        fnOut += `\n${rfTypeDecl}${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${stsStmt(f.body, '    ', rfTco, rfCtx)}  }\n}\n`;
      } else {
        fnOut += `\n${checkFreeDoc}${exp}function ${id(f.name)}(${paramsStr}): ${retTy} {\n${hoisted}${customBody ?? stsStmt(f.body, '  ', null, fnCtx)}}\n`;
      }
    }
  }

  const usesLists = p.lists.length > 0;
  let o = `// GENERATED by bend-emit (${meta.targetLabel}) from a checked Bend book. Do not edit.\n`;
  o += `// Model: ${meta.modelName}, checked by bend2 (${BEND_REVISION}) before emission.\n`;
  o += `// Closure digest (blake3): ${meta.closureDigest}\n`;
  o += `// Proven laws: ${meta.provenLaws.length > 0 ? meta.provenLaws.join(', ') : 'none'}\n`;
  o += `// Negative counterexample checks: ${meta.negativeChecks.length > 0 ? meta.negativeChecks.join(', ') : 'none'}\n`;
  o += `// ${meta.emittedBy}`;
  if (isSts) {
    o += stsAmbientTypes(meta.scriptcTypesImport ?? '@scriptc/types', meta.aspectsImport);
  }
  o += `export const BEND_MODEL_NAME: string = ${JSON.stringify(meta.modelName)};\n`;
  o += `export const BEND_CLOSURE_DIGEST: string = ${JSON.stringify(meta.closureDigest)};\n`;
  o += `export const BEND_PROVEN_LAWS: readonly string[] = [${meta.provenLaws.map((l) => JSON.stringify(l)).join(', ')}];\n`;
  o += `export const BEND_NEGATIVE_CHECKS: readonly string[] = [${meta.negativeChecks.map((n) => JSON.stringify(n)).join(', ')}];\n`;
  if (usedHelpers.usesMaxSafeNat) {
    o += `const MAX_SAFE_NAT: number = ${MAX_SAFE_NAT};\n`;
  }
  if (usesLists) {
    o +=
      'export type List<T> = { readonly $: "Nil" } | { readonly $: "Con"; readonly head: T; readonly tail: List<T> };\n';
    o += 'export const NIL: { readonly $: "Nil" } = { $: "Nil" };\n';
  }
  o += stsNatHelpers(usedHelpers.natOps, natRepr, isSts);
  o += stsU32Helpers(usedHelpers.u32Ops, natRepr, usedHelpers, isSts);
  for (const a of p.adts) {
    const an = tyName(a);
    const ctors = adtCtors(a);
    const nullaryMap = nullaryAdts.get(an);
    if (nullaryMap !== undefined) {
      const unionLits = ctors.map((_, idx) => String(idx)).join(' | ');
      const maxTag = ctors.length - 1;
      o += isSts
        ? `export type ${an} = (${unionLits}) & Int32 & BoundedInt<0, ${maxTag}>;\n`
        : `export type ${an} = ${unionLits};\n`;
      o += `export const ${an}: { ${ctors.map((c) => `readonly ${c.name}: ${an}`).join('; ')} } = { ${ctors.map((c, idx) => `${c.name}: ${idx} as ${an}`).join(', ')} };\n`;
    } else {
      o += `export type ${an} = ${ctors
        .map(
          (c) =>
            `{ readonly $: "${c.name}"${c.fields.map((f) => `; readonly ${f.name}: ${stsTy(f.ty, tyCtx)}`).join('')} }`,
        )
        .join(' | ')};\n`;
    }
  }
  if (usedHelpers.zeroCtorSingletons !== undefined) {
    for (const s of usedHelpers.zeroCtorSingletons.values()) {
      o += `const ${s.constName}: ${s.adtName} = { $: ${JSON.stringify(s.ctorName)} };\n`;
    }
  }
  if (usedHelpers.constListSingletons !== undefined) {
    for (const l of usedHelpers.constListSingletons.values()) {
      o += `const ${l.constName}: List<${stsTy(l.elTy, tyCtx)}> = ${l.rhs};\n`;
    }
  }
  if (usesLists) {
    for (const [elName, elTy] of usedHelpers.appendEls) {
      const elTs = stsTy(elTy, tyCtx);
      const cfApp = isSts ? '/** @checkfree */\n' : '';
      const appRet = isSts ? `NoThrow<CheckFree<List<${elTs}>>>` : `List<${elTs}>`;
      o += `${cfApp}function ${rtId(`list_append_${elName}`)}(a: List<${elTs}>, b: List<${elTs}>): ${appRet} { if (a.$ === "Nil") return b; const root: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: a.head, tail: b }; let last: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = root; let c: List<${elTs}> = a.tail; for (; c.$ === "Con"; c = c.tail) { const next: { $: "Con"; head: ${elTs}; tail: List<${elTs}> } = { $: "Con", head: c.head, tail: b }; last.tail = next; last = next; } return root; }\n`;
    }
  }
  o += fnOut;
  return o;
}
