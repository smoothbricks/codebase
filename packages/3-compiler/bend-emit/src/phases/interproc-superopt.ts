// Interprocedural Super-Optimization Phase: lazy Bool/Nat mux specialization, single-use continuation
// inlining, single-constructor record projection hoisting, and multi-backend conditional/tag rules.
import { cancelPredPlusOneInStmt, extractSingleLeafRecordChain, simplifyCanonicalFn } from './canonical-superopt.js';
import { adtCtors, collectTypes, computeRecursiveAdts } from './frontend.js';
import {
  type AdtTy,
  type Arm,
  BOOL,
  children,
  countRawVarUsesExpr,
  countVarReadsInStmt,
  type CtorInfo,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  isTotalPureExpr,
  NAT,
  nextTempUidForFn,
  type Param,
  type RecordFieldStepOp,
  type Stmt,
  stmtNodeCount,
  stmtReturnsSuccOfPredOrOrig,
  substAndAlphaStmt,
  substExpr,
  type Ty,
  tyName,
} from './ir.js';

function exprHasWork(e: Expr, fnsMap: ReadonlyMap<string, Fn>): boolean {
  if (e.k === 'cons' || e.k === 'ctor' || e.k === 'append') return true;
  if (e.k === 'call') {
    const callee = fnsMap.get(e.f);
    if (callee === undefined || callee.recursive) return true;
    const isScalar = callee.ret.k === 'nat' || callee.ret.k === 'u32' || callee.ret.k === 'bool';
    if (!isScalar || stmtNodeCount(callee.body) > 5) return true;
    return e.args.some((a) => exprHasWork(a, fnsMap));
  }
  return children(e).some((c) => exprHasWork(c, fnsMap));
}

type BoolDecisionTree =
  | { readonly k: 'leaf'; readonly e: Expr }
  | {
      readonly k: 'branch';
      readonly scrutIdx: number;
      readonly tNode: BoolDecisionTree;
      readonly fNode: BoolDecisionTree;
    };

function parseBoolDecisionTree(callee: Fn, s: Stmt): BoolDecisionTree | null {
  if (s.k === 'ret') return { k: 'leaf', e: s.e };
  if (s.k !== 'match' || !isExhaustiveBoolMatch(s)) return null;
  const scrutIdx = callee.params.findIndex((p) => p.ty.k === 'bool' && p.name === s.scrut);
  if (scrutIdx < 0) return null;
  const rawT = s.arms.find((a) => a.ctor === 'True')?.body;
  const rawF = s.arms.find((a) => a.ctor === 'False')?.body;
  if (rawT === undefined || rawF === undefined) return null;
  const tNode = parseBoolDecisionTree(callee, rawT);
  const fNode = parseBoolDecisionTree(callee, rawF);
  if (tNode === null || fNode === null) return null;
  return { k: 'branch', scrutIdx, tNode, fNode };
}

function treeReadsParamOnEveryPath(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
  if (node.k === 'leaf') return countRawVarUsesExpr(node.e, paramName) > 0;
  if (node.scrutIdx === paramIdx) return true;
  return (
    treeReadsParamOnEveryPath(node.tNode, paramName, paramIdx) &&
    treeReadsParamOnEveryPath(node.fNode, paramName, paramIdx)
  );
}

function treeMaxParamReadsOnAnyPath(node: BoolDecisionTree, paramName: string, paramIdx: number): number {
  if (node.k === 'leaf') return countRawVarUsesExpr(node.e, paramName);
  const here = node.scrutIdx === paramIdx ? 1 : 0;
  return (
    here +
    Math.max(
      treeMaxParamReadsOnAnyPath(node.tNode, paramName, paramIdx),
      treeMaxParamReadsOnAnyPath(node.fNode, paramName, paramIdx),
    )
  );
}

function treeExposesTrmcOnParam(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
  if (node.k === 'branch') {
    if (node.scrutIdx === paramIdx) return false;
    return (
      treeExposesTrmcOnParam(node.tNode, paramName, paramIdx) && treeExposesTrmcOnParam(node.fNode, paramName, paramIdx)
    );
  }
  const uses = countRawVarUsesExpr(node.e, paramName);
  if (uses === 0) return true;
  if (uses > 1) return false;
  if (node.e.k === 'var' && node.e.n === paramName) return true;
  if (
    node.e.k === 'cons' &&
    countRawVarUsesExpr(node.e.h, paramName) === 0 &&
    node.e.t.k === 'var' &&
    node.e.t.n === paramName
  ) {
    return true;
  }
  return (
    node.e.k === 'append' &&
    countRawVarUsesExpr(node.e.a, paramName) === 0 &&
    node.e.b.k === 'var' &&
    node.e.b.n === paramName
  );
}

export type RecordProjectionInfo = {
  readonly adtName: string;
  readonly ctor: string;
  readonly fieldIdx: number;
};

export function detectRecordProjections(fns: ReadonlyMap<string, Fn>): Map<string, RecordProjectionInfo> {
  const out = new Map<string, RecordProjectionInfo>();
  for (const fn of fns.values()) {
    const p0 = fn.params[0];
    if (fn.recursive || fn.params.length !== 1 || p0 === undefined || p0.ty.k !== 'adt') continue;
    const adtN = tyName(p0.ty);
    const ctors = adtCtors(p0.ty);
    const onlyCtor = ctors[0];
    if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) continue;
    if (onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)) continue;
    if (fn.body.k !== 'match' || fn.body.scrut !== p0.name || fn.body.dflt !== null || fn.body.arms.length !== 1) {
      continue;
    }
    const arm = fn.body.arms[0];
    if (
      arm === undefined ||
      arm.ctor !== onlyCtor.name ||
      arm.binds.length !== onlyCtor.fields.length ||
      arm.body.k !== 'ret' ||
      arm.body.e.k !== 'var'
    ) {
      continue;
    }
    const retVar = arm.body.e.n;
    const fieldIdx = arm.binds.findIndex((b) => b.n === retVar);
    if (fieldIdx >= 0) {
      out.set(fn.name, { adtName: adtN, ctor: onlyCtor.name, fieldIdx });
    }
  }
  return out;
}

export function extractCtorFieldStepUpdates(
  ctorExpr: Expr,
  expectedAdt: AdtTy,
  isFieldRef: (e: Expr, fieldIdx: number) => boolean,
  forbidInPayload: (e: Expr) => boolean,
): RecordFieldStepOp[] | null {
  const adtN = tyName(expectedAdt);
  const ctors = adtCtors(expectedAdt);
  const onlyCtor = ctors[0];
  if (
    ctors.length !== 1 ||
    onlyCtor === undefined ||
    onlyCtor.fields[0] === undefined ||
    onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)
  ) {
    return null;
  }
  if (
    ctorExpr.k !== 'ctor' ||
    tyName(ctorExpr.ty) !== adtN ||
    ctorExpr.ctor !== onlyCtor.name ||
    ctorExpr.args.length !== onlyCtor.fields.length
  ) {
    return null;
  }
  const updates: RecordFieldStepOp[] = [];
  for (let i = 0; i < onlyCtor.fields.length; i++) {
    const fe = ctorExpr.args[i];
    const fi = onlyCtor.fields[i];
    if (fe === undefined || fi === undefined) return null;
    if (isFieldRef(fe, i)) {
      updates.push({ k: 'id' });
      continue;
    }
    if (fi.ty.k === 'list' && fe.k === 'cons' && isFieldRef(fe.t, i) && !forbidInPayload(fe.h)) {
      updates.push({ k: 'cons', elem: fe.h });
      continue;
    }
    if (fi.ty.k === 'nat' || fi.ty.k === 'u32') {
      const sk = fi.ty.k;
      const addK = sk === 'nat' ? 'natbin' : 'u32bin';
      if (fe.k === addK && fe.op === 'add') {
        if (isFieldRef(fe.a, i) && !forbidInPayload(fe.b)) {
          updates.push({ k: 'add', delta: fe.b, scalarKind: sk });
          continue;
        }
        if (isFieldRef(fe.b, i) && !forbidInPayload(fe.a)) {
          updates.push({ k: 'add', delta: fe.a, scalarKind: sk });
          continue;
        }
      }
    }
    return null;
  }
  return updates;
}

function treeExposesRecordTrmcOnParam(
  node: BoolDecisionTree,
  paramName: string,
  paramIdx: number,
  retAdt: AdtTy,
  projs: ReadonlyMap<string, RecordProjectionInfo>,
): { readonly ok: boolean; readonly sawMod: boolean } {
  if (node.k === 'branch') {
    if (node.scrutIdx === paramIdx) return { ok: false, sawMod: false };
    const tRes = treeExposesRecordTrmcOnParam(node.tNode, paramName, paramIdx, retAdt, projs);
    if (!tRes.ok) return { ok: false, sawMod: false };
    const fRes = treeExposesRecordTrmcOnParam(node.fNode, paramName, paramIdx, retAdt, projs);
    if (!fRes.ok) return { ok: false, sawMod: false };
    return { ok: true, sawMod: tRes.sawMod || fRes.sawMod };
  }
  const uses = countRawVarUsesExpr(node.e, paramName);
  if (uses === 0) return { ok: true, sawMod: false };
  if (node.e.k === 'var' && node.e.n === paramName) return { ok: true, sawMod: false };
  const adtN = tyName(retAdt);
  const updates = extractCtorFieldStepUpdates(
    node.e,
    retAdt,
    (x, fieldIdx) => {
      if (x.k !== 'call' || x.args.length !== 1) return false;
      const pInfo = projs.get(x.f);
      return (
        pInfo !== undefined &&
        pInfo.adtName === adtN &&
        pInfo.fieldIdx === fieldIdx &&
        x.args[0]?.k === 'var' &&
        x.args[0].n === paramName
      );
    },
    (payload) => countRawVarUsesExpr(payload, paramName) > 0,
  );
  if (updates === null) return { ok: false, sawMod: false };
  return { ok: true, sawMod: updates.some((u) => u.k !== 'id') };
}

export function inlineLazyBoolMuxCalls(
  fnsMap: ReadonlyMap<string, Fn>,
  recordProjs: ReadonlyMap<string, RecordProjectionInfo>,
  f: Fn,
): Fn {
  const uid = { n: nextTempUidForFn(f) };
  const expandStmt = (s: Stmt, depth: number): Stmt => {
    if (depth > 4) return s;
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let':
        return { ...s, body: expandStmt(s.body, depth) };
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: expandStmt(a.body, depth) })),
          dflt: s.dflt !== null ? expandStmt(s.dflt, depth) : null,
        };
      case 'ret': {
        const callExpr = s.e;
        if (callExpr.k !== 'call' || callExpr.f === f.name) return s;
        const callArgs = callExpr.args;
        const callee = fnsMap.get(callExpr.f);
        if (callee === undefined || callee.recursive || callee.params.length !== callArgs.length) return s;
        if (stmtNodeCount(callee.body) > 40) return s;

        const tree = parseBoolDecisionTree(callee, callee.body);
        if (tree !== null && tree.k === 'branch') {
          const avoidsEagerWork =
            stmtNodeCount(callee.body) <= 24 &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined) return false;
              return (
                treeMaxParamReadsOnAnyPath(tree, p.name, idx) > 0 &&
                !treeReadsParamOnEveryPath(tree, p.name, idx) &&
                exprHasWork(arg, fnsMap)
              );
            });
          const exposesListTrmc =
            f.recursive &&
            f.ret.k === 'list' &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              return (
                treeMaxParamReadsOnAnyPath(tree, p.name, idx) > 0 &&
                treeExposesTrmcOnParam(tree, p.name, idx) &&
                callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          const fRetAdt = f.ret.k === 'adt' ? f.ret : null;
          const exposesRecordTrmc =
            f.recursive &&
            fRetAdt !== null &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              const checkRes = treeExposesRecordTrmcOnParam(tree, p.name, idx, fRetAdt, recordProjs);
              return (
                checkRes.ok && checkRes.sawMod && callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          const treeExposesRightFoldOnParam = (
            node: BoolDecisionTree,
            paramName: string,
            paramIdx: number,
          ): { readonly ok: boolean; readonly sawId: boolean; readonly sawStep: boolean } => {
            if (node.k === 'branch') {
              if (node.scrutIdx === paramIdx) return { ok: false, sawId: false, sawStep: false };
              const tR = treeExposesRightFoldOnParam(node.tNode, paramName, paramIdx);
              if (!tR.ok) return { ok: false, sawId: false, sawStep: false };
              const fR = treeExposesRightFoldOnParam(node.fNode, paramName, paramIdx);
              if (!fR.ok) return { ok: false, sawId: false, sawStep: false };
              return { ok: true, sawId: tR.sawId || fR.sawId, sawStep: tR.sawStep || fR.sawStep };
            }
            const uses = countRawVarUsesExpr(node.e, paramName);
            if (uses === 0) return { ok: true, sawId: false, sawStep: false };
            if (uses !== 1) return { ok: false, sawId: false, sawStep: false };
            if (node.e.k === 'var' && node.e.n === paramName) {
              return { ok: true, sawId: true, sawStep: false };
            }
            if (node.e.k === 'call') {
              const hitIdx = node.e.args.findIndex((a) => countRawVarUsesExpr(a, paramName) > 0);
              const hitArg = hitIdx >= 0 ? node.e.args[hitIdx] : undefined;
              if (hitArg !== undefined && hitArg.k === 'var' && hitArg.n === paramName) {
                return { ok: true, sawId: false, sawStep: true };
              }
            }
            if (node.e.k === 'natbin' || node.e.k === 'u32bin') {
              const aIsVar = node.e.a.k === 'var' && node.e.a.n === paramName;
              const bIsVar = node.e.b.k === 'var' && node.e.b.n === paramName;
              if (aIsVar || bIsVar) return { ok: true, sawId: false, sawStep: true };
            }
            return { ok: false, sawId: false, sawStep: false };
          };
          const exposesRightFold =
            f.recursive &&
            callArgs.some((arg, idx) => {
              const p = callee.params[idx];
              if (p === undefined || arg.k !== 'call' || arg.f !== f.name) return false;
              if (arg.args.some((a) => exprCalls(a, f.name))) return false;
              const rf = treeExposesRightFoldOnParam(tree, p.name, idx);
              return (
                rf.ok && rf.sawId && rf.sawStep && callArgs.every((other, j) => j === idx || !exprCalls(other, f.name))
              );
            });
          if (!avoidsEagerWork && !exposesListTrmc && !exposesRecordTrmc && !exposesRightFold) return s;

          const preLets: { n: string; ty: Ty; e: Expr }[] = [];
          const baseSubst = new Map<string, Expr>();
          callee.params.forEach((param, idx) => {
            const arg = callArgs[idx];
            if (arg === undefined) return;
            const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
            if (isCheap) {
              baseSubst.set(param.name, arg);
            } else if (
              !(f.recursive && arg.k === 'call' && arg.f === f.name) &&
              treeReadsParamOnEveryPath(tree, param.name, idx) &&
              treeMaxParamReadsOnAnyPath(tree, param.name, idx) > 1
            ) {
              const v = `__ma_${uid.n++}`;
              preLets.push({ n: v, ty: param.ty, e: arg });
              baseSubst.set(param.name, { k: 'var', n: v, ty: param.ty });
            }
          });

          const buildNode = (node: BoolDecisionTree, subst: ReadonlyMap<string, Expr>): Stmt => {
            if (node.k === 'leaf') {
              const leafLets: { n: string; ty: Ty; e: Expr }[] = [];
              const leafSubst = new Map(subst);
              callee.params.forEach((param, idx) => {
                if (leafSubst.has(param.name)) return;
                const arg = callArgs[idx];
                if (arg === undefined) return;
                const uses = countRawVarUsesExpr(node.e, param.name);
                if (uses === 1) {
                  leafSubst.set(param.name, arg);
                } else if (uses > 1) {
                  const v = `__ml_${uid.n++}`;
                  leafLets.push({ n: v, ty: param.ty, e: arg });
                  leafSubst.set(param.name, { k: 'var', n: v, ty: param.ty });
                }
              });
              const retStmt: Stmt = expandStmt({ k: 'ret', e: substExpr(node.e, leafSubst) }, depth + 1);
              return leafLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                retStmt,
              );
            }
            const scrutParam = callee.params[node.scrutIdx];
            const rawCond =
              scrutParam !== undefined ? (subst.get(scrutParam.name) ?? callArgs[node.scrutIdx]) : undefined;
            if (scrutParam === undefined || rawCond === undefined) return s;
            let condName: string;
            const branchLets: { n: string; ty: Ty; e: Expr }[] = [];
            const nextSubst = new Map(subst);
            if (rawCond.k === 'var') {
              condName = rawCond.n;
              nextSubst.set(scrutParam.name, rawCond);
            } else {
              condName = `__mc_${uid.n++}`;
              branchLets.push({ n: condName, ty: BOOL, e: rawCond });
              nextSubst.set(scrutParam.name, { k: 'var', n: condName, ty: BOOL });
            }
            const mStmt: Stmt = {
              k: 'match',
              scrut: condName,
              ty: BOOL,
              arms: [
                { ctor: 'True', binds: [], body: buildNode(node.tNode, nextSubst) },
                { ctor: 'False', binds: [], body: buildNode(node.fNode, nextSubst) },
              ],
              dflt: null,
            };
            return branchLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), mStmt);
          };

          const built = buildNode(tree, baseSubst);
          return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), built);
        }

        const calleeBody = callee.body;
        if (calleeBody.k === 'match' && isExhaustiveNatMatch(calleeBody) && stmtNodeCount(calleeBody) <= 20) {
          const natScrutIdx = callee.params.findIndex((p) => p.ty.k === 'nat' && p.name === calleeBody.scrut);
          const natScrutParam = callee.params[natScrutIdx];
          const natCondArg = callArgs[natScrutIdx];
          const rawZero = calleeBody.arms.find((a) => a.ctor === 'Zero')?.body;
          const succArm = calleeBody.arms.find((a) => a.ctor === 'Succ');
          const predBind = succArm?.binds[0];
          const rawSucc = succArm?.body;
          if (
            natScrutIdx >= 0 &&
            natScrutParam !== undefined &&
            natCondArg !== undefined &&
            rawZero !== undefined &&
            rawSucc !== undefined
          ) {
            const natCounts = callee.params.map((p) => ({
              z: countVarReadsInStmt(rawZero, p.name),
              s: countVarReadsInStmt(rawSucc, p.name),
            }));
            const avoidsNatEagerWork = callArgs.some((arg, idx) => {
              if (idx === natScrutIdx) return false;
              const c = natCounts[idx];
              return c !== undefined && (c.z === 0 || c.s === 0) && exprHasWork(arg, fnsMap);
            });
            if (avoidsNatEagerWork) {
              let condName: string;
              const preLets: { n: string; ty: Ty; e: Expr }[] = [];
              if (natCondArg.k === 'var') condName = natCondArg.n;
              else {
                condName = `__mn_${uid.n++}`;
                preLets.push({ n: condName, ty: NAT, e: natCondArg });
              }
              const condRef: Expr = { k: 'var', n: condName, ty: NAT };
              const substZ = new Map<string, Expr>([[natScrutParam.name, condRef]]);
              const substS = new Map<string, Expr>([[natScrutParam.name, condRef]]);
              const letsZ: { n: string; ty: Ty; e: Expr }[] = [];
              const letsS: { n: string; ty: Ty; e: Expr }[] = [];
              callee.params.forEach((param, idx) => {
                if (idx === natScrutIdx) return;
                const arg = callArgs[idx];
                const c = natCounts[idx];
                if (arg === undefined || c === undefined) return;
                const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
                if (isCheap) {
                  substZ.set(param.name, arg);
                  substS.set(param.name, arg);
                } else if (c.z > 0 && c.s > 0) {
                  const v = `__ma_${uid.n++}`;
                  preLets.push({ n: v, ty: param.ty, e: arg });
                  const ref: Expr = { k: 'var', n: v, ty: param.ty };
                  substZ.set(param.name, ref);
                  substS.set(param.name, ref);
                } else if (c.z === 1 && c.s === 0) {
                  substZ.set(param.name, arg);
                } else if (c.z > 1 && c.s === 0) {
                  const v = `__mz_${uid.n++}`;
                  letsZ.push({ n: v, ty: param.ty, e: arg });
                  substZ.set(param.name, { k: 'var', n: v, ty: param.ty });
                } else if (c.s === 1 && c.z === 0) {
                  substS.set(param.name, arg);
                } else if (c.s > 1 && c.z === 0) {
                  const v = `__ms_${uid.n++}`;
                  letsS.push({ n: v, ty: param.ty, e: arg });
                  substS.set(param.name, { k: 'var', n: v, ty: param.ty });
                }
              });
              const wrap = (ls: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
                ls.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
              const bodyZ = expandStmt(wrap(letsZ, substAndAlphaStmt(rawZero, substZ, uid)), depth + 1);
              let freshPredBind = predBind;
              let bodyS: Stmt;
              if (predBind !== undefined && stmtReturnsSuccOfPredOrOrig(rawSucc, predBind.n, natScrutParam.name)) {
                freshPredBind = { n: `__mp_${uid.n++}`, ty: NAT };
                bodyS = wrap(letsS, { k: 'ret', e: condRef });
              } else {
                if (predBind !== undefined) {
                  const freshP = `__mp_${uid.n++}`;
                  freshPredBind = { n: freshP, ty: predBind.ty };
                  substS.set(predBind.n, { k: 'var', n: freshP, ty: predBind.ty });
                }
                bodyS = expandStmt(wrap(letsS, substAndAlphaStmt(rawSucc, substS, uid)), depth + 1);
              }
              return wrap(preLets, {
                k: 'match',
                scrut: condName,
                ty: NAT,
                arms: [
                  { ctor: 'Zero', binds: [], body: bodyZ },
                  { ctor: 'Succ', binds: freshPredBind !== undefined ? [freshPredBind] : [], body: bodyS },
                ],
                dflt: null,
              });
            }
          }
        }
        if (calleeBody.k !== 'match' || !isExhaustiveBoolMatch(calleeBody)) return s;
        const scrutIdx = callee.params.findIndex((p) => p.ty.k === 'bool' && p.name === calleeBody.scrut);
        const condArg = callArgs[scrutIdx];
        if (scrutIdx < 0 || condArg === undefined) return s;
        const rawTrue = calleeBody.arms.find((a) => a.ctor === 'True')?.body;
        const rawFalse = calleeBody.arms.find((a) => a.ctor === 'False')?.body;
        if (rawTrue === undefined || rawFalse === undefined) return s;
        const counts = callee.params.map((p) => ({
          t: countVarReadsInStmt(rawTrue, p.name),
          f: countVarReadsInStmt(rawFalse, p.name),
        }));
        const avoidsEagerWork = callArgs.some((arg, idx) => {
          if (idx === scrutIdx) return false;
          const c = counts[idx];
          return c !== undefined && (c.t === 0 || c.f === 0) && exprHasWork(arg, fnsMap);
        });
        if (!avoidsEagerWork) return s;

        let condName: string;
        const preLets: { n: string; ty: Ty; e: Expr }[] = [];
        if (condArg.k === 'var') condName = condArg.n;
        else {
          condName = `__mc_${uid.n++}`;
          preLets.push({ n: condName, ty: BOOL, e: condArg });
        }
        const substT = new Map<string, Expr>();
        const substF = new Map<string, Expr>();
        const letsT: { n: string; ty: Ty; e: Expr }[] = [];
        const letsF: { n: string; ty: Ty; e: Expr }[] = [];
        callee.params.forEach((param, idx) => {
          if (idx === scrutIdx) return;
          const arg = callArgs[idx];
          const c = counts[idx];
          if (arg === undefined || c === undefined) return;
          const isCheap = arg.k === 'var' || arg.k === 'nat' || arg.k === 'u32' || arg.k === 'bool';
          if (isCheap) {
            substT.set(param.name, arg);
            substF.set(param.name, arg);
          } else if (c.t > 0 && c.f > 0) {
            const v = `__ma_${uid.n++}`;
            preLets.push({ n: v, ty: param.ty, e: arg });
            const ref: Expr = { k: 'var', n: v, ty: param.ty };
            substT.set(param.name, ref);
            substF.set(param.name, ref);
          } else if (c.t > 0 && c.f === 0) {
            const v = `__mt_${uid.n++}`;
            letsT.push({ n: v, ty: param.ty, e: arg });
            substT.set(param.name, { k: 'var', n: v, ty: param.ty });
          } else if (c.f > 0 && c.t === 0) {
            const v = `__mf_${uid.n++}`;
            letsF.push({ n: v, ty: param.ty, e: arg });
            substF.set(param.name, { k: 'var', n: v, ty: param.ty });
          }
        });
        const wrap = (ls: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
          ls.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
        const bodyT = expandStmt(wrap(letsT, substAndAlphaStmt(rawTrue, substT, uid)), depth + 1);
        const bodyF = expandStmt(wrap(letsF, substAndAlphaStmt(rawFalse, substF, uid)), depth + 1);
        return wrap(preLets, {
          k: 'match',
          scrut: condName,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: bodyT },
            { ctor: 'False', binds: [], body: bodyF },
          ],
          dflt: null,
        });
      }
    }
  };
  return { ...f, body: expandStmt(f.body, 0) };
}

function isInlineCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function isPureBoolPrimitiveFn(callee: Fn): boolean {
  return (
    callee.ret.k === 'bool' &&
    callee.params.length >= 1 &&
    callee.params.length <= 2 &&
    callee.params.every((p) => p.ty.k === 'bool') &&
    isPureBoolDecisionStmt(callee, callee.body)
  );
}

function isPureBoolDecisionStmt(callee: Fn, s: Stmt): boolean {
  if (s.k === 'ret') return true;
  if (s.k !== 'match' || !isExhaustiveBoolMatch(s)) return false;
  const isBoolParam = callee.params.some((p) => p.ty.k === 'bool' && p.name === s.scrut);
  if (!isBoolParam) return false;
  return (
    s.arms.every((a) => isPureBoolDecisionStmt(callee, a.body)) &&
    (s.dflt === null || isPureBoolDecisionStmt(callee, s.dflt))
  );
}

function countVarUsesOnAnyPath(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countVarUsesOnAnyPath(s.body, target));
    case 'match': {
      const scrutUse = s.scrut === target ? 1 : 0;
      let maxArm = s.dflt !== null ? countVarUsesOnAnyPath(s.dflt, target) : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (bound.has(target)) continue;
        const u = countVarUsesOnAnyPath(a.body, target);
        if (u > maxArm) maxArm = u;
      }
      return scrutUse + maxArm;
    }
  }
}

function countTotalVarUsesStmt(s: Stmt, target: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countTotalVarUsesStmt(s.body, target));
    case 'match': {
      let total = s.scrut === target ? 1 : 0;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (!bound.has(target)) total += countTotalVarUsesStmt(a.body, target);
      }
      if (s.dflt !== null) total += countTotalVarUsesStmt(s.dflt, target);
      return total;
    }
  }
}

function collectGlobalCallCounts(fns: readonly Fn[]): Map<string, number> {
  const counts = new Map<string, number>();
  const walkE = (e: Expr): void => {
    if (e.k === 'call') counts.set(e.f, (counts.get(e.f) ?? 0) + 1);
    for (const c of children(e)) walkE(c);
  };
  const walkS = (s: Stmt): void => {
    if (s.k === 'ret') walkE(s.e);
    else if (s.k === 'let') {
      walkE(s.e);
      walkS(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) walkS(a.body);
      if (s.dflt !== null) walkS(s.dflt);
    }
  };
  for (const f of fns) walkS(f.body);
  return counts;
}

function exprHasPlusOneOnVar(e: Expr, v: string): boolean {
  if (
    e.k === 'natbin' &&
    e.op === 'add' &&
    ((e.a.k === 'var' && e.a.n === v && e.b.k === 'nat' && e.b.v >= 1) ||
      (e.b.k === 'var' && e.b.n === v && e.a.k === 'nat' && e.a.v >= 1))
  ) {
    return true;
  }
  return children(e).some((c) => exprHasPlusOneOnVar(c, v));
}

function stmtHasPlusOneOnVar(s: Stmt, v: string): boolean {
  switch (s.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprHasPlusOneOnVar(s.e, v);
    case 'let':
      return exprHasPlusOneOnVar(s.e, v) || (s.n !== v && stmtHasPlusOneOnVar(s.body, v));
    case 'match':
      return (
        s.arms.some((a) => !a.binds.some((b) => b.n === v) && stmtHasPlusOneOnVar(a.body, v)) ||
        (s.dflt !== null && stmtHasPlusOneOnVar(s.dflt, v))
      );
  }
}

export function inlineSingleUseTailHelpers(order: readonly Fn[]): Fn[] {
  const globalCounts = collectGlobalCallCounts(order);
  const resolved = new Map<string, Fn>();
  const out: Fn[] = [];

  for (const origFn of order) {
    const uid = { n: nextTempUidForFn(origFn) };
    let didInline = false;
    const inlineTail = (
      s: Stmt,
      depth: number,
      succPreds: ReadonlyMap<string, string>,
      knownVars: ReadonlySet<string>,
    ): Stmt => {
      if (depth > 6) return s;
      switch (s.k) {
        case 'unreachable':
          return s;
        case 'let': {
          const nextPreds = new Map(succPreds);
          nextPreds.delete(s.n);
          const nextKnown = new Set(knownVars);
          if (s.e.k === 'ctor' || s.e.k === 'cons' || s.e.k === 'nil' || s.e.k === 'bool' || s.e.k === 'nat') {
            nextKnown.add(s.n);
          } else {
            nextKnown.delete(s.n);
          }
          return { ...s, body: inlineTail(s.body, depth, nextPreds, nextKnown) };
        }
        case 'match': {
          const arms = s.arms.map((a) => {
            const bound = new Set(a.binds.map((b) => b.n));
            const nextPreds = new Map<string, string>();
            for (const [pred, orig] of succPreds) {
              if (!bound.has(pred) && !bound.has(orig)) nextPreds.set(pred, orig);
            }
            if (s.ty.k === 'nat' && a.ctor === 'Succ') {
              const pb = a.binds[0];
              if (pb !== undefined && pb.n !== s.scrut) nextPreds.set(pb.n, s.scrut);
            }
            const nextKnown = new Set<string>();
            for (const kv of knownVars) if (!bound.has(kv)) nextKnown.add(kv);
            if (!bound.has(s.scrut) && s.ty.k !== 'nat') nextKnown.add(s.scrut);
            return { ...a, body: inlineTail(a.body, depth, nextPreds, nextKnown) };
          });
          const dflt = s.dflt !== null ? inlineTail(s.dflt, depth, succPreds, knownVars) : null;
          return { ...s, arms, dflt };
        }
        case 'ret': {
          const ce = s.e;
          if (ce.k !== 'call' || ce.f === origFn.name) return s;
          if (origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name))) return s;
          const callee = resolved.get(ce.f);
          if (callee === undefined || callee.recursive || callee.params.length !== ce.args.length) {
            return s;
          }
          const nodes = stmtNodeCount(callee.body);
          const totalCalls = globalCounts.get(callee.name) ?? 0;
          if (isPureBoolPrimitiveFn(callee)) return s;
          if (totalCalls > 1 && isPureBoolDecisionStmt(callee, callee.body)) return s;
          if (nodes > 32 || (totalCalls > 1 && nodes > 12)) return s;

          const enablesSpecialization = ce.args.some((arg, idx) => {
            const p = callee.params[idx];
            if (p === undefined) return false;
            if (
              arg.k === 'nat' ||
              arg.k === 'u32' ||
              arg.k === 'bool' ||
              arg.k === 'nil' ||
              arg.k === 'ctor' ||
              arg.k === 'cons'
            ) {
              return countTotalVarUsesStmt(callee.body, p.name) > 0;
            }
            if (arg.k === 'var' && succPreds.has(arg.n) && stmtHasPlusOneOnVar(callee.body, p.name)) {
              return true;
            }
            if (arg.k === 'var' && knownVars.has(arg.n) && callee.body.k === 'match' && callee.body.scrut === p.name) {
              return true;
            }
            return false;
          });
          const singleUseNonRecCont =
            !origFn.recursive &&
            totalCalls === 1 &&
            (nodes <= 16 || (nodes <= 28 && ce.args.some((a) => !isInlineCheapAtom(a))));
          if (!enablesSpecialization && !singleUseNonRecCont) return s;

          for (let i = 0; i < callee.params.length; i++) {
            const p = callee.params[i];
            const arg = ce.args[i];
            if (p === undefined || arg === undefined) return s;
            if (countTotalVarUsesStmt(callee.body, p.name) === 0 && !isTotalPureExpr(arg)) return s;
          }

          const preLets: { readonly n: string; readonly ty: Ty; readonly e: Expr }[] = [];
          const subst = new Map<string, Expr>();
          callee.params.forEach((p, idx) => {
            const arg = ce.args[idx];
            if (arg === undefined) return;
            const pathUses = countVarUsesOnAnyPath(callee.body, p.name);
            const totalUses = countTotalVarUsesStmt(callee.body, p.name);
            if (totalUses === 0) return;
            if (isInlineCheapAtom(arg) || (pathUses <= 1 && totalUses <= 1)) {
              subst.set(p.name, arg);
            } else {
              const tmp = `__it_${uid.n++}`;
              preLets.push({ n: tmp, ty: p.ty, e: arg });
              subst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
            }
          });

          didInline = true;
          let expanded = substAndAlphaStmt(callee.body, subst, uid);
          for (const [pred, orig] of succPreds) {
            expanded = cancelPredPlusOneInStmt(expanded, pred, orig);
          }
          expanded = inlineTail(expanded, depth + 1, succPreds, knownVars);
          return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), expanded);
        }
      }
    };

    const nextBody = inlineTail(origFn.body, 0, new Map(), new Set());
    const nextFn = !didInline ? origFn : simplifyCanonicalFn({ ...origFn, body: nextBody }, resolved);
    resolved.set(nextFn.name, nextFn);
    out.push(nextFn);
  }

  return out;
}

function singleCtorNonRecRecordOf(t: Ty, recAdts: ReadonlySet<string>): CtorInfo | null {
  if (t.k !== 'adt') return null;
  const an = tyName(t);
  if (recAdts.has(an)) return null;
  const ctors = adtCtors(t);
  const only = ctors[0];
  if (ctors.length !== 1 || only === undefined || only.fields.length === 0) return null;
  if (only.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === an)) return null;
  return only;
}

type HoistableCallHit = {
  readonly varName: string;
  readonly isSmallAccessor: boolean;
};

function classifySpecializableRecordCall(
  ce: Expr & { readonly k: 'call' },
  allowBranchingBody: boolean,
  origFn: Fn,
  fns: ReadonlyMap<string, Fn>,
  inScopeVars: ReadonlyMap<string, Ty>,
  alreadyMatched: ReadonlySet<string>,
  excludedVars: ReadonlySet<string>,
  recAdts: ReadonlySet<string>,
): HoistableCallHit | null {
  if (ce.f === origFn.name) return null;
  if (origFn.recursive && ce.args.some((a) => exprCalls(a, origFn.name))) return null;
  const callee = fns.get(ce.f);
  if (
    callee === undefined ||
    callee.recursive ||
    callee.params.length !== ce.args.length ||
    callee.body.k !== 'match' ||
    callee.body.ty.k !== 'adt'
  ) {
    return null;
  }
  const matchScrut = callee.body.scrut;
  const scrutIdx = callee.params.findIndex((p) => p.name === matchScrut);
  const scrutArg = scrutIdx >= 0 ? ce.args[scrutIdx] : undefined;
  if (scrutArg === undefined || scrutArg.k !== 'var') return null;
  const vName = scrutArg.n;
  if (alreadyMatched.has(vName) || excludedVars.has(vName)) return null;
  const vTy = inScopeVars.get(vName);
  if (vTy === undefined) return null;
  const onlyCtor = singleCtorNonRecRecordOf(vTy, recAdts);
  if (onlyCtor === null) return null;

  const hit = callee.body.arms.find((a) => a.ctor === onlyCtor.name);
  let selectedStmt: Stmt | null = null;
  let armBinds: readonly { readonly n: string; readonly ty: Ty }[] = [];
  if (hit !== undefined && hit.binds.length === onlyCtor.fields.length) {
    selectedStmt = hit.body;
    armBinds = hit.binds;
  } else if (hit === undefined && callee.body.dflt !== null) {
    selectedStmt = callee.body.dflt;
  }
  if (selectedStmt === null) return null;
  const isSingleLeaf = extractSingleLeafRecordChain(selectedStmt) !== null;
  if (!allowBranchingBody && !isSingleLeaf) return null;
  const nodes = stmtNodeCount(selectedStmt);
  if (nodes > 24) return null;

  const armBindNames = new Set(armBinds.map((b) => b.n));
  for (let j = 0; j < callee.params.length; j++) {
    const param = callee.params[j];
    const arg = ce.args[j];
    if (param === undefined || arg === undefined) return null;
    const uses = armBindNames.has(param.name) ? 0 : countTotalVarUsesStmt(selectedStmt, param.name);
    if (uses === 0 && !isTotalPureExpr(arg)) return null;
    if (uses >= 2 && !isInlineCheapAtom(arg)) return null;
  }
  return { varName: vName, isSmallAccessor: nodes <= 10 && isSingleLeaf };
}

export function hoistSingleCtorRecordMatches(
  fns: ReadonlyMap<string, Fn>,
  recAdts: ReadonlySet<string>,
  origFn: Fn,
  allowSelfCallVars = false,
): Fn {
  const uid = { n: nextTempUidForFn(origFn) };
  let didHoist = false;

  const collectExprHits = (
    e: Expr,
    allowBranching: boolean,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
    outOrder: string[],
    totals: Map<string, number>,
    smalls: Map<string, number>,
  ): void => {
    for (const ch of children(e)) {
      collectExprHits(ch, false, inScopeVars, alreadyMatched, excludedVars, outOrder, totals, smalls);
    }
    if (e.k === 'call') {
      const hit = classifySpecializableRecordCall(
        e,
        allowBranching,
        origFn,
        fns,
        inScopeVars,
        alreadyMatched,
        excludedVars,
        recAdts,
      );
      if (hit !== null) {
        if (!totals.has(hit.varName)) outOrder.push(hit.varName);
        totals.set(hit.varName, (totals.get(hit.varName) ?? 0) + 1);
        if (hit.isSmallAccessor) smalls.set(hit.varName, (smalls.get(hit.varName) ?? 0) + 1);
      }
    }
  };

  const isBoolGuardLet = (s: Stmt & { readonly k: 'let' }): boolean =>
    s.ty.k === 'bool' &&
    s.e.k === 'call' &&
    s.body.k === 'match' &&
    s.body.scrut === s.n &&
    isExhaustiveBoolMatch(s.body);

  const countSubtreeHitsForVar = (
    s: Stmt,
    targetVar: string,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
  ): { total: number; small: number } => {
    if (alreadyMatched.has(targetVar) || excludedVars.has(targetVar) || !inScopeVars.has(targetVar)) {
      return { total: 0, small: 0 };
    }
    switch (s.k) {
      case 'unreachable':
        return { total: 0, small: 0 };
      case 'ret': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, true, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        return { total: tot.get(targetVar) ?? 0, small: sm.get(targetVar) ?? 0 };
      }
      case 'let': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, isBoolGuardLet(s), inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        let total = tot.get(targetVar) ?? 0;
        let small = sm.get(targetVar) ?? 0;
        if (s.n !== targetVar) {
          const sub = countSubtreeHitsForVar(s.body, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        return { total, small };
      }
      case 'match': {
        if (s.scrut === targetVar) return { total: 0, small: 0 };
        let total = 0;
        let small = 0;
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === targetVar)) continue;
          const sub = countSubtreeHitsForVar(a.body, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        if (s.dflt !== null) {
          const sub = countSubtreeHitsForVar(s.dflt, targetVar, inScopeVars, alreadyMatched, excludedVars);
          total += sub.total;
          small += sub.small;
        }
        return { total, small };
      }
    }
  };

  const wrapWithRecordMatches = (vars: readonly string[], inScopeVars: ReadonlyMap<string, Ty>, inner: Stmt): Stmt => {
    let cur = inner;
    for (let i = vars.length - 1; i >= 0; i--) {
      const v = vars[i];
      if (v === undefined) continue;
      const vTy = inScopeVars.get(v);
      if (vTy === undefined) continue;
      const onlyCtor = singleCtorNonRecRecordOf(vTy, recAdts);
      if (onlyCtor === null) continue;
      const prefix = uid.n++;
      const binds = onlyCtor.fields.map((fl, fi) => ({
        n: `__rp_${prefix}_${fi}`,
        ty: fl.ty,
      }));
      didHoist = true;
      const arm: Arm = { ctor: onlyCtor.name, binds, body: cur };
      cur = { k: 'match', scrut: v, ty: vTy, arms: [arm], dflt: null };
    }
    return cur;
  };

  const walk = (
    s: Stmt,
    inScopeVars: ReadonlyMap<string, Ty>,
    alreadyMatched: ReadonlySet<string>,
    excludedVars: ReadonlySet<string>,
  ): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'ret': {
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, true, inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        const chosen = ord.filter((v) => (sm.get(v) ?? 0) >= 1 || (tot.get(v) ?? 0) >= 2);
        return chosen.length > 0 ? wrapWithRecordMatches(chosen, inScopeVars, s) : s;
      }
      case 'let': {
        const isSelfCallLet = origFn.recursive && s.e.k === 'call' && s.e.f === origFn.name;
        const ord: string[] = [];
        const tot = new Map<string, number>();
        const sm = new Map<string, number>();
        collectExprHits(s.e, isBoolGuardLet(s), inScopeVars, alreadyMatched, excludedVars, ord, tot, sm);
        if (isSelfCallLet) {
          for (const v of inScopeVars.keys()) {
            if (v !== s.n && !alreadyMatched.has(v) && !excludedVars.has(v) && !tot.has(v)) {
              const sub = countSubtreeHitsForVar(s.body, v, inScopeVars, alreadyMatched, excludedVars);
              if (sub.total > 0) {
                ord.push(v);
                tot.set(v, sub.total);
                if (sub.small > 0) sm.set(v, sub.small);
              }
            }
          }
        }
        const chosen: string[] = [];
        for (const v of ord) {
          let vTot = tot.get(v) ?? 0;
          let vSm = sm.get(v) ?? 0;
          if (!isSelfCallLet && vSm < 1 && vTot < 2 && s.n !== v) {
            const sub = countSubtreeHitsForVar(s.body, v, inScopeVars, alreadyMatched, excludedVars);
            vTot += sub.total;
            vSm += sub.small;
          }
          if (vSm >= 1 || vTot >= 2) chosen.push(v);
        }
        const nextMatched = new Set(alreadyMatched);
        for (const v of chosen) nextMatched.add(v);
        nextMatched.delete(s.n);

        const nextScope = new Map(inScopeVars);
        nextScope.set(s.n, s.ty);

        const nextExcluded = new Set(excludedVars);
        if (!allowSelfCallVars && isSelfCallLet) {
          nextExcluded.add(s.n);
        } else {
          nextExcluded.delete(s.n);
        }

        const nextBody = walk(s.body, nextScope, nextMatched, nextExcluded);
        const rebuilt: Stmt = { ...s, body: nextBody };
        return chosen.length > 0 ? wrapWithRecordMatches(chosen, inScopeVars, rebuilt) : rebuilt;
      }
      case 'match': {
        const arms = s.arms.map((a) => {
          const nextScope = new Map(inScopeVars);
          const nextMatched = new Set(alreadyMatched);
          const nextExcluded = new Set(excludedVars);
          if (!a.binds.some((b) => b.n === s.scrut) && s.ty.k !== 'nat') {
            nextMatched.add(s.scrut);
          }
          for (const b of a.binds) {
            nextScope.set(b.n, b.ty);
            nextMatched.delete(b.n);
            nextExcluded.delete(b.n);
          }
          return { ...a, body: walk(a.body, nextScope, nextMatched, nextExcluded) };
        });
        const dflt = s.dflt !== null ? walk(s.dflt, inScopeVars, alreadyMatched, excludedVars) : null;
        return { ...s, arms, dflt };
      }
    }
  };

  const initScope = new Map<string, Ty>();
  for (const p of origFn.params) initScope.set(p.name, p.ty);
  const nextBody = walk(origFn.body, initScope, new Set(), new Set());
  if (!didHoist) return origFn;
  return simplifyCanonicalFn({ ...origFn, body: nextBody }, fns);
}

export function computeProgramRecursiveAdts(fns: readonly Fn[]): Set<string> {
  const types = collectTypes({ fns: [...fns], laws: [], cases: new Map() });
  return computeRecursiveAdts(types.adts);
}

// ---- Multi-Backend Short-Circuit Conditional, Nullary-ADT Eq, and ADT Tag-Predicate Rules ----

export interface CondInlineRule {
  readonly params: readonly Param[];
  readonly scrutIdx: number;
  readonly trueExpr: Expr;
  readonly falseExpr: Expr;
}

export interface NullaryAdtEqRule {
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly lhsIdx: 0 | 1;
  readonly rhsIdx: 0 | 1;
  readonly invert: boolean;
}

export interface AdtTagPredRule {
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly targetCtor: string;
  readonly targetHasFields: boolean;
  readonly isNullaryAdt: boolean;
  readonly invert: boolean;
}

export function expandCondInlineCall(
  e: Expr,
  condRules: ReadonlyMap<string, CondInlineRule>,
): { readonly cond: Expr; readonly trueExpr: Expr; readonly falseExpr: Expr } | null {
  if (e.k !== 'call') return null;
  const rule = condRules.get(e.f);
  if (rule === undefined || rule.params.length !== e.args.length) return null;
  const cond = e.args[rule.scrutIdx];
  if (cond === undefined) return null;
  const subst = new Map<string, Expr>();
  for (let i = 0; i < rule.params.length; i++) {
    const param = rule.params[i];
    const arg = e.args[i];
    if (param !== undefined && arg !== undefined) subst.set(param.name, arg);
  }
  return {
    cond,
    trueExpr: substExpr(rule.trueExpr, subst),
    falseExpr: substExpr(rule.falseExpr, subst),
  };
}

export function collectCondInlineRules(fns: readonly Fn[], allowFn?: (f: Fn) => boolean): Map<string, CondInlineRule> {
  const out = new Map<string, CondInlineRule>();
  for (const f of fns) {
    if (f.recursive || (allowFn !== undefined && !allowFn(f))) continue;
    if (f.body.k !== 'match' || f.body.ty.k !== 'bool' || !isExhaustiveBoolMatch(f.body)) continue;
    const matchStmt = f.body;
    const scrutIdx = f.params.findIndex((param) => param.name === matchStmt.scrut && param.ty.k === 'bool');
    if (scrutIdx < 0) continue;
    const trueArm = matchStmt.arms.find((a) => a.ctor === 'True')?.body ?? matchStmt.dflt;
    const falseArm = matchStmt.arms.find((a) => a.ctor === 'False')?.body ?? matchStmt.dflt;
    if (trueArm === null || falseArm === null || trueArm.k !== 'ret' || falseArm.k !== 'ret') continue;
    const trueExpr = trueArm.e;
    const falseExpr = falseArm.e;
    if (countRawVarUsesExpr(trueExpr, matchStmt.scrut) > 0 || countRawVarUsesExpr(falseExpr, matchStmt.scrut) > 0) {
      continue;
    }
    const linearInOtherParams = f.params.every(
      (param, idx) =>
        idx === scrutIdx ||
        countRawVarUsesExpr(trueExpr, param.name) + countRawVarUsesExpr(falseExpr, param.name) === 1,
    );
    if (!linearInOtherParams) continue;
    out.set(f.name, { params: f.params, scrutIdx, trueExpr, falseExpr });
  }
  return out;
}

export function collectAdtTagPredRules(fns: readonly Fn[]): Map<string, AdtTagPredRule> {
  const out = new Map<string, AdtTagPredRule>();
  for (const f of fns) {
    const p0 = f.params[0];
    if (f.recursive || f.params.length !== 1 || p0 === undefined || p0.ty.k !== 'adt' || f.ret.k !== 'bool') {
      continue;
    }
    const ctors = adtCtors(p0.ty);
    if (ctors.length < 2) continue;
    if (f.body.k !== 'match' || f.body.scrut !== p0.name || f.body.ty.k !== 'adt') continue;
    const dfltVal =
      f.body.dflt === null ? null : f.body.dflt.k === 'ret' && f.body.dflt.e.k === 'bool' ? f.body.dflt.e.v : undefined;
    if (dfltVal === undefined) continue;
    const trueCtors: CtorInfo[] = [];
    const falseCtors: CtorInfo[] = [];
    let ok = true;
    const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = armByCtor.get(c.name);
      let val: boolean | null = null;
      if (arm !== undefined) {
        if (
          arm.body.k !== 'ret' ||
          arm.body.e.k !== 'bool' ||
          arm.binds.some((b) => countTotalVarUsesStmt(arm.body, b.n) > 0)
        ) {
          ok = false;
          break;
        }
        val = arm.body.e.v;
      } else if (dfltVal !== null) {
        val = dfltVal;
      } else {
        ok = false;
        break;
      }
      if (val) trueCtors.push(c);
      else falseCtors.push(c);
    }
    if (!ok) continue;
    const isNullaryAdt = ctors.every((c) => c.fields.length === 0);
    if (trueCtors.length === 1 && trueCtors[0] !== undefined) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: tyName(p0.ty),
        targetCtor: trueCtors[0].name,
        targetHasFields: trueCtors[0].fields.length > 0,
        isNullaryAdt,
        invert: false,
      });
    } else if (falseCtors.length === 1 && falseCtors[0] !== undefined) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: tyName(p0.ty),
        targetCtor: falseCtors[0].name,
        targetHasFields: falseCtors[0].fields.length > 0,
        isNullaryAdt,
        invert: true,
      });
    }
  }
  return out;
}

export function collectNullaryAdtEqRules(
  fns: readonly Fn[],
  tagPreds?: ReadonlyMap<string, AdtTagPredRule>,
): Map<string, NullaryAdtEqRule> {
  const preds = tagPreds ?? collectAdtTagPredRules(fns);
  const out = new Map<string, NullaryAdtEqRule>();
  const evalInnerArm = (
    s: Stmt,
    innerParam: string,
    outerCtor: string,
    ctors: readonly CtorInfo[],
  ): 'eq' | 'neq' | null => {
    if (s.k === 'ret' && s.e.k === 'call' && s.e.args.length === 1) {
      const a0 = s.e.args[0];
      const tp = preds.get(s.e.f);
      if (a0?.k === 'var' && a0.n === innerParam && tp !== undefined && tp.targetCtor === outerCtor) {
        return tp.invert ? 'neq' : 'eq';
      }
    }
    if (s.k !== 'match' || s.scrut !== innerParam || s.ty.k !== 'adt') return null;
    const dfltVal = s.dflt === null ? null : s.dflt.k === 'ret' && s.dflt.e.k === 'bool' ? s.dflt.e.v : undefined;
    if (dfltVal === undefined) return null;
    let mode: 'eq' | 'neq' | null = null;
    const innerArmByCtor = new Map(s.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = innerArmByCtor.get(c.name);
      let v: boolean | null = null;
      if (arm !== undefined) {
        if (arm.body.k !== 'ret' || arm.body.e.k !== 'bool') return null;
        v = arm.body.e.v;
      } else if (dfltVal !== null) {
        v = dfltVal;
      } else {
        return null;
      }
      const expectedEq = c.name === outerCtor;
      const cand: 'eq' | 'neq' = v === expectedEq ? 'eq' : 'neq';
      if (mode === null) mode = cand;
      else if (mode !== cand) return null;
    }
    return mode;
  };

  for (const f of fns) {
    const [p0, p1] = f.params;
    if (
      f.recursive ||
      f.params.length !== 2 ||
      p0 === undefined ||
      p1 === undefined ||
      p0.ty.k !== 'adt' ||
      p1.ty.k !== 'adt' ||
      f.ret.k !== 'bool'
    ) {
      continue;
    }
    const an = tyName(p0.ty);
    if (an !== tyName(p1.ty)) continue;
    const ctors = adtCtors(p0.ty);
    if (ctors.length < 2 || ctors.some((c) => c.fields.length > 0)) continue;
    if (f.body.k !== 'match' || f.body.dflt !== null || f.body.arms.length !== ctors.length) continue;
    const outerIs0 = f.body.scrut === p0.name;
    const outerIs1 = f.body.scrut === p1.name;
    if (!outerIs0 && !outerIs1) continue;
    const innerName = outerIs0 ? p1.name : p0.name;
    let overall: 'eq' | 'neq' | null = null;
    let ok = true;
    const outerArmByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    for (const c of ctors) {
      const arm = outerArmByCtor.get(c.name);
      if (arm === undefined) {
        ok = false;
        break;
      }
      const sub = evalInnerArm(arm.body, innerName, c.name, ctors);
      if (sub === null || (overall !== null && overall !== sub)) {
        ok = false;
        break;
      }
      overall = sub;
    }
    if (ok && overall !== null) {
      out.set(f.name, {
        adt: p0.ty,
        adtName: an,
        lhsIdx: 0,
        rhsIdx: 1,
        invert: overall === 'neq',
      });
    }
  }
  return out;
}
