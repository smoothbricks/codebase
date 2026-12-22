// Lazy Bool/Nat decision-tree specialization and record projection/step update extraction.
import { adtCtors } from '../frontend.js';
import {
  type AdtTy,
  BOOL,
  children,
  countRawVarUsesExpr,
  countVarReadsInStmt,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  NAT,
  nextTempUidForFn,
  type RecordFieldStepOp,
  type Stmt,
  stmtNodeCount,
  stmtReturnsSuccOfPredOrOrig,
  substAndAlphaStmt,
  substExpr,
  type Ty,
  tyName,
} from '../ir.js';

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

interface UnaryListProjector {
  readonly elemTy: Ty;
  readonly nilExpr: Expr;
  readonly conKind: 'head' | 'tail';
}

function parseUnaryListProjector(f: Fn): UnaryListProjector | null {
  const p0 = f.params[0];
  if (f.recursive || f.params.length !== 1 || p0 === undefined || p0.ty.k !== 'list') return null;
  if (f.body.k !== 'match' || f.body.scrut !== p0.name || f.body.ty.k !== 'list' || f.body.dflt !== null) return null;
  const nilArm = f.body.arms.find((a) => a.ctor === 'Nil')?.body;
  const conArm = f.body.arms.find((a) => a.ctor === 'Con');
  const hb = conArm?.binds[0];
  const tb = conArm?.binds[1];
  if (nilArm?.k !== 'ret' || conArm?.body.k !== 'ret' || hb === undefined || tb === undefined) return null;
  const isSimpleConst = (e: Expr): boolean =>
    e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil' || (e.k === 'ctor' && e.args.length === 0);
  if (!isSimpleConst(nilArm.e)) return null;
  const ce = conArm.body.e;
  if (ce.k === 'var' && ce.n === hb.n) return { elemTy: p0.ty.el, nilExpr: nilArm.e, conKind: 'head' };
  if (ce.k === 'var' && ce.n === tb.n) return { elemTy: p0.ty.el, nilExpr: nilArm.e, conKind: 'tail' };
  return null;
}

function fusePairedListProjectorsInFn(fnsMap: ReadonlyMap<string, Fn>, f: Fn, uid: { n: number }): Fn {
  const projs = new Map<string, UnaryListProjector>();
  for (const [name, cand] of fnsMap) {
    const pr = parseUnaryListProjector(cand);
    if (pr !== null) projs.set(name, pr);
  }
  if (projs.size === 0) return f;
  const collectProjVars = (e: Expr, counts: Map<string, { ty: Ty; sawHead: boolean; sawTail: boolean }>): void => {
    if (e.k === 'call' && e.args.length === 1 && e.args[0]?.k === 'var') {
      const pr = projs.get(e.f);
      if (pr !== undefined) {
        const v = e.args[0];
        const prev = counts.get(v.n);
        counts.set(v.n, {
          ty: v.ty,
          sawHead: (prev?.sawHead ?? false) || pr.conKind === 'head',
          sawTail: (prev?.sawTail ?? false) || pr.conKind === 'tail',
        });
      }
    }
    for (const ch of children(e)) collectProjVars(ch, counts);
  };
  const replaceProjInExpr = (e: Expr, targetVar: string, mode: 'nil' | 'con', hVar: Expr, tVar: Expr): Expr => {
    const mapped: Expr = (() => {
      switch (e.k) {
        case 'call': {
          const args = e.args.map((a) => replaceProjInExpr(a, targetVar, mode, hVar, tVar));
          if (args.length === 1 && args[0]?.k === 'var' && args[0].n === targetVar) {
            const pr = projs.get(e.f);
            if (pr !== undefined) {
              if (mode === 'nil') return pr.nilExpr;
              return pr.conKind === 'head' ? hVar : tVar;
            }
          }
          return { ...e, args };
        }
        case 'cons':
          return {
            ...e,
            h: replaceProjInExpr(e.h, targetVar, mode, hVar, tVar),
            t: replaceProjInExpr(e.t, targetVar, mode, hVar, tVar),
          };
        case 'append':
          return {
            ...e,
            a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar),
            b: replaceProjInExpr(e.b, targetVar, mode, hVar, tVar),
          };
        case 'ctor':
          return { ...e, args: e.args.map((a) => replaceProjInExpr(a, targetVar, mode, hVar, tVar)) };
        case 'natbin':
        case 'u32bin':
        case 'u32shift':
        case 'cmp':
          return {
            ...e,
            a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar),
            b: replaceProjInExpr(e.b, targetVar, mode, hVar, tVar),
          };
        case 'natun':
        case 'u32un':
        case 'u32tonat':
        case 'u32fromnat':
        case 'booltonat':
          return { ...e, a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar) };
        default:
          return e;
      }
    })();
    return mapped;
  };
  const rewriteStmt = (s: Stmt): Stmt => {
    if (s.k === 'ret') {
      const counts = new Map<string, { ty: Ty; sawHead: boolean; sawTail: boolean }>();
      collectProjVars(s.e, counts);
      for (const [vName, info] of counts) {
        if (info.sawHead && info.sawTail && info.ty.k === 'list') {
          const hName = `__ph_${uid.n++}`;
          const tName = `__pt_${uid.n++}`;
          const hVar: Expr = { k: 'var', n: hName, ty: info.ty.el };
          const tVar: Expr = { k: 'var', n: tName, ty: info.ty };
          const nilRet: Stmt = rewriteStmt({ k: 'ret', e: replaceProjInExpr(s.e, vName, 'nil', hVar, tVar) });
          const conRet: Stmt = rewriteStmt({ k: 'ret', e: replaceProjInExpr(s.e, vName, 'con', hVar, tVar) });
          return {
            k: 'match',
            scrut: vName,
            ty: info.ty,
            arms: [
              { ctor: 'Nil', binds: [], body: nilRet },
              {
                ctor: 'Con',
                binds: [
                  { n: hName, ty: info.ty.el },
                  { n: tName, ty: info.ty },
                ],
                body: conRet,
              },
            ],
            dflt: null,
          };
        }
      }
      return s;
    }
    if (s.k === 'let') return { ...s, body: rewriteStmt(s.body) };
    if (s.k === 'match') {
      return {
        ...s,
        arms: s.arms.map((a) => ({ ...a, body: rewriteStmt(a.body) })),
        dflt: s.dflt !== null ? rewriteStmt(s.dflt) : null,
      };
    }
    return s;
  };
  return { ...f, body: rewriteStmt(f.body) };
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
  return fusePairedListProjectorsInFn(fnsMap, { ...f, body: expandStmt(f.body, 0) }, uid);
}
