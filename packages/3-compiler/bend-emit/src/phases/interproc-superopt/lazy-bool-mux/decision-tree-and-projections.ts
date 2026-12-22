// Bool decision-tree analysis, work estimation, and single-constructor record projection/step detection.
import { adtCtors } from '../../frontend.js';
import {
  type AdtTy,
  children,
  countRawVarUsesExpr,
  type Expr,
  type Fn,
  isExhaustiveBoolMatch,
  type RecordFieldStepOp,
  type Stmt,
  stmtNodeCount,
  tyName,
} from '../../ir.js';

export function exprHasWork(e: Expr, fnsMap: ReadonlyMap<string, Fn>): boolean {
  if (e.k === 'cons' || e.k === 'ctor' || e.k === 'append') return true;
  if (
    e.k === 'natbin' &&
    (e.op === 'add' ||
      e.op === 'mul' ||
      e.op === 'div' ||
      e.op === 'mod' ||
      e.op === 'shl' ||
      e.op === 'pow' ||
      e.op === 'geom')
  ) {
    return true;
  }
  if (e.k === 'natun' && (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra')) {
    return true;
  }
  if (e.k === 'u32bin' && (e.op === 'mul' || e.op === 'div' || e.op === 'mod')) {
    return true;
  }
  if (e.k === 'call') {
    const callee = fnsMap.get(e.f);
    if (callee === undefined || callee.recursive) return true;
    const isScalar = callee.ret.k === 'nat' || callee.ret.k === 'u32' || callee.ret.k === 'bool';
    if (!isScalar || stmtNodeCount(callee.body) > 5) return true;
    return e.args.some((a) => exprHasWork(a, fnsMap));
  }
  return children(e).some((c) => exprHasWork(c, fnsMap));
}

export type BoolDecisionTree =
  | { readonly k: 'leaf'; readonly e: Expr }
  | {
      readonly k: 'branch';
      readonly scrutIdx: number;
      readonly tNode: BoolDecisionTree;
      readonly fNode: BoolDecisionTree;
    };

export function parseBoolDecisionTree(callee: Fn, s: Stmt): BoolDecisionTree | null {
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

export function treeReadsParamOnEveryPath(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
  if (node.k === 'leaf') return countRawVarUsesExpr(node.e, paramName) > 0;
  if (node.scrutIdx === paramIdx) return true;
  return (
    treeReadsParamOnEveryPath(node.tNode, paramName, paramIdx) &&
    treeReadsParamOnEveryPath(node.fNode, paramName, paramIdx)
  );
}

export function treeMaxParamReadsOnAnyPath(node: BoolDecisionTree, paramName: string, paramIdx: number): number {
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

export function treeExposesTrmcOnParam(node: BoolDecisionTree, paramName: string, paramIdx: number): boolean {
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

export function treeExposesRecordTrmcOnParam(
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
