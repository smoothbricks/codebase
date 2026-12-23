// Compound single-recursive-call Right-Fold step outlining to synthetic pure step helpers.
import {
  children,
  type Expr,
  exprCalls,
  exprStructEqGeneral,
  type Fn,
  id,
  isTotalPureExprWithFns,
  type Param,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  type Ty,
  withChildren,
} from '../../../ir.js';
import { tryDetectRightFold } from './right-fold-detect.js';

function countDirectCallsTo(e: Expr, fnName: string): number {
  let total = e.k === 'call' && e.f === fnName ? 1 : 0;
  for (const ch of children(e)) total += countDirectCallsTo(ch, fnName);
  return total;
}

export function tryOutlineCompoundRightFold(
  fnsMap: ReadonlyMap<string, Fn>,
  f: Fn,
): { readonly helper: Fn; readonly fn: Fn; readonly spec: RightFoldSpec } | null {
  const firstParam = f.params[0];
  if (!f.recursive || f.tailRecursive || firstParam === undefined) return null;
  const accParamName = '__rf_acc';
  let helperName = `__rf_step_${id(f.name)}`;
  while (fnsMap.has(helperName)) helperName += '_';

  const rfState: { tpl: Expr | null; tys: readonly Ty[] | null; sawStep: boolean; failed: boolean } = {
    tpl: null,
    tys: null,
    sawStep: false,
    failed: false,
  };

  const extractCompoundStep = (
    e: Expr,
    scopeTys: ReadonlyMap<string, Ty>,
  ): {
    readonly template: Expr;
    readonly capturedVars: readonly Expr[];
    readonly capturedTys: readonly Ty[];
    readonly recCall: Expr;
  } | null => {
    if (countDirectCallsTo(e, f.name) !== 1) return null;
    let foundRec: Extract<Expr, { k: 'call' }> | null = null;
    const capNames: string[] = [];
    const capVars: Expr[] = [];
    const capTys: Ty[] = [];
    const capIndex = new Map<string, number>();

    const buildTemplate = (node: Expr): Expr | null => {
      if (node.k === 'call' && node.f === f.name) {
        if (node.args.some((a) => exprCalls(a, f.name))) return null;
        foundRec = node;
        return { k: 'var', n: accParamName, ty: f.ret };
      }
      if (!exprCalls(node, f.name) && !isTotalPureExprWithFns(node, fnsMap)) {
        return null;
      }
      if (node.k === 'var') {
        const vTy = scopeTys.get(node.n) ?? node.ty;
        let idx = capIndex.get(node.n);
        if (idx === undefined) {
          idx = capNames.length;
          capNames.push(node.n);
          capVars.push({ k: 'var', n: node.n, ty: vTy });
          capTys.push(vTy);
          capIndex.set(node.n, idx);
        }
        return { k: 'var', n: `__rf_c${idx}`, ty: vTy };
      }
      let ok = true;
      const mapped = withChildren(node, (ch) => {
        if (!ok) return ch;
        const next = buildTemplate(ch);
        if (next === null) {
          ok = false;
          return ch;
        }
        return next;
      });
      return ok ? mapped : null;
    };

    const template = buildTemplate(e);
    if (template === null || foundRec === null || capVars.length < 1 || capVars.length > 6) return null;
    return { template, capturedVars: capVars, capturedTys: capTys, recCall: foundRec };
  };

  const rewriteStmt = (s: Stmt, scopeTys: ReadonlyMap<string, Ty>): Stmt => {
    if (rfState.failed) return s;
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name)) {
          rfState.failed = true;
          return s;
        }
        const nextScope = new Map(scopeTys);
        nextScope.set(s.n, s.ty);
        return { ...s, body: rewriteStmt(s.body, nextScope) };
      }
      case 'match': {
        const arms = s.arms.map((a) => {
          const nextScope = new Map(scopeTys);
          for (const b of a.binds) nextScope.set(b.n, b.ty);
          return { ...a, body: rewriteStmt(a.body, nextScope) };
        });
        const dflt = s.dflt !== null ? rewriteStmt(s.dflt, scopeTys) : null;
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return s;
        if (s.e.k === 'call' && s.e.f === f.name) {
          if (s.e.args.some((a) => exprCalls(a, f.name))) rfState.failed = true;
          return s;
        }
        const step = extractCompoundStep(s.e, scopeTys);
        if (step === null) {
          rfState.failed = true;
          return s;
        }
        if (rfState.tpl === null || rfState.tys === null) {
          rfState.tpl = step.template;
          rfState.tys = step.capturedTys;
        } else {
          const prevTys = rfState.tys;
          if (
            prevTys.length !== step.capturedTys.length ||
            !prevTys.every((t, i) => {
              const other = step.capturedTys[i];
              return other !== undefined && sameTy(t, other);
            }) ||
            !exprStructEqGeneral(rfState.tpl, step.template)
          ) {
            rfState.failed = true;
            return s;
          }
        }
        rfState.sawStep = true;
        return {
          k: 'ret',
          e: { k: 'call', f: helperName, args: [...step.capturedVars, step.recCall] },
        };
      }
    }
  };

  const initScope = new Map<string, Ty>();
  for (const p of f.params) initScope.set(p.name, p.ty);
  const nextBody = rewriteStmt(f.body, initScope);
  if (rfState.failed || !rfState.sawStep || rfState.tpl === null || rfState.tys === null) return null;

  const helperParams: Param[] = [
    ...rfState.tys.map((ty, i) => ({
      name: `__rf_c${i}`,
      rawName: `c${i}`,
      ty,
      v: firstParam.v,
    })),
    {
      name: accParamName,
      rawName: 'acc',
      ty: f.ret,
      v: firstParam.v,
    },
  ];
  const helper: Fn = {
    name: helperName,
    params: helperParams,
    ret: f.ret,
    body: { k: 'ret', e: rfState.tpl },
    recursive: false,
    tailRecursive: false,
  };
  const rewrittenFn: Fn = { ...f, body: nextBody };
  const extMap = new Map<string, Fn>(fnsMap);
  extMap.set(helperName, helper);
  const spec = tryDetectRightFold(extMap, rewrittenFn);
  if (spec === undefined) return null;
  return { helper, fn: rewrittenFn, spec };
}
