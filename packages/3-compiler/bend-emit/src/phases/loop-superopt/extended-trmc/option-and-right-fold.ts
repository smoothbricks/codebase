// Option-TRMC detection and general/compound Right-Fold detection & step outlining.
import { adtCtors } from '../../frontend.js';
import {
  type AdtTy,
  children,
  type Expr,
  exprCalls,
  exprStructEqGeneral,
  type Fn,
  id,
  isTotalPureExprWithFns,
  NAT,
  type OptionTrmcSpec,
  type Param,
  type RightFoldCapturedArg,
  type RightFoldInvariantArg,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  type Ty,
  tyName,
  U32,
  withChildren,
} from '../../ir.js';

export type DetectedOptionConsWrapper = {
  readonly fnName: string;
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly noneCtor: string;
  readonly someCtor: string;
  readonly someFieldName: string;
  readonly elTy: Ty;
  readonly elemIdx: number;
  readonly recIdx: number;
};

export function detectOptionConsWrappers(fns: ReadonlyMap<string, Fn>): Map<string, DetectedOptionConsWrapper> {
  const out = new Map<string, DetectedOptionConsWrapper>();
  for (const f of fns.values()) {
    const [p0, p1] = f.params;
    if (f.recursive || f.params.length !== 2 || p0 === undefined || p1 === undefined || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    if (ctors.length !== 2) continue;
    if (ctors.some((c) => c.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN))) continue;
    const noneInfo = ctors.find((c) => c.fields.length === 0);
    const someInfo = ctors.find((c) => c.fields.length === 1 && c.fields[0]?.ty.k === 'list');
    const someField = someInfo?.fields[0];
    if (noneInfo === undefined || someInfo === undefined || someField === undefined || someField.ty.k !== 'list') {
      continue;
    }
    const p0IsRec = p0.ty.k === 'adt' && tyName(p0.ty) === adtN;
    const p1IsRec = p1.ty.k === 'adt' && tyName(p1.ty) === adtN;
    if (p0IsRec === p1IsRec) continue;
    const recIdx = p0IsRec ? 0 : 1;
    const elemIdx = 1 - recIdx;
    const recParam = recIdx === 0 ? p0 : p1;
    const elemParam = elemIdx === 0 ? p0 : p1;
    if (tyName(someField.ty.el) !== tyName(elemParam.ty)) continue;
    if (f.body.k !== 'match' || f.body.scrut !== recParam.name || f.body.dflt !== null || f.body.arms.length !== 2) {
      continue;
    }
    const noneArm = f.body.arms.find((a) => a.ctor === noneInfo.name);
    const someArm = f.body.arms.find((a) => a.ctor === someInfo.name);
    const listBind = someArm?.binds[0];
    if (
      noneArm?.binds.length !== 0 ||
      noneArm.body.k !== 'ret' ||
      noneArm.body.e.k !== 'ctor' ||
      noneArm.body.e.ctor !== noneInfo.name ||
      noneArm.body.e.args.length !== 0 ||
      someArm === undefined ||
      someArm.binds.length !== 1 ||
      listBind === undefined ||
      someArm.body.k !== 'ret' ||
      someArm.body.e.k !== 'ctor' ||
      someArm.body.e.ctor !== someInfo.name ||
      someArm.body.e.args.length !== 1
    ) {
      continue;
    }
    const someArg = someArm.body.e.args[0];
    if (
      someArg?.k === 'cons' &&
      someArg.h.k === 'var' &&
      someArg.h.n === elemParam.name &&
      someArg.t.k === 'var' &&
      someArg.t.n === listBind.n
    ) {
      out.set(f.name, {
        fnName: f.name,
        adt: f.ret,
        adtName: adtN,
        noneCtor: noneInfo.name,
        someCtor: someInfo.name,
        someFieldName: someField.name,
        elTy: someField.ty.el,
        elemIdx,
        recIdx,
      });
    }
  }
  return out;
}

export function matchOptionTrmcStep(
  e: Expr,
  selfName: string,
  spec: OptionTrmcSpec,
): { readonly elem: Expr; readonly selfArgs: readonly Expr[] } | null {
  if (e.k !== 'call' || e.args.length !== 2) return null;
  const w = spec.wrappers.get(e.f);
  if (w === undefined) return null;
  const elem = e.args[w.elemIdx];
  const rec = e.args[w.recIdx];
  if (
    elem === undefined ||
    rec === undefined ||
    rec.k !== 'call' ||
    rec.f !== selfName ||
    exprCalls(elem, selfName) ||
    rec.args.some((a) => exprCalls(a, selfName))
  ) {
    return null;
  }
  return { elem, selfArgs: rec.args };
}

export function tryDetectOptionTrmc(
  optWrappers: ReadonlyMap<string, DetectedOptionConsWrapper>,
  f: Fn,
): OptionTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt' || optWrappers.size === 0) {
    return undefined;
  }
  const adtN = tyName(f.ret);
  let proto: DetectedOptionConsWrapper | undefined;
  const matching = new Map<string, { readonly elemIdx: number; readonly recIdx: number }>();
  let sawStep = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        if (s.e.k === 'call' && s.e.args.length === 2) {
          const w = optWrappers.get(s.e.f);
          if (w === undefined || w.adtName !== adtN) return false;
          const elem = s.e.args[w.elemIdx];
          const rec = s.e.args[w.recIdx];
          if (
            elem === undefined ||
            rec === undefined ||
            rec.k !== 'call' ||
            rec.f !== f.name ||
            exprCalls(elem, f.name) ||
            rec.args.some((a) => exprCalls(a, f.name))
          ) {
            return false;
          }
          proto = w;
          matching.set(w.fnName, { elemIdx: w.elemIdx, recIdx: w.recIdx });
          sawStep = true;
          return true;
        }
        return false;
      }
    }
  };
  if (!check(f.body) || !sawStep || proto === undefined) return undefined;
  return {
    adt: proto.adt,
    noneCtor: proto.noneCtor,
    someCtor: proto.someCtor,
    someFieldName: proto.someFieldName,
    elTy: proto.elTy,
    wrappers: matching,
  };
}

export function matchRightFoldStep(
  e: Expr,
  selfName: string,
  spec: RightFoldSpec,
): { readonly capturedExprs: readonly Expr[]; readonly selfArgs: readonly Expr[] } | null {
  if (spec.k === 'call') {
    if (e.k !== 'call' || e.f !== spec.stepFn || e.args.length !== spec.totalArity) return null;
    const rec = e.args[spec.recIdx];
    if (rec === undefined || rec.k !== 'call' || rec.f !== selfName || rec.args.some((a) => exprCalls(a, selfName))) {
      return null;
    }
    for (const inv of spec.invariantArgs ?? []) {
      const arg = e.args[inv.argIdx];
      if (arg === undefined || arg.k !== 'var' || arg.n !== inv.paramName) return null;
    }
    const capturedExprs: Expr[] = [];
    for (const c of spec.captured) {
      const arg = e.args[c.argIdx];
      if (arg === undefined || exprCalls(arg, selfName)) return null;
      capturedExprs.push(arg);
    }
    return { capturedExprs, selfArgs: rec.args };
  }
  if (e.k !== spec.binKind || e.op !== spec.op) return null;
  const rec = spec.recIdx === 0 ? e.a : e.b;
  const other = spec.recIdx === 0 ? e.b : e.a;
  if (
    rec.k !== 'call' ||
    rec.f !== selfName ||
    rec.args.some((a) => exprCalls(a, selfName)) ||
    exprCalls(other, selfName)
  ) {
    return null;
  }
  return { capturedExprs: [other], selfArgs: rec.args };
}

function findInvariantScalarParams(f: Fn): Map<string, number> {
  const candidates = new Map<string, number>();
  f.params.forEach((p, idx) => {
    if (p.ty.k === 'nat' || p.ty.k === 'u32' || p.ty.k === 'bool') {
      candidates.set(p.name, idx);
    }
  });
  if (candidates.size === 0) return candidates;
  const walkExpr = (e: Expr): void => {
    if (e.k === 'call' && e.f === f.name) {
      for (const [pName, pIdx] of candidates) {
        const arg = e.args[pIdx];
        if (arg === undefined || arg.k !== 'var' || arg.n !== pName) {
          candidates.delete(pName);
        }
      }
    }
    for (const ch of children(e)) walkExpr(ch);
  };
  const walkStmt = (s: Stmt): void => {
    if (candidates.size === 0) return;
    switch (s.k) {
      case 'unreachable':
        return;
      case 'ret':
        walkExpr(s.e);
        return;
      case 'let':
        candidates.delete(s.n);
        walkExpr(s.e);
        walkStmt(s.body);
        return;
      case 'match':
        for (const a of s.arms) {
          for (const b of a.binds) candidates.delete(b.n);
          walkStmt(a.body);
        }
        if (s.dflt !== null) walkStmt(s.dflt);
        return;
    }
  };
  walkStmt(f.body);
  return candidates;
}

export function tryDetectRightFold(fnsMap: ReadonlyMap<string, Fn>, f: Fn): RightFoldSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return undefined;
  let proto: RightFoldSpec | undefined;
  let sawStep = false;
  const callStepArgs: (readonly Expr[])[] = [];
  const sameSpec = (a: RightFoldSpec, b: RightFoldSpec): boolean => {
    if (a.k !== b.k) return false;
    if (a.k === 'call' && b.k === 'call') {
      return a.stepFn === b.stepFn && a.totalArity === b.totalArity && a.recIdx === b.recIdx;
    }
    if (a.k === 'bin' && b.k === 'bin') {
      return a.binKind === b.binKind && a.op === b.op && a.recIdx === b.recIdx;
    }
    return false;
  };
  const check = (s: Stmt): number => {
    switch (s.k) {
      case 'unreachable':
        return 1;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body) === 1 ? 1 : 0;
      case 'match':
        return s.arms.every((a) => check(a.body) === 1) && (s.dflt === null || check(s.dflt) === 1) ? 1 : 0;
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return 1;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name)) ? 1 : 0;
        }
        if (s.e.k === 'call' && s.e.f !== f.name) {
          const helper = fnsMap.get(s.e.f);
          if (
            helper === undefined ||
            helper.params.length < 2 ||
            helper.params.length !== s.e.args.length ||
            !sameTy(helper.ret, f.ret)
          ) {
            return 0;
          }
          let recIdx = -1;
          for (let i = 0; i < s.e.args.length; i++) {
            const arg = s.e.args[i];
            if (arg !== undefined && exprCalls(arg, f.name)) {
              if (recIdx !== -1) return 0;
              recIdx = i;
            }
          }
          if (recIdx < 0) return 0;
          const recArg = s.e.args[recIdx];
          const recParam = helper.params[recIdx];
          if (
            recArg === undefined ||
            recParam === undefined ||
            !sameTy(recParam.ty, f.ret) ||
            recArg.k !== 'call' ||
            recArg.f !== f.name ||
            recArg.args.some((a) => exprCalls(a, f.name))
          ) {
            return 0;
          }
          const captured: RightFoldCapturedArg[] = [];
          for (let i = 0; i < helper.params.length; i++) {
            if (i === recIdx) continue;
            const hp = helper.params[i];
            if (hp === undefined) return 0;
            captured.push({ argIdx: i, ty: hp.ty });
          }
          const cand: RightFoldSpec = {
            k: 'call',
            stepFn: s.e.f,
            totalArity: helper.params.length,
            recIdx,
            captured,
          };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          callStepArgs.push(s.e.args);
          sawStep = true;
          return 1;
        }
        if ((s.e.k === 'natbin' && f.ret.k === 'nat') || (s.e.k === 'u32bin' && f.ret.k === 'u32')) {
          const aCalls = exprCalls(s.e.a, f.name);
          const bCalls = exprCalls(s.e.b, f.name);
          if (aCalls === bCalls) return 0;
          const recIdx: 0 | 1 = aCalls ? 0 : 1;
          const rec = aCalls ? s.e.a : s.e.b;
          if (rec.k !== 'call' || rec.f !== f.name || rec.args.some((a) => exprCalls(a, f.name))) return 0;
          const cand: RightFoldSpec =
            s.e.k === 'natbin'
              ? { k: 'bin', binKind: 'natbin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: NAT }] }
              : { k: 'bin', binKind: 'u32bin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: U32 }] };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          sawStep = true;
          return 1;
        }
        return 0;
      }
    }
  };
  if (check(f.body) !== 1 || !sawStep || proto === undefined) return undefined;
  if (proto.k === 'call' && proto.captured.length >= 2 && callStepArgs.length > 0) {
    const invParams = findInvariantScalarParams(f);
    if (invParams.size > 0) {
      const dynamicCaptured: RightFoldCapturedArg[] = [];
      const invariantArgs: RightFoldInvariantArg[] = [];
      for (const c of proto.captured) {
        const firstArg = callStepArgs[0]?.[c.argIdx];
        const pIdx = firstArg?.k === 'var' ? invParams.get(firstArg.n) : undefined;
        const allSame =
          pIdx !== undefined &&
          firstArg?.k === 'var' &&
          callStepArgs.every((args) => {
            const a = args[c.argIdx];
            return a !== undefined && a.k === 'var' && a.n === firstArg.n;
          });
        if (allSame && firstArg?.k === 'var' && pIdx !== undefined) {
          invariantArgs.push({ argIdx: c.argIdx, paramIdx: pIdx, paramName: firstArg.n });
        } else {
          dynamicCaptured.push(c);
        }
      }
      // Keep at least 1 dynamic lane if all lanes happened to be invariant so every backend has a concrete frame slot.
      if (dynamicCaptured.length === 0 && invariantArgs.length > 0) {
        const restored = invariantArgs.pop();
        const origCap = restored !== undefined ? proto.captured.find((c) => c.argIdx === restored.argIdx) : undefined;
        if (origCap !== undefined) dynamicCaptured.push(origCap);
      }
      if (invariantArgs.length > 0) {
        return { ...proto, captured: dynamicCaptured, invariantArgs };
      }
    }
  }
  return proto;
}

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
