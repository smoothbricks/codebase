// Multi-field Record-TRMC, Option-TRMC, and general Right-Fold detection.
import { adtCtors } from '../frontend.js';
import { extractCtorFieldStepUpdates, type RecordProjectionInfo } from '../interproc-superopt.js';
import {
  type AdtTy,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  NAT,
  type OptionTrmcSpec,
  type RecordFieldStepOp,
  type RecordTrmcAddField,
  type RecordTrmcListField,
  type RecordTrmcSpec,
  type RecordTrmcWrapperDef,
  type RightFoldCapturedArg,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  substExpr,
  type Ty,
  tyName,
  U32,
} from '../ir.js';

export type DetectedRecordStepWrapper = {
  readonly fnName: string;
  readonly adtName: string;
  readonly def: RecordTrmcWrapperDef;
};

export function detectRecordStepWrappers(
  fns: ReadonlyMap<string, Fn>,
  projs: ReadonlyMap<string, RecordProjectionInfo>,
): Map<string, DetectedRecordStepWrapper> {
  const out = new Map<string, DetectedRecordStepWrapper>();
  for (const f of fns.values()) {
    if (f.recursive || f.params.length < 2 || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    const onlyCtor = ctors[0];
    if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) continue;
    let hasSelfAdtField = false;
    for (let fi = 0; fi < onlyCtor.fields.length; fi++) {
      const fl = onlyCtor.fields[fi];
      if (fl !== undefined && fl.ty.k === 'adt' && tyName(fl.ty) === adtN) {
        hasSelfAdtField = true;
        break;
      }
    }
    if (hasSelfAdtField) continue;

    let recIdx = -1;
    let adtParamCount = 0;
    for (let j = 0; j < f.params.length; j++) {
      const p = f.params[j];
      if (p !== undefined && p.ty.k === 'adt' && tyName(p.ty) === adtN) {
        recIdx = j;
        adtParamCount++;
      }
    }
    if (adtParamCount !== 1) continue;
    const recParam = f.params[recIdx];
    if (recParam === undefined) continue;

    let updates: RecordFieldStepOp[] | null = null;
    const arm0 = f.body.k === 'match' && f.body.arms.length === 1 ? f.body.arms[0] : undefined;
    if (
      f.body.k === 'match' &&
      f.body.scrut === recParam.name &&
      f.body.dflt === null &&
      arm0 !== undefined &&
      arm0.ctor === onlyCtor.name &&
      arm0.binds.length === onlyCtor.fields.length &&
      arm0.body.k === 'ret'
    ) {
      const bindList = arm0.binds;
      updates = extractCtorFieldStepUpdates(
        arm0.body.e,
        f.ret,
        (x, fieldIdx) => x.k === 'var' && x.n === bindList[fieldIdx]?.n,
        (payload) => {
          if (exprReadsVar(payload, recParam.name)) return true;
          for (let bi = 0; bi < bindList.length; bi++) {
            const bn = bindList[bi]?.n;
            if (bn !== undefined && exprReadsVar(payload, bn)) return true;
          }
          return false;
        },
      );
    } else if (f.body.k === 'ret') {
      updates = extractCtorFieldStepUpdates(
        f.body.e,
        f.ret,
        (x, fieldIdx) => {
          if (x.k !== 'call' || x.args.length !== 1) return false;
          const pi = projs.get(x.f);
          return (
            pi !== undefined &&
            pi.adtName === adtN &&
            pi.fieldIdx === fieldIdx &&
            x.args[0]?.k === 'var' &&
            x.args[0].n === recParam.name
          );
        },
        (payload) => exprReadsVar(payload, recParam.name),
      );
    }
    if (updates !== null) {
      let hasNonId = false;
      for (let ui = 0; ui < updates.length; ui++) {
        if (updates[ui]?.k !== 'id') {
          hasNonId = true;
          break;
        }
      }
      if (hasNonId) {
        out.set(f.name, {
          fnName: f.name,
          adtName: adtN,
          def: { recIdx, params: f.params, updates },
        });
      }
    }
  }
  return out;
}

export type MatchedRecordTrmcStep = {
  readonly updates: readonly RecordFieldStepOp[];
  readonly selfArgs: readonly Expr[];
};

export function matchRecordTrmcStmt(s: Stmt, selfName: string, spec: RecordTrmcSpec): MatchedRecordTrmcStep | null {
  if (
    s.k === 'let' &&
    s.body.k === 'ret' &&
    s.e.k === 'call' &&
    s.e.f === selfName &&
    !s.e.args.some((a) => exprCalls(a, selfName))
  ) {
    const recVar = s.n;
    const updates = extractCtorFieldStepUpdates(
      s.body.e,
      spec.adt,
      (x, fieldIdx) =>
        x.k === 'call' &&
        x.args.length === 1 &&
        spec.projMap.get(x.f) === fieldIdx &&
        x.args[0]?.k === 'var' &&
        x.args[0].n === recVar,
      (payload) => exprReadsVar(payload, recVar) || exprCalls(payload, selfName),
    );
    if (updates !== null && updates.some((u) => u.k !== 'id')) {
      return { updates, selfArgs: s.e.args };
    }
    return null;
  }
  if (s.k === 'ret') {
    if (s.e.k === 'call' && s.e.f !== selfName) {
      const callArgs = s.e.args;
      const w = spec.wrappers.get(s.e.f);
      if (w !== undefined && callArgs.length === w.params.length) {
        const recArg = callArgs[w.recIdx];
        if (
          recArg !== undefined &&
          recArg.k === 'call' &&
          recArg.f === selfName &&
          !recArg.args.some((a) => exprCalls(a, selfName)) &&
          callArgs.every((a, j) => j === w.recIdx || !exprCalls(a, selfName))
        ) {
          const subst = new Map<string, Expr>();
          w.params.forEach((p, j) => {
            const arg = callArgs[j];
            if (j !== w.recIdx && arg !== undefined) subst.set(p.name, arg);
          });
          const instUpdates: RecordFieldStepOp[] = w.updates.map((u) => {
            if (u.k === 'cons') return { k: 'cons', elem: substExpr(u.elem, subst) };
            if (u.k === 'add') return { k: 'add', delta: substExpr(u.delta, subst), scalarKind: u.scalarKind };
            return u;
          });
          return { updates: instUpdates, selfArgs: recArg.args };
        }
      }
    }
    if (s.e.k === 'ctor' && spec.fields.length === 1) {
      let foundSelfArgs: readonly Expr[] | null = null;
      const updates = extractCtorFieldStepUpdates(
        s.e,
        spec.adt,
        (x, fieldIdx) => {
          if (
            x.k === 'call' &&
            x.args.length === 1 &&
            spec.projMap.get(x.f) === fieldIdx &&
            x.args[0]?.k === 'call' &&
            x.args[0].f === selfName &&
            !x.args[0].args.some((a) => exprCalls(a, selfName))
          ) {
            foundSelfArgs = x.args[0].args;
            return true;
          }
          return false;
        },
        (payload) => exprCalls(payload, selfName),
      );
      if (updates !== null && foundSelfArgs !== null && updates.some((u) => u.k !== 'id')) {
        return { updates, selfArgs: foundSelfArgs };
      }
    }
  }
  return null;
}

export function tryDetectRecordTrmc(
  projs: ReadonlyMap<string, RecordProjectionInfo>,
  wrappers: ReadonlyMap<string, DetectedRecordStepWrapper>,
  f: Fn,
): RecordTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') {
    return undefined;
  }
  const adtN = tyName(f.ret);
  const ctors = adtCtors(f.ret);
  const onlyCtor = ctors[0];
  if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) return undefined;
  if (onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)) return undefined;

  const projMap = new Map<string, number>();
  for (const [fnName, info] of projs) {
    if (info.adtName === adtN) projMap.set(fnName, info.fieldIdx);
  }
  const wrapperMap = new Map<string, RecordTrmcWrapperDef>();
  for (const [fnName, w] of wrappers) {
    if (w.adtName === adtN) wrapperMap.set(fnName, w.def);
  }
  if (projMap.size === 0 && wrapperMap.size === 0) return undefined;

  const probeSpec: RecordTrmcSpec = {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields: [],
    addFields: [],
    projMap,
    wrappers: wrapperMap,
  };

  const seenListIdxs = new Set<number>();
  const seenAddIdxs = new Set<number>();
  let sawModStep = false;

  const check = (s: Stmt): boolean => {
    const step = matchRecordTrmcStmt(s, f.name, probeSpec);
    if (step !== null) {
      step.updates.forEach((u, idx) => {
        if (u.k === 'cons') seenListIdxs.add(idx);
        else if (u.k === 'add') seenAddIdxs.add(idx);
      });
      sawModStep = true;
      return true;
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret':
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        return false;
    }
  };
  if (!check(f.body) || !sawModStep || seenListIdxs.size === 0) return undefined;
  for (const idx of seenListIdxs) {
    if (seenAddIdxs.has(idx)) return undefined;
  }
  const listFields: RecordTrmcListField[] = [];
  const addFields: RecordTrmcAddField[] = [];
  onlyCtor.fields.forEach((fl, idx) => {
    if (seenListIdxs.has(idx) && fl.ty.k === 'list') {
      listFields.push({ idx, name: fl.name, elTy: fl.ty.el });
    } else if (seenAddIdxs.has(idx) && (fl.ty.k === 'nat' || fl.ty.k === 'u32')) {
      addFields.push({ idx, name: fl.name, ty: fl.ty, scalarKind: fl.ty.k });
    }
  });
  if (listFields.length !== seenListIdxs.size || addFields.length !== seenAddIdxs.size) return undefined;
  return {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields,
    addFields,
    projMap,
    wrappers: wrapperMap,
  };
}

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

export function tryDetectRightFold(fnsMap: ReadonlyMap<string, Fn>, f: Fn): RightFoldSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return undefined;
  let proto: RightFoldSpec | undefined;
  let sawStep = false;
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
  return proto;
}
