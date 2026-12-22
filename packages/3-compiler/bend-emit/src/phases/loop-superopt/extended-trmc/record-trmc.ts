// Multi-field Record-TRMC wrapper detection, step matching, and promotion.
import { adtCtors } from '../../frontend.js';
import { extractCtorFieldStepUpdates, type RecordProjectionInfo } from '../../interproc-superopt.js';
import {
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  type RecordFieldStepOp,
  type RecordTrmcAddField,
  type RecordTrmcListField,
  type RecordTrmcSpec,
  type RecordTrmcWrapperDef,
  type Stmt,
  substExpr,
  tyName,
} from '../../ir.js';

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
