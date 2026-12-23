// Option-TRMC wrapper discovery and tail-modulo-Some step detection.
import { adtCtors } from '../../../frontend.js';
import {
  type AdtTy,
  type Expr,
  exprCalls,
  type Fn,
  type OptionTrmcSpec,
  type Stmt,
  type Ty,
  tyName,
} from '../../../ir.js';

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
