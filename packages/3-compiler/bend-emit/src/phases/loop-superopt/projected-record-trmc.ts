// Interprocedural scalar/single-field specialization of Record-TRMC callees to elide dead heap-list accumulators.
import { simplifyCanonicalFn } from '../canonical-superopt.js';
import type { RecordProjectionInfo } from '../interproc-superopt.js';
import {
  calls,
  type Expr,
  exprCalls,
  type Fn,
  id,
  isSelfTailRecursive,
  nextTempUidForFn,
  type RecordTrmcSpec,
  type Stmt,
  stmtReadsVar,
  type Ty,
  tyName,
  withChildren,
} from '../ir.js';
import { tryPromoteAdditiveTailRec } from './additive-monoid.js';
import { isSelfTrmc } from './diff-list.js';
import { matchRecordTrmcStmt } from './extended-trmc.js';

function synthesizeProjectedRecordTrmcFn(
  callee: Fn,
  spec: RecordTrmcSpec,
  fieldIdx: number,
  fieldTy: Ty,
  specName: string,
  allFns: ReadonlyMap<string, Fn>,
): Fn | null {
  const uid = { n: nextTempUidForFn(callee) };
  let ok = true;

  const xfStmt = (st: Stmt): Stmt => {
    if (!ok) return st;
    const recStep = matchRecordTrmcStmt(st, callee.name, spec);
    if (recStep !== null) {
      const u = recStep.updates[fieldIdx];
      if (u === undefined) {
        ok = false;
        return st;
      }
      const selfCall: Expr = { k: 'call', f: specName, args: [...recStep.selfArgs] };
      if (u.k === 'id') return { k: 'ret', e: selfCall };
      if (u.k === 'add') {
        return {
          k: 'ret',
          e:
            u.scalarKind === 'u32'
              ? { k: 'u32bin', op: 'add', a: u.delta, b: selfCall }
              : { k: 'natbin', op: 'add', a: u.delta, b: selfCall },
        };
      }
      if (u.k === 'cons' && fieldTy.k === 'list') {
        return { k: 'ret', e: { k: 'cons', el: fieldTy.el, h: u.elem, t: selfCall } };
      }
      ok = false;
      return st;
    }
    switch (st.k) {
      case 'unreachable':
        return st;
      case 'let':
        if (exprCalls(st.e, callee.name)) {
          ok = false;
          return st;
        }
        return { ...st, body: xfStmt(st.body) };
      case 'match':
        return {
          ...st,
          arms: st.arms.map((a) => ({ ...a, body: xfStmt(a.body) })),
          dflt: st.dflt !== null ? xfStmt(st.dflt) : null,
        };
      case 'ret': {
        if (st.e.k === 'call' && st.e.f === callee.name) {
          if (st.e.args.some((a) => exprCalls(a, callee.name))) {
            ok = false;
            return st;
          }
          return { k: 'ret', e: { k: 'call', f: specName, args: [...st.e.args] } };
        }
        if (exprCalls(st.e, callee.name)) {
          ok = false;
          return st;
        }
        if (st.e.k === 'ctor' && st.e.ctor === spec.ctor) {
          const direct = st.e.args[fieldIdx];
          if (direct !== undefined) return { k: 'ret', e: direct };
        }
        const baseTmp = `__pbase_${uid.n++}`;
        const binds = spec.fields.map((fl, fi) => ({ n: `__pf_${uid.n}_${fi}`, ty: fl.ty }));
        uid.n += 1;
        const targetBind = binds[fieldIdx];
        if (targetBind === undefined) {
          ok = false;
          return st;
        }
        return {
          k: 'let',
          n: baseTmp,
          ty: spec.adt,
          e: st.e,
          body: {
            k: 'match',
            scrut: baseTmp,
            ty: spec.adt,
            arms: [
              {
                ctor: spec.ctor,
                binds,
                body: { k: 'ret', e: { k: 'var', n: targetBind.n, ty: fieldTy } },
              },
            ],
            dflt: null,
          },
        };
      }
    }
  };

  const xfBody = xfStmt(callee.body);
  if (!ok) return null;

  const rawFn: Fn = {
    name: specName,
    params: callee.params,
    ret: fieldTy,
    body: xfBody,
    recursive: true,
    tailRecursive: false,
  };
  const simplified = simplifyCanonicalFn(rawFn, allFns);
  const rec = calls(simplified.body).includes(specName);
  const withTco: Fn = {
    ...simplified,
    recursive: rec,
    tailRecursive: rec && isSelfTailRecursive(simplified),
  };
  const promoted = tryPromoteAdditiveTailRec(withTco);
  return isSelfTrmc(promoted) ? { ...promoted, trmc: true } : promoted;
}

export function specializeProjectedRecordTrmcCalls(
  fns: readonly Fn[],
  recProjs: ReadonlyMap<string, RecordProjectionInfo>,
): Fn[] {
  const fnMap = new Map(fns.map((f) => [f.name, f]));
  const usedNames = new Set(fns.map((f) => f.name));
  const usedIds = new Set(fns.map((f) => id(f.name)));
  const synthCache = new Map<string, Fn | null>();
  const synthesizedByCallee = new Map<string, Fn[]>();
  let anyRewritten = false;

  const resolveProjectedCallee = (calleeName: string, fieldIdx: number): Fn | null => {
    const cacheKey = `${calleeName}::${fieldIdx}`;
    if (synthCache.has(cacheKey)) return synthCache.get(cacheKey) ?? null;
    const callee = fnMap.get(calleeName);
    const spec = callee?.recordTrmc;
    const field = spec?.fields[fieldIdx];
    if (
      callee === undefined ||
      spec === undefined ||
      field === undefined ||
      !spec.listFields.some((lf) => lf.idx !== fieldIdx)
    ) {
      synthCache.set(cacheKey, null);
      return null;
    }
    let specName = `${callee.name}__proj_${fieldIdx}`;
    while (usedNames.has(specName) || usedIds.has(id(specName))) {
      specName = `${specName}_p`;
    }
    usedNames.add(specName);
    usedIds.add(id(specName));
    const built = synthesizeProjectedRecordTrmcFn(callee, spec, fieldIdx, field.ty, specName, fnMap);
    synthCache.set(cacheKey, built);
    if (built !== null) {
      const bucket = synthesizedByCallee.get(calleeName) ?? [];
      bucket.push(built);
      synthesizedByCallee.set(calleeName, bucket);
    }
    return built;
  };

  const rewriteExpr = (root: Expr, selfFnName: string): Expr => {
    const stepped = withChildren(root, (ch) => rewriteExpr(ch, selfFnName));
    if (stepped.k !== 'call' || stepped.args.length !== 1) return stepped;
    const proj = recProjs.get(stepped.f);
    const inner = stepped.args[0];
    if (proj === undefined || inner === undefined || inner.k !== 'call' || inner.f === selfFnName) {
      return stepped;
    }
    const callee = fnMap.get(inner.f);
    if (
      callee?.recordTrmc === undefined ||
      callee.params.length !== inner.args.length ||
      tyName(callee.recordTrmc.adt) !== proj.adtName
    ) {
      return stepped;
    }
    const specFn = resolveProjectedCallee(inner.f, proj.fieldIdx);
    if (specFn === null) return stepped;
    anyRewritten = true;
    return { k: 'call', f: specFn.name, args: inner.args };
  };

  const rewriteStmt = (st: Stmt, selfFnName: string): Stmt => {
    switch (st.k) {
      case 'unreachable':
        return st;
      case 'ret':
        return { k: 'ret', e: rewriteExpr(st.e, selfFnName) };
      case 'let': {
        const nextE = rewriteExpr(st.e, selfFnName);
        if (
          nextE.k === 'call' &&
          nextE.f !== selfFnName &&
          st.body.k === 'match' &&
          st.body.scrut === st.n &&
          st.body.dflt === null &&
          st.body.arms.length === 1
        ) {
          const onlyArm = st.body.arms[0];
          const callee = fnMap.get(nextE.f);
          const spec = callee?.recordTrmc;
          if (
            onlyArm !== undefined &&
            callee !== undefined &&
            spec !== undefined &&
            callee.params.length === nextE.args.length &&
            onlyArm.ctor === spec.ctor &&
            onlyArm.binds.length === spec.fields.length &&
            !stmtReadsVar(onlyArm.body, st.n)
          ) {
            const liveIdxs: number[] = [];
            onlyArm.binds.forEach((b, bi) => {
              if (stmtReadsVar(onlyArm.body, b.n)) liveIdxs.push(bi);
            });
            if (liveIdxs.length === 1 && liveIdxs[0] !== undefined) {
              const targetIdx = liveIdxs[0];
              const targetBind = onlyArm.binds[targetIdx];
              const specFn = resolveProjectedCallee(nextE.f, targetIdx);
              if (targetBind !== undefined && specFn !== null) {
                anyRewritten = true;
                return {
                  k: 'let',
                  n: targetBind.n,
                  ty: specFn.ret,
                  e: { k: 'call', f: specFn.name, args: nextE.args },
                  body: rewriteStmt(onlyArm.body, selfFnName),
                };
              }
            }
          }
        }
        return { ...st, e: nextE, body: rewriteStmt(st.body, selfFnName) };
      }
      case 'match':
        return {
          ...st,
          arms: st.arms.map((a) => ({ ...a, body: rewriteStmt(a.body, selfFnName) })),
          dflt: st.dflt !== null ? rewriteStmt(st.dflt, selfFnName) : null,
        };
    }
  };

  const rewritten = fns.map((f) => ({ ...f, body: rewriteStmt(f.body, f.name) }));
  if (!anyRewritten) return [...fns];

  const out: Fn[] = [];
  for (const f of rewritten) {
    out.push(f);
    const extras = synthesizedByCallee.get(f.name);
    if (extras !== undefined) {
      for (const ex of extras) out.push(ex);
    }
  }
  return out;
}
