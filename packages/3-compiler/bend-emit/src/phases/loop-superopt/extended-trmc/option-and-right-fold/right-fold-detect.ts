// General scalar/call Right-Fold step matching and invariant parameter discovery.
import {
  children,
  type Expr,
  exprCalls,
  type Fn,
  NAT,
  type RightFoldCapturedArg,
  type RightFoldInvariantArg,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  U32,
} from '../../../ir.js';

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
