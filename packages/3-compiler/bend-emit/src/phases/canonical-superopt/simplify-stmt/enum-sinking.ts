// Lazy nullary-enum multiplexer splicing (e.g. Ord `then`/`cmp`) and trichotomous Bool-if collapse.
import { adtCtors } from '../../frontend.js';
import {
  type AdtTy,
  type Arm,
  type Expr,
  exprCalls,
  exprStructEq,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExprWithFns,
  sameTy,
  type Stmt,
  stmtNodeCount,
  stmtReadsVar,
  stmtStructEq,
  substAndAlphaStmt,
  type Ty,
} from '../../ir.js';
import { canonicalizeMatchDefaults, countRawVarUsesStmt, isCanonicalCheapAtom } from './eta-and-specialize.js';

export function tryCollapseTrichotomousBoolIf(
  letName: string,
  nextE: Expr,
  nextBody: Stmt,
  fns: ReadonlyMap<string, Fn> | undefined,
): Stmt | null {
  if (nextE.k !== 'cmp' || (nextE.op !== '==' && nextE.op !== '!=')) return null;
  if (!isTotalPureExprWithFns(nextE.a, fns) || !isTotalPureExprWithFns(nextE.b, fns)) return null;
  if (nextBody.k !== 'match' || nextBody.scrut !== letName || !isExhaustiveBoolMatch(nextBody)) return null;
  const outerT = nextBody.arms.find((a) => a.ctor === 'True')?.body ?? nextBody.dflt;
  const outerF = nextBody.arms.find((a) => a.ctor === 'False')?.body ?? nextBody.dflt;
  if (outerT === null || outerF === null || stmtReadsVar(outerT, letName) || stmtReadsVar(outerF, letName)) {
    return null;
  }

  const eqStmt = nextE.op === '==' ? outerT : outerF;
  const neqStmt = nextE.op === '==' ? outerF : outerT;
  if (
    eqStmt.k === 'ret' &&
    eqStmt.e.k === 'bool' &&
    neqStmt.k === 'ret' &&
    neqStmt.e.k === 'cmp' &&
    neqStmt.e.ty === nextE.ty &&
    (neqStmt.e.op === '<' || neqStmt.e.op === '!=')
  ) {
    const sameRetPair =
      (exprStructEq(nextE.a, neqStmt.e.a) && exprStructEq(nextE.b, neqStmt.e.b)) ||
      (exprStructEq(nextE.a, neqStmt.e.b) && exprStructEq(nextE.b, neqStmt.e.a));
    if (sameRetPair) {
      if (!eqStmt.e.v) return neqStmt;
      if (neqStmt.e.op === '<') return { k: 'ret', e: { ...neqStmt.e, op: '<=' } };
    }
  }
  if (
    neqStmt.k !== 'let' ||
    neqStmt.ty.k !== 'bool' ||
    neqStmt.e.k !== 'cmp' ||
    neqStmt.e.ty !== nextE.ty ||
    (neqStmt.e.op !== '<' && neqStmt.e.op !== '!=') ||
    neqStmt.body.k !== 'match' ||
    neqStmt.body.scrut !== neqStmt.n ||
    !isExhaustiveBoolMatch(neqStmt.body)
  ) {
    return null;
  }
  const samePair =
    (exprStructEq(nextE.a, neqStmt.e.a) && exprStructEq(nextE.b, neqStmt.e.b)) ||
    (exprStructEq(nextE.a, neqStmt.e.b) && exprStructEq(nextE.b, neqStmt.e.a));
  if (!samePair) return null;

  const innerT = neqStmt.body.arms.find((a) => a.ctor === 'True')?.body ?? neqStmt.body.dflt;
  const innerF = neqStmt.body.arms.find((a) => a.ctor === 'False')?.body ?? neqStmt.body.dflt;
  if (innerT === null || innerF === null || stmtReadsVar(innerT, neqStmt.n) || stmtReadsVar(innerF, neqStmt.n)) {
    return null;
  }
  if (stmtStructEq(eqStmt, innerF)) {
    return neqStmt;
  }
  if (neqStmt.e.op === '<' && stmtStructEq(eqStmt, innerT)) {
    return { ...neqStmt, e: { ...neqStmt.e, op: '<=' } };
  }
  return null;
}

function normalizeSelfScrutEnumRets(s: Stmt, enumTy: AdtTy, knownScrutCtor: ReadonlyMap<string, string>): Stmt {
  switch (s.k) {
    case 'unreachable':
      return s;
    case 'ret': {
      if (s.e.k === 'var') {
        const c = knownScrutCtor.get(s.e.n);
        if (c !== undefined) return { k: 'ret', e: { k: 'ctor', ty: enumTy, ctor: c, args: [] } };
      }
      return s;
    }
    case 'let': {
      const nextMap = new Map(knownScrutCtor);
      nextMap.delete(s.n);
      return { ...s, body: normalizeSelfScrutEnumRets(s.body, enumTy, nextMap) };
    }
    case 'match': {
      const isTargetEnum = s.ty.k === 'adt' && sameTy(s.ty, enumTy);
      const arms = s.arms.map((a) => {
        const nextMap = new Map(knownScrutCtor);
        for (const b of a.binds) nextMap.delete(b.n);
        if (isTargetEnum && a.binds.length === 0) nextMap.set(s.scrut, a.ctor);
        return { ...a, body: normalizeSelfScrutEnumRets(a.body, enumTy, nextMap) };
      });
      const dflt = s.dflt !== null ? normalizeSelfScrutEnumRets(s.dflt, enumTy, knownScrutCtor) : null;
      return { ...s, arms, dflt };
    }
  }
}

export function trySpliceNullaryEnumCallMatch(
  fnCtx: Fn,
  letName: string,
  letTy: Ty,
  nextE: Expr,
  rawNextBody: Stmt,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
  depth: number,
): Stmt | null {
  if (depth >= 8 || fns === undefined || letTy.k !== 'adt' || nextE.k !== 'call') return null;
  if (fnCtx.recursive && nextE.args.some((a) => exprCalls(a, fnCtx.name))) return null;
  const ctors = adtCtors(letTy);
  if (ctors.length < 2 || !ctors.every((c) => c.fields.length === 0)) return null;

  const callee = fns.get(nextE.f);
  if (
    callee === undefined ||
    callee.recursive ||
    callee.params.length !== nextE.args.length ||
    callee.ret.k !== 'adt' ||
    !sameTy(callee.ret, letTy) ||
    stmtNodeCount(callee.body) > 32
  ) {
    return null;
  }

  const extractEnumBoolPredMap = (predName: string): Map<string, boolean> | null => {
    const predFn = fns.get(predName);
    const p0 = predFn?.params[0];
    if (
      predFn === undefined ||
      predFn.recursive ||
      predFn.params.length !== 1 ||
      p0 === undefined ||
      p0.ty.k !== 'adt' ||
      !sameTy(p0.ty, letTy) ||
      predFn.ret.k !== 'bool' ||
      predFn.body.k !== 'match' ||
      predFn.body.scrut !== p0.name
    ) {
      return null;
    }
    const pm = canonicalizeMatchDefaults(predFn.body);
    const pmArmByCtor = new Map(pm.arms.map((a) => [a.ctor, a.body]));
    const out = new Map<string, boolean>();
    for (const c of ctors) {
      const b = pmArmByCtor.get(c.name) ?? pm.dflt;
      if (b === null || b === undefined || b.k !== 'ret' || b.e.k !== 'bool') return null;
      out.set(c.name, b.e.v);
    }
    return out;
  };

  const armStmtByCtor = new Map<string, Stmt>();
  if (rawNextBody.k === 'match' && rawNextBody.scrut === letName) {
    const nextBody = canonicalizeMatchDefaults(rawNextBody);
    const nextArmByCtor = new Map(nextBody.arms.map((a) => [a.ctor, a.body]));
    for (const c of ctors) {
      const armStmt = nextArmByCtor.get(c.name) ?? nextBody.dflt;
      if (armStmt === null || armStmt === undefined || stmtReadsVar(armStmt, letName)) return null;
      armStmtByCtor.set(c.name, armStmt);
    }
  } else if (
    rawNextBody.k === 'let' &&
    rawNextBody.ty.k === 'bool' &&
    rawNextBody.e.k === 'call' &&
    rawNextBody.e.args.length === 1 &&
    rawNextBody.e.args[0]?.k === 'var' &&
    rawNextBody.e.args[0].n === letName &&
    rawNextBody.body.k === 'match' &&
    rawNextBody.body.scrut === rawNextBody.n &&
    isExhaustiveBoolMatch(rawNextBody.body)
  ) {
    const predMap = extractEnumBoolPredMap(rawNextBody.e.f);
    const tArm = rawNextBody.body.arms.find((a) => a.ctor === 'True')?.body ?? rawNextBody.body.dflt;
    const fArm = rawNextBody.body.arms.find((a) => a.ctor === 'False')?.body ?? rawNextBody.body.dflt;
    if (
      predMap === null ||
      tArm === null ||
      fArm === null ||
      stmtReadsVar(tArm, letName) ||
      stmtReadsVar(fArm, letName) ||
      stmtReadsVar(tArm, rawNextBody.n) ||
      stmtReadsVar(fArm, rawNextBody.n)
    ) {
      return null;
    }
    for (const c of ctors) {
      armStmtByCtor.set(c.name, predMap.get(c.name) === true ? tArm : fArm);
    }
  } else if (
    rawNextBody.k === 'ret' &&
    rawNextBody.e.k === 'call' &&
    rawNextBody.e.args.length === 1 &&
    rawNextBody.e.args[0]?.k === 'var' &&
    rawNextBody.e.args[0].n === letName
  ) {
    const predMap = extractEnumBoolPredMap(rawNextBody.e.f);
    if (predMap === null) return null;
    const tRet: Stmt = { k: 'ret', e: { k: 'bool', v: true } };
    const fRet: Stmt = { k: 'ret', e: { k: 'bool', v: false } };
    for (const c of ctors) {
      armStmtByCtor.set(c.name, predMap.get(c.name) === true ? tRet : fRet);
    }
  } else {
    return null;
  }

  const buckets: { stmt: Stmt; nodes: number; copies: number }[] = [];
  const ctorToBucket = new Map<string, number>();
  for (const c of ctors) {
    const armStmt = armStmtByCtor.get(c.name);
    if (armStmt === undefined) return null;
    let bIdx = buckets.findIndex((b) => stmtStructEq(b.stmt, armStmt));
    if (bIdx < 0) {
      bIdx = buckets.length;
      buckets.push({ stmt: armStmt, nodes: stmtNodeCount(armStmt), copies: 0 });
    }
    ctorToBucket.set(c.name, bIdx);
  }

  const wrapLets = (ls: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
    ls.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);

  let instCallee: Stmt | null = null;
  const normCalleeBody = normalizeSelfScrutEnumRets(
    callee.body.k === 'match' ? canonicalizeMatchDefaults(callee.body) : callee.body,
    letTy,
    new Map(),
  );

  // Path A: Lazy nullary-enum multiplexer (`match scrutParam { ... }`, e.g. `then(o, p)`).
  if (normCalleeBody.k === 'match' && normCalleeBody.dflt === null && normCalleeBody.arms.length === ctors.length) {
    const scrutIdx = callee.params.findIndex(
      (p) => p.name === normCalleeBody.scrut && p.ty.k === 'adt' && sameTy(p.ty, letTy),
    );
    const scrutParam = scrutIdx >= 0 ? callee.params[scrutIdx] : undefined;
    const scrutArg = scrutIdx >= 0 ? nextE.args[scrutIdx] : undefined;
    if (scrutParam !== undefined && scrutArg !== undefined) {
      const perArmReads = callee.params.map((p) => normCalleeBody.arms.map((a) => countRawVarUsesStmt(a.body, p.name)));
      const lazySafe = callee.params.every((_, j) => {
        if (j === scrutIdx) return true;
        const arg = nextE.args[j];
        const reads = perArmReads[j];
        if (arg === undefined || reads === undefined) return false;
        return reads.every((r) => r > 0) || isTotalPureExprWithFns(arg, fns);
      });
      if (lazySafe) {
        const preLets: { n: string; ty: Ty; e: Expr }[] = [];
        let scrutName: string;
        if (scrutArg.k === 'var') scrutName = scrutArg.n;
        else {
          scrutName = `__eo_${uid.n++}`;
          preLets.push({ n: scrutName, ty: letTy, e: scrutArg });
        }
        const sharedSubst = new Map<string, Expr>([[scrutParam.name, { k: 'var', n: scrutName, ty: letTy }]]);
        callee.params.forEach((p, j) => {
          if (j === scrutIdx) return;
          const arg = nextE.args[j];
          const reads = perArmReads[j];
          if (arg === undefined || reads === undefined) return;
          if (isCanonicalCheapAtom(arg)) {
            sharedSubst.set(p.name, arg);
          } else if (reads.every((r) => r > 0)) {
            const tmp = `__ea_${uid.n++}`;
            preLets.push({ n: tmp, ty: p.ty, e: arg });
            sharedSubst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
          }
        });
        const lazyArms: Arm[] = normCalleeBody.arms.map((arm, armIdx) => {
          const armSubst = new Map(sharedSubst);
          const armLets: { n: string; ty: Ty; e: Expr }[] = [];
          callee.params.forEach((p, j) => {
            if (j === scrutIdx || armSubst.has(p.name)) return;
            const arg = nextE.args[j];
            const r = perArmReads[j]?.[armIdx] ?? 0;
            if (arg === undefined || r === 0) return;
            if (r === 1) {
              armSubst.set(p.name, arg);
            } else {
              const tmp = `__el_${uid.n++}`;
              armLets.push({ n: tmp, ty: p.ty, e: arg });
              armSubst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
            }
          });
          return {
            ...arm,
            body: wrapLets(armLets, substAndAlphaStmt(arm.body, armSubst, uid)),
          };
        });
        instCallee = wrapLets(preLets, { ...normCalleeBody, scrut: scrutName, arms: lazyArms });
      }
    }
  }

  // Path B: General non-recursive nullary-enum producer (e.g. `cmp`, `cmp_dl`, `cmp_urgent`).
  if (instCallee === null) {
    const preLets: { n: string; ty: Ty; e: Expr }[] = [];
    const subst = new Map<string, Expr>();
    for (let j = 0; j < callee.params.length; j++) {
      const p = callee.params[j];
      const arg = nextE.args[j];
      if (p === undefined || arg === undefined) return null;
      const uses = countRawVarUsesStmt(normCalleeBody, p.name);
      if (uses === 0) {
        if (!isTotalPureExprWithFns(arg, fns)) return null;
        continue;
      }
      if (isCanonicalCheapAtom(arg)) {
        subst.set(p.name, arg);
      } else {
        const tmp = `__ea_${uid.n++}`;
        preLets.push({ n: tmp, ty: p.ty, e: arg });
        subst.set(p.name, { k: 'var', n: tmp, ty: p.ty });
      }
    }
    instCallee = wrapLets(preLets, substAndAlphaStmt(normCalleeBody, subst, uid));
  }

  let leavesValid = true;
  const tallyLeaves = (st: Stmt): void => {
    if (!leavesValid) return;
    switch (st.k) {
      case 'unreachable':
        return;
      case 'let':
        tallyLeaves(st.body);
        return;
      case 'match':
        for (const a of st.arms) tallyLeaves(a.body);
        if (st.dflt !== null) tallyLeaves(st.dflt);
        return;
      case 'ret': {
        if (st.e.k === 'ctor' && st.e.args.length === 0) {
          const bIdx = ctorToBucket.get(st.e.ctor);
          const b = bIdx !== undefined ? buckets[bIdx] : undefined;
          if (b === undefined) {
            leavesValid = false;
            return;
          }
          b.copies++;
          return;
        }
        for (const b of buckets) b.copies++;
        return;
      }
    }
  };
  tallyLeaves(instCallee);
  if (!leavesValid) return null;

  let extraNodes = 0;
  for (const b of buckets) {
    if (b.copies > 1 && b.nodes > 8) return null;
    extraNodes += Math.max(0, b.copies - 1) * b.nodes;
  }
  if (extraNodes > 24) return null;

  const cloneCont = (st: Stmt): Stmt => substAndAlphaStmt(st, new Map(), uid);
  const spliceLeaves = (st: Stmt): Stmt => {
    switch (st.k) {
      case 'unreachable':
        return st;
      case 'let':
        return { ...st, body: spliceLeaves(st.body) };
      case 'match':
        return {
          ...st,
          arms: st.arms.map((a) => ({ ...a, body: spliceLeaves(a.body) })),
          dflt: st.dflt !== null ? spliceLeaves(st.dflt) : null,
        };
      case 'ret': {
        if (st.e.k === 'ctor' && st.e.args.length === 0) {
          const target = armStmtByCtor.get(st.e.ctor);
          if (target !== undefined) return cloneCont(target);
        }
        const subName = `__es_${uid.n++}`;
        return {
          k: 'let',
          n: subName,
          ty: letTy,
          e: st.e,
          body: {
            k: 'match',
            scrut: subName,
            ty: letTy,
            arms: ctors.map((c) => ({
              ctor: c.name,
              binds: [],
              body: cloneCont(armStmtByCtor.get(c.name) ?? rawNextBody),
            })),
            dflt: null,
          },
        };
      }
    }
  };
  return spliceLeaves(instCallee);
}

export function tryLiftNestedEnumPredCall(
  fnCtx: Fn,
  predCall: Expr,
  makeCont: (enumVar: Expr) => Stmt,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
): Stmt | null {
  if (fns === undefined || predCall.k !== 'call' || predCall.args.length !== 1) return null;
  const inner = predCall.args[0];
  if (inner === undefined || inner.k !== 'call') return null;
  if (fnCtx.recursive && inner.args.some((a) => exprCalls(a, fnCtx.name))) return null;
  const predFn = fns.get(predCall.f);
  const p0 = predFn?.params[0];
  if (
    predFn === undefined ||
    predFn.recursive ||
    predFn.params.length !== 1 ||
    p0 === undefined ||
    p0.ty.k !== 'adt' ||
    predFn.ret.k !== 'bool' ||
    predFn.body.k !== 'match' ||
    predFn.body.scrut !== p0.name
  ) {
    return null;
  }
  const ctors = adtCtors(p0.ty);
  if (ctors.length < 2 || !ctors.every((c) => c.fields.length === 0)) return null;
  const innerFn = fns.get(inner.f);
  if (innerFn === undefined || innerFn.recursive || innerFn.ret.k !== 'adt' || !sameTy(innerFn.ret, p0.ty)) {
    return null;
  }
  const tmpName = `__ep_${uid.n++}`;
  const tmpVar: Expr = { k: 'var', n: tmpName, ty: p0.ty };
  return {
    k: 'let',
    n: tmpName,
    ty: p0.ty,
    e: inner,
    body: makeCont({ k: 'call', f: predCall.f, args: [tmpVar] }),
  };
}
