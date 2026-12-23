// Promotes associative Option/Pick tournament right-folds (`step(inv..., x, f(tail))`)
// into zero-allocation O(1)-stack tail-recursive left-folds across all backends.
import { simplifyCanonicalFn } from '../../canonical-superopt.js';
import { adtCtors } from '../../frontend.js';
import {
  type AdtTy,
  type Arm,
  BOOL,
  type Expr,
  exprCalls,
  type Fn,
  isExhaustiveBoolMatch,
  nextTempUidForFn,
  sameTy,
  type Stmt,
  stmtNodeCount,
  substAndAlphaStmt,
  substExpr,
  type Ty,
  tyName,
} from '../../ir.js';
import {
  exprCannotThrowTournamentKey,
  proveStrictWeakOrderTournament,
  type WinnerSide,
} from './option-tournament-proof.js';

interface VerifiedTournamentHelper {
  readonly stepFn: Fn;
  readonly recIdx: number;
  readonly elemIdx: number;
  readonly invParamMap: ReadonlyMap<number, number>; // stepArgIdx -> fParamIdx
  readonly noneCtorName: string;
  readonly someCtorName: string;
  readonly elemTy: Ty;
  readonly elemParamName: string;
  readonly prevBindName: string;
  readonly accParamName: string;
  readonly someBody: Stmt;
}

function expandTailBoolMuxRets(st: Stmt, fnsMap: ReadonlyMap<string, Fn>, uid: { n: number }, depth = 0): Stmt {
  if (depth > 3) return st;
  switch (st.k) {
    case 'unreachable':
      return st;
    case 'let':
      return { ...st, body: expandTailBoolMuxRets(st.body, fnsMap, uid, depth) };
    case 'match':
      return {
        ...st,
        arms: st.arms.map((a) => ({ ...a, body: expandTailBoolMuxRets(a.body, fnsMap, uid, depth) })),
        dflt: st.dflt !== null ? expandTailBoolMuxRets(st.dflt, fnsMap, uid, depth) : null,
      };
    case 'ret': {
      if (st.e.k !== 'call') return st;
      const mux = fnsMap.get(st.e.f);
      if (
        mux === undefined ||
        mux.recursive ||
        mux.params.length !== st.e.args.length ||
        mux.body.k !== 'match' ||
        !isExhaustiveBoolMatch(mux.body)
      ) {
        return st;
      }
      const muxScrut = mux.body.scrut;
      const callArgs = st.e.args;
      const bIdx = mux.params.findIndex((p) => p.ty.k === 'bool' && p.name === muxScrut);
      const bArg = bIdx >= 0 ? callArgs[bIdx] : undefined;
      const tBody = mux.body.arms.find((a) => a.ctor === 'True')?.body ?? mux.body.dflt;
      const fBody = mux.body.arms.find((a) => a.ctor === 'False')?.body ?? mux.body.dflt;
      if (bIdx < 0 || bArg === undefined || tBody?.k !== 'ret' || fBody?.k !== 'ret') return st;
      for (let i = 0; i < st.e.args.length; i++) {
        if (i !== bIdx && st.e.args[i]?.k !== 'var') return st;
      }
      const subst = new Map<string, Expr>();
      mux.params.forEach((p, idx) => {
        const arg = callArgs[idx];
        if (arg !== undefined) subst.set(p.name, arg);
      });
      const condTmp = `__tm_${uid.n++}`;
      return {
        k: 'let',
        n: condTmp,
        ty: BOOL,
        e: bArg,
        body: {
          k: 'match',
          scrut: condTmp,
          ty: BOOL,
          arms: [
            {
              ctor: 'True',
              binds: [],
              body: expandTailBoolMuxRets({ k: 'ret', e: substExpr(tBody.e, subst) }, fnsMap, uid, depth + 1),
            },
            {
              ctor: 'False',
              binds: [],
              body: expandTailBoolMuxRets({ k: 'ret', e: substExpr(fBody.e, subst) }, fnsMap, uid, depth + 1),
            },
          ],
          dflt: null,
        },
      };
    }
  }
}

function classifyDirectWinnerRet(
  e: Expr,
  elemParamName: string,
  prevBindName: string,
  accParamName: string,
  someCtorName: string,
): WinnerSide | null {
  if (e.k === 'var' && e.n === accParamName) return 'B';
  if (e.k === 'ctor' && e.ctor === someCtorName && e.args.length === 1 && e.args[0]?.k === 'var') {
    if (e.args[0].n === elemParamName) return 'A';
    if (e.args[0].n === prevBindName) return 'B';
  }
  return null;
}

function rewriteWinnerLeaves(
  st: Stmt,
  elemParamName: string,
  prevBindName: string,
  accParamName: string,
  someCtorName: string,
  onWinPrev: Stmt,
  onWinCand: Stmt,
): Stmt | null {
  switch (st.k) {
    case 'unreachable':
      return null;
    case 'let': {
      const b = rewriteWinnerLeaves(
        st.body,
        elemParamName,
        prevBindName,
        accParamName,
        someCtorName,
        onWinPrev,
        onWinCand,
      );
      return b === null ? null : { ...st, body: b };
    }
    case 'match': {
      const arms: Arm[] = [];
      for (const a of st.arms) {
        const b = rewriteWinnerLeaves(
          a.body,
          elemParamName,
          prevBindName,
          accParamName,
          someCtorName,
          onWinPrev,
          onWinCand,
        );
        if (b === null) return null;
        arms.push({ ...a, body: b });
      }
      let dflt: Stmt | null = null;
      if (st.dflt !== null) {
        dflt = rewriteWinnerLeaves(
          st.dflt,
          elemParamName,
          prevBindName,
          accParamName,
          someCtorName,
          onWinPrev,
          onWinCand,
        );
        if (dflt === null) return null;
      }
      return { ...st, arms, dflt };
    }
    case 'ret': {
      const w = classifyDirectWinnerRet(st.e, elemParamName, prevBindName, accParamName, someCtorName);
      if (w === 'A') return onWinPrev;
      if (w === 'B') return onWinCand;
      return null;
    }
  }
}

export function tryPromoteOptionTournamentTailRec(
  fnsMap: ReadonlyMap<string, Fn>,
  recAdts: ReadonlySet<string>,
  f: Fn,
): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') return f;
  const retAdt: AdtTy = f.ret;
  if (recAdts.has(tyName(retAdt))) return f;

  const ctors = adtCtors(f.ret);
  if (ctors.length !== 2) return f;
  const noneCtor = ctors.find((c) => c.fields.length === 0);
  const someCtor = ctors.find((c) => c.fields.length === 1);
  const elemTy = someCtor?.fields[0]?.ty;
  if (noneCtor === undefined || someCtor === undefined || elemTy === undefined) return f;

  // Identify parameters of `f` that stay strictly loop-invariant on every self-recursive call.
  const fParamIndexByName = new Map<string, number>(f.params.map((fp, idx) => [fp.name, idx]));
  const invariantFParamSlots = new Set<number>(f.params.map((_, idx) => idx));
  const checkSelfArgsInvariance = (args: readonly Expr[]): void => {
    for (let idx = 0; idx < f.params.length; idx++) {
      if (!invariantFParamSlots.has(idx)) continue;
      const p = f.params[idx];
      const a = args[idx];
      if (p === undefined || a === undefined || a.k !== 'var' || a.n !== p.name) {
        invariantFParamSlots.delete(idx);
      }
    }
  };
  const scanInvariants = (st: Stmt): void => {
    if (st.k === 'let') scanInvariants(st.body);
    else if (st.k === 'match') {
      for (const a of st.arms) scanInvariants(a.body);
      if (st.dflt !== null) scanInvariants(st.dflt);
    } else if (st.k === 'ret') {
      if (st.e.k === 'call' && st.e.f === f.name) {
        checkSelfArgsInvariance(st.e.args);
      } else if (st.e.k === 'call') {
        for (const arg of st.e.args) {
          if (arg.k === 'call' && arg.f === f.name) checkSelfArgsInvariance(arg.args);
        }
      }
    }
  };
  scanInvariants(f.body);

  let verified: VerifiedTournamentHelper | null = null;
  const tryMatchTournamentStepCall = (
    e: Expr,
  ): {
    readonly helper: VerifiedTournamentHelper;
    readonly elemExpr: Expr;
    readonly recArgs: readonly Expr[];
  } | null => {
    if (e.k !== 'call' || e.f === f.name) return null;
    const callee = fnsMap.get(e.f);
    if (
      callee === undefined ||
      callee.recursive ||
      callee.params.length !== e.args.length ||
      callee.ret.k !== 'adt' ||
      !sameTy(callee.ret, f.ret)
    ) {
      return null;
    }
    let recIdx = -1;
    let recCall: (Expr & { readonly k: 'call' }) | null = null;
    for (let i = 0; i < e.args.length; i++) {
      const arg = e.args[i];
      if (arg === undefined || !exprCalls(arg, f.name)) continue;
      if (recIdx !== -1 || arg.k !== 'call' || arg.f !== f.name || arg.args.some((x) => exprCalls(x, f.name))) {
        return null;
      }
      recIdx = i;
      recCall = arg;
    }
    if (recIdx < 0 || recCall === null) return null;

    let elemIdx = -1;
    const invParamMap = new Map<number, number>();
    for (let i = 0; i < e.args.length; i++) {
      if (i === recIdx) continue;
      const arg = e.args[i];
      const cp = callee.params[i];
      if (arg === undefined || cp === undefined) return null;
      const fIdx = arg.k === 'var' ? (fParamIndexByName.get(arg.n) ?? -1) : -1;
      if (
        fIdx >= 0 &&
        invariantFParamSlots.has(fIdx) &&
        (cp.ty.k === 'nat' || cp.ty.k === 'u32' || cp.ty.k === 'bool')
      ) {
        invParamMap.set(i, fIdx);
      } else if (elemIdx === -1 && sameTy(cp.ty, elemTy)) {
        elemIdx = i;
      } else {
        return null;
      }
    }
    const elemExpr = elemIdx >= 0 ? e.args[elemIdx] : undefined;
    if (elemIdx < 0 || elemExpr === undefined || !exprCannotThrowTournamentKey(elemExpr, fnsMap)) {
      return null;
    }

    if (verified !== null) {
      if (
        verified.stepFn.name !== callee.name ||
        verified.recIdx !== recIdx ||
        verified.elemIdx !== elemIdx ||
        verified.invParamMap.size !== invParamMap.size
      ) {
        return null;
      }
      for (const [k, v] of invParamMap) {
        if (verified.invParamMap.get(k) !== v) return null;
      }
      return { helper: verified, elemExpr, recArgs: recCall.args };
    }

    const accParam = callee.params[recIdx];
    const elemParam = callee.params[elemIdx];
    if (
      accParam === undefined ||
      elemParam === undefined ||
      callee.body.k !== 'match' ||
      callee.body.scrut !== accParam.name ||
      callee.body.dflt !== null ||
      callee.body.arms.length !== 2 ||
      stmtNodeCount(callee.body) > 200
    ) {
      return null;
    }
    const noneArm = callee.body.arms.find((a) => a.ctor === noneCtor.name);
    const someArm = callee.body.arms.find((a) => a.ctor === someCtor.name);
    const prevBind = someArm?.binds[0];
    if (
      noneArm === undefined ||
      noneArm.binds.length !== 0 ||
      noneArm.body.k !== 'ret' ||
      noneArm.body.e.k !== 'ctor' ||
      noneArm.body.e.ctor !== someCtor.name ||
      noneArm.body.e.args.length !== 1 ||
      noneArm.body.e.args[0]?.k !== 'var' ||
      noneArm.body.e.args[0].n !== elemParam.name ||
      someArm === undefined ||
      someArm.binds.length !== 1 ||
      prevBind === undefined
    ) {
      return null;
    }

    const expandedSomeBody = expandTailBoolMuxRets(someArm.body, fnsMap, { n: nextTempUidForFn(callee) });
    const invNames: string[] = [];
    for (const stepSlot of invParamMap.keys()) {
      const p = callee.params[stepSlot];
      if (p !== undefined) invNames.push(p.name);
    }
    if (
      proveStrictWeakOrderTournament(
        expandedSomeBody,
        elemParam.name,
        prevBind.n,
        accParam.name,
        someCtor.name,
        invNames,
        fnsMap,
      ) === null
    ) {
      return null;
    }
    // Also verify all leaves of `someArm.body` are direct winner leaves (`PSome(elemParam)`, `PSome(prevBind)`, or `accParam`).
    const dummyRet: Stmt = { k: 'ret', e: { k: 'ctor', ty: retAdt, ctor: noneCtor.name, args: [] } };
    if (
      rewriteWinnerLeaves(
        expandedSomeBody,
        elemParam.name,
        prevBind.n,
        accParam.name,
        someCtor.name,
        dummyRet,
        dummyRet,
      ) === null
    ) {
      return null;
    }

    verified = {
      stepFn: callee,
      recIdx,
      elemIdx,
      invParamMap,
      noneCtorName: noneCtor.name,
      someCtorName: someCtor.name,
      elemTy,
      elemParamName: elemParam.name,
      prevBindName: prevBind.n,
      accParamName: accParam.name,
      someBody: expandedSomeBody,
    };
    return { helper: verified, elemExpr, recArgs: recCall.args };
  };

  const accName = '__acc__';
  const initExpr: Expr = { k: 'ctor', ty: retAdt, ctor: noneCtor.name, args: [] };
  const accParamSpec = { name: accName, rawName: accName, ty: retAdt, initExpr };
  const accVar: Expr = { k: 'var', n: accName, ty: retAdt };
  const uid = { n: nextTempUidForFn(f) };

  const emitTournamentCombine = (
    helper: VerifiedTournamentHelper,
    elemExpr: Expr,
    makeNextStmt: (nextAccExpr: Expr) => Stmt,
  ): Stmt => {
    const preLets: { n: string; ty: Ty; e: Expr }[] = [];
    let candRef: Expr;
    if (elemExpr.k === 'var' && elemExpr.n !== accName) {
      candRef = elemExpr;
    } else {
      const candName = `__tc_${uid.n++}`;
      preLets.push({ n: candName, ty: helper.elemTy, e: elemExpr });
      candRef = { k: 'var', n: candName, ty: helper.elemTy };
    }
    const prevName = `__tp_${uid.n++}`;
    const prevRef: Expr = { k: 'var', n: prevName, ty: helper.elemTy };
    const candSome: Expr = { k: 'ctor', ty: retAdt, ctor: helper.someCtorName, args: [candRef] };

    const rewrittenLeaves = rewriteWinnerLeaves(
      helper.someBody,
      helper.elemParamName,
      helper.prevBindName,
      helper.accParamName,
      helper.someCtorName,
      makeNextStmt(accVar),
      makeNextStmt(candSome),
    );
    if (rewrittenLeaves === null) {
      return makeNextStmt(candSome);
    }

    const subst = new Map<string, Expr>([
      [helper.elemParamName, prevRef],
      [helper.prevBindName, candRef],
      [helper.accParamName, candSome],
    ]);
    for (const [stepSlot, fSlot] of helper.invParamMap) {
      const sp = helper.stepFn.params[stepSlot];
      const fp = f.params[fSlot];
      if (sp !== undefined && fp !== undefined) {
        subst.set(sp.name, { k: 'var', n: fp.name, ty: fp.ty });
      }
    }
    const inlinedSome = substAndAlphaStmt(rewrittenLeaves, subst, uid);
    const matchAcc: Stmt = {
      k: 'match',
      scrut: accName,
      ty: retAdt,
      arms: [
        { ctor: helper.noneCtorName, binds: [], body: makeNextStmt(candSome) },
        { ctor: helper.someCtorName, binds: [{ n: prevName, ty: helper.elemTy }], body: inlinedSome },
      ],
      dflt: null,
    };
    return preLets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), matchAcc);
  };

  // Pre-scan to locate the tournament helper before rewriting base cases (in case a base returns SomeCtor(e)).
  const preFindHelper = (st: Stmt): void => {
    if (verified !== null) return;
    if (st.k === 'let') preFindHelper(st.body);
    else if (st.k === 'match') {
      for (const a of st.arms) preFindHelper(a.body);
      if (st.dflt !== null) preFindHelper(st.dflt);
    } else if (st.k === 'ret' && exprCalls(st.e, f.name)) {
      tryMatchTournamentStepCall(st.e);
    }
  };
  preFindHelper(f.body);
  if (verified === null) return f;

  let sawTournamentStep = false;
  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName || !exprCannotThrowTournamentKey(s.e, fnsMap)) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === accName)) return null;
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (s.e.k === 'ctor' && s.e.ctor === noneCtor.name && s.e.args.length === 0) {
            return { k: 'ret', e: accVar };
          }
          if (
            verified !== null &&
            s.e.k === 'ctor' &&
            s.e.ctor === someCtor.name &&
            s.e.args.length === 1 &&
            s.e.args[0] !== undefined &&
            exprCannotThrowTournamentKey(s.e.args[0], fnsMap)
          ) {
            return emitTournamentCombine(verified, s.e.args[0], (nextAcc) => ({ k: 'ret', e: nextAcc }));
          }
          return null;
        }
        if (
          s.e.k === 'call' &&
          s.e.f === f.name &&
          !s.e.args.some((a) => exprCalls(a, f.name)) &&
          s.e.args.every((a) => exprCannotThrowTournamentKey(a, fnsMap))
        ) {
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        const step = tryMatchTournamentStepCall(s.e);
        if (step !== null && step.recArgs.every((a) => exprCannotThrowTournamentKey(a, fnsMap))) {
          sawTournamentStep = true;
          return emitTournamentCombine(step.helper, step.elemExpr, (nextAcc) => ({
            k: 'ret',
            e: { k: 'call', f: f.name, args: [...step.recArgs, nextAcc] },
          }));
        }
        return null;
      }
    }
  };

  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawTournamentStep) return f;
  const promoted: Fn = {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParamSpec,
  };
  return simplifyCanonicalFn(promoted, fnsMap);
}
