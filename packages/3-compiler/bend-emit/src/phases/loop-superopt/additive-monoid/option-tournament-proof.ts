// Strict-weak-order, tie-bias, Bool Ord truth-table, and 2-ctor Option-field proofs for tournament promotion.
import { adtCtors } from '../../frontend.js';
import { BOOL, type Expr, extractBoolIfStmt, type Fn, sameTy, type Stmt } from '../../ir.js';
import {
  extractChainedBoolAndIf,
  extractDisjointRankRegimeTree,
  keySkeleton,
  matchSymmetricKeyPair,
  type ProjPath,
  type RankRegimeNode,
  resolveProjVar,
  stmtCannotThrowTournamentKey,
  type SymEnv,
  type WinnerSide,
} from './tournament-key-skeleton.js';

export {
  exprCannotThrowTournamentKey,
  stmtCannotThrowTournamentKey,
  type WinnerSide,
} from './tournament-key-skeleton.js';

function evalBoolOrdComparator(
  fn: Fn,
): { readonly eqCtor: string; readonly tfCtor: string; readonly ftCtor: string } | null {
  const [p0, p1] = fn.params;
  if (
    fn.recursive ||
    fn.params.length !== 2 ||
    p0 === undefined ||
    p1 === undefined ||
    p0.ty.k !== 'bool' ||
    p1.ty.k !== 'bool' ||
    fn.ret.k !== 'adt'
  ) {
    return null;
  }
  const ctors = adtCtors(fn.ret);
  if (ctors.length !== 3 || !ctors.every((c) => c.fields.length === 0)) return null;
  const run = (v0: boolean, v1: boolean): string | null => {
    const env = new Map<string, boolean>([
      [p0.name, v0],
      [p1.name, v1],
    ]);
    const step = (st: Stmt): string | null => {
      if (st.k === 'ret') return st.e.k === 'ctor' && st.e.args.length === 0 ? st.e.ctor : null;
      if (st.k === 'let' && st.e.k === 'var') {
        const val = env.get(st.e.n);
        if (val !== undefined) env.set(st.n, val);
        return step(st.body);
      }
      if (st.k === 'match' && st.ty.k === 'bool') {
        const val = env.get(st.scrut);
        if (val === undefined) return null;
        const target = val ? 'True' : 'False';
        const arm = st.arms.find((a) => a.ctor === target)?.body ?? st.dflt;
        return arm !== null && arm !== undefined ? step(arm) : null;
      }
      return null;
    };
    return step(fn.body);
  };
  const tt = run(true, true);
  const ff = run(false, false);
  const tf = run(true, false);
  const ft = run(false, true);
  if (tt === null || tt !== ff || tf === null || ft === null || tf === tt || ft === tt || tf === ft) return null;
  return { eqCtor: tt, tfCtor: tf, ftCtor: ft };
}

export function proveStrictWeakOrderTournament(
  someBody: Stmt,
  elemParamName: string,
  prevBindName: string,
  accParamName: string,
  someCtorName: string,
  invParamNames: readonly string[],
  fnsMap: ReadonlyMap<string, Fn>,
): { readonly tieBias: WinnerSide } | null {
  if (!stmtCannotThrowTournamentKey(someBody, fnsMap)) return null;

  const initProjs = new Map<string, ProjPath>([
    [elemParamName, { side: 'A', path: [] }],
    [prevBindName, { side: 'B', path: [] }],
  ]);
  const initInvs = new Map<string, number>();
  invParamNames.forEach((n, idx) => initInvs.set(n, idx));

  const classifyLeaf = (st: Stmt, env: SymEnv): WinnerSide | null => {
    if (st.k !== 'ret') return null;
    if (st.e.k === 'var' && st.e.n === accParamName) return 'B';
    if (st.e.k === 'ctor' && st.e.ctor === someCtorName && st.e.args.length === 1 && st.e.args[0] !== undefined) {
      if (keySkeleton(st.e.args[0], 'A', env) === '$SELF') return 'A';
      if (keySkeleton(st.e.args[0], 'B', env) === '$SELF') return 'B';
    }
    return null;
  };

  let observedBias: WinnerSide | null = null;
  const recordBias = (b: WinnerSide): boolean => {
    if (observedBias !== null && observedBias !== b) return false;
    observedBias = b;
    return true;
  };

  const peelSetup = (st: Stmt, env: SymEnv): { readonly stmt: Stmt; readonly env: SymEnv } => {
    let cur = st;
    let curEnv = env;
    for (;;) {
      if (cur.k === 'let') {
        const nextLets = new Map(curEnv.lets);
        nextLets.set(cur.n, cur.e);
        curEnv = { ...curEnv, lets: nextLets };
        cur = cur.body;
        continue;
      }
      if (
        cur.k === 'match' &&
        cur.ty.k === 'adt' &&
        cur.dflt === null &&
        cur.arms.length === 1 &&
        adtCtors(cur.ty).length === 1
      ) {
        const arm = cur.arms[0];
        const proj = resolveProjVar(cur.scrut, curEnv);
        if (arm !== undefined && proj !== undefined) {
          const nextProjs = new Map(curEnv.projs);
          arm.binds.forEach((b, fi) => nextProjs.set(b.n, { side: proj.side, path: [...proj.path, fi] }));
          curEnv = { ...curEnv, projs: nextProjs };
          cur = arm.body;
          continue;
        }
      }
      return { stmt: cur, env: curEnv };
    }
  };

  const prove = (rawStmt: Stmt, rawEnv: SymEnv, activeRegimes: readonly RankRegimeNode[]): boolean => {
    const { stmt: st, env } = peelSetup(rawStmt, rawEnv);

    // 1. Chained boolean branch: leaf cmp, lexicographic equality step, symmetric bool flag, or rank-regime guard.
    const chained = extractChainedBoolAndIf(st);
    if (chained !== null) {
      if (chained.conds.length === 1 && chained.conds[0] !== undefined) {
        const cond =
          chained.conds[0].k === 'var' ? (env.lets.get(chained.conds[0].n) ?? chained.conds[0]) : chained.conds[0];
        if (cond.k === 'cmp') {
          const pair = matchSymmetricKeyPair(cond.a, cond.b, env);
          if (pair !== null) {
            if (cond.op === '<' || cond.op === '<=') {
              const tWin = classifyLeaf(peelSetup(chained.tArm, env).stmt, peelSetup(chained.tArm, env).env);
              const fWin = classifyLeaf(peelSetup(chained.fArm, env).stmt, peelSetup(chained.fArm, env).env);
              if (tWin === null || fWin === null || tWin === fWin) return false;
              return recordBias(cond.op === '<' ? fWin : tWin);
            }
            if (cond.op === '==' || cond.op === '!=') {
              const tieBranch = cond.op === '==' ? chained.tArm : chained.fArm;
              const neqPeeled = peelSetup(cond.op === '==' ? chained.fArm : chained.tArm, env);
              const neqIf = extractBoolIfStmt(neqPeeled.stmt);
              if (neqIf === null) return false;
              const neqCond =
                neqIf.condExpr.k === 'var'
                  ? (neqPeeled.env.lets.get(neqIf.condExpr.n) ?? neqIf.condExpr)
                  : neqIf.condExpr;
              if (neqCond.k !== 'cmp' || (neqCond.op !== '<' && neqCond.op !== '<=')) return false;
              const neqPair = matchSymmetricKeyPair(neqCond.a, neqCond.b, neqPeeled.env);
              if (neqPair === null || neqPair.skel !== pair.skel) return false;
              const wT = classifyLeaf(
                peelSetup(neqIf.tArm, neqPeeled.env).stmt,
                peelSetup(neqIf.tArm, neqPeeled.env).env,
              );
              const wF = classifyLeaf(
                peelSetup(neqIf.fArm, neqPeeled.env).stmt,
                peelSetup(neqIf.fArm, neqPeeled.env).env,
              );
              if (wT === null || wF === null || wT === wF) return false;
              const newRegime = extractDisjointRankRegimeTree(cond.a, pair.lhsSide, env, fnsMap);
              const nextRegimes = newRegime !== null ? [...activeRegimes, newRegime] : activeRegimes;
              return prove(tieBranch, env, nextRegimes);
            }
          }
        }
        // Helper Bool comparator call: `if lt_fn(inv..., x, y) { Win1 } else { Win2 }`
        if (cond.k === 'call') {
          const ltFn = fnsMap.get(cond.f);
          const tLeafStmt = peelSetup(chained.tArm, env).stmt;
          const fLeafStmt = peelSetup(chained.fArm, env).stmt;
          const tWin = classifyLeaf(tLeafStmt, peelSetup(chained.tArm, env).env);
          const fWin = classifyLeaf(fLeafStmt, peelSetup(chained.fArm, env).env);
          if (
            ltFn !== undefined &&
            !ltFn.recursive &&
            ltFn.ret.k === 'bool' &&
            ltFn.params.length === cond.args.length &&
            tWin !== null &&
            fWin !== null &&
            tWin !== fWin &&
            stmtCannotThrowTournamentKey(ltFn.body, fnsMap)
          ) {
            const subProjs = new Map<string, ProjPath>();
            const subInvs = new Map<string, number>();
            let sawA = false;
            let sawB = false;
            let mappingValid = true;
            for (let i = 0; i < ltFn.params.length; i++) {
              const lp = ltFn.params[i];
              const ca = cond.args[i];
              if (lp === undefined || ca === undefined) {
                mappingValid = false;
                break;
              }
              const skA2 = keySkeleton(ca, 'A', env);
              const skB2 = skA2 === null ? keySkeleton(ca, 'B', env) : null;
              if (skA2 === '$SELF' && !sawA) {
                subProjs.set(lp.name, { side: 'A', path: [] });
                sawA = true;
              } else if (skB2 === '$SELF' && !sawB) {
                subProjs.set(lp.name, { side: 'B', path: [] });
                sawB = true;
              } else if (skA2 !== null && skA2.startsWith('$INV(') && skA2.endsWith(')')) {
                subInvs.set(lp.name, Number(skA2.slice(5, -1)));
              } else {
                mappingValid = false;
                break;
              }
            }
            if (mappingValid && sawA && sawB) {
              let helperUid = 0;
              const winARet: Stmt = {
                k: 'ret',
                e: {
                  k: 'ctor',
                  ty: { k: 'adt', name: someCtorName, args: [] },
                  ctor: someCtorName,
                  args: [{ k: 'var', n: '__selfA__', ty: BOOL }],
                },
              };
              const winBRet: Stmt = {
                k: 'ret',
                e: {
                  k: 'ctor',
                  ty: { k: 'adt', name: someCtorName, args: [] },
                  ctor: someCtorName,
                  args: [{ k: 'var', n: '__selfB__', ty: BOOL }],
                },
              };
              subProjs.set('__selfA__', { side: 'A', path: [] });
              subProjs.set('__selfB__', { side: 'B', path: [] });
              const tTarget = tWin === 'A' ? winARet : winBRet;
              const fTarget = fWin === 'A' ? winARet : winBRet;
              const spliceHelper = (hs: Stmt): Stmt => {
                if (hs.k === 'unreachable') return hs;
                if (hs.k === 'let') return { ...hs, body: spliceHelper(hs.body) };
                if (hs.k === 'match') {
                  return {
                    ...hs,
                    arms: hs.arms.map((a) => ({ ...a, body: spliceHelper(a.body) })),
                    dflt: hs.dflt !== null ? spliceHelper(hs.dflt) : null,
                  };
                }
                if (hs.e.k === 'bool') return hs.e.v ? tTarget : fTarget;
                const tmp = `__hb_${helperUid++}`;
                return {
                  k: 'let',
                  n: tmp,
                  ty: BOOL,
                  e: hs.e,
                  body: {
                    k: 'match',
                    scrut: tmp,
                    ty: BOOL,
                    arms: [
                      { ctor: 'True', binds: [], body: tTarget },
                      { ctor: 'False', binds: [], body: fTarget },
                    ],
                    dflt: null,
                  },
                };
              };
              if (prove(spliceHelper(ltFn.body), { projs: subProjs, invs: subInvs, lets: new Map() }, activeRegimes)) {
                return true;
              }
            }
          }
        }
        // Symmetric direct Bool-flag branch: `if flagA { if flagB { tie1 } else { Win1 } } else { if flagB { Win2 } else { tie2 } }`
        const skA = keySkeleton(cond, 'A', env);
        const skB = skA === null ? keySkeleton(cond, 'B', env) : null;
        const outerSide: WinnerSide | null =
          skA !== null && skA.includes('$SELF') ? 'A' : skB !== null && skB.includes('$SELF') ? 'B' : null;
        const flagSkel = outerSide === 'A' ? skA : skB;
        if (outerSide !== null && flagSkel !== null) {
          const otherSide: WinnerSide = outerSide === 'A' ? 'B' : 'A';
          const tP = peelSetup(chained.tArm, env);
          const fP = peelSetup(chained.fArm, env);
          const tIf = extractBoolIfStmt(tP.stmt);
          const fIf = extractBoolIfStmt(fP.stmt);
          if (
            tIf !== null &&
            fIf !== null &&
            keySkeleton(tIf.condExpr, otherSide, tP.env) === flagSkel &&
            keySkeleton(fIf.condExpr, otherSide, fP.env) === flagSkel
          ) {
            const wTF = classifyLeaf(peelSetup(tIf.fArm, tP.env).stmt, peelSetup(tIf.fArm, tP.env).env);
            const wFT = classifyLeaf(peelSetup(fIf.tArm, fP.env).stmt, peelSetup(fIf.tArm, fP.env).env);
            if (wTF !== null && wFT !== null && wTF !== wFT) {
              return prove(tIf.tArm, tP.env, activeRegimes) && prove(fIf.fArm, fP.env, activeRegimes);
            }
          }
        }
      }

      // Rank-implied regime guard `if guard(A) { tArm } else { fArm }`.
      const guardSkelsA: string[] = [];
      let allGuardsValid = true;
      for (const c of chained.conds) {
        const sk = keySkeleton(c, 'A', env);
        if (sk === null) {
          allGuardsValid = false;
          break;
        }
        guardSkelsA.push(sk);
      }
      if (allGuardsValid) {
        const joined = guardSkelsA.join(' && ');
        const regIdx = activeRegimes.findIndex((r) => r.condSkeleton === joined);
        if (regIdx >= 0) {
          const matched = activeRegimes[regIdx];
          const rest = activeRegimes.filter((_, i) => i !== regIdx);
          const tRegs = matched?.tChild !== null && matched?.tChild !== undefined ? [...rest, matched.tChild] : rest;
          const fRegs = matched?.fChild !== null && matched?.fChild !== undefined ? [...rest, matched.fChild] : rest;
          return prove(chained.tArm, env, tRegs) && prove(chained.fArm, env, fRegs);
        }
      }
      return false;
    }

    if (st.k !== 'match' || st.ty.k !== 'adt') return false;
    const ctors = adtCtors(st.ty);

    // 2. Symmetric 3-constructor Ord comparator helper (`let o = cmp_urgent(a, b); match o { ... }`).
    if (ctors.length === 3 && ctors.every((c) => c.fields.length === 0)) {
      const scrutExpr = env.lets.get(st.scrut);
      if (
        scrutExpr?.k === 'call' &&
        scrutExpr.args.length === 2 &&
        scrutExpr.args[0] !== undefined &&
        scrutExpr.args[1] !== undefined
      ) {
        const callee = fnsMap.get(scrutExpr.f);
        const ordSpec = callee !== undefined ? evalBoolOrdComparator(callee) : null;
        const pair = matchSymmetricKeyPair(scrutExpr.args[0], scrutExpr.args[1], env);
        if (ordSpec !== null && pair !== null) {
          const armFor = (cName: string): Stmt | null => st.arms.find((a) => a.ctor === cName)?.body ?? st.dflt;
          const eqStmt = armFor(ordSpec.eqCtor);
          const tfStmt = armFor(ordSpec.tfCtor);
          const ftStmt = armFor(ordSpec.ftCtor);
          if (eqStmt === null || tfStmt === null || ftStmt === null) return false;
          const w1 = classifyLeaf(peelSetup(tfStmt, env).stmt, peelSetup(tfStmt, env).env);
          const w2 = classifyLeaf(peelSetup(ftStmt, env).stmt, peelSetup(ftStmt, env).env);
          if (w1 === null || w2 === null || w1 === w2) return false;
          return prove(eqStmt, env, activeRegimes);
        }
      }
      return false;
    }

    // 3. Symmetric 2-constructor Option-field match (`Dl = DNone | DAt(at)`).
    if (ctors.length === 2 && st.dflt === null && st.arms.length === 2) {
      const emptyCtor = ctors.find((c) => c.fields.length === 0);
      const valCtor = ctors.find((c) => c.fields.length === 1);
      const outerProj = resolveProjVar(st.scrut, env);
      const scrutVar: Expr = { k: 'var', n: st.scrut, ty: st.ty };
      const outerSide: WinnerSide | null =
        outerProj?.side ??
        (keySkeleton(scrutVar, 'A', env)?.includes('$SELF')
          ? 'A'
          : keySkeleton(scrutVar, 'B', env)?.includes('$SELF')
            ? 'B'
            : null);
      const outerSkel = outerSide !== null ? keySkeleton(scrutVar, outerSide, env) : null;
      if (emptyCtor !== undefined && valCtor !== undefined && outerSide !== null && outerSkel !== null) {
        const otherSide: WinnerSide = outerSide === 'A' ? 'B' : 'A';
        const outerEmptyArm = st.arms.find((a) => a.ctor === emptyCtor.name);
        const outerValArm = st.arms.find((a) => a.ctor === valCtor.name);
        const valBindOuter = outerValArm?.binds[0];
        if (outerEmptyArm === undefined || outerValArm === undefined || valBindOuter === undefined) return false;

        const innerEmptyP = peelSetup(outerEmptyArm.body, env);
        let envWithValOuter = env;
        if (outerProj !== undefined) {
          const np = new Map(env.projs);
          np.set(valBindOuter.n, { side: outerSide, path: [...outerProj.path, 0] });
          envWithValOuter = { ...env, projs: np };
        }
        const innerValP = peelSetup(outerValArm.body, envWithValOuter);
        if (
          innerEmptyP.stmt.k !== 'match' ||
          innerValP.stmt.k !== 'match' ||
          innerEmptyP.stmt.ty.k !== 'adt' ||
          innerValP.stmt.ty.k !== 'adt' ||
          !sameTy(innerEmptyP.stmt.ty, st.ty) ||
          !sameTy(innerValP.stmt.ty, st.ty) ||
          innerEmptyP.stmt.dflt !== null ||
          innerValP.stmt.dflt !== null
        ) {
          return false;
        }
        const skB1 = keySkeleton({ k: 'var', n: innerEmptyP.stmt.scrut, ty: st.ty }, otherSide, innerEmptyP.env);
        const skB2 = keySkeleton({ k: 'var', n: innerValP.stmt.scrut, ty: st.ty }, otherSide, innerValP.env);
        if (skB1 !== outerSkel || skB2 !== outerSkel) return false;

        const eeArm = innerEmptyP.stmt.arms.find((a) => a.ctor === emptyCtor.name);
        const evArm = innerEmptyP.stmt.arms.find((a) => a.ctor === valCtor.name);
        const veArm = innerValP.stmt.arms.find((a) => a.ctor === emptyCtor.name);
        const vvArm = innerValP.stmt.arms.find((a) => a.ctor === valCtor.name);
        const valBindInner = vvArm?.binds[0];
        if (
          eeArm === undefined ||
          evArm === undefined ||
          veArm === undefined ||
          vvArm === undefined ||
          valBindInner === undefined ||
          outerProj === undefined
        ) {
          return false;
        }
        const innerProj = resolveProjVar(innerValP.stmt.scrut, innerValP.env);
        if (innerProj === undefined) return false;

        const wEV = classifyLeaf(
          peelSetup(evArm.body, innerEmptyP.env).stmt,
          peelSetup(evArm.body, innerEmptyP.env).env,
        );
        const wVE = classifyLeaf(peelSetup(veArm.body, innerValP.env).stmt, peelSetup(veArm.body, innerValP.env).env);
        if (wEV === null || wVE === null || wEV === wVE) return false;

        const vvProjs = new Map(innerValP.env.projs);
        vvProjs.set(valBindInner.n, { side: otherSide, path: [...innerProj.path, 0] });
        return (
          prove(eeArm.body, innerEmptyP.env, activeRegimes) &&
          prove(vvArm.body, { ...innerValP.env, projs: vvProjs }, activeRegimes)
        );
      }
    }
    return false;
  };

  if (!prove(someBody, { projs: initProjs, invs: initInvs, lets: new Map() }, [])) {
    return null;
  }
  return { tieBias: observedBias ?? 'B' };
}
