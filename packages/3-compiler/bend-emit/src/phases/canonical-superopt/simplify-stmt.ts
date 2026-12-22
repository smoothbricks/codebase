// Context-sensitive constructor specialization, eta-reduction, and canonical statement simplification.
import { adtCtors, ctorInfoFor } from '../frontend.js';
import {
  type Arm,
  BOOL,
  countRawVarUsesExpr,
  type Expr,
  exprCalls,
  exprReadsVar,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExpr,
  isTotalPureExprWithFns,
  nextTempUidForFn,
  type Stmt,
  stmtNodeCount,
  stmtReadsVar,
  stmtStructEq,
  substAndAlphaStmt,
  type Ty,
  tyName,
  withChildren,
} from '../ir.js';
import { cancelPredPlusOneInStmt, simplifyNatAndU32Expr } from './algebraic.js';

interface KnownCtorBinding {
  readonly ctor: string;
  readonly args: readonly Expr[];
}

interface EtaCtorRule {
  readonly adtKey: string;
  readonly ctor: string;
  readonly bindNames: readonly string[];
  readonly scrutVar: Expr;
}

function isCanonicalCheapAtom(e: Expr): boolean {
  return e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil';
}

function etaRuleMatchesCtorArgs(rule: EtaCtorRule, args: readonly Expr[]): boolean {
  if (rule.bindNames.length !== args.length) return false;
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === undefined || arg.k !== 'var' || arg.n !== rule.bindNames[i]) return false;
  }
  return true;
}

function etaRuleKey(adtKey: string, ctor: string, bindNames: readonly string[]): string {
  return `${adtKey}::${ctor}::${bindNames.join(',')}`;
}

function etaReduceExpr(root: Expr, rules: ReadonlyMap<string, EtaCtorRule>): Expr {
  if (rules.size === 0) return root;
  const step = withChildren(root, (ch) => etaReduceExpr(ch, rules));
  if (step.k === 'ctor' && step.args.length > 0 && step.args.every((a) => a.k === 'var')) {
    const key = etaRuleKey(
      tyName(step.ty),
      step.ctor,
      step.args.map((a) => (a.k === 'var' ? a.n : '')),
    );
    const rule = rules.get(key);
    if (rule !== undefined && etaRuleMatchesCtorArgs(rule, step.args)) {
      return rule.scrutVar;
    }
  }
  if (step.k === 'cons' && step.h.k === 'var' && step.t.k === 'var') {
    const key = etaRuleKey(`List${tyName(step.el)}`, 'Con', [step.h.n, step.t.n]);
    const rule = rules.get(key);
    if (rule !== undefined && etaRuleMatchesCtorArgs(rule, [step.h, step.t])) {
      return rule.scrutVar;
    }
  }
  return step;
}

function countRawVarUsesStmt(s: Stmt, name: string): number {
  switch (s.k) {
    case 'unreachable':
      return 0;
    case 'ret':
      return countRawVarUsesExpr(s.e, name);
    case 'let':
      return countRawVarUsesExpr(s.e, name) + (s.n === name ? 0 : countRawVarUsesStmt(s.body, name));
    case 'match': {
      let total = s.scrut === name ? 1 : 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === name)) {
          total += countRawVarUsesStmt(a.body, name);
        }
      }
      if (s.dflt !== null) total += countRawVarUsesStmt(s.dflt, name);
      return total;
    }
  }
}

function knownCtorForExpr(e: Expr, known: ReadonlyMap<string, KnownCtorBinding>): KnownCtorBinding | undefined {
  if (e.k === 'var') return known.get(e.n);
  if (e.k === 'ctor' && e.args.every(isCanonicalCheapAtom)) return { ctor: e.ctor, args: e.args };
  if (e.k === 'bool') return { ctor: e.v ? 'True' : 'False', args: [] };
  if (e.k === 'nil') return { ctor: 'Nil', args: [] };
  if (e.k === 'cons' && isCanonicalCheapAtom(e.h) && isCanonicalCheapAtom(e.t)) {
    return { ctor: 'Con', args: [e.h, e.t] };
  }
  return undefined;
}

function stmtMatchesScrut(s: Stmt, name: string): boolean {
  switch (s.k) {
    case 'unreachable':
    case 'ret':
      return false;
    case 'let':
      return s.n === name ? false : stmtMatchesScrut(s.body, name);
    case 'match': {
      if (s.scrut === name) return true;
      for (const a of s.arms) {
        const bound = new Set(a.binds.map((b) => b.n));
        if (!bound.has(name) && stmtMatchesScrut(a.body, name)) return true;
      }
      return s.dflt !== null && stmtMatchesScrut(s.dflt, name);
    }
  }
}

function trySpecializeKnownCtorCall(
  activeCallees: ReadonlySet<string>,
  callExpr: Expr & { readonly k: 'call' },
  known: ReadonlyMap<string, KnownCtorBinding>,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
): Stmt | null {
  if (fns === undefined || activeCallees.has(callExpr.f)) return null;
  const callee = fns.get(callExpr.f);
  if (
    callee === undefined ||
    callee.recursive ||
    callee.params.length !== callExpr.args.length ||
    callee.body.k !== 'match' ||
    callee.body.ty.k === 'nat'
  ) {
    return null;
  }
  const matchScrut = callee.body.scrut;
  const scrutIdx = callee.params.findIndex((p) => p.name === matchScrut);
  const scrutArg = scrutIdx >= 0 ? callExpr.args[scrutIdx] : undefined;
  const kc = scrutArg !== undefined ? knownCtorForExpr(scrutArg, known) : undefined;
  if (kc === undefined) return null;

  const hit = callee.body.arms.find((a) => a.ctor === kc.ctor);
  let selectedStmt: Stmt | null = null;
  let armBinds: readonly { readonly n: string; readonly ty: Ty }[] = [];
  if (hit !== undefined && hit.binds.length === kc.args.length) {
    selectedStmt = hit.body;
    armBinds = hit.binds;
  } else if (hit === undefined && callee.body.dflt !== null) {
    selectedStmt = callee.body.dflt;
  }
  if (selectedStmt === null || stmtNodeCount(selectedStmt) > 24) return null;

  const armBindNames = new Set(armBinds.map((b) => b.n));
  for (let j = 0; j < callee.params.length; j++) {
    const param = callee.params[j];
    const arg = callExpr.args[j];
    if (param === undefined || arg === undefined) return null;
    const uses = armBindNames.has(param.name) ? 0 : countRawVarUsesStmt(selectedStmt, param.name);
    if (uses === 0 && !isTotalPureExpr(arg)) return null;
    if (uses >= 2 && !isCanonicalCheapAtom(arg)) return null;
  }

  const subst = new Map<string, Expr>();
  callee.params.forEach((p, idx) => {
    const arg = callExpr.args[idx];
    if (arg !== undefined) subst.set(p.name, arg);
  });
  armBinds.forEach((b, idx) => {
    const fieldAtom = kc.args[idx];
    if (fieldAtom !== undefined) subst.set(b.n, fieldAtom);
  });
  return substAndAlphaStmt(selectedStmt, subst, uid);
}

export function extractSingleLeafRecordChain(
  s: Stmt,
): { readonly wrap: (inner: Stmt) => Stmt; readonly leaf: Expr } | null {
  switch (s.k) {
    case 'ret':
      return { wrap: (inner) => inner, leaf: s.e };
    case 'let': {
      const sub = extractSingleLeafRecordChain(s.body);
      if (sub === null) return null;
      return { wrap: (inner) => ({ ...s, body: sub.wrap(inner) }), leaf: sub.leaf };
    }
    case 'match': {
      const onlyArm = s.arms[0];
      if (
        s.ty.k !== 'adt' ||
        s.dflt !== null ||
        s.arms.length !== 1 ||
        onlyArm === undefined ||
        adtCtors(s.ty).length !== 1
      ) {
        return null;
      }
      const sub = extractSingleLeafRecordChain(onlyArm.body);
      if (sub === null) return null;
      return {
        wrap: (inner) => ({ ...s, arms: [{ ...onlyArm, body: sub.wrap(inner) }] }),
        leaf: sub.leaf,
      };
    }
    case 'unreachable':
      return null;
  }
}

function countBoolStmtLeaves(
  s: Stmt,
): { readonly tConst: number; readonly fConst: number; readonly other: number } | null {
  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret':
      if (s.e.k === 'bool') {
        return s.e.v ? { tConst: 1, fConst: 0, other: 0 } : { tConst: 0, fConst: 1, other: 0 };
      }
      return { tConst: 0, fConst: 0, other: 1 };
    case 'let':
      return countBoolStmtLeaves(s.body);
    case 'match': {
      let tConst = 0;
      let fConst = 0;
      let other = 0;
      for (const a of s.arms) {
        const sub = countBoolStmtLeaves(a.body);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      if (s.dflt !== null) {
        const sub = countBoolStmtLeaves(s.dflt);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      return { tConst, fConst, other };
    }
  }
}

function spliceBoolStmtIntoBranches(s: Stmt, tBranch: Stmt, fBranch: Stmt, uid: { n: number }): Stmt {
  const cloneBranch = (b: Stmt): Stmt => substAndAlphaStmt(b, new Map(), uid);
  switch (s.k) {
    case 'unreachable':
      return s;
    case 'ret': {
      if (s.e.k === 'bool') return cloneBranch(s.e.v ? tBranch : fBranch);
      const tmp = `__bc_${uid.n++}`;
      return {
        k: 'let',
        n: tmp,
        ty: BOOL,
        e: s.e,
        body: {
          k: 'match',
          scrut: tmp,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: cloneBranch(tBranch) },
            { ctor: 'False', binds: [], body: cloneBranch(fBranch) },
          ],
          dflt: null,
        },
      };
    }
    case 'let':
      return { ...s, body: spliceBoolStmtIntoBranches(s.body, tBranch, fBranch, uid) };
    case 'match':
      return {
        ...s,
        arms: s.arms.map((a) => ({ ...a, body: spliceBoolStmtIntoBranches(a.body, tBranch, fBranch, uid) })),
        dflt: s.dflt !== null ? spliceBoolStmtIntoBranches(s.dflt, tBranch, fBranch, uid) : null,
      };
  }
}

function isBoolAndFn(callee: Fn | undefined): boolean {
  if (callee === undefined || callee.recursive || callee.params.length !== 2 || callee.ret.k !== 'bool') return false;
  const [p0, p1] = callee.params;
  if (p0 === undefined || p1 === undefined || p0.ty.k !== 'bool' || p1.ty.k !== 'bool') return false;
  if (callee.body.k !== 'match' || callee.body.scrut !== p0.name || !isExhaustiveBoolMatch(callee.body)) return false;
  const tArm = callee.body.arms.find((a) => a.ctor === 'True')?.body ?? callee.body.dflt;
  const fArm = callee.body.arms.find((a) => a.ctor === 'False')?.body ?? callee.body.dflt;
  return (
    tArm !== null &&
    fArm !== null &&
    tArm.k === 'ret' &&
    tArm.e.k === 'var' &&
    tArm.e.n === p1.name &&
    fArm.k === 'ret' &&
    fArm.e.k === 'bool' &&
    !fArm.e.v
  );
}

function trySinkGuardedDemandLet(
  letName: string,
  letTy: Ty,
  nextE: Expr,
  nextBody: Stmt,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
): Stmt | null {
  const hasWork =
    nextE.k === 'call' || (nextE.k === 'ctor' && nextE.args.length > 0) || nextE.k === 'cons' || nextE.k === 'append';
  if (!hasWork || !isTotalPureExprWithFns(nextE, fns)) return null;
  if (nextBody.k !== 'let' || nextBody.ty.k !== 'bool' || nextBody.n === letName) return null;
  const outerMatch = nextBody.body;
  if (outerMatch.k !== 'match' || outerMatch.scrut !== nextBody.n || !isExhaustiveBoolMatch(outerMatch)) return null;
  const outerTrue = outerMatch.arms.find((a) => a.ctor === 'True')?.body ?? outerMatch.dflt;
  const outerFalse = outerMatch.arms.find((a) => a.ctor === 'False')?.body ?? outerMatch.dflt;
  if (outerTrue === null || outerFalse === null) return null;
  if (stmtNodeCount(outerFalse) > 6 || stmtReadsVar(outerFalse, letName) || stmtReadsVar(outerFalse, nextBody.n)) {
    return null;
  }

  let exprA: Expr | null = null;
  let exprB: Expr | null = null;
  let trueStmt: Stmt | null = null;

  // Form A: expanded nested boolean conjunction
  if (
    exprReadsVar(nextBody.e, letName) &&
    outerTrue.k === 'let' &&
    outerTrue.ty.k === 'bool' &&
    outerTrue.n !== letName &&
    outerTrue.body.k === 'match' &&
    outerTrue.body.scrut === outerTrue.n &&
    isExhaustiveBoolMatch(outerTrue.body)
  ) {
    const innerTrue = outerTrue.body.arms.find((a) => a.ctor === 'True')?.body ?? outerTrue.body.dflt;
    const innerFalse = outerTrue.body.arms.find((a) => a.ctor === 'False')?.body ?? outerTrue.body.dflt;
    if (
      innerTrue !== null &&
      innerFalse !== null &&
      !stmtReadsVar(innerTrue, nextBody.n) &&
      !stmtReadsVar(innerTrue, outerTrue.n) &&
      !stmtReadsVar(innerFalse, outerTrue.n) &&
      stmtStructEq(innerFalse, outerFalse) &&
      isTotalPureExprWithFns(outerTrue.e, fns) &&
      !exprReadsVar(outerTrue.e, letName) &&
      !exprReadsVar(outerTrue.e, nextBody.n)
    ) {
      exprA = nextBody.e;
      exprB = outerTrue.e;
      trueStmt = innerTrue;
    }
  }

  // Form B: unexpanded call to Bool `and(exprA, exprB)` helper
  if (
    exprA === null &&
    nextBody.e.k === 'call' &&
    nextBody.e.args.length === 2 &&
    isBoolAndFn(fns?.get(nextBody.e.f))
  ) {
    const [a0, a1] = nextBody.e.args;
    if (
      a0 !== undefined &&
      a1 !== undefined &&
      exprReadsVar(a0, letName) &&
      isTotalPureExprWithFns(a1, fns) &&
      !exprReadsVar(a1, letName) &&
      !stmtReadsVar(outerTrue, nextBody.n)
    ) {
      exprA = a0;
      exprB = a1;
      trueStmt = outerTrue;
    }
  }

  if (exprA === null || exprB === null || trueStmt === null) return null;
  const bTmp = `__gd_${uid.n++}`;
  const aTmp = `__gd_${uid.n++}`;
  const falseClone = substAndAlphaStmt(outerFalse, new Map(), uid);
  return {
    k: 'let',
    n: bTmp,
    ty: BOOL,
    e: exprB,
    body: {
      k: 'match',
      scrut: bTmp,
      ty: BOOL,
      dflt: null,
      arms: [
        {
          ctor: 'True',
          binds: [],
          body: {
            k: 'let',
            n: letName,
            ty: letTy,
            e: nextE,
            body: {
              k: 'let',
              n: aTmp,
              ty: BOOL,
              e: exprA,
              body: {
                k: 'match',
                scrut: aTmp,
                ty: BOOL,
                dflt: null,
                arms: [
                  { ctor: 'True', binds: [], body: trueStmt },
                  { ctor: 'False', binds: [], body: outerFalse },
                ],
              },
            },
          },
        },
        { ctor: 'False', binds: [], body: falseClone },
      ],
    },
  };
}

export function simplifyCanonicalFn(f: Fn, fns?: ReadonlyMap<string, Fn>): Fn {
  const uid = { n: nextTempUidForFn(f) };
  const specializeExpr = (
    root: Expr,
    known: ReadonlyMap<string, KnownCtorBinding>,
    active: ReadonlySet<string>,
  ): Expr => {
    if (fns === undefined) return root;
    const step = withChildren(root, (ch) => specializeExpr(ch, known, active));
    if (step.k === 'call' && (!f.recursive || !step.args.some((a) => exprCalls(a, f.name)))) {
      const sp = trySpecializeKnownCtorCall(active, step, known, fns, uid);
      if (sp !== null && sp.k === 'ret') {
        const nextActive = new Set(active);
        nextActive.add(step.f);
        return specializeExpr(sp.e, known, nextActive);
      }
    }
    return step;
  };
  const hoistChainCallsInExpr = (
    root: Expr,
    known: ReadonlyMap<string, KnownCtorBinding>,
    active: ReadonlySet<string>,
    wrappers: ((inner: Stmt) => Stmt)[],
  ): Expr => {
    if (fns === undefined) return root;
    if (root.k === 'call') {
      if (f.recursive && (root.f === f.name || root.args.some((a) => exprCalls(a, f.name)))) {
        return root;
      }
      const callee = fns.get(root.f);
      if (callee !== undefined && callee.body.k === 'match' && isExhaustiveBoolMatch(callee.body)) {
        const scrutN = callee.body.scrut;
        if (callee.params.some((p) => p.ty.k === 'bool' && p.name === scrutN)) return root;
      }
    }
    const step = withChildren(root, (ch) => hoistChainCallsInExpr(ch, known, active, wrappers));
    if (step.k === 'call' && (!f.recursive || !step.args.some((a) => exprCalls(a, f.name)))) {
      const callee = fns.get(step.f);
      const sp = trySpecializeKnownCtorCall(active, step, known, fns, uid);
      if (sp !== null && sp.k !== 'ret' && callee !== undefined) {
        const chain = extractSingleLeafRecordChain(sp);
        if (chain !== null) {
          const tmp = `__sp_${uid.n++}`;
          wrappers.push((inner) => chain.wrap({ k: 'let', n: tmp, ty: callee.ret, e: chain.leaf, body: inner }));
          return { k: 'var', n: tmp, ty: callee.ret };
        }
      }
    }
    return step;
  };
  const simp = (
    s: Stmt,
    known: ReadonlyMap<string, KnownCtorBinding>,
    eta: ReadonlyMap<string, EtaCtorRule>,
    active: ReadonlySet<string>,
  ): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'ret': {
        const pre = etaReduceExpr(s.e, eta);
        if (pre.k === 'call' && (!f.recursive || !pre.args.some((a) => exprCalls(a, f.name)))) {
          const sp = trySpecializeKnownCtorCall(active, pre, known, fns, uid);
          if (sp !== null) {
            const nextActive = new Set(active);
            nextActive.add(pre.f);
            return simp(sp, known, eta, nextActive);
          }
        }
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(pre, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { k: 'ret', e: hoisted });
          return simp(wrapped, known, eta, active);
        }
        return { k: 'ret', e: simplifyNatAndU32Expr(specializeExpr(pre, known, active)) };
      }
      case 'let': {
        const preLet = etaReduceExpr(s.e, eta);
        if (
          s.ty.k === 'bool' &&
          preLet.k === 'call' &&
          (!f.recursive || !preLet.args.some((a) => exprCalls(a, f.name))) &&
          s.body.k === 'match' &&
          s.body.scrut === s.n &&
          isExhaustiveBoolMatch(s.body)
        ) {
          const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
          const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
          if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
            const sp = trySpecializeKnownCtorCall(active, preLet, known, fns, uid);
            if (sp !== null) {
              const lc = countBoolStmtLeaves(sp);
              if (lc !== null) {
                const tCopies = lc.tConst + lc.other;
                const fCopies = lc.fConst + lc.other;
                const extraNodes =
                  Math.max(0, tCopies - 1) * stmtNodeCount(tArm) + Math.max(0, fCopies - 1) * stmtNodeCount(fArm);
                if (extraNodes <= 24) {
                  const nextActive = new Set(active);
                  nextActive.add(preLet.f);
                  return simp(spliceBoolStmtIntoBranches(sp, tArm, fArm, uid), known, eta, nextActive);
                }
              }
            }
          }
        }
        if (preLet.k === 'call' && (!f.recursive || !preLet.args.some((a) => exprCalls(a, f.name)))) {
          const sp = trySpecializeKnownCtorCall(active, preLet, known, fns, uid);
          if (sp !== null && sp.k !== 'ret') {
            const chain = extractSingleLeafRecordChain(sp);
            if (chain !== null) {
              const nextActive = new Set(active);
              nextActive.add(preLet.f);
              return simp(chain.wrap({ ...s, e: chain.leaf }), known, eta, nextActive);
            }
          }
        }
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(preLet, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { ...s, e: hoisted });
          return simp(wrapped, known, eta, active);
        }
        const nextE = simplifyNatAndU32Expr(specializeExpr(preLet, known, active));
        if (nextE.k === 'var' || (isCanonicalCheapAtom(nextE) && !stmtMatchesScrut(s.body, s.n))) {
          const subst = new Map<string, Expr>([[s.n, nextE]]);
          return simp(substAndAlphaStmt(s.body, subst, uid), known, eta, active);
        }
        if (
          nextE.k === 'ctor' &&
          nextE.args.length > 0 &&
          !nextE.args.every(isCanonicalCheapAtom) &&
          stmtMatchesScrut(s.body, s.n)
        ) {
          const cInfo = ctorInfoFor(nextE.ctor, nextE.ty);
          if (cInfo.fields.length === nextE.args.length) {
            const liftedLets: { n: string; ty: Ty; e: Expr }[] = [];
            const atomArgs = nextE.args.map((arg, idx) => {
              if (isCanonicalCheapAtom(arg)) return arg;
              const fTy = cInfo.fields[idx]?.ty;
              if (fTy === undefined) return arg;
              const tmp = `__ca_${uid.n++}`;
              liftedLets.push({ n: tmp, ty: fTy, e: arg });
              return { k: 'var' as const, n: tmp, ty: fTy };
            });
            if (liftedLets.length > 0 && atomArgs.every(isCanonicalCheapAtom)) {
              const innerLet: Stmt = { ...s, e: { ...nextE, args: atomArgs } };
              const wrapped = liftedLets.reduceRight<Stmt>(
                (acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }),
                innerLet,
              );
              return simp(wrapped, known, eta, active);
            }
          }
        }
        const nextKnown = new Map<string, KnownCtorBinding>();
        for (const [k, v] of known) {
          if (k !== s.n && !v.args.some((a) => exprReadsVar(a, s.n))) nextKnown.set(k, v);
        }
        if (nextE.k === 'ctor' && nextE.args.every(isCanonicalCheapAtom)) {
          nextKnown.set(s.n, { ctor: nextE.ctor, args: nextE.args });
        } else if (nextE.k === 'bool') {
          nextKnown.set(s.n, { ctor: nextE.v ? 'True' : 'False', args: [] });
        } else if (nextE.k === 'nil') {
          nextKnown.set(s.n, { ctor: 'Nil', args: [] });
        } else if (nextE.k === 'nat') {
          nextKnown.set(
            s.n,
            nextE.v === 0 ? { ctor: 'Zero', args: [] } : { ctor: 'Succ', args: [{ k: 'nat', v: nextE.v - 1 }] },
          );
        } else if (nextE.k === 'cons' && isCanonicalCheapAtom(nextE.h) && isCanonicalCheapAtom(nextE.t)) {
          nextKnown.set(s.n, { ctor: 'Con', args: [nextE.h, nextE.t] });
        }
        const nextEta = new Map<string, EtaCtorRule>();
        for (const [k, r] of eta) {
          if (!exprReadsVar(r.scrutVar, s.n) && !r.bindNames.includes(s.n)) nextEta.set(k, r);
        }
        const nextBody = simp(s.body, nextKnown, nextEta, active);
        if (nextBody.k === 'ret' && nextBody.e.k === 'var' && nextBody.e.n === s.n) {
          return { k: 'ret', e: nextE };
        }
        if (!stmtReadsVar(nextBody, s.n) && isTotalPureExprWithFns(nextE, fns)) {
          return nextBody;
        }
        const sunkGuard = trySinkGuardedDemandLet(s.n, s.ty, nextE, nextBody, fns, uid);
        if (sunkGuard !== null) return sunkGuard;
        return { ...s, e: nextE, body: nextBody };
      }
      case 'match': {
        const kc = known.get(s.scrut);
        if (kc !== undefined) {
          const hit = s.arms.find((a) => a.ctor === kc.ctor);
          if (hit !== undefined && hit.binds.length === kc.args.length) {
            const subst = new Map<string, Expr>();
            hit.binds.forEach((b, idx) => {
              const arg = kc.args[idx];
              if (arg !== undefined) subst.set(b.n, arg);
            });
            return simp(substAndAlphaStmt(hit.body, subst, uid), known, eta, active);
          }
          if (hit === undefined && s.dflt !== null) {
            return simp(s.dflt, known, eta, active);
          }
        }

        const arms: Arm[] = s.arms.map((a) => {
          let armBody = a.body;
          if (s.ty.k === 'nat' && a.ctor === 'Succ') {
            const pb = a.binds[0];
            if (pb !== undefined && pb.n !== s.scrut) {
              armBody = cancelPredPlusOneInStmt(armBody, pb.n, s.scrut);
            }
          }
          const boundNames = new Set(a.binds.map((b) => b.n));
          const armKnown = new Map<string, KnownCtorBinding>();
          for (const [k, v] of known) {
            if (!boundNames.has(k) && !v.args.some((arg) => boundNames.has(arg.k === 'var' ? arg.n : ''))) {
              armKnown.set(k, v);
            }
          }
          const armEta = new Map<string, EtaCtorRule>();
          for (const [k, r] of eta) {
            const scrutShadowed = r.scrutVar.k === 'var' && boundNames.has(r.scrutVar.n);
            if (!scrutShadowed && !r.bindNames.some((bn) => boundNames.has(bn))) {
              armEta.set(k, r);
            }
          }
          if (!boundNames.has(s.scrut)) {
            if (s.ty.k !== 'nat') {
              armKnown.set(s.scrut, {
                ctor: a.ctor,
                args: a.binds.map((b): Expr => ({ k: 'var', n: b.n, ty: b.ty })),
              });
            }
            if ((s.ty.k === 'adt' || s.ty.k === 'list') && a.binds.length > 0) {
              const adtKey = tyName(s.ty);
              const bindNames = a.binds.map((b) => b.n);
              armEta.set(etaRuleKey(adtKey, a.ctor, bindNames), {
                adtKey,
                ctor: a.ctor,
                bindNames,
                scrutVar: { k: 'var', n: s.scrut, ty: s.ty },
              });
            }
          }
          return { ...a, body: simp(armBody, armKnown, armEta, active) };
        });

        const dflt = s.dflt !== null ? simp(s.dflt, known, eta, active) : null;

        const onlyArm = arms[0];
        if (
          s.ty.k === 'adt' &&
          dflt === null &&
          arms.length === 1 &&
          onlyArm !== undefined &&
          adtCtors(s.ty).length === 1
        ) {
          if (onlyArm.binds.every((b) => !stmtReadsVar(onlyArm.body, b.n))) {
            return onlyArm.body;
          }
        }

        if (s.ty.k === 'adt') {
          const selfIdIndices: number[] = [];
          arms.forEach((a, idx) => {
            if (
              a.binds.length === 0 &&
              a.body.k === 'ret' &&
              a.body.e.k === 'ctor' &&
              a.body.e.ctor === a.ctor &&
              a.body.e.args.length === 0
            ) {
              const sharedWithOther = arms.some((other, oIdx) => oIdx !== idx && stmtStructEq(other.body, a.body));
              if (!sharedWithOther) selfIdIndices.push(idx);
            }
          });
          if (selfIdIndices.length >= 2) {
            const scrutRet: Stmt = { k: 'ret', e: { k: 'var', n: s.scrut, ty: s.ty } };
            for (const idx of selfIdIndices) {
              const targetArm = arms[idx];
              if (targetArm !== undefined) arms[idx] = { ...targetArm, body: scrutRet };
            }
          }
        }

        const firstArm = arms[0];
        if (firstArm !== undefined) {
          const totalCtors = s.ty.k === 'adt' ? adtCtors(s.ty).length : 2;
          if (
            firstArm.body.k !== 'unreachable' &&
            (dflt !== null || arms.length >= totalCtors) &&
            arms.every(
              (a) => a.binds.every((b) => !stmtReadsVar(a.body, b.n)) && stmtStructEq(a.body, firstArm.body),
            ) &&
            (dflt === null || stmtStructEq(dflt, firstArm.body))
          ) {
            return firstArm.body;
          }
        }

        const nextMatch: Stmt = { ...s, arms, dflt };
        if (isExhaustiveBoolMatch(nextMatch)) {
          const tArm = arms.find((a) => a.ctor === 'True')?.body ?? dflt;
          const fArm = arms.find((a) => a.ctor === 'False')?.body ?? dflt;
          if (tArm?.k === 'ret' && fArm?.k === 'ret') {
            if (tArm.e.k === 'bool' && fArm.e.k === 'bool' && tArm.e.v && !fArm.e.v) {
              return { k: 'ret', e: { k: 'var', n: s.scrut, ty: BOOL } };
            }
            if (tArm.e.k === 'nat' && tArm.e.v === 1 && fArm.e.k === 'nat' && fArm.e.v === 0) {
              return { k: 'ret', e: { k: 'booltonat', a: { k: 'var', n: s.scrut, ty: BOOL } } };
            }
          }
        }
        return nextMatch;
      }
    }
  };
  return { ...f, body: simp(f.body, new Map(), new Map(), new Set([f.name])) };
}
