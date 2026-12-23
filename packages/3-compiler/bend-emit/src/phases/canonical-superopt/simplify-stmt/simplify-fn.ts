// Context-sensitive constructor specialization, eta-reduction, and canonical statement simplification.
import { adtCtors, ctorInfoFor } from '../../frontend.js';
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
  NAT,
  nextTempUidForFn,
  type Stmt,
  stmtIsIdentityOf,
  stmtNodeCount,
  stmtReadsVar,
  stmtStructEq,
  substAndAlphaStmt,
  type Ty,
  tyName,
  withChildren,
} from '../../ir.js';
import { cancelPredPlusOneInStmt, simplifyNatAndU32Expr } from '../algebraic.js';
import {
  countBoolStmtLeaves,
  extractSingleLeafRecordChain,
  spliceBoolStmtIntoBranches,
  trySinkGuardedDemandLet,
} from './bool-sinking.js';
import { hoistCommonSingleCtorArmMatches } from './common-arm-hoist.js';
import {
  createInitialRelContext,
  killAllBindsInRelContext,
  refineRelContextForBoolMatch,
  refineRelContextForNatMatch,
  type RelContext,
  simplifyExprWithRelFacts,
  updateRelContextForLet,
} from './rel-facts.js';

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

function canonicalizeMatchDefaults(s: Extract<Stmt, { k: 'match' }>): Extract<Stmt, { k: 'match' }> {
  if (s.dflt === null) return s;
  const seen = new Set(s.arms.map((a) => a.ctor));
  if (s.ty.k === 'nat') {
    if (seen.has('Zero') && seen.has('Succ')) return { ...s, dflt: null };
    const only = s.arms[0];
    if (s.arms.length === 1 && only !== undefined) {
      if (only.ctor === 'Zero') {
        return { ...s, arms: [only, { ctor: 'Succ', binds: [], body: s.dflt }], dflt: null };
      }
      if (only.ctor === 'Succ') {
        return { ...s, arms: [{ ctor: 'Zero', binds: [], body: s.dflt }, only], dflt: null };
      }
    }
    return s;
  }
  if (s.ty.k === 'bool') {
    if (seen.has('True') && seen.has('False')) return { ...s, dflt: null };
    const only = s.arms[0];
    if (s.arms.length === 1 && only !== undefined) {
      if (only.ctor === 'True') {
        return { ...s, arms: [only, { ctor: 'False', binds: [], body: s.dflt }], dflt: null };
      }
      if (only.ctor === 'False') {
        return { ...s, arms: [{ ctor: 'True', binds: [], body: s.dflt }, only], dflt: null };
      }
    }
    return s;
  }
  if (s.ty.k === 'list') {
    if (seen.has('Nil') && seen.has('Con')) return { ...s, dflt: null };
    return s;
  }
  if (s.ty.k === 'adt') {
    const allCtors = adtCtors(s.ty);
    if (allCtors.length > 0 && allCtors.every((c) => seen.has(c.name))) {
      return { ...s, dflt: null };
    }
  }
  return s;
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
  const simpExprFull = (
    e: Expr,
    known: ReadonlyMap<string, KnownCtorBinding>,
    active: ReadonlySet<string>,
    rel: RelContext,
  ): Expr =>
    simplifyNatAndU32Expr(simplifyExprWithRelFacts(simplifyNatAndU32Expr(specializeExpr(e, known, active)), rel, fns));

  const simp = (
    rawStmt: Stmt,
    known: ReadonlyMap<string, KnownCtorBinding>,
    eta: ReadonlyMap<string, EtaCtorRule>,
    active: ReadonlySet<string>,
    rel: RelContext,
  ): Stmt => {
    const s: Stmt = rawStmt.k === 'match' ? canonicalizeMatchDefaults(rawStmt) : rawStmt;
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
            return simp(sp, known, eta, nextActive, rel);
          }
        }
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(pre, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { k: 'ret', e: hoisted });
          return simp(wrapped, known, eta, active, rel);
        }
        return { k: 'ret', e: simpExprFull(pre, known, active, rel) };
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
                  return simp(spliceBoolStmtIntoBranches(sp, tArm, fArm, uid), known, eta, nextActive, rel);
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
              return simp(chain.wrap({ ...s, e: chain.leaf }), known, eta, nextActive, rel);
            }
          }
        }
        const wrappers: ((inner: Stmt) => Stmt)[] = [];
        const hoisted = hoistChainCallsInExpr(preLet, known, active, wrappers);
        if (wrappers.length > 0) {
          const wrapped = wrappers.reduceRight<Stmt>((acc, w) => w(acc), { ...s, e: hoisted });
          return simp(wrapped, known, eta, active, rel);
        }
        const nextE = simpExprFull(preLet, known, active, rel);
        if (nextE.k === 'var' || (isCanonicalCheapAtom(nextE) && !stmtMatchesScrut(s.body, s.n))) {
          const subst = new Map<string, Expr>([[s.n, nextE]]);
          return simp(substAndAlphaStmt(s.body, subst, uid), known, eta, active, rel);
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
              return simp(wrapped, known, eta, active, rel);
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
        const nextRel = updateRelContextForLet(rel, s.n, s.ty.k, nextE, fns);
        const nextBody = simp(s.body, nextKnown, nextEta, active, nextRel);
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
            return simp(substAndAlphaStmt(hit.body, subst, uid), known, eta, active, rel);
          }
          if (hit === undefined && s.dflt !== null) {
            return simp(s.dflt, known, eta, active, rel);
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
          let armRel = killAllBindsInRelContext(rel, boundNames);
          if (s.ty.k === 'bool' && (a.ctor === 'True' || a.ctor === 'False')) {
            armRel = refineRelContextForBoolMatch(armRel, s.scrut, a.ctor === 'True', fns);
          } else if (s.ty.k === 'nat' && (a.ctor === 'Zero' || a.ctor === 'Succ')) {
            armRel = refineRelContextForNatMatch(armRel, s.scrut, a.ctor === 'Zero', a.binds[0]?.n);
          }
          return { ...a, body: simp(armBody, armKnown, armEta, active, armRel) };
        });

        let dfltRel = rel;
        if (s.dflt !== null && s.ty.k === 'bool' && s.arms.length === 1) {
          const onlyCtor = s.arms[0]?.ctor;
          if (onlyCtor === 'True' || onlyCtor === 'False') {
            dfltRel = refineRelContextForBoolMatch(rel, s.scrut, onlyCtor !== 'True', fns);
          }
        }
        const dflt = s.dflt !== null ? simp(s.dflt, known, eta, active, dfltRel) : null;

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
        if (s.ty.k === 'nat' && stmtIsIdentityOf(nextMatch, s.scrut)) {
          return { k: 'ret', e: { k: 'var', n: s.scrut, ty: NAT } };
        }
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
  return hoistCommonSingleCtorArmMatches({
    ...f,
    body: simp(f.body, new Map(), new Map(), new Set([f.name]), createInitialRelContext(f)),
  });
}
