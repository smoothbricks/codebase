// Eta-reduction, constructor specialization, and exhaustive match default canonicalization.
import { adtCtors } from '../../frontend.js';
import {
  countRawVarUsesExpr,
  type Expr,
  type Fn,
  isTotalPureExpr,
  type Stmt,
  stmtNodeCount,
  substAndAlphaStmt,
  type Ty,
  tyName,
  withChildren,
} from '../../ir.js';

export interface KnownCtorBinding {
  readonly ctor: string;
  readonly args: readonly Expr[];
}

export interface EtaCtorRule {
  readonly adtKey: string;
  readonly ctor: string;
  readonly bindNames: readonly string[];
  readonly scrutVar: Expr;
}

export function isCanonicalCheapAtom(e: Expr): boolean {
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

export function etaRuleKey(adtKey: string, ctor: string, bindNames: readonly string[]): string {
  return `${adtKey}::${ctor}::${bindNames.join(',')}`;
}

export function etaReduceExpr(root: Expr, rules: ReadonlyMap<string, EtaCtorRule>): Expr {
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

export function countRawVarUsesStmt(s: Stmt, name: string): number {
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

export function knownCtorForExpr(e: Expr, known: ReadonlyMap<string, KnownCtorBinding>): KnownCtorBinding | undefined {
  if (e.k === 'var') return known.get(e.n);
  if (e.k === 'ctor' && e.args.every(isCanonicalCheapAtom)) return { ctor: e.ctor, args: e.args };
  if (e.k === 'bool') return { ctor: e.v ? 'True' : 'False', args: [] };
  if (e.k === 'nil') return { ctor: 'Nil', args: [] };
  if (e.k === 'cons' && isCanonicalCheapAtom(e.h) && isCanonicalCheapAtom(e.t)) {
    return { ctor: 'Con', args: [e.h, e.t] };
  }
  return undefined;
}

export function stmtMatchesScrut(s: Stmt, name: string): boolean {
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

export function trySpecializeKnownCtorCall(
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

export function canonicalizeMatchDefaults(s: Extract<Stmt, { k: 'match' }>): Extract<Stmt, { k: 'match' }> {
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
