// Eta-reduction, path-sensitive constructor identity reuse, specialization, and exhaustive match default canonicalization.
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
import { exprScalarDomain, pairKey, type RelContext } from './rel-facts.js';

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

/** @establish */
function exprEqualsKnownTarget(
  arg: Expr,
  target: Expr,
  known: ReadonlyMap<string, KnownCtorBinding> | undefined,
  rel: RelContext | undefined,
  depth: number,
): boolean {
  if (target.k === 'var') return exprEqualsBoundVar(arg, target.n, known, rel, depth);
  if (target.k === 'bool') {
    if (arg.k === 'bool') return arg.v === target.v;
    if (arg.k === 'var' && known !== undefined) {
      const ak = known.get(arg.n);
      return ak !== undefined && ak.args.length === 0 && ak.ctor === (target.v ? 'True' : 'False');
    }
    return false;
  }
  if (target.k === 'nil') {
    if (arg.k === 'nil') return true;
    if (arg.k === 'var' && known !== undefined) {
      const ak = known.get(arg.n);
      return ak !== undefined && ak.ctor === 'Nil' && ak.args.length === 0;
    }
    return false;
  }
  if (target.k === 'nat' || target.k === 'u32') {
    if (arg.k === target.k) return arg.v === target.v;
    if (arg.k === 'var' && rel !== undefined) {
      const ab = rel.bounds.get(arg.n);
      if (ab !== undefined && ab.min === ab.max && ab.min === target.v) return true;
    }
    return false;
  }
  return false;
}

/** @establish */
function exprEqualsBoundVar(
  arg: Expr,
  bindName: string,
  known: ReadonlyMap<string, KnownCtorBinding> | undefined,
  rel: RelContext | undefined,
  depth = 0,
): boolean {
  if (arg.k === 'var' && arg.n === bindName) return true;
  if (depth > 4) return false;

  if (rel !== undefined) {
    const bb = rel.bounds.get(bindName);
    if (bb !== undefined && bb.min === bb.max) {
      if ((arg.k === 'nat' || arg.k === 'u32') && arg.v === bb.min) return true;
      if (arg.k === 'var') {
        const ab = rel.bounds.get(arg.n);
        if (ab !== undefined && ab.min === ab.max && ab.min === bb.min) return true;
      }
    }
    if (arg.k === 'var') {
      const dom = exprScalarDomain(arg);
      if (dom !== null && rel.orderFacts.get(pairKey(dom, bindName, arg.n)) === 'eq') return true;
    }
  }

  const kc = known?.get(bindName);
  if (kc === undefined) return false;

  if (kc.ctor === 'True' || kc.ctor === 'False') {
    const want = kc.ctor === 'True';
    if (arg.k === 'bool') return arg.v === want;
    if (arg.k === 'var') {
      const ak = known?.get(arg.n);
      return ak !== undefined && ak.args.length === 0 && ak.ctor === kc.ctor;
    }
    return false;
  }

  if (kc.ctor === 'Nil' && kc.args.length === 0) {
    if (arg.k === 'nil') return true;
    if (arg.k === 'var') {
      const ak = known?.get(arg.n);
      return ak !== undefined && ak.ctor === 'Nil' && ak.args.length === 0;
    }
    return false;
  }

  if (kc.ctor === 'Zero' && kc.args.length === 0) {
    return arg.k === 'nat' && arg.v === 0;
  }

  if (kc.ctor === 'Con' && kc.args.length === 2) {
    const [kh, kt] = kc.args;
    if (kh === undefined || kt === undefined) return false;
    if (arg.k === 'cons') {
      return (
        exprEqualsKnownTarget(arg.h, kh, known, rel, depth + 1) &&
        exprEqualsKnownTarget(arg.t, kt, known, rel, depth + 1)
      );
    }
    return false;
  }

  if (arg.k === 'ctor' && arg.ctor === kc.ctor && arg.args.length === kc.args.length) {
    return arg.args.every((a, i) => {
      const t = kc.args[i];
      return t !== undefined && exprEqualsKnownTarget(a, t, known, rel, depth + 1);
    });
  }
  if (arg.k === 'var') {
    const ak = known?.get(arg.n);
    if (ak !== undefined && ak.ctor === kc.ctor && ak.args.length === kc.args.length) {
      return ak.args.every((a, i) => {
        const t = kc.args[i];
        return t !== undefined && exprEqualsKnownTarget(a, t, known, rel, depth + 1);
      });
    }
  }
  return false;
}

function etaRuleMatchesCtorArgs(
  rule: EtaCtorRule,
  args: readonly Expr[],
  known: ReadonlyMap<string, KnownCtorBinding> | undefined,
  rel: RelContext | undefined,
): boolean {
  if (rule.bindNames.length !== args.length) return false;
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    const bindName = rule.bindNames[i];
    if (arg === undefined || bindName === undefined || !exprEqualsBoundVar(arg, bindName, known, rel)) return false;
  }
  return true;
}

export function etaRuleKey(adtKey: string, ctor: string, bindNames: readonly string[]): string {
  return `${adtKey}::${ctor}::${bindNames.join(',')}`;
}

export function etaReduceExpr(
  root: Expr,
  rules: ReadonlyMap<string, EtaCtorRule>,
  known?: ReadonlyMap<string, KnownCtorBinding>,
  rel?: RelContext,
): Expr {
  if (rules.size === 0) return root;
  const step = withChildren(root, (ch) => etaReduceExpr(ch, rules, known, rel));
  if (step.k === 'ctor' && step.args.length > 0) {
    const adtKey = tyName(step.ty);
    for (const rule of rules.values()) {
      if (rule.adtKey === adtKey && rule.ctor === step.ctor && etaRuleMatchesCtorArgs(rule, step.args, known, rel)) {
        return rule.scrutVar;
      }
    }
  }
  if (step.k === 'cons') {
    const adtKey = `List${tyName(step.el)}`;
    const pair: readonly Expr[] = [step.h, step.t];
    for (const rule of rules.values()) {
      if (rule.adtKey === adtKey && rule.ctor === 'Con' && etaRuleMatchesCtorArgs(rule, pair, known, rel)) {
        return rule.scrutVar;
      }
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
    const only = s.arms[0];
    if (s.arms.length === 1 && only !== undefined && only.ctor === 'Con') {
      return { ...s, arms: [{ ctor: 'Nil', binds: [], body: s.dflt }, only], dflt: null };
    }
    return s;
  }
  if (s.ty.k === 'adt') {
    const allCtors = adtCtors(s.ty);
    if (allCtors.length > 0 && allCtors.every((c) => seen.has(c.name))) {
      return { ...s, dflt: null };
    }
    const missing = allCtors.filter((c) => !seen.has(c.name));
    if (allCtors.length > 0 && missing.length === 1 && missing[0] !== undefined && missing[0].fields.length === 0) {
      return { ...s, arms: [...s.arms, { ctor: missing[0].name, binds: [], body: s.dflt }], dflt: null };
    }
  }
  return s;
}
