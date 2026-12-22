import { children, exprReadsVar, stmtReadsVar } from './ast-queries.js';
import { exprStructEq } from './subst-calls.js';
import {
  type AdtTy,
  BOOL,
  type Expr,
  type Fn,
  type Law,
  NAT,
  type NatBinOp,
  type NatUnOp,
  type OptionTrmcSpec,
  type RecordTrmcSpec,
  refuse,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  type Ty,
  U32,
  type U32Op,
} from './types-state.js';

export type Val =
  | { ctor: string; ty: AdtTy; args: Val[] }
  | { nat: number }
  | { u32: number }
  | { bool: boolean }
  | { list: Val[]; el: Ty };

// the same canonical text every target's show_* prints, for counterexample args
export function showVal(v: Val): string {
  if ('nat' in v) return String(v.nat);
  if ('u32' in v) return String(v.u32 >>> 0);
  if ('bool' in v) return String(v.bool);
  if ('list' in v) return `[${v.list.map(showVal).join(',')}]`;
  return v.args.length === 0 ? v.ctor : `${v.ctor}(${v.args.map(showVal).join(',')})`;
}

export function valExpr(v: Val): Expr {
  if ('nat' in v) return { k: 'nat', v: v.nat };
  if ('u32' in v) return { k: 'u32', v: v.u32 >>> 0 };
  if ('bool' in v) return { k: 'bool', v: v.bool };
  if ('list' in v) {
    let e: Expr = { k: 'nil', el: v.el };
    for (const x of [...v.list].reverse()) e = { k: 'cons', el: v.el, h: valExpr(x), t: e };
    return e;
  }
  return { k: 'ctor', ty: v.ty, ctor: v.ctor, args: v.args.map(valExpr) };
}

// ---- targets -------------------------------------------------------------------

export type CompiledMachine = {
  name: string;
  init: Fn;
  step: Fn;
  handled: Fn | null;
  stateTy: Ty;
  inputTy: Ty;
  inputs: Val[];
};

export type Program = {
  fns: Fn[];
  laws: Law[];
  machines: CompiledMachine[];
  adts: AdtTy[];
  lists: Ty[];
  cases: Map<string, Val[][]>;
  props: number;
  propLen: number;
  natOps: Set<NatBinOp | NatUnOp>;
  u32Ops: Set<U32Op>;
  hasU32: boolean;
};

// Seeded generators, the same splitmix64 stream in every target, so the
// property run is a second differential: equal seeds give equal inputs.
export const MIX = { inc: '0x9E3779B97F4A7C15', m1: '0xBF58476D1CE4E5B9', m2: '0x94D049BB133111EB' };

export function genTys(p: Program): Ty[] {
  return [NAT, ...(p.hasU32 ? [U32] : []), BOOL, ...p.lists, ...p.adts];
}

export function seedOf(lawIndex: number): string {
  return String(1000003 * (lawIndex + 1));
}

export function collectU32Ops(p: Pick<Program, 'fns' | 'laws'>): Set<U32Op> {
  const ops = new Set<U32Op>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'u32bin') ops.add(e.op);
    else if (e.k === 'u32un') ops.add(e.op);
    else if (e.k === 'u32shift') ops.add(e.op);
    else if (e.k === 'u32tonat') ops.add(e.op);
    else if (e.k === 'u32fromnat') ops.add('from_nat');
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

export function collectNatOps(p: Pick<Program, 'fns' | 'laws'>): Set<NatBinOp | NatUnOp> {
  const ops = new Set<NatBinOp | NatUnOp>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'natbin') ops.add(e.op);
    else if (e.k === 'natun') ops.add(e.op);
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

// ---------- Rust

export type TcoCtx = {
  name: string;
  params: readonly { name: string; rawName: string; ty: Ty }[];
  trmcElTy?: string;
  recordTrmc?: RecordTrmcSpec;
  optionTrmc?: OptionTrmcSpec;
  rightFold?: RightFoldSpec;
  rfScalarPrefix?: string;
  recordRetTy?: string;
};

export function exprNodeCount(e: Expr): number {
  let total = 1;
  for (const ch of children(e)) total += exprNodeCount(ch);
  return total;
}

export function exprStructEqGeneral(a: Expr, b: Expr): boolean {
  if (exprStructEq(a, b)) return true;
  if (a.k !== b.k) return false;
  if (a.k === 'cons' && b.k === 'cons') {
    return sameTy(a.el, b.el) && exprStructEqGeneral(a.h, b.h) && exprStructEqGeneral(a.t, b.t);
  }
  if (a.k === 'append' && b.k === 'append') {
    return sameTy(a.el, b.el) && exprStructEqGeneral(a.a, b.a) && exprStructEqGeneral(a.b, b.b);
  }
  if (a.k === 'ctor' && b.k === 'ctor') {
    if (a.ctor !== b.ctor || !sameTy(a.ty, b.ty) || a.args.length !== b.args.length) return false;
    for (let i = 0; i < a.args.length; i++) {
      const ai = a.args[i];
      const bi = b.args[i];
      if (ai === undefined || bi === undefined || !exprStructEqGeneral(ai, bi)) return false;
    }
    return true;
  }
  if (a.k === 'call' && b.k === 'call') {
    if (a.f !== b.f || a.args.length !== b.args.length) return false;
    for (let i = 0; i < a.args.length; i++) {
      const ai = a.args[i];
      const bi = b.args[i];
      if (ai === undefined || bi === undefined || !exprStructEqGeneral(ai, bi)) return false;
    }
    return true;
  }
  return false;
}

export function stmtStructEq(a: Stmt, b: Stmt): boolean {
  if (a.k !== b.k) return false;
  switch (a.k) {
    case 'unreachable':
      return true;
    case 'ret':
      return b.k === 'ret' && exprStructEqGeneral(a.e, b.e);
    case 'let':
      return (
        b.k === 'let' &&
        a.n === b.n &&
        sameTy(a.ty, b.ty) &&
        exprStructEqGeneral(a.e, b.e) &&
        stmtStructEq(a.body, b.body)
      );
    case 'match':
      return (
        b.k === 'match' &&
        a.scrut === b.scrut &&
        sameTy(a.ty, b.ty) &&
        a.arms.length === b.arms.length &&
        a.arms.every((arm, idx) => {
          const other = b.arms[idx];
          return (
            other !== undefined &&
            arm.ctor === other.ctor &&
            arm.binds.length === other.binds.length &&
            arm.binds.every((bd, bi) => other.binds[bi]?.n === bd.n) &&
            stmtStructEq(arm.body, other.body)
          );
        }) &&
        ((a.dflt === null && b.dflt === null) || (a.dflt !== null && b.dflt !== null && stmtStructEq(a.dflt, b.dflt)))
      );
  }
}

const TEMP_PREFIX_UID_RE = /^__(?:rp|sp|ca|bc|it|m[alctfnzsp])_(\d+)(?:_|$)/;
const TEMP_SUFFIX_UID_RE = /_m(\d+)$/;

export function nextTempUidForFn(f: Fn): number {
  let max = -1;
  const checkName = (name: string): void => {
    const mp = TEMP_PREFIX_UID_RE.exec(name);
    if (mp?.[1] !== undefined) {
      const idx = Number.parseInt(mp[1], 10);
      if (idx > max) max = idx;
    }
    const ms = TEMP_SUFFIX_UID_RE.exec(name);
    if (ms?.[1] !== undefined) {
      const idx = Number.parseInt(ms[1], 10);
      if (idx > max) max = idx;
    }
  };
  for (const param of f.params) checkName(param.name);
  const walkExpr = (e: Expr): void => {
    if (e.k === 'var') checkName(e.n);
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (st: Stmt): void => {
    switch (st.k) {
      case 'unreachable':
        return;
      case 'ret':
        walkExpr(st.e);
        return;
      case 'let':
        checkName(st.n);
        walkExpr(st.e);
        walkStmt(st.body);
        return;
      case 'match':
        checkName(st.scrut);
        for (const a of st.arms) {
          for (const b of a.binds) checkName(b.n);
          walkStmt(a.body);
        }
        if (st.dflt !== null) walkStmt(st.dflt);
        return;
    }
  };
  walkStmt(f.body);
  return max + 1;
}

export interface AdtMatchCollapsePlan<TCtor extends { readonly name: string }> {
  readonly explicitCtors: readonly TCtor[];
  readonly majorityStmt: Stmt;
  readonly majorityCount: number;
}

export function analyzeAdtMatchCollapse<TCtor extends { readonly name: string }>(
  s: Stmt & { readonly k: 'match' },
  ctors: readonly TCtor[],
): AdtMatchCollapsePlan<TCtor> | null {
  if (ctors.length < 3) return null;
  const armByName = new Map(s.arms.map((a) => [a.ctor, a]));
  const groups: { stmt: Stmt; ctors: TCtor[] }[] = [];
  for (const c of ctors) {
    const a = armByName.get(c.name);
    const eff = a !== undefined ? a.body : s.dflt;
    if (eff === null || eff.k === 'unreachable') continue;
    if (a !== undefined && a.binds.some((b) => stmtReadsVar(a.body, b.n))) continue;
    let placed = false;
    for (const g of groups) {
      if (stmtStructEq(g.stmt, eff)) {
        g.ctors.push(c);
        placed = true;
        break;
      }
    }
    if (!placed) {
      groups.push({ stmt: eff, ctors: [c] });
    }
  }
  let best: { stmt: Stmt; ctors: TCtor[] } | undefined;
  for (const g of groups) {
    if (g.ctors.length >= 2 && (best === undefined || g.ctors.length > best.ctors.length)) {
      best = g;
    }
  }
  if (best === undefined) return null;
  const majNames = new Set(best.ctors.map((c) => c.name));
  const explicitCtors = ctors.filter((c) => !majNames.has(c.name));
  return {
    explicitCtors,
    majorityStmt: best.stmt,
    majorityCount: best.ctors.length,
  };
}

export type ParallelTcoMoveOp<TExpr = Expr, TParam = { readonly name: string }> =
  | { readonly k: 'direct'; readonly slot: number; readonly param: TParam; readonly expr: TExpr }
  | { readonly k: 'save_temp'; readonly slot: number; readonly param: TParam; readonly expr: TExpr }
  | { readonly k: 'commit_temp'; readonly slot: number; readonly param: TParam };

/**
 * Topologically schedules parallel TCO parameter updates `(p_0, ..., p_{n-1}) := (e_0, ..., e_{n-1})`
 * with zero temporaries on acyclic dependency chains (e.g. `(i - 1, acc + i)` emits `acc = acc + i; i = i - 1;`)
 * and minimum cycle-breaking temporaries on permutation cycles (e.g. `(b, a)` uses 1 temp instead of 2).
 */
export function scheduleParallelTcoMoves<
  TExpr extends { readonly k: string; readonly n?: string },
  TParam extends { readonly name: string },
>(
  params: readonly TParam[],
  args: readonly TExpr[],
  readsVar: (expr: TExpr, varName: string) => boolean,
): ParallelTcoMoveOp<TExpr, TParam>[] {
  type ActiveItem = { readonly slot: number; readonly param: TParam; readonly expr: TExpr };
  const active: ActiveItem[] = [];
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    const p = params[i];
    if (a === undefined || p === undefined) return refuse('tail call arity');
    if (a.k === 'var' && a.n === p.name) continue;
    active.push({ slot: i, param: p, expr: a });
  }
  if (active.length === 0) return [];
  const ops: ParallelTcoMoveOp<TExpr, TParam>[] = [];
  const deferredCommits: ParallelTcoMoveOp<TExpr, TParam>[] = [];
  while (active.length > 0) {
    let pickedPos = -1;
    for (let pos = 0; pos < active.length; pos++) {
      const cand = active[pos];
      if (cand === undefined) continue;
      let readByOther = false;
      for (let otherPos = 0; otherPos < active.length; otherPos++) {
        if (otherPos === pos) continue;
        const other = active[otherPos];
        if (other !== undefined && readsVar(other.expr, cand.param.name)) {
          readByOther = true;
          break;
        }
      }
      if (!readByOther) {
        pickedPos = pos;
        break;
      }
    }
    if (pickedPos >= 0) {
      const item = active[pickedPos];
      active.splice(pickedPos, 1);
      if (item !== undefined) ops.push({ k: 'direct', slot: item.slot, param: item.param, expr: item.expr });
    } else {
      const item = active.shift();
      if (item !== undefined) {
        ops.push({ k: 'save_temp', slot: item.slot, param: item.param, expr: item.expr });
        deferredCommits.push({ k: 'commit_temp', slot: item.slot, param: item.param });
      }
    }
  }
  for (const c of deferredCommits) ops.push(c);
  return ops;
}

export function scheduleIrTcoMoves<TParam extends { readonly name: string }>(
  params: readonly TParam[],
  args: readonly Expr[],
): ParallelTcoMoveOp<Expr, TParam>[] {
  return scheduleParallelTcoMoves(params, args, exprReadsVar);
}
