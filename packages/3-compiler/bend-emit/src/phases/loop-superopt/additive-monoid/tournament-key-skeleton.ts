// Compile-time strict-weak-order, tie-bias, Safe-Nat overflow, and rank-interval disjointness proofs
// for promoting Option/Pick tournament right-folds into zero-allocation O(1)-stack left-folds.
import { adtCtors } from '../../frontend.js';
import { type Expr, extractBoolIfStmt, extractPlusConst, type Fn, type Stmt, stmtStructEq } from '../../ir.js';

export type WinnerSide = 'A' | 'B';

export function exprCannotThrowTournamentKey(e: Expr, fnsMap: ReadonlyMap<string, Fn>, depth = 0): boolean {
  if (depth > 5) return false;
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return exprCannotThrowTournamentKey(e.a, fnsMap, depth) && exprCannotThrowTournamentKey(e.b, fnsMap, depth);
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return exprCannotThrowTournamentKey(e.a, fnsMap, depth);
    case 'natun':
      return (
        (e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2' ||
          e.op === 'prefix_xor') &&
        exprCannotThrowTournamentKey(e.a, fnsMap, depth)
      );
    case 'natbin': {
      if (
        e.op === 'sub' ||
        e.op === 'min' ||
        e.op === 'max' ||
        e.op === 'bit_and' ||
        e.op === 'bit_or' ||
        e.op === 'bit_xor'
      ) {
        return exprCannotThrowTournamentKey(e.a, fnsMap, depth) && exprCannotThrowTournamentKey(e.b, fnsMap, depth);
      }
      if (e.op === 'div' || e.op === 'mod') {
        return e.b.k === 'nat' && e.b.v > 0 && exprCannotThrowTournamentKey(e.a, fnsMap, depth);
      }
      if (e.op === 'add') {
        if (e.a.k === 'nat' && e.a.v <= 65536) return exprCannotThrowTournamentKey(e.b, fnsMap, depth);
        if (e.b.k === 'nat' && e.b.v <= 65536) return exprCannotThrowTournamentKey(e.a, fnsMap, depth);
      }
      return false;
    }
    case 'cons':
      return exprCannotThrowTournamentKey(e.h, fnsMap, depth) && exprCannotThrowTournamentKey(e.t, fnsMap, depth);
    case 'ctor':
      return e.args.every((a) => exprCannotThrowTournamentKey(a, fnsMap, depth));
    case 'call': {
      const callee = fnsMap.get(e.f);
      if (callee === undefined || callee.recursive) return false;
      if (!e.args.every((a) => exprCannotThrowTournamentKey(a, fnsMap, depth))) return false;
      return stmtCannotThrowTournamentKey(callee.body, fnsMap, depth + 1);
    }
    default:
      return false;
  }
}

export function stmtCannotThrowTournamentKey(st: Stmt, fnsMap: ReadonlyMap<string, Fn>, depth = 0): boolean {
  if (depth > 5) return false;
  switch (st.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprCannotThrowTournamentKey(st.e, fnsMap, depth);
    case 'let':
      return exprCannotThrowTournamentKey(st.e, fnsMap, depth) && stmtCannotThrowTournamentKey(st.body, fnsMap, depth);
    case 'match':
      return (
        st.arms.every((a) => stmtCannotThrowTournamentKey(a.body, fnsMap, depth)) &&
        (st.dflt === null || stmtCannotThrowTournamentKey(st.dflt, fnsMap, depth))
      );
  }
}

export interface ProjPath {
  readonly side: WinnerSide;
  readonly path: readonly number[];
}

export interface SymEnv {
  readonly projs: ReadonlyMap<string, ProjPath>;
  readonly invs: ReadonlyMap<string, number>;
  readonly lets: ReadonlyMap<string, Expr>;
}

export interface RankRegimeNode {
  readonly condSkeleton: string;
  readonly tChild: RankRegimeNode | null;
  readonly fChild: RankRegimeNode | null;
}

interface SymInterval {
  readonly base: string | null;
  readonly lo: number;
  readonly hi: number;
}

export function resolveProjVar(name: string, env: SymEnv, depth = 0): ProjPath | undefined {
  if (depth > 8) return undefined;
  const direct = env.projs.get(name);
  if (direct !== undefined) return direct;
  const bound = env.lets.get(name);
  if (bound?.k === 'var') return resolveProjVar(bound.n, env, depth + 1);
  return undefined;
}

export function keySkeleton(e: Expr, side: WinnerSide, env: SymEnv, depth = 0): string | null {
  if (depth > 16) return null;
  switch (e.k) {
    case 'var': {
      const p = resolveProjVar(e.n, env);
      if (p !== undefined) {
        return p.side === side ? (p.path.length === 0 ? '$SELF' : `$SELF.${p.path.join('.')}`) : null;
      }
      const inv = env.invs.get(e.n);
      if (inv !== undefined) return `$INV(${inv})`;
      const bound = env.lets.get(e.n);
      return bound !== undefined ? keySkeleton(bound, side, env, depth + 1) : null;
    }
    case 'nat':
    case 'u32':
      return `${e.k}:${e.v}`;
    case 'bool':
      return `b:${e.v ? 1 : 0}`;
    case 'nil':
      return 'nil';
    case 'natun':
    case 'u32un':
    case 'u32tonat':
      return (() => {
        const a = keySkeleton(e.a, side, env, depth + 1);
        return a === null ? null : `${e.k}:${e.op}(${a})`;
      })();
    case 'u32fromnat':
    case 'booltonat':
      return (() => {
        const a = keySkeleton(e.a, side, env, depth + 1);
        return a === null ? null : `${e.k}(${a})`;
      })();
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp': {
      const a = keySkeleton(e.a, side, env, depth + 1);
      const b = keySkeleton(e.b, side, env, depth + 1);
      if (a === null || b === null) return null;
      if (
        (e.k === 'natbin' || e.k === 'u32bin') &&
        (e.op === 'add' || e.op === 'mul' || e.op === 'min' || e.op === 'max')
      ) {
        return a <= b ? `${e.k}:${e.op}(${a},${b})` : `${e.k}:${e.op}(${b},${a})`;
      }
      if (e.k === 'cmp' && (e.op === '==' || e.op === '!=')) {
        return a <= b ? `cmp:${e.op}(${a},${b})` : `cmp:${e.op}(${b},${a})`;
      }
      return `${e.k}:${e.op}(${a},${b})`;
    }
    case 'ctor': {
      const parts: string[] = [];
      for (const arg of e.args) {
        const s = keySkeleton(arg, side, env, depth + 1);
        if (s === null) return null;
        parts.push(s);
      }
      return `ctor:${e.ctor}(${parts.join(',')})`;
    }
    case 'call': {
      const parts: string[] = [];
      for (const arg of e.args) {
        const s = keySkeleton(arg, side, env, depth + 1);
        if (s === null) return null;
        parts.push(s);
      }
      return `call:${e.f}(${parts.join(',')})`;
    }
    default:
      return null;
  }
}

export function matchSymmetricKeyPair(
  lhs: Expr,
  rhs: Expr,
  env: SymEnv,
): { readonly skel: string; readonly lhsSide: WinnerSide } | null {
  const la = keySkeleton(lhs, 'A', env);
  const rb = keySkeleton(rhs, 'B', env);
  if (la !== null && la === rb && la.includes('$SELF')) return { skel: la, lhsSide: 'A' };
  const lb = keySkeleton(lhs, 'B', env);
  const ra = keySkeleton(rhs, 'A', env);
  if (lb !== null && lb === ra && lb.includes('$SELF')) return { skel: lb, lhsSide: 'B' };
  return null;
}

export function extractChainedBoolAndIf(
  s: Stmt,
): { readonly conds: readonly Expr[]; readonly tArm: Stmt; readonly fArm: Stmt } | null {
  const bif = extractBoolIfStmt(s);
  if (bif === null) return null;
  const conds: Expr[] = [bif.condExpr];
  let curT = bif.tArm;
  const curF = bif.fArm;
  for (;;) {
    const inner = extractBoolIfStmt(curT);
    if (inner === null || !stmtStructEq(inner.fArm, curF)) break;
    conds.push(inner.condExpr);
    curT = inner.tArm;
  }
  return { conds, tArm: curT, fArm: curF };
}

function intervalsPairwiseDisjoint(aList: readonly SymInterval[], bList: readonly SymInterval[]): boolean {
  for (const a of aList) {
    for (const b of bList) {
      if (a.base !== b.base) return false;
      if (!(a.hi < b.lo || b.hi < a.lo)) return false;
    }
  }
  return true;
}

export function extractDisjointRankRegimeTree(
  rawExpr: Expr,
  side: WinnerSide,
  callerEnv: SymEnv,
  fnsMap: ReadonlyMap<string, Fn>,
): RankRegimeNode | null {
  const e = rawExpr.k === 'var' ? (callerEnv.lets.get(rawExpr.n) ?? rawExpr) : rawExpr;
  if (e.k !== 'call') return null;
  const rankFn = fnsMap.get(e.f);
  if (
    rankFn === undefined ||
    rankFn.recursive ||
    rankFn.params.length !== e.args.length ||
    (rankFn.ret.k !== 'nat' && rankFn.ret.k !== 'u32')
  ) {
    return null;
  }
  const projs = new Map<string, ProjPath>();
  const invs = new Map<string, number>();
  for (let i = 0; i < rankFn.params.length; i++) {
    const p = rankFn.params[i];
    const arg = e.args[i];
    if (p === undefined || arg === undefined) return null;
    const sk = keySkeleton(arg, side, callerEnv);
    if (sk === '$SELF') {
      projs.set(p.name, { side: 'A', path: [] });
    } else if (sk !== null && sk.startsWith('$INV(') && sk.endsWith(')')) {
      const idx = Number(sk.slice(5, -1));
      if (!Number.isInteger(idx)) return null;
      invs.set(p.name, idx);
    } else {
      return null;
    }
  }
  const walkRank = (
    st: Stmt,
    rEnv: SymEnv,
    upperBounds: ReadonlyMap<string, { readonly base: string; readonly hi: number }>,
  ): { readonly intervals: readonly SymInterval[]; readonly regime: RankRegimeNode | null } | null => {
    if (st.k === 'let') {
      const nextLets = new Map(rEnv.lets);
      nextLets.set(st.n, st.e);
      return walkRank(st.body, { ...rEnv, lets: nextLets }, upperBounds);
    }
    if (
      st.k === 'match' &&
      st.ty.k === 'adt' &&
      st.dflt === null &&
      st.arms.length === 1 &&
      adtCtors(st.ty).length === 1
    ) {
      const arm = st.arms[0];
      const proj = resolveProjVar(st.scrut, rEnv);
      if (arm !== undefined && proj !== undefined) {
        const nextProjs = new Map(rEnv.projs);
        arm.binds.forEach((b, fi) => nextProjs.set(b.n, { side: proj.side, path: [...proj.path, fi] }));
        return walkRank(arm.body, { ...rEnv, projs: nextProjs }, upperBounds);
      }
    }
    const chained = extractChainedBoolAndIf(st);
    if (chained !== null) {
      const nextBounds = new Map(upperBounds);
      const condSkels: string[] = [];
      let allSkelsOk = true;
      for (const c of chained.conds) {
        const cSk = keySkeleton(c, 'A', rEnv);
        if (cSk === null) allSkelsOk = false;
        else condSkels.push(cSk);
        const ce = c.k === 'var' ? (rEnv.lets.get(c.n) ?? c) : c;
        if (ce.k === 'cmp' && (ce.op === '<=' || ce.op === '<')) {
          const lhsSk = keySkeleton(ce.a, 'A', rEnv);
          const rhsSk = keySkeleton(ce.b, 'A', rEnv);
          if (lhsSk !== null && rhsSk !== null && rhsSk.startsWith('$INV(')) {
            nextBounds.set(lhsSk, { base: rhsSk, hi: ce.op === '<=' ? 0 : -1 });
          }
        }
      }
      const tRes = walkRank(chained.tArm, rEnv, nextBounds);
      const fRes = walkRank(chained.fArm, rEnv, upperBounds);
      if (tRes === null || fRes === null) return null;
      const disjoint =
        allSkelsOk &&
        tRes.intervals.length > 0 &&
        fRes.intervals.length > 0 &&
        intervalsPairwiseDisjoint(tRes.intervals, fRes.intervals);
      return {
        intervals: [...tRes.intervals, ...fRes.intervals],
        regime: disjoint ? { condSkeleton: condSkels.join(' && '), tChild: tRes.regime, fChild: fRes.regime } : null,
      };
    }
    if (st.k === 'match') {
      const allIntervals: SymInterval[] = [];
      for (const a of st.arms) {
        const sub = walkRank(a.body, rEnv, upperBounds);
        if (sub === null) return null;
        allIntervals.push(...sub.intervals);
      }
      if (st.dflt !== null) {
        const sub = walkRank(st.dflt, rEnv, upperBounds);
        if (sub === null) return null;
        allIntervals.push(...sub.intervals);
      }
      return { intervals: allIntervals, regime: null };
    }
    if (st.k === 'ret') {
      if (st.e.k === 'nat' || st.e.k === 'u32') {
        return { intervals: [{ base: null, lo: st.e.v, hi: st.e.v }], regime: null };
      }
      const pc = extractPlusConst(st.e);
      if (pc !== null) {
        const baseSk = keySkeleton(pc.base, 'A', rEnv);
        if (baseSk !== null && baseSk.startsWith('$INV(')) {
          return { intervals: [{ base: baseSk, lo: pc.offset, hi: pc.offset }], regime: null };
        }
      }
      const selfSk = keySkeleton(st.e, 'A', rEnv);
      const ub = selfSk !== null ? upperBounds.get(selfSk) : undefined;
      if (ub !== undefined) {
        return { intervals: [{ base: ub.base, lo: -Infinity, hi: ub.hi }], regime: null };
      }
    }
    return null;
  };
  return walkRank(rankFn.body, { projs, invs, lets: new Map() }, new Map())?.regime ?? null;
}
