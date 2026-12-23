// Path-sensitive relational & interval context refinement across Bool/Nat matches and Let bindings.
import {
  type Expr,
  exprReadsVar,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExprWithFns,
  type Rel,
} from '../../../ir.js';
import {
  exprInterval,
  flipRel,
  negateRel,
  pairKey,
  type RelContext,
  type ScalarInterval,
  UNBOUNDED_NAT,
  UNBOUNDED_U32,
  type VarOrderRel,
} from './intervals.js';

function recordOrderFact(facts: Map<string, VarOrderRel>, cmpTy: 'nat' | 'u32', a: string, b: string, op: Rel): void {
  if (a === b) return;
  const fwd = pairKey(cmpTy, a, b);
  const rev = pairKey(cmpTy, b, a);
  const prev = facts.get(fwd);
  switch (op) {
    case '==':
      facts.set(fwd, 'eq');
      facts.set(rev, 'eq');
      break;
    case '!=':
      if (prev === 'le') facts.set(fwd, 'lt');
      else if (prev === undefined) facts.set(fwd, 'ne');
      if (facts.get(rev) === 'le') facts.set(rev, 'lt');
      else if (facts.get(rev) === undefined) facts.set(rev, 'ne');
      break;
    case '<':
      facts.set(fwd, 'lt');
      break;
    case '<=':
      if (prev === 'ne') facts.set(fwd, 'lt');
      else if (prev !== 'lt' && prev !== 'eq') {
        if (facts.get(rev) === 'le') {
          facts.set(fwd, 'eq');
          facts.set(rev, 'eq');
        } else {
          facts.set(fwd, 'le');
        }
      }
      break;
    case '>':
      recordOrderFact(facts, cmpTy, b, a, '<');
      break;
    case '>=':
      recordOrderFact(facts, cmpTy, b, a, '<=');
      break;
  }
}

function tightenVarByConstRel(
  bounds: Map<string, ScalarInterval>,
  varName: string,
  varTy: 'nat' | 'u32',
  op: Rel,
  k: number,
): void {
  const cur = bounds.get(varName) ?? (varTy === 'u32' ? UNBOUNDED_U32 : UNBOUNDED_NAT);
  let lo = cur.min;
  let hi = cur.max;
  switch (op) {
    case '==':
      lo = Math.max(lo, k);
      hi = Math.min(hi, k);
      break;
    case '!=':
      if (k === lo) lo = k + 1;
      if (k === hi) hi = k - 1;
      break;
    case '<':
      hi = Math.min(hi, k - 1);
      break;
    case '<=':
      hi = Math.min(hi, k);
      break;
    case '>':
      lo = Math.max(lo, k + 1);
      break;
    case '>=':
      lo = Math.max(lo, k);
      break;
  }
  if (lo <= hi && (lo !== cur.min || hi !== cur.max)) {
    bounds.set(varName, { min: lo, max: hi });
  }
}

function refineForCondExpr(
  cond: Expr,
  whenTrue: boolean,
  bounds: Map<string, ScalarInterval>,
  orderFacts: Map<string, VarOrderRel>,
  boolDefs: ReadonlyMap<string, Expr>,
  fns: ReadonlyMap<string, Fn> | undefined,
  depth: number,
): void {
  if (depth > 6) return;
  if (cond.k === 'var' && cond.ty.k === 'bool') {
    const def = boolDefs.get(cond.n);
    if (def !== undefined) refineForCondExpr(def, whenTrue, bounds, orderFacts, boolDefs, fns, depth + 1);
    return;
  }
  if (cond.k === 'call' && cond.args.length === 1 && cond.args[0] !== undefined && fns !== undefined) {
    if (isBoolNegationCall(fns.get(cond.f)) !== null) {
      refineForCondExpr(cond.args[0], !whenTrue, bounds, orderFacts, boolDefs, fns, depth + 1);
    }
    return;
  }
  if (cond.k !== 'cmp') return;
  const effOp = whenTrue ? cond.op : negateRel(cond.op);
  const cmpTy = cond.ty;

  const parseLit = (x: Expr): number | null => {
    if (cmpTy === 'nat' && x.k === 'nat' && Number.isSafeInteger(x.v) && x.v >= 0) return x.v;
    if (cmpTy === 'u32' && (x.k === 'u32' || x.k === 'nat')) return x.v >>> 0;
    return null;
  };

  if (cond.a.k === 'var' && cond.a.ty.k === cmpTy) {
    const k = parseLit(cond.b);
    if (k !== null) {
      tightenVarByConstRel(bounds, cond.a.n, cmpTy, effOp, k);
    } else if (cond.b.k === 'var' && cond.b.ty.k === cmpTy) {
      recordOrderFact(orderFacts, cmpTy, cond.a.n, cond.b.n, effOp);
      const ib = bounds.get(cond.b.n);
      if (ib !== undefined) {
        if ((effOp === '<' || effOp === '<=' || effOp === '==') && Number.isFinite(ib.max)) {
          tightenVarByConstRel(bounds, cond.a.n, cmpTy, effOp === '<' ? '<' : '<=', ib.max);
        }
        if ((effOp === '>' || effOp === '>=' || effOp === '==') && ib.min > 0) {
          tightenVarByConstRel(bounds, cond.a.n, cmpTy, effOp === '>' ? '>' : '>=', ib.min);
        }
      }
    }
    return;
  }
  if (cond.b.k === 'var' && cond.b.ty.k === cmpTy) {
    const k = parseLit(cond.a);
    if (k !== null) {
      tightenVarByConstRel(bounds, cond.b.n, cmpTy, flipRel(effOp), k);
    }
  }
}

export function refineRelContextForBoolMatch(
  ctx: RelContext,
  scrut: string,
  whenTrue: boolean,
  fns?: ReadonlyMap<string, Fn>,
): RelContext {
  const def = ctx.boolDefs.get(scrut);
  if (def === undefined) return ctx;
  const bounds = new Map(ctx.bounds);
  const orderFacts = new Map(ctx.orderFacts);
  refineForCondExpr(def, whenTrue, bounds, orderFacts, ctx.boolDefs, fns, 0);
  return { bounds, orderFacts, boolDefs: ctx.boolDefs };
}

export function refineRelContextForNatMatch(
  ctx: RelContext,
  scrut: string,
  isZero: boolean,
  predBind: string | undefined,
): RelContext {
  const bounds = new Map(ctx.bounds);
  let orderFacts = ctx.orderFacts;
  let boolDefs = ctx.boolDefs;
  if (predBind !== undefined) {
    const nextFacts = new Map<string, VarOrderRel>();
    for (const [k, v] of orderFacts) {
      const parts = k.split('::');
      if (parts[1] !== predBind && parts[2] !== predBind) nextFacts.set(k, v);
    }
    orderFacts = nextFacts;
    const nextDefs = new Map<string, Expr>();
    for (const [k, d] of boolDefs) {
      if (k !== predBind && !exprReadsVar(d, predBind)) nextDefs.set(k, d);
    }
    boolDefs = nextDefs;
  }
  const cur = bounds.get(scrut) ?? UNBOUNDED_NAT;
  if (isZero) {
    if (0 >= cur.min && 0 <= cur.max) bounds.set(scrut, { min: 0, max: 0 });
  } else {
    const nextLo = Math.max(1, cur.min);
    if (nextLo <= cur.max) bounds.set(scrut, { min: nextLo, max: cur.max });
    if (predBind !== undefined && predBind !== scrut) {
      const predHi = Number.isFinite(cur.max) ? Math.max(0, cur.max - 1) : Number.POSITIVE_INFINITY;
      bounds.set(predBind, { min: Math.max(0, nextLo - 1), max: predHi });
    }
  }
  return { bounds, orderFacts, boolDefs };
}

export function killAllBindsInRelContext(ctx: RelContext, bindNames: ReadonlySet<string>): RelContext {
  if (bindNames.size === 0) return ctx;
  const bounds = new Map(ctx.bounds);
  for (const b of bindNames) bounds.delete(b);
  const orderFacts = new Map<string, VarOrderRel>();
  for (const [k, v] of ctx.orderFacts) {
    const parts = k.split('::');
    if (!bindNames.has(parts[1] ?? '') && !bindNames.has(parts[2] ?? '')) orderFacts.set(k, v);
  }
  const boolDefs = new Map<string, Expr>();
  for (const [k, d] of ctx.boolDefs) {
    if (bindNames.has(k)) continue;
    let shadowed = false;
    for (const b of bindNames) {
      if (exprReadsVar(d, b)) {
        shadowed = true;
        break;
      }
    }
    if (!shadowed) boolDefs.set(k, d);
  }
  return { bounds, orderFacts, boolDefs };
}

export function updateRelContextForLet(
  ctx: RelContext,
  letName: string,
  letTyKind: string,
  initExpr: Expr,
  fns: ReadonlyMap<string, Fn> | undefined,
): RelContext {
  const preIv =
    (letTyKind === 'nat' || letTyKind === 'u32') && isTotalPureExprWithFns(initExpr, fns)
      ? exprInterval(initExpr, ctx)
      : null;
  const cleaned = killAllBindsInRelContext(ctx, new Set([letName]));
  const bounds = new Map(cleaned.bounds);
  const boolDefs = new Map(cleaned.boolDefs);
  if (preIv !== null) {
    bounds.set(letName, preIv);
  } else if (letTyKind === 'u32') {
    bounds.set(letName, UNBOUNDED_U32);
  } else if (letTyKind === 'nat') {
    bounds.set(letName, UNBOUNDED_NAT);
  }
  if (letTyKind === 'bool' && !exprReadsVar(initExpr, letName)) {
    boolDefs.set(letName, initExpr);
  }
  return { bounds, orderFacts: cleaned.orderFacts, boolDefs };
}

function isBoolNegationCall(callee: Fn | undefined): string | null {
  if (callee === undefined || callee.recursive || callee.params.length !== 1 || callee.ret.k !== 'bool') return null;
  const p0 = callee.params[0];
  if (p0 === undefined || p0.ty.k !== 'bool') return null;
  if (callee.body.k !== 'match' || callee.body.scrut !== p0.name || !isExhaustiveBoolMatch(callee.body)) return null;
  const tArm = callee.body.arms.find((a) => a.ctor === 'True')?.body ?? callee.body.dflt;
  const fArm = callee.body.arms.find((a) => a.ctor === 'False')?.body ?? callee.body.dflt;
  if (tArm?.k === 'ret' && fArm?.k === 'ret' && tArm.e.k === 'bool' && fArm.e.k === 'bool' && !tArm.e.v && fArm.e.v) {
    return p0.name;
  }
  return null;
}
