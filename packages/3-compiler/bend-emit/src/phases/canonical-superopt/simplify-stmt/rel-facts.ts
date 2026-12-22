// Path-sensitive scalar interval & symbolic two-variable relational implication solver for Canonical IR.
// Sound under both unbounded mathematical Nat and 32-bit wrapping UInt32 (--sts-u32 / C11) semantics.
import {
  type Expr,
  exprReadsVar,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExprWithFns,
  type Rel,
  withChildren,
} from '../../ir.js';

export interface ScalarInterval {
  readonly min: number;
  readonly max: number;
}

export type VarOrderRel = 'lt' | 'le' | 'eq' | 'ne';

export interface RelContext {
  readonly bounds: ReadonlyMap<string, ScalarInterval>;
  readonly orderFacts: ReadonlyMap<string, VarOrderRel>;
  readonly boolDefs: ReadonlyMap<string, Expr>;
}

const U32_MAX = 0xffff_ffff;
const UNBOUNDED_NAT: ScalarInterval = { min: 0, max: Number.POSITIVE_INFINITY };
const UNBOUNDED_U32: ScalarInterval = { min: 0, max: U32_MAX };

export function createInitialRelContext(fnItem: Fn): RelContext {
  const bounds = new Map<string, ScalarInterval>();
  for (const p of fnItem.params) {
    if (p.ty.k === 'u32') bounds.set(p.name, UNBOUNDED_U32);
    else if (p.ty.k === 'nat') bounds.set(p.name, UNBOUNDED_NAT);
  }
  return {
    bounds,
    orderFacts: new Map(),
    boolDefs: new Map(),
  };
}

function negateRel(op: Rel): Rel {
  switch (op) {
    case '==':
      return '!=';
    case '!=':
      return '==';
    case '<':
      return '>=';
    case '>=':
      return '<';
    case '<=':
      return '>';
    case '>':
      return '<=';
  }
}

function flipRel(op: Rel): Rel {
  switch (op) {
    case '==':
    case '!=':
      return op;
    case '<':
      return '>';
    case '>':
      return '<';
    case '<=':
      return '>=';
    case '>=':
      return '<=';
  }
}

function pairKey(ty: 'nat' | 'u32', a: string, b: string): string {
  return `${ty}::${a}::${b}`;
}

function exprScalarDomain(e: Expr): 'nat' | 'u32' | null {
  switch (e.k) {
    case 'nat':
    case 'natbin':
    case 'natun':
    case 'u32tonat':
    case 'booltonat':
      return 'nat';
    case 'u32':
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32fromnat':
      return 'u32';
    case 'var':
      return e.ty.k === 'nat' ? 'nat' : e.ty.k === 'u32' ? 'u32' : null;
    default:
      return null;
  }
}

export function exprInterval(e: Expr, ctx: RelContext): ScalarInterval | null {
  switch (e.k) {
    case 'nat':
      return { min: e.v, max: e.v };
    case 'u32': {
      const v = e.v >>> 0;
      return { min: v, max: v };
    }
    case 'booltonat':
      return { min: 0, max: 1 };
    case 'var':
      if (e.ty.k === 'u32') return ctx.bounds.get(e.n) ?? UNBOUNDED_U32;
      if (e.ty.k === 'nat') return ctx.bounds.get(e.n) ?? UNBOUNDED_NAT;
      return null;
    case 'u32tonat':
      return e.op === 'to_nat' ? exprInterval(e.a, ctx) : { min: 0, max: 32 };
    case 'u32fromnat': {
      const inner = exprInterval(e.a, ctx);
      if (inner !== null && inner.max <= U32_MAX) return inner;
      return UNBOUNDED_U32;
    }
    case 'natun': {
      const inner = exprInterval(e.a, ctx);
      if (inner === null) return UNBOUNDED_NAT;
      if (e.op === 'double') {
        const hi = inner.max * 2;
        return hi <= U32_MAX ? { min: inner.min * 2, max: hi } : UNBOUNDED_NAT;
      }
      if (e.op === 'bit_len' || e.op === 'log2' || e.op === 'popcount' || e.op === 'ctz_z0' || e.op === 'ctz_z64') {
        return inner.max <= U32_MAX ? { min: 0, max: 64 } : UNBOUNDED_NAT;
      }
      return UNBOUNDED_NAT;
    }
    case 'natbin': {
      const ia = exprInterval(e.a, ctx);
      const ib = exprInterval(e.b, ctx);
      if (ia === null || ib === null) return UNBOUNDED_NAT;
      switch (e.op) {
        case 'add': {
          const hi = ia.max + ib.max;
          return hi <= U32_MAX ? { min: ia.min + ib.min, max: hi } : UNBOUNDED_NAT;
        }
        case 'sub':
          return ia.max <= U32_MAX
            ? { min: Math.max(0, ia.min - ib.max), max: Math.max(0, ia.max - ib.min) }
            : UNBOUNDED_NAT;
        case 'mul': {
          if (ia.max === 0 || ib.max === 0) return { min: 0, max: 0 };
          const hi = ia.max * ib.max;
          return hi <= U32_MAX ? { min: ia.min * ib.min, max: hi } : UNBOUNDED_NAT;
        }
        case 'min':
          return { min: Math.min(ia.min, ib.min), max: Math.min(ia.max, ib.max) };
        case 'max':
          return { min: Math.max(ia.min, ib.min), max: Math.max(ia.max, ib.max) };
        case 'bit_and':
          return { min: 0, max: Math.min(ia.max, ib.max) };
        case 'mod':
          return ib.min >= 1 ? { min: 0, max: Math.min(ia.max, ib.max - 1) } : UNBOUNDED_NAT;
        case 'div':
          return ib.min >= 1 && ia.max <= U32_MAX
            ? {
                min: Number.isFinite(ib.max) ? Math.floor(ia.min / ib.max) : 0,
                max: Math.floor(ia.max / ib.min),
              }
            : UNBOUNDED_NAT;
        case 'shr':
          if (e.b.k === 'nat' && ia.max <= U32_MAX) {
            return e.b.v >= 32 ? { min: 0, max: 0 } : { min: ia.min >>> e.b.v, max: ia.max >>> e.b.v };
          }
          return UNBOUNDED_NAT;
        default:
          return UNBOUNDED_NAT;
      }
    }
    case 'u32bin': {
      const ia = exprInterval(e.a, ctx) ?? UNBOUNDED_U32;
      const ib = exprInterval(e.b, ctx) ?? UNBOUNDED_U32;
      switch (e.op) {
        case 'add': {
          const hi = ia.max + ib.max;
          return hi <= U32_MAX ? { min: ia.min + ib.min, max: hi } : UNBOUNDED_U32;
        }
        case 'mul': {
          if (ia.max === 0 || ib.max === 0) return { min: 0, max: 0 };
          const hi = ia.max * ib.max;
          return hi <= U32_MAX ? { min: ia.min * ib.min, max: hi } : UNBOUNDED_U32;
        }
        case 'min':
          return { min: Math.min(ia.min, ib.min), max: Math.min(ia.max, ib.max) };
        case 'max':
          return { min: Math.max(ia.min, ib.min), max: Math.max(ia.max, ib.max) };
        case 'bit_and':
          return { min: 0, max: Math.min(ia.max, ib.max, U32_MAX) };
        case 'mod':
          return ib.min >= 1 ? { min: 0, max: Math.min(ia.max, ib.max - 1, U32_MAX) } : UNBOUNDED_U32;
        case 'div':
          return ib.min >= 1
            ? {
                min: Math.floor(ia.min / Math.max(1, ib.max)),
                max: Math.floor(ia.max / ib.min),
              }
            : UNBOUNDED_U32;
        default:
          return UNBOUNDED_U32;
      }
    }
    case 'u32shift': {
      const ia = exprInterval(e.a, ctx) ?? UNBOUNDED_U32;
      if (e.op === 'shr' && e.b.k === 'nat') {
        return e.b.v >= 32 ? { min: 0, max: 0 } : { min: ia.min >>> e.b.v, max: ia.max >>> e.b.v };
      }
      return UNBOUNDED_U32;
    }
    default:
      return null;
  }
}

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

function querySymbolicOrder(
  ctx: RelContext,
  ty: 'nat' | 'u32',
  a: Expr,
  b: Expr,
): {
  readonly lt: boolean;
  readonly le: boolean;
  readonly gt: boolean;
  readonly ge: boolean;
  readonly eq: boolean;
  readonly ne: boolean;
} | null {
  if (a.k !== 'var' || b.k !== 'var' || a.ty.k !== ty || b.ty.k !== ty) return null;
  if (a.n === b.n) return { lt: false, le: true, gt: false, ge: true, eq: true, ne: false };
  const fwd = ctx.orderFacts.get(pairKey(ty, a.n, b.n));
  if (fwd === 'eq') return { lt: false, le: true, gt: false, ge: true, eq: true, ne: false };
  if (fwd === 'lt') return { lt: true, le: true, gt: false, ge: false, eq: false, ne: true };
  if (fwd === 'le') return { lt: false, le: true, gt: false, ge: false, eq: false, ne: false };
  const rev = ctx.orderFacts.get(pairKey(ty, b.n, a.n));
  if (rev === 'lt') return { lt: false, le: false, gt: true, ge: true, eq: false, ne: true };
  if (rev === 'le') return { lt: false, le: false, gt: false, ge: true, eq: false, ne: false };
  if (fwd === 'ne' || rev === 'ne') return { lt: false, le: false, gt: false, ge: false, eq: false, ne: true };
  return null;
}

export function simplifyExprWithRelFacts(root: Expr, ctx: RelContext, fns: ReadonlyMap<string, Fn> | undefined): Expr {
  const step = withChildren(root, (ch) => simplifyExprWithRelFacts(ch, ctx, fns));
  if (!isTotalPureExprWithFns(step, fns)) return step;

  const dom = exprScalarDomain(step);
  if (dom !== null && step.k !== 'nat' && step.k !== 'u32') {
    const iv = exprInterval(step, ctx);
    if (iv !== null && iv.min === iv.max && Number.isSafeInteger(iv.min) && iv.min >= 0) {
      return dom === 'u32' ? { k: 'u32', v: iv.min >>> 0 } : { k: 'nat', v: iv.min };
    }
  }

  if (step.k === 'cmp') {
    const sym = querySymbolicOrder(ctx, step.ty, step.a, step.b);
    if (sym !== null) {
      if (step.op === '==' && sym.eq) return { k: 'bool', v: true };
      if (step.op === '==' && sym.ne) return { k: 'bool', v: false };
      if (step.op === '!=' && sym.ne) return { k: 'bool', v: true };
      if (step.op === '!=' && sym.eq) return { k: 'bool', v: false };
      if (step.op === '<' && sym.lt) return { k: 'bool', v: true };
      if (step.op === '<' && sym.ge) return { k: 'bool', v: false };
      if (step.op === '<=' && sym.le) return { k: 'bool', v: true };
      if (step.op === '<=' && sym.gt) return { k: 'bool', v: false };
      if (step.op === '<=' && sym.ge) return { ...step, op: '==' };
      if (step.op === '>' && sym.gt) return { k: 'bool', v: true };
      if (step.op === '>' && sym.le) return { k: 'bool', v: false };
      if (step.op === '>=' && sym.ge) return { k: 'bool', v: true };
      if (step.op === '>=' && sym.lt) return { k: 'bool', v: false };
      if (step.op === '>=' && sym.le) return { ...step, op: '==' };
    }

    const aDom = exprScalarDomain(step.a);
    const bDom = exprScalarDomain(step.b);
    if (aDom === step.ty && bDom === step.ty) {
      const ia = exprInterval(step.a, ctx);
      const ib = exprInterval(step.b, ctx);
      if (ia !== null && ib !== null) {
        if (ia.max < ib.min) {
          return { k: 'bool', v: step.op === '<' || step.op === '<=' || step.op === '!=' };
        }
        if (ia.min > ib.max) {
          return { k: 'bool', v: step.op === '>' || step.op === '>=' || step.op === '!=' };
        }
        if (ia.max <= ib.min) {
          if (step.op === '<=') return { k: 'bool', v: true };
          if (step.op === '>') return { k: 'bool', v: false };
          if (step.op === '>=' && ia.max === ib.min && (ib.min === ib.max || ia.min === ia.max)) {
            return { ...step, op: '==' };
          }
        }
        if (ia.min >= ib.max) {
          if (step.op === '>=') return { k: 'bool', v: true };
          if (step.op === '<') return { k: 'bool', v: false };
          if (step.op === '<=' && ia.min === ib.max && (ia.min === ia.max || ib.min === ib.max)) {
            return { ...step, op: '==' };
          }
        }
      }
    }
    return step;
  }

  if (step.k === 'natbin' || step.k === 'u32bin') {
    const ty: 'nat' | 'u32' = step.k === 'u32bin' ? 'u32' : 'nat';
    const zeroLit: Expr = ty === 'u32' ? { k: 'u32', v: 0 } : { k: 'nat', v: 0 };
    const sym = querySymbolicOrder(ctx, ty, step.a, step.b);
    const ia = exprScalarDomain(step.a) === ty ? exprInterval(step.a, ctx) : null;
    const ib = exprScalarDomain(step.b) === ty ? exprInterval(step.b, ctx) : null;
    const aLeB = (sym?.le ?? false) || (ia !== null && ib !== null && ia.max <= ib.min);
    const bLeA = (sym?.ge ?? false) || (ia !== null && ib !== null && ib.max <= ia.min);
    const aLtB = (sym?.lt ?? false) || (ia !== null && ib !== null && ia.max < ib.min);

    if (step.op === 'min') {
      if (aLeB) return step.a;
      if (bLeA) return step.b;
    } else if (step.op === 'max') {
      if (aLeB) return step.b;
      if (bLeA) return step.a;
    } else if (step.op === 'sub') {
      if (ty === 'nat' && aLeB) return zeroLit;
      if (sym?.eq === true) return zeroLit;
    } else if (step.op === 'bit_xor' && sym?.eq === true) {
      return zeroLit;
    } else if ((step.op === 'bit_and' || step.op === 'bit_or') && sym?.eq === true) {
      return step.a;
    } else if (step.op === 'div' && aLtB && ib !== null && ib.min >= 1) {
      return zeroLit;
    } else if (step.op === 'mod' && aLtB && ib !== null && ib.min >= 1) {
      return step.a;
    }
  }

  return step;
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
