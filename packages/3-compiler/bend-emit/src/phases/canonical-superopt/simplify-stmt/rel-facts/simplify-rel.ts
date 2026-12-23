// Expression simplification driven by path-sensitive intervals and two-variable order implications.
import { type Expr, type Fn, isTotalPureExprWithFns, withChildren } from '../../../ir.js';
import { exprInterval, exprScalarDomain, pairKey, type RelContext } from './intervals.js';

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
