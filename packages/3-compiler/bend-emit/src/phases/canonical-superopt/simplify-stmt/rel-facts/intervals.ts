// Path-sensitive scalar interval lattice and domain helpers for Canonical IR.
import { type Expr, type Fn, type Rel } from '../../../ir.js';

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

export const U32_MAX = 0xffff_ffff;
export const UNBOUNDED_NAT: ScalarInterval = { min: 0, max: Number.POSITIVE_INFINITY };
export const UNBOUNDED_U32: ScalarInterval = { min: 0, max: U32_MAX };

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

export function negateRel(op: Rel): Rel {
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

export function flipRel(op: Rel): Rel {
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

export function pairKey(ty: 'nat' | 'u32', a: string, b: string): string {
  return `${ty}::${a}::${b}`;
}

export function exprScalarDomain(e: Expr): 'nat' | 'u32' | null {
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
