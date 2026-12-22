// Top-level Nat closed-form lowering driver combining structural, fuel-divmod, log2, and recurrence solvers.
import { type Fn, NAT } from '../ir.js';
import {
  bareName,
  NAMED_NAT_BIN,
  structuralNatBin,
  structuralNatCond,
  structuralNatFuelHalvingLog,
  structuralNatUnary,
  verifyBinCandidate,
  verifyUnCandidate,
} from '../peano-closed-form.js';
import { structuralNatFuelDivMod } from './fuel-divmod.js';
import {
  structuralNatTailOrPolyMulti,
  verifyCondExprCandidate,
  verifyMultiNatExprCandidate,
  verifyUnaryExprCandidate,
} from './poly-multi.js';

export function lowerNatOp(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  if (f.ret.k !== 'nat') return f;
  const condCand = structuralNatCond(f);
  if (condCand !== undefined && verifyCondExprCandidate(fns, f, condCand)) {
    return { ...f, recursive: false, body: { k: 'ret', e: condCand } };
  }
  if (f.params.length === 2 && f.params[0]?.ty.k === 'nat' && f.params[1]?.ty.k === 'nat') {
    const a = f.params[0];
    const b = f.params[1];
    const structRes = structuralNatBin(f);
    if (structRes !== undefined && verifyBinCandidate(fns, f, structRes.op, structRes.swapped === true)) {
      const lhs = structRes.swapped === true ? b : a;
      const rhs = structRes.swapped === true ? a : b;
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'natbin',
            op: structRes.op,
            a: { k: 'var', n: lhs.name, ty: NAT },
            b: { k: 'var', n: rhs.name, ty: NAT },
          },
        },
      };
    }
    const namedOp = NAMED_NAT_BIN.get(bareName(f.name));
    if (namedOp !== undefined && verifyBinCandidate(fns, f, namedOp)) {
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: { k: 'natbin', op: namedOp, a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'var', n: b.name, ty: NAT } },
        },
      };
    }
    const fuelDivMod = structuralNatFuelDivMod(fns, f);
    if (fuelDivMod !== undefined) {
      const lhs = fuelDivMod.swapped ? b : a;
      const rhs = fuelDivMod.swapped ? a : b;
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'natbin',
            op: fuelDivMod.op,
            a: { k: 'var', n: lhs.name, ty: NAT },
            b: { k: 'var', n: rhs.name, ty: NAT },
          },
        },
      };
    }
  }
  const polyMulti = structuralNatTailOrPolyMulti(f, false);
  if (polyMulti !== undefined && verifyMultiNatExprCandidate(fns, f, polyMulti)) {
    return { ...f, recursive: false, body: { k: 'ret', e: polyMulti } };
  }
  if (f.params.length === 1 && f.params[0]?.ty.k === 'nat') {
    const a = f.params[0];
    const structUnary = structuralNatUnary(f);
    if (structUnary !== undefined && verifyUnaryExprCandidate(fns, f, a.name, structUnary)) {
      return { ...f, recursive: false, body: { k: 'ret', e: structUnary } };
    }
    const fuelLogOp = structuralNatFuelHalvingLog(fns, f);
    if (fuelLogOp !== undefined) {
      return {
        ...f,
        recursive: false,
        body: { k: 'ret', e: { k: 'natun', op: fuelLogOp, a: { k: 'var', n: a.name, ty: NAT } } },
      };
    }
    const bn = bareName(f.name);
    if (bn === 'popcount' && verifyUnCandidate(fns, f, 'popcount')) {
      return {
        ...f,
        recursive: false,
        body: { k: 'ret', e: { k: 'natun', op: 'popcount', a: { k: 'var', n: a.name, ty: NAT } } },
      };
    }
    if (bn === 'ctz') {
      for (const variant of ['ctz_z0', 'ctz_z64'] as const) {
        if (verifyUnCandidate(fns, f, variant)) {
          return {
            ...f,
            recursive: false,
            body: { k: 'ret', e: { k: 'natun', op: variant, a: { k: 'var', n: a.name, ty: NAT } } },
          };
        }
      }
    }
  }
  return f;
}
