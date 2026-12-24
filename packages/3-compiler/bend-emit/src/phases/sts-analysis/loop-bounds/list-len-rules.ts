// Constant-replicate and exact/positive list-length rule extraction for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { type Arm, type Expr, exprCalls, exprReadsVar, type Fn, isExhaustiveNatMatch } from '../../ir.js';
import type { StsConstReplicateRule, StsNatRepr } from '../types-and-helpers.js';

function closedConstAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args[0] === undefined ? e.ctor : null;
  if (e.k === 'cons') return closedConstAtomTag(e.h) !== null && closedConstAtomTag(e.t) !== null ? 'cons' : null;
  return null;
}

/**
 * Detect functions of the shape `f(n: Nat) -> List<T>` where `Zero -> []` and `Succ(p) -> C <> f(p)`
 * for a closed constant element `C` (e.g. `replicate_zero`). Small constant calls `f(0)`..`f(4)` can
 * fold directly into module-level `Immutable` list singletons without a runtime loop or allocation.
 */
/** @checkfree */
export function computeConstReplicateRules(fns: readonly Fn[]): CheckFree<Map<string, StsConstReplicateRule>> {
  const rules = new Map<string, StsConstReplicateRule>();
  for (const f of fns) {
    if (
      !f.recursive ||
      f.params.length !== 1 ||
      f.params[0]?.ty.k !== 'nat' ||
      f.ret.k !== 'list' ||
      f.body.k !== 'match' ||
      f.body.scrut !== f.params[0].name ||
      !isExhaustiveNatMatch(f.body)
    ) {
      continue;
    }
    const armMap = new Map<string, Arm>(f.body.arms.map((a) => [a.ctor, a]));
    const zArm = armMap.get('Zero')?.body;
    const sArm = armMap.get('Succ');
    const pb = sArm?.binds[0];
    if (
      zArm?.k === 'ret' &&
      zArm.e.k === 'nil' &&
      sArm?.body.k === 'ret' &&
      sArm.body.e.k === 'cons' &&
      pb !== undefined &&
      sArm.body.e.t.k === 'call' &&
      sArm.body.e.t.f === f.name &&
      sArm.body.e.t.args.length === 1 &&
      sArm.body.e.t.args[0]?.k === 'var' &&
      sArm.body.e.t.args[0].n === pb.n &&
      !exprReadsVar(sArm.body.e.h, pb.n) &&
      !exprCalls(sArm.body.e.h, f.name) &&
      closedConstAtomTag(sArm.body.e.h) !== null
    ) {
      rules.set(f.name, { elTy: f.ret.el, elemExpr: sArm.body.e.h });
    }
  }
  return rules;
}

/**
 * Detect 1-arg `List<T> -> Nat` additive tail-recursive length/positive-weight counters `f(xs)`
 * whose `Con` branch unconditionally steps `f(tail)` adding `>= 1` to an accumulator initialized `>= 0`.
 * Calling such `f(xs)` when `xs` is proven `'Con'` (`nonEmptyListVars`) guarantees result `>= 1`.
 */
/** @checkfree */
function extractListAccStep(
  f: Fn,
  listParamName: string,
  accName: string,
  accArgIdx: number,
  listArgIdx: number,
): number | null {
  if (f.body.k !== 'match' || f.body.ty.k !== 'list' || f.body.scrut !== listParamName) return null;
  const armMap = new Map<string, Arm>(f.body.arms.map((a) => [a.ctor, a]));
  const nilArm = armMap.get('Nil')?.body;
  const conArm = armMap.get('Con');
  const tailBind = conArm?.binds[1];
  if (
    nilArm?.k !== 'ret' ||
    nilArm.e.k !== 'var' ||
    nilArm.e.n !== accName ||
    conArm?.body.k !== 'ret' ||
    conArm.body.e.k !== 'call' ||
    conArm.body.e.f !== f.name ||
    conArm.body.e.args.length !== 2 ||
    tailBind === undefined ||
    conArm.body.e.args[listArgIdx]?.k !== 'var' ||
    conArm.body.e.args[listArgIdx]?.n !== tailBind.n
  ) {
    return null;
  }
  const stepAcc = conArm.body.e.args[accArgIdx];
  if (stepAcc?.k === 'natbin' && stepAcc.op === 'add') {
    if (stepAcc.a.k === 'var' && stepAcc.a.n === accName && stepAcc.b.k === 'nat') return stepAcc.b.v;
    if (stepAcc.b.k === 'var' && stepAcc.b.n === accName && stepAcc.a.k === 'nat') return stepAcc.a.v;
  }
  return null;
}

/** @checkfree */
export function computeExactListLenFns(fns: readonly Fn[]): CheckFree<Set<string>> {
  const out = new Set<string>();
  const twoArgHelpers = new Map<string, { readonly listIdx: number; readonly accIdx: number }>();
  for (const f of fns) {
    if (f.tailRecursive && f.ret.k === 'nat') {
      if (
        f.params.length === 1 &&
        f.params[0]?.ty.k === 'list' &&
        f.additiveAcc !== undefined &&
        f.additiveAcc.ty.k === 'nat' &&
        f.additiveAcc.initExpr === undefined &&
        (f.additiveAcc.init ?? 0) === 0
      ) {
        if (extractListAccStep(f, f.params[0].name, f.additiveAcc.name, 1, 0) === 1) out.add(f.name);
      } else if (f.params.length === 2 && f.additiveAcc === undefined) {
        const [p0, p1] = f.params;
        if (p0?.ty.k === 'list' && p1?.ty.k === 'nat' && extractListAccStep(f, p0.name, p1.name, 1, 0) === 1) {
          twoArgHelpers.set(f.name, { listIdx: 0, accIdx: 1 });
        } else if (p1?.ty.k === 'list' && p0?.ty.k === 'nat' && extractListAccStep(f, p1.name, p0.name, 0, 1) === 1) {
          twoArgHelpers.set(f.name, { listIdx: 1, accIdx: 0 });
        }
      }
    }
  }
  for (const f of fns) {
    if (
      !f.recursive &&
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.ret.k === 'nat' &&
      f.body.k === 'ret' &&
      f.body.e.k === 'call'
    ) {
      const h = twoArgHelpers.get(f.body.e.f);
      if (h !== undefined && f.body.e.args.length === 2) {
        const lArg = f.body.e.args[h.listIdx];
        const aArg = f.body.e.args[h.accIdx];
        if (lArg?.k === 'var' && lArg.n === f.params[0].name && aArg?.k === 'nat' && aArg.v === 0) out.add(f.name);
      }
    }
  }
  return out;
}

export function computeNonEmptyListPosFns(fns: readonly Fn[], natRepr: StsNatRepr): CheckFree<Set<string>> {
  const out = new Set<string>();
  if (natRepr === 'u32') return out;
  const twoArgPos = new Map<string, { readonly listIdx: number; readonly accIdx: number }>();
  for (const f of fns) {
    if (!f.tailRecursive || f.ret.k !== 'nat') continue;
    if (
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.additiveAcc !== undefined &&
      f.additiveAcc.ty.k === 'nat' &&
      f.additiveAcc.initExpr === undefined &&
      (f.additiveAcc.init ?? 0) >= 0
    ) {
      const step = extractListAccStep(f, f.params[0].name, f.additiveAcc.name, 1, 0);
      if (step !== null && step >= 1) out.add(f.name);
    } else if (f.params.length === 2 && f.additiveAcc === undefined) {
      const [p0, p1] = f.params;
      if (p0?.ty.k === 'list' && p1?.ty.k === 'nat' && (extractListAccStep(f, p0.name, p1.name, 1, 0) ?? 0) >= 1) {
        twoArgPos.set(f.name, { listIdx: 0, accIdx: 1 });
      } else if (
        p1?.ty.k === 'list' &&
        p0?.ty.k === 'nat' &&
        (extractListAccStep(f, p1.name, p0.name, 0, 1) ?? 0) >= 1
      ) {
        twoArgPos.set(f.name, { listIdx: 1, accIdx: 0 });
      }
    }
  }
  for (const f of fns) {
    if (
      !f.recursive &&
      f.params.length === 1 &&
      f.params[0]?.ty.k === 'list' &&
      f.ret.k === 'nat' &&
      f.body.k === 'ret' &&
      f.body.e.k === 'call'
    ) {
      const h = twoArgPos.get(f.body.e.f);
      if (h !== undefined && f.body.e.args.length === 2) {
        const lArg = f.body.e.args[h.listIdx];
        const aArg = f.body.e.args[h.accIdx];
        if (lArg?.k === 'var' && lArg.n === f.params[0].name && aArg?.k === 'nat' && aArg.v >= 0) out.add(f.name);
      }
    }
  }
  return out;
}
