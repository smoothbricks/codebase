// Fuel-bounded Euclidean division and modulo recurrence recognizer.
import { evalExpr, type V } from '../frontend.js';
import {
  children,
  type Expr,
  exprCalls,
  exprEqualsVarPlusConst,
  extractPlusConst,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  type Param,
  type Stmt,
  substExpr,
} from '../ir.js';
import { extractLinearNatTerms, verifyBinCandidate } from '../peano-closed-form.js';

function findLargeNatLiteralInExpr(root: Expr, maxAllowed: number): number | null {
  if (root.k === 'nat' && root.v > maxAllowed) return root.v;
  for (const c of children(root)) {
    const hit = findLargeNatLiteralInExpr(c, maxAllowed);
    if (hit !== null) return hit;
  }
  return null;
}

function findLargeNatLiteralInStmt(s: Stmt, maxAllowed: number): number | null {
  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret':
      return findLargeNatLiteralInExpr(s.e, maxAllowed);
    case 'let':
      return findLargeNatLiteralInExpr(s.e, maxAllowed) ?? findLargeNatLiteralInStmt(s.body, maxAllowed);
    case 'match': {
      for (const a of s.arms) {
        const hit = findLargeNatLiteralInStmt(a.body, maxAllowed);
        if (hit !== null) return hit;
      }
      return s.dflt !== null ? findLargeNatLiteralInStmt(s.dflt, maxAllowed) : null;
    }
  }
}

function isPureFuelDivModHelper(
  fns: ReadonlyMap<string, Fn>,
  helper: Fn,
  fuelIdx: number,
  remIdx: number,
  divIdx: number,
  accIdx: number,
  divisorOffset: number,
  wantOp: 'div' | 'mod',
): boolean {
  if (wantOp === 'mod' && accIdx >= 0) return false;
  const fuelParam = helper.params[fuelIdx];
  const remParam = helper.params[remIdx];
  const divParam = helper.params[divIdx];
  const accParam = accIdx >= 0 ? helper.params[accIdx] : undefined;
  if (
    fuelParam === undefined ||
    remParam === undefined ||
    divParam === undefined ||
    (accIdx >= 0 && accParam === undefined) ||
    findLargeNatLiteralInStmt(helper.body, 2) !== null
  ) {
    return false;
  }

  const isSafeSubtree = (e: Expr, allowedVars: ReadonlySet<string>, depth = 0): boolean => {
    if (depth > 4) return false;
    switch (e.k) {
      case 'var':
        return allowedVars.has(e.n);
      case 'nat':
        return e.v >= 0 && e.v <= 2;
      case 'bool':
        return true;
      case 'booltonat':
        return isSafeSubtree(e.a, allowedVars, depth);
      case 'natun':
        return e.op === 'double' && isSafeSubtree(e.a, allowedVars, depth);
      case 'natbin':
        return (
          (e.op === 'add' || e.op === 'sub' || e.op === 'min' || e.op === 'max') &&
          isSafeSubtree(e.a, allowedVars, depth) &&
          isSafeSubtree(e.b, allowedVars, depth)
        );
      case 'cmp':
        return e.ty === 'nat' && isSafeSubtree(e.a, allowedVars, depth) && isSafeSubtree(e.b, allowedVars, depth);
      case 'call': {
        if (e.f === helper.name) return false;
        const callee = fns.get(e.f);
        if (
          callee === undefined ||
          callee.recursive ||
          callee.params.length > 3 ||
          !callee.params.every((p) => p.ty.k === 'nat' || p.ty.k === 'bool') ||
          (callee.ret.k !== 'nat' && callee.ret.k !== 'bool') ||
          findLargeNatLiteralInStmt(callee.body, 2) !== null
        ) {
          return false;
        }
        if (!e.args.every((arg) => isSafeSubtree(arg, allowedVars, depth))) return false;
        const checkCalleeStmt = (st: Stmt, cVars: ReadonlySet<string>): boolean => {
          switch (st.k) {
            case 'unreachable':
              return false;
            case 'ret':
              return isSafeSubtree(st.e, cVars, depth + 1);
            case 'let': {
              if (!isSafeSubtree(st.e, cVars, depth + 1)) return false;
              const next = new Set(cVars);
              next.add(st.n);
              return checkCalleeStmt(st.body, next);
            }
            case 'match': {
              if (!cVars.has(st.scrut)) return false;
              if (st.ty.k !== 'nat' && st.ty.k !== 'bool') return false;
              for (const arm of st.arms) {
                const next = new Set(cVars);
                for (const b of arm.binds) next.add(b.n);
                if (!checkCalleeStmt(arm.body, next)) return false;
              }
              return st.dflt === null || checkCalleeStmt(st.dflt, cVars);
            }
          }
        };
        return checkCalleeStmt(callee.body, new Set(callee.params.map((p) => p.name)));
      }
      default:
        return false;
    }
  };

  if (helper.body.k !== 'match' || helper.body.scrut !== fuelParam.name || !isExhaustiveNatMatch(helper.body)) {
    return false;
  }
  const fuelZero = helper.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const fuelSucc = helper.body.arms.find((x) => x.ctor === 'Succ');
  const fPred = fuelSucc?.binds[0];
  if (fuelZero === undefined || fuelSucc === undefined || fPred === undefined) return false;

  const baseVars = new Set(helper.params.map((p) => p.name));
  if (exprCalls(fuelZero.k === 'ret' ? fuelZero.e : { k: 'nat', v: 0 }, helper.name)) return false;
  const isPureBaseStmt = (st: Stmt, vars: ReadonlySet<string>): boolean => {
    if (st.k === 'ret') return !exprCalls(st.e, helper.name) && isSafeSubtree(st.e, vars);
    if (st.k === 'let') {
      if (exprCalls(st.e, helper.name) || !isSafeSubtree(st.e, vars)) return false;
      const nxt = new Set(vars);
      nxt.add(st.n);
      return isPureBaseStmt(st.body, nxt);
    }
    if (st.k === 'match' && vars.has(st.scrut) && (st.ty.k === 'nat' || st.ty.k === 'bool')) {
      return (
        st.arms.every((a) => {
          const nxt = new Set(vars);
          for (const b of a.binds) nxt.add(b.n);
          return isPureBaseStmt(a.body, nxt);
        }) &&
        (st.dflt === null || isPureBaseStmt(st.dflt, vars))
      );
    }
    return false;
  };
  if (!isPureBaseStmt(fuelZero, baseVars)) return false;

  type PathConstraint =
    | { readonly k: 'nat_zero'; readonly scrut: string }
    | { readonly k: 'nat_succ'; readonly scrut: string; readonly pred: string }
    | { readonly k: 'bool_val'; readonly scrut: string; readonly want: boolean }
    | { readonly k: 'let'; readonly name: string; readonly expr: Expr };

  const substStmtLocal = (s0: Stmt, sub: ReadonlyMap<string, Expr>): Stmt => {
    switch (s0.k) {
      case 'unreachable':
        return s0;
      case 'ret':
        return { k: 'ret', e: substExpr(s0.e, sub) };
      case 'let': {
        const eSub = substExpr(s0.e, sub);
        const next = new Map(sub);
        next.delete(s0.n);
        return { ...s0, e: eSub, body: substStmtLocal(s0.body, next) };
      }
      case 'match': {
        const sv = sub.get(s0.scrut);
        const nextScrut = sv !== undefined && sv.k === 'var' ? sv.n : s0.scrut;
        return {
          ...s0,
          scrut: nextScrut,
          arms: s0.arms.map((a) => {
            const next = new Map(sub);
            for (const b of a.binds) next.delete(b.n);
            return { ...a, body: substStmtLocal(a.body, next) };
          }),
          dflt: s0.dflt !== null ? substStmtLocal(s0.dflt, sub) : null,
        };
      }
    }
  };
  let sawRecStep = false;
  const verifySuccStmt = (st: Stmt, vars: ReadonlySet<string>, path: readonly PathConstraint[]): boolean => {
    switch (st.k) {
      case 'unreachable':
        return false;
      case 'let': {
        if (exprCalls(st.e, helper.name) || !isSafeSubtree(st.e, vars)) return false;
        const nxt = new Set(vars);
        nxt.add(st.n);
        return verifySuccStmt(st.body, nxt, [...path, { k: 'let', name: st.n, expr: st.e }]);
      }
      case 'match': {
        if (!vars.has(st.scrut)) return false;
        if (st.ty.k === 'nat' && isExhaustiveNatMatch(st)) {
          const zArm = st.arms.find((x) => x.ctor === 'Zero');
          const sArm = st.arms.find((x) => x.ctor === 'Succ');
          const pb = sArm?.binds[0];
          if (zArm === undefined || sArm === undefined || pb === undefined) return false;
          if (!verifySuccStmt(zArm.body, vars, [...path, { k: 'nat_zero', scrut: st.scrut }])) return false;
          const nxt = new Set(vars);
          nxt.add(pb.n);
          return verifySuccStmt(sArm.body, nxt, [...path, { k: 'nat_succ', scrut: st.scrut, pred: pb.n }]);
        }
        if (st.ty.k === 'bool' && isExhaustiveBoolMatch(st)) {
          const tArm = st.arms.find((x) => x.ctor === 'True');
          const fArm = st.arms.find((x) => x.ctor === 'False');
          if (tArm === undefined || fArm === undefined) return false;
          return (
            verifySuccStmt(tArm.body, vars, [...path, { k: 'bool_val', scrut: st.scrut, want: true }]) &&
            verifySuccStmt(fArm.body, vars, [...path, { k: 'bool_val', scrut: st.scrut, want: false }])
          );
        }
        return false;
      }
      case 'ret': {
        if (st.e.k === 'call' && st.e.f !== helper.name && !st.e.args.some((a) => exprCalls(a, helper.name))) {
          const callE = st.e;
          const stepFn = fns.get(callE.f);
          if (
            stepFn !== undefined &&
            stepFn.ret.k === 'nat' &&
            stepFn.params.length === callE.args.length &&
            stepFn.params.every((p) => p.ty.k === 'nat' || p.ty.k === 'bool') &&
            findLargeNatLiteralInStmt(stepFn.body, 2) === null
          ) {
            const subst = new Map<string, Expr>();
            let argsSafe = true;
            stepFn.params.forEach((p, idx) => {
              const arg = callE.args[idx];
              if (arg === undefined || !isSafeSubtree(arg, vars)) argsSafe = false;
              else subst.set(p.name, arg);
            });
            if (argsSafe) {
              let inlined: Stmt = substStmtLocal(stepFn.body, subst);
              if (inlined.k === 'match' && !vars.has(inlined.scrut)) {
                const scrutExpr = subst.get(inlined.scrut);
                if (scrutExpr !== undefined) {
                  const tmpName = `__divmod_cond_${path.length}`;
                  inlined = {
                    k: 'let',
                    n: tmpName,
                    ty: inlined.ty,
                    e: scrutExpr,
                    body: { ...inlined, scrut: tmpName },
                  };
                }
              }
              return verifySuccStmt(inlined, vars, path);
            }
          }
        }
        if (!exprCalls(st.e, helper.name)) {
          return isSafeSubtree(st.e, vars);
        }
        let recCall: Expr;
        if (wantOp === 'div' && accParam === undefined) {
          const pc = extractPlusConst(st.e);
          if (pc === null || pc.offset !== 1) return false;
          recCall = pc.base;
        } else {
          recCall = st.e;
        }
        if (
          recCall.k !== 'call' ||
          recCall.f !== helper.name ||
          recCall.args.length !== helper.params.length ||
          recCall.args.some((a) => exprCalls(a, helper.name))
        ) {
          return false;
        }
        const nextFuel = recCall.args[fuelIdx];
        const nextRem = recCall.args[remIdx];
        const nextDiv = recCall.args[divIdx];
        if (
          nextFuel === undefined ||
          nextFuel.k !== 'var' ||
          nextFuel.n !== fPred.n ||
          nextRem === undefined ||
          nextDiv === undefined ||
          !isSafeSubtree(nextRem, vars) ||
          !isSafeSubtree(nextDiv, vars)
        ) {
          return false;
        }
        if (accParam !== undefined) {
          const nextAcc = recCall.args[accIdx];
          if (nextAcc === undefined) return false;
          const pcAcc = extractPlusConst(nextAcc);
          if (pcAcc === null || pcAcc.offset !== 1 || pcAcc.base.k !== 'var' || pcAcc.base.n !== accParam.name) {
            return false;
          }
        }
        try {
          let checkedPairs = 0;
          for (let dParamVal = divisorOffset === 0 ? 1 : 0; dParamVal <= 10; dParamVal++) {
            const actualDiv = dParamVal + divisorOffset;
            for (let rVal = actualDiv; rVal <= actualDiv + 10; rVal++) {
              const env = new Map<string, V>([
                [fuelParam.name, rVal + 1],
                [fPred.n, rVal],
                [remParam.name, rVal],
                [divParam.name, dParamVal],
              ]);
              if (accParam !== undefined) env.set(accParam.name, 0);
              let feasible = true;
              for (const c of path) {
                if (c.k === 'let') {
                  env.set(c.name, evalExpr(fns, c.expr, env));
                } else if (c.k === 'nat_zero') {
                  if (env.get(c.scrut) !== 0) {
                    feasible = false;
                    break;
                  }
                } else if (c.k === 'nat_succ') {
                  const sv = env.get(c.scrut);
                  if (typeof sv !== 'number' || sv < 1) {
                    feasible = false;
                    break;
                  }
                  env.set(c.pred, sv - 1);
                } else if (c.k === 'bool_val') {
                  if (env.get(c.scrut) !== c.want) {
                    feasible = false;
                    break;
                  }
                }
              }
              if (!feasible) continue;
              checkedPairs++;
              if (evalExpr(fns, nextDiv, env) !== dParamVal) return false;
              if (evalExpr(fns, nextRem, env) !== rVal - actualDiv) return false;
            }
          }
          if (checkedPairs === 0) return false;
          sawRecStep = true;
          return true;
        } catch {
          return false;
        }
      }
    }
  };

  const initSuccVars = new Set(baseVars);
  initSuccVars.add(fPred.n);
  return verifySuccStmt(fuelSucc.body, initSuccVars, []) && sawRecStep;
}

export function structuralNatFuelDivMod(
  fns: ReadonlyMap<string, Fn>,
  f: Fn,
): { readonly op: 'div' | 'mod'; readonly swapped: boolean } | undefined {
  const [p0, p1] = f.params;
  if (
    f.recursive ||
    f.params.length !== 2 ||
    p0 === undefined ||
    p1 === undefined ||
    p0.ty.k !== 'nat' ||
    p1.ty.k !== 'nat' ||
    f.ret.k !== 'nat' ||
    findLargeNatLiteralInStmt(f.body, 2) !== null
  ) {
    return undefined;
  }

  const unwrapSimpleRet = (st: Stmt, env: ReadonlyMap<string, Expr>): Expr | null => {
    if (st.k === 'ret') return substExpr(st.e, env);
    if (st.k === 'let') {
      const bound = substExpr(st.e, env);
      const next = new Map(env);
      next.set(st.n, bound);
      return unwrapSimpleRet(st.body, next);
    }
    return null;
  };

  type WrapperCallCand = {
    readonly callExpr: Expr & { k: 'call' };
    readonly num: Param;
    readonly den: Param;
    readonly swapped: boolean;
    readonly denPredName: string | null;
  };
  const cands: WrapperCallCand[] = [];
  const directCall = unwrapSimpleRet(f.body, new Map());
  if (directCall !== null && directCall.k === 'call') {
    cands.push({ callExpr: directCall, num: p0, den: p1, swapped: false, denPredName: null });
    cands.push({ callExpr: directCall, num: p1, den: p0, swapped: true, denPredName: null });
  }
  if (f.body.k === 'match' && f.body.ty.k === 'nat' && isExhaustiveNatMatch(f.body)) {
    const denIsP1 = f.body.scrut === p1.name;
    const denIsP0 = f.body.scrut === p0.name;
    if (denIsP1 || denIsP0) {
      const num = denIsP1 ? p0 : p1;
      const den = denIsP1 ? p1 : p0;
      const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
      const dp = sArm?.binds[0];
      if (sArm !== undefined && dp !== undefined) {
        const succCall = unwrapSimpleRet(sArm.body, new Map());
        if (succCall !== null && succCall.k === 'call') {
          cands.push({ callExpr: succCall, num, den, swapped: denIsP0, denPredName: dp.n });
        }
      }
    }
  }

  for (const cand of cands) {
    const helper = fns.get(cand.callExpr.f);
    if (
      helper === undefined ||
      !helper.recursive ||
      helper.ret.k !== 'nat' ||
      (helper.params.length !== 3 && helper.params.length !== 4) ||
      !helper.params.every((p) => p.ty.k === 'nat') ||
      cand.callExpr.args.length !== helper.params.length
    ) {
      continue;
    }
    const nParams = helper.params.length;
    for (let fuelIdx = 0; fuelIdx < nParams; fuelIdx++) {
      for (let remIdx = 0; remIdx < nParams; remIdx++) {
        if (remIdx === fuelIdx) continue;
        for (let divIdx = 0; divIdx < nParams; divIdx++) {
          if (divIdx === fuelIdx || divIdx === remIdx) continue;
          const accIdx = nParams === 4 ? 6 - fuelIdx - remIdx - divIdx : -1;
          const fuelArg = cand.callExpr.args[fuelIdx];
          const remArg = cand.callExpr.args[remIdx];
          const divArg = cand.callExpr.args[divIdx];
          if (
            fuelArg === undefined ||
            remArg === undefined ||
            divArg === undefined ||
            remArg.k !== 'var' ||
            remArg.n !== cand.num.name
          ) {
            continue;
          }
          if (accIdx >= 0) {
            const accArg = cand.callExpr.args[accIdx];
            if (accArg === undefined || accArg.k !== 'nat' || accArg.v !== 0) continue;
          }
          let divisorOffset = -1;
          if (divArg.k === 'var' && divArg.n === cand.den.name) {
            divisorOffset = 0;
          } else if (cand.denPredName !== null && exprEqualsVarPlusConst(divArg, cand.denPredName, 1)) {
            divisorOffset = 0;
          } else if (cand.denPredName !== null && divArg.k === 'var' && divArg.n === cand.denPredName) {
            divisorOffset = 1;
          }
          if (divisorOffset < 0) continue;

          const allowedFuelVars = new Set<string>([cand.num.name, cand.den.name]);
          if (cand.denPredName !== null) allowedFuelVars.add(cand.denPredName);
          const lin = extractLinearNatTerms(fuelArg, allowedFuelVars, null);
          if (lin === null || lin.constOffset < 0 || (lin.coeffs.get(cand.num.name) ?? 0) < 1) continue;

          for (const wantOp of ['div', 'mod'] as const) {
            if (
              isPureFuelDivModHelper(fns, helper, fuelIdx, remIdx, divIdx, accIdx, divisorOffset, wantOp) &&
              verifyBinCandidate(fns, f, wantOp, cand.swapped)
            ) {
              return { op: wantOp, swapped: cand.swapped };
            }
          }
        }
      }
    }
  }
  return undefined;
}
