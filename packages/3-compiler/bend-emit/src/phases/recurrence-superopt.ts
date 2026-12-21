// Fuel-bounded Euclidean div/mod, polynomial/exponential/periodic/stride-sum Peano recurrence solver.
import { evalExpr, evalFn, evalNatUn, type V } from './frontend.js';
import {
  children,
  type Expr,
  exprCalls,
  exprEqualsVarPlusConst,
  extractPlusConst,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  NAT,
  pairs,
  type Param,
  type Stmt,
  substExpr,
} from './ir.js';
import {
  bareName,
  buildNatPolyExpr,
  extractLinearNatTerms,
  NAMED_NAT_BIN,
  structuralNatBin,
  structuralNatCond,
  structuralNatFuelHalvingLog,
  structuralNatUnary,
  verifyBinCandidate,
  verifyUnCandidate,
} from './peano-closed-form.js';

function exprHasLargeNatLiteral(root: Expr, maxAllowed: number): boolean {
  if (root.k === 'nat' && root.v > maxAllowed) return true;
  return children(root).some((c) => exprHasLargeNatLiteral(c, maxAllowed));
}

function stmtHasLargeNatLiteral(s: Stmt, maxAllowed: number): boolean {
  switch (s.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return exprHasLargeNatLiteral(s.e, maxAllowed);
    case 'let':
      return exprHasLargeNatLiteral(s.e, maxAllowed) || stmtHasLargeNatLiteral(s.body, maxAllowed);
    case 'match':
      return (
        s.arms.some((a) => stmtHasLargeNatLiteral(a.body, maxAllowed)) ||
        (s.dflt !== null && stmtHasLargeNatLiteral(s.dflt, maxAllowed))
      );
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
    stmtHasLargeNatLiteral(helper.body, 2)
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
          stmtHasLargeNatLiteral(callee.body, 2)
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
            !stmtHasLargeNatLiteral(stepFn.body, 2)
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
    stmtHasLargeNatLiteral(f.body, 2)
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

function exprHasExpNatOp(root: Expr): boolean {
  if (root.k === 'natbin' && (root.op === 'shl' || root.op === 'pow' || root.op === 'geom')) return true;
  return children(root).some(exprHasExpNatOp);
}

function verifyUnaryExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, paramName: string, cand: Expr): boolean {
  const isExpCand = exprHasExpNatOp(cand);
  const values: number[] = [];
  for (let u = 0; u <= (isExpCand ? 10 : 64); u++) values.push(u);
  if (!isExpCand) {
    for (const [x] of pairs(900005n, 64, 256n)) values.push(x);
  }
  for (const u of values) {
    const env = new Map<string, V>([[paramName, u]]);
    let lhs: V | null = null;
    let lhsErr = false;
    try {
      lhs = evalFn(fns, f, [u]);
    } catch {
      lhsErr = true;
    }
    let rhs: V | null = null;
    let rhsErr = false;
    try {
      rhs = evalExpr(fns, cand, env);
    } catch {
      rhsErr = true;
    }
    if (lhsErr !== rhsErr) return false;
    if (!lhsErr && lhs !== rhs) return false;
  }
  return true;
}

function verifyCondExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, cand: Expr): boolean {
  try {
    if (f.params.length === 1 && f.params[0] !== undefined) {
      const p0 = f.params[0];
      for (const b of [false, true]) {
        const env = new Map<string, V>([[p0.name, b]]);
        if (evalFn(fns, f, [b]) !== evalExpr(fns, cand, env)) return false;
      }
      return true;
    }
    if (f.params.length === 2 && f.params[0] !== undefined && f.params[1] !== undefined) {
      const [p0, p1] = f.params;
      for (const b of [false, true]) {
        for (let n = 0; n <= 32; n++) {
          const args: V[] = p0.ty.k === 'bool' ? [b, n] : [n, b];
          const env = new Map<string, V>([
            [p0.name, args[0] ?? false],
            [p1.name, args[1] ?? 0],
          ]);
          if (evalFn(fns, f, args) !== evalExpr(fns, cand, env)) return false;
        }
      }
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

export function structuralNatTailOrPolyMulti(f: Fn, allowSelfTailAcc: boolean): Expr | undefined {
  if (!f.recursive || f.ret.k !== 'nat' || (f.params.length !== 2 && f.params.length !== 3 && f.params.length !== 4))
    return undefined;
  if (f.params.some((x) => x.ty.k !== 'nat')) return undefined;
  const fBody = f.body;
  if (fBody.k !== 'match' || !isExhaustiveNatMatch(fBody)) return undefined;
  const scrutName = fBody.scrut;
  const scrutIdx = f.params.findIndex((x) => x.name === scrutName);
  const aParam = f.params[scrutIdx];
  if (scrutIdx < 0 || aParam === undefined) return undefined;
  const aVar: Expr = { k: 'var', n: aParam.name, ty: NAT };
  const zBody = fBody.arms.find((x) => x.ctor === 'Zero')?.body;
  const sArm = fBody.arms.find((x) => x.ctor === 'Succ');
  const pb = sArm?.binds[0];
  if (zBody?.k !== 'ret' || sArm?.body.k !== 'ret' || pb === undefined) return undefined;

  if (f.params.length === 2) {
    const bIdx = 1 - scrutIdx;
    const bParam = f.params[bIdx];
    if (bParam === undefined) return undefined;
    const bVar: Expr = { k: 'var', n: bParam.name, ty: NAT };
    const zLin = extractLinearNatTerms(zBody.e, new Set([bParam.name]), null);
    if (zLin === null || zLin.selfCalls !== 0) return undefined;
    const bBaseCoeff = zLin.coeffs.get(bParam.name) ?? 0;

    // 1. Tail-recursive accumulator: f(p, acc_next)
    if (allowSelfTailAcc && sArm.body.e.k === 'call' && sArm.body.e.f === f.name && sArm.body.e.args.length === 2) {
      const recScrut = sArm.body.e.args[scrutIdx];
      const recAcc = sArm.body.e.args[bIdx];
      if (recScrut?.k === 'var' && recScrut.n === pb.n && recAcc !== undefined) {
        if (bBaseCoeff === 1 && zLin.constOffset >= 0) {
          const accLin = extractLinearNatTerms(recAcc, new Set([bParam.name, pb.n, aParam.name]), null);
          if (accLin !== null && (accLin.coeffs.get(bParam.name) ?? 0) === 1) {
            const scrutCoeff = accLin.coeffs.get(aParam.name) ?? 0;
            const alpha = (accLin.coeffs.get(pb.n) ?? 0) + scrutCoeff;
            const beta = accLin.constOffset + scrutCoeff;
            return buildNatPolyExpr(aVar, bVar, zLin.constOffset, beta, alpha);
          }
        }
        // Tail-recursive prefix-XOR accumulator: Zero -> b, Succ(p) -> f(p, bit_xor(b, p + c))
        if (bBaseCoeff === 1 && zLin.constOffset === 0 && recAcc.k === 'natbin' && recAcc.op === 'bit_xor') {
          const xorTerm =
            recAcc.a.k === 'var' && recAcc.a.n === bParam.name
              ? recAcc.b
              : recAcc.b.k === 'var' && recAcc.b.n === bParam.name
                ? recAcc.a
                : null;
          if (xorTerm !== null) {
            const tLin = extractLinearNatTerms(xorTerm, new Set([pb.n, aParam.name]), null);
            if (tLin !== null && tLin.selfCalls === 0) {
              const sc = tLin.coeffs.get(aParam.name) ?? 0;
              const pSlope = (tLin.coeffs.get(pb.n) ?? 0) + sc;
              const cShift = tLin.constOffset + sc;
              if (pSlope === 1 && cShift >= 0) {
                const hiArg: Expr =
                  cShift === 0 ? aVar : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
                const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
                const cPx = evalNatUn('prefix_xor', cShift);
                const rangeXor: Expr =
                  cPx === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: { k: 'nat', v: cPx } };
                return { k: 'natbin', op: 'bit_xor', a: bVar, b: rangeXor };
              }
            }
          }
        }
        // Tail-recursive saturating subtraction: Zero -> b, Succ(p) -> f(p, sub(b, k))
        if (
          bBaseCoeff === 1 &&
          zLin.constOffset === 0 &&
          recAcc.k === 'natbin' &&
          recAcc.op === 'sub' &&
          recAcc.a.k === 'var' &&
          recAcc.a.n === bParam.name &&
          recAcc.b.k === 'nat' &&
          recAcc.b.v >= 1
        ) {
          const rhs: Expr =
            recAcc.b.v === 1 ? aVar : { k: 'natbin', op: 'mul', a: aVar, b: { k: 'nat', v: recAcc.b.v } };
          return { k: 'natbin', op: 'sub', a: bVar, b: rhs };
        }
      }
    }

    // 2. Non-tail binary offset series: Zero -> b + c0, Succ(p) -> (alpha * p + beta) + f(p, b)
    if (bBaseCoeff === 1 && zLin.constOffset >= 0) {
      const rawTerms: Expr[] = [];
      const collect = (x: Expr): void => {
        if (x.k === 'natbin' && x.op === 'add') {
          collect(x.a);
          collect(x.b);
        } else rawTerms.push(x);
      };
      collect(sArm.body.e);
      const recIdx = rawTerms.findIndex(
        (t) =>
          t.k === 'call' &&
          t.f === f.name &&
          t.args.length === 2 &&
          t.args[scrutIdx]?.k === 'var' &&
          t.args[scrutIdx]?.n === pb.n &&
          t.args[bIdx]?.k === 'var' &&
          t.args[bIdx]?.n === bParam.name,
      );
      if (recIdx >= 0) {
        const rest = rawTerms.filter((_, idx) => idx !== recIdx);
        let restExpr: Expr = { k: 'nat', v: 0 };
        for (const r of rest) restExpr = { k: 'natbin', op: 'add', a: restExpr, b: r };
        const stepLin = extractLinearNatTerms(restExpr, new Set([pb.n, aParam.name]), null);
        if (stepLin !== null) {
          const scrutCoeff = stepLin.coeffs.get(aParam.name) ?? 0;
          const alpha = (stepLin.coeffs.get(pb.n) ?? 0) + scrutCoeff;
          const beta = stepLin.constOffset + scrutCoeff;
          return buildNatPolyExpr(aVar, bVar, zLin.constOffset, beta, alpha);
        }
      }
    }

    // 2b. Non-tail binary shifted range XOR: Zero -> c0 (or b), Succ(p) -> bit_xor(b + p + c, f(p, b))
    if (
      (bBaseCoeff === 0 || bBaseCoeff === 1) &&
      zLin.constOffset >= 0 &&
      sArm.body.e.k === 'natbin' &&
      sArm.body.e.op === 'bit_xor'
    ) {
      const isRecCall = (x: Expr): boolean =>
        x.k === 'call' &&
        x.f === f.name &&
        x.args.length === 2 &&
        x.args[scrutIdx]?.k === 'var' &&
        x.args[scrutIdx]?.n === pb.n &&
        x.args[bIdx]?.k === 'var' &&
        x.args[bIdx]?.n === bParam.name;
      const xorOther = isRecCall(sArm.body.e.b) ? sArm.body.e.a : isRecCall(sArm.body.e.a) ? sArm.body.e.b : null;
      if (xorOther !== null) {
        const tLin = extractLinearNatTerms(xorOther, new Set([bParam.name, pb.n, aParam.name]), null);
        if (tLin !== null && tLin.selfCalls === 0) {
          const sc = tLin.coeffs.get(aParam.name) ?? 0;
          const pSlope = (tLin.coeffs.get(pb.n) ?? 0) + sc;
          const bSlope = tLin.coeffs.get(bParam.name) ?? 0;
          const cShift = tLin.constOffset + sc;
          if (pSlope === 1 && (bSlope === 0 || bSlope === 1) && cShift >= 0) {
            const loBase: Expr =
              bSlope === 1
                ? cShift === 0
                  ? bVar
                  : { k: 'natbin', op: 'add', a: bVar, b: { k: 'nat', v: cShift } }
                : { k: 'nat', v: cShift };
            const hiArg: Expr =
              bSlope === 1
                ? { k: 'natbin', op: 'add', a: loBase, b: aVar }
                : cShift === 0
                  ? aVar
                  : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
            const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
            const pxLo: Expr =
              bSlope === 1
                ? { k: 'natun', op: 'prefix_xor', a: loBase }
                : { k: 'nat', v: evalNatUn('prefix_xor', cShift) };
            let res: Expr = pxLo.k === 'nat' && pxLo.v === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: pxLo };
            if (bBaseCoeff === 1) res = { k: 'natbin', op: 'bit_xor', a: res, b: bVar };
            if (zLin.constOffset > 0) {
              res = { k: 'natbin', op: 'bit_xor', a: res, b: { k: 'nat', v: zLin.constOffset } };
            }
            return res;
          }
        }
      }
    }
  }

  // 3. 3-arg tail-recursive mul/linear accumulator: f(0n, step, acc) = acc; f(1n+p, step, acc) = f(p, step, acc + step)
  if (allowSelfTailAcc && f.params.length === 3 && zBody.e.k === 'var') {
    const zVarName = zBody.e.n;
    const accIdx = f.params.findIndex((x) => x.name === zVarName);
    const stepIdx = [0, 1, 2].find((i) => i !== scrutIdx && i !== accIdx) ?? -1;
    const stepParam = f.params[stepIdx];
    const accParam = f.params[accIdx];
    if (
      stepParam !== undefined &&
      accParam !== undefined &&
      sArm.body.e.k === 'call' &&
      sArm.body.e.f === f.name &&
      sArm.body.e.args.length === 3
    ) {
      const recScrut = sArm.body.e.args[scrutIdx];
      const recStep = sArm.body.e.args[stepIdx];
      const recAcc = sArm.body.e.args[accIdx];
      if (
        recScrut?.k === 'var' &&
        recScrut.n === pb.n &&
        recStep?.k === 'var' &&
        recStep.n === stepParam.name &&
        recAcc !== undefined
      ) {
        const accLin = extractLinearNatTerms(recAcc, new Set([accParam.name, stepParam.name]), null);
        if (
          accLin !== null &&
          (accLin.coeffs.get(accParam.name) ?? 0) === 1 &&
          (accLin.coeffs.get(stepParam.name) ?? 0) === 1 &&
          accLin.constOffset === 0
        ) {
          return {
            k: 'natbin',
            op: 'add',
            a: { k: 'var', n: accParam.name, ty: NAT },
            b: { k: 'natbin', op: 'mul', a: aVar, b: { k: 'var', n: stepParam.name, ty: NAT } },
          };
        }
        // 3b. Tail-recursive pow_acc: f(0n, base, acc) = acc; f(1n+p, base, acc) = f(p, base, acc * base)
        if (
          recAcc.k === 'natbin' &&
          recAcc.op === 'mul' &&
          ((recAcc.a.k === 'var' &&
            recAcc.a.n === accParam.name &&
            recAcc.b.k === 'var' &&
            recAcc.b.n === stepParam.name) ||
            (recAcc.b.k === 'var' &&
              recAcc.b.n === accParam.name &&
              recAcc.a.k === 'var' &&
              recAcc.a.n === stepParam.name))
        ) {
          return {
            k: 'natbin',
            op: 'mul',
            a: { k: 'var', n: accParam.name, ty: NAT },
            b: { k: 'natbin', op: 'pow', a: { k: 'var', n: stepParam.name, ty: NAT }, b: aVar },
          };
        }
      }
    }
  }

  // 4. 4-arg tail-recursive arithmetic progression sum (Bend2 strideSum):
  //    f(0n, cur, step, acc) = acc; f(1n+p, cur, step, acc) = f(p, cur + step, step, acc + cur)
  //    => acc + fuel * cur + step * nat_tri(fuel)
  if (allowSelfTailAcc && f.params.length === 4 && zBody.e.k === 'var') {
    const accVarName = zBody.e.n;
    const accIdx = f.params.findIndex((x) => x.name === accVarName);
    if (
      accIdx >= 0 &&
      accIdx !== scrutIdx &&
      sArm.body.e.k === 'call' &&
      sArm.body.e.f === f.name &&
      sArm.body.e.args.length === 4
    ) {
      const callArgs = sArm.body.e.args;
      if (callArgs[scrutIdx]?.k === 'var' && callArgs[scrutIdx].n === pb.n) {
        const remIdxs = [0, 1, 2, 3].filter((i) => i !== scrutIdx && i !== accIdx);
        const stepIdx = remIdxs.find((i) => {
          const arg = callArgs[i];
          const prm = f.params[i];
          return arg?.k === 'var' && prm !== undefined && arg.n === prm.name;
        });
        const curIdx = remIdxs.find((i) => i !== stepIdx);
        const curParam = curIdx !== undefined ? f.params[curIdx] : undefined;
        const stepParam = stepIdx !== undefined ? f.params[stepIdx] : undefined;
        const accParam = f.params[accIdx];
        const nextCur = curIdx !== undefined ? callArgs[curIdx] : undefined;
        const nextAcc = callArgs[accIdx];
        if (
          curParam !== undefined &&
          stepParam !== undefined &&
          accParam !== undefined &&
          nextCur !== undefined &&
          nextAcc !== undefined
        ) {
          const curLin = extractLinearNatTerms(nextCur, new Set([curParam.name, stepParam.name]), null);
          const accLin = extractLinearNatTerms(nextAcc, new Set([accParam.name, curParam.name]), null);
          if (
            curLin !== null &&
            curLin.constOffset === 0 &&
            (curLin.coeffs.get(curParam.name) ?? 0) === 1 &&
            (curLin.coeffs.get(stepParam.name) ?? 0) === 1 &&
            accLin !== null &&
            accLin.constOffset === 0 &&
            (accLin.coeffs.get(accParam.name) ?? 0) === 1 &&
            (accLin.coeffs.get(curParam.name) ?? 0) === 1
          ) {
            return {
              k: 'natbin',
              op: 'add',
              a: {
                k: 'natbin',
                op: 'add',
                a: { k: 'var', n: accParam.name, ty: NAT },
                b: { k: 'natbin', op: 'mul', a: aVar, b: { k: 'var', n: curParam.name, ty: NAT } },
              },
              b: {
                k: 'natbin',
                op: 'mul',
                a: { k: 'var', n: stepParam.name, ty: NAT },
                b: { k: 'natun', op: 'tri', a: aVar },
              },
            };
          }
        }
      }
    }
  }
  return undefined;
}

export function verifyMultiNatExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, cand: Expr): boolean {
  try {
    if (f.params.length === 2) {
      const [p0, p1] = f.params;
      if (p0 === undefined || p1 === undefined) return false;
      for (let u = 0; u <= 14; u++) {
        for (let v = 0; v <= 14; v++) {
          const env = new Map<string, V>([
            [p0.name, u],
            [p1.name, v],
          ]);
          if (evalFn(fns, f, [u, v]) !== evalExpr(fns, cand, env)) return false;
        }
      }
      return true;
    }
    if (f.params.length === 3) {
      const [p0, p1, p2] = f.params;
      if (p0 === undefined || p1 === undefined || p2 === undefined) return false;
      for (let u = 0; u <= 5; u++) {
        for (let v = 0; v <= 5; v++) {
          for (let w = 0; w <= 4; w++) {
            const env = new Map<string, V>([
              [p0.name, u],
              [p1.name, v],
              [p2.name, w],
            ]);
            if (evalFn(fns, f, [u, v, w]) !== evalExpr(fns, cand, env)) return false;
          }
        }
      }
      return true;
    }
    if (f.params.length === 4) {
      const [p0, p1, p2, p3] = f.params;
      if (p0 === undefined || p1 === undefined || p2 === undefined || p3 === undefined) return false;
      for (let u = 0; u <= 4; u++) {
        for (let v = 0; v <= 4; v++) {
          for (let w = 0; w <= 3; w++) {
            for (let z = 0; z <= 3; z++) {
              const env = new Map<string, V>([
                [p0.name, u],
                [p1.name, v],
                [p2.name, w],
                [p3.name, z],
              ]);
              if (evalFn(fns, f, [u, v, w, z]) !== evalExpr(fns, cand, env)) return false;
            }
          }
        }
      }
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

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
