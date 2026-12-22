// Candidate equivalence verifiers and dyadic fuel-halving log2/bit_len recognizer.
import { evalExpr, evalFn, evalNatBin, evalNatUn, type V } from '../frontend.js';
import {
  type Expr,
  exprCalls,
  extractPlusConst,
  type Fn,
  isExhaustiveNatMatch,
  type NatBinOp,
  type NatUnOp,
  pairs,
  type Stmt,
  stmtConstNat,
  substExpr,
} from '../ir.js';
import { extractLinearNatTerms } from './poly-extract.js';

export const NAMED_NAT_BIN: ReadonlyMap<string, NatBinOp> = new Map([
  ['div', 'div'],
  ['mod', 'mod'],
  ['bit_and', 'bit_and'],
  ['bit_or', 'bit_or'],
  ['bit_xor', 'bit_xor'],
  ['shl', 'shl'],
  ['shr', 'shr'],
]);

export function bareName(k: string): string {
  const afterColon = k.includes(':') ? k.slice(k.indexOf(':') + 1) : k;
  return afterColon.startsWith('Nat.') ? afterColon.slice(4) : afterColon;
}

export function verifyBinCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, op: NatBinOp, swapped = false): boolean {
  const testPairs: [number, number][] = [];
  if (op === 'shl') {
    for (let u = 0; u <= 15; u++) for (let v = 0; v <= 5; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900001n, 32, 32n)) testPairs.push([x, y % 7]);
  } else if (op === 'pow') {
    for (let u = 0; u <= 6; u++) for (let v = 0; v <= 5; v++) testPairs.push([u, v]);
  } else if (op === 'mul') {
    for (let u = 0; u <= 10; u++) for (let v = 0; v <= 10; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900002n, 48, 25n)) testPairs.push([x, y]);
  } else {
    for (let u = 0; u <= 12; u++) for (let v = 0; v <= 12; v++) testPairs.push([u, v]);
    for (const [x, y] of pairs(900003n, 64, 128n)) testPairs.push([x, y]);
  }
  try {
    for (const [u, v] of testPairs) {
      const want = swapped ? evalNatBin(op, v, u) : evalNatBin(op, u, v);
      if (evalFn(fns, f, [u, v]) !== want) return false;
    }
    return true;
  } catch {
    return false;
  }
}

export function verifyUnCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, op: NatUnOp): boolean {
  const values: number[] = [];
  for (let u = 0; u <= 130; u++) values.push(u);
  for (const [x] of pairs(900004n, 64, 512n)) values.push(x);
  try {
    for (const u of values) {
      if (evalFn(fns, f, [u]) !== evalNatUn(op, u)) return false;
    }
    return true;
  } catch {
    return false;
  }
}

export function isPureFuelHalvingHelper(
  fns: ReadonlyMap<string, Fn>,
  helper: Fn,
  fuelIdx: number,
  valIdx: number,
  accIdx: number,
): boolean {
  const fuelParam = helper.params[fuelIdx];
  const valParam = helper.params[valIdx];
  const accParam = accIdx >= 0 ? helper.params[accIdx] : undefined;
  if (fuelParam === undefined || valParam === undefined || (accIdx >= 0 && accParam === undefined)) return false;

  const isSafeHalvingSubtree = (e: Expr, allowedVars: ReadonlySet<string>): boolean => {
    switch (e.k) {
      case 'var':
        return allowedVars.has(e.n);
      case 'nat':
        return e.v >= 0 && e.v <= 2;
      case 'natun':
        return e.op === 'double' && isSafeHalvingSubtree(e.a, allowedVars);
      case 'natbin':
        if (e.op === 'add' || e.op === 'sub' || e.op === 'shr' || e.op === 'div') {
          return isSafeHalvingSubtree(e.a, allowedVars) && isSafeHalvingSubtree(e.b, allowedVars);
        }
        return false;
      case 'call': {
        if (e.f === helper.name) return false;
        const callee = fns.get(e.f);
        if (callee === undefined || callee.recursive || callee.params.length !== 1 || callee.ret.k !== 'nat') {
          return false;
        }
        const arg0 = e.args[0];
        if (arg0 === undefined || !isSafeHalvingSubtree(arg0, allowedVars)) return false;
        const pName = callee.params[0]?.name;
        return pName !== undefined && callee.body.k === 'ret' && isSafeHalvingSubtree(callee.body.e, new Set([pName]));
      }
      default:
        return false;
    }
  };

  const isBaseLeafStmt = (st: Stmt): boolean => {
    if (st.k !== 'ret') return false;
    if (exprCalls(st.e, helper.name)) return false;
    if (accParam === undefined) return stmtConstNat(st) !== null;
    const pc = extractPlusConst(st.e);
    return (pc !== null && pc.base.k === 'var' && pc.base.n === accParam.name) || stmtConstNat(st) !== null;
  };

  if (helper.body.k !== 'match' || helper.body.scrut !== fuelParam.name || !isExhaustiveNatMatch(helper.body)) {
    return false;
  }
  const fuelZero = helper.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const fuelSucc = helper.body.arms.find((x) => x.ctor === 'Succ');
  const fPred = fuelSucc?.binds[0];
  if (fuelZero === undefined || !isBaseLeafStmt(fuelZero) || fuelSucc === undefined || fPred === undefined) {
    return false;
  }

  const checkRecStep = (
    retStmt: Stmt,
    peelDepth: number,
    bindChain: readonly string[],
    lastPredName: string,
  ): boolean => {
    if (retStmt.k !== 'ret') return false;
    let recCall: Expr;
    if (accParam === undefined) {
      const pc = extractPlusConst(retStmt.e);
      if (pc === null || pc.offset !== 1) return false;
      recCall = pc.base;
    } else {
      recCall = retStmt.e;
    }
    if (recCall.k !== 'call' || recCall.f !== helper.name || recCall.args.length !== helper.params.length) {
      return false;
    }
    const nextFuel = recCall.args[fuelIdx];
    const nextVal = recCall.args[valIdx];
    if (nextFuel === undefined || nextFuel.k !== 'var' || nextFuel.n !== fPred.n || nextVal === undefined) {
      return false;
    }
    if (accParam !== undefined) {
      const nextAcc = recCall.args[accIdx];
      if (nextAcc === undefined) return false;
      const pcAcc = extractPlusConst(nextAcc);
      if (
        pcAcc === null ||
        pcAcc.offset !== 1 ||
        pcAcc.base.k !== 'var' ||
        pcAcc.base.n === '' ||
        pcAcc.base.n !== accParam.name
      ) {
        return false;
      }
    }
    const allowed = new Set<string>([valParam.name, ...bindChain]);
    if (!isSafeHalvingSubtree(nextVal, allowed)) return false;
    try {
      for (let pVal = 0; pVal <= 16; pVal++) {
        const origVal = pVal + peelDepth;
        const env = new Map<string, V>([
          [valParam.name, origVal],
          [lastPredName, pVal],
        ]);
        if (peelDepth === 2 && bindChain[0] !== undefined) {
          env.set(bindChain[0], pVal + 1);
        }
        if (evalExpr(fns, nextVal, env) !== Math.floor(origVal / 2)) return false;
      }
      return true;
    } catch {
      return false;
    }
  };

  const m1 = fuelSucc.body;
  if (m1.k !== 'match' || m1.scrut !== valParam.name || !isExhaustiveNatMatch(m1)) return false;
  const z1 = m1.arms.find((x) => x.ctor === 'Zero')?.body;
  const s1 = m1.arms.find((x) => x.ctor === 'Succ');
  const p1 = s1?.binds[0];
  if (z1 === undefined || !isBaseLeafStmt(z1) || s1 === undefined || p1 === undefined) return false;
  if (checkRecStep(s1.body, 1, [p1.n], p1.n)) return true;

  const m2 = s1.body;
  if (m2.k !== 'match' || m2.scrut !== p1.n || !isExhaustiveNatMatch(m2)) return false;
  const z2 = m2.arms.find((x) => x.ctor === 'Zero')?.body;
  const s2 = m2.arms.find((x) => x.ctor === 'Succ');
  const p2 = s2?.binds[0];
  if (z2 === undefined || !isBaseLeafStmt(z2) || s2 === undefined || p2 === undefined) return false;
  return checkRecStep(s2.body, 2, [p1.n, p2.n], p2.n);
}

export function structuralNatFuelHalvingLog(fns: ReadonlyMap<string, Fn>, f: Fn): 'bit_len' | 'log2' | undefined {
  const [a] = f.params;
  if (f.recursive || f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'nat') {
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
  const callExpr = unwrapSimpleRet(f.body, new Map());
  if (callExpr === null || callExpr.k !== 'call') return undefined;
  const helper = fns.get(callExpr.f);
  if (
    helper === undefined ||
    !helper.recursive ||
    helper.ret.k !== 'nat' ||
    (helper.params.length !== 2 && helper.params.length !== 3) ||
    !helper.params.every((p) => p.ty.k === 'nat') ||
    callExpr.args.length !== helper.params.length
  ) {
    return undefined;
  }
  for (let fuelIdx = 0; fuelIdx < helper.params.length; fuelIdx++) {
    for (let valIdx = 0; valIdx < helper.params.length; valIdx++) {
      if (fuelIdx === valIdx) continue;
      const accIdx = helper.params.length === 3 ? 3 - fuelIdx - valIdx : -1;
      const valArg = callExpr.args[valIdx];
      const fuelArg = callExpr.args[fuelIdx];
      if (valArg === undefined || valArg.k !== 'var' || valArg.n !== a.name || fuelArg === undefined) continue;
      if (accIdx >= 0) {
        const accArg = callExpr.args[accIdx];
        if (accArg === undefined || accArg.k !== 'nat' || accArg.v !== 0) continue;
      }
      const lin = extractLinearNatTerms(fuelArg, new Set([a.name]), null);
      if (lin === null || lin.constOffset < 0 || (lin.coeffs.get(a.name) ?? 0) < 1) continue;
      if (!isPureFuelHalvingHelper(fns, helper, fuelIdx, valIdx, accIdx)) continue;
      if (verifyUnCandidate(fns, f, 'bit_len')) return 'bit_len';
      if (verifyUnCandidate(fns, f, 'log2')) return 'log2';
    }
  }
  return undefined;
}
