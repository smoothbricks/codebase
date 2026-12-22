// Multi-parameter polynomial, exponential, periodic, and stride-sum Peano recurrence solver.
import { evalExpr, evalFn, evalNatUn, type V } from '../frontend.js';
import { children, type Expr, type Fn, isExhaustiveNatMatch, NAT, pairs } from '../ir.js';
import { buildNatPolyExpr, extractLinearNatTerms } from '../peano-closed-form.js';

function findExpNatOp(root: Expr): string | null {
  if (root.k === 'natbin' && (root.op === 'shl' || root.op === 'pow' || root.op === 'geom')) return root.op;
  for (const c of children(root)) {
    const hit = findExpNatOp(c);
    if (hit !== null) return hit;
  }
  return null;
}

export function verifyUnaryExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, paramName: string, cand: Expr): boolean {
  const isExpCand = findExpNatOp(cand) !== null;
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

export function verifyCondExprCandidate(fns: ReadonlyMap<string, Fn>, f: Fn, cand: Expr): boolean {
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
