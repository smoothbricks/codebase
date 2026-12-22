// Structural Peano binary, unary, and conditional closed-form recognizers.
import { evalNatUn } from '../frontend.js';
import {
  type Arm,
  BOOL,
  type Expr,
  exprCalls,
  exprEqualsVarPlusConst,
  extractPlusConst,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  NAT,
  type Stmt,
  stmtConstNat,
  stmtIsIdentityOf,
  stmtReadsVar,
  stmtReturnsSuccOfPredOrOrig,
  stmtReturnsVarPlusConst,
} from '../ir.js';
import { buildNatPolyExpr, extractCubicNatPolyFromUnaryStep, extractLinearNatTerms } from './poly-extract.js';

export function structuralNatBin(
  f: Fn,
):
  | { readonly op: 'add' | 'sub' | 'mul' | 'min' | 'max' | 'shl' | 'shr' | 'pow'; readonly swapped?: boolean }
  | undefined {
  const [a, b] = f.params;
  if (f.params.length !== 2 || a === undefined || b === undefined) return undefined;
  if (a.ty.k !== 'nat' || b.ty.k !== 'nat' || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const isVar = (e: Expr | undefined, name: string): boolean => e?.k === 'var' && e.n === name;
  const isPredOf = (e: Expr | undefined, targetExpr: (x: Expr) => boolean): boolean =>
    e?.k === 'natbin' && e.op === 'sub' && e.b.k === 'nat' && e.b.v === 1 && targetExpr(e.a);

  const firstIsA = f.body.scrut === a.name;
  const firstIsB = f.body.scrut === b.name;
  if (!firstIsA && !firstIsB) return undefined;
  const first = firstIsA ? a : b;
  const other = firstIsA ? b : a;
  const zero = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const succ = f.body.arms.find((x) => x.ctor === 'Succ');
  const p = succ?.binds[0];
  if (zero === undefined || succ === undefined || p === undefined) return undefined;

  const isRecCall = (e: Expr | undefined, firstArgName: string, otherArgName: string): boolean =>
    e?.k === 'call' &&
    e.f === f.name &&
    e.args.length === 2 &&
    isVar(e.args[0], firstIsA ? firstArgName : otherArgName) &&
    isVar(e.args[1], firstIsA ? otherArgName : firstArgName);

  // Case 1: first == 0 => other (structural add, max, or other - first sub)
  if (stmtIsIdentityOf(zero, other.name)) {
    if (succ.body.k === 'ret') {
      const pc = extractPlusConst(succ.body.e);
      if (pc !== null && pc.offset === 1 && isRecCall(pc.base, p.n, other.name)) {
        return { op: 'add' };
      }
      if (isPredOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'sub', swapped: firstIsA };
      }
      const isDoubleOf = (e: Expr, pred: (x: Expr) => boolean): boolean =>
        (e.k === 'natun' && e.op === 'double' && pred(e.a)) ||
        (e.k === 'natbin' && e.op === 'add' && pred(e.a) && pred(e.b)) ||
        (e.k === 'natbin' &&
          e.op === 'mul' &&
          ((e.a.k === 'nat' && e.a.v === 2 && pred(e.b)) || (e.b.k === 'nat' && e.b.v === 2 && pred(e.a))));
      const isHalfOf = (e: Expr, pred: (x: Expr) => boolean): boolean =>
        e.k === 'natbin' &&
        ((e.op === 'shr' && e.b.k === 'nat' && e.b.v === 1 && pred(e.a)) ||
          (e.op === 'div' && e.b.k === 'nat' && e.b.v === 2 && pred(e.a)));
      if (isDoubleOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'shl', swapped: firstIsA };
      }
      if (isHalfOf(succ.body.e, (inner) => isRecCall(inner, p.n, other.name))) {
        return { op: 'shr', swapped: firstIsA };
      }
      if (succ.body.e.k === 'call' && succ.body.e.f === f.name && succ.body.e.args.length === 2) {
        const firstArg = firstIsA ? succ.body.e.args[0] : succ.body.e.args[1];
        const otherArg = firstIsA ? succ.body.e.args[1] : succ.body.e.args[0];
        if (isVar(firstArg, p.n) && exprEqualsVarPlusConst(otherArg, other.name, 1)) {
          return { op: 'add' };
        }
        if (isVar(firstArg, p.n) && isPredOf(otherArg, (inner) => isVar(inner, other.name))) {
          return { op: 'sub', swapped: firstIsA };
        }
        if (
          isVar(firstArg, p.n) &&
          otherArg !== undefined &&
          isDoubleOf(otherArg, (inner) => isVar(inner, other.name))
        ) {
          return { op: 'shl', swapped: firstIsA };
        }
        if (isVar(firstArg, p.n) && otherArg !== undefined && isHalfOf(otherArg, (inner) => isVar(inner, other.name))) {
          return { op: 'shr', swapped: firstIsA };
        }
      }
    }
    if (succ.body.k === 'match' && succ.body.scrut === other.name && isExhaustiveNatMatch(succ.body)) {
      const zb = succ.body.arms.find((x) => x.ctor === 'Zero')?.body;
      const sb = succ.body.arms.find((x) => x.ctor === 'Succ');
      const q = sb?.binds[0];
      if (q !== undefined && sb?.body.k === 'ret') {
        const pc = extractPlusConst(sb.body.e);
        if (
          stmtReturnsSuccOfPredOrOrig(zb, p.n, first.name) &&
          pc !== null &&
          pc.offset === 1 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'max' };
        }
        if (
          stmtConstNat(zb) === 0 &&
          !stmtReadsVar(zb, p.n) &&
          pc !== null &&
          pc.offset === 0 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'sub', swapped: firstIsA };
        }
      }
    }
  }

  // Case 2: first == 0 => 0 (structural first - other sub, mul, or min)
  if (stmtConstNat(zero) === 0) {
    if (succ.body.k === 'match' && succ.body.scrut === other.name && isExhaustiveNatMatch(succ.body)) {
      const zb = succ.body.arms.find((x) => x.ctor === 'Zero')?.body;
      const sb = succ.body.arms.find((x) => x.ctor === 'Succ');
      const q = sb?.binds[0];
      if (q !== undefined && sb?.body.k === 'ret') {
        const pc = extractPlusConst(sb.body.e);
        if (stmtConstNat(zb) === 0 && pc !== null && pc.offset === 1 && isRecCall(pc.base, p.n, q.n)) {
          return { op: 'min' };
        }
        if (
          stmtReturnsSuccOfPredOrOrig(zb, p.n, first.name) &&
          pc !== null &&
          pc.offset === 0 &&
          isRecCall(pc.base, p.n, q.n)
        ) {
          return { op: 'sub', swapped: firstIsB };
        }
      }
    }
    if (succ.body.k === 'ret' && succ.body.e.k === 'natbin' && succ.body.e.op === 'add') {
      const isOther = (e: Expr): boolean => isVar(e, other.name);
      const isRec = (e: Expr): boolean => isRecCall(e, p.n, other.name);
      if ((isOther(succ.body.e.a) && isRec(succ.body.e.b)) || (isRec(succ.body.e.a) && isOther(succ.body.e.b))) {
        return { op: 'mul' };
      }
    }
  }

  // Case 3: first == 0 => 1, succ(p) => other * self(p, other) (structural exponentiation other ^ first)
  if (stmtConstNat(zero) === 1 && succ.body.k === 'ret' && succ.body.e.k === 'natbin' && succ.body.e.op === 'mul') {
    const isOther = (e: Expr): boolean => isVar(e, other.name);
    const isRec = (e: Expr): boolean => isRecCall(e, p.n, other.name);
    if ((isOther(succ.body.e.a) && isRec(succ.body.e.b)) || (isRec(succ.body.e.a) && isOther(succ.body.e.b))) {
      return { op: 'pow', swapped: firstIsA };
    }
  }
  return undefined;
}

// Fail-closed structural unary Peano arithmetic detector (pred, pos_nat, mul_const, and half / div_const).
export function structuralNatUnary(f: Fn): Expr | undefined {
  const [a] = f.params;
  if (f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || f.body.scrut !== a.name || !isExhaustiveNatMatch(f.body)) return undefined;

  const isSelfCallOn = (e: Expr, argVar: string): boolean =>
    e.k === 'call' && e.f === f.name && e.args.length === 1 && e.args[0]?.k === 'var' && e.args[0].n === argVar;

  const z0 = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const s0 = f.body.arms.find((x) => x.ctor === 'Succ');
  const p0 = s0?.binds[0];
  const zVal = stmtConstNat(z0);
  if (s0 === undefined || p0 === undefined) return undefined;

  if (!f.recursive && zVal === 1 && stmtReturnsSuccOfPredOrOrig(s0.body, p0.n, a.name)) {
    return { k: 'natbin', op: 'max', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 1 } };
  }
  if (zVal === null || zVal < 0) return undefined;

  if (!f.recursive && zVal === 0 && s0.body.k === 'ret' && s0.body.e.k === 'var' && s0.body.e.n === p0.n) {
    return { k: 'natbin', op: 'sub', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 1 } };
  }

  if (s0.body.k === 'ret') {
    const e0 = s0.body.e;
    const isDoubledSelf =
      (e0.k === 'natun' && e0.op === 'double' && isSelfCallOn(e0.a, p0.n)) ||
      (e0.k === 'natbin' && e0.op === 'add' && isSelfCallOn(e0.a, p0.n) && isSelfCallOn(e0.b, p0.n)) ||
      (e0.k === 'natbin' &&
        e0.op === 'mul' &&
        ((e0.a.k === 'nat' && e0.a.v === 2 && isSelfCallOn(e0.b, p0.n)) ||
          (e0.b.k === 'nat' && e0.b.v === 2 && isSelfCallOn(e0.a, p0.n))));
    if (isDoubledSelf) {
      return zVal === 0
        ? { k: 'nat', v: 0 }
        : { k: 'natbin', op: 'shl', a: { k: 'nat', v: zVal }, b: { k: 'var', n: a.name, ty: NAT } };
    }
    const lin = extractLinearNatTerms(e0, new Set([p0.n, a.name]), { fnName: f.name, argVar: p0.n }, true);
    if (lin !== null && lin.selfCalls === 1) {
      const scrutCoeff = lin.coeffs.get(a.name) ?? 0;
      const alpha = (lin.coeffs.get(p0.n) ?? 0) + scrutCoeff;
      const beta = lin.constOffset + scrutCoeff;
      return buildNatPolyExpr({ k: 'var', n: a.name, ty: NAT }, null, zVal, beta, alpha);
    }
    if (
      lin !== null &&
      lin.selfCalls >= 2 &&
      (lin.coeffs.get(p0.n) ?? 0) === 0 &&
      (lin.coeffs.get(a.name) ?? 0) === 0
    ) {
      const k = lin.selfCalls;
      const b = lin.constOffset;
      const xVar: Expr = { k: 'var', n: a.name, ty: NAT };
      if (zVal === 0 && b === 0) return { k: 'nat', v: 0 };
      const terms: Expr[] = [];
      if (zVal > 0) {
        if (k === 2) {
          terms.push({ k: 'natbin', op: 'shl', a: { k: 'nat', v: zVal }, b: xVar });
        } else {
          const powExpr: Expr = { k: 'natbin', op: 'pow', a: { k: 'nat', v: k }, b: xVar };
          terms.push(zVal === 1 ? powExpr : { k: 'natbin', op: 'mul', a: { k: 'nat', v: zVal }, b: powExpr });
        }
      }
      if (b > 0) {
        const geomExpr: Expr = { k: 'natbin', op: 'geom', a: { k: 'nat', v: k }, b: xVar };
        if (b === 1) terms.push(geomExpr);
        else if (b === 2) terms.push({ k: 'natun', op: 'double', a: geomExpr });
        else terms.push({ k: 'natbin', op: 'mul', a: { k: 'nat', v: b }, b: geomExpr });
      }
      const [t0, t1] = terms;
      if (t0 === undefined) return { k: 'nat', v: 0 };
      return t1 === undefined ? t0 : { k: 'natbin', op: 'add', a: t0, b: t1 };
    }
    const deg3 = extractCubicNatPolyFromUnaryStep(e0, a.name, p0.n, f.name, zVal);
    if (deg3 !== null) return deg3;
    if (e0.k === 'natbin' && e0.op === 'bit_xor') {
      const other = isSelfCallOn(e0.b, p0.n) ? e0.a : isSelfCallOn(e0.a, p0.n) ? e0.b : null;
      if (other !== null && !exprCalls(other, f.name)) {
        const xLin = extractLinearNatTerms(other, new Set([p0.n, a.name]), null);
        if (xLin !== null && xLin.selfCalls === 0) {
          const scrutC = xLin.coeffs.get(a.name) ?? 0;
          const pSlope = (xLin.coeffs.get(p0.n) ?? 0) + scrutC;
          const cShift = xLin.constOffset + scrutC;
          const aVar: Expr = { k: 'var', n: a.name, ty: NAT };
          if (pSlope === 1 && cShift >= 0) {
            const hiArg: Expr = cShift === 0 ? aVar : { k: 'natbin', op: 'add', a: aVar, b: { k: 'nat', v: cShift } };
            const pxHi: Expr = { k: 'natun', op: 'prefix_xor', a: hiArg };
            const baseXor = Number(BigInt(zVal) ^ BigInt(evalNatUn('prefix_xor', cShift)));
            return baseXor === 0 ? pxHi : { k: 'natbin', op: 'bit_xor', a: pxHi, b: { k: 'nat', v: baseXor } };
          }
          if (pSlope === 0 && cShift >= 0) {
            const oddPart: Expr =
              cShift === 0
                ? { k: 'nat', v: 0 }
                : {
                    k: 'natbin',
                    op: 'mul',
                    a: { k: 'natbin', op: 'mod', a: aVar, b: { k: 'nat', v: 2 } },
                    b: { k: 'nat', v: cShift },
                  };
            return zVal === 0 ? oddPart : { k: 'natbin', op: 'bit_xor', a: { k: 'nat', v: zVal }, b: oddPart };
          }
        }
      }
    }
    return undefined;
  }
  const readZeroSucc = (st: Stmt, scrutName: string): { readonly zeroBody: Stmt; readonly succArm: Arm } | null => {
    if (st.k !== 'match' || st.scrut !== scrutName || !isExhaustiveNatMatch(st)) return null;
    let zeroBody: Stmt | undefined;
    let succArm: Arm | undefined;
    for (const armItem of st.arms) {
      if (armItem.ctor === 'Zero') zeroBody = armItem.body;
      else if (armItem.ctor === 'Succ') succArm = armItem;
    }
    if (zeroBody === undefined || succArm === undefined) return null;
    return { zeroBody, succArm };
  };

  const baseConsts: number[] = [zVal];
  let curStmt: Stmt = s0.body;
  let curScrut: string = p0.n;
  while (baseConsts.length < 64) {
    const zs = readZeroSucc(curStmt, curScrut);
    if (zs === null) return undefined;
    const pk = zs.succArm.binds[0];
    const armConst = stmtConstNat(zs.zeroBody);
    if (armConst === null || armConst < 0 || pk === undefined) return undefined;
    baseConsts.push(armConst);
    if (zs.succArm.body.k === 'ret') {
      const pc = extractPlusConst(zs.succArm.body.e);
      if (pc === null || !isSelfCallOn(pc.base, pk.n)) return undefined;
      const k = baseConsts.length;
      const m = pc.offset;
      const c0 = baseConsts[0] ?? 0;
      const xVar: Expr = { k: 'var', n: a.name, ty: NAT };
      const mkQuot = (num: Expr): Expr =>
        (k & (k - 1)) === 0
          ? { k: 'natbin', op: 'shr', a: num, b: { k: 'nat', v: 31 - Math.clz32(k) } }
          : { k: 'natbin', op: 'div', a: num, b: { k: 'nat', v: k } };
      const mkRem = (num: Expr): Expr =>
        (k & (k - 1)) === 0
          ? { k: 'natbin', op: 'bit_and', a: num, b: { k: 'nat', v: k - 1 } }
          : { k: 'natbin', op: 'mod', a: num, b: { k: 'nat', v: k } };
      const scaleAdd = (base: number, factor: number, core: Expr): Expr => {
        const scaled: Expr =
          factor === 1
            ? core
            : factor === 2
              ? { k: 'natun', op: 'double', a: core }
              : { k: 'natbin', op: 'mul', a: { k: 'nat', v: factor }, b: core };
        return base === 0 ? scaled : { k: 'natbin', op: 'add', a: { k: 'nat', v: base }, b: scaled };
      };
      if (m >= 1) {
        if (baseConsts.every((v) => v === c0)) {
          return scaleAdd(c0, m, mkQuot(xVar));
        }
        const split = baseConsts.findIndex((v) => v !== c0);
        if (split >= 1 && split < k && baseConsts.slice(split).every((v) => v === c0 + m)) {
          const bias = k - split;
          return scaleAdd(c0, m, mkQuot({ k: 'natbin', op: 'add', a: xVar, b: { k: 'nat', v: bias } }));
        }
        return undefined;
      }
      if (m === 0 && k >= 2) {
        const d = (baseConsts[1] ?? c0) - c0;
        if (d > 0 && baseConsts.every((v, idx) => v === c0 + d * idx)) {
          return scaleAdd(c0, d, mkRem(xVar));
        }
        if (d < 0 && baseConsts.every((v, idx) => v === c0 + d * idx)) {
          const absD = -d;
          const rem = mkRem(xVar);
          const scaled: Expr =
            absD === 1
              ? rem
              : absD === 2
                ? { k: 'natun', op: 'double', a: rem }
                : { k: 'natbin', op: 'mul', a: { k: 'nat', v: absD }, b: rem };
          return { k: 'natbin', op: 'sub', a: { k: 'nat', v: c0 }, b: scaled };
        }
      }
      return undefined;
    }
    curStmt = zs.succArm.body;
    curScrut = pk.n;
  }
  return undefined;
}

// Fail-closed structural conditional Nat increment detector (inc_if and bit_of).
export function structuralNatCond(f: Fn): Expr | undefined {
  if (f.recursive || f.ret.k !== 'nat') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveBoolMatch(f.body)) return undefined;
  const trueBody = f.body.arms.find((x) => x.ctor === 'True')?.body;
  const falseBody = f.body.arms.find((x) => x.ctor === 'False')?.body;
  if (trueBody === undefined || falseBody === undefined) return undefined;

  if (f.params.length === 1 && f.params[0]?.ty.k === 'bool' && f.body.scrut === f.params[0].name) {
    if (stmtConstNat(trueBody) === 1 && stmtConstNat(falseBody) === 0) {
      return { k: 'booltonat', a: { k: 'var', n: f.params[0].name, ty: BOOL } };
    }
    return undefined;
  }

  if (f.params.length === 2) {
    const [p0, p1] = f.params;
    if (p0 === undefined || p1 === undefined) return undefined;
    const bParam = p0.ty.k === 'bool' && p1.ty.k === 'nat' ? p0 : p1.ty.k === 'bool' && p0.ty.k === 'nat' ? p1 : null;
    const nParam = p0.ty.k === 'bool' && p1.ty.k === 'nat' ? p1 : p1.ty.k === 'bool' && p0.ty.k === 'nat' ? p0 : null;
    if (bParam !== null && nParam !== null && f.body.scrut === bParam.name) {
      if (stmtReturnsVarPlusConst(trueBody, nParam.name, 1) && stmtReturnsVarPlusConst(falseBody, nParam.name, 0)) {
        return {
          k: 'natbin',
          op: 'add',
          a: { k: 'var', n: nParam.name, ty: NAT },
          b: { k: 'booltonat', a: { k: 'var', n: bParam.name, ty: BOOL } },
        };
      }
    }
  }
  return undefined;
}
