// Linear and cubic Newton forward-difference polynomial extractors for Peano step expressions.
import { type Expr, MAX_SAFE_NAT, NAT } from '../ir.js';

export function extractLinearNatTerms(
  root: Expr,
  allowedVars: ReadonlySet<string>,
  selfCallKey: { readonly fnName: string; readonly argVar: string } | null,
  allowScaledSelf = false,
): { readonly constOffset: number; readonly coeffs: ReadonlyMap<string, number>; readonly selfCalls: number } | null {
  let constOffset = 0;
  const coeffs = new Map<string, number>();
  let selfCalls = 0;
  const walk = (e: Expr, scale: number): boolean => {
    if (e.k === 'nat') {
      constOffset += e.v * scale;
      return constOffset <= MAX_SAFE_NAT;
    }
    if (e.k === 'var' && e.ty.k === 'nat' && allowedVars.has(e.n)) {
      coeffs.set(e.n, (coeffs.get(e.n) ?? 0) + scale);
      return true;
    }
    if (
      selfCallKey !== null &&
      (allowScaledSelf || scale === 1) &&
      e.k === 'call' &&
      e.f === selfCallKey.fnName &&
      e.args.length === 1 &&
      e.args[0]?.k === 'var' &&
      e.args[0].n === selfCallKey.argVar
    ) {
      selfCalls += scale;
      return allowScaledSelf ? selfCalls <= 0x3fffffff : selfCalls <= 1;
    }
    if (e.k === 'natbin' && e.op === 'add') {
      return walk(e.a, scale) && walk(e.b, scale);
    }
    if (e.k === 'natun' && e.op === 'double') {
      return scale <= 0x1fffffff && walk(e.a, scale * 2);
    }
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 0 && scale * e.a.v <= 0x3fffffff) return walk(e.b, scale * e.a.v);
      if (e.b.k === 'nat' && e.b.v >= 0 && scale * e.b.v <= 0x3fffffff) return walk(e.a, scale * e.b.v);
    }
    return false;
  };
  if (!walk(root, 1)) return null;
  return { constOffset, coeffs, selfCalls };
}

export function buildNatPolyExpr(nVar: Expr, baseExpr: Expr | null, c0: number, beta: number, alpha: number): Expr {
  const terms: Expr[] = [];
  if (baseExpr !== null) terms.push(baseExpr);
  if (c0 > 0) terms.push({ k: 'nat', v: c0 });
  if (beta === 1) terms.push(nVar);
  else if (beta === 2) terms.push({ k: 'natun', op: 'double', a: nVar });
  else if (beta > 2) terms.push({ k: 'natbin', op: 'mul', a: nVar, b: { k: 'nat', v: beta } });
  if (alpha > 0) {
    const tri: Expr = { k: 'natun', op: 'tri', a: nVar };
    if (alpha === 1) terms.push(tri);
    else if (alpha === 2) terms.push({ k: 'natun', op: 'double', a: tri });
    else terms.push({ k: 'natbin', op: 'mul', a: tri, b: { k: 'nat', v: alpha } });
  }
  const [firstTerm, ...restTerms] = terms;
  if (firstTerm === undefined) return { k: 'nat', v: 0 };
  let acc: Expr = firstTerm;
  for (const term of restTerms) {
    acc = { k: 'natbin', op: 'add', a: acc, b: term };
  }
  return acc;
}

export function extractCubicNatPolyFromUnaryStep(
  e0: Expr,
  scrutName: string,
  predName: string,
  fnName: string,
  zVal: number,
): Expr | null {
  const allowed = new Set([predName, scrutName]);
  let selfCount = 0;
  let sqCoeff = 0; // sum_{p=0}^{n-1} p^2 = sum_sq(n)
  let tetraCoeff = 0; // sum_{p=0}^{n-1} tri(p+1) = tetra(n)
  let tetraShiftCoeff = 0; // sum_{p=0}^{n-1} tri(p) = tetra(sub(n, 1))
  let pCoeff = 0; // sum_{p=0}^{n-1} p = tri(n)
  let cCoeff = 0; // sum_{p=0}^{n-1} 1 = n

  const asLinearInP = (x: Expr): { readonly u: number; readonly v: number } | null => {
    const l = extractLinearNatTerms(x, allowed, null);
    if (l === null || l.selfCalls !== 0) return null;
    const sc = l.coeffs.get(scrutName) ?? 0;
    return { u: (l.coeffs.get(predName) ?? 0) + sc, v: l.constOffset + sc };
  };

  const walk = (e: Expr, scale: number): boolean => {
    if (
      scale === 1 &&
      e.k === 'call' &&
      e.f === fnName &&
      e.args.length === 1 &&
      e.args[0]?.k === 'var' &&
      e.args[0].n === predName
    ) {
      selfCount += 1;
      return selfCount <= 1;
    }
    if (e.k === 'natbin' && e.op === 'add') {
      return walk(e.a, scale) && walk(e.b, scale);
    }
    if (e.k === 'natun' && e.op === 'double') {
      return scale <= 0x1fffffff && walk(e.a, scale * 2);
    }
    if (e.k === 'natbin' && e.op === 'mul') {
      if (e.a.k === 'nat' && e.a.v >= 0 && scale * e.a.v <= 0x3fffffff) return walk(e.b, scale * e.a.v);
      if (e.b.k === 'nat' && e.b.v >= 0 && scale * e.b.v <= 0x3fffffff) return walk(e.a, scale * e.b.v);
      const la = asLinearInP(e.a);
      const lb = asLinearInP(e.b);
      if (la !== null && lb !== null) {
        sqCoeff += scale * la.u * lb.u;
        pCoeff += scale * (la.u * lb.v + la.v * lb.u);
        cCoeff += scale * (la.v * lb.v);
        return true;
      }
      return false;
    }
    if (e.k === 'natun' && e.op === 'tri') {
      const inner = asLinearInP(e.a);
      if (inner !== null && inner.u === 1 && inner.v === 1) {
        tetraCoeff += scale;
        return true;
      }
      if (inner !== null && inner.u === 1 && inner.v === 0) {
        tetraShiftCoeff += scale;
        return true;
      }
      return false;
    }
    const lin = asLinearInP(e);
    if (lin !== null) {
      pCoeff += scale * lin.u;
      cCoeff += scale * lin.v;
      return true;
    }
    return false;
  };

  if (!walk(e0, 1) || selfCount !== 1) return null;
  if (sqCoeff === 0 && tetraCoeff === 0 && tetraShiftCoeff === 0) return null;

  // Combine tri(p) + p == tri(p + 1) into tetra(n) when both are present!
  if (tetraShiftCoeff > 0 && pCoeff > 0) {
    const merged = Math.min(tetraShiftCoeff, pCoeff);
    tetraShiftCoeff -= merged;
    pCoeff -= merged;
    tetraCoeff += merged;
  }

  const nVar: Expr = { k: 'var', n: scrutName, ty: NAT };
  const scaleTerm = (factor: number, core: Expr): Expr =>
    factor === 1
      ? core
      : factor === 2
        ? { k: 'natun', op: 'double', a: core }
        : { k: 'natbin', op: 'mul', a: core, b: { k: 'nat', v: factor } };

  const terms: Expr[] = [];
  if (zVal > 0) terms.push({ k: 'nat', v: zVal });
  if (cCoeff > 0) terms.push(scaleTerm(cCoeff, nVar));
  if (pCoeff > 0) terms.push(scaleTerm(pCoeff, { k: 'natun', op: 'tri', a: nVar }));
  if (sqCoeff > 0) terms.push(scaleTerm(sqCoeff, { k: 'natun', op: 'sum_sq', a: nVar }));
  if (tetraCoeff > 0) terms.push(scaleTerm(tetraCoeff, { k: 'natun', op: 'tetra', a: nVar }));
  if (tetraShiftCoeff > 0) {
    terms.push(
      scaleTerm(tetraShiftCoeff, {
        k: 'natun',
        op: 'tetra',
        a: { k: 'natbin', op: 'sub', a: nVar, b: { k: 'nat', v: 1 } },
      }),
    );
  }
  const [first, ...rest] = terms;
  if (first === undefined) return { k: 'nat', v: 0 };
  let acc: Expr = first;
  for (const t of rest) acc = { k: 'natbin', op: 'add', a: acc, b: t };
  return acc;
}
