// Structural Peano relational & arithmetic closed-form recognition + dyadic fuel-halving log2/bit_len.
import { evalExpr, evalFn, evalNatBin, evalNatUn, holds, type V } from './frontend.js';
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
  MAX_SAFE_NAT,
  NAT,
  type NatBinOp,
  type NatUnOp,
  pairs,
  type Param,
  type Rel,
  type Stmt,
  stmtConstBool,
  stmtConstNat,
  stmtIsIdentityOf,
  stmtReadsVar,
  stmtReturnsSuccOfPredOrOrig,
  stmtReturnsVarPlusConst,
  substExpr,
} from './ir.js';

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

export function natRelation(f: Fn): Rel | undefined {
  const [a, b] = f.params;
  if (f.params.length !== 2 || a === undefined || b === undefined) return undefined;
  if (a.ty.k !== 'nat' || b.ty.k !== 'nat' || f.ret.k !== 'bool') return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const firstIsA = f.body.scrut === a.name;
  const firstIsB = f.body.scrut === b.name;
  if (!firstIsA && !firstIsB) return undefined;
  const second = firstIsA ? b : a;

  const arm = (s: Stmt | undefined, scrut: string, ctor: string): Arm | undefined =>
    s?.k === 'match' && s.scrut === scrut && isExhaustiveNatMatch(s) ? s.arms.find((x) => x.ctor === ctor) : undefined;

  const zeroBody = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const succArm = f.body.arms.find((x) => x.ctor === 'Succ');
  const pFirst = succArm?.binds[0];
  if (zeroBody === undefined || succArm === undefined || pFirst === undefined) return undefined;

  let vz0: boolean | null = stmtConstBool(zeroBody);
  let vzS: boolean | null = vz0;
  if (vz0 === null) {
    vz0 = stmtConstBool(arm(zeroBody, second.name, 'Zero')?.body);
    vzS = stmtConstBool(arm(zeroBody, second.name, 'Succ')?.body);
  }
  if (vz0 === null || vzS === null) return undefined;

  const vSz = stmtConstBool(arm(succArm.body, second.name, 'Zero')?.body);
  const bothArm = arm(succArm.body, second.name, 'Succ');
  const pSecond = bothArm?.binds[0];
  const rec = bothArm?.body;
  if (vSz === null || pSecond === undefined || rec?.k !== 'ret') return undefined;

  const wantArg0 = firstIsA ? pFirst.n : pSecond.n;
  const wantArg1 = firstIsA ? pSecond.n : pFirst.n;
  const descends =
    rec.e.k === 'call' &&
    rec.e.f === f.name &&
    rec.e.args.length === 2 &&
    rec.e.args[0]?.k === 'var' &&
    rec.e.args[0].n === wantArg0 &&
    rec.e.args[1]?.k === 'var' &&
    rec.e.args[1].n === wantArg1;
  if (!descends) return undefined;

  const c00 = vz0;
  const c0S = firstIsA ? vzS : vSz;
  const cS0 = firstIsA ? vSz : vzS;

  if (c00 && !c0S && !cS0) return '==';
  if (!c00 && c0S && cS0) return '!=';
  if (c00 && c0S && !cS0) return '<=';
  if (!c00 && c0S && !cS0) return '<';
  if (c00 && !c0S && cS0) return '>=';
  if (!c00 && !c0S && cS0) return '>';
  return undefined;
}

// SplitMix64 over bigint, the generators' stream, for the lowering checks.
export function stmtSimpleBoolOf(s: Stmt | undefined, boolVar: string): { readonly negated: boolean } | null {
  if (s === undefined) return null;
  if (s.k === 'ret' && s.e.k === 'var' && s.e.n === boolVar) {
    return { negated: false };
  }
  if (s.k === 'match' && s.scrut === boolVar && isExhaustiveBoolMatch(s)) {
    const tVal = stmtConstBool(s.arms.find((x) => x.ctor === 'True')?.body);
    const fVal = stmtConstBool(s.arms.find((x) => x.ctor === 'False')?.body);
    if (tVal !== null && fVal !== null && tVal !== fVal) {
      return { negated: !tVal };
    }
  }
  return null;
}

export function natUnaryZeroBool(f: Fn): Rel | undefined {
  const [a] = f.params;
  if (f.recursive || f.params.length !== 1 || a === undefined || a.ty.k !== 'nat' || f.ret.k !== 'bool') {
    return undefined;
  }
  if (f.body.k !== 'match' || f.body.scrut !== a.name || !isExhaustiveNatMatch(f.body)) return undefined;
  const zArm = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const sArm = f.body.arms.find((x) => x.ctor === 'Succ');
  const pb = sArm?.binds[0];
  const zVal = stmtConstBool(zArm);
  const sVal = stmtConstBool(sArm?.body);
  if (zVal === null || sVal === null || zVal === sVal) return undefined;
  if (pb !== undefined && stmtReadsVar(sArm?.body, pb.n)) return undefined;
  return zVal ? '==' : '!=';
}

export function natTieRelation(f: Fn):
  | {
      readonly p: Param;
      readonly pIdx: number;
      readonly q: Param;
      readonly qIdx: number;
      readonly tie: Param;
      readonly tieIdx: number;
      readonly strictOp: '<' | '>';
      readonly negTie: boolean;
    }
  | undefined {
  if (f.params.length !== 3 || f.ret.k !== 'bool') return undefined;
  const natIdxs: number[] = [];
  let tieIdx = -1;
  for (let i = 0; i < 3; i++) {
    const param = f.params[i];
    if (param?.ty.k === 'nat') natIdxs.push(i);
    else if (param?.ty.k === 'bool') tieIdx = i;
  }
  if (natIdxs.length !== 2 || tieIdx < 0) return undefined;
  const pIdx = natIdxs[0] ?? -1;
  const qIdx = natIdxs[1] ?? -1;
  const p = f.params[pIdx];
  const q = f.params[qIdx];
  const tie = f.params[tieIdx];
  if (p === undefined || q === undefined || tie === undefined) return undefined;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return undefined;

  const firstIsP = f.body.scrut === p.name;
  const firstIsQ = f.body.scrut === q.name;
  if (!firstIsP && !firstIsQ) return undefined;
  const second = firstIsP ? q : p;

  const readArm = (s: Stmt | undefined, scrut: string, ctor: string): Arm | undefined =>
    s?.k === 'match' && s.scrut === scrut && isExhaustiveNatMatch(s) ? s.arms.find((x) => x.ctor === ctor) : undefined;

  const zFirst = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const sFirst = f.body.arms.find((x) => x.ctor === 'Succ');
  const bFirst = sFirst?.binds[0];
  if (zFirst === undefined || sFirst === undefined || bFirst === undefined) return undefined;

  const zzBody = readArm(zFirst, second.name, 'Zero')?.body;
  const zsArm = readArm(zFirst, second.name, 'Succ');
  const szBody = readArm(sFirst.body, second.name, 'Zero')?.body;
  const ssArm = readArm(sFirst.body, second.name, 'Succ');
  const bSecond = ssArm?.binds[0];
  if (
    zzBody === undefined ||
    zsArm === undefined ||
    szBody === undefined ||
    ssArm === undefined ||
    bSecond === undefined
  ) {
    return undefined;
  }
  const zsBind = zsArm.binds[0];
  if (zsBind !== undefined && stmtReadsVar(zsArm.body, zsBind.n)) return undefined;
  if (stmtReadsVar(szBody, bFirst.n)) return undefined;

  const tieInfo = stmtSimpleBoolOf(zzBody, tie.name);
  const vzS = stmtConstBool(zsArm.body);
  const vSz = stmtConstBool(szBody);
  if (tieInfo === null || vzS === null || vSz === null || vzS === vSz) return undefined;

  const rec = ssArm.body;
  if (rec.k !== 'ret' || rec.e.k !== 'call' || rec.e.f !== f.name || rec.e.args.length !== 3) return undefined;
  const wantP = firstIsP ? bFirst.n : bSecond.n;
  const wantQ = firstIsP ? bSecond.n : bFirst.n;
  const argP = rec.e.args[pIdx];
  const argQ = rec.e.args[qIdx];
  const argTie = rec.e.args[tieIdx];
  if (
    argP?.k !== 'var' ||
    argP.n !== wantP ||
    argQ?.k !== 'var' ||
    argQ.n !== wantQ ||
    argTie?.k !== 'var' ||
    argTie.n !== tie.name
  ) {
    return undefined;
  }
  const c0S = firstIsP ? vzS : vSz;
  return { p, pIdx, q, qIdx, tie, tieIdx, strictOp: c0S ? '<' : '>', negTie: tieInfo.negated };
}

export function lowerNatRelation(fns: ReadonlyMap<string, Fn>, f: Fn): Fn {
  const unaryRel = natUnaryZeroBool(f);
  if (unaryRel !== undefined && f.params[0] !== undefined) {
    const a = f.params[0];
    try {
      for (let u = 0; u <= 32; u++) {
        if (evalFn(fns, f, [u]) !== holds(unaryRel, u, 0)) return f;
      }
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: { k: 'cmp', op: unaryRel, ty: 'nat', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'nat', v: 0 } },
        },
      };
    } catch {
      return f;
    }
  }

  const tieRel = natTieRelation(f);
  if (tieRel !== undefined) {
    try {
      for (const [u, v] of pairs(1000007n, 96, 64n)) {
        for (const t of [false, true]) {
          const callArgs: V[] = [0, 0, 0];
          callArgs[tieRel.pIdx] = u;
          callArgs[tieRel.qIdx] = v;
          callArgs[tieRel.tieIdx] = t;
          const want = u === v ? (tieRel.negTie ? !t : t) : holds(tieRel.strictOp, u, v);
          if (evalFn(fns, f, callArgs) !== want) return f;
        }
      }
      const eqName = `__eq_${tieRel.p.name}`;
      const tieBody: Stmt = tieRel.negTie
        ? {
            k: 'match',
            scrut: tieRel.tie.name,
            ty: BOOL,
            arms: [
              { ctor: 'True', binds: [], body: { k: 'ret', e: { k: 'bool', v: false } } },
              { ctor: 'False', binds: [], body: { k: 'ret', e: { k: 'bool', v: true } } },
            ],
            dflt: null,
          }
        : { k: 'ret', e: { k: 'var', n: tieRel.tie.name, ty: BOOL } };
      return {
        ...f,
        recursive: false,
        body: {
          k: 'let',
          n: eqName,
          ty: BOOL,
          e: {
            k: 'cmp',
            op: '==',
            ty: 'nat',
            a: { k: 'var', n: tieRel.p.name, ty: NAT },
            b: { k: 'var', n: tieRel.q.name, ty: NAT },
          },
          body: {
            k: 'match',
            scrut: eqName,
            ty: BOOL,
            arms: [
              { ctor: 'True', binds: [], body: tieBody },
              {
                ctor: 'False',
                binds: [],
                body: {
                  k: 'ret',
                  e: {
                    k: 'cmp',
                    op: tieRel.strictOp,
                    ty: 'nat',
                    a: { k: 'var', n: tieRel.p.name, ty: NAT },
                    b: { k: 'var', n: tieRel.q.name, ty: NAT },
                  },
                },
              },
            ],
            dflt: null,
          },
        },
      };
    } catch {
      return f;
    }
  }

  if (f.recursive && f.params.length === 1 && f.params[0]?.ty.k === 'nat' && f.ret.k === 'bool') {
    const aParam = f.params[0];
    const readBoolArm = (st: Stmt | undefined): boolean | null =>
      st?.k === 'ret' && st.e.k === 'bool' ? st.e.v : null;
    const stepNat = (st: Stmt, scrut: string): { zBool: boolean; sArm: Arm } | null => {
      if (st.k !== 'match' || st.scrut !== scrut || !isExhaustiveNatMatch(st)) return null;
      const zB = readBoolArm(st.arms.find((x) => x.ctor === 'Zero')?.body);
      const sA = st.arms.find((x) => x.ctor === 'Succ');
      if (zB === null || sA === undefined) return null;
      return { zBool: zB, sArm: sA };
    };
    const bools: boolean[] = [];
    let curSt: Stmt = f.body;
    let curSc: string = aParam.name;
    let period = 0;
    while (bools.length < 64) {
      const stp = stepNat(curSt, curSc);
      if (stp === null) break;
      bools.push(stp.zBool);
      const pk = stp.sArm.binds[0];
      if (pk === undefined) break;
      if (
        stp.sArm.body.k === 'ret' &&
        stp.sArm.body.e.k === 'call' &&
        stp.sArm.body.e.f === f.name &&
        stp.sArm.body.e.args.length === 1 &&
        stp.sArm.body.e.args[0]?.k === 'var' &&
        stp.sArm.body.e.args[0].n === pk.n
      ) {
        period = bools.length;
        break;
      }
      curSt = stp.sArm.body;
      curSc = pk.n;
    }
    if (period >= 2) {
      const trueIdxs: number[] = [];
      const falseIdxs: number[] = [];
      bools.forEach((bv, idx) => (bv ? trueIdxs : falseIdxs).push(idx));
      if (trueIdxs.length === 1 || falseIdxs.length === 1) {
        const matchTrue = trueIdxs.length === 1;
        const rem = (matchTrue ? trueIdxs[0] : falseIdxs[0]) ?? 0;
        const aVar: Expr = { k: 'var', n: aParam.name, ty: NAT };
        const modExpr: Expr =
          (period & (period - 1)) === 0
            ? { k: 'natbin', op: 'bit_and', a: aVar, b: { k: 'nat', v: period - 1 } }
            : { k: 'natbin', op: 'mod', a: aVar, b: { k: 'nat', v: period } };
        const candExpr: Expr = {
          k: 'cmp',
          op: matchTrue ? '==' : '!=',
          ty: 'nat',
          a: modExpr,
          b: { k: 'nat', v: rem },
        };
        try {
          let ok = true;
          for (let u = 0; u <= 128; u++) {
            const env = new Map<string, V>([[aParam.name, u]]);
            if (evalFn(fns, f, [u]) !== evalExpr(fns, candExpr, env)) {
              ok = false;
              break;
            }
          }
          if (ok) return { ...f, recursive: false, body: { k: 'ret', e: candExpr } };
        } catch {
          // fall through
        }
      }
    }
  }

  const op = natRelation(f);
  const [a, b] = f.params;
  if (op === undefined || a === undefined || b === undefined) return f;
  try {
    for (const [x, y] of pairs(1000003n, 256, 128n)) {
      for (const [u, v] of [
        [x, y],
        [y, x],
      ] as const) {
        if (evalFn(fns, f, [u, v]) !== holds(op, u, v)) return f;
      }
    }
  } catch {
    return f;
  }
  return {
    ...f,
    recursive: false,
    body: {
      k: 'ret',
      e: { k: 'cmp', op, ty: 'nat', a: { k: 'var', n: a.name, ty: NAT }, b: { k: 'var', n: b.name, ty: NAT } },
    },
  };
}

// Fail-closed structural Nat add / sub / mul / min / max induction skeleton detector.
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
