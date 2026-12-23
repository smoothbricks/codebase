// Structural Peano relational recognition (<, <=, >, >=, ==, !=) and tie-breaking comparator lowering.
import { evalExpr, evalFn, holds, type V } from '../frontend.js';
import {
  type Arm,
  BOOL,
  type Expr,
  exprStructEqGeneral,
  type Fn,
  isExhaustiveBoolMatch,
  isExhaustiveNatMatch,
  NAT,
  pairs,
  type Param,
  type Rel,
  type Stmt,
  stmtConstBool,
  stmtReadsVar,
} from '../ir.js';

function isClosedConstExpr(e: Expr): boolean {
  switch (e.k) {
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'cons':
      return isClosedConstExpr(e.h) && isClosedConstExpr(e.t);
    case 'ctor':
      return e.args.every(isClosedConstExpr);
    default:
      return false;
  }
}

function stmtClosedConstExpr(s: Stmt | undefined): Expr | null {
  if (s === undefined) return null;
  if (s.k === 'ret') return isClosedConstExpr(s.e) ? s.e : null;
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtClosedConstExpr(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtClosedConstExpr(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && exprStructEqGeneral(z, sc)) return z;
  }
  return null;
}

function natTrichotomyBody(f: Fn): Stmt | null {
  const [a, b] = f.params;
  if (f.params.length !== 2 || a === undefined || b === undefined) return null;
  if (a.ty.k !== 'nat' || b.ty.k !== 'nat' || f.ret.k === 'bool') return null;
  if (f.body.k !== 'match' || !isExhaustiveNatMatch(f.body)) return null;
  const firstIsA = f.body.scrut === a.name;
  const firstIsB = f.body.scrut === b.name;
  if (!firstIsA && !firstIsB) return null;
  const second = firstIsA ? b : a;
  const arm = (st: Stmt | undefined, scrut: string, ctor: string): Arm | undefined =>
    st?.k === 'match' && st.scrut === scrut && isExhaustiveNatMatch(st)
      ? st.arms.find((x) => x.ctor === ctor)
      : undefined;
  const zeroBody = f.body.arms.find((x) => x.ctor === 'Zero')?.body;
  const succArm = f.body.arms.find((x) => x.ctor === 'Succ');
  const pFirst = succArm?.binds[0];
  if (zeroBody === undefined || succArm === undefined || pFirst === undefined) return null;
  let vz0 = stmtClosedConstExpr(zeroBody);
  let vzS = vz0;
  if (vz0 === null) {
    vz0 = stmtClosedConstExpr(arm(zeroBody, second.name, 'Zero')?.body);
    vzS = stmtClosedConstExpr(arm(zeroBody, second.name, 'Succ')?.body);
  }
  const vSz = stmtClosedConstExpr(arm(succArm.body, second.name, 'Zero')?.body);
  const bothArm = arm(succArm.body, second.name, 'Succ');
  const pSecond = bothArm?.binds[0];
  const rec = bothArm?.body;
  if (
    vz0 === null ||
    vzS === null ||
    vSz === null ||
    pSecond === undefined ||
    pFirst.n === pSecond.n ||
    rec?.k !== 'ret'
  )
    return null;
  const want0 = firstIsA ? pFirst.n : pSecond.n;
  const want1 = firstIsA ? pSecond.n : pFirst.n;
  const descends =
    rec.e.k === 'call' &&
    rec.e.f === f.name &&
    rec.e.args.length === 2 &&
    rec.e.args[0]?.k === 'var' &&
    rec.e.args[0].n === want0 &&
    rec.e.args[1]?.k === 'var' &&
    rec.e.args[1].n === want1;
  if (!descends) return null;
  const cEq = vz0;
  const cLt = firstIsA ? vzS : vSz;
  const cGt = firstIsA ? vSz : vzS;
  const va: Expr = { k: 'var', n: a.name, ty: NAT };
  const vb: Expr = { k: 'var', n: b.name, ty: NAT };
  const mkIf = (tmp: string, op: Rel, tE: Expr, fS: Stmt): Stmt => ({
    k: 'let',
    n: tmp,
    ty: BOOL,
    e: { k: 'cmp', op, ty: 'nat', a: va, b: vb },
    body: {
      k: 'match',
      scrut: tmp,
      ty: BOOL,
      arms: [
        { ctor: 'True', binds: [], body: { k: 'ret', e: tE } },
        { ctor: 'False', binds: [], body: fS },
      ],
      dflt: null,
    },
  });
  if (exprStructEqGeneral(cEq, cLt) && exprStructEqGeneral(cLt, cGt)) return { k: 'ret', e: cEq };
  if (exprStructEqGeneral(cEq, cLt)) return mkIf('__tri_le', '<=', cEq, { k: 'ret', e: cGt });
  if (exprStructEqGeneral(cEq, cGt)) return mkIf('__tri_ge', '>=', cEq, { k: 'ret', e: cLt });
  if (exprStructEqGeneral(cLt, cGt)) return mkIf('__tri_eq', '==', cEq, { k: 'ret', e: cLt });
  return mkIf('__tri_eq', '==', cEq, mkIf('__tri_lt', '<', cLt, { k: 'ret', e: cGt }));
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

  const triBody = natTrichotomyBody(f);
  if (triBody !== null) {
    return { ...f, recursive: false, tailRecursive: false, body: triBody };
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
