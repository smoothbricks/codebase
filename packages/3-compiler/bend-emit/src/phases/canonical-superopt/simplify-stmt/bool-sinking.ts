// Single-leaf record chain extraction, boolean match leaf splicing, and guarded-demand let sinking.
import { adtCtors } from '../../frontend.js';
import {
  BOOL,
  type Expr,
  exprReadsVar,
  type Fn,
  isExhaustiveBoolMatch,
  isTotalPureExprWithFns,
  type Stmt,
  stmtNodeCount,
  stmtReadsVar,
  stmtStructEq,
  substAndAlphaStmt,
  type Ty,
} from '../../ir.js';

export function extractSingleLeafRecordChain(
  s: Stmt,
): { readonly wrap: (inner: Stmt) => Stmt; readonly leaf: Expr } | null {
  switch (s.k) {
    case 'ret':
      return { wrap: (inner) => inner, leaf: s.e };
    case 'let': {
      const sub = extractSingleLeafRecordChain(s.body);
      if (sub === null) return null;
      return { wrap: (inner) => ({ ...s, body: sub.wrap(inner) }), leaf: sub.leaf };
    }
    case 'match': {
      const onlyArm = s.arms[0];
      if (
        s.ty.k !== 'adt' ||
        s.dflt !== null ||
        s.arms.length !== 1 ||
        onlyArm === undefined ||
        adtCtors(s.ty).length !== 1
      ) {
        return null;
      }
      const sub = extractSingleLeafRecordChain(onlyArm.body);
      if (sub === null) return null;
      return {
        wrap: (inner) => ({ ...s, arms: [{ ...onlyArm, body: sub.wrap(inner) }] }),
        leaf: sub.leaf,
      };
    }
    case 'unreachable':
      return null;
  }
}

export function countBoolStmtLeaves(
  s: Stmt,
): { readonly tConst: number; readonly fConst: number; readonly other: number } | null {
  switch (s.k) {
    case 'unreachable':
      return null;
    case 'ret':
      if (s.e.k === 'bool') {
        return s.e.v ? { tConst: 1, fConst: 0, other: 0 } : { tConst: 0, fConst: 1, other: 0 };
      }
      return { tConst: 0, fConst: 0, other: 1 };
    case 'let':
      return countBoolStmtLeaves(s.body);
    case 'match': {
      let tConst = 0;
      let fConst = 0;
      let other = 0;
      for (const a of s.arms) {
        const sub = countBoolStmtLeaves(a.body);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      if (s.dflt !== null) {
        const sub = countBoolStmtLeaves(s.dflt);
        if (sub === null) return null;
        tConst += sub.tConst;
        fConst += sub.fConst;
        other += sub.other;
      }
      return { tConst, fConst, other };
    }
  }
}

export function spliceBoolStmtIntoBranches(s: Stmt, tBranch: Stmt, fBranch: Stmt, uid: { n: number }): Stmt {
  const cloneBranch = (b: Stmt): Stmt => substAndAlphaStmt(b, new Map(), uid);
  switch (s.k) {
    case 'unreachable':
      return s;
    case 'ret': {
      if (s.e.k === 'bool') return cloneBranch(s.e.v ? tBranch : fBranch);
      const tmp = `__bc_${uid.n++}`;
      return {
        k: 'let',
        n: tmp,
        ty: BOOL,
        e: s.e,
        body: {
          k: 'match',
          scrut: tmp,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: cloneBranch(tBranch) },
            { ctor: 'False', binds: [], body: cloneBranch(fBranch) },
          ],
          dflt: null,
        },
      };
    }
    case 'let':
      return { ...s, body: spliceBoolStmtIntoBranches(s.body, tBranch, fBranch, uid) };
    case 'match':
      return {
        ...s,
        arms: s.arms.map((a) => ({ ...a, body: spliceBoolStmtIntoBranches(a.body, tBranch, fBranch, uid) })),
        dflt: s.dflt !== null ? spliceBoolStmtIntoBranches(s.dflt, tBranch, fBranch, uid) : null,
      };
  }
}

function isBoolAndFn(callee: Fn | undefined): boolean {
  if (callee === undefined || callee.recursive || callee.params.length !== 2 || callee.ret.k !== 'bool') return false;
  const [p0, p1] = callee.params;
  if (p0 === undefined || p1 === undefined || p0.ty.k !== 'bool' || p1.ty.k !== 'bool') return false;
  if (callee.body.k !== 'match' || callee.body.scrut !== p0.name || !isExhaustiveBoolMatch(callee.body)) return false;
  const tArm = callee.body.arms.find((a) => a.ctor === 'True')?.body ?? callee.body.dflt;
  const fArm = callee.body.arms.find((a) => a.ctor === 'False')?.body ?? callee.body.dflt;
  return (
    tArm !== null &&
    fArm !== null &&
    tArm.k === 'ret' &&
    tArm.e.k === 'var' &&
    tArm.e.n === p1.name &&
    fArm.k === 'ret' &&
    fArm.e.k === 'bool' &&
    !fArm.e.v
  );
}

export function trySinkGuardedDemandLet(
  letName: string,
  letTy: Ty,
  nextE: Expr,
  nextBody: Stmt,
  fns: ReadonlyMap<string, Fn> | undefined,
  uid: { n: number },
): Stmt | null {
  const hasWork =
    nextE.k === 'call' || (nextE.k === 'ctor' && nextE.args.length > 0) || nextE.k === 'cons' || nextE.k === 'append';
  if (!hasWork || !isTotalPureExprWithFns(nextE, fns)) return null;
  if (nextBody.k !== 'let' || nextBody.ty.k !== 'bool' || nextBody.n === letName) return null;
  const outerMatch = nextBody.body;
  if (outerMatch.k !== 'match' || outerMatch.scrut !== nextBody.n || !isExhaustiveBoolMatch(outerMatch)) return null;
  const outerTrue = outerMatch.arms.find((a) => a.ctor === 'True')?.body ?? outerMatch.dflt;
  const outerFalse = outerMatch.arms.find((a) => a.ctor === 'False')?.body ?? outerMatch.dflt;
  if (outerTrue === null || outerFalse === null) return null;
  if (stmtNodeCount(outerFalse) > 6 || stmtReadsVar(outerFalse, letName) || stmtReadsVar(outerFalse, nextBody.n)) {
    return null;
  }

  let exprA: Expr | null = null;
  let exprB: Expr | null = null;
  let trueStmt: Stmt | null = null;

  // Form A: expanded nested boolean conjunction
  if (
    exprReadsVar(nextBody.e, letName) &&
    outerTrue.k === 'let' &&
    outerTrue.ty.k === 'bool' &&
    outerTrue.n !== letName &&
    outerTrue.body.k === 'match' &&
    outerTrue.body.scrut === outerTrue.n &&
    isExhaustiveBoolMatch(outerTrue.body)
  ) {
    const innerTrue = outerTrue.body.arms.find((a) => a.ctor === 'True')?.body ?? outerTrue.body.dflt;
    const innerFalse = outerTrue.body.arms.find((a) => a.ctor === 'False')?.body ?? outerTrue.body.dflt;
    if (
      innerTrue !== null &&
      innerFalse !== null &&
      !stmtReadsVar(innerTrue, nextBody.n) &&
      !stmtReadsVar(innerTrue, outerTrue.n) &&
      !stmtReadsVar(innerFalse, outerTrue.n) &&
      stmtStructEq(innerFalse, outerFalse) &&
      isTotalPureExprWithFns(outerTrue.e, fns) &&
      !exprReadsVar(outerTrue.e, letName) &&
      !exprReadsVar(outerTrue.e, nextBody.n)
    ) {
      exprA = nextBody.e;
      exprB = outerTrue.e;
      trueStmt = innerTrue;
    }
  }

  // Form B: unexpanded call to Bool `and(exprA, exprB)` helper
  if (
    exprA === null &&
    nextBody.e.k === 'call' &&
    nextBody.e.args.length === 2 &&
    isBoolAndFn(fns?.get(nextBody.e.f))
  ) {
    const [a0, a1] = nextBody.e.args;
    if (
      a0 !== undefined &&
      a1 !== undefined &&
      exprReadsVar(a0, letName) &&
      isTotalPureExprWithFns(a1, fns) &&
      !exprReadsVar(a1, letName) &&
      !stmtReadsVar(outerTrue, nextBody.n)
    ) {
      exprA = a0;
      exprB = a1;
      trueStmt = outerTrue;
    }
  }

  if (exprA === null || exprB === null || trueStmt === null) return null;
  const bTmp = `__gd_${uid.n++}`;
  const aTmp = `__gd_${uid.n++}`;
  const falseClone = substAndAlphaStmt(outerFalse, new Map(), uid);
  return {
    k: 'let',
    n: bTmp,
    ty: BOOL,
    e: exprB,
    body: {
      k: 'match',
      scrut: bTmp,
      ty: BOOL,
      dflt: null,
      arms: [
        {
          ctor: 'True',
          binds: [],
          body: {
            k: 'let',
            n: letName,
            ty: letTy,
            e: nextE,
            body: {
              k: 'let',
              n: aTmp,
              ty: BOOL,
              e: exprA,
              body: {
                k: 'match',
                scrut: aTmp,
                ty: BOOL,
                dflt: null,
                arms: [
                  { ctor: 'True', binds: [], body: trueStmt },
                  { ctor: 'False', binds: [], body: outerFalse },
                ],
              },
            },
          },
        },
        { ctor: 'False', binds: [], body: falseClone },
      ],
    },
  };
}
