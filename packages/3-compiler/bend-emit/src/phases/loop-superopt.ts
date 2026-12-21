// Tail-recursion, Monoid Right-Fold, TRMA, Record-TRMC, Option-TRMC, and Reachability Pruning Phase.
import { inlineTrivialPrimCalls, shareCalls, simplifyCanonicalFn, simplifyLinearNatFn } from './canonical-superopt.js';
import { adtCtors } from './frontend.js';
import {
  computeProgramRecursiveAdts,
  detectRecordProjections,
  extractCtorFieldStepUpdates,
  hoistSingleCtorRecordMatches,
  inlineLazyBoolMuxCalls,
  inlineSingleUseTailHelpers,
  type RecordProjectionInfo,
} from './interproc-superopt.js';
import {
  type AdtTy,
  type Arm,
  BOOL,
  calls,
  children,
  type Expr,
  exprCalls,
  exprReadsVar,
  extractPlusConst,
  type Fn,
  isSelfTailRecursive,
  MAX_SAFE_NAT,
  NAT,
  nextTempUidForFn,
  type OptionTrmcSpec,
  type RecordFieldStepOp,
  type RecordTrmcAddField,
  type RecordTrmcListField,
  type RecordTrmcSpec,
  type RecordTrmcWrapperDef,
  type RightFoldCapturedArg,
  type RightFoldSpec,
  sameTy,
  type Stmt,
  substExpr,
  type Ty,
  tyName,
  U32,
} from './ir.js';
import { lowerNatRelation } from './peano-closed-form.js';
import { lowerNatOp } from './recurrence-superopt.js';

function lowerListOp(f: Fn): Fn {
  if (!f.recursive || f.params.length !== 2 || f.ret.k !== 'list') return f;
  const [p0, p1] = f.params;
  if (p0 === undefined || p1 === undefined || !sameTy(p0.ty, f.ret) || !sameTy(p1.ty, f.ret)) return f;
  if (f.body.k !== 'match' || f.body.ty.k !== 'list' || f.body.dflt !== null) return f;
  const firstIsP0 = f.body.scrut === p0.name;
  const firstIsP1 = f.body.scrut === p1.name;
  if (!firstIsP0 && !firstIsP1) return f;
  const first = firstIsP0 ? p0 : p1;
  const other = firstIsP0 ? p1 : p0;
  const nilArm = f.body.arms.find((a) => a.ctor === 'Nil')?.body;
  const conArm = f.body.arms.find((a) => a.ctor === 'Con');
  const [hb, tb] = conArm?.binds ?? [];
  if (
    nilArm?.k === 'ret' &&
    nilArm.e.k === 'var' &&
    nilArm.e.n === other.name &&
    conArm?.body.k === 'ret' &&
    conArm.body.e.k === 'cons' &&
    hb !== undefined &&
    tb !== undefined &&
    conArm.body.e.h.k === 'var' &&
    conArm.body.e.h.n === hb.n &&
    conArm.body.e.t.k === 'call' &&
    conArm.body.e.t.f === f.name &&
    conArm.body.e.t.args.length === 2
  ) {
    const recFirst = firstIsP0 ? conArm.body.e.t.args[0] : conArm.body.e.t.args[1];
    const recOther = firstIsP0 ? conArm.body.e.t.args[1] : conArm.body.e.t.args[0];
    if (recFirst?.k === 'var' && recFirst.n === tb.n && recOther?.k === 'var' && recOther.n === other.name) {
      return {
        ...f,
        recursive: false,
        body: {
          k: 'ret',
          e: {
            k: 'append',
            el: f.ret.el,
            a: { k: 'var', n: first.name, ty: f.ret },
            b: { k: 'var', n: other.name, ty: f.ret },
          },
        },
      };
    }
  }
  return f;
}

type DiffListPrefixHelper = {
  readonly restIdx: number;
  readonly directAppendPrefixIdx: number; // >= 0 when body is simply ret append(var(prefixIdx), var(restIdx))
};

function detectDiffListPrefixHelpers(fns: ReadonlyMap<string, Fn>): Map<string, DiffListPrefixHelper> {
  const out = new Map<string, DiffListPrefixHelper>();
  for (const g of fns.values()) {
    if (g.ret.k !== 'list' || g.params.length < 2) continue;
    const listRet = g.ret;
    if (!g.recursive && g.params.length === 2 && g.body.k === 'ret' && g.body.e.k === 'append') {
      const [p0, p1] = g.params;
      if (p0 !== undefined && p1 !== undefined && sameTy(p0.ty, listRet) && sameTy(p1.ty, listRet)) {
        if (g.body.e.a.k === 'var' && g.body.e.a.n === p0.name && g.body.e.b.k === 'var' && g.body.e.b.n === p1.name) {
          out.set(g.name, { restIdx: 1, directAppendPrefixIdx: 0 });
          continue;
        }
        if (g.body.e.a.k === 'var' && g.body.e.a.n === p1.name && g.body.e.b.k === 'var' && g.body.e.b.n === p0.name) {
          out.set(g.name, { restIdx: 0, directAppendPrefixIdx: 1 });
          continue;
        }
      }
    }
    for (let restIdx = 0; restIdx < g.params.length; restIdx++) {
      const restParam = g.params[restIdx];
      if (restParam === undefined || !sameTy(restParam.ty, listRet)) continue;
      const restName = restParam.name;
      const checkRetExpr = (e: Expr): boolean => {
        if (e.k === 'var' && e.n === restName) return true;
        if (e.k === 'call' && e.f === g.name && e.args.length === g.params.length) {
          const restArg = e.args[restIdx];
          if (restArg === undefined || restArg.k !== 'var' || restArg.n !== restName) return false;
          return e.args.every((a, j) => j === restIdx || (!exprReadsVar(a, restName) && !exprCalls(a, g.name)));
        }
        if (e.k === 'cons') {
          return !exprReadsVar(e.h, restName) && !exprCalls(e.h, g.name) && checkRetExpr(e.t);
        }
        if (e.k === 'append') {
          return !exprReadsVar(e.a, restName) && !exprCalls(e.a, g.name) && checkRetExpr(e.b);
        }
        return false;
      };
      const checkStmt = (st: Stmt): boolean => {
        switch (st.k) {
          case 'unreachable':
            return true;
          case 'let':
            return st.n !== restName && !exprReadsVar(st.e, restName) && !exprCalls(st.e, g.name) && checkStmt(st.body);
          case 'match':
            return (
              st.scrut !== restName &&
              st.arms.every((a) => !a.binds.some((b) => b.n === restName) && checkStmt(a.body)) &&
              (st.dflt === null || checkStmt(st.dflt))
            );
          case 'ret':
            return checkRetExpr(st.e);
        }
      };
      if (checkStmt(g.body)) {
        out.set(g.name, { restIdx, directAppendPrefixIdx: -1 });
        break;
      }
    }
  }
  return out;
}

function inlineDiffListTailCallsForTrma(diffHelpers: ReadonlyMap<string, DiffListPrefixHelper>, f: Fn): Fn {
  if (!f.recursive || f.ret.k !== 'list' || diffHelpers.size === 0) return f;
  const elTy = f.ret.el;
  let changed = false;
  const rewriteStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let':
        return { ...s, body: rewriteStmt(s.body) };
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: rewriteStmt(a.body) })),
          dflt: s.dflt !== null ? rewriteStmt(s.dflt) : null,
        };
      case 'ret': {
        if (s.e.k !== 'call' || s.e.f === f.name) return s;
        const h = diffHelpers.get(s.e.f);
        if (h === undefined) return s;
        const recArg = s.e.args[h.restIdx];
        if (
          recArg === undefined ||
          recArg.k !== 'call' ||
          recArg.f !== f.name ||
          recArg.args.some((a) => exprCalls(a, f.name)) ||
          s.e.args.some((a, j) => j !== h.restIdx && exprCalls(a, f.name))
        ) {
          return s;
        }
        let prefixExpr: Expr | undefined;
        if (h.directAppendPrefixIdx >= 0) {
          prefixExpr = s.e.args[h.directAppendPrefixIdx];
        } else {
          const nilArgs = s.e.args.map((a, j) => (j === h.restIdx ? ({ k: 'nil', el: elTy } as const) : a));
          prefixExpr = { k: 'call', f: s.e.f, args: nilArgs };
        }
        if (prefixExpr === undefined) return s;
        changed = true;
        return { k: 'ret', e: { k: 'append', el: elTy, a: prefixExpr, b: recArg } };
      }
    }
  };
  const nextBody = rewriteStmt(f.body);
  if (!changed) return f;
  const cand: Fn = { ...f, body: nextBody };
  return isSelfTrmc(cand) ? cand : f;
}

function isSelfTrmc(f: Fn): boolean {
  if (!f.recursive || f.tailRecursive || f.ret.k !== 'list' || f.params[0] === undefined) return false;
  let sawModTail = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret':
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        if (s.e.k === 'cons' && !exprCalls(s.e.h, f.name) && s.e.t.k === 'call' && s.e.t.f === f.name) {
          if (s.e.t.args.some((a) => exprCalls(a, f.name))) return false;
          sawModTail = true;
          return true;
        }
        if (s.e.k === 'append' && !exprCalls(s.e.a, f.name) && s.e.b.k === 'call' && s.e.b.f === f.name) {
          if (s.e.b.args.some((a) => exprCalls(a, f.name))) return false;
          sawModTail = true;
          return true;
        }
        return false;
    }
  };
  return check(f.body) && sawModTail;
}

function tryPromoteAdditiveTailRec(f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty } = { name: accName, rawName: accName, ty: f.ret };
  const accVar: Expr = { k: 'var', n: accName, ty: f.ret };
  const isZero = (e: Expr): boolean => (e.k === 'nat' || e.k === 'u32') && e.v === 0;
  const mkAdd = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: 'add', a, b } : { k: 'u32bin', op: 'add', a, b };

  let sawRecStep = false;
  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          for (let bi = 0; bi < a.binds.length; bi++) {
            if (a.binds[bi]?.n === accName) return null;
          }
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          return { k: 'ret', e: isZero(s.e) ? accVar : mkAdd(accVar, s.e) };
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          sawRecStep = true;
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        const addKind = isNat ? 'natbin' : 'u32bin';
        if (s.e.k === addKind && s.e.op === 'add') {
          if (
            s.e.a.k === 'call' &&
            s.e.a.f === f.name &&
            !s.e.a.args.some((a) => exprCalls(a, f.name)) &&
            !exprCalls(s.e.b, f.name)
          ) {
            sawRecStep = true;
            const nextAcc = isZero(s.e.b) ? accVar : mkAdd(accVar, s.e.b);
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.a.args, nextAcc] } };
          }
          if (
            s.e.b.k === 'call' &&
            s.e.b.f === f.name &&
            !s.e.b.args.some((a) => exprCalls(a, f.name)) &&
            !exprCalls(s.e.a, f.name)
          ) {
            sawRecStep = true;
            const nextAcc = isZero(s.e.a) ? accVar : mkAdd(accVar, s.e.a);
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.b.args, nextAcc] } };
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawRecStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

function exprCannotThrowNatOverflow(e: Expr, fnsMap: ReadonlyMap<string, Fn>, depth = 0): boolean {
  if (depth > 4) return false;
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return exprCannotThrowNatOverflow(e.a, fnsMap, depth) && exprCannotThrowNatOverflow(e.b, fnsMap, depth);
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return exprCannotThrowNatOverflow(e.a, fnsMap, depth);
    case 'natun':
      return (
        (e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2' ||
          e.op === 'prefix_xor') &&
        exprCannotThrowNatOverflow(e.a, fnsMap, depth)
      );
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor') &&
        exprCannotThrowNatOverflow(e.a, fnsMap, depth) &&
        exprCannotThrowNatOverflow(e.b, fnsMap, depth)
      );
    case 'cons':
      return exprCannotThrowNatOverflow(e.h, fnsMap, depth) && exprCannotThrowNatOverflow(e.t, fnsMap, depth);
    case 'ctor':
      return e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap, depth));
    case 'call': {
      const callee = fnsMap.get(e.f);
      if (callee === undefined || callee.recursive) return false;
      if (!e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap, depth))) return false;
      const stmtSafe = (st: Stmt): boolean => {
        if (st.k === 'unreachable') return false;
        if (st.k === 'ret') return exprCannotThrowNatOverflow(st.e, fnsMap, depth + 1);
        if (st.k === 'let') return exprCannotThrowNatOverflow(st.e, fnsMap, depth + 1) && stmtSafe(st.body);
        return st.arms.every((a) => stmtSafe(a.body)) && (st.dflt === null || stmtSafe(st.dflt));
      };
      return stmtSafe(callee.body);
    }
    default:
      return false;
  }
}

type AssociativeMonoidSpec = {
  readonly op: 'mul' | 'min' | 'max' | 'bit_and' | 'bit_or' | 'bit_xor';
  readonly identity: number;
  readonly absorbent: number | null;
};

function tryPromoteAssociativeMonoidTailRec(fnsMap: ReadonlyMap<string, Fn>, f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return f;
  if (f.ret.k !== 'nat' && f.ret.k !== 'u32') return f;
  const isNat = f.ret.k === 'nat';
  const binKind = isNat ? 'natbin' : 'u32bin';

  // Detect the unique associative monoid op wrapping self-recursive calls in f.body
  let detectedOp: AssociativeMonoidSpec['op'] | null = null;
  let allExprsSafe = true;
  const scan = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        if (exprCalls(s.e, f.name)) return false;
        if (!exprCannotThrowNatOverflow(s.e, fnsMap)) allExprsSafe = false;
        return scan(s.body);
      case 'match':
        return s.arms.every((a) => scan(a.body)) && (s.dflt === null || scan(s.dflt));
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (!exprCannotThrowNatOverflow(s.e, fnsMap)) allExprsSafe = false;
          return true;
        }
        if (s.e.k === 'call' && s.e.f === f.name) {
          if (s.e.args.some((a) => exprCalls(a, f.name))) return false;
          if (!s.e.args.every((a) => exprCannotThrowNatOverflow(a, fnsMap))) allExprsSafe = false;
          return true;
        }
        if (
          s.e.k === binKind &&
          (s.e.op === 'mul' ||
            s.e.op === 'min' ||
            s.e.op === 'max' ||
            s.e.op === 'bit_and' ||
            s.e.op === 'bit_or' ||
            s.e.op === 'bit_xor')
        ) {
          // On unbounded Safe-Nat, mul can throw < 2^48 in right-to-left order when left operand is 0,
          // and bit_and requires an unbounded all-ones mask; restrict mul and bit_and to U32.
          if (isNat && (s.e.op === 'mul' || s.e.op === 'bit_and')) return false;
          // On Nat, if operands/tail can throw < 2^48, reordering could suppress or shift an overflow error.
          if (
            s.e.a.k === 'call' &&
            s.e.a.f === f.name &&
            !s.e.a.args.some((x) => exprCalls(x, f.name)) &&
            !exprCalls(s.e.b, f.name)
          ) {
            if (detectedOp !== null && detectedOp !== s.e.op) return false;
            detectedOp = s.e.op;
            if (
              !exprCannotThrowNatOverflow(s.e.b, fnsMap) ||
              !s.e.a.args.every((x) => exprCannotThrowNatOverflow(x, fnsMap))
            ) {
              allExprsSafe = false;
            }
            return true;
          }
          if (
            s.e.b.k === 'call' &&
            s.e.b.f === f.name &&
            !s.e.b.args.some((x) => exprCalls(x, f.name)) &&
            !exprCalls(s.e.a, f.name)
          ) {
            if (detectedOp !== null && detectedOp !== s.e.op) return false;
            detectedOp = s.e.op;
            if (
              !exprCannotThrowNatOverflow(s.e.a, fnsMap) ||
              !s.e.b.args.every((x) => exprCannotThrowNatOverflow(x, fnsMap))
            ) {
              allExprsSafe = false;
            }
            return true;
          }
        }
        return false;
      }
    }
  };
  if (!scan(f.body) || detectedOp === null) return f;
  if (isNat && !allExprsSafe) return f;

  const chosenOp: AssociativeMonoidSpec['op'] = detectedOp;
  const spec: AssociativeMonoidSpec = (() => {
    switch (chosenOp) {
      case 'mul':
        return { op: 'mul', identity: 1, absorbent: 0 };
      case 'min':
        return { op: 'min', identity: isNat ? MAX_SAFE_NAT : 0xffffffff, absorbent: allExprsSafe ? 0 : null };
      case 'max':
        return { op: 'max', identity: 0, absorbent: !isNat && allExprsSafe ? 0xffffffff : null };
      case 'bit_and':
        return { op: 'bit_and', identity: 0xffffffff, absorbent: 0 };
      case 'bit_or':
        return { op: 'bit_or', identity: 0, absorbent: !isNat && allExprsSafe ? 0xffffffff : null };
      default:
        return { op: 'bit_xor', identity: 0, absorbent: null };
    }
  })();

  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty; init: number } = {
    name: accName,
    rawName: accName,
    ty: f.ret,
    init: spec.identity,
  };
  const accVar: Expr = { k: 'var', n: accName, ty: f.ret };
  const isConst = (e: Expr, v: number): boolean =>
    (e.k === 'nat' || e.k === 'u32') && e.v >>> 0 === v >>> 0 && e.v === v;
  const mkLit = (v: number): Expr => (isNat ? { k: 'nat', v } : { k: 'u32', v: v >>> 0 });
  const mkOp = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: spec.op, a, b } : { k: 'u32bin', op: spec.op, a, b };

  const uid = { n: nextTempUidForFn(f) };
  let sawStep = false;
  const emitStep = (other: Expr, recArgs: readonly Expr[]): Stmt => {
    sawStep = true;
    if (isConst(other, spec.identity)) {
      return { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, accVar] } };
    }
    if (spec.absorbent !== null && isConst(other, spec.absorbent)) {
      return { k: 'ret', e: mkLit(spec.absorbent) };
    }
    const nextAcc = mkOp(accVar, other);
    if (spec.absorbent === null) {
      return { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, nextAcc] } };
    }
    const maName = `__ma_${uid.n++}`;
    const mzName = `__mz_${uid.n++}`;
    const maVar: Expr = { k: 'var', n: maName, ty: f.ret };
    const absLit = mkLit(spec.absorbent);
    return {
      k: 'let',
      n: maName,
      ty: f.ret,
      e: nextAcc,
      body: {
        k: 'let',
        n: mzName,
        ty: BOOL,
        e: { k: 'cmp', op: '==', ty: isNat ? 'nat' : 'u32', a: maVar, b: absLit },
        body: {
          k: 'match',
          scrut: mzName,
          ty: BOOL,
          arms: [
            { ctor: 'True', binds: [], body: { k: 'ret', e: absLit } },
            { ctor: 'False', binds: [], body: { k: 'ret', e: { k: 'call', f: f.name, args: [...recArgs, maVar] } } },
          ],
          dflt: null,
        },
      },
    };
  };

  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === accName)) return null;
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (isConst(s.e, spec.identity)) return { k: 'ret', e: accVar };
          if (spec.absorbent !== null && isConst(s.e, spec.absorbent)) return { k: 'ret', e: mkLit(spec.absorbent) };
          return { k: 'ret', e: mkOp(accVar, s.e) };
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          sawStep = true;
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        if (s.e.k === binKind && s.e.op === spec.op) {
          if (s.e.a.k === 'call' && s.e.a.f === f.name && !exprCalls(s.e.b, f.name)) {
            return emitStep(s.e.b, s.e.a.args);
          }
          if (s.e.b.k === 'call' && s.e.b.f === f.name && !exprCalls(s.e.a, f.name)) {
            return emitStep(s.e.a, s.e.b.args);
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

type AdtScalarBumpHelper = {
  readonly adtName: string;
  readonly hitCtor: string;
  readonly scalarTy: Ty;
  readonly delta: number;
};

function detectAdtScalarBumpHelpers(fns: ReadonlyMap<string, Fn>): Map<string, AdtScalarBumpHelper> {
  const out = new Map<string, AdtScalarBumpHelper>();
  for (const f of fns.values()) {
    const p0 = f.params[0];
    if (
      f.recursive ||
      f.params.length !== 1 ||
      p0 === undefined ||
      p0.ty.k !== 'adt' ||
      f.ret.k !== 'adt' ||
      tyName(p0.ty) !== tyName(f.ret)
    ) {
      continue;
    }
    const ctors = adtCtors(f.ret);
    if (ctors.length < 2) continue;
    const adtN = tyName(f.ret);
    if (ctors.some((c) => c.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN))) continue;
    if (
      f.body.k !== 'match' ||
      f.body.scrut !== p0.name ||
      f.body.dflt !== null ||
      f.body.arms.length !== ctors.length
    ) {
      continue;
    }
    const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
    let hitCtor: string | null = null;
    let scalarTy: Ty | null = null;
    let delta = 0;
    let valid = true;
    for (const ctorInfo of ctors) {
      const arm = armByCtor.get(ctorInfo.name);
      if (arm === undefined || arm.binds.length !== ctorInfo.fields.length || arm.body.k !== 'ret') {
        valid = false;
        break;
      }
      const retE = arm.body.e;
      if (retE.k !== 'ctor' || retE.ctor !== ctorInfo.name || retE.args.length !== ctorInfo.fields.length) {
        valid = false;
        break;
      }
      const isIdentity = retE.args.every((arg, i) => arg.k === 'var' && arg.n === arm.binds[i]?.n);
      if (isIdentity) continue;
      if (hitCtor !== null || ctorInfo.fields.length !== 1) {
        valid = false;
        break;
      }
      const fTy = ctorInfo.fields[0]?.ty;
      const rBind = arm.binds[0];
      const arg0 = retE.args[0];
      if (fTy === undefined || rBind === undefined || arg0 === undefined) {
        valid = false;
        break;
      }
      if (fTy.k === 'nat') {
        const pc = extractPlusConst(arg0);
        if (pc === null || pc.offset < 1 || pc.offset > 65536 || pc.base.k !== 'var' || pc.base.n !== rBind.n) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        scalarTy = NAT;
        delta = pc.offset;
      } else if (fTy.k === 'u32') {
        let uDelta = 0;
        if (arg0.k === 'u32un' && arg0.op === 'inc' && arg0.a.k === 'var' && arg0.a.n === rBind.n) {
          uDelta = 1;
        } else if (arg0.k === 'u32bin' && arg0.op === 'add') {
          if (arg0.a.k === 'var' && arg0.a.n === rBind.n && arg0.b.k === 'u32') uDelta = arg0.b.v >>> 0;
          else if (arg0.b.k === 'var' && arg0.b.n === rBind.n && arg0.a.k === 'u32') uDelta = arg0.a.v >>> 0;
        }
        if (uDelta < 1) {
          valid = false;
          break;
        }
        hitCtor = ctorInfo.name;
        scalarTy = U32;
        delta = uDelta;
      } else {
        valid = false;
        break;
      }
    }
    if (valid && hitCtor !== null && scalarTy !== null && delta >= 1) {
      out.set(f.name, { adtName: adtN, hitCtor, scalarTy, delta });
    }
  }
  return out;
}

function tryPromoteAdtAdditiveTailRec(bumpHelpers: ReadonlyMap<string, AdtScalarBumpHelper>, f: Fn): Fn {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') return f;
  if (bumpHelpers.size === 0) return f;
  const adtN = tyName(f.ret);
  const findBumpTarget = (s: Stmt): AdtScalarBumpHelper | null => {
    if (s.k === 'let') return findBumpTarget(s.body);
    if (s.k === 'match') {
      for (const a of s.arms) {
        const hit = findBumpTarget(a.body);
        if (hit !== null) return hit;
      }
      return s.dflt !== null ? findBumpTarget(s.dflt) : null;
    }
    if (s.k === 'ret' && s.e.k === 'call' && s.e.args.length === 1) {
      const b = bumpHelpers.get(s.e.f);
      const inner = s.e.args[0];
      if (b !== undefined && b.adtName === adtN && inner?.k === 'call' && inner.f === f.name) {
        return b;
      }
    }
    return null;
  };
  const foundTarget = findBumpTarget(f.body);
  if (foundTarget === null) return f;
  const hitCtor = foundTarget.hitCtor;
  const scalarTy = foundTarget.scalarTy;
  const isNat = scalarTy.k === 'nat';
  const accName = '__acc__';
  const accParam: { name: string; rawName: string; ty: Ty } = { name: accName, rawName: accName, ty: scalarTy };
  const accVar: Expr = { k: 'var', n: accName, ty: scalarTy };
  const isZero = (e: Expr): boolean => (e.k === 'nat' || e.k === 'u32') && e.v === 0;
  const mkAdd = (a: Expr, b: Expr): Expr =>
    isNat ? { k: 'natbin', op: 'add', a, b } : { k: 'u32bin', op: 'add', a, b };

  let sawBumpStep = false;
  const rewrite = (s: Stmt): Stmt | null => {
    switch (s.k) {
      case 'unreachable':
        return s;
      case 'let': {
        if (exprCalls(s.e, f.name) || s.n === accName) return null;
        const b = rewrite(s.body);
        return b === null ? null : { ...s, body: b };
      }
      case 'match': {
        if (s.scrut === accName) return null;
        const arms: Arm[] = [];
        for (const a of s.arms) {
          if (a.binds.some((b) => b.n === accName)) return null;
          const b = rewrite(a.body);
          if (b === null) return null;
          arms.push({ ...a, body: b });
        }
        let dflt: Stmt | null = null;
        if (s.dflt !== null) {
          dflt = rewrite(s.dflt);
          if (dflt === null) return null;
        }
        return { ...s, arms, dflt };
      }
      case 'ret': {
        if (!exprCalls(s.e, f.name)) {
          if (s.e.k !== 'ctor') return null;
          if (s.e.ctor === hitCtor) {
            const payload = s.e.args[0];
            if (s.e.args.length !== 1 || payload === undefined) return null;
            return {
              k: 'ret',
              e: { ...s.e, args: [isZero(payload) ? accVar : mkAdd(accVar, payload)] },
            };
          }
          return s;
        }
        if (s.e.k === 'call' && s.e.f === f.name && !s.e.args.some((a) => exprCalls(a, f.name))) {
          return { k: 'ret', e: { k: 'call', f: f.name, args: [...s.e.args, accVar] } };
        }
        if (s.e.k === 'call' && s.e.args.length === 1) {
          const bInfo = bumpHelpers.get(s.e.f);
          const inner = s.e.args[0];
          if (
            bInfo !== undefined &&
            bInfo.adtName === adtN &&
            bInfo.hitCtor === hitCtor &&
            inner !== undefined &&
            inner.k === 'call' &&
            inner.f === f.name &&
            !inner.args.some((a) => exprCalls(a, f.name))
          ) {
            sawBumpStep = true;
            const deltaExpr: Expr = isNat ? { k: 'nat', v: bInfo.delta } : { k: 'u32', v: bInfo.delta };
            return { k: 'ret', e: { k: 'call', f: f.name, args: [...inner.args, mkAdd(accVar, deltaExpr)] } };
          }
        }
        return null;
      }
    }
  };
  const nextBody = rewrite(f.body);
  if (nextBody === null || !sawBumpStep) return f;
  return {
    ...f,
    gooseBody: f.body,
    body: nextBody,
    tailRecursive: true,
    additiveAcc: accParam,
  };
}

type DetectedRecordStepWrapper = {
  readonly fnName: string;
  readonly adtName: string;
  readonly def: RecordTrmcWrapperDef;
};

function detectRecordStepWrappers(
  fns: ReadonlyMap<string, Fn>,
  projs: ReadonlyMap<string, RecordProjectionInfo>,
): Map<string, DetectedRecordStepWrapper> {
  const out = new Map<string, DetectedRecordStepWrapper>();
  for (const f of fns.values()) {
    if (f.recursive || f.params.length < 2 || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    const onlyCtor = ctors[0];
    if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) continue;
    let hasSelfAdtField = false;
    for (let fi = 0; fi < onlyCtor.fields.length; fi++) {
      const fl = onlyCtor.fields[fi];
      if (fl !== undefined && fl.ty.k === 'adt' && tyName(fl.ty) === adtN) {
        hasSelfAdtField = true;
        break;
      }
    }
    if (hasSelfAdtField) continue;

    let recIdx = -1;
    let adtParamCount = 0;
    for (let j = 0; j < f.params.length; j++) {
      const p = f.params[j];
      if (p !== undefined && p.ty.k === 'adt' && tyName(p.ty) === adtN) {
        recIdx = j;
        adtParamCount++;
      }
    }
    if (adtParamCount !== 1) continue;
    const recParam = f.params[recIdx];
    if (recParam === undefined) continue;

    let updates: RecordFieldStepOp[] | null = null;
    const arm0 = f.body.k === 'match' && f.body.arms.length === 1 ? f.body.arms[0] : undefined;
    if (
      f.body.k === 'match' &&
      f.body.scrut === recParam.name &&
      f.body.dflt === null &&
      arm0 !== undefined &&
      arm0.ctor === onlyCtor.name &&
      arm0.binds.length === onlyCtor.fields.length &&
      arm0.body.k === 'ret'
    ) {
      const bindList = arm0.binds;
      updates = extractCtorFieldStepUpdates(
        arm0.body.e,
        f.ret,
        (x, fieldIdx) => x.k === 'var' && x.n === bindList[fieldIdx]?.n,
        (payload) => {
          if (exprReadsVar(payload, recParam.name)) return true;
          for (let bi = 0; bi < bindList.length; bi++) {
            const bn = bindList[bi]?.n;
            if (bn !== undefined && exprReadsVar(payload, bn)) return true;
          }
          return false;
        },
      );
    } else if (f.body.k === 'ret') {
      updates = extractCtorFieldStepUpdates(
        f.body.e,
        f.ret,
        (x, fieldIdx) => {
          if (x.k !== 'call' || x.args.length !== 1) return false;
          const pi = projs.get(x.f);
          return (
            pi !== undefined &&
            pi.adtName === adtN &&
            pi.fieldIdx === fieldIdx &&
            x.args[0]?.k === 'var' &&
            x.args[0].n === recParam.name
          );
        },
        (payload) => exprReadsVar(payload, recParam.name),
      );
    }
    if (updates !== null) {
      let hasNonId = false;
      for (let ui = 0; ui < updates.length; ui++) {
        if (updates[ui]?.k !== 'id') {
          hasNonId = true;
          break;
        }
      }
      if (hasNonId) {
        out.set(f.name, {
          fnName: f.name,
          adtName: adtN,
          def: { recIdx, params: f.params, updates },
        });
      }
    }
  }
  return out;
}

export type MatchedRecordTrmcStep = {
  readonly updates: readonly RecordFieldStepOp[];
  readonly selfArgs: readonly Expr[];
};

export function matchRecordTrmcStmt(s: Stmt, selfName: string, spec: RecordTrmcSpec): MatchedRecordTrmcStep | null {
  if (
    s.k === 'let' &&
    s.body.k === 'ret' &&
    s.e.k === 'call' &&
    s.e.f === selfName &&
    !s.e.args.some((a) => exprCalls(a, selfName))
  ) {
    const recVar = s.n;
    const updates = extractCtorFieldStepUpdates(
      s.body.e,
      spec.adt,
      (x, fieldIdx) =>
        x.k === 'call' &&
        x.args.length === 1 &&
        spec.projMap.get(x.f) === fieldIdx &&
        x.args[0]?.k === 'var' &&
        x.args[0].n === recVar,
      (payload) => exprReadsVar(payload, recVar) || exprCalls(payload, selfName),
    );
    if (updates !== null && updates.some((u) => u.k !== 'id')) {
      return { updates, selfArgs: s.e.args };
    }
    return null;
  }
  if (s.k === 'ret') {
    if (s.e.k === 'call' && s.e.f !== selfName) {
      const callArgs = s.e.args;
      const w = spec.wrappers.get(s.e.f);
      if (w !== undefined && callArgs.length === w.params.length) {
        const recArg = callArgs[w.recIdx];
        if (
          recArg !== undefined &&
          recArg.k === 'call' &&
          recArg.f === selfName &&
          !recArg.args.some((a) => exprCalls(a, selfName)) &&
          callArgs.every((a, j) => j === w.recIdx || !exprCalls(a, selfName))
        ) {
          const subst = new Map<string, Expr>();
          w.params.forEach((p, j) => {
            const arg = callArgs[j];
            if (j !== w.recIdx && arg !== undefined) subst.set(p.name, arg);
          });
          const instUpdates: RecordFieldStepOp[] = w.updates.map((u) => {
            if (u.k === 'cons') return { k: 'cons', elem: substExpr(u.elem, subst) };
            if (u.k === 'add') return { k: 'add', delta: substExpr(u.delta, subst), scalarKind: u.scalarKind };
            return u;
          });
          return { updates: instUpdates, selfArgs: recArg.args };
        }
      }
    }
    if (s.e.k === 'ctor' && spec.fields.length === 1) {
      let foundSelfArgs: readonly Expr[] | null = null;
      const updates = extractCtorFieldStepUpdates(
        s.e,
        spec.adt,
        (x, fieldIdx) => {
          if (
            x.k === 'call' &&
            x.args.length === 1 &&
            spec.projMap.get(x.f) === fieldIdx &&
            x.args[0]?.k === 'call' &&
            x.args[0].f === selfName &&
            !x.args[0].args.some((a) => exprCalls(a, selfName))
          ) {
            foundSelfArgs = x.args[0].args;
            return true;
          }
          return false;
        },
        (payload) => exprCalls(payload, selfName),
      );
      if (updates !== null && foundSelfArgs !== null && updates.some((u) => u.k !== 'id')) {
        return { updates, selfArgs: foundSelfArgs };
      }
    }
  }
  return null;
}

function tryDetectRecordTrmc(
  projs: ReadonlyMap<string, RecordProjectionInfo>,
  wrappers: ReadonlyMap<string, DetectedRecordStepWrapper>,
  f: Fn,
): RecordTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt') {
    return undefined;
  }
  const adtN = tyName(f.ret);
  const ctors = adtCtors(f.ret);
  const onlyCtor = ctors[0];
  if (ctors.length !== 1 || onlyCtor === undefined || onlyCtor.fields.length === 0) return undefined;
  if (onlyCtor.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN)) return undefined;

  const projMap = new Map<string, number>();
  for (const [fnName, info] of projs) {
    if (info.adtName === adtN) projMap.set(fnName, info.fieldIdx);
  }
  const wrapperMap = new Map<string, RecordTrmcWrapperDef>();
  for (const [fnName, w] of wrappers) {
    if (w.adtName === adtN) wrapperMap.set(fnName, w.def);
  }
  if (projMap.size === 0 && wrapperMap.size === 0) return undefined;

  const probeSpec: RecordTrmcSpec = {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields: [],
    addFields: [],
    projMap,
    wrappers: wrapperMap,
  };

  const seenListIdxs = new Set<number>();
  const seenAddIdxs = new Set<number>();
  let sawModStep = false;

  const check = (s: Stmt): boolean => {
    const step = matchRecordTrmcStmt(s, f.name, probeSpec);
    if (step !== null) {
      step.updates.forEach((u, idx) => {
        if (u.k === 'cons') seenListIdxs.add(idx);
        else if (u.k === 'add') seenAddIdxs.add(idx);
      });
      sawModStep = true;
      return true;
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret':
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        return false;
    }
  };
  if (!check(f.body) || !sawModStep || seenListIdxs.size === 0) return undefined;
  for (const idx of seenListIdxs) {
    if (seenAddIdxs.has(idx)) return undefined;
  }
  const listFields: RecordTrmcListField[] = [];
  const addFields: RecordTrmcAddField[] = [];
  onlyCtor.fields.forEach((fl, idx) => {
    if (seenListIdxs.has(idx) && fl.ty.k === 'list') {
      listFields.push({ idx, name: fl.name, elTy: fl.ty.el });
    } else if (seenAddIdxs.has(idx) && (fl.ty.k === 'nat' || fl.ty.k === 'u32')) {
      addFields.push({ idx, name: fl.name, ty: fl.ty, scalarKind: fl.ty.k });
    }
  });
  if (listFields.length !== seenListIdxs.size || addFields.length !== seenAddIdxs.size) return undefined;
  return {
    adt: f.ret,
    ctor: onlyCtor.name,
    fields: onlyCtor.fields,
    listFields,
    addFields,
    projMap,
    wrappers: wrapperMap,
  };
}

type DetectedOptionConsWrapper = {
  readonly fnName: string;
  readonly adt: AdtTy;
  readonly adtName: string;
  readonly noneCtor: string;
  readonly someCtor: string;
  readonly someFieldName: string;
  readonly elTy: Ty;
  readonly elemIdx: number;
  readonly recIdx: number;
};

function detectOptionConsWrappers(fns: ReadonlyMap<string, Fn>): Map<string, DetectedOptionConsWrapper> {
  const out = new Map<string, DetectedOptionConsWrapper>();
  for (const f of fns.values()) {
    const [p0, p1] = f.params;
    if (f.recursive || f.params.length !== 2 || p0 === undefined || p1 === undefined || f.ret.k !== 'adt') continue;
    const adtN = tyName(f.ret);
    const ctors = adtCtors(f.ret);
    if (ctors.length !== 2) continue;
    if (ctors.some((c) => c.fields.some((fl) => fl.ty.k === 'adt' && tyName(fl.ty) === adtN))) continue;
    const noneInfo = ctors.find((c) => c.fields.length === 0);
    const someInfo = ctors.find((c) => c.fields.length === 1 && c.fields[0]?.ty.k === 'list');
    const someField = someInfo?.fields[0];
    if (noneInfo === undefined || someInfo === undefined || someField === undefined || someField.ty.k !== 'list') {
      continue;
    }
    const p0IsRec = p0.ty.k === 'adt' && tyName(p0.ty) === adtN;
    const p1IsRec = p1.ty.k === 'adt' && tyName(p1.ty) === adtN;
    if (p0IsRec === p1IsRec) continue;
    const recIdx = p0IsRec ? 0 : 1;
    const elemIdx = 1 - recIdx;
    const recParam = recIdx === 0 ? p0 : p1;
    const elemParam = elemIdx === 0 ? p0 : p1;
    if (tyName(someField.ty.el) !== tyName(elemParam.ty)) continue;
    if (f.body.k !== 'match' || f.body.scrut !== recParam.name || f.body.dflt !== null || f.body.arms.length !== 2) {
      continue;
    }
    const noneArm = f.body.arms.find((a) => a.ctor === noneInfo.name);
    const someArm = f.body.arms.find((a) => a.ctor === someInfo.name);
    const listBind = someArm?.binds[0];
    if (
      noneArm?.binds.length !== 0 ||
      noneArm.body.k !== 'ret' ||
      noneArm.body.e.k !== 'ctor' ||
      noneArm.body.e.ctor !== noneInfo.name ||
      noneArm.body.e.args.length !== 0 ||
      someArm === undefined ||
      someArm.binds.length !== 1 ||
      listBind === undefined ||
      someArm.body.k !== 'ret' ||
      someArm.body.e.k !== 'ctor' ||
      someArm.body.e.ctor !== someInfo.name ||
      someArm.body.e.args.length !== 1
    ) {
      continue;
    }
    const someArg = someArm.body.e.args[0];
    if (
      someArg?.k === 'cons' &&
      someArg.h.k === 'var' &&
      someArg.h.n === elemParam.name &&
      someArg.t.k === 'var' &&
      someArg.t.n === listBind.n
    ) {
      out.set(f.name, {
        fnName: f.name,
        adt: f.ret,
        adtName: adtN,
        noneCtor: noneInfo.name,
        someCtor: someInfo.name,
        someFieldName: someField.name,
        elTy: someField.ty.el,
        elemIdx,
        recIdx,
      });
    }
  }
  return out;
}

export function matchOptionTrmcStep(
  e: Expr,
  selfName: string,
  spec: OptionTrmcSpec,
): { readonly elem: Expr; readonly selfArgs: readonly Expr[] } | null {
  if (e.k !== 'call' || e.args.length !== 2) return null;
  const w = spec.wrappers.get(e.f);
  if (w === undefined) return null;
  const elem = e.args[w.elemIdx];
  const rec = e.args[w.recIdx];
  if (
    elem === undefined ||
    rec === undefined ||
    rec.k !== 'call' ||
    rec.f !== selfName ||
    exprCalls(elem, selfName) ||
    rec.args.some((a) => exprCalls(a, selfName))
  ) {
    return null;
  }
  return { elem, selfArgs: rec.args };
}

function tryDetectOptionTrmc(
  optWrappers: ReadonlyMap<string, DetectedOptionConsWrapper>,
  f: Fn,
): OptionTrmcSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined || f.ret.k !== 'adt' || optWrappers.size === 0) {
    return undefined;
  }
  const adtN = tyName(f.ret);
  let proto: DetectedOptionConsWrapper | undefined;
  const matching = new Map<string, { readonly elemIdx: number; readonly recIdx: number }>();
  let sawStep = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return true;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name));
        }
        if (s.e.k === 'call' && s.e.args.length === 2) {
          const w = optWrappers.get(s.e.f);
          if (w === undefined || w.adtName !== adtN) return false;
          const elem = s.e.args[w.elemIdx];
          const rec = s.e.args[w.recIdx];
          if (
            elem === undefined ||
            rec === undefined ||
            rec.k !== 'call' ||
            rec.f !== f.name ||
            exprCalls(elem, f.name) ||
            rec.args.some((a) => exprCalls(a, f.name))
          ) {
            return false;
          }
          proto = w;
          matching.set(w.fnName, { elemIdx: w.elemIdx, recIdx: w.recIdx });
          sawStep = true;
          return true;
        }
        return false;
      }
    }
  };
  if (!check(f.body) || !sawStep || proto === undefined) return undefined;
  return {
    adt: proto.adt,
    noneCtor: proto.noneCtor,
    someCtor: proto.someCtor,
    someFieldName: proto.someFieldName,
    elTy: proto.elTy,
    wrappers: matching,
  };
}

export function matchRightFoldStep(
  e: Expr,
  selfName: string,
  spec: RightFoldSpec,
): { readonly capturedExprs: readonly Expr[]; readonly selfArgs: readonly Expr[] } | null {
  if (spec.k === 'call') {
    if (e.k !== 'call' || e.f !== spec.stepFn || e.args.length !== spec.totalArity) return null;
    const rec = e.args[spec.recIdx];
    if (rec === undefined || rec.k !== 'call' || rec.f !== selfName || rec.args.some((a) => exprCalls(a, selfName))) {
      return null;
    }
    const capturedExprs: Expr[] = [];
    for (const c of spec.captured) {
      const arg = e.args[c.argIdx];
      if (arg === undefined || exprCalls(arg, selfName)) return null;
      capturedExprs.push(arg);
    }
    return { capturedExprs, selfArgs: rec.args };
  }
  if (e.k !== spec.binKind || e.op !== spec.op) return null;
  const rec = spec.recIdx === 0 ? e.a : e.b;
  const other = spec.recIdx === 0 ? e.b : e.a;
  if (
    rec.k !== 'call' ||
    rec.f !== selfName ||
    rec.args.some((a) => exprCalls(a, selfName)) ||
    exprCalls(other, selfName)
  ) {
    return null;
  }
  return { capturedExprs: [other], selfArgs: rec.args };
}

function tryDetectRightFold(fnsMap: ReadonlyMap<string, Fn>, f: Fn): RightFoldSpec | undefined {
  if (!f.recursive || f.tailRecursive || f.params[0] === undefined) return undefined;
  let proto: RightFoldSpec | undefined;
  let sawStep = false;
  const sameSpec = (a: RightFoldSpec, b: RightFoldSpec): boolean => {
    if (a.k !== b.k) return false;
    if (a.k === 'call' && b.k === 'call') {
      return a.stepFn === b.stepFn && a.totalArity === b.totalArity && a.recIdx === b.recIdx;
    }
    if (a.k === 'bin' && b.k === 'bin') {
      return a.binKind === b.binKind && a.op === b.op && a.recIdx === b.recIdx;
    }
    return false;
  };
  const check = (s: Stmt): number => {
    switch (s.k) {
      case 'unreachable':
        return 1;
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body) === 1 ? 1 : 0;
      case 'match':
        return s.arms.every((a) => check(a.body) === 1) && (s.dflt === null || check(s.dflt) === 1) ? 1 : 0;
      case 'ret': {
        if (!exprCalls(s.e, f.name)) return 1;
        if (s.e.k === 'call' && s.e.f === f.name) {
          return !s.e.args.some((a) => exprCalls(a, f.name)) ? 1 : 0;
        }
        if (s.e.k === 'call' && s.e.f !== f.name) {
          const helper = fnsMap.get(s.e.f);
          if (
            helper === undefined ||
            helper.params.length < 2 ||
            helper.params.length !== s.e.args.length ||
            !sameTy(helper.ret, f.ret)
          ) {
            return 0;
          }
          let recIdx = -1;
          for (let i = 0; i < s.e.args.length; i++) {
            const arg = s.e.args[i];
            if (arg !== undefined && exprCalls(arg, f.name)) {
              if (recIdx !== -1) return 0;
              recIdx = i;
            }
          }
          if (recIdx < 0) return 0;
          const recArg = s.e.args[recIdx];
          const recParam = helper.params[recIdx];
          if (
            recArg === undefined ||
            recParam === undefined ||
            !sameTy(recParam.ty, f.ret) ||
            recArg.k !== 'call' ||
            recArg.f !== f.name ||
            recArg.args.some((a) => exprCalls(a, f.name))
          ) {
            return 0;
          }
          const captured: RightFoldCapturedArg[] = [];
          for (let i = 0; i < helper.params.length; i++) {
            if (i === recIdx) continue;
            const hp = helper.params[i];
            if (hp === undefined) return 0;
            captured.push({ argIdx: i, ty: hp.ty });
          }
          const cand: RightFoldSpec = {
            k: 'call',
            stepFn: s.e.f,
            totalArity: helper.params.length,
            recIdx,
            captured,
          };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          sawStep = true;
          return 1;
        }
        if ((s.e.k === 'natbin' && f.ret.k === 'nat') || (s.e.k === 'u32bin' && f.ret.k === 'u32')) {
          const aCalls = exprCalls(s.e.a, f.name);
          const bCalls = exprCalls(s.e.b, f.name);
          if (aCalls === bCalls) return 0;
          const recIdx: 0 | 1 = aCalls ? 0 : 1;
          const rec = aCalls ? s.e.a : s.e.b;
          if (rec.k !== 'call' || rec.f !== f.name || rec.args.some((a) => exprCalls(a, f.name))) return 0;
          const cand: RightFoldSpec =
            s.e.k === 'natbin'
              ? { k: 'bin', binKind: 'natbin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: NAT }] }
              : { k: 'bin', binKind: 'u32bin', op: s.e.op, recIdx, captured: [{ argIdx: 1 - recIdx, ty: U32 }] };
          if (proto !== undefined && !sameSpec(proto, cand)) return 0;
          proto = cand;
          sawStep = true;
          return 1;
        }
        return 0;
      }
    }
  };
  if (check(f.body) !== 1 || !sawStep || proto === undefined) return undefined;
  return proto;
}

export function lower(order: readonly Fn[]): Fn[] {
  const fns = new Map(order.map((f) => [f.name, f]));
  let cur = order.map((f) => lowerNatRelation(fns, f));
  {
    const earlyMuxMap = new Map(cur.map((f) => [f.name, f]));
    const earlyRecordProjs = detectRecordProjections(earlyMuxMap);
    cur = cur.map((f) => inlineLazyBoolMuxCalls(earlyMuxMap, earlyRecordProjs, f));
  }
  cur = cur.map(lowerListOp);
  for (let pass = 0; pass < 3; pass++) {
    const map = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => lowerNatRelation(map, lowerNatOp(map, f)));
    const primMap = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) => simplifyCanonicalFn(simplifyLinearNatFn(inlineTrivialPrimCalls(primMap, f)), primMap));
  }
  const preMuxMap = new Map(cur.map((f) => [f.name, f]));
  const preRecordProjs = detectRecordProjections(preMuxMap);
  cur = cur.map((f) => inlineLazyBoolMuxCalls(preMuxMap, preRecordProjs, f));
  cur = inlineSingleUseTailHelpers(cur);
  {
    const postInlineMap = new Map(cur.map((f) => [f.name, f]));
    cur = cur.map((f) =>
      simplifyCanonicalFn(simplifyLinearNatFn(inlineTrivialPrimCalls(postInlineMap, f)), postInlineMap),
    );
  }
  const diffListMap = new Map(cur.map((f) => [f.name, f]));
  const diffHelpers = detectDiffListPrefixHelpers(diffListMap);
  cur = cur.map((f) => simplifyCanonicalFn(inlineDiffListTailCallsForTrma(diffHelpers, f), diffListMap));
  const lowered = new Map(cur.map((f) => [f.name, f]));
  const bumpHelpers = detectAdtScalarBumpHelpers(lowered);
  const recProjs = detectRecordProjections(lowered);
  const recStepWrappers = detectRecordStepWrappers(lowered, recProjs);
  const optConsWrappers = detectOptionConsWrappers(lowered);
  const recAdts = computeProgramRecursiveAdts(cur);
  let sharedAndHoisted = cur;
  for (let shPass = 0; shPass < 2; shPass++) {
    const passMap = new Map(sharedAndHoisted.map((f) => [f.name, f]));
    sharedAndHoisted = sharedAndHoisted.map((f) =>
      hoistSingleCtorRecordMatches(passMap, recAdts, shareCalls(passMap, f)),
    );
  }
  const postHoistMap = new Map(sharedAndHoisted.map((f) => [f.name, f]));
  return sharedAndHoisted.map((f) => {
    const withTco = { ...f, tailRecursive: isSelfTailRecursive(f) };
    const promotedAdd = tryPromoteAdditiveTailRec(withTco);
    const promotedScalar = tryPromoteAssociativeMonoidTailRec(postHoistMap, promotedAdd);
    const promoted = tryPromoteAdtAdditiveTailRec(bumpHelpers, promotedScalar);
    if (isSelfTrmc(promoted)) return { ...promoted, trmc: true };
    const recTrmc = tryDetectRecordTrmc(recProjs, recStepWrappers, promoted);
    if (recTrmc !== undefined) return { ...promoted, recordTrmc: recTrmc };
    const optTrmc = tryDetectOptionTrmc(optConsWrappers, promoted);
    if (optTrmc !== undefined) return { ...promoted, optionTrmc: optTrmc };
    const rf = tryDetectRightFold(postHoistMap, promoted);
    if (rf !== undefined) return { ...promoted, rightFold: rf };
    return promoted.recursive ? hoistSingleCtorRecordMatches(postHoistMap, recAdts, promoted, true) : promoted;
  });
}

// ---- corpus: values enumerated from the law parameter types --------------------

export function collectMutatedLoopParams(f: Fn): Set<string> {
  const mutated = new Set<string>();
  const tcoParams = f.tailRecursive && f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
  const noteSelfArgs = (args: readonly Expr[]): void => {
    args.forEach((a, i) => {
      const p = tcoParams[i];
      if (p !== undefined && !(a.k === 'var' && a.n === p.name)) {
        mutated.add(p.name);
      }
    });
  };
  const walk = (s: Stmt): void => {
    if (f.recordTrmc !== undefined) {
      const recStep = matchRecordTrmcStmt(s, f.name, f.recordTrmc);
      if (recStep !== null) {
        noteSelfArgs(recStep.selfArgs);
        return;
      }
    }
    switch (s.k) {
      case 'unreachable':
        return;
      case 'let':
        walk(s.body);
        return;
      case 'match':
        for (const a of s.arms) walk(a.body);
        if (s.dflt !== null) walk(s.dflt);
        return;
      case 'ret': {
        if (
          (f.tailRecursive ||
            f.trmc === true ||
            f.recordTrmc !== undefined ||
            f.optionTrmc !== undefined ||
            f.rightFold !== undefined) &&
          s.e.k === 'call' &&
          s.e.f === f.name
        ) {
          noteSelfArgs(s.e.args);
          return;
        }
        if (f.trmc === true && f.ret.k === 'list') {
          if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === f.name) {
            noteSelfArgs(s.e.t.args);
            return;
          }
          if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === f.name) {
            noteSelfArgs(s.e.b.args);
            return;
          }
        }
        if (f.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, f.name, f.optionTrmc);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
        if (f.rightFold !== undefined) {
          const step = matchRightFoldStep(s.e, f.name, f.rightFold);
          if (step !== null) {
            noteSelfArgs(step.selfArgs);
            return;
          }
        }
      }
    }
  };
  walk(f.body);
  return mutated;
}

export function runtimeCallsOfFn(fnItem: Fn, supportsExtendedTrmc: boolean): Set<string> {
  if (
    !supportsExtendedTrmc ||
    (fnItem.recordTrmc === undefined && fnItem.optionTrmc === undefined && fnItem.rightFold === undefined)
  ) {
    return new Set(calls(fnItem.body));
  }
  const acc = new Set<string>();
  const walkE = (e: Expr): void => {
    if (e.k === 'call') acc.add(e.f);
    for (const ch of children(e)) walkE(ch);
  };
  const walkS = (st: Stmt): void => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(st, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons') walkE(u.elem);
          else if (u.k === 'add') walkE(u.delta);
        }
        for (const arg of step.selfArgs) walkE(arg);
        return;
      }
    }
    if (st.k === 'ret') {
      if (fnItem.optionTrmc !== undefined) {
        const step = matchOptionTrmcStep(st.e, fnItem.name, fnItem.optionTrmc);
        if (step !== null) {
          walkE(step.elem);
          for (const arg of step.selfArgs) walkE(arg);
          return;
        }
      }
      if (fnItem.rightFold !== undefined) {
        const step = matchRightFoldStep(st.e, fnItem.name, fnItem.rightFold);
        if (step !== null) {
          if (fnItem.rightFold.k === 'call') acc.add(fnItem.rightFold.stepFn);
          for (const ce of step.capturedExprs) walkE(ce);
          for (const arg of step.selfArgs) walkE(arg);
          return;
        }
      }
      walkE(st.e);
    } else if (st.k === 'let') {
      walkE(st.e);
      walkS(st.body);
    } else if (st.k === 'match') {
      for (const a of st.arms) walkS(a.body);
      if (st.dflt !== null) walkS(st.dflt);
    }
  };
  walkS(fnItem.body);
  return acc;
}

export function pruneLiveLoweredFns(
  lowered: readonly Fn[],
  seedNames: Iterable<string>,
  supportsExtendedTrmc: boolean,
): Fn[] {
  const byName = new Map(lowered.map((f) => [f.name, f]));
  const reachable = new Set<string>();
  const q: string[] = [];
  for (const s of seedNames) {
    if (byName.has(s) && !reachable.has(s)) {
      reachable.add(s);
      q.push(s);
    }
  }
  while (q.length > 0) {
    const k = q.pop();
    if (k === undefined) continue;
    const f = byName.get(k);
    if (f === undefined) continue;
    for (const callee of runtimeCallsOfFn(f, supportsExtendedTrmc)) {
      if (!reachable.has(callee) && byName.has(callee)) {
        reachable.add(callee);
        q.push(callee);
      }
    }
  }
  return lowered.filter((f) => reachable.has(f.name));
}
