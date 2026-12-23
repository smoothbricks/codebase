// Pure scalar helper inlining, ternary operand hoisting, and path-sensitive NoThrow fixed-point analysis.
import { simplifyLinearNatExpr } from '../canonical-superopt.js';
import { adtCtors } from '../frontend.js';
import {
  analyzeAdtMatchCollapse,
  children,
  countRawVarUsesExpr,
  type Expr,
  type Fn,
  MAX_SAFE_NAT,
  NAT,
  type Stmt,
  stmtReadsVar,
  substExpr,
  type Ty,
  tyName,
  U32,
  withChildren,
} from '../ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../loop-superopt.js';
import {
  expandStsInlineCall,
  exprReadsVarName,
  isStsCheapAtom,
  refineStsBoundsForCond,
  refineStsBoundsForNatMatch,
  stsNatMaxBound,
} from './range-bounds.js';
import type { StsCondInlineRule, StsExprInlineRule, StsNatRepr } from './types-and-helpers.js';

export function isPureStsArithExpr(e: Expr): boolean {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
      return true;
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
      return isPureStsArithExpr(e.a) && isPureStsArithExpr(e.b);
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return isPureStsArithExpr(e.a);
    default:
      return false;
  }
}

export function inlineStsPureScalarFns(fns: readonly Fn[]): Fn[] {
  let cur = [...fns];
  const rfStepFns = new Set<string>();
  for (const f of cur) {
    if (f.rightFold?.k === 'call') rfStepFns.add(f.rightFold.stepFn);
  }
  for (let pass = 0; pass < 3; pass++) {
    const rules = new Map<string, StsExprInlineRule>();
    for (const f of cur) {
      if (f.recursive || rfStepFns.has(f.name)) continue;
      if (f.ret.k !== 'nat' && f.ret.k !== 'u32') continue;
      if (f.params.some((p) => p.ty.k !== 'nat' && p.ty.k !== 'u32' && p.ty.k !== 'bool')) continue;
      if (f.body.k === 'ret' && isPureStsArithExpr(f.body.e)) {
        rules.set(f.name, { params: f.params, bodyExpr: f.body.e });
      }
    }
    if (rules.size === 0) break;
    const expandExpr = (e: Expr): Expr => {
      const stepped = withChildren(e, expandExpr);
      if (stepped.k !== 'call') return stepped;
      const rule = rules.get(stepped.f);
      if (rule === undefined || rule.params.length !== stepped.args.length) return stepped;
      const safe = rule.params.every((p, idx) => {
        const arg = stepped.args[idx];
        return countRawVarUsesExpr(rule.bodyExpr, p.name) <= 1 || (arg !== undefined && isStsCheapAtom(arg));
      });
      if (!safe) return stepped;
      const subst = new Map<string, Expr>();
      rule.params.forEach((p, idx) => {
        const arg = stepped.args[idx];
        if (arg !== undefined) subst.set(p.name, arg);
      });
      return simplifyLinearNatExpr(substExpr(rule.bodyExpr, subst));
    };
    const expandStmt = (s: Stmt): Stmt => {
      switch (s.k) {
        case 'ret':
          return { k: 'ret', e: simplifyLinearNatExpr(expandExpr(s.e)) };
        case 'let':
          return { ...s, e: simplifyLinearNatExpr(expandExpr(s.e)), body: expandStmt(s.body) };
        case 'unreachable':
          return s;
        case 'match':
          return {
            ...s,
            arms: s.arms.map((a) => ({ ...a, body: expandStmt(a.body) })),
            dflt: s.dflt !== null ? expandStmt(s.dflt) : null,
          };
      }
    };
    cur = cur.map((f) => ({ ...f, body: expandStmt(f.body) }));
  }
  return cur;
}

export function hoistStsTernaryOperands(f: Fn, condRules: ReadonlyMap<string, StsCondInlineRule>): Fn {
  let tempIdx = 0;
  const hoistInStrictExpr = (e: Expr, lets: { n: string; ty: Ty; e: Expr }[]): Expr => {
    if (e.k === 'call' && condRules.has(e.f)) {
      return e;
    }
    const stepped = withChildren(e, (ch) => hoistInStrictExpr(ch, lets));
    const isNatTernary =
      stepped.k === 'natbin' && (stepped.op === 'min' || stepped.op === 'max' || stepped.op === 'sub');
    const isU32Ternary = stepped.k === 'u32bin' && (stepped.op === 'min' || stepped.op === 'max');
    if (!isNatTernary && !isU32Ternary) return stepped;
    const elemTy: Ty = isU32Ternary ? U32 : NAT;
    let lhs = stepped.a;
    let rhs = stepped.b;
    if (!isStsCheapAtom(lhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: lhs });
      lhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    if (!isStsCheapAtom(rhs)) {
      const tmpName = `__v${tempIdx++}`;
      lets.push({ n: tmpName, ty: elemTy, e: rhs });
      rhs = { k: 'var', n: tmpName, ty: elemTy };
    }
    return { ...stepped, a: lhs, b: rhs };
  };
  const wrapLets = (lets: readonly { n: string; ty: Ty; e: Expr }[], tail: Stmt): Stmt =>
    lets.reduceRight<Stmt>((acc, b) => ({ k: 'let', n: b.n, ty: b.ty, e: b.e, body: acc }), tail);
  const walkStmt = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'ret': {
        if (f.tailRecursive && s.e.k === 'call' && s.e.f === f.name) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const args = s.e.args.map((a) => hoistInStrictExpr(a, lets));
          return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
        }
        if (f.rightFold !== undefined && matchRightFoldStep(s.e, f.name, f.rightFold) !== null) {
          const lets: { n: string; ty: Ty; e: Expr }[] = [];
          const rfRecIdx = f.rightFold.recIdx;
          if (s.e.k === 'call') {
            const args = s.e.args.map((a, idx) =>
              idx === rfRecIdx && a.k === 'call'
                ? { ...a, args: a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(a, lets),
            );
            return wrapLets(lets, { k: 'ret', e: { ...s.e, args } });
          }
          if (s.e.k === 'natbin' || s.e.k === 'u32bin') {
            const a =
              rfRecIdx === 0 && s.e.a.k === 'call'
                ? { ...s.e.a, args: s.e.a.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.a, lets);
            const b =
              rfRecIdx === 1 && s.e.b.k === 'call'
                ? { ...s.e.b, args: s.e.b.args.map((sa) => hoistInStrictExpr(sa, lets)) }
                : hoistInStrictExpr(s.e.b, lets);
            return wrapLets(lets, { k: 'ret', e: { ...s.e, a, b } });
          }
        }
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const bodyExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { k: 'ret', e: bodyExpr });
      }
      case 'let': {
        const lets: { n: string; ty: Ty; e: Expr }[] = [];
        const initExpr = hoistInStrictExpr(s.e, lets);
        return wrapLets(lets, { ...s, e: initExpr, body: walkStmt(s.body) });
      }
      case 'unreachable':
        return s;
      case 'match':
        return {
          ...s,
          arms: s.arms.map((a) => ({ ...a, body: walkStmt(a.body) })),
          dflt: s.dflt !== null ? walkStmt(s.dflt) : null,
        };
    }
  };
  return { ...f, body: walkStmt(f.body) };
}

export function initialFnVarBounds(f: Fn): Map<string, number> {
  const bounds = new Map<string, number>();
  for (const param of f.params) {
    if (param.ty.k === 'u32') bounds.set(param.name, 0xffffffff);
    else if (param.ty.k === 'nat') bounds.set(param.name, MAX_SAFE_NAT);
  }
  return bounds;
}

function isStsMatchExhaustive(
  s: Stmt & { readonly k: 'match' },
  nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>,
): boolean {
  const covered = new Set(s.arms.map((a) => a.ctor));
  switch (s.ty.k) {
    case 'nat':
      return s.dflt !== null || (covered.has('Zero') && covered.has('Succ'));
    case 'bool':
      return s.dflt !== null || (covered.has('True') && covered.has('False'));
    case 'list':
      return s.dflt !== null || (covered.has('Nil') && covered.has('Con'));
    case 'adt': {
      const ctors = adtCtors(s.ty);
      if (ctors[0] === undefined) return false;
      if (!nullaryAdts.has(tyName(s.ty)) && ctors.length >= 3) {
        // Check if multi-arm default collapse or explicit dflt re-passes narrowed sub-union scrutinee
        const collapse = analyzeAdtMatchCollapse(s, ctors);
        if (collapse !== null && stmtReadsVar(collapse.majorityStmt, s.scrut)) return false;
        if (
          collapse === null &&
          s.dflt !== null &&
          ctors.filter((c) => !covered.has(c.name)).length >= 2 &&
          stmtReadsVar(s.dflt, s.scrut)
        ) {
          return false;
        }
      }
      return s.dflt !== null || ctors.every((c) => covered.has(c.name));
    }
    case 'u32':
      return false;
  }
}

export function computeNoThrowFns(
  fns: readonly Fn[],
  natRepr: StsNatRepr,
  nullaryAdts: ReadonlyMap<string, ReadonlyMap<string, number>>,
  condRules: ReadonlyMap<string, StsCondInlineRule>,
  inlineBoolCalls?: ReadonlySet<string>,
  fnReturnBounds?: ReadonlyMap<string, number>,
): Set<string> {
  const noThrow = new Set<string>();
  const mayThrowExpr = (e: Expr, current: ReadonlySet<string>, varBounds: ReadonlyMap<string, number>): boolean => {
    const exp = expandStsInlineCall(e, condRules);
    if (exp !== null) {
      if (mayThrowExpr(exp.cond, current, varBounds)) return true;
      const tBounds = refineStsBoundsForCond(exp.cond, true, varBounds, condRules, fnReturnBounds);
      const fBounds = refineStsBoundsForCond(exp.cond, false, varBounds, condRules, fnReturnBounds);
      return mayThrowExpr(exp.trueExpr, current, tBounds) || mayThrowExpr(exp.falseExpr, current, fBounds);
    }
    switch (e.k) {
      case 'natbin':
        if (
          natRepr !== 'u32' &&
          (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom') &&
          stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'natun':
        if (
          natRepr !== 'u32' &&
          (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra') &&
          stsNatMaxBound(e, varBounds, condRules, fnReturnBounds) > MAX_SAFE_NAT
        ) {
          return true;
        }
        return mayThrowExpr(e.a, current, varBounds);
      case 'append':
        return mayThrowExpr(e.a, current, varBounds) || mayThrowExpr(e.b, current, varBounds);
      case 'call':
        if (!current.has(e.f) && !(inlineBoolCalls?.has(e.f) === true)) return true;
        return e.args.some((a) => mayThrowExpr(a, current, varBounds));
      default:
        return children(e).some((c) => mayThrowExpr(c, current, varBounds));
    }
  };
  const mayThrowStmt = (
    s: Stmt,
    current: ReadonlySet<string>,
    fnItem: Fn,
    isLoop: boolean,
    varBounds: ReadonlyMap<string, number>,
    boolCondEnv: ReadonlyMap<string, Expr>,
  ): boolean => {
    if (fnItem.recordTrmc !== undefined) {
      const step = matchRecordTrmcStmt(s, fnItem.name, fnItem.recordTrmc);
      if (step !== null) {
        for (const u of step.updates) {
          if (u.k === 'cons' && mayThrowExpr(u.elem, current, varBounds)) return true;
          if (u.k === 'add') {
            if (u.scalarKind === 'nat' && natRepr !== 'u32') return true;
            if (mayThrowExpr(u.delta, current, varBounds)) return true;
          }
        }
        return step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds));
      }
    }
    switch (s.k) {
      case 'unreachable':
        return true;
      case 'ret': {
        if (isLoop && s.e.k === 'call' && s.e.f === fnItem.name) {
          return s.e.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === fnItem.name) {
          return mayThrowExpr(s.e.h, current, varBounds) || s.e.t.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.trmc === true && s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === fnItem.name) {
          return mayThrowExpr(s.e.a, current, varBounds) || s.e.b.args.some((a) => mayThrowExpr(a, current, varBounds));
        }
        if (fnItem.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(s.e, fnItem.name, fnItem.optionTrmc);
          if (step !== null) {
            return (
              mayThrowExpr(step.elem, current, varBounds) ||
              step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds))
            );
          }
        }
        if (fnItem.rightFold !== undefined) {
          const step = matchRightFoldStep(s.e, fnItem.name, fnItem.rightFold);
          if (step !== null) {
            return (
              step.capturedExprs.some((ce) => mayThrowExpr(ce, current, varBounds)) ||
              step.selfArgs.some((a) => mayThrowExpr(a, current, varBounds))
            );
          }
        }
        if (
          fnItem.recordTrmc !== undefined &&
          natRepr !== 'u32' &&
          fnItem.recordTrmc.addFields.some((af) => af.scalarKind === 'nat')
        ) {
          return true;
        }
        return mayThrowExpr(s.e, current, varBounds);
      }
      case 'let': {
        if (mayThrowExpr(s.e, current, varBounds)) return true;
        const nextBounds = new Map(varBounds);
        if (s.ty.k === 'u32') nextBounds.set(s.n, 0xffffffff);
        else if (s.ty.k === 'nat') {
          nextBounds.set(s.n, Math.min(MAX_SAFE_NAT, stsNatMaxBound(s.e, varBounds, condRules, fnReturnBounds)));
        } else {
          nextBounds.delete(s.n);
        }
        const nextCondEnv = new Map<string, Expr>();
        for (const [k, expr] of boolCondEnv) {
          if (k !== s.n && !exprReadsVarName(expr, s.n)) {
            nextCondEnv.set(k, expr);
          }
        }
        if (s.ty.k === 'bool') {
          nextCondEnv.set(s.n, s.e);
        }
        return mayThrowStmt(s.body, current, fnItem, isLoop, nextBounds, nextCondEnv);
      }
      case 'match': {
        if (!isStsMatchExhaustive(s, nullaryAdts)) return true;
        if (s.ty.k === 'bool') {
          const condExpr = boolCondEnv.get(s.scrut);
          const tBounds =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, true, varBounds, condRules, fnReturnBounds)
              : varBounds;
          const fBounds =
            condExpr !== undefined
              ? refineStsBoundsForCond(condExpr, false, varBounds, condRules, fnReturnBounds)
              : varBounds;
          for (const a of s.arms) {
            const armBounds = a.ctor === 'True' ? tBounds : a.ctor === 'False' ? fBounds : varBounds;
            if (mayThrowStmt(a.body, current, fnItem, isLoop, armBounds, boolCondEnv)) return true;
          }
          if (s.dflt !== null) {
            const hasTrue = s.arms.some((a) => a.ctor === 'True');
            const hasFalse = s.arms.some((a) => a.ctor === 'False');
            const dfltBounds = !hasTrue && hasFalse ? tBounds : hasTrue && !hasFalse ? fBounds : varBounds;
            if (mayThrowStmt(s.dflt, current, fnItem, isLoop, dfltBounds, boolCondEnv)) return true;
          }
          return false;
        }
        if (s.ty.k === 'nat') {
          for (const a of s.arms) {
            const armBounds =
              a.ctor === 'Zero'
                ? refineStsBoundsForNatMatch(s.scrut, undefined, 'Zero', varBounds)
                : a.ctor === 'Succ'
                  ? refineStsBoundsForNatMatch(s.scrut, a.binds[0]?.n, 'Succ', varBounds)
                  : varBounds;
            if (mayThrowStmt(a.body, current, fnItem, isLoop, armBounds, boolCondEnv)) return true;
          }
          if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds, boolCondEnv)) return true;
          return false;
        }
        for (const a of s.arms) {
          if (mayThrowStmt(a.body, current, fnItem, isLoop, varBounds, boolCondEnv)) return true;
        }
        if (s.dflt !== null && mayThrowStmt(s.dflt, current, fnItem, isLoop, varBounds, boolCondEnv)) return true;
        return false;
      }
    }
  };
  const emptyCondEnv = new Map<string, Expr>();
  let changed = true;
  while (changed) {
    changed = false;
    for (const f of fns) {
      if (noThrow.has(f.name)) continue;
      const isLoop =
        f.tailRecursive ||
        f.trmc === true ||
        f.recordTrmc !== undefined ||
        f.optionTrmc !== undefined ||
        f.rightFold !== undefined;
      if (f.recursive && !isLoop) continue;
      if (f.rightFold !== undefined) {
        if (f.rightFold.k === 'call' && !noThrow.has(f.rightFold.stepFn)) continue;
        if (
          f.rightFold.k === 'bin' &&
          f.rightFold.binKind === 'natbin' &&
          natRepr !== 'u32' &&
          (f.rightFold.op === 'add' ||
            f.rightFold.op === 'mul' ||
            f.rightFold.op === 'shl' ||
            f.rightFold.op === 'pow' ||
            f.rightFold.op === 'geom')
        ) {
          continue;
        }
      }
      if (!mayThrowStmt(f.body, noThrow, f, isLoop, initialFnVarBounds(f), emptyCondEnv)) {
        noThrow.add(f.name);
        changed = true;
      }
    }
  }
  return noThrow;
}
