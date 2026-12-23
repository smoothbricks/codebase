// Pure scalar helper inlining and strict ternary operand hoisting for STS/TS modules.
import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import { simplifyLinearNatExpr } from '../canonical-superopt.js';
import {
  countRawVarUsesExpr,
  type Expr,
  type Fn,
  NAT,
  type Stmt,
  substExpr,
  type Ty,
  U32,
  withChildren,
} from '../ir.js';
import { matchRightFoldStep } from '../loop-superopt.js';
import { isStsCheapAtom } from './range-bounds.js';
import type { StsCondInlineRule, StsExprInlineRule } from './types-and-helpers.js';

/** @checkfree */
export function isPureStsArithExpr(e: Expr): NoThrow<CheckFree<Steady<boolean>>> {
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

/** @checkfree */
export function inlineStsPureScalarFns(fns: readonly Fn[]): CheckFree<Fn[]> {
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

/** @checkfree */
export function hoistStsTernaryOperands(f: Fn, condRules: ReadonlyMap<string, StsCondInlineRule>): CheckFree<Fn> {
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
