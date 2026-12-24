// Relational condRule min/max collapse, dominated scalar CSE keys, and eager TCO/Record-TRMC self-step CSE for STS/TS.
import { children, type Expr, NAT, type TcoCtx, U32 } from '../../../phases/ir.js';
import {
  evalStaticStsCond,
  expandStsInlineCall,
  type StsEmitCtx,
  stsExprMayThrow,
  stsExprProvenGe,
  stsTy,
} from '../../../phases/sts-analysis.js';
import { tryCollapseStsBitImplication, tryCollapseStsContiguousEqChain } from '../u32-expr.js';

export function resolveStsCopyVar(name: string, ctx: StsEmitCtx): string {
  return ctx.varCopyMap?.get(name) ?? name;
}

export function collapseStsRelationalExpr(e: Expr, ctx: StsEmitCtx): Expr {
  if (e.k === 'call') {
    const exp = expandStsInlineCall(e, ctx.condRules);
    if (exp !== null) {
      const st = evalStaticStsCond(exp.cond, ctx);
      if (st === true) return collapseStsRelationalExpr(exp.trueExpr, ctx);
      if (st === false) return collapseStsRelationalExpr(exp.falseExpr, ctx);
      if (exp.cond.k === 'cmp') {
        const { op, a, b } = exp.cond;
        const sameAtom = (x: Expr, y: Expr): boolean =>
          (x.k === 'var' && y.k === 'var' && resolveStsCopyVar(x.n, ctx) === resolveStsCopyVar(y.n, ctx)) ||
          (x.k === 'nat' && y.k === 'nat' && x.v === y.v) ||
          (x.k === 'u32' && y.k === 'u32' && x.v >>> 0 === y.v >>> 0);
        const isMin =
          ((op === '<' || op === '<=') && sameAtom(a, exp.trueExpr) && sameAtom(b, exp.falseExpr)) ||
          ((op === '>' || op === '>=') && sameAtom(b, exp.trueExpr) && sameAtom(a, exp.falseExpr));
        const isMax =
          ((op === '>' || op === '>=') && sameAtom(a, exp.trueExpr) && sameAtom(b, exp.falseExpr)) ||
          ((op === '<' || op === '<=') && sameAtom(b, exp.trueExpr) && sameAtom(a, exp.falseExpr));
        if (isMin) {
          if (stsExprProvenGe(exp.falseExpr, exp.trueExpr, ctx) && !stsExprMayThrow(exp.falseExpr, ctx)) {
            return exp.trueExpr;
          }
          if (stsExprProvenGe(exp.trueExpr, exp.falseExpr, ctx) && !stsExprMayThrow(exp.trueExpr, ctx)) {
            return exp.falseExpr;
          }
        } else if (isMax) {
          if (stsExprProvenGe(exp.trueExpr, exp.falseExpr, ctx) && !stsExprMayThrow(exp.falseExpr, ctx)) {
            return exp.trueExpr;
          }
          if (stsExprProvenGe(exp.falseExpr, exp.trueExpr, ctx) && !stsExprMayThrow(exp.trueExpr, ctx)) {
            return exp.falseExpr;
          }
        }
      }
    }
  } else if ((e.k === 'natbin' || e.k === 'u32bin') && e.op === 'min') {
    if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.b, ctx)) return e.a;
    if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.a, ctx)) return e.b;
  } else if ((e.k === 'natbin' || e.k === 'u32bin') && e.op === 'max') {
    if (stsExprProvenGe(e.a, e.b, ctx) && !stsExprMayThrow(e.b, ctx)) return e.a;
    if (stsExprProvenGe(e.b, e.a, ctx) && !stsExprMayThrow(e.a, ctx)) return e.b;
  }
  return e;
}

export function stsScalarCseKeyAndDeps(
  e: Expr,
  ctx: StsEmitCtx,
): { readonly key: string; readonly deps: Set<string> } | null {
  const deps = new Set<string>();
  const enc = (x: Expr): string | null => {
    switch (x.k) {
      case 'var': {
        const r = resolveStsCopyVar(x.n, ctx);
        deps.add(r);
        return `v:${r}`;
      }
      case 'nat':
        return `n:${ctx.natRepr === 'u32' ? x.v >>> 0 : x.v}`;
      case 'u32':
        return `u:${x.v >>> 0}`;
      case 'bool':
        return `b:${x.v}`;
      case 'booltonat': {
        const a = enc(x.a);
        return a === null ? null : `b2n(${a})`;
      }
      case 'natun':
      case 'u32un':
      case 'u32tonat': {
        const a = enc(x.a);
        return a === null ? null : `${x.k}:${x.op}(${a})`;
      }
      case 'u32fromnat': {
        const a = enc(x.a);
        return a === null ? null : `u32fn(${a})`;
      }
      case 'natbin':
      case 'u32bin':
      case 'u32shift': {
        const a = enc(x.a);
        const b = enc(x.b);
        return a === null || b === null ? null : `${x.k}:${x.op}(${a},${b})`;
      }
      case 'cmp': {
        const a = enc(x.a);
        const b = enc(x.b);
        return a === null || b === null ? null : `cmp:${x.ty}:${x.op}(${a},${b})`;
      }
      case 'call': {
        if (
          ctx.condRules.has(x.f) ||
          ctx.tagPredRules?.has(x.f) === true ||
          ctx.nullaryEqRules?.has(x.f) === true ||
          ctx.constReplicateRules?.has(x.f) === true
        ) {
          return null;
        }
        const parts: string[] = [];
        for (const arg of x.args) {
          const k = enc(arg);
          if (k === null) return null;
          parts.push(k);
        }
        return `call:${x.f}(${parts.join(',')})`;
      }
      default:
        return null;
    }
  };
  if (e.k === 'var' || e.k === 'nat' || e.k === 'u32' || e.k === 'bool') return null;
  const key = enc(e);
  return key === null ? null : { key, deps };
}

export function killVarInStsCseMap(
  base: StsEmitCtx['cseExprToVar'],
  varName: string,
): Map<string, { readonly varName: string; readonly deps: ReadonlySet<string> }> {
  const next = new Map<string, { readonly varName: string; readonly deps: ReadonlySet<string> }>();
  if (base === undefined) return next;
  for (const [k, entry] of base) {
    if (entry.varName !== varName && !entry.deps.has(varName)) next.set(k, entry);
  }
  return next;
}

export function hoistEagerSelfStepCse(
  args: readonly Expr[],
  tco: TcoCtx,
  ind: string,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): { readonly prelude: string; readonly rewrittenArgs: readonly Expr[] } {
  const counts = new Map<string, { count: number; expr: Expr; isU32: boolean }>();
  const isEagerCall = (f: string): boolean =>
    !ctx.condRules.has(f) &&
    ctx.tagPredRules?.has(f) !== true &&
    ctx.nullaryEqRules?.has(f) !== true &&
    ctx.constReplicateRules?.has(f) !== true;

  const visitEager = (e: Expr): void => {
    const info = stsScalarCseKeyAndDeps(e, ctx);
    if (info !== null && ctx.cseExprToVar?.has(info.key) === true) return;
    const isHoistableArith = e.k === 'natbin' || e.k === 'natun' || e.k === 'u32bin' || e.k === 'u32un';
    if (isHoistableArith && info !== null) {
      const prev = counts.get(info.key);
      if (prev !== undefined) {
        prev.count += 1;
        return; // Don't double-count children of an already-repeated parent expression
      }
      counts.set(info.key, { count: 1, expr: e, isU32: e.k === 'u32bin' || e.k === 'u32un' });
    }
    if (e.k === 'call') {
      if (isEagerCall(e.f)) for (const a of e.args) visitEager(a);
      return;
    }
    if ((e.k === 'natbin' || e.k === 'u32bin') && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) {
      return; // Operands may sit inside lazy ternary arms
    }
    for (const ch of children(e)) visitEager(ch);
  };

  for (const a of args) visitEager(a);

  const chosen = new Map<string, { readonly tempName: string; readonly expr: Expr; readonly isU32: boolean }>();
  const takenNames = new Set<string>(tco.params.map((p) => p.name));
  let idx = 0;
  for (const [key, entry] of counts) {
    if (entry.count >= 2) {
      let tempName = `__s${idx++}`;
      while (takenNames.has(tempName)) tempName = `__s${idx++}`;
      takenNames.add(tempName);
      chosen.set(key, { tempName, expr: entry.expr, isU32: entry.isU32 });
    }
  }
  if (chosen.size === 0) return { prelude: '', rewrittenArgs: args };

  let prelude = '';
  for (const item of chosen.values()) {
    const ty = item.isU32 ? stsTy(U32, ctx) : stsTy(NAT, ctx);
    prelude += `${ind}const ${item.tempName}: ${ty} = ${emitExpr(item.expr, ctx)};\n`;
  }

  const rewriteEager = (e: Expr): Expr => {
    const info = stsScalarCseKeyAndDeps(e, ctx);
    if (info !== null) {
      const hit = chosen.get(info.key);
      if (hit !== undefined) return { k: 'var', n: hit.tempName, ty: hit.isU32 ? U32 : NAT };
    }
    if (e.k === 'call' && isEagerCall(e.f)) {
      return { ...e, args: e.args.map(rewriteEager) };
    }
    if (e.k === 'ctor') {
      return { ...e, args: e.args.map(rewriteEager) };
    }
    if (e.k === 'cons') {
      return { ...e, h: rewriteEager(e.h), t: rewriteEager(e.t) };
    }
    if (e.k === 'natbin' && e.op !== 'min' && e.op !== 'max' && e.op !== 'sub') {
      return { ...e, a: rewriteEager(e.a), b: rewriteEager(e.b) };
    }
    if (e.k === 'u32bin' && e.op !== 'min' && e.op !== 'max') {
      return { ...e, a: rewriteEager(e.a), b: rewriteEager(e.b) };
    }
    return e;
  };

  return { prelude, rewrittenArgs: args.map(rewriteEager) };
}

export function extractStsMinMaxOperands(
  e: Expr,
  ctx: StsEmitCtx,
): { readonly kind: 'min' | 'max'; readonly a: Expr; readonly b: Expr } | null {
  const collapsed = collapseStsRelationalExpr(e, ctx);
  if (collapsed !== e) return extractStsMinMaxOperands(collapsed, ctx);
  if ((e.k === 'u32bin' || e.k === 'natbin') && (e.op === 'min' || e.op === 'max')) {
    return { kind: e.op, a: e.a, b: e.b };
  }
  if (e.k === 'call') {
    const exp = expandStsInlineCall(e, ctx.condRules);
    if (exp !== null && exp.cond.k === 'cmp') {
      const { op, a, b } = exp.cond;
      const sameAtom = (x: Expr, y: Expr): boolean =>
        (x.k === 'var' && y.k === 'var' && resolveStsCopyVar(x.n, ctx) === resolveStsCopyVar(y.n, ctx)) ||
        (x.k === 'nat' && y.k === 'nat' && x.v === y.v) ||
        (x.k === 'u32' && y.k === 'u32' && x.v >>> 0 === y.v >>> 0);
      const isMin =
        ((op === '<' || op === '<=') && sameAtom(a, exp.trueExpr) && sameAtom(b, exp.falseExpr)) ||
        ((op === '>' || op === '>=') && sameAtom(b, exp.trueExpr) && sameAtom(a, exp.falseExpr));
      const isMax =
        ((op === '>' || op === '>=') && sameAtom(a, exp.trueExpr) && sameAtom(b, exp.falseExpr)) ||
        ((op === '<' || op === '<=') && sameAtom(b, exp.trueExpr) && sameAtom(a, exp.falseExpr));
      if (isMin) return { kind: 'min', a: exp.trueExpr, b: exp.falseExpr };
      if (isMax) return { kind: 'max', a: exp.trueExpr, b: exp.falseExpr };
    }
  }
  return null;
}

function exprIsCheapEagerPrefix(e: Expr, ctx: StsEmitCtx): boolean {
  if (stsExprMayThrow(e, ctx)) return false;
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
      return true;
    case 'u32un':
    case 'natun':
    case 'u32tonat':
    case 'u32fromnat':
      return exprIsCheapEagerPrefix(e.a, ctx);
    case 'u32shift':
      return e.b.k === 'nat' && exprIsCheapEagerPrefix(e.a, ctx);
    case 'u32bin':
    case 'natbin':
      if (e.op === 'div' || e.op === 'mod') return false;
      return exprIsCheapEagerPrefix(e.a, ctx) && exprIsCheapEagerPrefix(e.b, ctx);
    default:
      return false;
  }
}

export function trySplitStsRetInlineCondCall(
  root: Expr,
  ctx: StsEmitCtx,
  emitExpr: (x: Expr, c: StsEmitCtx) => string,
): { readonly cond: Expr; readonly trueRoot: Expr; readonly falseRoot: Expr } | null {
  const walk = (e: Expr): { readonly cond: Expr; readonly trueRoot: Expr; readonly falseRoot: Expr } | null => {
    if (e.k === 'call') {
      if (tryCollapseStsContiguousEqChain(e, ctx, emitExpr) !== null) return null;
      if (tryCollapseStsBitImplication(e, ctx, emitExpr) !== null) return null;
      const exp = expandStsInlineCall(e, ctx.condRules);
      if (exp !== null && exp.trueExpr.k !== 'bool' && exp.falseExpr.k !== 'bool') {
        const collapsed = collapseStsRelationalExpr(e, ctx);
        if (collapsed !== e) return walk(collapsed);
        return { cond: exp.cond, trueRoot: exp.trueExpr, falseRoot: exp.falseExpr };
      }
      return null;
    }
    if (e.k === 'u32un' || e.k === 'natun' || e.k === 'u32fromnat' || (e.k === 'u32tonat' && e.op === 'to_nat')) {
      const sp = walk(e.a);
      return sp === null
        ? null
        : { cond: sp.cond, trueRoot: { ...e, a: sp.trueRoot }, falseRoot: { ...e, a: sp.falseRoot } };
    }
    if (e.k === 'u32shift' && e.b.k === 'nat') {
      const sp = walk(e.a);
      return sp === null
        ? null
        : { cond: sp.cond, trueRoot: { ...e, a: sp.trueRoot }, falseRoot: { ...e, a: sp.falseRoot } };
    }
    if (
      (e.k === 'u32bin' &&
        (e.op === 'add' ||
          e.op === 'sub' ||
          e.op === 'mul' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor')) ||
      (e.k === 'natbin' &&
        ctx.natRepr === 'u32' &&
        (e.op === 'add' || e.op === 'mul' || e.op === 'bit_and' || e.op === 'bit_or' || e.op === 'bit_xor'))
    ) {
      const spA = walk(e.a);
      if (spA !== null) {
        return { cond: spA.cond, trueRoot: { ...e, a: spA.trueRoot }, falseRoot: { ...e, a: spA.falseRoot } };
      }
      if (exprIsCheapEagerPrefix(e.a, ctx)) {
        const spB = walk(e.b);
        if (spB !== null) {
          return { cond: spB.cond, trueRoot: { ...e, b: spB.trueRoot }, falseRoot: { ...e, b: spB.falseRoot } };
        }
      }
    }
    return null;
  };
  return walk(root);
}
