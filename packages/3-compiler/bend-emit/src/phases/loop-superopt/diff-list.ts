// List append/reverse canonicalization, difference-list prefix helper detection, and self-TRMC check.
import { type Expr, exprCalls, exprReadsVar, type Fn, sameTy, type Stmt } from '../ir.js';

export function lowerListOp(f: Fn): Fn {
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

export type DiffListPrefixHelper = {
  readonly restIdx: number;
  readonly directAppendPrefixIdx: number; // >= 0 when body is simply ret append(var(prefixIdx), var(restIdx))
};

export function detectDiffListPrefixHelpers(fns: ReadonlyMap<string, Fn>): Map<string, DiffListPrefixHelper> {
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

export function inlineDiffListTailCallsForTrma(diffHelpers: ReadonlyMap<string, DiffListPrefixHelper>, f: Fn): Fn {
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

export function isSelfTrmc(f: Fn): boolean {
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
