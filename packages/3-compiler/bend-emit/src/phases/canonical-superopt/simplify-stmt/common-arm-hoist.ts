// Hoists identical 1-constructor ADT destructurings shared across all arms of an outer match.
import { adtCtors } from '../../frontend.js';
import {
  type Arm,
  type Expr,
  type Fn,
  nextTempUidForFn,
  sameTy,
  type Stmt,
  stmtReadsVar,
  withChildren,
} from '../../ir.js';

function renameVarsInExpr(e: Expr, map: ReadonlyMap<string, string>): Expr {
  if (e.k === 'var') {
    const repl = map.get(e.n);
    return repl !== undefined ? { ...e, n: repl } : e;
  }
  return withChildren(e, (c) => renameVarsInExpr(c, map));
}

function renameVarsInStmt(s: Stmt, map: ReadonlyMap<string, string>): Stmt {
  if (map.size === 0) return s;
  switch (s.k) {
    case 'unreachable':
      return s;
    case 'ret':
      return { k: 'ret', e: renameVarsInExpr(s.e, map) };
    case 'let': {
      const e = renameVarsInExpr(s.e, map);
      if (map.has(s.n)) {
        const next = new Map(map);
        next.delete(s.n);
        return { ...s, e, body: renameVarsInStmt(s.body, next) };
      }
      return { ...s, e, body: renameVarsInStmt(s.body, map) };
    }
    case 'match': {
      const scrut = map.get(s.scrut) ?? s.scrut;
      const arms: Arm[] = s.arms.map((a) => {
        if (!a.binds.some((b) => map.has(b.n))) {
          return { ...a, body: renameVarsInStmt(a.body, map) };
        }
        const next = new Map(map);
        for (const b of a.binds) next.delete(b.n);
        return { ...a, body: renameVarsInStmt(a.body, next) };
      });
      return {
        ...s,
        scrut,
        arms,
        dflt: s.dflt !== null ? renameVarsInStmt(s.dflt, map) : null,
      };
    }
  }
}

export function hoistCommonSingleCtorArmMatches(f: Fn): Fn {
  let uid = nextTempUidForFn(f);
  const rewrite = (s: Stmt): Stmt => {
    switch (s.k) {
      case 'unreachable':
      case 'ret':
        return s;
      case 'let':
        return { ...s, body: rewrite(s.body) };
      case 'match': {
        const arms = s.arms.map((a) => ({ ...a, body: rewrite(a.body) }));
        const dflt = s.dflt !== null ? rewrite(s.dflt) : null;
        const first = arms[0];
        if (
          dflt === null &&
          arms.length >= 2 &&
          first !== undefined &&
          first.body.k === 'match' &&
          first.body.dflt === null &&
          first.body.ty.k === 'adt' &&
          first.body.arms.length === 1 &&
          adtCtors(first.body.ty).length === 1
        ) {
          const target = first.body.scrut;
          const targetTy = first.body.ty;
          const firstInner = first.body.arms[0];
          if (
            target !== s.scrut &&
            firstInner !== undefined &&
            arms.every((a) => {
              if (a.binds.some((b) => b.n === target)) return false;
              if (a.body.k !== 'match' || a.body.dflt !== null || a.body.scrut !== target) return false;
              if (!sameTy(a.body.ty, targetTy) || a.body.arms.length !== 1) return false;
              const ia = a.body.arms[0];
              return (
                ia !== undefined &&
                ia.ctor === firstInner.ctor &&
                ia.binds.length === firstInner.binds.length &&
                !stmtReadsVar(ia.body, target)
              );
            })
          ) {
            const hIdx = uid++;
            const sharedBinds = firstInner.binds.map((b, bi) => ({
              n: `__hc_${hIdx}_${bi}`,
              ty: b.ty,
            }));
            const strippedArms: Arm[] = arms.map((a) => {
              if (a.body.k !== 'match') return a;
              const ia = a.body.arms[0];
              if (ia === undefined) return a;
              const map = new Map<string, string>();
              ia.binds.forEach((b, bi) => {
                const sb = sharedBinds[bi];
                if (sb !== undefined && b.n !== sb.n) map.set(b.n, sb.n);
              });
              return { ...a, body: renameVarsInStmt(ia.body, map) };
            });
            return {
              k: 'match',
              scrut: target,
              ty: targetTy,
              arms: [
                {
                  ctor: firstInner.ctor,
                  binds: sharedBinds,
                  body: { ...s, arms: strippedArms, dflt: null },
                },
              ],
              dflt: null,
            };
          }
        }
        return { ...s, arms, dflt };
      }
    }
  };
  return { ...f, body: rewrite(f.body) };
}
