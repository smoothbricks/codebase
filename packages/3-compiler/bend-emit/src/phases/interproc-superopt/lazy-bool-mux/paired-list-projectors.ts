// Paired unary list head/tail projector fusion into a single list match.
import { children, type Expr, type Fn, type Stmt, type Ty } from '../../ir.js';

interface UnaryListProjector {
  readonly elemTy: Ty;
  readonly nilExpr: Expr;
  readonly conKind: 'head' | 'tail';
}

function parseUnaryListProjector(f: Fn): UnaryListProjector | null {
  const p0 = f.params[0];
  if (f.recursive || f.params.length !== 1 || p0 === undefined || p0.ty.k !== 'list') return null;
  if (f.body.k !== 'match' || f.body.scrut !== p0.name || f.body.ty.k !== 'list' || f.body.dflt !== null) return null;
  const nilArm = f.body.arms.find((a) => a.ctor === 'Nil')?.body;
  const conArm = f.body.arms.find((a) => a.ctor === 'Con');
  const hb = conArm?.binds[0];
  const tb = conArm?.binds[1];
  if (nilArm?.k !== 'ret' || conArm?.body.k !== 'ret' || hb === undefined || tb === undefined) return null;
  const isSimpleConst = (e: Expr): boolean =>
    e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil' || (e.k === 'ctor' && e.args.length === 0);
  if (!isSimpleConst(nilArm.e)) return null;
  const ce = conArm.body.e;
  if (ce.k === 'var' && ce.n === hb.n) return { elemTy: p0.ty.el, nilExpr: nilArm.e, conKind: 'head' };
  if (ce.k === 'var' && ce.n === tb.n) return { elemTy: p0.ty.el, nilExpr: nilArm.e, conKind: 'tail' };
  return null;
}

export function fusePairedListProjectorsInFn(fnsMap: ReadonlyMap<string, Fn>, f: Fn, uid: { n: number }): Fn {
  const projs = new Map<string, UnaryListProjector>();
  for (const [name, cand] of fnsMap) {
    const pr = parseUnaryListProjector(cand);
    if (pr !== null) projs.set(name, pr);
  }
  if (projs.size === 0) return f;
  const collectProjVars = (e: Expr, counts: Map<string, { ty: Ty; sawHead: boolean; sawTail: boolean }>): void => {
    if (e.k === 'call' && e.args.length === 1 && e.args[0]?.k === 'var') {
      const pr = projs.get(e.f);
      if (pr !== undefined) {
        const v = e.args[0];
        const prev = counts.get(v.n);
        counts.set(v.n, {
          ty: v.ty,
          sawHead: (prev?.sawHead ?? false) || pr.conKind === 'head',
          sawTail: (prev?.sawTail ?? false) || pr.conKind === 'tail',
        });
      }
    }
    for (const ch of children(e)) collectProjVars(ch, counts);
  };
  const replaceProjInExpr = (e: Expr, targetVar: string, mode: 'nil' | 'con', hVar: Expr, tVar: Expr): Expr => {
    switch (e.k) {
      case 'call': {
        const args = e.args.map((a) => replaceProjInExpr(a, targetVar, mode, hVar, tVar));
        if (args.length === 1 && args[0]?.k === 'var' && args[0].n === targetVar) {
          const pr = projs.get(e.f);
          if (pr !== undefined) {
            if (mode === 'nil') return pr.nilExpr;
            return pr.conKind === 'head' ? hVar : tVar;
          }
        }
        return { ...e, args };
      }
      case 'cons':
        return {
          ...e,
          h: replaceProjInExpr(e.h, targetVar, mode, hVar, tVar),
          t: replaceProjInExpr(e.t, targetVar, mode, hVar, tVar),
        };
      case 'append':
        return {
          ...e,
          a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar),
          b: replaceProjInExpr(e.b, targetVar, mode, hVar, tVar),
        };
      case 'ctor':
        return { ...e, args: e.args.map((a) => replaceProjInExpr(a, targetVar, mode, hVar, tVar)) };
      case 'natbin':
      case 'u32bin':
      case 'u32shift':
      case 'cmp':
        return {
          ...e,
          a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar),
          b: replaceProjInExpr(e.b, targetVar, mode, hVar, tVar),
        };
      case 'natun':
      case 'u32un':
      case 'u32tonat':
      case 'u32fromnat':
      case 'booltonat':
        return { ...e, a: replaceProjInExpr(e.a, targetVar, mode, hVar, tVar) };
      default:
        return e;
    }
  };
  const rewriteStmt = (s: Stmt): Stmt => {
    if (s.k === 'ret') {
      const counts = new Map<string, { ty: Ty; sawHead: boolean; sawTail: boolean }>();
      collectProjVars(s.e, counts);
      for (const [vName, info] of counts) {
        if (info.sawHead && info.sawTail && info.ty.k === 'list') {
          const hName = `__ph_${uid.n++}`;
          const tName = `__pt_${uid.n++}`;
          const hVar: Expr = { k: 'var', n: hName, ty: info.ty.el };
          const tVar: Expr = { k: 'var', n: tName, ty: info.ty };
          const nilRet: Stmt = rewriteStmt({ k: 'ret', e: replaceProjInExpr(s.e, vName, 'nil', hVar, tVar) });
          const conRet: Stmt = rewriteStmt({ k: 'ret', e: replaceProjInExpr(s.e, vName, 'con', hVar, tVar) });
          return {
            k: 'match',
            scrut: vName,
            ty: info.ty,
            arms: [
              { ctor: 'Nil', binds: [], body: nilRet },
              {
                ctor: 'Con',
                binds: [
                  { n: hName, ty: info.ty.el },
                  { n: tName, ty: info.ty },
                ],
                body: conRet,
              },
            ],
            dflt: null,
          };
        }
      }
      return s;
    }
    if (s.k === 'let') return { ...s, body: rewriteStmt(s.body) };
    if (s.k === 'match') {
      return {
        ...s,
        arms: s.arms.map((a) => ({ ...a, body: rewriteStmt(a.body) })),
        dflt: s.dflt !== null ? rewriteStmt(s.dflt) : null,
      };
    }
    return s;
  };
  return { ...f, body: rewriteStmt(f.body) };
}
