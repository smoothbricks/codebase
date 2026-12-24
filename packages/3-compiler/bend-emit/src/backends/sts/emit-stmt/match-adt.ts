import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
// ADT and List pattern-match emission with O(1) shape-tag `in` narrowing, path-sensitive constructor pruning, and 1-ctor field demand inlining.
import { stmtMatchesScrut } from '../../../phases/canonical-superopt/simplify-stmt/eta-and-specialize.js';
import { adtCtors } from '../../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  type Expr,
  filterPossibleCtors,
  killAdtFactVars,
  narrowAdtFactExclude,
  narrowAdtFactOnly,
  refuse,
  type Stmt,
  stmtReadsVar,
  substExpr,
  type TcoCtx,
  type Ty,
  tyName,
} from '../../../phases/ir.js';
import { killStsFieldAccessVars, killVarInStsGePairs, type StsEmitCtx, stsTy } from '../../../phases/sts-analysis.js';
import { maxPathExpandedVarReads, maxPathU32Coercions, stmtBindsVarName } from './bool-short-circuit.js';

const OBJECT_PROTO_PROPS = new Set([
  'constructor',
  'toString',
  'toLocaleString',
  'valueOf',
  'hasOwnProperty',
  'isPrototypeOf',
  'propertyIsEnumerable',
  '__proto__',
]);

interface CtorShapeDesc extends Acyclic {
  readonly name: string;
  readonly fields: readonly { readonly name: string }[];
}

function pickUniqueCtorField(primary: CtorShapeDesc, secondary: CtorShapeDesc): string | null {
  const secSet = new Set(secondary.fields.map((f) => f.name));
  for (const f of primary.fields) {
    if (!secSet.has(f.name) && !OBJECT_PROTO_PROPS.has(f.name)) {
      return f.name;
    }
  }
  return null;
}

export { maxPathU32Coercions } from './bool-short-circuit.js';

/** @checkfree */
function renameFreeVarStmt(st: Stmt, fromName: string, toName: string, varTy: Ty): CheckFree<Stmt> {
  const subst = new Map<string, Expr>([[fromName, { k: 'var', n: toName, ty: varTy }]]);
  const walk = (cur: Stmt): Stmt => {
    switch (cur.k) {
      case 'unreachable':
        return cur;
      case 'ret':
        return { k: 'ret', e: substExpr(cur.e, subst) };
      case 'let': {
        const nextE = substExpr(cur.e, subst);
        return cur.n === fromName ? { ...cur, e: nextE } : { ...cur, e: nextE, body: walk(cur.body) };
      }
      case 'match': {
        const nextScrut = cur.scrut === fromName ? toName : cur.scrut;
        const nextArms = cur.arms.map((a) =>
          a.binds.some((b) => b.n === fromName) ? a : { ...a, body: walk(a.body) },
        );
        const nextDflt = cur.dflt !== null ? walk(cur.dflt) : null;
        return { ...cur, scrut: nextScrut, arms: nextArms, dflt: nextDflt };
      }
    }
  };
  return walk(st);
}

function tryBoolEqCollapse(
  lhsCode: string,
  rhsLit: string,
  primaryBody: string,
  dfltBody: string,
  ind: string,
): string | null {
  const p = primaryBody.trim();
  const d = dfltBody.trim();
  if (p === 'return true;' && d === 'return false;') return `${ind}return ${lhsCode} === ${rhsLit};\n`;
  if (p === 'return false;' && d === 'return true;') return `${ind}return ${lhsCode} !== ${rhsLit};\n`;
  return null;
}

export function stsEmitAdtOrListMatch(
  s: Stmt & { readonly k: 'match' },
  scrutExpr: string,
  ind: string,
  tco: TcoCtx | null,
  ctx: StsEmitCtx,
  emitStmt: (st: Stmt, indent: string, tcoCtx: TcoCtx | null, emitCtx: StsEmitCtx) => string,
): string {
  const t = s.ty;
  const armMap = new Map<string, Arm>(s.arms.map((a) => [a.ctor, a]));
  const keepVar = `__keep_${s.scrut}`;
  let dfltStmt = s.dflt;
  const emitArmBody = (a: Arm | undefined, ind2: string, armCtx: StsEmitCtx): string =>
    a !== undefined
      ? emitStmt(a.body, ind2, tco, armCtx)
      : dfltStmt !== null
        ? emitStmt(dfltStmt, ind2, tco, armCtx)
        : `${ind2}throw new Error("unreachable");\n`;

  if (t.k === 'adt') {
    const nullaryMap = ctx.nullaryAdts.get(tyName(t));
    if (nullaryMap !== undefined) {
      const ctors = filterPossibleCtors(s.scrut, adtCtors(t), ctx.possibleAdtCtors);
      if (ctors.length === 0) return `${ind}throw new Error("unreachable");\n`;
      if (ctors.length === 1 && ctors[0] !== undefined) {
        const cOnly = ctors[0];
        return emitArmBody(armMap.get(cOnly.name), ind, {
          ...ctx,
          possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, cOnly.name),
        });
      }
      const collapse = analyzeAdtMatchCollapse(s, ctors);
      if (collapse !== null && collapse.explicitCtors.length === 0) {
        return emitStmt(collapse.majorityStmt, ind, tco, ctx);
      }
      let out = `${ind}switch (${scrutExpr}) {\n`;
      if (collapse !== null) {
        const dfltCtx: StsEmitCtx = {
          ...ctx,
          possibleAdtCtors: narrowAdtFactExclude(
            ctx.possibleAdtCtors,
            s.scrut,
            ctors.map((c) => c.name),
            new Set(collapse.explicitCtors.map((c) => c.name)),
          ),
        };
        if (tco === null && collapse.explicitCtors.length === 1 && collapse.explicitCtors[0] !== undefined) {
          const c0 = collapse.explicitCtors[0];
          const tag0 = nullaryMap.get(c0.name) ?? 0;
          const armCtx0: StsEmitCtx = {
            ...ctx,
            possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c0.name),
          };
          const eqRet = tryBoolEqCollapse(
            scrutExpr,
            String(tag0),
            emitArmBody(armMap.get(c0.name), '', armCtx0),
            emitStmt(collapse.majorityStmt, '', tco, dfltCtx),
            ind,
          );
          if (eqRet !== null) return eqRet;
        }
        for (const c of collapse.explicitCtors) {
          const tag = nullaryMap.get(c.name) ?? 0;
          const armCtx: StsEmitCtx = {
            ...ctx,
            possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
          };
          out += `${ind}  case ${tag}: {\n${emitArmBody(armMap.get(c.name), `${ind}    `, armCtx)}${ind}  }\n`;
        }
        out += `${ind}  default: {\n${emitStmt(collapse.majorityStmt, `${ind}    `, tco, dfltCtx)}${ind}  }\n`;
        return `${out}${ind}}\n`;
      }
      if (tco === null && ctors.length === 2 && ctors[0] !== undefined && ctors[1] !== undefined) {
        const [n0, n1] = ctors;
        const tag0 = nullaryMap.get(n0.name) ?? 0;
        const out0 = emitArmBody(armMap.get(n0.name), '', {
          ...ctx,
          possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, n0.name),
        });
        const out1 = emitArmBody(armMap.get(n1.name), '', {
          ...ctx,
          possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, n1.name),
        });
        const eqRet = tryBoolEqCollapse(scrutExpr, String(tag0), out0, out1, ind);
        if (eqRet !== null) return eqRet;
      }
      ctors.forEach((c, ci) => {
        const tag = nullaryMap.get(c.name) ?? 0;
        const label = ci === ctors.length - 1 ? 'default' : `case ${tag}`;
        const armCtx: StsEmitCtx = {
          ...ctx,
          possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
        };
        out += `${ind}  ${label}: {\n${emitArmBody(armMap.get(c.name), `${ind}    `, armCtx)}${ind}  }\n`;
      });
      return `${out}${ind}}\n`;
    }
  }

  const allCtors: readonly CtorShapeDesc[] =
    t.k === 'adt'
      ? adtCtors(t)
      : [
          { name: 'Nil', fields: [] },
          { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
        ];
  const ctors = t.k === 'adt' ? filterPossibleCtors(s.scrut, allCtors, ctx.possibleAdtCtors) : allCtors;
  const isSingleCtorRecord =
    t.k === 'adt' &&
    allCtors.length === 1 &&
    /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(scrutExpr) &&
    !(tco?.params.some((p) => p.name === s.scrut || p.name === scrutExpr) === true);

  const emitCtorDestructuredArm = (c: CtorShapeDesc, a: Arm | undefined, armInd: string): string => {
    const coercedBinds = new Set<string>();
    const inlinedBinds = new Set<string>();
    if (a !== undefined) {
      for (const b of a.binds) {
        const isU32Bind = b.ty.k === 'u32' || (b.ty.k === 'nat' && ctx.natRepr === 'u32');
        if (isU32Bind && maxPathU32Coercions(a.body, b.n, ctx.natRepr, ctx.condRules) >= 2) {
          coercedBinds.add(b.n);
        }
      }
    }
    let armMax = ctx.varMaxBounds;
    let armMin = ctx.varMinBounds;
    let armGe = ctx.varGeVars;
    let armNe =
      t.k === 'list' && c.name === 'Con' ? new Set([...(ctx.nonEmptyListVars ?? []), s.scrut]) : ctx.nonEmptyListVars;
    let armFacts = t.k === 'adt' ? narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name) : ctx.possibleAdtCtors;
    let armFieldAccess = ctx.fieldAccessMap;
    if (a !== undefined && a.binds.length > 0) {
      const bindNames = a.binds.map((b) => b.n);
      const nextMax = new Map(armMax);
      const nextMin = new Map(armMin ?? []);
      const nextNe = new Set(armNe ?? []);
      for (const b of a.binds) {
        if (b.ty.k === 'u32') nextMax.set(b.n, 0xffffffff);
        else nextMax.delete(b.n);
        nextMin.delete(b.n);
        nextNe.delete(b.n);
        armGe = killVarInStsGePairs(armGe, b.n);
      }
      armFacts = killAdtFactVars(armFacts, bindNames);
      armFieldAccess = killStsFieldAccessVars(armFieldAccess, bindNames);
      if (isSingleCtorRecord && !stmtBindsVarName(a.body, s.scrut) && !stmtBindsVarName(a.body, scrutExpr)) {
        const nextFieldMap = new Map(armFieldAccess ?? []);
        a.binds.forEach((b, i) => {
          const fname = c.fields[i]?.name;
          if (
            fname !== undefined &&
            !coercedBinds.has(b.n) &&
            (b.ty.k === 'bool' || b.ty.k === 'nat' || !stmtMatchesScrut(a.body, b.n)) &&
            maxPathExpandedVarReads(a.body, b.n, ctx.condRules) <= 1
          ) {
            inlinedBinds.add(b.n);
            nextFieldMap.set(b.n, { scrutVar: scrutExpr, expr: `${scrutExpr}.${fname}` });
          }
        });
        armFieldAccess = nextFieldMap;
      }
      armMax = nextMax;
      armMin = nextMin;
      armNe = nextNe;
    }
    const armCtx: StsEmitCtx = {
      ...ctx,
      knownU32Vars: coercedBinds.size > 0 ? new Set([...ctx.knownU32Vars, ...coercedBinds]) : ctx.knownU32Vars,
      varMaxBounds: armMax,
      varMinBounds: armMin,
      varGeVars: armGe,
      fieldAccessMap: armFieldAccess,
      nonEmptyListVars: armNe,
      possibleAdtCtors: armFacts,
    };
    const bodyCode = emitArmBody(a, armInd, armCtx);
    let bindsOut = '';
    a?.binds.forEach((b, i) => {
      if (!inlinedBinds.has(b.n) && new RegExp(`(?<!\\.)\\b${b.n}\\b`).test(bodyCode)) {
        const fname = c.fields[i]?.name ?? refuse('field');
        const rhs = coercedBinds.has(b.n) ? `(${scrutExpr}.${fname} >>> 0)` : `${scrutExpr}.${fname}`;
        bindsOut += `${armInd}const ${b.n}: ${stsTy(b.ty, ctx)} = ${rhs};\n`;
      }
    });
    return `${bindsOut}${bodyCode}`;
  };

  if (ctors.length === 0) return `${ind}throw new Error("unreachable");\n`;
  const [onlyCtor] = ctors;
  if (ctors.length === 1 && onlyCtor !== undefined) {
    return emitCtorDestructuredArm(onlyCtor, armMap.get(onlyCtor.name), ind);
  }
  if (t.k === 'list' && ctx.nonEmptyListVars?.has(s.scrut) === true && ctors[1] !== undefined) {
    return emitCtorDestructuredArm(ctors[1], armMap.get('Con'), ind);
  }

  const isExhaustive = s.dflt !== null || ctors.every((c) => armMap.has(c.name));
  const [c0, c1] = ctors;
  if (ctx.isSts && isExhaustive && ctors.length === 2 && c0 !== undefined && c1 !== undefined) {
    const prop1 = pickUniqueCtorField(c1, c0);
    if (prop1 !== null) {
      const thenCode = emitCtorDestructuredArm(c1, armMap.get(c1.name), `${ind}  `);
      const elseCode = emitCtorDestructuredArm(c0, armMap.get(c0.name), `${ind}  `);
      return `${ind}if (${JSON.stringify(prop1)} in ${scrutExpr}) {\n${thenCode}${ind}} else {\n${elseCode}${ind}}\n`;
    }
    const prop0 = pickUniqueCtorField(c0, c1);
    if (prop0 !== null) {
      const thenCode = emitCtorDestructuredArm(c0, armMap.get(c0.name), `${ind}  `);
      const elseCode = emitCtorDestructuredArm(c1, armMap.get(c1.name), `${ind}  `);
      return `${ind}if (${JSON.stringify(prop0)} in ${scrutExpr}) {\n${thenCode}${ind}} else {\n${elseCode}${ind}}\n`;
    }
  }

  const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
  if (collapse !== null && collapse.explicitCtors.length === 0) {
    return emitStmt(collapse.majorityStmt, ind, tco, ctx);
  }
  const needKeepForCollapse =
    ctx.isSts && ctors.length >= 3 && collapse !== null && stmtReadsVar(collapse.majorityStmt, s.scrut);
  const needKeepForDflt =
    ctx.isSts && ctors.length >= 3 && collapse === null && s.dflt !== null && stmtReadsVar(s.dflt, s.scrut);
  if (needKeepForDflt && s.dflt !== null) {
    dfltStmt = renameFreeVarStmt(s.dflt, s.scrut, keepVar, t);
  }
  if (
    tco === null &&
    collapse !== null &&
    !needKeepForCollapse &&
    collapse.explicitCtors.length === 1 &&
    collapse.explicitCtors[0] !== undefined
  ) {
    const ce = collapse.explicitCtors[0];
    const ae = armMap.get(ce.name);
    if (ae === undefined || ae.binds.every((b) => !stmtReadsVar(ae.body, b.n))) {
      const dfltCtx: StsEmitCtx = {
        ...ctx,
        possibleAdtCtors: narrowAdtFactExclude(
          ctx.possibleAdtCtors,
          s.scrut,
          ctors.map((c) => c.name),
          new Set([ce.name]),
        ),
      };
      const eqRet = tryBoolEqCollapse(
        `${scrutExpr}.$`,
        JSON.stringify(ce.name),
        emitCtorDestructuredArm(ce, ae, ''),
        emitStmt(collapse.majorityStmt, '', tco, dfltCtx),
        ind,
      );
      if (eqRet !== null) return eqRet;
    }
  }
  if (tco === null && collapse === null && ctors.length === 2 && c0 !== undefined && c1 !== undefined) {
    const a0 = armMap.get(c0.name);
    const a1 = armMap.get(c1.name);
    if (
      (a0 === undefined || a0.binds.every((b) => !stmtReadsVar(a0.body, b.n))) &&
      (a1 === undefined || a1.binds.every((b) => !stmtReadsVar(a1.body, b.n)))
    ) {
      const eqRet = tryBoolEqCollapse(
        `${scrutExpr}.$`,
        JSON.stringify(c0.name),
        emitCtorDestructuredArm(c0, a0, ''),
        emitCtorDestructuredArm(c1, a1, ''),
        ind,
      );
      if (eqRet !== null) return eqRet;
    }
  }

  const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
  const useFinalDefault = collapse === null && iterCtors.length >= 2;
  let out = needKeepForCollapse || needKeepForDflt ? `${ind}const ${keepVar}: ${stsTy(t, ctx)} = ${scrutExpr};\n` : '';
  out += `${ind}switch (${scrutExpr}.$) {\n`;
  iterCtors.forEach((c, ci) => {
    const a = armMap.get(c.name);
    const label = useFinalDefault && ci === iterCtors.length - 1 ? 'default' : `case "${c.name}"`;
    out += `${ind}  ${label}: {\n`;
    out += emitCtorDestructuredArm(c, a, `${ind}    `);
    out += `${ind}  }\n`;
  });
  if (collapse !== null) {
    const majStmt = needKeepForCollapse
      ? renameFreeVarStmt(collapse.majorityStmt, s.scrut, keepVar, t)
      : collapse.majorityStmt;
    const dfltCtx: StsEmitCtx = needKeepForCollapse
      ? ctx
      : {
          ...ctx,
          possibleAdtCtors: narrowAdtFactExclude(
            ctx.possibleAdtCtors,
            s.scrut,
            ctors.map((c) => c.name),
            new Set(collapse.explicitCtors.map((c) => c.name)),
          ),
        };
    out += `${ind}  default: {\n${emitStmt(majStmt, `${ind}    `, tco, dfltCtx)}${ind}  }\n`;
  }
  return `${out}${ind}}\n`;
}
