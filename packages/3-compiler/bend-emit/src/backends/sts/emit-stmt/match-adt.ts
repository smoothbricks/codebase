import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
// ADT and List pattern-match emission with O(1) shape-tag `in` narrowing, field demand-inlining, and switch-arm folding.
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
import { tryCollapseStsBoolIfReturn } from './bool-short-circuit.js';
import { codeProjectsIdent, emitFoldedSwitch, type EmittedSwitchArm } from './fold-switch.js';
import { maxPathExpandedVarReads, maxPathU32Coercions, stmtBindsVarName } from './path-reads.js';

export { maxPathU32Coercions } from './path-reads.js';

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

function pickUniqueCtorField(primary: CtorShapeDesc, others: readonly CtorShapeDesc[]): string | null {
  const otherFields = new Set<string>();
  for (const o of others) {
    for (const f of o.fields) otherFields.add(f.name);
  }
  for (const f of primary.fields) {
    if (!otherFields.has(f.name) && !OBJECT_PROTO_PROPS.has(f.name)) {
      return f.name;
    }
  }
  return null;
}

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

function tryEqIfCollapse(
  lhsCode: string,
  rhsLit: string,
  primaryBody: string,
  dfltBody: string,
  ind: string,
): string | null {
  return tryCollapseStsBoolIfReturn(`${lhsCode} === ${rhsLit}`, primaryBody, dfltBody, ind);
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
          const eqRet = tryEqIfCollapse(
            scrutExpr,
            String(tag0),
            emitArmBody(armMap.get(c0.name), '', armCtx0),
            emitStmt(collapse.majorityStmt, '', tco, dfltCtx),
            ind,
          );
          if (eqRet !== null) return eqRet;
        }
        const explicit: EmittedSwitchArm[] = collapse.explicitCtors.map((c) => {
          const tag = nullaryMap.get(c.name) ?? 0;
          const armCtx: StsEmitCtx = {
            ...ctx,
            possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
          };
          return {
            label: `case ${tag}`,
            body: emitArmBody(armMap.get(c.name), `${ind}    `, armCtx),
            projectsScrut: false,
          };
        });
        return emitFoldedSwitch(ind, scrutExpr, explicit, {
          body: emitStmt(collapse.majorityStmt, `${ind}    `, tco, dfltCtx),
          projectsScrut: false,
        });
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
        const eqRet = tryEqIfCollapse(scrutExpr, String(tag0), out0, out1, ind);
        if (eqRet !== null) return eqRet;
      }
      const explicitNullary: EmittedSwitchArm[] = [];
      let defaultNullary: { readonly body: string; readonly projectsScrut: boolean } | null = null;
      ctors.forEach((c, ci) => {
        const tag = nullaryMap.get(c.name) ?? 0;
        const armCtx: StsEmitCtx = {
          ...ctx,
          possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
        };
        const body = emitArmBody(armMap.get(c.name), `${ind}    `, armCtx);
        if (ci === ctors.length - 1) {
          defaultNullary = { body, projectsScrut: false };
        } else {
          explicitNullary.push({ label: `case ${tag}`, body, projectsScrut: false });
        }
      });
      return emitFoldedSwitch(ind, scrutExpr, explicitNullary, defaultNullary);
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
  const isImmutableScrutIdent =
    /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(scrutExpr) &&
    !(tco?.params.some((p) => p.name === s.scrut || p.name === scrutExpr) === true);
  const canDemandInlineFields = isImmutableScrutIdent && (allCtors.length === 1 || ctors.length === allCtors.length);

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
      const scrutNotRematched =
        allCtors.length === 1 || (!stmtMatchesScrut(a.body, s.scrut) && !stmtMatchesScrut(a.body, scrutExpr));
      if (
        canDemandInlineFields &&
        scrutNotRematched &&
        !stmtBindsVarName(a.body, s.scrut) &&
        !stmtBindsVarName(a.body, scrutExpr)
      ) {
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
    const othersFor1 = allCtors.filter((c) => c.name !== c1.name);
    const prop1 = pickUniqueCtorField(c1, ctors.length === allCtors.length ? [c0] : othersFor1);
    if (prop1 !== null) {
      const cond1 = `${JSON.stringify(prop1)} in ${scrutExpr}`;
      const thenCode = emitCtorDestructuredArm(c1, armMap.get(c1.name), `${ind}  `);
      const elseCode = emitCtorDestructuredArm(c0, armMap.get(c0.name), `${ind}  `);
      if (tco === null) {
        const collapsed = tryCollapseStsBoolIfReturn(cond1, thenCode, elseCode, ind);
        if (collapsed !== null) return collapsed;
      }
      return `${ind}if (${cond1}) {\n${thenCode}${ind}} else {\n${elseCode}${ind}}\n`;
    }
    const othersFor0 = allCtors.filter((c) => c.name !== c0.name);
    const prop0 = pickUniqueCtorField(c0, ctors.length === allCtors.length ? [c1] : othersFor0);
    if (prop0 !== null) {
      const cond0 = `${JSON.stringify(prop0)} in ${scrutExpr}`;
      const thenCode = emitCtorDestructuredArm(c0, armMap.get(c0.name), `${ind}  `);
      const elseCode = emitCtorDestructuredArm(c1, armMap.get(c1.name), `${ind}  `);
      if (tco === null) {
        const collapsed = tryCollapseStsBoolIfReturn(cond0, thenCode, elseCode, ind);
        if (collapsed !== null) return collapsed;
      }
      return `${ind}if (${cond0}) {\n${thenCode}${ind}} else {\n${elseCode}${ind}}\n`;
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
      const eqRet = tryEqIfCollapse(
        `${scrutExpr}.$`,
        JSON.stringify(ce.name),
        emitCtorDestructuredArm(ce, ae, ''),
        emitStmt(collapse.majorityStmt, '', tco, dfltCtx),
        ind,
      );
      if (eqRet !== null) return eqRet;
    }
  }
  if (
    tco === null &&
    collapse === null &&
    ctors.length === 2 &&
    ctors.length === allCtors.length &&
    c0 !== undefined &&
    c1 !== undefined
  ) {
    const eqRet = tryEqIfCollapse(
      `${scrutExpr}.$`,
      JSON.stringify(c0.name),
      emitCtorDestructuredArm(c0, armMap.get(c0.name), ''),
      emitCtorDestructuredArm(c1, armMap.get(c1.name), ''),
      ind,
    );
    if (eqRet !== null) return eqRet;
  }

  const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
  const useFinalDefault = collapse === null && iterCtors.length >= 2;
  const keepPrefix =
    needKeepForCollapse || needKeepForDflt ? `${ind}const ${keepVar}: ${stsTy(t, ctx)} = ${scrutExpr};\n` : '';

  const explicitArms: EmittedSwitchArm[] = [];
  let defaultArm: { readonly body: string; readonly projectsScrut: boolean } | null = null;
  iterCtors.forEach((c, ci) => {
    const body = emitCtorDestructuredArm(c, armMap.get(c.name), `${ind}    `);
    const projectsScrut = codeProjectsIdent(body, scrutExpr);
    if (useFinalDefault && ci === iterCtors.length - 1) {
      defaultArm = { body, projectsScrut };
    } else {
      explicitArms.push({ label: `case ${JSON.stringify(c.name)}`, body, projectsScrut });
    }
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
    const majBody = emitStmt(majStmt, `${ind}    `, tco, dfltCtx);
    defaultArm = {
      body: majBody,
      projectsScrut:
        codeProjectsIdent(majBody, scrutExpr) || (needKeepForCollapse && codeProjectsIdent(majBody, keepVar)),
    };
  }
  return emitFoldedSwitch(ind, `${scrutExpr}.$`, explicitArms, defaultArm, keepPrefix);
}
