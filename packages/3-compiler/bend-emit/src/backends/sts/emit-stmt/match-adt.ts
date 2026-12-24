import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
// ADT and List pattern-match emission with O(1) shape-tag `in` narrowing, path-sensitive constructor pruning, and bound-site UInt32 coercion.
import { adtCtors } from '../../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  children,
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
import {
  expandStsInlineCall,
  killVarInStsGePairs,
  type StsEmitCtx,
  type StsNatRepr,
  stsTy,
} from '../../../phases/sts-analysis.js';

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

export function maxPathU32Coercions(
  s: Stmt,
  varName: string,
  natRepr: StsNatRepr,
  condRules: StsEmitCtx['condRules'],
): number {
  const exprCoercions = (e: Expr, inU32Op: boolean): number => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      return (
        exprCoercions(inlined.cond, false) +
        Math.max(exprCoercions(inlined.trueExpr, inU32Op), exprCoercions(inlined.falseExpr, inU32Op))
      );
    }
    if (e.k === 'var') {
      return e.n === varName && inU32Op ? 1 : 0;
    }
    const dupTernary =
      (e.k === 'natbin' && natRepr === 'u32' && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) ||
      (e.k === 'u32bin' && (e.op === 'min' || e.op === 'max'));
    if (dupTernary) {
      return exprCoercions(e.a, true) * 2 + exprCoercions(e.b, true) * 2;
    }
    const childInU32 =
      e.k === 'u32bin' ||
      e.k === 'u32un' ||
      e.k === 'u32shift' ||
      (e.k === 'u32tonat' && e.op === 'to_nat') ||
      e.k === 'u32fromnat' ||
      (e.k === 'cmp' && (e.ty === 'u32' || natRepr === 'u32')) ||
      ((e.k === 'natbin' || e.k === 'natun') && natRepr === 'u32');
    let sum = 0;
    for (const ch of children(e)) sum += exprCoercions(ch, childInU32);
    return sum;
  };
  const stmtCoercions = (st: Stmt): number => {
    switch (st.k) {
      case 'ret':
        return exprCoercions(st.e, false);
      case 'let':
        return exprCoercions(st.e, false) + (st.n === varName ? 0 : stmtCoercions(st.body));
      case 'unreachable':
        return 0;
      case 'match': {
        let scrutCost = 0;
        if (st.scrut === varName && st.ty.k === 'nat' && natRepr === 'u32') {
          for (const a of st.arms) {
            if (a.ctor === 'Succ' && a.binds[0] !== undefined) {
              scrutCost = 1;
              break;
            }
          }
        }
        let maxArm = st.dflt !== null ? stmtCoercions(st.dflt) : 0;
        for (const a of st.arms) {
          if (!a.binds.some((b) => b.n === varName)) {
            const c = stmtCoercions(a.body);
            if (c > maxArm) maxArm = c;
          }
        }
        return scrutCost + maxArm;
      }
    }
  };
  return stmtCoercions(s);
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
        for (const c of collapse.explicitCtors) {
          const tag = nullaryMap.get(c.name) ?? 0;
          const armCtx: StsEmitCtx = {
            ...ctx,
            possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
          };
          out += `${ind}  case ${tag}: {\n${emitArmBody(armMap.get(c.name), `${ind}    `, armCtx)}${ind}  }\n`;
        }
        const dfltCtx: StsEmitCtx = {
          ...ctx,
          possibleAdtCtors: narrowAdtFactExclude(
            ctx.possibleAdtCtors,
            s.scrut,
            ctors.map((c) => c.name),
            new Set(collapse.explicitCtors.map((c) => c.name)),
          ),
        };
        out += `${ind}  default: {\n${emitStmt(collapse.majorityStmt, `${ind}    `, tco, dfltCtx)}${ind}  }\n`;
        return `${out}${ind}}\n`;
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

  const emitCtorDestructuredArm = (c: CtorShapeDesc, a: Arm | undefined, armInd: string): string => {
    const coercedBinds = new Set<string>();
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
    if (a !== undefined && a.binds.length > 0) {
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
      armFacts = killAdtFactVars(
        armFacts,
        a.binds.map((b) => b.n),
      );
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
      nonEmptyListVars: armNe,
      possibleAdtCtors: armFacts,
    };
    const bodyCode = emitArmBody(a, armInd, armCtx);
    let bindsOut = '';
    a?.binds.forEach((b, i) => {
      if (new RegExp(`\\b${b.n}\\b`).test(bodyCode)) {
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
