// All-nullary integer-enum ADT pattern-match emission for STS/TS (`0 | 1 | ...`).
import { adtCtors } from '../../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  filterPossibleCtors,
  narrowAdtFactExclude,
  narrowAdtFactOnly,
  type Stmt,
  type TcoCtx,
  type Ty,
  tyName,
} from '../../../phases/ir.js';
import type { StsEmitCtx } from '../../../phases/sts-analysis.js';
import { tryCollapseStsBoolIfReturn } from './bool-short-circuit.js';
import { emitFoldedSwitch, type EmittedSwitchArm } from './fold-switch.js';

export function stsEmitNullaryEnumMatch(
  s: Stmt & { readonly k: 'match' },
  adtTy: Ty & { readonly k: 'adt' },
  scrutExpr: string,
  nullaryMap: ReadonlyMap<string, number>,
  armMap: ReadonlyMap<string, Arm>,
  isImmutableScrutIdent: boolean,
  ind: string,
  tco: TcoCtx | null,
  ctx: StsEmitCtx,
  emitArmBody: (a: Arm | undefined, ind2: string, armCtx: StsEmitCtx) => string,
  emitStmt: (st: Stmt, indent: string, tcoCtx: TcoCtx | null, emitCtx: StsEmitCtx) => string,
): string {
  const an = tyName(adtTy);
  const ctors = filterPossibleCtors(s.scrut, adtCtors(adtTy), ctx.possibleAdtCtors);
  if (ctors.length === 0) return `${ind}throw new Error("unreachable");\n`;
  if (ctors.length === 1 && ctors[0] !== undefined) {
    const cOnly = ctors[0];
    return emitArmBody(armMap.get(cOnly.name), ind, {
      ...ctx,
      possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, cOnly.name),
    });
  }

  const selfTokenOf = (tag: number): string | undefined =>
    isImmutableScrutIdent && ctx.isSts ? `__mk_${an}(${tag})` : undefined;
  const selfReplacement =
    isImmutableScrutIdent && ctx.isSts
      ? ctx.int32NullaryVars?.has(s.scrut) === true
        ? `__mk_${an}(${scrutExpr})`
        : scrutExpr
      : undefined;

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
      const eqRet = tryCollapseStsBoolIfReturn(
        `${scrutExpr} === ${tag0}`,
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
        ownSelfToken: selfTokenOf(tag),
      };
    });
    return emitFoldedSwitch(
      ind,
      scrutExpr,
      explicit,
      { body: emitStmt(collapse.majorityStmt, `${ind}    `, tco, dfltCtx), projectsScrut: false },
      { selfReplacement, allowReturnCollapse: tco === null },
    );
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
    const eqRet = tryCollapseStsBoolIfReturn(`${scrutExpr} === ${tag0}`, out0, out1, ind);
    if (eqRet !== null) return eqRet;
  }

  const explicitNullary: EmittedSwitchArm[] = [];
  let defaultNullary: {
    readonly body: string;
    readonly projectsScrut: boolean;
    readonly ownSelfToken?: string;
  } | null = null;
  ctors.forEach((c, ci) => {
    const tag = nullaryMap.get(c.name) ?? 0;
    const armCtx: StsEmitCtx = {
      ...ctx,
      possibleAdtCtors: narrowAdtFactOnly(ctx.possibleAdtCtors, s.scrut, c.name),
    };
    const body = emitArmBody(armMap.get(c.name), `${ind}    `, armCtx);
    const ownSelfToken = selfTokenOf(tag);
    if (ci === ctors.length - 1) {
      defaultNullary = { body, projectsScrut: false, ownSelfToken };
    } else {
      explicitNullary.push({ label: `case ${tag}`, body, projectsScrut: false, ownSelfToken });
    }
  });
  return emitFoldedSwitch(ind, scrutExpr, explicitNullary, defaultNullary, {
    selfReplacement,
    allowReturnCollapse: tco === null,
  });
}
