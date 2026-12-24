// TypeScript statement emitter with path-sensitive ADT narrowing, bottom-up dead-let pruning, and exhaustive switch defaults.
import { adtCtors } from '../../../phases/frontend.js';
import {
  type AdtCtorFacts,
  analyzeAdtMatchCollapse,
  type Arm,
  type Expr,
  extractBoolIfStmt,
  filterPossibleCtors,
  killAdtFactVars,
  narrowAdtFactExclude,
  narrowAdtFactOnly,
  narrowAdtFactsForTagCond,
  refuse,
  type Stmt,
  stmtReadsVar,
  stmtStructEq,
  type TcoCtx,
} from '../../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import { activeTsRules, emitTsUnusedExprEffects, tsExpr } from './expr.js';
import { tsEmitLoopRet, tsEmitRecordTrmcStep } from './trmc.js';

export function tsStmt(s: Stmt, ind: string, tco: TcoCtx | null, facts?: AdtCtorFacts): string {
  const isRecTrmc = (st: Stmt): boolean =>
    tco?.recordTrmc !== undefined &&
    tco.recordRetTy !== undefined &&
    matchRecordTrmcStmt(st, tco.name, tco.recordTrmc) !== null;
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return tsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind);
  }
  const bif = extractBoolIfStmt(s);
  if (bif !== null) {
    const condExprs: Expr[] = [bif.condExpr];
    const conds: string[] = [tsExpr(bif.condExpr)];
    let curT = bif.tArm;
    let curF = bif.fArm;
    let joinOp: '&&' | '||' = '&&';
    for (;;) {
      if (isRecTrmc(curT)) break;
      const inner = extractBoolIfStmt(curT);
      if (inner === null || !stmtStructEq(inner.fArm, curF)) break;
      condExprs.push(inner.condExpr);
      conds.push(tsExpr(inner.condExpr));
      curT = inner.tArm;
    }
    if (conds.length === 1) {
      for (;;) {
        if (isRecTrmc(curF)) break;
        const inner = extractBoolIfStmt(curF);
        if (inner === null || !stmtStructEq(inner.tArm, curT)) break;
        joinOp = '||';
        condExprs.push(inner.condExpr);
        conds.push(tsExpr(inner.condExpr));
        curF = inner.fArm;
      }
    }
    let tFacts = facts;
    let fFacts = facts;
    if (condExprs.length === 1 && condExprs[0] !== undefined) {
      tFacts = narrowAdtFactsForTagCond(condExprs[0], true, facts, activeTsRules.tagPreds);
      fFacts = narrowAdtFactsForTagCond(condExprs[0], false, facts, activeTsRules.tagPreds);
    } else if (joinOp === '&&') {
      for (const ce of condExprs) {
        tFacts = narrowAdtFactsForTagCond(ce, true, tFacts, activeTsRules.tagPreds);
      }
    } else {
      for (const ce of condExprs) {
        fFacts = narrowAdtFactsForTagCond(ce, false, fFacts, activeTsRules.tagPreds);
      }
    }
    const condStr = conds.length === 1 ? (conds[0] ?? 'false') : conds.map((c) => `(${c})`).join(` ${joinOp} `);
    const tCode = tsStmt(curT, `${ind}  `, tco, tFacts);
    if (!isRecTrmc(curF) && extractBoolIfStmt(curF) !== null) {
      const fCode = tsStmt(curF, ind, tco, fFacts);
      return `${ind}if (${condStr}) {\n${tCode}${ind}} else ${fCode.slice(ind.length)}`;
    }
    return `${ind}if (${condStr}) {\n${tCode}${ind}} else {\n${tsStmt(curF, `${ind}  `, tco, fFacts)}${ind}}\n`;
  }
  switch (s.k) {
    case 'ret': {
      if (tco !== null) {
        const loopRet = tsEmitLoopRet(s, ind, tco);
        if (loopRet !== null) return loopRet;
      }
      return `${ind}return ${tsExpr(s.e)};\n`;
    }
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          const tFacts = narrowAdtFactsForTagCond(s.e, true, facts, activeTsRules.tagPreds);
          const fFacts = narrowAdtFactsForTagCond(s.e, false, facts, activeTsRules.tagPreds);
          return `${ind}if (${tsExpr(s.e)}) {\n${tsStmt(tArm, `${ind}  `, tco, tFacts)}${ind}} else {\n${tsStmt(fArm, `${ind}  `, tco, fFacts)}${ind}}\n`;
        }
      }
      let nextFacts = killAdtFactVars(facts, [s.n]);
      if (
        s.ty.k === 'adt' &&
        s.e.k === 'ctor' &&
        !(s.e.args[0] === undefined && activeTsRules.zeroCtors !== undefined)
      ) {
        // Non-nullary `{ $: "Foo", ... } as const` gives `const x = ...` literal `$: "Foo"` in TS.
        nextFacts = narrowAdtFactOnly(nextFacts, s.n, s.e.ctor);
      } else if (s.e.k === 'var' && facts?.has(s.e.n) === true) {
        const copied = facts.get(s.e.n);
        if (copied !== undefined) {
          const m = new Map(nextFacts ?? []);
          m.set(s.n, copied);
          nextFacts = m;
        }
      }
      const bodyCode = tsStmt(s.body, ind, tco, nextFacts);
      if (!new RegExp(`\\b${s.n}\\b`).test(bodyCode)) {
        return `${emitTsUnusedExprEffects(s.e, ind)}${bodyCode}`;
      }
      return `${ind}const ${s.n} = ${tsExpr(s.e)};\n${bodyCode}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string, armFacts?: AdtCtorFacts): string =>
        a !== undefined
          ? tsStmt(a.body, ind2, tco, armFacts)
          : s.dflt !== null
            ? tsStmt(s.dflt, ind2, tco, armFacts)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succFacts = pb !== undefined ? killAdtFactVars(facts, [pb.n]) : facts;
        const succ = body(arm('Succ'), `${ind}  `, succFacts);
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ) ? `${ind}  const ${pb.n} = ${s.scrut} - 1;\n` : '';
        return `${ind}if (${s.scrut} === 0) {\n${body(arm('Zero'), `${ind}  `, facts)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${s.scrut}) {\n${body(arm('True'), `${ind}  `, facts)}${ind}} else {\n${body(arm('False'), `${ind}  `, facts)}${ind}}\n`;
      if (t.k === 'u32') return refuse('TypeScript target does not support pattern matching directly on U32');
      const allCtors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const ctors = t.k === 'adt' ? filterPossibleCtors(s.scrut, allCtors, facts) : allCtors;
      if (ctors.length === 0) return `${ind}throw new Error("unreachable");\n`;
      const emitDestructuredArm = (c: (typeof ctors)[number], armInd: string): string => {
        const a = arm(c.name);
        let armFacts = t.k === 'adt' ? narrowAdtFactOnly(facts, s.scrut, c.name) : facts;
        if (a !== undefined && a.binds.length > 0) {
          armFacts = killAdtFactVars(
            armFacts,
            a.binds.map((b) => b.n),
          );
        }
        const armBody = body(a, armInd, armFacts);
        let decls = '';
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(armBody)) {
            decls += `${armInd}const ${b.n} = ${s.scrut}.${c.fields[i]?.name ?? refuse('field')};\n`;
          }
        });
        return `${decls}${armBody}`;
      };
      if (ctors.length === 1 && ctors[0] !== undefined) {
        return emitDestructuredArm(ctors[0], ind);
      }
      const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
      if (collapse !== null && collapse.explicitCtors.length === 0) {
        return tsStmt(collapse.majorityStmt, ind, tco, facts);
      }
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}switch (${s.scrut}.$) {\n`;
      iterCtors.forEach((c, ci) => {
        const label = collapse === null && ci === iterCtors.length - 1 ? 'default' : `case "${c.name}"`;
        out += `${ind}  ${label}: {\n${emitDestructuredArm(c, `${ind}    `)}${ind}  }\n`;
      });
      if (collapse !== null) {
        const dfltFacts = narrowAdtFactExclude(
          facts,
          s.scrut,
          ctors.map((c) => c.name),
          new Set(collapse.explicitCtors.map((c) => c.name)),
        );
        out += `${ind}  default: {\n${tsStmt(collapse.majorityStmt, `${ind}    `, tco, dfltFacts)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}
