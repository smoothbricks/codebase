// Short-circuit boolean-if chain fusion, boolean return simplification, and loop-tail sinking.
import { extractBoolIfStmt, type Stmt, stmtStructEq } from '../../../phases/ir.js';

type BoolIfStmt = NonNullable<ReturnType<typeof extractBoolIfStmt>>;
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import { rsBuildRemMoves, type RsScope, type RsTcoCtx } from '../analysis.js';
import { rsExpr } from '../emit-expr.js';
import { refineBranchMoveSet } from './branch-moves.js';

export type RsStmtFn = (
  s: Stmt,
  ind: string,
  tco: RsTcoCtx | null,
  moveSet?: ReadonlySet<string>,
  scope?: RsScope,
) => string;

function extractIdents(text: string): Set<string> {
  const out = new Set<string>();
  const matches = text.match(/[A-Za-z_][A-Za-z0-9_]*/g);
  if (matches !== null) {
    for (const m of matches) out.add(m);
  }
  return out;
}

export function emitRsBoolIfStmt(
  bif: BoolIfStmt,
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string>,
  scope: RsScope,
  emitStmt: RsStmtFn,
): string {
  const isRecTrmc = (st: Stmt): boolean =>
    tco?.recordTrmc !== undefined && matchRecordTrmcStmt(st, tco.name, tco.recordTrmc) !== null;

  const rem0 = rsBuildRemMoves([bif.condExpr], bif.matchStmt, tco, scope, undefined, bif.letName ?? undefined);
  const movedNow = [...rem0.keys()];
  const conds: string[] = [rsExpr(bif.condExpr, moveSet, rem0, scope)];
  let curT = bif.tArm;
  let curF = bif.fArm;
  let joinOp: '&&' | '||' = '&&';
  if (movedNow.length === 0) {
    for (;;) {
      if (isRecTrmc(curT)) break;
      const inner = extractBoolIfStmt(curT);
      if (inner === null || !stmtStructEq(inner.fArm, curF)) break;
      const remI = rsBuildRemMoves(
        [inner.condExpr],
        inner.matchStmt,
        tco,
        scope,
        undefined,
        inner.letName ?? undefined,
      );
      if (remI.size > 0) break;
      conds.push(rsExpr(inner.condExpr, moveSet, remI, scope));
      curT = inner.tArm;
    }
    if (conds.length === 1) {
      for (;;) {
        if (isRecTrmc(curF)) break;
        const inner = extractBoolIfStmt(curF);
        if (inner === null || !stmtStructEq(inner.tArm, curT)) break;
        const remI = rsBuildRemMoves(
          [inner.condExpr],
          inner.matchStmt,
          tco,
          scope,
          undefined,
          inner.letName ?? undefined,
        );
        if (remI.size > 0) break;
        joinOp = '||';
        conds.push(rsExpr(inner.condExpr, moveSet, remI, scope));
        curF = inner.fArm;
      }
    }
  }
  const condStr = conds.length === 1 ? (conds[0] ?? 'false') : conds.map((c) => `(${c})`).join(` ${joinOp} `);
  const nextMove = new Set(moveSet);
  const nextOwned = new Set(scope.ownedVars);
  for (const mv of movedNow) {
    nextMove.delete(mv);
    nextOwned.delete(mv);
  }
  const nextScope: RsScope = { ...scope, ownedVars: nextOwned };
  const tMoves = refineBranchMoveSet(curT, nextMove, nextScope, tco);
  const fMoves = refineBranchMoveSet(curF, nextMove, nextScope, tco);
  const tCode = emitStmt(curT, `${ind}  `, tco, tMoves, nextScope);
  if (!isRecTrmc(curF) && extractBoolIfStmt(curF) !== null) {
    const fCode = emitStmt(curF, ind, tco, fMoves, nextScope);
    if (fCode.startsWith(`${ind}if `)) {
      return `${ind}if ${condStr} {\n${tCode}${ind}} else ${fCode.slice(ind.length)}`;
    }
  }
  const fBodyCode = emitStmt(curF, `${ind}  `, tco, fMoves, nextScope);
  const tTrim = tCode.trim();
  const fTrim = fBodyCode.trim();
  if (
    !tTrim.includes('\n') &&
    !fTrim.includes('\n') &&
    tTrim.startsWith('return ') &&
    tTrim.endsWith(';') &&
    fTrim.startsWith('return ') &&
    fTrim.endsWith(';')
  ) {
    const tVal = tTrim.slice(7, -1);
    const fVal = fTrim.slice(7, -1);
    if (!tVal.includes('{') && !fVal.includes('{')) {
      if (tVal === 'false' && fVal === 'true') return `${ind}return !(${condStr});\n`;
      if (tVal === 'true' && fVal === 'false') return `${ind}return ${condStr};\n`;
      if (fVal === 'false') return `${ind}return (${condStr}) && (${tVal});\n`;
      if (tVal === 'true') return `${ind}return (${condStr}) || (${fVal});\n`;
      if (fVal === 'true') return `${ind}return (!(${condStr})) || (${tVal});\n`;
      if (tVal === 'false') return `${ind}return (!(${condStr})) && (${fVal});\n`;
    }
    const oneLine = `${ind}return if ${condStr} { ${tVal} } else { ${fVal} };`;
    if (oneLine.length <= 96) return `${oneLine}\n`;
  }
  const armPrefix = `${ind}  `;
  if (tCode.endsWith(`${armPrefix}continue;\n`) && fBodyCode.endsWith(`${armPrefix}continue;\n`)) {
    const tLines = tCode.slice(0, -1).split('\n');
    const fLines = fBodyCode.slice(0, -1).split('\n');
    const sharedTail: string[] = [];
    while (tLines.length > 0 && fLines.length > 0) {
      let tl = tLines[tLines.length - 1];
      let fl = fLines[fLines.length - 1];
      if (tl !== fl && tLines[0] !== undefined && tLines[0] === fLines[0] && tLines[0].startsWith(armPrefix)) {
        const headStmt = tLines[0].slice(armPrefix.length);
        if (
          !headStmt.includes('{') &&
          !headStmt.includes('}') &&
          !headStmt.startsWith('let ') &&
          headStmt.includes(' = ') &&
          headStmt.endsWith(';')
        ) {
          const restText = [...tLines.slice(1), ...fLines.slice(1)].join('\n');
          if (!/\b(return|continue|break)\b/.test(restText)) {
            const headIds = extractIdents(headStmt);
            const restIds = extractIdents(restText);
            let disjoint = true;
            for (const idTok of headIds) {
              if (restIds.has(idTok)) {
                disjoint = false;
                break;
              }
            }
            if (disjoint) {
              const movedT = tLines.shift();
              const movedF = fLines.shift();
              if (movedT !== undefined && movedF !== undefined) {
                tLines.push(movedT);
                fLines.push(movedF);
                tl = tLines[tLines.length - 1];
                fl = fLines[fLines.length - 1];
              }
            }
          }
        }
      }
      if (tl === undefined || tl !== fl || !tl.startsWith(armPrefix)) break;
      const stmtBody = tl.slice(armPrefix.length);
      if (stmtBody.includes('{') || stmtBody.includes('}') || stmtBody.startsWith('let ') || !stmtBody.endsWith(';')) {
        break;
      }
      tLines.pop();
      fLines.pop();
      sharedTail.push(`${ind}${stmtBody}`);
    }
    if (sharedTail.length > 0) {
      sharedTail.reverse();
      const tailBlock = `${sharedTail.join('\n')}\n`;
      if (fLines.length === 0 && tLines.length > 0) {
        return `${ind}if ${condStr} {\n${tLines.join('\n')}\n${ind}}\n${tailBlock}`;
      }
      if (tLines.length === 0 && fLines.length > 0) {
        return `${ind}if !(${condStr}) {\n${fLines.join('\n')}\n${ind}}\n${tailBlock}`;
      }
      if (tLines.length > 0 && fLines.length > 0) {
        return `${ind}if ${condStr} {\n${tLines.join('\n')}\n${ind}} else {\n${fLines.join('\n')}\n${ind}}\n${tailBlock}`;
      }
    }
  }
  return `${ind}if ${condStr} {\n${tCode}${ind}} else {\n${fBodyCode}${ind}}\n`;
}
