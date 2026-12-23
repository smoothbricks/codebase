// Rust statement dispatcher (Record-TRMC step, bool-if, ret, let, unreachable, and match).
import { type Arm, extractBoolIfStmt, refuse, type Stmt, stmtReadsVar } from '../../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../../phases/loop-superopt.js';
import {
  EMPTY_RS_SCOPE,
  rsBuildRemMoves,
  rsCountRawOwnedExpr,
  rsCountTotalOwnedStmt,
  rsCountVarUsesStmt,
  rsIsCopyTy,
  type RsScope,
  type RsTcoCtx,
  rsTy,
} from '../analysis.js';
import { rsExpr } from '../emit-expr.js';
import { collectExprVarNames, rsEmitRecordTrmcStep, rsEmitRetTcoOrTrmc, substVarInExpr } from '../tco-trmc.js';
import { emitRsBoolIfStmt } from './bool-if.js';
import { refineBranchMoveSet } from './branch-moves.js';
import { emitRsAdtMatch } from './match-adt.js';
import { emitRsListMatch } from './match-list.js';

export function rsStmt(
  s: Stmt,
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string> = new Set(),
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, moveSet, scope);
  }
  const bif = extractBoolIfStmt(s);
  if (bif !== null) {
    return emitRsBoolIfStmt(bif, ind, tco, moveSet, scope, rsStmt);
  }
  switch (s.k) {
    case 'ret': {
      const tcoOut = rsEmitRetTcoOrTrmc(s, ind, tco, moveSet, scope);
      if (tcoOut !== null) return tcoOut;
      const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
      const exitScope: RsScope = scope.loopCarryParams.size > 0 ? { ...scope, allowLoopCarryMove: 'all' } : scope;
      return `${ind}return ${rsExpr(s.e, moveSet, rem, exitScope)};\n`;
    }
    case 'let': {
      // Single-use owned `let`-before-`ret` sink/inline when `s.e` moves a var `v` that `s.body` only borrows.
      if (
        s.body.k === 'ret' &&
        rsCountVarUsesStmt(s.body, s.n, tco, true) === 1 &&
        rsCountTotalOwnedStmt(s.body, s.n, tco, scope.selfRoSlots) === 1
      ) {
        const rhsVars = new Set<string>();
        collectExprVarNames(s.e, rhsVars);
        let unlocksBorrowBeforeMove = false;
        for (const v of rhsVars) {
          if (
            v !== s.n &&
            scope.ownedVars.has(v) &&
            !scope.refVars.has(v) &&
            !scope.sliceVars.has(v) &&
            rsCountRawOwnedExpr(s.e, v) > 0 &&
            stmtReadsVar(s.body, v) &&
            rsCountTotalOwnedStmt(s.body, v, tco, scope.selfRoSlots) === 0
          ) {
            unlocksBorrowBeforeMove = true;
            break;
          }
        }
        if (unlocksBorrowBeforeMove) {
          return rsStmt({ k: 'ret', e: substVarInExpr(s.body.e, s.n, s.e) }, ind, tco, moveSet, scope);
        }
      }
      const rem = rsBuildRemMoves([s.e], s.body, tco, scope, undefined, s.n);
      const movedNow = [...rem.keys()];
      const rhs = rsExpr(s.e, moveSet, rem, scope);
      const nextMove = new Set(moveSet);
      const nextOwned = new Set(scope.ownedVars);
      for (const mv of movedNow) {
        nextMove.delete(mv);
        nextOwned.delete(mv);
      }
      nextMove.delete(s.n);
      if (!rsIsCopyTy(s.ty) && rsCountVarUsesStmt(s.body, s.n, tco) === 1) nextMove.add(s.n);
      nextOwned.add(s.n);
      const nextRefVars = new Set(scope.refVars);
      nextRefVars.delete(s.n);
      const nextRefRoots = new Map(scope.refRoots);
      nextRefRoots.delete(s.n);
      const nextSliceVars = new Set(scope.sliceVars);
      nextSliceVars.delete(s.n);
      const nextExtRoots = new Set(scope.extRoots);
      nextExtRoots.delete(s.n);
      const nextScope: RsScope = {
        ...scope,
        ownedVars: nextOwned,
        refVars: nextRefVars,
        refRoots: nextRefRoots,
        sliceVars: nextSliceVars,
        extRoots: nextExtRoots,
      };
      return `${ind}let ${s.n}: ${rsTy(s.ty)} = ${rhs};\n${rsStmt(s.body, ind, tco, nextMove, nextScope)}`;
    }
    case 'unreachable':
      return `${ind}unreachable!()\n`;
    case 'match': {
      const t = s.ty;
      if (t.k === 'u32') return refuse('Rust target does not support pattern matching directly on U32');
      if (t.k === 'list') return emitRsListMatch(s, t, ind, tco, moveSet, scope, rsStmt);
      if (t.k === 'adt') return emitRsAdtMatch(s, t, ind, tco, moveSet, scope, rsStmt);
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string => {
        const target = a !== undefined ? a.body : s.dflt;
        if (target === null) return `${ind2}unreachable!()\n`;
        return rsStmt(target, ind2, tco, refineBranchMoveSet(target, moveSet, scope, tco), scope);
      };
      if (t.k === 'nat') {
        const z = arm('Zero');
        const p = arm('Succ');
        const pb = p?.binds[0];
        const usePred = pb !== undefined && stmtReadsVar(p?.body ?? s.dflt ?? undefined, pb.n);
        return `${ind}if ${s.scrut} == 0 {\n${body(z, `${ind}  `)}${ind}} else {\n${usePred && pb !== undefined ? `${ind}  let ${pb.n}: u64 = ${s.scrut} - 1;\n` : ''}${body(p, `${ind}  `)}${ind}}\n`;
      }
      return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
    }
  }
}
