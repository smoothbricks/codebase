// Rust ADT match emitter (un-eta, move/borrow match, &List<T> slice pre-deref, and majority wildcard collapse).
import { adtCtors } from '../../../phases/frontend.js';
import {
  type AdtTy,
  analyzeAdtMatchCollapse,
  type Arm,
  compilerState,
  id,
  type Stmt,
  stmtReadsVar,
  tyName,
} from '../../../phases/ir.js';
import {
  rsCanBindAsRef,
  rsCountVarUsesStmt,
  rsHasLiveRefBorrow,
  rsIsCopyTy,
  type RsScope,
  type RsTcoCtx,
  rsTy,
  rsVarValidAsSliceInStmt,
} from '../analysis.js';
import { tryUnEtaOwnedAdtMatch } from '../tco-trmc.js';
import type { RsStmtFn } from './bool-if.js';
import { formatRsMatchArm, refineBranchMoveSet } from './branch-moves.js';

export function emitRsAdtMatch(
  s: Stmt & { readonly k: 'match' },
  t: AdtTy,
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string>,
  scope: RsScope,
  emitStmt: RsStmtFn,
): string {
  const armByCtor = new Map<string, Arm>();
  for (const a of s.arms) armByCtor.set(a.ctor, a);
  const renderArm = (a: Arm | undefined, ind2: string, baseMoves: ReadonlySet<string>, armScope: RsScope): string => {
    const target = a !== undefined ? a.body : s.dflt;
    if (target === null) return `${ind2}unreachable!()\n`;
    return emitStmt(target, ind2, tco, refineBranchMoveSet(target, baseMoves, armScope, tco), armScope);
  };

  const scrutRoot = scope.refRoots.get(s.scrut) ?? s.scrut;
  const an = tyName(t);
  const ctors = adtCtors(t);
  const isRec = compilerState.recursiveAdts.has(an);
  const isCopyAdt = rsIsCopyTy(t);
  const isRefScrut = scope.refVars.has(s.scrut);
  const scrutIsExt = isRefScrut && scope.extRoots.has(scrutRoot);
  const extLt = scrutIsExt ? scope.sliceLifetime : '';
  const includeUnchanged = tco !== null && scope.loopCarryParams.has(s.scrut);

  if (
    !isRec &&
    !isCopyAdt &&
    !isRefScrut &&
    !includeUnchanged &&
    scope.ownedVars.has(s.scrut) &&
    !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
    rsCountVarUsesStmt(s, s.scrut, tco, false) > 1
  ) {
    const unEta = tryUnEtaOwnedAdtMatch(s, t, ctors, tco, scope.selfRoSlots);
    if (unEta !== null) return emitStmt(unEta, ind, tco, moveSet, scope);
  }

  const moveMatch =
    !isRec &&
    !isRefScrut &&
    (isCopyAdt ||
      (scope.ownedVars.has(s.scrut) &&
        !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
        rsCountVarUsesStmt(s, s.scrut, tco, includeUnchanged) === 1));
  const target = isRec
    ? isRefScrut
      ? `&**${s.scrut}`
      : `&*${s.scrut}`
    : isRefScrut || moveMatch
      ? s.scrut
      : `&${s.scrut}`;

  const collapse = analyzeAdtMatchCollapse(s, ctors);
  const isSingleCtorLet = ctors.length === 1 && collapse === null;
  const bindInd = isSingleCtorLet ? ind : `${ind}    `;
  const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
  let out = isSingleCtorLet ? '' : `${ind}match ${target} {\n`;

  for (const c of iterCtors) {
    const a = armByCtor.get(c.name);
    const aBody = a?.body ?? s.dflt ?? undefined;
    const patNames = new Map<number, string>();
    const seenPatNames = new Set<string>();
    const armMoves = new Set(moveSet);
    const armOwned = new Set(scope.ownedVars);
    const armRefVars = new Set(scope.refVars);
    const armRefRoots = new Map(scope.refRoots);
    const armSliceVars = new Set(scope.sliceVars);
    const armExtRoots = new Set(scope.extRoots);
    if (moveMatch && !isCopyAdt) {
      armMoves.delete(s.scrut);
      armOwned.delete(s.scrut);
    }
    let bindDecls = '';
    a?.binds.forEach((b, i) => {
      armMoves.delete(b.n);
      armOwned.delete(b.n);
      armRefVars.delete(b.n);
      armRefRoots.delete(b.n);
      armSliceVars.delete(b.n);
      armExtRoots.delete(b.n);
      if (stmtReadsVar(aBody, b.n)) {
        const canDirectPat =
          /^[a-z_]/.test(b.n) && b.n !== '_' && !seenPatNames.has(b.n) && !scope.mutatedParams.has(b.n);
        if (moveMatch) {
          armOwned.add(b.n);
          if (!rsIsCopyTy(b.ty) && rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
          if (canDirectPat) {
            seenPatNames.add(b.n);
            patNames.set(i, b.n);
          } else {
            patNames.set(i, `f${i}__`);
            bindDecls += `${bindInd}let ${b.n}: ${rsTy(b.ty)} = f${i}__;\n`;
          }
        } else if (rsIsCopyTy(b.ty)) {
          armOwned.add(b.n);
          patNames.set(i, `f${i}__`);
          bindDecls += `${bindInd}let ${b.n}: ${rsTy(b.ty)} = *f${i}__;\n`;
        } else if (
          scrutIsExt &&
          b.ty.k === 'list' &&
          !scope.mutatedParams.has(b.n) &&
          rsCountVarUsesStmt(aBody, b.n, tco) > 1 &&
          rsVarValidAsSliceInStmt(aBody, b.n, tco, scope.selfRoSlots)
        ) {
          armSliceVars.add(b.n);
          armExtRoots.add(b.n);
          patNames.set(i, `f${i}__`);
          bindDecls += `${bindInd}let ${b.n}: &${scope.sliceLifetime}List<${rsTy(b.ty.el)}> = &**f${i}__;\n`;
        } else if (!scope.mutatedParams.has(b.n) && rsCanBindAsRef(aBody, b.n, tco, scope.selfRoSlots)) {
          armRefVars.add(b.n);
          armRefRoots.set(b.n, scrutRoot);
          if (scrutIsExt) armExtRoots.add(b.n);
          if (canDirectPat) {
            seenPatNames.add(b.n);
            patNames.set(i, b.n);
          } else {
            patNames.set(i, `f${i}__`);
            bindDecls += `${bindInd}let ${b.n}: &${extLt}${rsTy(b.ty)} = f${i}__;\n`;
          }
        } else {
          armOwned.add(b.n);
          if (rsCountVarUsesStmt(aBody, b.n, tco) === 1) armMoves.add(b.n);
          patNames.set(i, `f${i}__`);
          bindDecls += `${bindInd}let ${b.n}: ${rsTy(b.ty)} = f${i}__.clone();\n`;
        }
      }
    });
    const fs = c.fields.map((_, i) => patNames.get(i) ?? `_f${i}__`);
    const armScope: RsScope = {
      ...scope,
      ownedVars: armOwned,
      refVars: armRefVars,
      refRoots: armRefRoots,
      sliceVars: armSliceVars,
      extRoots: armExtRoots,
    };
    const patStr = `${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''}`;
    if (isSingleCtorLet) {
      return `${ind}let ${patStr} = ${target};\n${bindDecls}${renderArm(a, ind, armMoves, armScope)}`;
    }
    out += formatRsMatchArm(ind, patStr, bindDecls, renderArm(a, `${ind}    `, armMoves, armScope));
  }

  if (collapse !== null) {
    const dfltMoves = new Set(moveSet);
    const dfltOwned = new Set(scope.ownedVars);
    if (moveMatch && !isCopyAdt) {
      dfltMoves.delete(s.scrut);
      dfltOwned.delete(s.scrut);
    }
    const dfltScope: RsScope = { ...scope, ownedVars: dfltOwned };
    const narrowedDflt = refineBranchMoveSet(collapse.majorityStmt, dfltMoves, dfltScope, tco);
    out += formatRsMatchArm(ind, '_', '', emitStmt(collapse.majorityStmt, `${ind}    `, tco, narrowedDflt, dfltScope));
  }
  return `${out}${ind}}\n`;
}
