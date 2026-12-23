// Rust List<T> match emitter (Rc::unwrap_or_clone move destructuring & zero-clone &'a List<T> slice binding).
import { type Arm, type Stmt, stmtReadsVar, type Ty } from '../../../phases/ir.js';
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
import { rsBorrowStepSlots } from '../tco-trmc.js';
import type { RsStmtFn } from './bool-if.js';
import { formatRsMatchArm, refineBranchMoveSet } from './branch-moves.js';

export function emitRsListMatch(
  s: Stmt & { readonly k: 'match' },
  t: Ty & { readonly k: 'list' },
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string>,
  scope: RsScope,
  emitStmt: RsStmtFn,
): string {
  const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
  const renderArm = (a: Arm | undefined, ind2: string, baseMoves: ReadonlySet<string>, armScope: RsScope): string => {
    const target = a !== undefined ? a.body : s.dflt;
    if (target === null) return `${ind2}unreachable!()\n`;
    return emitStmt(target, ind2, tco, refineBranchMoveSet(target, baseMoves, armScope, tco), armScope);
  };

  const scrutRoot = scope.refRoots.get(s.scrut) ?? s.scrut;
  const c = arm('Con');
  const [hb, tb] = c?.binds ?? [];
  const cBody = c?.body ?? s.dflt ?? undefined;
  const useH = hb !== undefined && stmtReadsVar(cBody, hb.n);
  const useT = tb !== undefined && stmtReadsVar(cBody, tb.n);
  const includeUnchangedList = tco !== null && scope.loopCarryParams.has(s.scrut);
  const canMoveOwnedList =
    !scope.sliceVars.has(s.scrut) &&
    !scope.refVars.has(s.scrut) &&
    scope.ownedVars.has(s.scrut) &&
    !rsHasLiveRefBorrow(s, s.scrut, scope.refRoots) &&
    rsCountVarUsesStmt(s, s.scrut, tco, includeUnchangedList) === 1;
  const hWouldClone =
    useH &&
    hb !== undefined &&
    !rsIsCopyTy(hb.ty) &&
    (scope.mutatedParams.has(hb.n) || !rsCanBindAsRef(cBody, hb.n, tco, rsBorrowStepSlots(scope)));
  const tWouldClone =
    useT &&
    tb !== undefined &&
    (scope.mutatedParams.has(tb.n) || !rsCanBindAsRef(cBody, tb.n, tco, rsBorrowStepSlots(scope)));

  if (canMoveOwnedList && (hWouldClone || tWouldClone) && (useH || rsIsCopyTy(t.el)) && (useT || hWouldClone)) {
    const nilMoves = new Set(moveSet);
    const nilOwned = new Set(scope.ownedVars);
    nilMoves.delete(s.scrut);
    nilOwned.delete(s.scrut);
    const nilScope: RsScope = { ...scope, ownedVars: nilOwned };
    const unwrapMoves = new Set(nilMoves);
    const unwrapOwned = new Set(nilOwned);
    const unwrapRefs = new Set(scope.refVars);
    const unwrapRoots = new Map(scope.refRoots);
    const unwrapSlices = new Set(scope.sliceVars);
    const unwrapExt = new Set(scope.extRoots);
    let hPat = '_h__';
    let tPat = '_t__';
    let unwrapDecls = '';
    if (hb !== undefined) {
      unwrapMoves.delete(hb.n);
      unwrapOwned.delete(hb.n);
      unwrapRefs.delete(hb.n);
      unwrapRoots.delete(hb.n);
      unwrapSlices.delete(hb.n);
      unwrapExt.delete(hb.n);
      if (useH) {
        unwrapOwned.add(hb.n);
        if (!rsIsCopyTy(hb.ty) && rsCountVarUsesStmt(cBody, hb.n, tco) === 1) unwrapMoves.add(hb.n);
        if (/^[a-z_]/.test(hb.n) && hb.n !== '_' && !scope.mutatedParams.has(hb.n)) {
          hPat = hb.n;
        } else {
          hPat = 'h__';
          unwrapDecls += `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = h__;\n`;
        }
      }
    }
    if (tb !== undefined) {
      unwrapMoves.delete(tb.n);
      unwrapOwned.delete(tb.n);
      unwrapRefs.delete(tb.n);
      unwrapRoots.delete(tb.n);
      unwrapSlices.delete(tb.n);
      unwrapExt.delete(tb.n);
      if (useT) {
        unwrapOwned.add(tb.n);
        if (rsCountVarUsesStmt(cBody, tb.n, tco) === 1) unwrapMoves.add(tb.n);
        if (/^[a-z_]/.test(tb.n) && tb.n !== '_' && tb.n !== hPat && !scope.mutatedParams.has(tb.n)) {
          tPat = tb.n;
        } else {
          tPat = 't__';
          unwrapDecls += `${ind}    let ${tb.n}: ${rsTy(tb.ty)} = t__;\n`;
        }
      }
    }
    const unwrapScope: RsScope = {
      ...scope,
      ownedVars: unwrapOwned,
      refVars: unwrapRefs,
      refRoots: unwrapRoots,
      sliceVars: unwrapSlices,
      extRoots: unwrapExt,
    };
    const nilArm = formatRsMatchArm(ind, 'List::Nil', '', renderArm(arm('Nil'), `${ind}    `, nilMoves, nilScope));
    const conArm = formatRsMatchArm(
      ind,
      `List::Con(${hPat}, ${tPat})`,
      unwrapDecls,
      renderArm(c, `${ind}    `, unwrapMoves, unwrapScope),
    );
    return `${ind}match Rc::unwrap_or_clone(${s.scrut}) {\n${nilArm}${conArm}${ind}}\n`;
  }

  const conMoves = new Set(moveSet);
  const conOwned = new Set(scope.ownedVars);
  const conRefVars = new Set(scope.refVars);
  const conRefRoots = new Map(scope.refRoots);
  const conSliceVars = new Set(scope.sliceVars);
  const conExtRoots = new Set(scope.extRoots);
  const scrutIsExt = scope.sliceVars.has(s.scrut) || (scope.refVars.has(s.scrut) && scope.extRoots.has(scrutRoot));
  const extLt = scrutIsExt ? scope.sliceLifetime : '';
  let hDecl = '';
  let tDecl = '';
  if (hb !== undefined) {
    conMoves.delete(hb.n);
    conOwned.delete(hb.n);
    conRefVars.delete(hb.n);
    conRefRoots.delete(hb.n);
    conSliceVars.delete(hb.n);
    conExtRoots.delete(hb.n);
    if (useH) {
      if (rsIsCopyTy(hb.ty)) {
        conOwned.add(hb.n);
        hDecl = `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = *h__;\n`;
      } else if (!scope.mutatedParams.has(hb.n) && rsCanBindAsRef(cBody, hb.n, tco, rsBorrowStepSlots(scope))) {
        conRefVars.add(hb.n);
        conRefRoots.set(hb.n, scrutRoot);
        if (scrutIsExt) conExtRoots.add(hb.n);
        hDecl = `${ind}    let ${hb.n}: &${extLt}${rsTy(hb.ty)} = h__;\n`;
      } else {
        conOwned.add(hb.n);
        if (rsCountVarUsesStmt(cBody, hb.n, tco) === 1) conMoves.add(hb.n);
        hDecl = `${ind}    let ${hb.n}: ${rsTy(hb.ty)} = h__.clone();\n`;
      }
    }
  }
  if (tb !== undefined) {
    conMoves.delete(tb.n);
    conOwned.delete(tb.n);
    conRefVars.delete(tb.n);
    conRefRoots.delete(tb.n);
    conSliceVars.delete(tb.n);
    conExtRoots.delete(tb.n);
    if (useT) {
      if (
        scrutIsExt &&
        !scope.mutatedParams.has(tb.n) &&
        rsVarValidAsSliceInStmt(cBody, tb.n, tco, scope.selfRoSlots)
      ) {
        conSliceVars.add(tb.n);
        conExtRoots.add(tb.n);
        tDecl = `${ind}    let ${tb.n}: &${scope.sliceLifetime}List<${rsTy(t.el)}> = &**t__;\n`;
      } else if (!scope.mutatedParams.has(tb.n) && rsCanBindAsRef(cBody, tb.n, tco, rsBorrowStepSlots(scope))) {
        conRefVars.add(tb.n);
        conRefRoots.set(tb.n, scrutRoot);
        if (scrutIsExt) conExtRoots.add(tb.n);
        tDecl = `${ind}    let ${tb.n}: &${extLt}${rsTy(tb.ty)} = t__;\n`;
      } else {
        conOwned.add(tb.n);
        if (rsCountVarUsesStmt(cBody, tb.n, tco) === 1) conMoves.add(tb.n);
        tDecl = `${ind}    let ${tb.n}: ${rsTy(tb.ty)} = t__.clone();\n`;
      }
    }
  }
  const conScope: RsScope = {
    ...scope,
    ownedVars: conOwned,
    refVars: conRefVars,
    refRoots: conRefRoots,
    sliceVars: conSliceVars,
    extRoots: conExtRoots,
  };
  const listTarget = scope.sliceVars.has(s.scrut)
    ? s.scrut
    : scope.refVars.has(s.scrut)
      ? `&**${s.scrut}`
      : `&*${s.scrut}`;
  const nilArm = formatRsMatchArm(ind, 'List::Nil', '', renderArm(arm('Nil'), `${ind}    `, moveSet, scope));
  const conArm = formatRsMatchArm(
    ind,
    `List::Con(${useH ? 'h__' : '_h__'}, ${useT ? 't__' : '_t__'})`,
    `${hDecl}${tDecl}`,
    renderArm(c, `${ind}    `, conMoves, conScope),
  );
  return `${ind}match ${listTarget} {\n${nilArm}${conArm}${ind}}\n`;
}
