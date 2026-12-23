// Rust statement emitter (let, bool-if fusion, and move/borrow/collapse match codegen).
import { adtCtors } from '../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  compilerState,
  extractBoolIfStmt,
  id,
  refuse,
  type Stmt,
  stmtReadsVar,
  stmtStructEq,
  tyName,
} from '../../phases/ir.js';
import { matchRecordTrmcStmt } from '../../phases/loop-superopt.js';
import {
  EMPTY_RS_SCOPE,
  rsBuildRemMoves,
  rsCanBindAsRef,
  rsCountRawOwnedExpr,
  rsCountTotalOwnedStmt,
  rsCountVarUsesStmt,
  rsHasLiveRefBorrow,
  rsIsCopyTy,
  type RsScope,
  type RsTcoCtx,
  rsTy,
  rsVarValidAsSliceInStmt,
} from './analysis.js';
import { rsExpr } from './emit-expr.js';
import {
  collectExprVarNames,
  rsBorrowStepSlots,
  rsEmitRecordTrmcStep,
  rsEmitRetTcoOrTrmc,
  substVarInExpr,
  tryUnEtaOwnedAdtMatch,
} from './tco-trmc.js';

export function rsStmt(
  s: Stmt,
  ind: string,
  tco: RsTcoCtx | null,
  moveSet: ReadonlySet<string> = new Set(),
  scope: RsScope = EMPTY_RS_SCOPE,
): string {
  const isRecTrmc = (st: Stmt): boolean =>
    tco?.recordTrmc !== undefined && matchRecordTrmcStmt(st, tco.name, tco.recordTrmc) !== null;
  if (tco?.recordTrmc !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return rsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind, moveSet, scope);
  }
  const bif = extractBoolIfStmt(s);
  if (bif !== null) {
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
    const tCode = rsStmt(curT, `${ind}  `, tco, nextMove, nextScope);
    if (!isRecTrmc(curF) && extractBoolIfStmt(curF) !== null) {
      const fCode = rsStmt(curF, ind, tco, nextMove, nextScope);
      if (fCode.startsWith(`${ind}if `)) {
        return `${ind}if ${condStr} {\n${tCode}${ind}} else ${fCode.slice(ind.length)}`;
      }
    }
    const fBodyCode = rsStmt(curF, `${ind}  `, tco, nextMove, nextScope);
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
      const extractIdents = (text: string): Set<string> => {
        const out = new Set<string>();
        const matches = text.match(/[A-Za-z_][A-Za-z0-9_]*/g);
        if (matches !== null) {
          for (const m of matches) out.add(m);
        }
        return out;
      };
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
        if (
          stmtBody.includes('{') ||
          stmtBody.includes('}') ||
          stmtBody.startsWith('let ') ||
          !stmtBody.endsWith(';')
        ) {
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
  switch (s.k) {
    case 'ret': {
      const tcoOut = rsEmitRetTcoOrTrmc(s, ind, tco, moveSet, scope);
      if (tcoOut !== null) return tcoOut;
      const rem = rsBuildRemMoves([s.e], 'exit', tco, scope);
      return `${ind}return ${rsExpr(s.e, moveSet, rem, scope)};\n`;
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
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (
        a: Arm | undefined,
        ind2: string,
        armMoves: ReadonlySet<string> = moveSet,
        armScope: RsScope = scope,
      ): string =>
        a !== undefined
          ? rsStmt(a.body, ind2, tco, armMoves, armScope)
          : s.dflt !== null
            ? rsStmt(s.dflt, ind2, tco, armMoves, armScope)
            : `${ind2}unreachable!()\n`;
      if (t.k === 'nat') {
        const z = arm('Zero');
        const p = arm('Succ');
        const pb = p?.binds[0];
        const usePred = pb !== undefined && stmtReadsVar(p?.body ?? s.dflt ?? undefined, pb.n);
        return `${ind}if ${s.scrut} == 0 {\n${body(z, `${ind}  `)}${ind}} else {\n${usePred && pb !== undefined ? `${ind}  let ${pb.n}: u64 = ${s.scrut} - 1;\n` : ''}${body(p, `${ind}  `)}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('Rust target does not support pattern matching directly on U32');
      const scrutRoot = scope.refRoots.get(s.scrut) ?? s.scrut;
      const formatMatchArm = (pat: string, decls: string, renderedBody: string): string => {
        if (decls === '') {
          const trimmed = renderedBody.trim();
          if (!trimmed.includes('\n') && (trimmed.startsWith('return ') || trimmed === 'unreachable!()')) {
            return `${ind}  ${pat} => ${trimmed.endsWith(';') ? trimmed.slice(0, -1) : trimmed},\n`;
          }
        }
        return `${ind}  ${pat} => {\n${decls}${renderedBody}${ind}  }\n`;
      };
      if (t.k === 'list') {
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
          const nilArm = formatMatchArm('List::Nil', '', body(arm('Nil'), `${ind}    `, nilMoves, nilScope));
          const conArm = formatMatchArm(
            `List::Con(${hPat}, ${tPat})`,
            unwrapDecls,
            body(c, `${ind}    `, unwrapMoves, unwrapScope),
          );
          return `${ind}match Rc::unwrap_or_clone(${s.scrut}) {\n${nilArm}${conArm}${ind}}\n`;
        }
        const conMoves = new Set(moveSet);
        const conOwned = new Set(scope.ownedVars);
        const conRefVars = new Set(scope.refVars);
        const conRefRoots = new Map(scope.refRoots);
        const conSliceVars = new Set(scope.sliceVars);
        const conExtRoots = new Set(scope.extRoots);
        const scrutIsExt =
          scope.sliceVars.has(s.scrut) || (scope.refVars.has(s.scrut) && scope.extRoots.has(scrutRoot));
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
        const nilArm = formatMatchArm('List::Nil', '', body(arm('Nil'), `${ind}    `, moveSet, scope));
        const conArm = formatMatchArm(
          `List::Con(${useH ? 'h__' : '_h__'}, ${useT ? 't__' : '_t__'})`,
          `${hDecl}${tDecl}`,
          body(c, `${ind}    `, conMoves, conScope),
        );
        return `${ind}match ${listTarget} {\n${nilArm}${conArm}${ind}}\n`;
      }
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
        if (unEta !== null) return rsStmt(unEta, ind, tco, moveSet, scope);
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
        const a = arm(c.name);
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
          return `${ind}let ${patStr} = ${target};\n${bindDecls}${body(a, ind, armMoves, armScope)}`;
        }
        out += formatMatchArm(patStr, bindDecls, body(a, `${ind}    `, armMoves, armScope));
      }
      if (collapse !== null) {
        const dfltMoves = new Set(moveSet);
        const dfltOwned = new Set(scope.ownedVars);
        if (moveMatch && !isCopyAdt) {
          dfltMoves.delete(s.scrut);
          dfltOwned.delete(s.scrut);
        }
        const dfltScope: RsScope = { ...scope, ownedVars: dfltOwned };
        out += formatMatchArm('_', '', rsStmt(collapse.majorityStmt, `${ind}    `, tco, dfltMoves, dfltScope));
      }
      return `${out}${ind}}\n`;
    }
  }
}
