// Rust function and &'a List<T> / &'a Adt / &Rc<List<T>> worker emission.
import { type Expr, type Fn, id, refuse, type Stmt } from '../../phases/ir.js';
import {
  collectMutatedLoopParams,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../../phases/loop-superopt.js';
import {
  activeRsRules,
  rsCountTotalOwnedStmt,
  rsCountVarUsesStmt,
  rsIsCopyTy,
  type RsScope,
  type RsTcoCtx,
  rsTy,
} from './analysis.js';
import { rsEmitCowListPubFn, rsEmitCowSnocRoWorker } from './cow-list-trmc.js';
import { rsExpr } from './emit-expr.js';
import { rsStmt } from './emit-stmt.js';
import { rsTcoCtxForFn } from './types.js';

export { rsExpr } from './emit-expr.js';
export { rsStmt } from './emit-stmt.js';

function detectRefCursorLoopSlots(
  f: Fn,
  tco: RsTcoCtx | null,
  roSlots: ReadonlySet<number>,
  mutatedParams: ReadonlySet<string>,
): Set<number> {
  const out = new Set<number>();
  if (tco === null) return out;
  f.params.forEach((param, idx) => {
    if (roSlots.has(idx) || param.ty.k !== 'list' || !mutatedParams.has(param.name)) return;
    let valid = true;
    let sawTailStep = false;
    const checkSelfArgs = (selfArgs: readonly Expr[], tails: ReadonlySet<string>): void => {
      const arg = selfArgs[idx];
      if (arg === undefined || arg.k !== 'var' || !tails.has(arg.n)) {
        valid = false;
        return;
      }
      if (arg.n !== param.name) sawTailStep = true;
    };
    const walk = (st: Stmt | undefined, tails: ReadonlySet<string>): void => {
      if (!valid || st === undefined) return;
      if (tco.recordTrmc !== undefined) {
        const recStep = matchRecordTrmcStmt(st, tco.name, tco.recordTrmc);
        if (recStep !== null) {
          checkSelfArgs(recStep.selfArgs, tails);
          return;
        }
      }
      switch (st.k) {
        case 'unreachable':
          return;
        case 'let':
          if (st.n === param.name || tails.has(st.n)) {
            valid = false;
            return;
          }
          walk(st.body, tails);
          return;
        case 'match': {
          const scrutInTails = tails.has(st.scrut) && st.ty.k === 'list';
          for (const a of st.arms) {
            if (a.binds.some((b) => b.n === param.name || tails.has(b.n))) {
              valid = false;
              return;
            }
            let nextTails = tails;
            if (scrutInTails && a.ctor === 'Con' && a.binds[1] !== undefined && !mutatedParams.has(a.binds[1].n)) {
              const s = new Set(tails);
              s.add(a.binds[1].n);
              nextTails = s;
            }
            walk(a.body, nextTails);
          }
          if (st.dflt !== null) walk(st.dflt, tails);
          return;
        }
        case 'ret': {
          if (st.e.k === 'call' && st.e.f === tco.name) {
            checkSelfArgs(st.e.args, tails);
            return;
          }
          if (tco.trmcElTy !== undefined) {
            if (st.e.k === 'cons' && st.e.t.k === 'call' && st.e.t.f === tco.name) {
              checkSelfArgs(st.e.t.args, tails);
              return;
            }
            if (st.e.k === 'append' && st.e.b.k === 'call' && st.e.b.f === tco.name) {
              checkSelfArgs(st.e.b.args, tails);
              return;
            }
          }
          if (tco.optionTrmc !== undefined) {
            const step = matchOptionTrmcStep(st.e, tco.name, tco.optionTrmc);
            if (step !== null) {
              checkSelfArgs(step.selfArgs, tails);
              return;
            }
          }
          if (tco.rightFold !== undefined && tco.recordRetTy !== undefined) {
            const step = matchRightFoldStep(st.e, tco.name, tco.rightFold);
            if (step !== null) {
              checkSelfArgs(step.selfArgs, tails);
              return;
            }
          }
          return;
        }
      }
    };
    walk(f.body, new Set([param.name]));
    if (!valid || !sawTailStep) return;
    const probeBorrowSlots = new Set<number>(roSlots);
    probeBorrowSlots.add(idx);
    if (rsCountTotalOwnedStmt(f.body, param.name, tco, probeBorrowSlots) <= 1) {
      out.add(idx);
    }
  });
  return out;
}

function rsEmitSingleFnBody(f: Fn, rawRoSlots: ReadonlySet<number>, splitRoWorker: boolean): string {
  const roKinds = activeRsRules.roParamKinds.get(f.name);
  const mutatedParams = collectMutatedLoopParams(f);
  const roSlots = splitRoWorker
    ? rawRoSlots
    : new Set(
        Array.from(rawRoSlots).filter((idx) => {
          const p = f.params[idx];
          return p !== undefined && mutatedParams.has(p.name);
        }),
      );
  const hasRo = roSlots.size > 0;
  const sliceLifetime = splitRoWorker ? "'a " : '';
  const refCursorSlots = detectRefCursorLoopSlots(f, rsTcoCtxForFn(f), roSlots, mutatedParams);
  const ownedParams = new Set<string>();
  const loopOwnedParams = new Set<string>();
  const sliceParams = new Set<string>();
  const adtRefParams = new Set<string>();
  const loopRefParams = new Set<string>();
  const initRefRoots = new Map<string, string>();
  const loopRefRoots = new Map<string, string>();
  const extRoots = new Set<string>();

  f.params.forEach((x, idx) => {
    if (roSlots.has(idx)) {
      const kind = roKinds?.get(idx) ?? 'list';
      if (kind === 'adt') {
        adtRefParams.add(x.name);
        loopRefParams.add(x.name);
        initRefRoots.set(x.name, x.name);
        loopRefRoots.set(x.name, x.name);
      } else {
        sliceParams.add(x.name);
      }
      extRoots.add(x.name);
    } else if (refCursorSlots.has(idx)) {
      ownedParams.add(x.name);
      loopRefParams.add(x.name);
      loopRefRoots.set(x.name, x.name);
    } else {
      ownedParams.add(x.name);
      loopOwnedParams.add(x.name);
    }
  });
  if (f.tailRecursive && f.additiveAcc !== undefined) {
    loopOwnedParams.add(f.additiveAcc.name);
    mutatedParams.add(f.additiveAcc.name);
  }

  const loopScope: RsScope = {
    ownedVars: loopOwnedParams,
    loopCarryParams: loopOwnedParams,
    mutatedParams,
    refVars: loopRefParams,
    refRoots: loopRefRoots,
    sliceVars: sliceParams,
    extRoots,
    selfRoSlots: roSlots,
    selfRefCursorSlots: refCursorSlots,
    sliceLifetime,
  };
  const nonLoopScope: RsScope = {
    ownedVars: ownedParams,
    loopCarryParams: new Set(),
    mutatedParams: new Set(),
    refVars: adtRefParams,
    refRoots: initRefRoots,
    sliceVars: sliceParams,
    extRoots,
    selfRoSlots: new Set(),
    sliceLifetime,
  };
  const calcLoopMoves = (tco: RsTcoCtx): Set<string> => {
    const m = new Set<string>();
    f.params.forEach((x, idx) => {
      if (roSlots.has(idx) || refCursorSlots.has(idx) || rsIsCopyTy(x.ty)) return;
      if (rsCountVarUsesStmt(f.body, x.name, tco, true) === 1) m.add(x.name);
    });
    if (f.additiveAcc !== undefined && !rsIsCopyTy(f.additiveAcc.ty)) {
      if (rsCountVarUsesStmt(f.body, f.additiveAcc.name, tco, true) === 1) m.add(f.additiveAcc.name);
    }
    return m;
  };
  const fmtParamType = (idx: number, ty: Fn['params'][number]['ty']): string => {
    if (!splitRoWorker || !roSlots.has(idx)) return rsTy(ty);
    const kind = roKinds?.get(idx) ?? 'list';
    if (kind === 'adt') return `&'a ${rsTy(ty)}`;
    return ty.k === 'list' ? `&'a List<${rsTy(ty.el)}>` : rsTy(ty);
  };
  const fmtLoopParams = (): string =>
    f.params
      .map(
        (x, idx) =>
          `${mutatedParams.has(x.name) && !refCursorSlots.has(idx) && (splitRoWorker || !roSlots.has(idx)) ? 'mut ' : ''}${x.name}: ${fmtParamType(idx, x.ty)}`,
      )
      .join(', ');
  const fmtNonLoopParams = (): string => f.params.map((x, idx) => `${x.name}: ${fmtParamType(idx, x.ty)}`).join(', ');

  const inlineRoRebinds =
    !splitRoWorker && hasRo
      ? f.params
          .map((x, idx) => {
            if (!roSlots.has(idx)) return '';
            const mutKw = mutatedParams.has(x.name) ? 'mut ' : '';
            const kind = roKinds?.get(idx) ?? 'list';
            if (kind === 'adt') return `  let ${mutKw}${x.name}: &${rsTy(x.ty)} = &${x.name};\n`;
            return x.ty.k === 'list' ? `  let ${mutKw}${x.name}: &List<${rsTy(x.ty.el)}> = &*${x.name};\n` : '';
          })
          .join('')
      : '';

  const refCursorRebinds =
    refCursorSlots.size > 0
      ? f.params
          .map((x, idx) =>
            refCursorSlots.has(idx) && x.ty.k === 'list'
              ? `  let mut ${x.name}: &Rc<List<${rsTy(x.ty.el)}>> = &${x.name};\n`
              : '',
          )
          .join('')
      : '';

  const fnHeader = (paramsStr: string): string =>
    splitRoWorker
      ? `\n#[inline]\nfn __ro_${id(f.name)}<'a>(${paramsStr}) -> ${rsTy(f.ret)}`
      : `\npub fn ${id(f.name)}(${paramsStr}) -> ${rsTy(f.ret)}`;

  if (f.tailRecursive) {
    const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    const accDecl =
      f.additiveAcc !== undefined
        ? `  let mut ${f.additiveAcc.name}: ${rsTy(f.additiveAcc.ty)} = ${
            f.additiveAcc.initExpr !== undefined
              ? rsExpr(f.additiveAcc.initExpr, new Set(), new Map(), loopScope)
              : f.additiveAcc.ty.k === 'u32'
                ? `${(f.additiveAcc.init ?? 0) >>> 0}u32`
                : `${f.additiveAcc.init ?? 0}u64`
          };\n`
        : '';
    const tco: RsTcoCtx = { name: f.name, params: tcoParams };
    return `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${accDecl}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  }
  if (f.trmc === true && f.ret.k === 'list') {
    const elTy = rsTy(f.ret.el);
    const tco: RsTcoCtx = { name: f.name, params: f.params, trmcElTy: elTy, trmcElCopy: rsIsCopyTy(f.ret.el) };
    return `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  }
  if (f.recordTrmc !== undefined) {
    const decls = [
      ...f.recordTrmc.listFields.map((lf) => `  let mut __trmc_h_${lf.idx}: Vec<${rsTy(lf.elTy)}> = Vec::new();\n`),
      ...f.recordTrmc.addFields.map((af) => `  let mut __trmc_a_${af.idx}: ${rsTy(af.ty)} = 0;\n`),
    ].join('');
    const tco: RsTcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
    return `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${decls}  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  }
  if (f.optionTrmc !== undefined) {
    const elTy = rsTy(f.optionTrmc.elTy);
    const tco: RsTcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
    return `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __trmc_acc: Vec<${elTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  }
  if (f.rightFold !== undefined) {
    const frameTy =
      f.rightFold.captured.length === 1
        ? rsTy((f.rightFold.captured[0] ?? refuse('missing captured')).ty)
        : `(${f.rightFold.captured.map((c) => rsTy(c.ty)).join(', ')})`;
    const retRs = rsTy(f.ret);
    const tco: RsTcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retRs };
    return `${fnHeader(fmtLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}  let mut __rf_acc: Vec<${frameTy}> = Vec::new();\n  loop {\n${rsStmt(f.body, '    ', tco, calcLoopMoves(tco), loopScope)}  }\n}\n`;
  }
  const initMoves = new Set<string>();
  f.params.forEach((x, idx) => {
    if (roSlots.has(idx) || rsIsCopyTy(x.ty)) return;
    if (rsCountVarUsesStmt(f.body, x.name, null) === 1) initMoves.add(x.name);
  });
  return `${fnHeader(fmtNonLoopParams())} {\n${inlineRoRebinds}${refCursorRebinds}${rsStmt(f.body, '  ', null, initMoves, nonLoopScope)}}\n`;
}

export function rsEmitFunction(f: Fn): string {
  const roSlots = activeRsRules.roParams.get(f.name) ?? new Set<number>();
  const roKinds = activeRsRules.roParamKinds.get(f.name);
  const coldSlots = activeRsRules.coldCloneRoParams?.get(f.name);
  const hasColdSlots = coldSlots !== undefined && coldSlots.size > 0;
  const splitRoWorker = roSlots.size > 0 && activeRsRules.roWorkerFns.has(f.name);
  const pureRoSlots = hasColdSlots ? new Set(Array.from(roSlots).filter((idx) => !coldSlots.has(idx))) : roSlots;

  const cowSpec = activeRsRules.cowListSpecs?.get(f.name);
  if (!splitRoWorker) {
    if (cowSpec !== undefined) return rsEmitCowListPubFn(f, cowSpec);
    return rsEmitSingleFnBody(f, pureRoSlots, false);
  }
  const workerCode =
    cowSpec?.pureSnocElemParam != null ? rsEmitCowSnocRoWorker(f, cowSpec) : rsEmitSingleFnBody(f, roSlots, true);
  if (hasColdSlots) {
    return workerCode + rsEmitSingleFnBody(f, pureRoSlots, false);
  }
  if (cowSpec !== undefined) {
    return workerCode + rsEmitCowListPubFn(f, cowSpec);
  }
  const pubParams = f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ');
  const callArgs = f.params
    .map((x, idx) => {
      if (!roSlots.has(idx)) return x.name;
      return (roKinds?.get(idx) ?? 'list') === 'adt' ? `&${x.name}` : `&*${x.name}`;
    })
    .join(', ');
  return `${workerCode}pub fn ${id(f.name)}(${pubParams}) -> ${rsTy(f.ret)} {\n  __ro_${id(f.name)}(${callArgs})\n}\n`;
}
