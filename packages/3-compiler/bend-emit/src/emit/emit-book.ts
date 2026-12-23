import { basename } from 'node:path';
import { emitGo, emitRunner } from '../backends/go.js';
import { emitRust } from '../backends/rust.js';
import { emitSts } from '../backends/sts.js';
import { emitGoose, emitTs } from '../backends/ts-goose.js';
import { blake3Hex } from '../blake3.js';
import { emitC11, resolveCPrefix } from '../c-emit.js';
import type {
  ArtifactManifestEntry,
  ClaimMode,
  Emission,
  EmitManifest,
  EmitOptions,
  LawManifestEntry,
  MachineManifestEntry,
  NegativeCheckEntry,
  RootManifestEntry,
  TargetManifestBinding,
} from '../emit.js';
import {
  adtCtors,
  collectTypes,
  compileFn,
  compileLaw,
  computeClosureDigests,
  computeRecursiveAdts,
  INTRINSIC,
  verifyUsedBaseNatIntrinsics,
  verifyUsedBaseU32Intrinsics,
} from '../phases/frontend.js';
import {
  BEND_REVISION,
  calls,
  children,
  collectNatOps,
  collectU32Ops,
  type CompiledMachine,
  compilerState,
  type Expr,
  type Fn,
  id,
  lawReachedFns,
  type NatBinOp,
  type NatUnOp,
  type Program,
  refuse,
  showRawTy,
  tyName,
  type U32Op,
} from '../phases/ir.js';
import { lower, pruneLiveLoweredFns } from '../phases/loop-superopt.js';
import { checkIdCollisions, corpus, enumerate } from './corpus.js';
import { type BendErrorFormatter, verifyFalsifiedLaw } from './falsify.js';

export function emitBook(
  {
    target,
    modelName,
    functions = [],
    laws: names = [],
    claimMode,
    counterexamples = [],
    machines: machineSpecs = [],
    cap = 400,
    properties = 200,
    propertyLength = 12,
    noCorpus = [],
  }: EmitOptions,
  errFmt: BendErrorFormatter,
): Emission {
  if (claimMode === 'code-only' && names.length > 0) {
    refuse('--code-only cannot be combined with --laws');
  }
  if (claimMode === 'claimed' && names.length === 0) {
    refuse('--require-laws requires at least one proven law (--laws)');
  }
  if (claimMode === 'proven-kernel' && names.length === 0) {
    refuse('--proven-kernel requires at least one proven law (--laws)');
  }
  if (claimMode === 'proven-kernel' && functions.length === 0) {
    refuse('--proven-kernel requires at least one exported function (--fns)');
  }
  if (machineSpecs.length > 0 && target.kind !== 'ts-module') {
    refuse(`machines are only supported for ts-module, not ${target.kind}`);
  }
  const seenMachineNames = new Set<string>();
  const machineFns: string[] = [];
  for (const m of machineSpecs) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(m.name)) {
      refuse(`machine name ${JSON.stringify(m.name)} is not a valid identifier`);
    }
    if (seenMachineNames.has(m.name)) {
      refuse(`duplicate machine name ${m.name}`);
    }
    seenMachineNames.add(m.name);
    machineFns.push(m.init, m.step);
    if (m.handled !== undefined) machineFns.push(m.handled);
  }
  const laws = names.map(compileLaw);
  // close the set of defs the laws, machines and requested functions reach
  const todo = [...functions, ...machineFns, ...compilerState.used];
  const fns = new Map<string, Fn>();
  while (todo.length) {
    const k = todo.pop();
    if (k === undefined || fns.has(k) || INTRINSIC.has(k)) continue;
    fns.set(k, compileFn(k));
    for (const u of compilerState.used) if (!fns.has(u)) todo.push(u);
  }
  verifyUsedBaseNatIntrinsics();
  verifyUsedBaseU32Intrinsics();
  // callee before caller, so Goose and readers see definitions in order
  const order: Fn[] = [];
  const seen = new Set<string>();
  const visit = (k: string): void => {
    if (seen.has(k)) return;
    seen.add(k);
    const f = fns.get(k);
    if (f === undefined) return;
    for (const c of calls(f.body)) if (c !== k) visit(c);
    order.push(f);
  };
  for (const k of fns.keys()) visit(k);
  const lowered = lower(order);
  const loweredMap = new Map(lowered.map((f) => [f.name, f]));
  const types = collectTypes({ fns: lowered, laws, cases: new Map() });
  checkIdCollisions(lowered, laws, types.adts, target.kind);
  compilerState.recursiveAdts = computeRecursiveAdts(types.adts);
  compilerState.userFnIds = new Set(lowered.map((f) => id(f.name)));
  const machines: CompiledMachine[] = machineSpecs.map((m) => {
    const initFn = loweredMap.get(m.init);
    if (initFn === undefined) refuse(`machine ${m.name}: init function ${m.init} not found`);
    if (initFn.params.length !== 0) {
      refuse(`machine ${m.name}: init function ${m.init} must take 0 parameters, got ${initFn.params.length}`);
    }
    const stepFn = loweredMap.get(m.step);
    if (stepFn === undefined) refuse(`machine ${m.name}: step function ${m.step} not found`);
    const [pState, pInput] = stepFn.params;
    if (stepFn.params.length !== 2 || pState === undefined || pInput === undefined) {
      refuse(`machine ${m.name}: step function ${m.step} must take 2 parameters, got ${stepFn.params.length}`);
    }
    const stateTy = initFn.ret;
    if (tyName(pState.ty) !== tyName(stateTy) || tyName(stepFn.ret) !== tyName(stateTy)) {
      refuse(
        `machine ${m.name}: step function ${m.step} must map (${tyName(stateTy)}, ${tyName(pInput.ty)}) -> ${tyName(stateTy)}, got (${tyName(pState.ty)}, ${tyName(pInput.ty)}) -> ${tyName(stepFn.ret)}`,
      );
    }
    const inputTy = pInput.ty;
    if (tyName(inputTy) !== m.input) {
      refuse(`machine ${m.name}: input type ${m.input} does not match step parameter type ${tyName(inputTy)}`);
    }
    let handledFn: Fn | null = null;
    if (m.handled !== undefined) {
      const found = loweredMap.get(m.handled);
      if (found === undefined) refuse(`machine ${m.name}: handled function ${m.handled} not found`);
      const [hState, hInput] = found.params;
      if (
        found.params.length !== 2 ||
        hState === undefined ||
        hInput === undefined ||
        tyName(hState.ty) !== tyName(stateTy) ||
        tyName(hInput.ty) !== tyName(inputTy) ||
        found.ret.k !== 'bool'
      ) {
        refuse(
          `machine ${m.name}: handled function ${m.handled} must have signature (${tyName(stateTy)}, ${tyName(inputTy)}) -> Bool`,
        );
      }
      handledFn = found;
    }
    const inputs = enumerate(inputTy, 0);
    if (inputs.length === 0) {
      refuse(`machine ${m.name}: input type ${tyName(inputTy)} enumerated 0 values`);
    }
    if (inputs.length > cap) {
      refuse(`machine ${m.name}: enumerated ${inputs.length} inputs for ${tyName(inputTy)}, exceeding --cap ${cap}`);
    }
    return { name: m.name, init: initFn, step: stepFn, handled: handledFn, stateTy, inputTy, inputs };
  });
  // A law whose arguments are structured data the driver builds itself lists no enumerated rows.
  const skipAllCorpus = noCorpus.includes('*') || (noCorpus.includes('all') && !laws.some((l) => l.name === 'all'));
  const cases = new Map(
    laws.map((l) => [l.name, skipAllCorpus || noCorpus.includes(l.name) ? [] : corpus(l.params, cap)]),
  );
  const base = { fns: lowered, laws, cases };
  const prog: Program = {
    ...base,
    machines,
    ...types,
    props: properties,
    propLen: propertyLength,
    natOps: collectNatOps(base),
    u32Ops: collectU32Ops(base),
  };

  // Compute canonical implementation closure digests once across all selected roots, laws, and machines.
  const selectedRoots = [...new Set(functions)].sort();
  const selectedRootSet = new Set(selectedRoots);
  const closureSeedDefs = [...new Set([...selectedRoots, ...machineFns, ...order.map((f) => f.name)])];
  const closureDigests = computeClosureDigests(
    closureSeedDefs,
    laws.map((l) => l.name),
  );

  const lawEntries: LawManifestEntry[] = laws.map((l) => {
    const reachedFns = lawReachedFns(l, fns);
    const coveredRoots = selectedRoots.length > 0 ? reachedFns.filter((fn) => selectedRootSet.has(fn)) : reachedFns;
    return {
      name: l.name,
      proven: l.proven,
      digest: l.canonKey,
      closureDigest: closureDigests.lawClosureDigest(l.name),
      params: l.params.map((p) => ({ name: p.rawName, type: tyName(p.ty) })),
      hypsCount: l.hyps.length,
      corpusCount: (cases.get(l.name) ?? []).length,
      propsCount: properties,
      reachedFns,
      coveredRoots,
    };
  });

  const provenLawsByRoot = new Map<string, string[]>();
  for (const r of selectedRoots) provenLawsByRoot.set(r, []);
  for (const l of lawEntries) {
    if (!l.proven) continue;
    for (const r of l.coveredRoots) {
      const list = provenLawsByRoot.get(r);
      if (list !== undefined) list.push(l.name);
    }
  }
  const rootEntries: RootManifestEntry[] = selectedRoots.map((r) => ({
    name: r,
    closureDigest: closureDigests.rootClosureDigest(r),
    coveredByLaws: [...(provenLawsByRoot.get(r) ?? [])].sort(),
  }));

  if (claimMode === 'claimed' || claimMode === 'proven-kernel') {
    const flagName = claimMode === 'proven-kernel' ? '--proven-kernel' : '--require-laws';
    const unproven = lawEntries.filter((l) => !l.proven).map((l) => l.name);
    if (unproven.length > 0) {
      refuse(`${flagName} refuses unproven law(s): ${unproven.join(', ')}`);
    }
    const uncovered = rootEntries.filter((r) => r.coveredByLaws.length === 0).map((r) => r.name);
    if (uncovered.length > 0) {
      refuse(`${flagName} refuses selected root function(s) not covered by any proven law: ${uncovered.join(', ')}`);
    }
  }

  const negativeChecks: NegativeCheckEntry[] = [];
  if (claimMode === 'proven-kernel') {
    for (const l of laws) {
      negativeChecks.push(verifyFalsifiedLaw(compilerState.book, l, errFmt));
    }
  }
  for (const ce of counterexamples) {
    negativeChecks.push({
      kind: 'counterexample-book',
      name: basename(ce.file),
      rejectedDef: ce.rejectedDef,
      digest: ce.digest,
      passed: true,
    });
  }

  const allProven = lawEntries.length > 0 && lawEntries.every((l) => l.proven);
  const allRootsCovered = rootEntries.every((r) => r.coveredByLaws.length > 0);
  const resolvedClaimMode: ClaimMode =
    claimMode === 'code-only'
      ? 'code-only'
      : claimMode === 'proven-kernel'
        ? 'proven-kernel'
        : claimMode === 'claimed'
          ? 'claimed'
          : allProven && allRootsCovered
            ? 'claimed'
            : 'code-only';

  const emissionClosureDigest = blake3Hex(
    JSON.stringify([
      'EmitClosure',
      rootEntries.map((r) => [r.name, r.closureDigest]),
      [...lawEntries].sort((a, b) => a.name.localeCompare(b.name)).map((l) => [l.name, l.proven, l.closureDigest]),
      [...machines]
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((m) => [
          m.name,
          closureDigests.rootClosureDigest(m.init.name),
          closureDigests.rootClosureDigest(m.step.name),
          m.handled !== null ? closureDigests.rootClosureDigest(m.handled.name) : null,
        ]),
    ]),
  );

  const resolvedModelName = modelName ?? (target.kind === 'all' ? `${target.stem}.bend` : target.modelName);
  const resolvedCPrefix =
    target.kind === 'c-module' ? resolveCPrefix(target.prefix, target.modelName, refuse) : undefined;
  const targetBinding: TargetManifestBinding = {
    kind: target.kind,
    ...(resolvedCPrefix !== undefined ? { prefix: resolvedCPrefix } : {}),
    ...(target.kind === 'c-module' && target.targetTriple !== undefined && target.targetTriple !== ''
      ? { targetTriple: target.targetTriple }
      : {}),
    ...(target.kind === 'c-module' && target.thinLto ? { thinLto: true } : {}),
    ...(target.kind === 'c-module' && target.arena ? { arena: true } : {}),
    ...(target.kind === 'c-module' && target.optLevel !== undefined ? { optLevel: target.optLevel } : {}),
    cap,
    listLength: compilerState.listLen,
    adtDepth: compilerState.adtDepth,
    properties,
    propertyLength,
  };
  const machineEntries: MachineManifestEntry[] = machines.map((m) => ({
    name: m.name,
    init: m.init.name,
    step: m.step.name,
    stateType: tyName(m.stateTy),
    inputType: tyName(m.inputTy),
    handled: m.handled?.name ?? null,
    inputCount: m.inputs.length,
  }));
  const buildManifest = (artifacts: readonly ArtifactManifestEntry[]): EmitManifest => ({
    modelName: resolvedModelName,
    bendRevision: BEND_REVISION,
    hashAlgorithm: 'blake3',
    claimMode: resolvedClaimMode,
    closureDigest: emissionClosureDigest,
    target: targetBinding,
    roots: rootEntries,
    laws: lawEntries,
    negativeChecks,
    machines: machineEntries,
    artifacts,
  });

  if (target.kind === 'all') {
    const rust = emitRust(prog);
    const goose = emitGoose(prog);
    const go = emitGo(prog);
    const typescript = emitTs(prog);
    const runner = emitRunner(target.stem, prog);
    const manifest = buildManifest([
      { kind: 'rust', file: `${target.stem}.rs`, digest: blake3Hex(rust) },
      { kind: 'goose', file: `${target.stem}.goose`, digest: blake3Hex(goose) },
      { kind: 'go', file: `${target.stem}.go`, digest: blake3Hex(go) },
      { kind: 'typescript', file: `${target.stem}.ts`, digest: blake3Hex(typescript) },
      { kind: 'runner', file: `run_${target.stem}.ts`, digest: blake3Hex(runner) },
    ]);
    return {
      kind: 'all',
      functions: order.length,
      laws: laws.length,
      manifest,
      rust,
      goose,
      go,
      typescript,
      runner,
      cases: [...cases.values()].reduce((n, c) => n + c.length, 0),
      properties,
    };
  }
  const emittedBy = `Emitted by: bend-emit ${target.flags.join(' ')}\n`;
  if (target.kind === 'c-module') {
    if (functions.length === 0) {
      refuse('C11 target requires at least one exported function (--fns)');
    }
    const cExported = new Set<string>();
    const cReachable = new Set<string>();
    const cTodo: string[] = [];
    for (const fnName of functions) {
      if (INTRINSIC.has(fnName)) {
        refuse(`C11 target cannot export intrinsic ${fnName} directly (wrap it in a def)`);
      }
      if (!loweredMap.has(fnName)) {
        refuse(`C11 target: function ${fnName} not found`);
      }
      cExported.add(fnName);
      if (!cReachable.has(fnName)) {
        cReachable.add(fnName);
        cTodo.push(fnName);
      }
    }
    while (cTodo.length > 0) {
      const k = cTodo.pop();
      if (k === undefined) continue;
      const f = loweredMap.get(k);
      if (f === undefined) continue;
      for (const callee of calls(f.body)) {
        if (!cReachable.has(callee) && loweredMap.has(callee)) {
          cReachable.add(callee);
          cTodo.push(callee);
        }
      }
    }
    const cFns = lowered.filter((f) => cReachable.has(f.name));
    const cTypes = collectTypes({ fns: cFns, laws: [], cases: new Map() });
    const cRecursiveAdts = computeRecursiveAdts(cTypes.adts);
    const cNatOps = collectNatOps({ fns: cFns, laws: [] });
    const cU32Ops = collectU32Ops({ fns: cFns, laws: [] });
    const prefix = resolvedCPrefix ?? resolveCPrefix(target.prefix, target.modelName, refuse);
    const cResult = emitC11({
      prefix,
      modelName: target.modelName,
      emittedBy,
      ...(target.arena ? { arena: true } : {}),
      closureDigest: emissionClosureDigest,
      provenLaws: lawEntries.filter((l) => l.proven).map((l) => l.name),
      fns: cFns,
      exportedNames: cExported,
      adts: cTypes.adts,
      adtCtors,
      recursiveAdts: cRecursiveAdts,
      lists: cTypes.lists,
      natOps: cNatOps,
      u32Ops: cU32Ops,
      id,
      tyName,
      showRawTy,
      refuse,
    });
    const manifest = buildManifest([
      { kind: 'c-source', digest: blake3Hex(cResult.source) },
      { kind: 'c-header', digest: blake3Hex(cResult.header) },
    ]);
    return {
      kind: 'c-module',
      functions: cFns.length,
      laws: laws.length,
      manifest,
      ...cResult,
    };
  }
  const model = `Model: ${target.modelName}, checked by bend2 before emission.\n`;
  const selectKernelClosure = (
    targetLabel: string,
  ): {
    fns: Fn[];
    exported: Set<string>;
    types: ReturnType<typeof collectTypes>;
    natOps: Set<NatBinOp | NatUnOp>;
    u32Ops: Set<U32Op>;
  } => {
    if (functions.length === 0) {
      refuse(`${targetLabel} requires at least one exported function (--fns)`);
    }
    const exported = new Set<string>();
    for (const fnName of functions) {
      if (INTRINSIC.has(fnName)) {
        refuse(`${targetLabel} cannot export intrinsic ${fnName} directly (wrap it in a def)`);
      }
      if (!loweredMap.has(fnName)) {
        refuse(`${targetLabel}: function ${fnName} not found`);
      }
      exported.add(fnName);
    }
    const supportsRecTrmc =
      target.kind === 'sts-module' || target.kind === 'ts-module' || target.kind === 'rust-module';
    const kFns = pruneLiveLoweredFns(lowered, exported, supportsRecTrmc);
    const kTypes = collectTypes({ fns: kFns, laws: [], cases: new Map() });
    const kNatOps = collectNatOps({ fns: kFns, laws: [] });
    const kU32Ops = collectU32Ops({ fns: kFns, laws: [] });
    return { fns: kFns, exported, types: kTypes, natOps: kNatOps, u32Ops: kU32Ops };
  };

  if (target.kind === 'sts-module' || (target.kind === 'ts-module' && claimMode === 'proven-kernel')) {
    const targetLabel = target.kind === 'sts-module' ? 'STS target' : 'ts-module (--proven-kernel)';
    const k = selectKernelClosure(targetLabel);
    const source = emitSts(
      { fns: k.fns, adts: k.types.adts, lists: k.types.lists, natOps: k.natOps, u32Ops: k.u32Ops },
      {
        targetLabel: target.kind,
        modelName: resolvedModelName,
        emittedBy,
        closureDigest: emissionClosureDigest,
        provenLaws: lawEntries.filter((l) => l.proven).map((l) => l.name),
        negativeChecks: negativeChecks.map((c) => `${c.kind}:${c.rejectedDef}`),
        exportedNames: k.exported,
        natRepr: target.natRepr ?? 'f64',
        ...(target.scriptcTypesImport !== undefined ? { scriptcTypesImport: target.scriptcTypesImport } : {}),
        ...(target.scriptcMemoryContracts !== undefined
          ? { scriptcMemoryContracts: target.scriptcMemoryContracts }
          : {}),
        ...(target.aspectsImport !== undefined ? { aspectsImport: target.aspectsImport } : {}),
      },
    );
    const manifest = buildManifest([{ kind: target.kind, digest: blake3Hex(source) }]);
    return { kind: 'module', functions: k.fns.length, laws: laws.length, manifest, source };
  }

  const kernelOnly = claimMode === 'proven-kernel';
  const emitProg: Program = kernelOnly
    ? (() => {
        const k = selectKernelClosure(target.kind);
        return {
          ...prog,
          fns: k.fns,
          laws: [],
          cases: new Map(),
          machines: [],
          adts: k.types.adts,
          lists: k.types.lists,
          hasU32: k.types.hasU32,
          natOps: k.natOps,
          u32Ops: k.u32Ops,
        };
      })()
    : functions.length > 0 && laws.length > 0
      ? (() => {
          const collectExprCalls = (e: Expr, acc: Set<string>): void => {
            if (e.k === 'call') acc.add(e.f);
            for (const ch of children(e)) collectExprCalls(ch, acc);
          };
          const liveSeeds = new Set<string>([...functions, ...machineFns]);
          for (const l of laws) {
            for (const h of l.hyps) {
              collectExprCalls(h.a, liveSeeds);
              collectExprCalls(h.b, liveSeeds);
            }
            collectExprCalls(l.a, liveSeeds);
            collectExprCalls(l.b, liveSeeds);
          }
          const mFns = pruneLiveLoweredFns(lowered, liveSeeds, true);
          const mTypes = collectTypes({ fns: mFns, laws, cases });
          return {
            ...prog,
            fns: mFns,
            adts: mTypes.adts,
            lists: mTypes.lists,
            hasU32: mTypes.hasU32,
            natOps: collectNatOps({ fns: mFns, laws }),
            u32Ops: collectU32Ops({ fns: mFns, laws }),
          };
        })()
      : prog;

  if (target.kind === 'go-module') {
    const source = emitGo(emitProg, `// ${model}// ${emittedBy}`);
    const manifest = buildManifest([{ kind: 'go-module', digest: blake3Hex(source) }]);
    return { kind: 'module', functions: emitProg.fns.length, laws: laws.length, manifest, source };
  }
  const source =
    target.kind === 'rust-module'
      ? emitRust(emitProg, `//! ${model}//! ${emittedBy}`)
      : emitTs(
          emitProg,
          `/* eslint-disable -- generated by bend-emit from a book bend2 checked; the repository lints its drivers, not the emitter's code */\n// ${model}// ${emittedBy}`,
        );
  const manifest = buildManifest([{ kind: target.kind, digest: blake3Hex(source) }]);
  return { kind: 'module', functions: emitProg.fns.length, laws: laws.length, manifest, source };
}
