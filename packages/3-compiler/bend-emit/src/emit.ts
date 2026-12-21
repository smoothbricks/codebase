// bend-emit orchestrator: validates checked Bend2 books, runs super-optimization phases, and emits targets.
import { readFileSync } from 'node:fs';
import { basename } from 'node:path';
import * as Bend from '../vendor/bend2/bend.js';
import { emitGo, emitRunner } from './backends/go.js';
import { emitRust } from './backends/rust.js';
import { emitSts } from './backends/sts.js';
import { emitGoose, emitTs } from './backends/ts-goose.js';
import { blake3Hex } from './blake3.js';
import { type CompileBitcodeOptions, compileCToBitcode, emitC11, resolveCPrefix } from './c-emit.js';
import {
  adtCtors,
  baseCtorsOf,
  collectTypes,
  compileFn,
  compileLaw,
  computeClosureDigests,
  computeRecursiveAdts,
  INTRINSIC,
  verifyUsedBaseNatIntrinsics,
  verifyUsedBaseU32Intrinsics,
} from './phases/frontend.js';
import {
  type AdtTy,
  BEND_REVISION,
  calls,
  children,
  collectNatOps,
  collectU32Ops,
  type CompiledMachine,
  compilerState,
  type Expr,
  exprDirectCalls,
  type Fn,
  type H,
  id,
  type Law,
  lawReachedFns,
  type NatBinOp,
  type NatUnOp,
  type Param,
  type Program,
  refuse,
  Refused,
  resetCompilerState,
  showRawTy,
  type Stmt,
  type Ty,
  tyName,
  type U32Op,
  type Val,
} from './phases/ir.js';
import {
  lower,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
  pruneLiveLoweredFns,
} from './phases/loop-superopt.js';
import type { StsNatRepr } from './phases/sts-analysis.js';
import {
  generateSkeletons,
  isProofDef,
  type SkeletonDef,
  type SkeletonLeafCounts,
  type SkeletonOptions,
  type SkeletonResult,
} from './skeleton.js';

export type { CompileBitcodeOptions, SkeletonDef, SkeletonLeafCounts, SkeletonOptions, SkeletonResult, StsNatRepr };
export { BEND_REVISION, compileCToBitcode, Refused };

function enumerate(t: Ty, depth: number): Val[] {
  switch (t.k) {
    case 'nat':
      return [0, 1, 2].map((n) => ({ nat: n }));
    case 'u32':
      return [0, 1, 0x7fffffff, 0x80000000, 0xffffffff].map((n) => ({ u32: n }));
    case 'bool':
      return [{ bool: false }, { bool: true }];
    case 'list': {
      // one element per constructor first, so short traces already mix every op
      const els = enumerate(t.el, depth + 1).slice(0, depth === 0 ? 4 : 2);
      const out: Val[] = [{ list: [], el: t.el }];
      let layer: Val[][] = [[]];
      for (let len = 1; len <= (depth === 0 ? compilerState.listLen : 2); len++) {
        layer = layer.flatMap((xs) => els.map((e) => [...xs, e]));
        for (const xs of layer) out.push({ list: xs, el: t.el });
      }
      return out;
    }
    case 'adt': {
      const ctors = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(tyName(t));
      const chosen = isRec && depth >= compilerState.adtDepth ? baseCtorsOf(t) : ctors;
      const perCtor = chosen.map((c) => {
        let rows: Val[][] = [[]];
        for (const f of c.fields) {
          const fv = enumerate(f.ty, depth + 1).slice(0, isRec ? 2 : 3);
          rows = rows.flatMap((r) => fv.map((v) => [...r, v]));
        }
        return rows.map((args): Val => ({ ctor: c.name, ty: t, args }));
      });
      const out: Val[] = [];
      let maxCtorRows = 0;
      for (const vs of perCtor) if (vs.length > maxCtorRows) maxCtorRows = vs.length;
      for (let i = 0; i < maxCtorRows; i++) {
        for (const vs of perCtor) {
          const v = vs[i];
          if (v !== undefined) out.push(v);
        }
      }
      return out;
    }
  }
}

function corpus(params: Param[], cap: number): Val[][] {
  if (cap <= 0) return [];
  // The cross product is never materialised: its rows are decoded by index, the first parameter most
  // significant, so a law of several structured parameters costs `cap` rows and not their product.
  const sets = params.map((p) => enumerate(p.ty, 0));
  const total = sets.reduce((n, vs) => n * vs.length, 1);
  const pick = (index: number): Val[] => {
    const row: Val[] = [];
    let rest = index;
    for (let k = sets.length - 1; k >= 0; k--) {
      const vs = sets[k];
      const v = vs?.[rest % vs.length];
      if (vs === undefined || v === undefined) throw new Error('corpus index');
      row.unshift(v);
      rest = Math.floor(rest / vs.length);
    }
    return row;
  };
  const stride = total / cap;
  return Array.from({ length: Math.min(total, cap) }, (_, i) => pick(total <= cap ? i : Math.floor(i * stride)));
}

type Target =
  | { readonly kind: 'all'; readonly stem: string }
  | {
      readonly kind: 'rust-module' | 'ts-module' | 'sts-module' | 'go-module';
      readonly natRepr?: 'u32' | 'u64' | 'f64';
      readonly scriptcTypesImport?: string;
      readonly aspectsImport?: string;
      readonly modelName: string;
      readonly flags: readonly string[];
    }
  | {
      readonly kind: 'c-module';
      readonly modelName: string;
      readonly flags: readonly string[];
      readonly prefix?: string;
      readonly targetTriple?: string;
      readonly thinLto?: boolean;
      readonly arena?: boolean;
      readonly optLevel?: '0' | '1' | '2' | '3' | 's' | 'z';
    };

export type ClaimMode = 'claimed' | 'proven-kernel' | 'code-only';

export interface TargetManifestBinding {
  readonly kind: Target['kind'];
  readonly prefix?: string;
  readonly targetTriple?: string;
  readonly thinLto?: boolean;
  readonly arena?: boolean;
  readonly optLevel?: string;
  readonly cap: number;
  readonly listLength: number;
  readonly adtDepth: number;
  readonly properties: number;
  readonly propertyLength: number;
}

export interface RootManifestEntry {
  readonly name: string;
  readonly closureDigest: string;
  readonly coveredByLaws: readonly string[];
}

export interface ArtifactManifestEntry {
  readonly kind:
    | 'c-source'
    | 'c-header'
    | 'bitcode'
    | 'rust-module'
    | 'ts-module'
    | 'sts-module'
    | 'go-module'
    | 'rust'
    | 'goose'
    | 'go'
    | 'typescript'
    | 'runner';
  readonly file?: string;
  readonly digest: string;
}

export interface LawManifestEntry {
  readonly name: string;
  readonly proven: boolean;
  readonly digest: string;
  readonly closureDigest: string;
  readonly params: readonly { readonly name: string; readonly type: string }[];
  readonly hypsCount: number;
  readonly corpusCount: number;
  readonly propsCount: number;
  readonly reachedFns: readonly string[];
  readonly coveredRoots: readonly string[];
}

export interface MachineSpec {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly input: string;
  readonly handled?: string;
}

export interface MachineManifestEntry {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly stateType: string;
  readonly inputType: string;
  readonly handled: string | null;
  readonly inputCount: number;
}

export interface NegativeCounterexampleResult {
  readonly file: string;
  readonly digest: string;
  readonly rejectedDef: string;
  readonly diagnostic: string;
}

export interface NegativeCheckEntry {
  readonly kind: 'falsified-law' | 'counterexample-book';
  readonly name: string;
  readonly rejectedDef: string;
  readonly digest: string;
  readonly passed: true;
}

export interface EmitManifest {
  readonly modelName: string;
  readonly bendRevision: string;
  readonly hashAlgorithm: 'blake3';
  readonly claimMode: ClaimMode;
  readonly closureDigest: string;
  readonly target: TargetManifestBinding;
  readonly roots: readonly RootManifestEntry[];
  readonly laws: readonly LawManifestEntry[];
  readonly negativeChecks: readonly NegativeCheckEntry[];
  readonly machines: readonly MachineManifestEntry[];
  readonly artifacts: readonly ArtifactManifestEntry[];
}

export interface EmitOptions {
  readonly target: Target;
  readonly modelName?: string;
  readonly functions?: readonly string[];
  readonly laws?: readonly string[];
  readonly claimMode?: ClaimMode;
  readonly counterexamples?: readonly NegativeCounterexampleResult[];
  readonly machines?: readonly MachineSpec[];
  readonly cap?: number;
  readonly listLength?: number;
  readonly adtDepth?: number;
  readonly properties?: number;
  readonly propertyLength?: number;
  readonly noCorpus?: readonly string[];
}

export type Emission = {
  readonly functions: number;
  readonly laws: number;
  readonly manifest: EmitManifest;
} & (
  | { readonly kind: 'module'; readonly source: string }
  | {
      readonly kind: 'c-module';
      readonly source: string;
      readonly header: string;
      readonly prefix: string;
      readonly exportedFunctions: readonly string[];
    }
  | {
      readonly kind: 'all';
      readonly rust: string;
      readonly goose: string;
      readonly go: string;
      readonly typescript: string;
      readonly runner: string;
      readonly cases: number;
      readonly properties: number;
    }
);

export interface CheckedBendBook {
  /** Emit from the checked book without writing files or reading process arguments. */
  emit(options: EmitOptions): Emission;
  /** Generate proof skeletons for unfilled or single-hole laws and proof lemmas in dependency order. */
  skeleton(options?: SkeletonOptions): SkeletonResult;
}

function checkIdCollisions(
  fns: readonly Fn[],
  laws: readonly Law[],
  adts: readonly AdtTy[],
  targetKind: Target['kind'],
): void {
  const fnIds = new Map<string, string>();
  for (const f of fns) {
    const emitted = id(f.name);
    const prev = fnIds.get(emitted);
    if (prev !== undefined && prev !== f.name) {
      refuse(`emitted identifier collision: ${prev} and ${f.name} both map to ${emitted}`);
    }
    fnIds.set(emitted, f.name);
  }
  const lawIds = new Map<string, string>();
  const lawUpperIds = new Map<string, string>();
  const checkUpper = targetKind === 'rust-module' || targetKind === 'ts-module';
  for (const l of laws) {
    const emitted = id(l.name);
    const prev = lawIds.get(emitted);
    if (prev !== undefined && prev !== l.name) {
      refuse(`emitted law identifier collision: ${prev} and ${l.name} both map to law_${emitted}`);
    }
    lawIds.set(emitted, l.name);
    if (checkUpper) {
      const upper = emitted.toUpperCase();
      const prevUpper = lawUpperIds.get(upper);
      if (prevUpper !== undefined && prevUpper !== l.name) {
        refuse(`emitted law constant collision: ${prevUpper} and ${l.name} both map to SEED_${upper}`);
      }
      lawUpperIds.set(upper, l.name);
    }
  }
  for (const a of adts) {
    const an = tyName(a);
    const ctorIds = new Map<string, string>();
    for (const c of adtCtors(a)) {
      const emitted = id(c.name);
      const prev = ctorIds.get(emitted);
      if (prev !== undefined && prev !== c.name) {
        refuse(`emitted constructor identifier collision on ${an}: ${prev} and ${c.name} both map to ${emitted}`);
      }
      ctorIds.set(emitted, c.name);
    }
  }
}

function emitBook({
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
}: EmitOptions): Emission {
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
      negativeChecks.push(verifyFalsifiedLaw(compilerState.book, l));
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
    const reachable = new Set<string>();
    const q: string[] = [];
    for (const fnName of functions) {
      if (INTRINSIC.has(fnName)) {
        refuse(`${targetLabel} cannot export intrinsic ${fnName} directly (wrap it in a def)`);
      }
      if (!loweredMap.has(fnName)) {
        refuse(`${targetLabel}: function ${fnName} not found`);
      }
      exported.add(fnName);
      if (!reachable.has(fnName)) {
        reachable.add(fnName);
        q.push(fnName);
      }
    }
    const supportsRecTrmc =
      target.kind === 'sts-module' || target.kind === 'ts-module' || target.kind === 'rust-module';
    const runtimeCallsOf = (fnItem: Fn): Set<string> => {
      if (
        !supportsRecTrmc ||
        (fnItem.recordTrmc === undefined && fnItem.optionTrmc === undefined && fnItem.rightFold === undefined)
      ) {
        return new Set(calls(fnItem.body));
      }
      const acc = new Set<string>();
      const walkE = (e: Expr): void => {
        if (e.k === 'call') acc.add(e.f);
        for (const ch of children(e)) walkE(ch);
      };
      const walkS = (st: Stmt): void => {
        if (fnItem.recordTrmc !== undefined) {
          const step = matchRecordTrmcStmt(st, fnItem.name, fnItem.recordTrmc);
          if (step !== null) {
            for (const u of step.updates) {
              if (u.k === 'cons') walkE(u.elem);
              else if (u.k === 'add') walkE(u.delta);
            }
            for (const arg of step.selfArgs) walkE(arg);
            return;
          }
        }
        if (st.k === 'ret') {
          if (fnItem.optionTrmc !== undefined) {
            const step = matchOptionTrmcStep(st.e, fnItem.name, fnItem.optionTrmc);
            if (step !== null) {
              walkE(step.elem);
              for (const arg of step.selfArgs) walkE(arg);
              return;
            }
          }
          if (fnItem.rightFold !== undefined) {
            const step = matchRightFoldStep(st.e, fnItem.name, fnItem.rightFold);
            if (step !== null) {
              if (fnItem.rightFold.k === 'call') acc.add(fnItem.rightFold.stepFn);
              for (const ce of step.capturedExprs) walkE(ce);
              for (const arg of step.selfArgs) walkE(arg);
              return;
            }
          }
          walkE(st.e);
        } else if (st.k === 'let') {
          walkE(st.e);
          walkS(st.body);
        } else if (st.k === 'match') {
          for (const a of st.arms) walkS(a.body);
          if (st.dflt !== null) walkS(st.dflt);
        }
      };
      walkS(fnItem.body);
      return acc;
    };
    while (q.length > 0) {
      const k = q.pop();
      if (k === undefined) continue;
      const f = loweredMap.get(k);
      if (f === undefined) continue;
      for (const callee of runtimeCallsOf(f)) {
        if (!reachable.has(callee) && loweredMap.has(callee)) {
          reachable.add(callee);
          q.push(callee);
        }
      }
    }
    const kFns = lowered.filter((f) => reachable.has(f.name));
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
    : (() => {
        const supportsExtTrmc = target.kind === 'rust-module' || target.kind === 'ts-module';
        const lawDirectCalls = new Set<string>();
        for (const l of laws) {
          for (const h of l.hyps) {
            for (const fn of exprDirectCalls(h.a)) lawDirectCalls.add(fn);
            for (const fn of exprDirectCalls(h.b)) lawDirectCalls.add(fn);
          }
          for (const fn of exprDirectCalls(l.a)) lawDirectCalls.add(fn);
          for (const fn of exprDirectCalls(l.b)) lawDirectCalls.add(fn);
        }
        const seeds = new Set<string>([...functions, ...machineFns, ...lawDirectCalls]);
        if (seeds.size === 0) return prog;
        const liveFns = pruneLiveLoweredFns(lowered, seeds, supportsExtTrmc);
        const liveBase = { fns: liveFns, laws, cases };
        return {
          ...prog,
          fns: liveFns,
          natOps: collectNatOps(liveBase),
          u32Ops: collectU32Ops(liveBase),
        };
      })();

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

function isBendErr(err: unknown): err is Bend.Err {
  return (
    typeof err === 'object' &&
    err !== null &&
    '$' in err &&
    err.$ === 'Err' &&
    'bok' in err &&
    'exp' in err &&
    'ctx' in err
  );
}

function formatBendError(err: unknown): unknown {
  return isBendErr(err) ? new Error(Bend.err_show(err)) : err;
}

function falsifyLawType(book: Bend.Book, tel: H): H {
  const t = Bend.term_force(tel);
  if (t.$ === 'All') {
    return Bend.All(t.q, t.k, t.i, t.A, (x) => falsifyLawType(book, t.B(x)), t.s);
  }
  if (t.$ === 'Eql') {
    const eqTy = Bend.term_wnf(book, t.T);
    if (eqTy.$ === 'ADT' && eqTy.k === 'Bool' && 'Bool.not' in book.tlds) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('Bool.not'), t.b), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'Nat') {
      return Bend.Eql(t.a, Bend.Ctr('Succ', [t.b]), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'U32' && 'U32.inc' in book.tlds) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('U32.inc'), t.b), t.T, t.s);
    }
    return Bend.ADT('Empty', [], t.s);
  }
  if (t.$ === 'App' && 'Bool.not' in book.tlds) {
    const [head, args] = Bend.term_unapply(t);
    const h = Bend.term_force(head);
    if (h.$ === 'Ref' && args.length === 1 && args[0] !== undefined) {
      return Bend.App(head, Bend.App(Bend.Ref('Bool.not'), args[0]), t.s);
    }
  }
  return Bend.ADT('Empty', [], t.s);
}

function verifyFalsifiedLaw(book: Bend.Book, law: Law): NegativeCheckEntry {
  const orig = book.tlds[law.name];
  if (orig === undefined || orig.$ !== 'Def' || orig.v === null) {
    refuse(`--proven-kernel cannot run negative counterexample check on unproven law ${law.name}`);
  }
  const falsifiedT = falsifyLawType(book, orig.T);
  const scratchTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(book.tlds)) {
    const entry = book.tlds[key];
    if (entry !== undefined) scratchTlds[key] = entry;
  }
  const falsifiedDef: Bend.Def = { ...orig, T: falsifiedT };
  scratchTlds[law.name] = { ...falsifiedDef, v: null };
  const scratchTmps: Record<string, Map<string, string>> = Object.create(null);
  const scratch: Bend.Book = {
    tlds: scratchTlds,
    ctrs: book.ctrs,
    order: book.order,
    tmps: scratchTmps,
    hols: 0,
  };
  try {
    Bend.term_check(
      scratch,
      { t: Bend.Ref(law.name), n: 0, def: law.name, qs: [], u: orig.u },
      falsifiedT,
      Bend.None(),
      Bend.Typ(Bend.Qua(Bend.Lone())),
      Bend.ctx_nil(),
      0,
    );
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample type construction failed for law ${law.name}:\n${msg}`);
  }
  let rejected = false;
  try {
    Bend.def_check(scratch, law.name, falsifiedDef);
  } catch (err) {
    if (!isBendErr(err)) throw err;
    rejected = true;
  }
  if (!rejected) {
    refuse(
      `--proven-kernel negative counterexample check failed for law ${law.name}: falsified claim unexpectedly passed Bend2 verification (law may be vacuous)`,
    );
  }
  return {
    kind: 'falsified-law',
    name: law.name,
    rejectedDef: law.name,
    digest: law.canonKey,
    passed: true,
  };
}

/**
 * Verify that a negative counterexample Bend book parses, validates its imports and root claim signatures,
 * and fails Bend2 proof checking cleanly on at least one well-typed root proof attempt.
 */
export async function verifyNegativeCounterexample(file: string): Promise<NegativeCounterexampleResult> {
  let rawSource: string;
  try {
    rawSource = readFileSync(file, 'utf8');
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    refuse(`negative counterexample file could not be read (${file}): ${msg}`);
  }
  const digest = blake3Hex(rawSource);
  const book = Bend.book_nil();
  let rootStart: number;
  try {
    rootStart = await Bend.book_load(book, file, '', new Map());
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample ${file} failed to parse/load:\n${msg}`);
  }
  const rootOrder = book.order.slice(rootStart);
  if (rootOrder.length === 0) {
    refuse(`negative counterexample ${file} declares no definitions to falsify`);
  }

  const allTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(book.tlds)) {
    const entry = book.tlds[key];
    if (entry !== undefined) allTlds[key] = entry;
  }
  const rootKeys = new Set(rootOrder);
  const importTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(allTlds)) {
    if (rootKeys.has(key)) continue;
    const entry = allTlds[key];
    if (entry !== undefined) importTlds[key] = entry;
  }
  const importTmps: Record<string, Map<string, string>> = Object.create(null);
  const importBook: Bend.Book = {
    tlds: importTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importTmps,
    hols: 0,
  };
  try {
    Bend.book_valid(importBook, 0);
  } catch (err) {
    const formatted = formatBendError(err);
    const msg = formatted instanceof Error ? formatted.message : String(formatted);
    refuse(`negative counterexample ${file} failed while checking imported dependencies:\n${msg}`);
  }

  const last = new Map<string, number>();
  for (let i = 0; i < book.order.length; i++) {
    const key = book.order[i];
    if (key !== undefined) last.set(key, i);
  }
  const checkTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const key of Object.keys(importBook.tlds)) {
    const entry = importBook.tlds[key];
    if (entry !== undefined) checkTlds[key] = entry;
  }
  for (const key of Object.keys(allTlds)) {
    if (key in checkTlds) continue;
    const entry = allTlds[key];
    if (entry === undefined) continue;
    checkTlds[key] = last.has(key) && entry.$ === 'Def' ? { ...entry, v: null } : entry;
  }
  const checkBook: Bend.Book = {
    tlds: checkTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importBook.tmps,
    hols: 0,
  };

  let checkedProofAttempts = 0;
  for (let i = rootStart; i < book.order.length; i++) {
    const k = book.order[i];
    if (k === undefined) continue;
    const tld = allTlds[k];
    if (tld === undefined) continue;
    const fin = last.get(k) === i;
    if (tld.$ === 'ADT') {
      const adtTlds: Record<string, Bend.TLD> = Object.create(null);
      for (const key of Object.keys(checkBook.tlds)) {
        const entry = checkBook.tlds[key];
        if (entry !== undefined) adtTlds[key] = entry;
      }
      const adtBook: Bend.Book = {
        tlds: adtTlds,
        ctrs: book.ctrs,
        order: [...checkBook.order, k],
        tmps: checkBook.tmps,
        hols: 0,
      };
      try {
        Bend.book_valid(adtBook, checkBook.order.length);
      } catch (err) {
        const formatted = formatBendError(err);
        const msg = formatted instanceof Error ? formatted.message : String(formatted);
        refuse(`negative counterexample ${file} has an invalid ADT declaration ${k}:\n${msg}`);
      }
      checkBook.order.push(k);
      continue;
    }

    try {
      Bend.term_check(
        checkBook,
        { t: Bend.Ref(k), n: 0, def: k, qs: [], u: tld.u },
        tld.T,
        Bend.None(),
        Bend.Typ(Bend.Qua(Bend.Lone())),
        Bend.ctx_nil(),
        0,
      );
    } catch (err) {
      const formatted = formatBendError(err);
      const msg = formatted instanceof Error ? formatted.message : String(formatted);
      refuse(
        `negative counterexample ${file} has an ill-typed declaration ${k} (a negative theorem statement must typecheck before its proof fails):\n${msg}`,
      );
    }

    if (fin && tld.v !== null) {
      const proofDef = isProofDef(checkBook, tld);
      if (proofDef) checkedProofAttempts += 1;
      try {
        tld.e = Bend.def_check(checkBook, k, tld);
      } catch (err) {
        if (proofDef && isBendErr(err)) {
          return {
            file,
            digest,
            rejectedDef: Bend.name_key(k),
            diagnostic: Bend.err_show(err),
          };
        }
        const formatted = formatBendError(err);
        const msg = formatted instanceof Error ? formatted.message : String(formatted);
        refuse(`negative counterexample ${file} failed in non-proof helper ${k}:\n${msg}`);
      }
      checkBook.tlds[k] = tld;
    }
    checkBook.order.push(k);
  }

  if (checkedProofAttempts === 0) {
    refuse(`negative counterexample ${file} declares no proof attempt (add a proof body such as \`{==}\` to falsify)`);
  }
  refuse(`negative counterexample ${file} unexpectedly passed Bend2 verification (no falsified proof was rejected)`);
}

/** Load a model and its imports, and accept it only after the bundled checker validates the book. */
export async function checkBendFile(file: string): Promise<CheckedBendBook> {
  const book = Bend.book_nil();
  try {
    await Bend.book_load(book, file, '', new Map());
    Bend.book_valid(book, 0);
  } catch (err) {
    throw formatBendError(err);
  }
  return {
    emit(options) {
      // The original emitter's synchronous scratch belongs to this call, never to asynchronous file loading.
      compilerState.book = book;
      compilerState.listLen = options.listLength ?? 3;
      compilerState.adtDepth = options.adtDepth ?? 2;
      try {
        return emitBook(options);
      } finally {
        resetCompilerState();
      }
    },
    skeleton(options) {
      try {
        return generateSkeletons(book, options);
      } catch (err) {
        throw formatBendError(err);
      }
    },
  };
}
