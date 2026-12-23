import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { emitBendRtLibrary } from './bendrt-lib.js';
import { blake3Hex } from './blake3.js';
import {
  type ArtifactManifestEntry,
  checkBendFile,
  type ClaimMode,
  compileCToBitcode,
  type EmitManifest,
  type MachineSpec,
  type NegativeCounterexampleResult,
  verifyNegativeCounterexample,
} from './emit.js';

function dtsExportsMemoryContracts(dtsPath: string): boolean {
  try {
    const raw = readFileSync(dtsPath, 'utf8');
    return /\bAcyclic\b/.test(raw) && /\bImmutable\b/.test(raw);
  } catch {
    return true;
  }
}

function resolveScriptcMemoryContracts(outPath: string, spec: string): boolean {
  const dir = dirname(outPath);
  if (spec.startsWith('./') || spec.startsWith('../')) {
    const resolved = join(dir, spec);
    return existsSync(resolved) ? dtsExportsMemoryContracts(resolved) : false;
  }
  let current = dir;
  while (true) {
    const cand = join(current, 'node_modules', '@scriptc', 'types', 'index.d.ts');
    if (existsSync(cand)) {
      return dtsExportsMemoryContracts(cand);
    }
    const parent = dirname(current);
    if (parent === current) return true;
    current = parent;
  }
}

function resolveScriptcTypesImport(outPath: string): string {
  const dir = dirname(outPath);
  if (existsSync(join(dir, '@scriptc', 'types', 'index.d.ts'))) {
    return './@scriptc/types/index.d.ts';
  }
  if (existsSync(join(dir, '..', '@scriptc', 'types', 'index.d.ts'))) {
    return '../@scriptc/types/index.d.ts';
  }
  let current = dir;
  for (let depth = 0; depth < 4; depth++) {
    const pj = join(current, 'package.json');
    if (existsSync(pj)) {
      try {
        const raw = readFileSync(pj, 'utf8');
        if (/"workspaces"\s*:/.test(raw)) break;
        if (/"@smoothbricks\/aspects"\s*:/.test(raw) && !/"@scriptc\/types"\s*:/.test(raw)) {
          return '@smoothbricks/aspects';
        }
      } catch {
        // Ignore unreadable manifest.
      }
      break;
    }
    const parent = dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return '@scriptc/types';
}

function resolveAspectsImport(outPath: string): string | undefined {
  if (resolveScriptcTypesImport(outPath) === '@smoothbricks/aspects') {
    return '@smoothbricks/aspects';
  }
  let current = dirname(outPath);
  while (true) {
    if (existsSync(join(current, 'node_modules', '@smoothbricks', 'aspects', 'package.json'))) {
      return '@smoothbricks/aspects';
    }
    const parent = dirname(current);
    if (parent === current) return undefined;
    current = parent;
  }
}

function writeFileIfChanged(filePath: string, content: string): boolean {
  mkdirSync(dirname(filePath), { recursive: true });
  if (existsSync(filePath)) {
    try {
      if (readFileSync(filePath, 'utf8') === content) return false;
    } catch {
      // Fall through and rewrite.
    }
  }
  writeFileSync(filePath, content, 'utf8');
  return true;
}

function verifyWithBendKernel(file: string, bendMainOverride: string): void {
  const bendMain = bendMainOverride || (process.env.BEND2_DIR ? join(process.env.BEND2_DIR, 'bend2', 'main.ts') : '');
  if (!bendMain || !existsSync(bendMain)) {
    throw new Error(
      'bend-emit refuses: --verify-kernel requires --bend-main <path/to/bend2/main.ts> or BEND2_DIR pointing at a Bend2 checkout',
    );
  }
  const res = spawnSync(process.execPath, [bendMain, file, '--verdict'], {
    encoding: 'utf8',
    maxBuffer: 1 << 24,
    timeout: 120_000,
  });
  const combined = ((res.stdout ?? '') + (res.stderr ?? '')).trim();
  if (res.status !== 0 || !combined.includes('ALL PROOFS CHECK')) {
    throw new Error(`bend-emit refuses: BendTT kernel verification failed for ${file}:\n${combined}`);
  }
}

function parseMachineSpec(raw: string): MachineSpec {
  const colon = raw.indexOf(':');
  if (colon <= 0 || colon === raw.length - 1) {
    throw new Error(
      `bend-emit refuses: invalid --machine ${JSON.stringify(raw)} (expected name:init=<fn>,step=<fn>,input=<Type>[,handled=<fn>])`,
    );
  }
  const name = raw.slice(0, colon);
  const fields = new Map<string, string>();
  for (const part of raw.slice(colon + 1).split(',')) {
    const eq = part.indexOf('=');
    if (eq <= 0 || eq === part.length - 1) {
      throw new Error(`bend-emit refuses: invalid --machine field ${JSON.stringify(part)} in ${JSON.stringify(raw)}`);
    }
    const key = part.slice(0, eq);
    const val = part.slice(eq + 1);
    if (key !== 'init' && key !== 'step' && key !== 'input' && key !== 'handled') {
      throw new Error(`bend-emit refuses: unknown --machine key ${JSON.stringify(key)} in ${JSON.stringify(raw)}`);
    }
    if (fields.has(key)) {
      throw new Error(`bend-emit refuses: duplicate --machine key ${JSON.stringify(key)} in ${JSON.stringify(raw)}`);
    }
    fields.set(key, val);
  }
  const init = fields.get('init');
  const step = fields.get('step');
  const input = fields.get('input');
  const handled = fields.get('handled');
  if (init === undefined || step === undefined || input === undefined) {
    throw new Error(
      `bend-emit refuses: --machine ${JSON.stringify(raw)} must specify init=<fn>, step=<fn>, and input=<Type>`,
    );
  }
  return { name, init, step, input, ...(handled !== undefined ? { handled } : {}) };
}

async function runSkeleton(argv: readonly string[]): Promise<void> {
  const [file, ...rest] = argv;
  if (file === undefined || file.startsWith('-')) {
    throw new Error('bend-emit refuses: usage: bend-emit skeleton <book.bend> [--law a,b | --all]');
  }
  const laws: string[] = [];
  let all = false;
  for (let i = 0; i < rest.length; i++) {
    const arg = rest[i];
    if (arg === '--all') {
      all = true;
    } else if (arg === '--law' || arg === '--laws') {
      const val = rest[i + 1];
      if (val === undefined || val === '' || val.startsWith('-')) {
        throw new Error(`bend-emit refuses: ${arg} requires a law or lemma name`);
      }
      for (const item of val.split(',').filter(Boolean)) {
        laws.push(item);
      }
      i++;
    } else {
      throw new Error(`bend-emit refuses: unknown option ${JSON.stringify(arg)} for skeleton`);
    }
  }
  if (all && laws.length > 0) {
    throw new Error('bend-emit refuses: pass either --law <name> or --all, not both');
  }
  const book = await checkBendFile(file);
  const explicit = laws.length > 0;
  const result = book.skeleton(explicit ? { laws } : {});
  if (explicit && result.skipped.length > 0) {
    throw new Error(`bend-emit refuses: existing proof will not be overwritten: ${result.skipped.join(', ')}`);
  }
  if (!explicit && result.skipped.length > 0) {
    console.error(`bend-emit skeleton: skipped already-proved defs: ${result.skipped.join(', ')}`);
  }
  if (result.source.length > 0) {
    console.log(result.source);
  }
}

export async function run(argv: readonly string[]): Promise<void> {
  if (argv[0] === 'skeleton') {
    await runSkeleton(argv.slice(1));
    return;
  }
  const file = argv[0];
  const second = argv[1];
  const hasOutdir = second !== undefined && !second.startsWith('-');
  const outdir = hasOutdir ? second : '';
  const rest = hasOutdir ? argv.slice(2) : argv.slice(1);
  const usage =
    'bend-emit refuses: usage: bend-emit <model.bend> [<outdir>] --fns a,b [--laws x,y] [--require-laws | --proven-kernel | --code-only] [--counterexample path] [--verify-kernel] [--bend-main path] [--rust-module path | --ts-module path | --sts-module path | --go-module path | --bendrt-lib out.c | [--c-module out.c] [--c-header out.h] [--bc out.bc] [--c-prefix name] [--c-arena] [--target triple] [--clang path] [--thin-lto]] [--machine name:init=f,step=g,input=T[,handled=h]] [--cap N] [--no-corpus [all|a,b]] [--manifest path]';
  if (file === undefined || file.startsWith('-')) {
    throw new Error(usage);
  }
  const opt = (name: string): string => {
    const i = rest.indexOf(name);
    return i >= 0 ? (rest[i + 1] ?? '') : '';
  };
  const optRequired = (name: string): string => {
    const i = rest.indexOf(name);
    if (i < 0) return '';
    const val = rest[i + 1];
    if (val === undefined || val === '' || val.startsWith('-')) {
      throw new Error(`bend-emit refuses: ${name} requires a value`);
    }
    return val;
  };
  const parseNoCorpus = (): string[] => {
    const i = rest.indexOf('--no-corpus');
    if (i < 0) return [];
    const next = rest[i + 1];
    if (next === undefined || next === '' || next.startsWith('-')) return ['*'];
    return next.split(',').filter(Boolean);
  };
  const parseNonNegativeInt = (name: string, fallback: number): number => {
    const raw = opt(name);
    if (raw === '') return fallback;
    const parsed = Number(raw);
    if (!Number.isInteger(parsed) || parsed < 0) {
      throw new Error(`bend-emit refuses: ${name} must be a non-negative integer, got ${JSON.stringify(raw)}`);
    }
    return parsed;
  };
  const opts = (name: string): string[] => {
    const values: string[] = [];
    for (let i = 0; i < rest.length; i++) {
      if (rest[i] === name) {
        const val = rest[i + 1];
        if (val === undefined || val === '' || val.startsWith('-')) {
          throw new Error(`bend-emit refuses: ${name} requires a value`);
        }
        values.push(val);
        i++;
      }
    }
    return values;
  };
  const rustPath = opt('--rust-module');
  const tsPath = opt('--ts-module');
  const stsPath = opt('--sts-module');
  const rawNatRepr = optRequired('--nat-repr');
  if (rawNatRepr !== '' && rawNatRepr !== 'u32' && rawNatRepr !== 'u64' && rawNatRepr !== 'f64') {
    throw new Error(`bend-emit refuses: --nat-repr must be u32, u64, or f64, got ${JSON.stringify(rawNatRepr)}`);
  }
  const natRepr: 'u32' | 'u64' | 'f64' | undefined = rawNatRepr === '' ? undefined : rawNatRepr;
  const goPath = opt('--go-module');
  const bendRtLibPath = optRequired('--bendrt-lib');
  const cModulePath = optRequired('--c-module');
  const cHeaderPath = optRequired('--c-header');
  const bcPath = optRequired('--bc');
  const cPrefix = optRequired('--c-prefix');
  const cArena = rest.includes('--c-arena');
  const bcTarget = optRequired('--target');
  const bcClang = optRequired('--clang');
  const bcThinLto = rest.includes('--thin-lto');
  const requireLaws = rest.includes('--require-laws');
  const provenKernel = rest.includes('--proven-kernel');
  const codeOnly = rest.includes('--code-only');
  const verifyKernel = rest.includes('--verify-kernel');
  const bendMainPath = optRequired('--bend-main');
  const counterexamplePaths = opts('--counterexample');
  const rawLaws = rest.includes('--laws') ? optRequired('--laws') : '';
  const selectedLaws = rawLaws.split(',').filter(Boolean);
  if (requireLaws && codeOnly) {
    throw new Error('bend-emit refuses: cannot combine --require-laws and --code-only');
  }
  if (provenKernel && (requireLaws || codeOnly)) {
    throw new Error('bend-emit refuses: cannot combine --proven-kernel with --require-laws or --code-only');
  }
  if (rest.includes('--laws') && selectedLaws.length === 0) {
    throw new Error('bend-emit refuses: --laws requires at least one law name');
  }
  const claimMode: ClaimMode | undefined = requireLaws
    ? 'claimed'
    : provenKernel
      ? 'proven-kernel'
      : codeOnly
        ? 'code-only'
        : undefined;
  const nonCModules = [
    ...(rustPath ? ['--rust-module'] : []),
    ...(tsPath ? ['--ts-module'] : []),
    ...(stsPath ? ['--sts-module'] : []),
    ...(goPath ? ['--go-module'] : []),
  ];
  const isCMode = Boolean(cModulePath || cHeaderPath || bcPath);
  if (nonCModules.length > 1 || (isCMode && nonCModules.length > 0)) {
    throw new Error('bend-emit refuses: cannot combine multiple module output targets in one invocation');
  }
  if (!isCMode && !bendRtLibPath && nonCModules.length === 0 && !hasOutdir) {
    throw new Error(usage);
  }
  if (cPrefix && !isCMode && !bendRtLibPath) {
    throw new Error('bend-emit refuses: --c-prefix requires --c-module, --c-header, --bc, or --bendrt-lib');
  }
  if (cArena && !isCMode) {
    throw new Error('bend-emit refuses: --c-arena requires --c-module, --c-header, or --bc');
  }
  if ((bcTarget || bcClang || bcThinLto) && !bcPath) {
    throw new Error('bend-emit refuses: --target, --clang, and --thin-lto require --bc');
  }
  if (verifyKernel) {
    verifyWithBendKernel(file, bendMainPath);
  }
  const counterexamples: NegativeCounterexampleResult[] = [];
  for (const cePath of counterexamplePaths) {
    counterexamples.push(await verifyNegativeCounterexample(cePath));
  }
  if (bendRtLibPath) {
    if (rustPath || tsPath || stsPath || goPath || cModulePath || bcPath) {
      throw new Error('bend-emit refuses: cannot combine --bendrt-lib with other module output targets');
    }
    const fns = opt('--fns').split(',').filter(Boolean);
    const emitted = emitBendRtLibrary({
      bendFile: file,
      ...(bendMainPath ? { bendMain: bendMainPath } : {}),
      ...(cPrefix ? { prefix: cPrefix } : {}),
      functions: fns,
      modelName: opt('--model-name') || basename(file),
    });
    writeFileIfChanged(bendRtLibPath, emitted.source);
    const written = [bendRtLibPath];
    if (cHeaderPath) {
      writeFileIfChanged(cHeaderPath, emitted.header);
      written.push(cHeaderPath);
    }
    console.log(
      `bend-emit: ${written.join(', ')}: BendRT C library (${emitted.exports.length} exported fns, prefix ${emitted.prefix})`,
    );
    return;
  }
  const book = await checkBendFile(file);
  const moduleKind = rustPath ? 'rust-module' : tsPath ? 'ts-module' : stsPath ? 'sts-module' : 'go-module';
  const modulePath = opt(`--${moduleKind}`);
  const manifestPath = opt('--manifest');
  const modelName = opt('--model-name') || basename(file);
  const stem = basename(file, '.bend');
  const machines = opts('--machine').map(parseMachineSpec);
  const pathFlags = new Set([
    '--manifest',
    '--c-module',
    '--c-header',
    '--bc',
    '--clang',
    '--bend-main',
    '--counterexample',
  ]);
  const filteredFlags = rest.filter((arg, i) => {
    if (modulePath && arg === modulePath) return false;
    if (pathFlags.has(arg)) return false;
    const prev = rest[i - 1];
    if (prev !== undefined && pathFlags.has(prev)) return false;
    return true;
  });
  const emission = book.emit({
    target: isCMode
      ? {
          kind: 'c-module',
          modelName,
          flags: filteredFlags,
          ...(cPrefix ? { prefix: cPrefix } : {}),
          ...(cArena ? { arena: true } : {}),
          ...(bcTarget ? { targetTriple: bcTarget } : {}),
          ...(bcThinLto ? { thinLto: true } : {}),
          ...(bcPath ? { optLevel: '2' as const } : {}),
        }
      : modulePath
        ? {
            kind: moduleKind,
            modelName,
            flags: filteredFlags,
            ...(natRepr !== undefined ? { natRepr } : {}),
            ...(moduleKind === 'sts-module' || moduleKind === 'ts-module'
              ? {
                  scriptcTypesImport: resolveScriptcTypesImport(modulePath),
                  scriptcMemoryContracts: resolveScriptcMemoryContracts(
                    modulePath,
                    resolveScriptcTypesImport(modulePath),
                  ),
                  ...(resolveAspectsImport(modulePath) !== undefined
                    ? { aspectsImport: resolveAspectsImport(modulePath) }
                    : {}),
                }
              : {}),
          }
        : { kind: 'all', stem },
    modelName,
    functions: opt('--fns').split(',').filter(Boolean),
    laws: selectedLaws,
    ...(claimMode !== undefined ? { claimMode } : {}),
    ...(counterexamples.length > 0 ? { counterexamples } : {}),
    machines,
    cap: parseNonNegativeInt('--cap', 400),
    listLength: parseNonNegativeInt('--len', 3),
    adtDepth: parseNonNegativeInt('--adt-depth', 2),
    properties: parseNonNegativeInt('--props', 200),
    propertyLength: parseNonNegativeInt('--prop-len', 12),
    noCorpus: parseNoCorpus(),
  });
  const writeManifest = (manifest: EmitManifest): void => {
    if (!manifestPath) return;
    writeFileIfChanged(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
  };
  const counts = `${emission.functions} fns, ${emission.laws} laws`;
  if (emission.kind === 'c-module') {
    const written: string[] = [];
    const artifacts: ArtifactManifestEntry[] = [];
    if (cModulePath) {
      writeFileIfChanged(cModulePath, emission.source);
      written.push(cModulePath);
      artifacts.push({ kind: 'c-source', file: basename(cModulePath), digest: blake3Hex(emission.source) });
    }
    if (cHeaderPath) {
      writeFileIfChanged(cHeaderPath, emission.header);
      written.push(cHeaderPath);
      artifacts.push({ kind: 'c-header', file: basename(cHeaderPath), digest: blake3Hex(emission.header) });
    }
    if (bcPath) {
      compileCToBitcode({
        source: emission.source,
        outPath: bcPath,
        ...(bcClang ? { clang: bcClang } : {}),
        ...(bcTarget ? { target: bcTarget } : {}),
        ...(bcThinLto ? { thinLto: true } : {}),
      });
      written.push(bcPath);
      artifacts.push({ kind: 'bitcode', file: basename(bcPath), digest: blake3Hex(readFileSync(bcPath)) });
    }
    writeManifest({ ...emission.manifest, artifacts });
    console.log(`bend-emit: ${written.join(', ')}: ${counts} (prefix ${emission.prefix})`);
    return;
  }
  if (emission.kind === 'module') {
    writeFileIfChanged(modulePath, emission.source);
    const artifacts: ArtifactManifestEntry[] = emission.manifest.artifacts.map((a) => ({
      ...a,
      file: basename(modulePath),
    }));
    writeManifest({ ...emission.manifest, artifacts });
    console.log(`bend-emit: ${modulePath}: ${counts}`);
    return;
  }
  mkdirSync(outdir, { recursive: true });
  writeFileSync(join(outdir, `${stem}.rs`), emission.rust);
  writeFileSync(join(outdir, `${stem}.goose`), emission.goose);
  writeFileSync(join(outdir, `${stem}.go`), emission.go);
  writeFileSync(join(outdir, `${stem}.ts`), emission.typescript);
  writeFileSync(join(outdir, `run_${stem}.ts`), emission.runner);
  writeManifest(emission.manifest);
  console.log(
    `bend-emit: ${stem}: ${counts}, ${emission.cases} corpus cases + ${emission.properties} seeded properties per law -> ${outdir}/${stem}.{rs,goose,go,ts} + run_${stem}.ts`,
  );
}
