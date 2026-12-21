import { existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import type { CreateNodesResult, TargetConfiguration } from 'nx/src/devkit-exports.js';
import typia from 'typia';

export type ArtifactRole = 'codegen' | 'ts-types' | 'native-lib' | 'wasm' | 'cli-bin';

export interface ArtifactTargetFfi {
  readonly manifest?: string;
  readonly sources?: readonly string[];
  readonly declarations?: Readonly<Record<string, string>>;
}

export interface ArtifactCommandEntry {
  readonly command: string;
}

export interface ArtifactTargetOptions {
  readonly command?: string;
  readonly commands?: readonly (string | ArtifactCommandEntry)[];
  readonly output?: string;
  readonly outputDir?: string;
  readonly tsConfig?: string;
  readonly cwd?: string;
  readonly ffi?: ArtifactTargetFfi;
  readonly nativeTest?: string | readonly string[] | boolean;
}

export interface ArtifactDependsOnObject {
  readonly target: string;
  readonly projects?: string | string[];
  readonly dependencies?: boolean;
  readonly params?: 'ignore' | 'forward';
}

export type ArtifactDependsOnItem = string | ArtifactDependsOnObject;

export type ClosedTargetConfiguration = TargetConfiguration<ArtifactTargetOptions>;

export interface ProducerOutputTarget {
  readonly project: string;
  readonly projectRoot: string;
  readonly target: string;
  readonly outputs: readonly string[];
  readonly options?: ArtifactTargetOptions;
}

export interface OutputProducerEntry {
  readonly project: string;
  readonly target: string;
  readonly key: string;
}

export interface IndexedWorkspaceFile {
  readonly file: string;
  readonly hash?: string;
}

// ── Pluggable Backend API (Simple JS Default; Native Radix/Bitset Backend Injectable) ──

export interface ArtifactOutputMatcher {
  readonly hasProducers: boolean;
  findProducersForPath(relPath: string): readonly OutputProducerEntry[];
}

export interface ArtifactMemoCache<V> {
  get(key: string): V | undefined;
  set(key: string, value: V, weightBytes?: number): void;
}

/**
 * Pluggable data-structure backend for workspace artifact dependency inference.
 *
 * In Node/Bun (`@smoothbricks/nx-plugin`), defaults to lightweight native JS `Map`/`Set`
 * structures with zero external dependencies. Static compiler or native graph hosts
 * can inject a compiled radix-trie and dense-bitset backend implementing this contract.
 */
export interface ArtifactInferenceBackend {
  createOutputMatcher(targets: readonly ProducerOutputTarget[]): ArtifactOutputMatcher;
  resolveTransitiveTargets(
    ownerProject: string,
    initialDeps: readonly string[],
    getProjectDeps: (project: string) => readonly string[],
    getProjectTargets: (project: string) => readonly string[],
  ): readonly string[];
  createMemoCache<V>(maxEntries: number): ArtifactMemoCache<V>;
}

class BoundedMapMemoCache<V> implements ArtifactMemoCache<V> {
  readonly #map = new Map<string, V>();
  readonly #maxEntries: number;

  constructor(maxEntries: number) {
    this.#maxEntries = Math.max(16, maxEntries);
  }

  get(key: string): V | undefined {
    const val = this.#map.get(key);
    if (val !== undefined) {
      this.#map.delete(key);
      this.#map.set(key, val);
    }
    return val;
  }

  set(key: string, value: V): void {
    if (this.#map.has(key)) {
      this.#map.delete(key);
    } else if (this.#map.size >= this.#maxEntries) {
      const oldest = this.#map.keys().next();
      if (!oldest.done) this.#map.delete(oldest.value);
    }
    this.#map.set(key, value);
  }
}

interface ExportConditionMap {
  readonly [condition: string]: string | ExportConditionMap | null | undefined;
}

type ExportFieldValue = string | ExportConditionMap | null | undefined;

interface ParsedPackageManifest {
  readonly name?: string;
  readonly types?: string;
  readonly main?: string;
  readonly exports?: ExportFieldValue;
  readonly imports?: ExportConditionMap;
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly devDependencies?: Readonly<Record<string, string>>;
  readonly optionalDependencies?: Readonly<Record<string, string>>;
  readonly peerDependencies?: Readonly<Record<string, string>>;
  readonly nx?: {
    readonly name?: string;
    readonly targets?: Readonly<Record<string, ClosedTargetConfiguration>>;
  };
}

interface UngatedMetadataShape {
  readonly ungated?: boolean | string;
}

const isParsedPackageManifest = typia.createIs<ParsedPackageManifest>();
const isArtifactTargetOptions = typia.createIs<ArtifactTargetOptions>();
interface ArtifactRolesMetadataShape {
  readonly artifactRoles?: readonly ArtifactRole[];
}

const isUngatedMetadata = typia.createIs<UngatedMetadataShape>();
const isArtifactRolesMetadata = typia.createIs<ArtifactRolesMetadataShape>();

/**
 * Normalize a POSIX workspace-relative path (collapsing `.` / `..`, trimming leading `./` and trailing `/`).
 */
export function normalizePosixRelPath(raw: string): string {
  const replaced = raw.replaceAll('\\', '/');
  const parts = replaced.split('/');
  const out: string[] = [];
  for (const part of parts) {
    if (part === '' || part === '.') continue;
    if (part === '..') {
      if (out.length > 0 && out[out.length - 1] !== '..') out.pop();
      else out.push('..');
    } else {
      out.push(part);
    }
  }
  return out.join('/');
}

function posixDirname(relPath: string): string {
  const idx = relPath.lastIndexOf('/');
  return idx === -1 ? '' : relPath.slice(0, idx);
}

function joinPosix(baseDir: string, rel: string): string {
  if (baseDir === '' || baseDir === '.') return normalizePosixRelPath(rel);
  return normalizePosixRelPath(`${baseDir}/${rel}`);
}

function lookupOptionString(options: ArtifactTargetOptions | undefined, key: string): string | null {
  if (options === undefined) return null;
  if (key === 'output' && typeof options.output === 'string') return options.output;
  if (key === 'outputDir' && typeof options.outputDir === 'string') return options.outputDir;
  if (key === 'tsConfig' && typeof options.tsConfig === 'string') return options.tsConfig;
  if (key === 'cwd' && typeof options.cwd === 'string') return options.cwd;
  if (key === 'command' && typeof options.command === 'string') return options.command;
  return null;
}

/**
 * Interpolate Nx output tokens (`{projectRoot}`, `{workspaceRoot}`, `{projectName}`, `{options.*}`) into a
 * workspace-relative pattern.
 */
export function interpolateOutputPattern(
  pattern: string,
  projectName: string,
  projectRoot: string,
  options?: ArtifactTargetOptions,
): string {
  const cleanRoot = projectRoot === '.' ? '' : projectRoot.replace(/^\/+|\/+$/gu, '');
  let result = pattern.trim();
  const negated = result.startsWith('!');
  if (negated) result = result.slice(1).trim();

  for (let pass = 0; pass < 3; pass += 1) {
    const next = result.replaceAll(/\{options\.([^}]+)\}/gu, (_m, key: string) => {
      const val = lookupOptionString(options, key);
      return val ?? '';
    });
    if (next === result) break;
    result = next;
  }

  result = result.replaceAll('{projectName}', projectName);
  result = result.replaceAll('{workspaceRoot}/', '');
  result = result.replaceAll('{workspaceRoot}', '');
  if (cleanRoot === '') {
    result = result.replaceAll('{projectRoot}/', '');
    result = result.replaceAll('{projectRoot}', '');
  } else {
    result = result.replaceAll('{projectRoot}', cleanRoot);
  }

  const trailingSlash = result.endsWith('/');
  const segments = result.split('/');
  const collapsed: string[] = [];
  for (const seg of segments) {
    if (seg === '' || seg === '.') continue;
    if (seg === '..') {
      if (collapsed.length > 0 && collapsed[collapsed.length - 1] !== '..') collapsed.pop();
      else collapsed.push('..');
    } else {
      collapsed.push(seg);
    }
  }
  const joined = collapsed.join('/');
  const formatted = trailingSlash && joined !== '' ? `${joined}/` : joined;
  return negated && formatted !== '' ? `!${formatted}` : formatted;
}

function expandBraces(pattern: string): string[] {
  let depth = 0;
  let open = -1;
  let close = -1;
  for (let i = 0; i < pattern.length; i += 1) {
    const ch = pattern[i];
    if (ch === '{') {
      if (depth === 0) open = i;
      depth += 1;
    } else if (ch === '}') {
      depth -= 1;
      if (depth === 0 && open !== -1) {
        close = i;
        break;
      }
    }
  }
  if (open === -1 || close === -1) return [pattern];
  const prefix = pattern.slice(0, open);
  const suffix = pattern.slice(close + 1);
  const inner = pattern.slice(open + 1, close);
  const alternatives: string[] = [];
  let cur = '';
  let innerDepth = 0;
  for (const ch of inner) {
    if (ch === '{') innerDepth += 1;
    else if (ch === '}') innerDepth -= 1;
    if (ch === ',' && innerDepth === 0) {
      alternatives.push(cur);
      cur = '';
    } else {
      cur += ch;
    }
  }
  alternatives.push(cur);
  const results: string[] = [];
  for (const alt of alternatives) {
    for (const expanded of expandBraces(`${prefix}${alt}${suffix}`)) {
      results.push(expanded);
    }
  }
  return results;
}

function hasGlobWildcard(pattern: string): boolean {
  return pattern.includes('*') || pattern.includes('?') || pattern.includes('{');
}

function matchSingleSegment(segPattern: string, seg: string): boolean {
  let pi = 0;
  let si = 0;
  let starPi = -1;
  let starSi = 0;
  while (si < seg.length) {
    const pc = segPattern[pi];
    if (pc === '?' || pc === seg[si]) {
      pi += 1;
      si += 1;
    } else if (pc === '*') {
      starPi = pi;
      pi += 1;
      starSi = si;
    } else if (starPi !== -1) {
      pi = starPi + 1;
      starSi += 1;
      si = starSi;
    } else {
      return false;
    }
  }
  while (segPattern[pi] === '*') pi += 1;
  return pi === segPattern.length;
}

function matchSegmentsAt(pSegs: readonly string[], pIdx: number, pathSegs: readonly string[], sIdx: number): boolean {
  if (pIdx === pSegs.length) return sIdx === pathSegs.length;
  const p = pSegs[pIdx];
  if (p === '**') {
    if (matchSegmentsAt(pSegs, pIdx + 1, pathSegs, sIdx)) return true;
    return sIdx < pathSegs.length && matchSegmentsAt(pSegs, pIdx, pathSegs, sIdx + 1);
  }
  if (sIdx === pathSegs.length) return false;
  const s = pathSegs[sIdx];
  if (p === undefined || s === undefined) return false;
  return matchSingleSegment(p, s) && matchSegmentsAt(pSegs, pIdx + 1, pathSegs, sIdx + 1);
}

function splitPathSegments(norm: string): string[] {
  return norm === '' ? [] : norm.split('/');
}

/**
 * Lightweight POSIX glob matcher supporting `*`, `**`, `?`, and `{a,b}` brace expansion.
 */
export function matchesLightweightGlob(pattern: string, candidatePath: string): boolean {
  const normCandidate = normalizePosixRelPath(candidatePath);
  const pathSegs = splitPathSegments(normCandidate);
  for (const variant of expandBraces(pattern)) {
    const normPattern = normalizePosixRelPath(variant);
    if (normPattern === normCandidate) return true;
    const pSegs = splitPathSegments(normPattern);
    if (matchSegmentsAt(pSegs, 0, pathSegs, 0)) return true;
  }
  return false;
}

/**
 * Default JS `Map`-backed output matcher for Node/Bun when no custom host backend is injected.
 */
interface DirPrefixTrieNode {
  readonly children: Map<string, DirPrefixTrieNode>;
  readonly entries: OutputProducerEntry[];
}

function createDirPrefixTrieNode(): DirPrefixTrieNode {
  return { children: new Map<string, DirPrefixTrieNode>(), entries: [] };
}

export class OutputProducerIndex implements ArtifactOutputMatcher {
  readonly #exact = new Map<string, OutputProducerEntry[]>();
  readonly #dirPrefixRoot: DirPrefixTrieNode = createDirPrefixTrieNode();
  #hasDirPrefixes = false;
  readonly #globs: { readonly pattern: string; readonly entry: OutputProducerEntry }[] = [];
  readonly #negations = new Map<string, string[]>();
  readonly hasProducers: boolean;

  constructor(targets: readonly ProducerOutputTarget[]) {
    let anyProducer = false;
    for (const target of targets) {
      const entry: OutputProducerEntry = {
        project: target.project,
        target: target.target,
        key: `${target.project}:${target.target}`,
      };
      for (const raw of target.outputs) {
        const interpolated = interpolateOutputPattern(raw, target.project, target.projectRoot, target.options);
        if (interpolated === '') continue;
        if (interpolated.startsWith('!')) {
          const negPat = interpolated.slice(1);
          if (negPat !== '') {
            const list = this.#negations.get(entry.key) ?? [];
            list.push(negPat);
            this.#negations.set(entry.key, list);
          }
          continue;
        }
        anyProducer = true;
        if (hasGlobWildcard(interpolated)) {
          this.#globs.push({ pattern: interpolated, entry });
        } else {
          const norm = normalizePosixRelPath(interpolated);
          if (norm === '') continue;
          const existing = this.#exact.get(norm) ?? [];
          if (!existing.some((e) => e.key === entry.key)) existing.push(entry);
          this.#exact.set(norm, existing);
          const lastSeg = norm.slice(norm.lastIndexOf('/') + 1);
          if (interpolated.endsWith('/') || !lastSeg.includes('.')) {
            this.#insertDirPrefix(norm, entry);
          }
        }
      }
    }
    this.hasProducers = anyProducer;
  }

  #insertDirPrefix(normDir: string, entry: OutputProducerEntry): void {
    let node = this.#dirPrefixRoot;
    for (const seg of normDir.split('/')) {
      if (seg === '') continue;
      let next = node.children.get(seg);
      if (next === undefined) {
        next = createDirPrefixTrieNode();
        node.children.set(seg, next);
      }
      node = next;
    }
    if (!node.entries.some((existing) => existing.key === entry.key)) {
      node.entries.push(entry);
      this.#hasDirPrefixes = true;
    }
  }

  #isExcluded(entryKey: string, normPath: string): boolean {
    const negs = this.#negations.get(entryKey);
    if (negs === undefined) return false;
    for (const pat of negs) {
      const normNeg = normalizePosixRelPath(pat);
      if (normNeg === normPath || normPath.startsWith(`${normNeg}/`) || matchesLightweightGlob(pat, normPath)) {
        return true;
      }
    }
    return false;
  }

  findProducersForPath(relPath: string): readonly OutputProducerEntry[] {
    if (!this.hasProducers) return [];
    const norm = normalizePosixRelPath(relPath);
    if (norm === '') return [];
    const seen = new Set<string>();
    const out: OutputProducerEntry[] = [];
    const add = (entry: OutputProducerEntry): void => {
      if (!seen.has(entry.key) && !this.#isExcluded(entry.key, norm)) {
        seen.add(entry.key);
        out.push(entry);
      }
    };
    const exact = this.#exact.get(norm);
    if (exact !== undefined) {
      for (const entry of exact) add(entry);
    }
    if (this.#hasDirPrefixes) {
      let node: DirPrefixTrieNode | undefined = this.#dirPrefixRoot;
      const segs = norm.split('/');
      // Only strict ancestor directories match a prefix (the exact path was checked via #exact).
      for (let i = 0; i < segs.length - 1; i += 1) {
        const seg = segs[i];
        if (seg === undefined) break;
        node = node.children.get(seg);
        if (node === undefined) break;
        for (const entry of node.entries) add(entry);
      }
    }
    for (const { pattern, entry } of this.#globs) {
      if (matchesLightweightGlob(pattern, norm)) add(entry);
    }
    return out;
  }
}

export const DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND: ArtifactInferenceBackend = {
  createOutputMatcher(targets: readonly ProducerOutputTarget[]): ArtifactOutputMatcher {
    return new OutputProducerIndex(targets);
  },
  resolveTransitiveTargets(
    ownerProject: string,
    initialDeps: readonly string[],
    getProjectDeps: (project: string) => readonly string[],
    getProjectTargets: (project: string) => readonly string[],
  ): readonly string[] {
    const visited = new Set<string>([ownerProject]);
    const queue: string[] = [...initialDeps];
    const edges = new Set<string>();
    while (queue.length > 0) {
      const dep = queue.shift();
      if (dep === undefined || visited.has(dep)) continue;
      visited.add(dep);
      for (const target of getProjectTargets(dep)) {
        edges.add(`${dep}:${target}`);
      }
      for (const next of getProjectDeps(dep)) {
        if (!visited.has(next)) queue.push(next);
      }
    }
    return [...edges].sort();
  },
  createMemoCache<V>(maxEntries: number): ArtifactMemoCache<V> {
    return new BoundedMapMemoCache<V>(maxEntries);
  },
};

let activeArtifactBackend: ArtifactInferenceBackend = DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND;

export function getArtifactInferenceBackend(): ArtifactInferenceBackend {
  return activeArtifactBackend;
}

export function registerArtifactInferenceBackend(backend: ArtifactInferenceBackend): void {
  activeArtifactBackend = backend;
}

export function resetArtifactInferenceBackend(): void {
  activeArtifactBackend = DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND;
}

function isTestTargetName(name: string): boolean {
  if (name === 'test-watch' || name.endsWith(':watch')) return false;
  return (
    name === 'test' ||
    name.startsWith('test-') ||
    name.startsWith('test:') ||
    name === 'cargo-test' ||
    name.startsWith('cargo-test-') ||
    name === 'napi-test'
  );
}

function isUngatedTarget(target: ClosedTargetConfiguration): boolean {
  const meta = target.metadata;
  return isUngatedMetadata(meta) && meta.ungated !== undefined;
}

function isValidationOrLifecycleTarget(name: string): boolean {
  if (isTestTargetName(name)) return true;
  if (name === 'mutation' || name.startsWith('mutation-') || name === 'bench' || name.startsWith('bench-')) {
    return true;
  }
  return (
    name === 'lint' ||
    name === 'cargo-lint' ||
    name.startsWith('cargo-lint-') ||
    name === 'tidy' ||
    name === 'shard-timings' ||
    name === 'typecheck' ||
    name === 'typecheck-tests' ||
    name === 'typecheck-tests:watch' ||
    name === 'test-watch' ||
    name === 'cargo-fetch' ||
    name === 'deploy' ||
    name === 'dev' ||
    name.startsWith('dev-')
  );
}

function extractTargetOptions(target: ClosedTargetConfiguration): ArtifactTargetOptions | undefined {
  return isArtifactTargetOptions(target.options) ? target.options : undefined;
}

function extractCommandsText(target: ClosedTargetConfiguration): string {
  const opts = extractTargetOptions(target);
  if (opts === undefined) return '';
  if (typeof opts.command === 'string') return opts.command;
  if (!Array.isArray(opts.commands)) return '';
  const parts: string[] = [];
  for (const item of opts.commands) {
    if (typeof item === 'string') parts.push(item);
    else parts.push(item.command);
  }
  return parts.join(' && ');
}

function hasGeneratedSourceExt(path: string): boolean {
  return (
    path.endsWith('.ts') ||
    path.endsWith('.tsx') ||
    path.endsWith('.mts') ||
    path.endsWith('.cts') ||
    path.endsWith('.rs') ||
    path.endsWith('.h')
  );
}

function projectRelativeOutput(normOut: string, projectRoot: string): string {
  if (projectRoot === '.' || projectRoot === '') return normOut;
  const prefix = `${projectRoot}/`;
  return normOut.startsWith(prefix) ? normOut.slice(prefix.length) : normOut;
}

function isGeneratedSourceOutput(normOut: string, projectRoot: string): boolean {
  const rel = projectRelativeOutput(normOut, projectRoot);
  if (rel === 'worker-configuration.d.ts') return true;
  if (rel === 'src/published' || rel.startsWith('src/published/')) return true;
  if (rel.startsWith('generated/') && (hasGeneratedSourceExt(rel) || !rel.includes('.'))) return true;
  const inSrcOrCrates =
    rel.startsWith('src/') || normOut.includes('/src/') || rel.startsWith('crates/') || normOut.includes('/crates/');
  return inSrcOrCrates && hasGeneratedSourceExt(normOut);
}

function classifyCodegenLanguageKind(
  projectName: string,
  projectRoot: string,
  targetName: string,
  target: ClosedTargetConfiguration,
): 'foreign-only' | 'ts-or-mixed' {
  if (targetName === 'rustabi' || targetName.startsWith('rustabi-')) return 'foreign-only';
  const opts = extractTargetOptions(target);
  let sawOutput = false;
  for (const raw of target.outputs ?? []) {
    if (raw.startsWith('!')) continue;
    sawOutput = true;
    const o = normalizePosixRelPath(interpolateOutputPattern(raw, projectName, projectRoot, opts));
    if (!o.endsWith('.rs') && !o.endsWith('.h') && !o.endsWith('.c')) {
      return 'ts-or-mixed';
    }
  }
  return sawOutput ? 'foreign-only' : 'ts-or-mixed';
}

export function isDedicatedTsTypesTargetName(name: string): boolean {
  return (
    name === 'tsc-js' ||
    name === 'build-js' ||
    name === 'build-types' ||
    name === 'tsdown-js' ||
    name === 'tsc-prelude-js'
  );
}

export interface ClassifyProducerInput {
  readonly projectName: string;
  readonly projectRoot: string;
  readonly targetName: string;
  readonly target: ClosedTargetConfiguration;
  readonly projectHasDedicatedTsTypes?: boolean;
  readonly packageExportsDistTypes?: boolean;
}

/**
 * Classify a producer target into zero or more generic public SmoothBricks artifact roles:
 * `codegen`, `ts-types`, `native-lib`, `wasm`, `cli-bin`.
 */
export function classifyProducerArtifactRoles(input: ClassifyProducerInput): readonly ArtifactRole[] {
  const { projectName, projectRoot, targetName, target } = input;
  if (isValidationOrLifecycleTarget(targetName)) return [];
  if (target.executor === 'nx:noop') {
    if (targetName === 'napi-native') return ['native-lib'];
    if (targetName === 'cli-native' || targetName === 'scriptc-native') return ['cli-bin'];
    return [];
  }

  const opts = extractTargetOptions(target);
  const cmd = extractCommandsText(target);
  const normOutputs = (target.outputs ?? [])
    .filter((o) => !o.startsWith('!'))
    .map((o) => normalizePosixRelPath(interpolateOutputPattern(o, projectName, projectRoot, opts)));

  const roles: ArtifactRole[] = [];
  const add = (role: ArtifactRole): void => {
    if (!roles.includes(role)) roles.push(role);
  };

  if (isArtifactRolesMetadata(target.metadata) && target.metadata.artifactRoles !== undefined) {
    for (const role of target.metadata.artifactRoles) {
      add(role);
    }
  }

  const hasNativeArchive = normOutputs.some(
    (o) => o.endsWith('.a') || o.endsWith('.o') || o.endsWith('.so') || o.endsWith('.dylib'),
  );
  if (
    targetName.startsWith('generate-') ||
    targetName === 'producer-validators' ||
    targetName === 'producer-validators-source' ||
    targetName === 'wrangler-types' ||
    targetName === 'rustabi' ||
    targetName.startsWith('rustabi-') ||
    (!hasNativeArchive &&
      normOutputs.some(
        (o) =>
          isGeneratedSourceOutput(o, projectRoot) ||
          o.endsWith('/ffi-profile.json') ||
          o === 'ffi-profile.json' ||
          o.endsWith('-ffi.json'),
      ))
  ) {
    add('codegen');
  }

  if (
    targetName === 'cargo-wasm' ||
    targetName === 'build-wasm' ||
    targetName.startsWith('build-wasm-') ||
    targetName === 'copy-wasm' ||
    normOutputs.some((o) => o.endsWith('.wasm') || o.includes('.wasm')) ||
    cmd.includes('--emit=wasm') ||
    (cmd.includes('--out ') && cmd.includes('.wasm'))
  ) {
    add('wasm');
  }

  if (
    targetName === 'build-native' ||
    targetName.startsWith('build-native-') ||
    (targetName.startsWith('napi-') && targetName !== 'napi-test') ||
    targetName === 'cargo-napi' ||
    targetName === 'core-archive' ||
    targetName.startsWith('obj-') ||
    target.executor === '@smoothbricks/nx-plugin:cargo-zigbuild' ||
    normOutputs.some(
      (o) =>
        o.endsWith('.a') ||
        o.endsWith('.o') ||
        o.endsWith('.so') ||
        o.endsWith('.dylib') ||
        o.endsWith('.node') ||
        o.includes('.{dylib,so}') ||
        o.includes('.{so,dylib}') ||
        o.includes('/native-dev/') ||
        o.includes('/native-debug/') ||
        o.includes('/dist/native/'),
    ) ||
    (!roles.includes('codegen') &&
      (cmd.includes('--emit=obj') ||
        cmd.includes('llvm-ar rcs') ||
        cmd.includes('ar rcs') ||
        cmd.includes('clang -c') ||
        cmd.includes('zig cc -c')))
  ) {
    add('native-lib');
  }

  const hasCliBinOutput = normOutputs.some((o) => {
    if (hasGeneratedSourceExt(o) || o.endsWith('.js') || o.endsWith('.mjs') || o.endsWith('.cjs')) return false;
    const rel = projectRelativeOutput(o, projectRoot);
    return (
      rel === 'dist-bin' ||
      rel.startsWith('dist-bin/') ||
      rel === 'dist/bin' ||
      rel.startsWith('dist/bin/') ||
      rel === '.bin' ||
      rel.startsWith('.bin/') ||
      o.includes('/dist-bin/')
    );
  });
  if (
    targetName === 'build-cli' ||
    targetName.startsWith('build-cli-') ||
    targetName === 'build-exe' ||
    targetName.startsWith('build-exe-') ||
    targetName === 'cli-native' ||
    targetName === 'scriptc-native' ||
    target.executor === '@smoothbricks/nx-plugin:scriptc-native' ||
    hasCliBinOutput ||
    cmd.includes('--emit=exe')
  ) {
    add('cli-bin');
  }

  if (
    isDedicatedTsTypesTargetName(targetName) ||
    targetName.startsWith('tsc-') ||
    target.executor === '@smoothbricks/nx-plugin:typescript-emit'
  ) {
    add('ts-types');
    if (
      targetName.startsWith('tsc-') &&
      /^(?:.*[-_.])?(?:manifest|validator|validators|codegen|schema|gen|generated)(?:[-_.].*)?$/i.test(
        targetName.slice('tsc-'.length),
      )
    ) {
      add('codegen');
    }
  } else if (roles.length === 0) {
    const emitsTsc =
      !cmd.includes('--noEmit') &&
      (cmd.startsWith('tsc ') ||
        cmd.includes(' tsc ') ||
        cmd.startsWith('ttsc ') ||
        cmd.includes(' ttsc ') ||
        cmd.startsWith('stsc emit ') ||
        cmd.includes(' stsc emit ') ||
        cmd.includes('SMOO_TYPECHECK_TSC'));
    const hasDts = normOutputs.some(
      (o) => (o.includes('/dist') || o.startsWith('dist')) && (o.includes('d.ts') || o.includes('d.mts')),
    );
    const isFallbackBuild =
      targetName === 'build' &&
      input.projectHasDedicatedTsTypes !== true &&
      (emitsTsc ||
        (input.packageExportsDistTypes === true &&
          normOutputs.some((o) => o.endsWith('/dist') || o === 'dist' || o.includes('/dist/')) &&
          !cmd.includes('vite ') &&
          !cmd.includes('scriptc ') &&
          !cmd.includes('cargo ')));
    if (hasDts || emitsTsc || isFallbackBuild) {
      add('ts-types');
    }
  }

  return roles;
}

/**
 * Strip `//` and `/* ... * /` comments while preserving string literals and `/// <reference path=... />` directives.
 */
function stripCommentsPreservingLiterals(text: string): string {
  if (!text.includes('//') && !text.includes('/*')) return text;
  const out: string[] = [];
  let segStart = 0;
  let i = 0;
  const len = text.length;
  while (i < len) {
    const ch = text[i];
    if (ch === '/' && text[i + 1] === '/') {
      if (text[i + 2] === '/' && text.slice(i, i + 40).includes('<reference')) {
        const nl = text.indexOf('\n', i);
        if (nl === -1) break;
        i = nl + 1;
        continue;
      }
      if (i > segStart) out.push(text.slice(segStart, i));
      const nl = text.indexOf('\n', i + 2);
      if (nl === -1) {
        segStart = len;
        break;
      }
      out.push('\n');
      i = nl + 1;
      segStart = i;
      continue;
    }
    if (ch === '/' && text[i + 1] === '*') {
      if (i > segStart) out.push(text.slice(segStart, i));
      const end = text.indexOf('*/', i + 2);
      if (end === -1) {
        segStart = len;
        break;
      }
      out.push(' ');
      i = end + 2;
      segStart = i;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      const quote = ch;
      let j = i + 1;
      while (j < len) {
        if (text[j] === '\\') {
          j += 2;
          continue;
        }
        if (text[j] === quote) {
          j += 1;
          break;
        }
        j += 1;
      }
      i = j;
      continue;
    }
    i += 1;
  }
  if (segStart === 0) return text;
  if (segStart < len) out.push(text.slice(segStart));
  return out.join('');
}

const TS_IMPORT_RE =
  /(?:(?:import|export)\s+(?:type\s+)?(?:[^'"`]*?\s+from\s+)?|import\s*\(\s*|require\s*\(\s*|new\s+URL\s*\(\s*)['"]([^'"]+)['"]/gu;
const TRIPLE_SLASH_RE = /\/\/\/\s*<reference\s+path=['"]([^'"]+)['"]/gu;
const DIST_LITERAL_RE = /['"]((?:\.\.?\/)*dist(?:-node|-bin)?\/[^'"\s]+)['"]/gu;
const RUST_INCLUDE_RE = /\binclude(?:_bytes|_str)?!\s*\(\s*"([^"]+)"\s*\)/gu;
const RUST_MANIFEST_INCLUDE_RE =
  /\binclude(?:_bytes|_str)?!\s*\(\s*concat!\s*\(\s*env!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*"([^"]+)"\s*\)\s*\)/gu;
const RUST_PATH_ATTR_RE = /#\[\s*path\s*=\s*"([^"]+)"\s*\]/gu;
const RUST_CARGO_DIRECTIVE_RE = /cargo::?(?:rerun-if-changed|rustc-link-search)=(?:native=)?([^\s"\\)]+)/gu;

export function extractTypeScriptSpecifiers(text: string, includeDistLiterals: boolean): string[] {
  const hasImportLike =
    text.includes('import') || text.includes('export') || text.includes('require') || text.includes('URL');
  const hasTripleSlash = text.includes('<reference');
  const hasDist = includeDistLiterals && text.includes('dist');
  if (!hasImportLike && !hasTripleSlash && !hasDist) return [];

  const cleaned = stripCommentsPreservingLiterals(text);
  const found = new Set<string>();
  if (hasImportLike) {
    for (const match of cleaned.matchAll(TS_IMPORT_RE)) {
      const spec = match[1];
      if (spec !== undefined && spec !== '') found.add(spec);
    }
  }
  if (hasTripleSlash) {
    for (const match of cleaned.matchAll(TRIPLE_SLASH_RE)) {
      const spec = match[1];
      if (spec !== undefined && spec !== '') found.add(spec);
    }
  }
  if (hasDist) {
    for (const match of cleaned.matchAll(DIST_LITERAL_RE)) {
      const spec = match[1];
      if (spec !== undefined && spec !== '') found.add(spec);
    }
  }
  return [...found];
}

export function extractRustIncludePaths(text: string): string[] {
  const hasInclude = text.includes('include');
  const hasPathAttr = text.includes('path');
  const hasCargo = text.includes('cargo:');
  if (!hasInclude && !hasPathAttr && !hasCargo) return [];

  const cleaned = stripCommentsPreservingLiterals(text);
  const found = new Set<string>();
  if (hasInclude) {
    for (const match of cleaned.matchAll(RUST_INCLUDE_RE)) {
      const rel = match[1];
      if (rel !== undefined && rel !== '') found.add(rel);
    }
    if (cleaned.includes('CARGO_MANIFEST_DIR')) {
      for (const match of cleaned.matchAll(RUST_MANIFEST_INCLUDE_RE)) {
        const rel = match[1];
        if (rel !== undefined && rel !== '') found.add(rel.replace(/^\/+/u, ''));
      }
    }
  }
  if (hasPathAttr) {
    for (const match of cleaned.matchAll(RUST_PATH_ATTR_RE)) {
      const rel = match[1];
      if (rel !== undefined && rel !== '') found.add(rel);
    }
  }
  if (hasCargo) {
    for (const match of cleaned.matchAll(RUST_CARGO_DIRECTIVE_RE)) {
      const rel = match[1];
      if (rel !== undefined && rel !== '' && !rel.includes('{') && !rel.includes('$')) {
        found.add(rel);
      }
    }
  }
  return [...found];
}

interface WorkspaceProjectSummary {
  readonly projectName: string;
  readonly projectRoot: string;
  readonly packageName: string;
  readonly runtimeDepProjects: readonly string[];
  readonly devDepProjects: readonly string[];
  readonly allDepProjects: readonly string[];
  readonly exportsField: ExportFieldValue;
  readonly importsField: ExportConditionMap | undefined;
  readonly typesField: string | undefined;
  readonly mainField: string | undefined;
  readonly packageExportsDistTypes: boolean;
  readonly inferredTargets: Record<string, ClosedTargetConfiguration>;
  readonly declaredTargets: Record<string, ClosedTargetConfiguration>;
  readonly mergedTargets: Record<string, ClosedTargetConfiguration>;
}

function mentionsDistTypes(val: ExportFieldValue): boolean {
  if (typeof val === 'string') {
    return (val.startsWith('./dist') || val.startsWith('dist')) && (val.endsWith('.d.ts') || val.endsWith('.d.mts'));
  }
  if (val !== null && val !== undefined) {
    for (const v of Object.values(val)) {
      if (mentionsDistTypes(v)) return true;
    }
  }
  return false;
}

function resolveConditionValue(val: ExportFieldValue, conditions: readonly string[]): string | null {
  if (typeof val === 'string') return val;
  if (val === null || val === undefined) return null;
  for (const cond of conditions) {
    if (cond in val) {
      const resolved = resolveConditionValue(val[cond], conditions);
      if (resolved !== null) return resolved;
    }
  }
  for (const v of Object.values(val)) {
    const resolved = resolveConditionValue(v, conditions);
    if (resolved !== null) return resolved;
  }
  return null;
}

function matchSubpathMap(
  projectRoot: string,
  mapObj: ExportConditionMap,
  subpath: string,
  conditions: readonly string[],
): string | null {
  const direct = mapObj[subpath];
  if (direct !== undefined) {
    const target = resolveConditionValue(direct, conditions);
    if (target !== null) return joinPosix(projectRoot, target);
  }
  let bestTarget: string | null = null;
  let bestScore = -1;
  for (const [key, val] of Object.entries(mapObj)) {
    const starIdx = key.indexOf('*');
    if (starIdx === -1) continue;
    const prefix = key.slice(0, starIdx);
    const suffix = key.slice(starIdx + 1);
    if (subpath.length >= prefix.length + suffix.length && subpath.startsWith(prefix) && subpath.endsWith(suffix)) {
      const score = (prefix.length << 12) + suffix.length;
      if (score > bestScore) {
        const captured = subpath.slice(prefix.length, subpath.length - suffix.length);
        const target = resolveConditionValue(val, conditions);
        if (target !== null) {
          bestScore = score;
          bestTarget = joinPosix(projectRoot, target.replaceAll('*', captured));
        }
      }
    }
  }
  return bestTarget;
}

function resolvePackageExportRel(
  summary: WorkspaceProjectSummary,
  subpath: string,
  conditions: readonly string[],
): string | null {
  const exp = summary.exportsField;
  if (typeof exp === 'string') {
    return subpath === '.' ? joinPosix(summary.projectRoot, exp) : null;
  }
  if (exp !== null && exp !== undefined) {
    const hasSubpathKeys = Object.keys(exp).some((k) => k === '.' || k.startsWith('./'));
    if (hasSubpathKeys) {
      const hit = matchSubpathMap(summary.projectRoot, exp, subpath, conditions);
      if (hit !== null) return hit;
    } else if (subpath === '.') {
      const target = resolveConditionValue(exp, conditions);
      if (target !== null) return joinPosix(summary.projectRoot, target);
    }
  }
  if (subpath === '.') {
    const fallback = summary.typesField ?? summary.mainField;
    if (fallback !== undefined) return joinPosix(summary.projectRoot, fallback);
  }
  return null;
}

function expandTsCandidates(rel: string): string[] {
  const norm = normalizePosixRelPath(rel);
  const out = new Set<string>([norm]);
  if (norm.endsWith('.js')) {
    const stem = norm.slice(0, -3);
    out.add(`${stem}.ts`);
    out.add(`${stem}.tsx`);
    out.add(`${stem}.d.ts`);
  } else if (norm.endsWith('.mjs')) {
    const stem = norm.slice(0, -4);
    out.add(`${stem}.mts`);
    out.add(`${stem}.d.mts`);
  } else if (norm.endsWith('.cjs')) {
    const stem = norm.slice(0, -4);
    out.add(`${stem}.cts`);
    out.add(`${stem}.d.cts`);
  } else if (!norm.includes('.') || !/\.[a-z0-9]+$/iu.test(norm)) {
    out.add(`${norm}.ts`);
    out.add(`${norm}.tsx`);
    out.add(`${norm}.d.ts`);
    out.add(`${norm}/index.ts`);
    out.add(`${norm}/index.d.ts`);
  }
  return [...out];
}

const SKIP_DIRS = new Set([
  'node_modules',
  '.git',
  'dist',
  'dist-node',
  'dist-bin',
  'dist-wasm',
  'target',
  '.cache',
  '.nx',
  'build',
]);

function collectFallbackSourceFiles(
  workspaceRoot: string,
  projectRoot: string,
  extFilter: '.ts' | '.rs',
): IndexedWorkspaceFile[] {
  const absRoot = projectRoot === '.' ? workspaceRoot : join(workspaceRoot, projectRoot);
  if (!existsSync(absRoot)) return [];
  const files: IndexedWorkspaceFile[] = [];
  const walk = (absDir: string, relDir: string, depth: number): void => {
    if (depth > 8) return;
    let entries;
    try {
      entries = readdirSync(absDir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      if (entry.isDirectory()) {
        if (SKIP_DIRS.has(entry.name)) continue;
        const childAbs = join(absDir, entry.name);
        if (depth > 0 && existsSync(join(childAbs, 'package.json'))) continue;
        walk(childAbs, relDir === '' ? entry.name : `${relDir}/${entry.name}`, depth + 1);
      } else if (entry.isFile()) {
        const name = entry.name;
        const matches =
          extFilter === '.ts'
            ? (name.endsWith('.ts') || name.endsWith('.tsx') || name.endsWith('.mts') || name.endsWith('.cts')) &&
              !name.endsWith('.d.ts')
            : name.endsWith('.rs');
        if (matches) {
          files.push({ file: relDir === '' ? name : `${relDir}/${name}` });
        }
      }
    }
  };
  const rootPrefix = projectRoot === '.' ? '' : projectRoot;
  if (extFilter === '.rs') {
    const rootBuildRs = join(absRoot, 'build.rs');
    if (existsSync(rootBuildRs)) {
      files.push({ file: rootPrefix === '' ? 'build.rs' : `${rootPrefix}/build.rs` });
    }
  }
  for (const sub of extFilter === '.ts' ? ['src', 'test', 'tests'] : ['src', 'crates', 'tests']) {
    const subAbs = join(absRoot, sub);
    if (existsSync(subAbs)) {
      walk(subAbs, rootPrefix === '' ? sub : `${rootPrefix}/${sub}`, 1);
    }
  }
  return files;
}

function isTsSourcePath(relPath: string): boolean {
  if (relPath.endsWith('.d.ts') || relPath.endsWith('.d.mts') || relPath.endsWith('.d.cts')) return false;
  return relPath.endsWith('.ts') || relPath.endsWith('.tsx') || relPath.endsWith('.mts') || relPath.endsWith('.cts');
}

function hasIgnoredSegment(relWithinProject: string): boolean {
  for (const seg of relWithinProject.split('/')) {
    if (SKIP_DIRS.has(seg)) return true;
  }
  return false;
}

function splitPkgSpec(spec: string): { readonly pkg: string; readonly subpath: string } | null {
  if (
    spec.startsWith('.') ||
    spec.startsWith('/') ||
    spec.startsWith('#') ||
    spec.startsWith('node:') ||
    spec.startsWith('bun:')
  ) {
    return null;
  }
  const parts = spec.split('/');
  if (spec.startsWith('@')) {
    if (parts.length < 2) return null;
    const pkg = `${parts[0]}/${parts[1]}`;
    const rest = parts.slice(2).join('/');
    return { pkg, subpath: rest === '' ? '.' : `./${rest}` };
  }
  const pkg = parts[0];
  if (pkg === undefined || pkg === '') return null;
  const rest = parts.slice(1).join('/');
  return { pkg, subpath: rest === '' ? '.' : `./${rest}` };
}

function declaredWantsInferredDependsOn(declared: ClosedTargetConfiguration | undefined): boolean {
  if (declared === undefined || declared.dependsOn === undefined) return true;
  return declared.dependsOn.includes('...');
}

function isTtscPluginHostsDep(dep: ArtifactDependsOnItem): boolean {
  return dep === 'ttsc-plugin-hosts' || (typeof dep !== 'string' && dep.target === 'ttsc-plugin-hosts');
}

function isBlanketTestBuildDependsOn(deps: readonly ArtifactDependsOnItem[]): boolean {
  if (!deps.includes('^build') || !deps.includes('build')) return false;
  return deps.every((d) => d === '^build' || d === 'build' || isTtscPluginHostsDep(d));
}

function isProductionTsFile(relPath: string): boolean {
  return (
    !relPath.includes('/__tests__/') &&
    !relPath.includes('/test/') &&
    !relPath.includes('/tests/') &&
    !relPath.endsWith('.test.ts') &&
    !relPath.endsWith('.test.tsx') &&
    !relPath.endsWith('.spec.ts') &&
    !relPath.endsWith('.spec.tsx')
  );
}

function isScriptcNativeTarget(targetName: string, target: ClosedTargetConfiguration, cmd: string): boolean {
  if (target.executor === 'nx:noop') return false;
  if (target.executor === '@smoothbricks/nx-plugin:scriptc-native') return true;
  if (targetName === 'scriptc-native' || targetName.startsWith('scriptc-')) return true;
  return /\b(?:scriptc|stsc)\b/u.test(cmd);
}

function extractExplicitFfiPaths(target: ClosedTargetConfiguration, cmd: string): string[] {
  const paths = new Set<string>();
  const opts = extractTargetOptions(target);
  const ffi = opts?.ffi;
  if (ffi !== undefined) {
    if (typeof ffi.manifest === 'string' && ffi.manifest !== '') paths.add(ffi.manifest);
    if (ffi.sources !== undefined) {
      for (const src of ffi.sources) {
        if (src !== '') paths.add(src);
      }
    }
    if (ffi.declarations !== undefined) {
      for (const src of Object.keys(ffi.declarations)) {
        if (src !== '') paths.add(src);
      }
    }
  }
  const tokens = cmd.replaceAll(';', ' ').replaceAll('&&', ' ').replaceAll('"', ' ').split(/\s+/u);
  for (let i = 0; i < tokens.length; i += 1) {
    const tok = tokens[i];
    if (tok === undefined || tok === '') continue;
    if (tok === '--ffi') {
      const next = tokens[i + 1];
      if (next !== undefined && next !== '' && !next.startsWith('-') && !next.includes('$')) {
        paths.add(next);
      }
      continue;
    }
    if (tok.startsWith('--ffi=')) {
      const val = tok.slice('--ffi='.length);
      if (val !== '' && !val.includes('$')) paths.add(val);
      continue;
    }
    if (
      !tok.startsWith('-') &&
      !tok.includes('$') &&
      (tok.endsWith('.a') ||
        tok.endsWith('.o') ||
        tok.endsWith('.so') ||
        tok.endsWith('.dylib') ||
        tok.endsWith('.h')) &&
      tokens[i - 1] !== '--out'
    ) {
      paths.add(tok);
    }
  }
  return [...paths];
}

function collectStringEdges(deps: readonly ArtifactDependsOnItem[]): string[] {
  const strings: string[] = [];
  for (const dep of deps) {
    if (typeof dep === 'string') strings.push(dep);
  }
  return strings;
}

function collectObjectEdges(deps: readonly ArtifactDependsOnItem[]): ArtifactDependsOnObject[] {
  const objects: ArtifactDependsOnObject[] = [];
  for (const dep of deps) {
    if (typeof dep !== 'string') objects.push(dep);
  }
  return objects;
}

// Persistent content-hash-keyed memo caches across Nx graph recomputations so unchanged `.ts`/`.rs`
// files indexed by `indexedFileData` are never re-read from disk.
const HASHED_TS_PLAIN_MEMO = new BoundedMapMemoCache<readonly string[]>(8192);
const HASHED_TS_LITERALS_MEMO = new BoundedMapMemoCache<readonly string[]>(8192);
const HASHED_RS_INCLUDE_MEMO = new BoundedMapMemoCache<readonly string[]>(8192);

interface DiskSpecifierCacheEntry {
  hash?: string;
  mtimeMs?: number;
  size?: number;
  tsPlain?: readonly string[];
  tsLiterals?: readonly string[];
  rsIncludes?: readonly string[];
}

interface DiskSpecifierCacheFile {
  readonly version: 1;
  readonly entries: Record<string, DiskSpecifierCacheEntry>;
}

const DISK_SPECIFIER_CACHE_REL = '.nx/workspace-data/smoo-artifact-specifiers-v1.json';
const MAX_DISK_CACHE_ENTRIES = 16384;

const parseDiskSpecifierCacheFile = typia.json.createIsParse<DiskSpecifierCacheFile>();

function loadDiskSpecifierCache(workspaceRoot: string): Map<string, DiskSpecifierCacheEntry> {
  const map = new Map<string, DiskSpecifierCacheEntry>();
  const cachePath = join(workspaceRoot, DISK_SPECIFIER_CACHE_REL);
  if (!existsSync(cachePath)) return map;
  try {
    const parsed = parseDiskSpecifierCacheFile(readFileSync(cachePath, 'utf8'));
    if (parsed !== null) {
      for (const [k, v] of Object.entries(parsed.entries)) {
        map.set(k, { ...v });
      }
    }
  } catch {
    // Ignore corrupted or concurrently rewritten cache; it will be rebuilt.
  }
  return map;
}

function saveDiskSpecifierCache(workspaceRoot: string, entries: Map<string, DiskSpecifierCacheEntry>): void {
  const nxDir = join(workspaceRoot, '.nx');
  if (!existsSync(nxDir)) return;
  const cachePath = join(workspaceRoot, DISK_SPECIFIER_CACHE_REL);
  const obj: Record<string, DiskSpecifierCacheEntry> = {};
  let count = 0;
  for (const [k, v] of entries) {
    if (count >= MAX_DISK_CACHE_ENTRIES) break;
    obj[k] = v;
    count += 1;
  }
  const payload: DiskSpecifierCacheFile = { version: 1, entries: obj };
  const tmpPath = `${cachePath}.${String(process.pid)}.${Math.random().toString(36).slice(2)}.tmp`;
  try {
    mkdirSync(dirname(cachePath), { recursive: true });
    writeFileSync(tmpPath, JSON.stringify(payload));
    renameSync(tmpPath, cachePath);
  } catch {
    try {
      rmSync(tmpPath, { force: true });
    } catch {
      // Ignore cleanup errors on read-only workspaces.
    }
  }
}

function applyWorkspaceArtifactInferenceCore(
  workspaceRoot: string,
  rawTuples: readonly (readonly [string, CreateNodesResult])[],
  indexedFiles: readonly IndexedWorkspaceFile[] | null,
  backend: ArtifactInferenceBackend,
): (readonly [string, CreateNodesResult])[] {
  const rawJsonByRoot = new Map<string, ParsedPackageManifest>();
  const pkgNameToProject = new Map<string, string>();

  for (const [manifestFile, result] of rawTuples) {
    const root = dirname(manifestFile);
    const proj = result.projects?.[root];
    if (proj?.name === undefined) continue;
    pkgNameToProject.set(proj.name, proj.name);
    try {
      const parsed: unknown = JSON.parse(readFileSync(join(workspaceRoot, manifestFile), 'utf8'));
      if (isParsedPackageManifest(parsed)) {
        rawJsonByRoot.set(root, parsed);
        if (typeof parsed.name === 'string') pkgNameToProject.set(parsed.name, proj.name);
      }
    } catch {
      // Ignore missing or unreadable manifest.
    }
  }

  const projectsByName = new Map<string, WorkspaceProjectSummary>();
  const projectsByPkgName = new Map<string, WorkspaceProjectSummary>();
  const rolesByKey = new Map<string, readonly ArtifactRole[]>();
  const tsTypesByProject = new Map<string, readonly string[]>();
  const tsCodegenByProject = new Map<string, readonly string[]>();
  const allCodegenByProject = new Map<string, readonly string[]>();
  const nativeLibByProject = new Map<string, readonly string[]>();
  const producerTargets: ProducerOutputTarget[] = [];
  let hasCodegenOutputProducer = false;
  let hasNativeLibOutputProducer = false;

  for (const [manifestFile, result] of rawTuples) {
    const root = dirname(manifestFile);
    const proj = result.projects?.[root];
    if (proj?.name === undefined) continue;
    const pkg: ParsedPackageManifest = rawJsonByRoot.get(root) ?? {};
    const runtimeSet = new Set<string>();
    const devSet = new Set<string>();
    for (const depMap of [pkg.dependencies, pkg.optionalDependencies, pkg.peerDependencies]) {
      if (depMap === undefined) continue;
      for (const depPkg of Object.keys(depMap)) {
        const mapped = pkgNameToProject.get(depPkg);
        if (mapped !== undefined && mapped !== proj.name) runtimeSet.add(mapped);
      }
    }
    if (pkg.devDependencies !== undefined) {
      for (const depPkg of Object.keys(pkg.devDependencies)) {
        const mapped = pkgNameToProject.get(depPkg);
        if (mapped !== undefined && mapped !== proj.name && !runtimeSet.has(mapped)) devSet.add(mapped);
      }
    }

    const declaredTargets: Record<string, ClosedTargetConfiguration> = { ...pkg.nx?.targets };
    const inferredTargets: Record<string, ClosedTargetConfiguration> = { ...proj.targets };
    const mergedTargets: Record<string, ClosedTargetConfiguration> = { ...inferredTargets };
    for (const [tName, decl] of Object.entries(declaredTargets)) {
      const base = mergedTargets[tName];
      const baseOpts = base !== undefined ? extractTargetOptions(base) : undefined;
      const declOpts = extractTargetOptions(decl);
      mergedTargets[tName] =
        base !== undefined
          ? {
              ...base,
              ...decl,
              ...(baseOpts !== undefined || declOpts !== undefined ? { options: { ...baseOpts, ...declOpts } } : {}),
            }
          : decl;
    }

    const packageExportsDistTypes =
      (typeof pkg.types === 'string' && (pkg.types.startsWith('./dist') || pkg.types.startsWith('dist'))) ||
      mentionsDistTypes(pkg.exports);

    const summary: WorkspaceProjectSummary = {
      projectName: proj.name,
      projectRoot: root,
      packageName: typeof pkg.name === 'string' ? pkg.name : proj.name,
      runtimeDepProjects: [...runtimeSet].sort(),
      devDepProjects: [...devSet].sort(),
      allDepProjects: [...new Set([...runtimeSet, ...devSet])].sort(),
      exportsField: pkg.exports,
      importsField: pkg.imports,
      typesField: pkg.types,
      mainField: pkg.main,
      packageExportsDistTypes,
      inferredTargets,
      declaredTargets,
      mergedTargets,
    };
    projectsByName.set(summary.projectName, summary);
    projectsByPkgName.set(summary.packageName, summary);

    const allTargetNames = Object.keys(mergedTargets).sort();
    const hasDedicatedTs = allTargetNames.some(isDedicatedTsTypesTargetName);
    const tsList: string[] = [];
    const tsCodegenList: string[] = [];
    const allCodegenList: string[] = [];
    const nativeLibList: string[] = [];

    for (const tName of allTargetNames) {
      const tCfg = mergedTargets[tName];
      if (tCfg === undefined) continue;
      const roles = classifyProducerArtifactRoles({
        projectName: summary.projectName,
        projectRoot: root,
        targetName: tName,
        target: tCfg,
        projectHasDedicatedTsTypes: hasDedicatedTs,
        packageExportsDistTypes,
      });
      rolesByKey.set(`${summary.projectName}:${tName}`, roles);
      const foreignOnly = classifyCodegenLanguageKind(summary.projectName, root, tName, tCfg) === 'foreign-only';
      if (!isUngatedTarget(tCfg)) {
        if (roles.includes('ts-types')) tsList.push(tName);
        if (roles.includes('codegen')) {
          allCodegenList.push(tName);
          if (!foreignOnly) tsCodegenList.push(tName);
        }
        if (roles.includes('native-lib')) nativeLibList.push(tName);
      }
      if (tCfg.outputs !== undefined && tCfg.outputs.length > 0 && tCfg.executor !== 'nx:noop') {
        if (roles.includes('codegen')) hasCodegenOutputProducer = true;
        if (roles.includes('native-lib')) hasNativeLibOutputProducer = true;
        const opts = extractTargetOptions(tCfg);
        producerTargets.push({
          project: summary.projectName,
          projectRoot: root,
          target: tName,
          outputs: tCfg.outputs,
          ...(opts !== undefined ? { options: opts } : {}),
        });
      }
    }
    const primaryTs = tsList.filter(isDedicatedTsTypesTargetName);
    tsTypesByProject.set(summary.projectName, primaryTs.length > 0 ? primaryTs : tsList);
    tsCodegenByProject.set(summary.projectName, tsCodegenList);
    allCodegenByProject.set(summary.projectName, allCodegenList);
    nativeLibByProject.set(summary.projectName, nativeLibList);
  }

  // Partition indexed workspace files by owning project root once (longest projectRoot match, zero `readdirSync`).
  const indexedTsByProject = new Map<string, IndexedWorkspaceFile[]>();
  const indexedRsByProject = new Map<string, IndexedWorkspaceFile[]>();
  if (indexedFiles !== null) {
    const summaryByRoot = new Map<string, WorkspaceProjectSummary>();
    let rootSummary: WorkspaceProjectSummary | undefined;
    for (const p of projectsByName.values()) {
      if (p.projectRoot === '.' || p.projectRoot === '') {
        rootSummary = p;
      } else {
        summaryByRoot.set(p.projectRoot, p);
      }
    }

    for (const entry of indexedFiles) {
      const norm = normalizePosixRelPath(entry.file);
      const isTs = isTsSourcePath(norm);
      const isRs = !isTs && norm.endsWith('.rs');
      if (!isTs && !isRs) continue;

      let owner: WorkspaceProjectSummary | undefined;
      let slash = norm.lastIndexOf('/');
      while (slash > 0) {
        const hit = summaryByRoot.get(norm.slice(0, slash));
        if (hit !== undefined) {
          owner = hit;
          break;
        }
        slash = norm.lastIndexOf('/', slash - 1);
      }
      if (owner === undefined) owner = rootSummary;
      if (owner === undefined) continue;
      const relWithin =
        owner.projectRoot === '.' || owner.projectRoot === '' ? norm : norm.slice(owner.projectRoot.length + 1);
      if (hasIgnoredSegment(relWithin)) continue;

      const targetMap = isTs ? indexedTsByProject : indexedRsByProject;
      const list = targetMap.get(owner.projectName) ?? [];
      list.push({ file: norm, ...(entry.hash !== undefined ? { hash: entry.hash } : {}) });
      targetMap.set(owner.projectName, list);
    }
  }

  const fallbackTsByProject = new Map<string, readonly IndexedWorkspaceFile[]>();
  const fallbackRsByProject = new Map<string, readonly IndexedWorkspaceFile[]>();
  const getProjectTsFiles = (summary: WorkspaceProjectSummary): readonly IndexedWorkspaceFile[] => {
    if (indexedFiles !== null) return indexedTsByProject.get(summary.projectName) ?? [];
    const cached = fallbackTsByProject.get(summary.projectName);
    if (cached !== undefined) return cached;
    const scanned = collectFallbackSourceFiles(workspaceRoot, summary.projectRoot, '.ts');
    fallbackTsByProject.set(summary.projectName, scanned);
    return scanned;
  };
  const getProjectRsFiles = (summary: WorkspaceProjectSummary): readonly IndexedWorkspaceFile[] => {
    if (indexedFiles !== null) return indexedRsByProject.get(summary.projectName) ?? [];
    const cached = fallbackRsByProject.get(summary.projectName);
    if (cached !== undefined) return cached;
    const scanned = collectFallbackSourceFiles(workspaceRoot, summary.projectRoot, '.rs');
    fallbackRsByProject.set(summary.projectName, scanned);
    return scanned;
  };

  const outputMatcher = backend.createOutputMatcher(producerTargets);
  const fileTextCache = backend.createMemoCache<string | null>(2048);
  const localSpecPlain = backend.createMemoCache<readonly string[]>(4096);
  const localSpecLiterals = backend.createMemoCache<readonly string[]>(4096);
  const localRsIncludes = backend.createMemoCache<readonly string[]>(4096);

  const readWorkspaceFile = (rel: string): string | null => {
    const cached = fileTextCache.get(rel);
    if (cached !== undefined) return cached;
    try {
      const text = readFileSync(join(workspaceRoot, rel), 'utf8');
      fileTextCache.set(rel, text, text.length);
      return text;
    } catch {
      fileTextCache.set(rel, null, 0);
      return null;
    }
  };

  const diskCache = loadDiskSpecifierCache(workspaceRoot);
  let diskCacheDirty = false;
  const statMemo = new Map<string, { readonly mtimeMs: number; readonly size: number } | null>();
  const getFileStat = (rel: string): { readonly mtimeMs: number; readonly size: number } | null => {
    const cached = statMemo.get(rel);
    if (cached !== undefined) return cached;
    try {
      const st = statSync(join(workspaceRoot, rel));
      const info = { mtimeMs: st.mtimeMs, size: st.size };
      statMemo.set(rel, info);
      return info;
    } catch {
      statMemo.set(rel, null);
      return null;
    }
  };
  const matchDiskEntry = (entry: IndexedWorkspaceFile): DiskSpecifierCacheEntry | null => {
    const existing = diskCache.get(entry.file);
    if (existing === undefined) return null;
    if (entry.hash !== undefined && entry.hash !== '') {
      return existing.hash === entry.hash ? existing : null;
    }
    const st = getFileStat(entry.file);
    if (st === null) return null;
    return existing.mtimeMs === st.mtimeMs && existing.size === st.size ? existing : null;
  };
  const upsertDiskEntry = (
    entry: IndexedWorkspaceFile,
    field: 'tsPlain' | 'tsLiterals' | 'rsIncludes',
    value: readonly string[],
  ): void => {
    const matched = matchDiskEntry(entry);
    if (matched !== null) {
      matched[field] = value;
      diskCacheDirty = true;
      return;
    }
    const next: DiskSpecifierCacheEntry = {};
    if (entry.hash !== undefined && entry.hash !== '') {
      next.hash = entry.hash;
    } else {
      const st = getFileStat(entry.file);
      if (st === null) return;
      next.mtimeMs = st.mtimeMs;
      next.size = st.size;
    }
    next[field] = value;
    diskCache.set(entry.file, next);
    diskCacheDirty = true;
  };

  const getTsSpecifiersForFile = (entry: IndexedWorkspaceFile, includeDistLiterals: boolean): readonly string[] => {
    const field = includeDistLiterals ? 'tsLiterals' : 'tsPlain';
    if (entry.hash !== undefined && entry.hash !== '') {
      const globalMemo = includeDistLiterals ? HASHED_TS_LITERALS_MEMO : HASHED_TS_PLAIN_MEMO;
      const hashKey = `${entry.file}\0${entry.hash}`;
      const hit = globalMemo.get(hashKey);
      if (hit !== undefined) return hit;
      const diskHit = matchDiskEntry(entry)?.[field];
      if (diskHit !== undefined) {
        globalMemo.set(hashKey, diskHit);
        return diskHit;
      }
      const text = readWorkspaceFile(entry.file);
      const specs = text === null ? [] : extractTypeScriptSpecifiers(text, includeDistLiterals);
      globalMemo.set(hashKey, specs);
      upsertDiskEntry(entry, field, specs);
      return specs;
    }
    const localMemo = includeDistLiterals ? localSpecLiterals : localSpecPlain;
    const hit = localMemo.get(entry.file);
    if (hit !== undefined) return hit;
    const diskHit = matchDiskEntry(entry)?.[field];
    if (diskHit !== undefined) {
      localMemo.set(entry.file, diskHit);
      return diskHit;
    }
    const text = readWorkspaceFile(entry.file);
    const specs = text === null ? [] : extractTypeScriptSpecifiers(text, includeDistLiterals);
    localMemo.set(entry.file, specs);
    upsertDiskEntry(entry, field, specs);
    return specs;
  };

  const getRustIncludesForFile = (entry: IndexedWorkspaceFile): readonly string[] => {
    if (entry.hash !== undefined && entry.hash !== '') {
      const hashKey = `${entry.file}\0${entry.hash}`;
      const hit = HASHED_RS_INCLUDE_MEMO.get(hashKey);
      if (hit !== undefined) return hit;
      const diskHit = matchDiskEntry(entry)?.rsIncludes;
      if (diskHit !== undefined) {
        HASHED_RS_INCLUDE_MEMO.set(hashKey, diskHit);
        return diskHit;
      }
      const text = readWorkspaceFile(entry.file);
      const incs = text === null ? [] : extractRustIncludePaths(text);
      HASHED_RS_INCLUDE_MEMO.set(hashKey, incs);
      upsertDiskEntry(entry, 'rsIncludes', incs);
      return incs;
    }
    const hit = localRsIncludes.get(entry.file);
    if (hit !== undefined) return hit;
    const diskHit = matchDiskEntry(entry)?.rsIncludes;
    if (diskHit !== undefined) {
      localRsIncludes.set(entry.file, diskHit);
      return diskHit;
    }
    const text = readWorkspaceFile(entry.file);
    const incs = text === null ? [] : extractRustIncludePaths(text);
    localRsIncludes.set(entry.file, incs);
    upsertDiskEntry(entry, 'rsIncludes', incs);
    return incs;
  };

  const tsProducersMemo = new WeakMap<readonly IndexedWorkspaceFile[], Map<string, readonly OutputProducerEntry[]>>();
  const rustProducersMemo = new Map<string, readonly OutputProducerEntry[]>();

  const scanTsMatchedProducers = (
    ownerProj: WorkspaceProjectSummary,
    files: readonly IndexedWorkspaceFile[],
    conditions: readonly string[],
    includeDistLiterals: boolean,
    codegenOnly: boolean,
  ): readonly OutputProducerEntry[] => {
    if (!outputMatcher.hasProducers || (codegenOnly && !hasCodegenOutputProducer) || files.length === 0) return [];
    let byKey = tsProducersMemo.get(files);
    const memoKey = `${ownerProj.projectName}|${conditions.join(',')}${includeDistLiterals ? '|1' : '|0'}`;
    const cached = byKey?.get(memoKey);
    if (cached !== undefined) return cached;

    const found = new Map<string, OutputProducerEntry>();
    for (const fileEntry of files) {
      const specs = getTsSpecifiersForFile(fileEntry, includeDistLiterals);
      if (specs.length === 0) continue;
      const dir = posixDirname(fileEntry.file);
      for (const spec of specs) {
        if (spec.startsWith('./') || spec.startsWith('../')) {
          for (const cand of expandTsCandidates(joinPosix(dir, spec))) {
            for (const hit of outputMatcher.findProducersForPath(cand)) found.set(hit.key, hit);
          }
          continue;
        }
        if (spec.startsWith('#') && ownerProj.importsField !== undefined) {
          const resolvedImp = matchSubpathMap(ownerProj.projectRoot, ownerProj.importsField, spec, conditions);
          if (resolvedImp !== null) {
            for (const cand of expandTsCandidates(resolvedImp)) {
              for (const hit of outputMatcher.findProducersForPath(cand)) found.set(hit.key, hit);
            }
          }
          continue;
        }
        if (
          includeDistLiterals &&
          (spec.startsWith('dist/') || spec.startsWith('dist-node/') || spec.startsWith('dist-bin/'))
        ) {
          for (const hit of outputMatcher.findProducersForPath(joinPosix(ownerProj.projectRoot, spec))) {
            found.set(hit.key, hit);
          }
          continue;
        }
        const split = splitPkgSpec(spec);
        if (split === null) continue;
        const depSummary = projectsByPkgName.get(split.pkg);
        if (depSummary === undefined) continue;
        const resolved = resolvePackageExportRel(depSummary, split.subpath, conditions);
        if (resolved !== null) {
          for (const cand of expandTsCandidates(resolved)) {
            for (const hit of outputMatcher.findProducersForPath(cand)) found.set(hit.key, hit);
          }
        }
      }
    }
    const result = [...found.values()];
    if (byKey === undefined) {
      byKey = new Map();
      tsProducersMemo.set(files, byKey);
    }
    byKey.set(memoKey, result);
    return result;
  };

  const scanRustMatchedProducers = (ownerProj: WorkspaceProjectSummary): readonly OutputProducerEntry[] => {
    if (!outputMatcher.hasProducers || (!hasCodegenOutputProducer && !hasNativeLibOutputProducer)) return [];
    const cached = rustProducersMemo.get(ownerProj.projectName);
    if (cached !== undefined) return cached;
    const rsFiles = getProjectRsFiles(ownerProj);
    if (rsFiles.length === 0) {
      rustProducersMemo.set(ownerProj.projectName, []);
      return [];
    }
    const found = new Map<string, OutputProducerEntry>();
    const manifestRoot = ownerProj.projectRoot === '.' ? '' : ownerProj.projectRoot;
    for (const rsEntry of rsFiles) {
      const incs = getRustIncludesForFile(rsEntry);
      if (incs.length === 0) continue;
      const dir = posixDirname(rsEntry.file);
      for (const inc of incs) {
        const relCand = joinPosix(dir, inc);
        for (const hit of outputMatcher.findProducersForPath(relCand)) {
          found.set(hit.key, hit);
        }
        const manifestCand = joinPosix(manifestRoot, inc);
        if (manifestCand !== relCand) {
          for (const hit of outputMatcher.findProducersForPath(manifestCand)) {
            found.set(hit.key, hit);
          }
        }
      }
    }
    const result = [...found.values()];
    rustProducersMemo.set(ownerProj.projectName, result);
    return result;
  };

  const runtimeDepsLookup = (projName: string): readonly string[] =>
    projectsByName.get(projName)?.runtimeDepProjects ?? [];
  const tsTargetsLookup = (projName: string): readonly string[] => tsTypesByProject.get(projName) ?? [];
  const runtimeClosureMemo = new Map<string, readonly string[]>();
  const allClosureMemo = new Map<string, readonly string[]>();

  const getRuntimeTsClosure = (summary: WorkspaceProjectSummary): readonly string[] => {
    const cached = runtimeClosureMemo.get(summary.projectName);
    if (cached !== undefined) return cached;
    const resolved = backend.resolveTransitiveTargets(
      summary.projectName,
      summary.runtimeDepProjects,
      runtimeDepsLookup,
      tsTargetsLookup,
    );
    runtimeClosureMemo.set(summary.projectName, resolved);
    return resolved;
  };

  const getAllTsClosure = (summary: WorkspaceProjectSummary): readonly string[] => {
    const cached = allClosureMemo.get(summary.projectName);
    if (cached !== undefined) return cached;
    const resolved = backend.resolveTransitiveTargets(
      summary.projectName,
      summary.allDepProjects,
      runtimeDepsLookup,
      tsTargetsLookup,
    );
    allClosureMemo.set(summary.projectName, resolved);
    return resolved;
  };

  const formatEdge = (owner: string, prodProj: string, prodTarget: string): string =>
    prodProj === owner ? prodTarget : `${prodProj}:${prodTarget}`;

  const updated = rawTuples.map(([manifestFile, result]) => {
    const root = dirname(manifestFile);
    const proj = result.projects?.[root];
    if (proj?.name === undefined) return [manifestFile, result] as const;
    const summary = projectsByName.get(proj.name);
    if (summary === undefined) return [manifestFile, result] as const;

    const nextTargets: Record<string, ClosedTargetConfiguration> = { ...summary.inferredTargets };
    const ownTsTypes = tsTypesByProject.get(summary.projectName) ?? [];
    const ownTsCodegen = tsCodegenByProject.get(summary.projectName) ?? [];
    const ownAllCodegen = allCodegenByProject.get(summary.projectName) ?? [];
    const ownNativeLibs = nativeLibByProject.get(summary.projectName) ?? [];
    const hasDevDeps = summary.devDepProjects.length > 0;

    let cachedTsFiles: readonly IndexedWorkspaceFile[] | null = null;
    let cachedProdTsFiles: readonly IndexedWorkspaceFile[] | null = null;
    const ensureTsFiles = (): readonly IndexedWorkspaceFile[] => {
      if (cachedTsFiles === null) cachedTsFiles = getProjectTsFiles(summary);
      return cachedTsFiles;
    };
    const ensureProdTsFiles = (): readonly IndexedWorkspaceFile[] => {
      if (cachedProdTsFiles === null) {
        cachedProdTsFiles = ensureTsFiles().filter((entry) => isProductionTsFile(entry.file));
      }
      return cachedProdTsFiles;
    };

    for (const [tName, effTarget] of Object.entries(summary.mergedTargets)) {
      const decl = summary.declaredTargets[tName];
      if (!declaredWantsInferredDependsOn(decl)) continue;
      const existingInf = nextTargets[tName];
      const cmd = extractCommandsText(effTarget);

      if (tName === 'tsc-js' || tName === 'build-js' || tName === 'typecheck') {
        if (tName === 'typecheck' && existingInf?.executor === 'nx:noop' && decl?.executor === undefined) {
          continue;
        }
        const hadBlanketBuild = (existingInf?.dependsOn ?? []).includes('^build');
        const baseDeps = (existingInf?.dependsOn ?? []).filter((d) => d !== '^build' && !(hasDevDeps && d === '^*-js'));
        const stringEdges = new Set<string>(collectStringEdges(baseDeps));
        if (hasDevDeps || hadBlanketBuild || (existingInf === undefined && decl !== undefined)) {
          for (const rtEdge of getRuntimeTsClosure(summary)) {
            stringEdges.add(rtEdge);
          }
        }
        for (const cg of ownTsCodegen) {
          if (cg !== tName) stringEdges.add(cg);
        }
        for (const hit of scanTsMatchedProducers(
          summary,
          ensureProdTsFiles(),
          ['types', 'workspace-source', 'import', 'default'],
          false,
          true,
        )) {
          if ((rolesByKey.get(hit.key) ?? []).includes('codegen')) {
            stringEdges.add(formatEdge(summary.projectName, hit.project, hit.target));
          }
        }
        const mergedDeps: ArtifactDependsOnItem[] = [...collectObjectEdges(baseDeps), ...[...stringEdges].sort()];
        if (existingInf !== undefined) {
          nextTargets[tName] = { ...existingInf, dependsOn: mergedDeps };
        } else if (decl !== undefined) {
          nextTargets[tName] = { dependsOn: mergedDeps };
        }
        continue;
      }

      if (tName === 'typecheck-tests' && existingInf !== undefined) {
        const existingDeps = existingInf.dependsOn ?? [];
        const existingStrs = new Set(collectStringEdges(existingDeps));
        const buildRoles = new Set(rolesByKey.get(`${summary.projectName}:build`) ?? []);
        const buildIsNonTsAggregate = existingStrs.has('build') && !buildRoles.has('ts-types');
        const current = existingDeps.filter((d) => d !== '^build' && !(buildIsNonTsAggregate && d === 'build'));
        const extra = new Set<string>();
        if (buildIsNonTsAggregate) {
          for (const tsTarget of ownTsTypes) {
            if (tsTarget !== 'build') extra.add(tsTarget);
          }
        }
        for (const cg of ownTsCodegen) extra.add(cg);
        for (const hit of scanTsMatchedProducers(
          summary,
          ensureTsFiles(),
          ['types', 'workspace-source', 'import', 'default'],
          false,
          true,
        )) {
          if ((rolesByKey.get(hit.key) ?? []).includes('codegen')) {
            extra.add(formatEdge(summary.projectName, hit.project, hit.target));
          }
        }
        const currentStrs = new Set(collectStringEdges(current));
        const toAppend = [...extra].filter((e) => !currentStrs.has(e)).sort();
        if (toAppend.length > 0 || current.length !== (existingInf.dependsOn ?? []).length) {
          nextTargets[tName] = { ...existingInf, dependsOn: [...current, ...toAppend] };
        }
        continue;
      }

      if (isScriptcNativeTarget(tName, effTarget, cmd)) {
        const baseDeps = (existingInf?.dependsOn ?? []).filter((d) => d !== '^build' && !(hasDevDeps && d === '^*-js'));
        const stringEdges = new Set<string>(collectStringEdges(baseDeps));
        if (hasDevDeps) {
          for (const rtEdge of getRuntimeTsClosure(summary)) {
            stringEdges.add(rtEdge);
          }
        } else if (existingInf === undefined && decl !== undefined) {
          stringEdges.add('^*-js');
        }
        for (const cg of ownAllCodegen) {
          if (cg !== tName) stringEdges.add(cg);
        }
        for (const hit of scanTsMatchedProducers(
          summary,
          ensureProdTsFiles(),
          ['scriptc', 'workspace-source', 'types', 'default'],
          false,
          true,
        )) {
          if ((rolesByKey.get(hit.key) ?? []).includes('codegen')) {
            stringEdges.add(formatEdge(summary.projectName, hit.project, hit.target));
          }
        }
        for (const ffiPath of extractExplicitFfiPaths(effTarget, cmd)) {
          const relCand = joinPosix(root === '.' ? '' : root, ffiPath);
          for (const hit of outputMatcher.findProducersForPath(relCand)) {
            const hitRoles = rolesByKey.get(hit.key) ?? [];
            if (hitRoles.includes('native-lib') || hitRoles.includes('codegen')) {
              stringEdges.add(formatEdge(summary.projectName, hit.project, hit.target));
            }
          }
        }
        const mergedDeps: ArtifactDependsOnItem[] = [...collectObjectEdges(baseDeps), ...[...stringEdges].sort()];
        if (existingInf !== undefined) {
          nextTargets[tName] = { ...existingInf, dependsOn: mergedDeps };
        } else if (decl !== undefined) {
          nextTargets[tName] = { dependsOn: mergedDeps };
        }
        continue;
      }

      if (isTestTargetName(tName) && effTarget.executor !== 'nx:noop') {
        const existingDeps = existingInf?.dependsOn ?? [];
        const hasBlanketBuild = isBlanketTestBuildDependsOn(existingDeps);
        if (existingInf !== undefined && !hasBlanketBuild && tName.startsWith('cargo-test')) {
          const rustMatched = scanRustMatchedProducers(summary);
          if (rustMatched.length > 0) {
            const currentStrs = new Set(collectStringEdges(existingDeps));
            const extra = rustMatched
              .filter((hit) => {
                const r = rolesByKey.get(hit.key) ?? [];
                return r.includes('codegen') || r.includes('native-lib');
              })
              .map((hit) => formatEdge(summary.projectName, hit.project, hit.target))
              .filter((e) => !currentStrs.has(e));
            if (extra.length > 0) {
              nextTargets[tName] = { ...existingInf, dependsOn: [...existingDeps, ...extra.sort()] };
            }
          }
          continue;
        }
        const effOpts = extractTargetOptions(effTarget);
        const isNativeTest =
          tName === 'cargo-test' ||
          tName.startsWith('cargo-test-') ||
          tName === 'napi-test' ||
          effOpts?.nativeTest !== undefined ||
          cmd.includes('cargo ');
        const hasTestArtifactSignal = isNativeTest
          ? ownNativeLibs.length > 0 || ownAllCodegen.length > 0 || getProjectRsFiles(summary).length > 0
          : summary.allDepProjects.length > 0 || ownTsCodegen.length > 0 || ensureTsFiles().length > 0;
        if ((hasBlanketBuild && hasTestArtifactSignal) || (existingInf === undefined && decl !== undefined)) {
          const edges = new Set<string>();
          for (const cg of isNativeTest ? ownAllCodegen : ownTsCodegen) edges.add(cg);
          if (isNativeTest) {
            for (const nativeLib of ownNativeLibs) {
              if (nativeLib !== tName) edges.add(nativeLib);
            }
            for (const hit of scanRustMatchedProducers(summary)) {
              const r = rolesByKey.get(hit.key) ?? [];
              if (r.includes('codegen') || r.includes('native-lib')) {
                edges.add(formatEdge(summary.projectName, hit.project, hit.target));
              }
            }
          } else {
            for (const tsEdge of getAllTsClosure(summary)) {
              edges.add(tsEdge);
            }
            for (const hit of scanTsMatchedProducers(
              summary,
              ensureTsFiles(),
              ['bun', 'workspace-source', 'import', 'default', 'types'],
              true,
              false,
            )) {
              if (hit.project !== summary.projectName || hit.target !== tName) {
                const targetCfg = projectsByName.get(hit.project)?.mergedTargets[hit.target];
                if (targetCfg === undefined || !isUngatedTarget(targetCfg)) {
                  edges.add(formatEdge(summary.projectName, hit.project, hit.target));
                }
              }
            }
          }
          const preservedDeps = hasBlanketBuild ? existingDeps.filter((d) => d !== '^build' && d !== 'build') : [];
          for (const s of collectStringEdges(preservedDeps)) edges.add(s);
          const mergedDeps: ArtifactDependsOnItem[] = [...collectObjectEdges(preservedDeps), ...[...edges].sort()];
          nextTargets[tName] =
            existingInf !== undefined ? { ...existingInf, dependsOn: mergedDeps } : { dependsOn: mergedDeps };
        }
      }
    }

    const testWatchInf = nextTargets['test-watch'];
    if (
      testWatchInf?.dependsOn !== undefined &&
      isBlanketTestBuildDependsOn(testWatchInf.dependsOn) &&
      (summary.allDepProjects.length > 0 || ownTsCodegen.length > 0 || ensureTsFiles().length > 0)
    ) {
      const preservedWatch = testWatchInf.dependsOn.filter((d) => d !== '^build' && d !== 'build');
      const watchEdges = getAllTsClosure(summary);
      nextTargets['test-watch'] = {
        ...testWatchInf,
        dependsOn: [
          ...collectObjectEdges(preservedWatch),
          ...[...new Set([...ownTsCodegen, ...watchEdges, ...collectStringEdges(preservedWatch)])].sort(),
        ],
      };
    }

    return [
      manifestFile,
      {
        ...result,
        projects: {
          ...result.projects,
          [root]: {
            ...proj,
            targets: nextTargets,
          },
        },
      },
    ] as const;
  });
  if (diskCacheDirty) {
    saveDiskSpecifierCache(workspaceRoot, diskCache);
  }
  return updated;
}

export function applyWorkspaceArtifactInference(
  workspaceRoot: string,
  rawTuples: readonly (readonly [string, CreateNodesResult])[],
  indexedFiles: readonly IndexedWorkspaceFile[] | null = null,
  backend: ArtifactInferenceBackend = activeArtifactBackend,
): (readonly [string, CreateNodesResult])[] {
  return applyWorkspaceArtifactInferenceCore(workspaceRoot, rawTuples, indexedFiles, backend);
}

export async function applyWorkspaceArtifactInferenceAsync(
  workspaceRoot: string,
  rawTuples: readonly (readonly [string, CreateNodesResult])[],
  getIndexedFiles?: () => Promise<readonly IndexedWorkspaceFile[]>,
  backend: ArtifactInferenceBackend = activeArtifactBackend,
): Promise<(readonly [string, CreateNodesResult])[]> {
  let indexedFiles: readonly IndexedWorkspaceFile[] | null = null;
  if (getIndexedFiles !== undefined) {
    try {
      indexedFiles = await getIndexedFiles();
    } catch {
      indexedFiles = null;
    }
  }
  return applyWorkspaceArtifactInferenceCore(workspaceRoot, rawTuples, indexedFiles, backend);
}
