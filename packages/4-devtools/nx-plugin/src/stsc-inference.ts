/**
 * Pure, runtime-free convention-based `stsc` leaf target inference.
 *
 * Reads typed `nx.metadata.stsc` leaf specifications (`obj`, `wasm`, `emit-js`, `check`)
 * and emits single-command `@smoothbricks/nx-plugin:bounded-exec` targets with automatic
 * `prepareOutputDirs`/`cleanOutputs` and `metadata.artifactRoles`.
 *
 * Extended repository-local kinds (such as `rustabi`, `rustabi-cross`, `cross-obj`,
 * `cross-delegate`) are skipped without error so repo-local plugins compose cleanly alongside
 * `@smoothbricks/nx-plugin`.
 */

import {
  BOUNDED_EXEC_EXECUTOR,
  type InferredTargetConfig,
  type TargetArtifactRole,
  type TaskDependencySpec,
  type TaskInputSpec,
} from './model.js';

export type StscLeafKind = 'obj' | 'wasm' | 'emit-js' | 'check';

export interface StscLeafTargetSpec {
  /** Leaf kind; extended repo-local kinds (e.g. `rustabi`, `cross-obj`) are ignored by generic inference. */
  readonly kind: string;
  readonly entry?: string;
  readonly out?: string;
  readonly outDir?: string;
  readonly cleanOutputs?: boolean;
  readonly extraArgs?: readonly string[];
  readonly inputs?: readonly TaskInputSpec[];
  readonly dependsOn?: readonly TaskDependencySpec[];
  readonly timeoutMs?: number;
  readonly killAfterMs?: number;
  readonly stscBin?: string;
}

export interface StscMetadataConfig {
  readonly bin?: string;
  readonly targets: Readonly<Record<string, StscLeafTargetSpec>>;
}

export type StscMetadataInput = StscMetadataConfig | Readonly<Record<string, StscLeafTargetSpec>>;

export interface StscLeafInferenceFacts {
  readonly projectRoot: string;
  readonly stscMetadata: StscMetadataInput;
  readonly defaultStscBin?: string;
  readonly declaredTargetNames?: ReadonlySet<string>;
}

interface SafeProjectPath {
  readonly relPath: string;
}

const DEFAULT_STSC_TIMEOUT_MS = 300_000;
const DEFAULT_STSC_KILL_AFTER_MS = 10_000;

function parseSafeProjectRelPath(raw: string, fieldName: string): SafeProjectPath {
  const trimmed = raw.trim().replaceAll('\\', '/');
  if (trimmed.length === 0 || trimmed.startsWith('/')) {
    throw new Error(`stsc target ${fieldName} must be a non-empty project-relative path: "${raw}"`);
  }
  const parts: string[] = [];
  for (const part of trimmed.split('/')) {
    if (part === '' || part === '.') continue;
    if (part === '..') {
      if (parts.length === 0) {
        throw new Error(`stsc target ${fieldName} must stay inside the project: "${raw}"`);
      }
      parts.pop();
    } else {
      parts.push(part);
    }
  }
  if (parts.length === 0) {
    throw new Error(`stsc target ${fieldName} cannot resolve to project root: "${raw}"`);
  }
  return { relPath: parts.join('/') };
}

function parentDirOf(relPath: string): string | null {
  const idx = relPath.lastIndexOf('/');
  return idx <= 0 ? null : relPath.slice(0, idx);
}

function shellQuote(arg: string): string {
  if (/^[A-Za-z0-9_./:=+-]+$/.test(arg)) return arg;
  return `'${arg.replaceAll("'", "'\\''")}'`;
}

function parseLeafKind(rawKind: string): StscLeafKind | null {
  switch (rawKind) {
    case 'obj':
    case 'wasm':
    case 'emit-js':
    case 'check':
      return rawKind;
    default:
      return null;
  }
}

function leafArtifactRoles(kind: StscLeafKind): readonly TargetArtifactRole[] | undefined {
  switch (kind) {
    case 'obj':
      return ['native-lib'];
    case 'wasm':
      return ['wasm'];
    case 'emit-js':
      return ['ts-types'];
    case 'check':
      return undefined;
  }
}

function hasNestedTargetsConfig(metadata: StscMetadataInput): {
  readonly bin?: string;
  readonly map: Readonly<Record<string, StscLeafTargetSpec>>;
} {
  const maybeTargets = metadata.targets;
  if (maybeTargets !== undefined && !('kind' in maybeTargets)) {
    const rawBin = typeof metadata.bin === 'string' ? metadata.bin.trim() : '';
    return {
      ...(rawBin.length > 0 ? { bin: rawBin } : {}),
      map: maybeTargets,
    };
  }
  if ('targets' in metadata && metadata.targets !== undefined && !('kind' in metadata.targets)) {
    return { map: metadata.targets };
  }
  // Flat map of targetName -> StscLeafTargetSpec
  const map: Record<string, StscLeafTargetSpec> = {};
  for (const [key, value] of Object.entries(metadata)) {
    if (value !== undefined && typeof value !== 'string' && 'kind' in value && typeof value.kind === 'string') {
      map[key] = value;
    }
  }
  return { map };
}

/**
 * Infer convention-based single-command `stsc` leaf targets from `nx.metadata.stsc`.
 */
export function inferStscLeafTargets(facts: StscLeafInferenceFacts): Record<string, InferredTargetConfig> {
  const resolved = hasNestedTargetsConfig(facts.stscMetadata);
  const defaultBin = resolved.bin ?? facts.defaultStscBin ?? 'stsc';
  const targets: Record<string, InferredTargetConfig> = {};

  for (const targetName of Object.keys(resolved.map).sort()) {
    if (facts.declaredTargetNames?.has(targetName)) continue;
    const spec = resolved.map[targetName];
    if (spec === undefined) continue;

    const kind = parseLeafKind(spec.kind);
    if (kind === null) continue;
    if (typeof spec.entry !== 'string' || spec.entry.trim().length === 0) continue;

    const entry = parseSafeProjectRelPath(spec.entry, `${targetName}.entry`).relPath;
    const bin = typeof spec.stscBin === 'string' && spec.stscBin.trim().length > 0 ? spec.stscBin.trim() : defaultBin;
    const extraArgs = (spec.extraArgs ?? []).filter((arg) => arg.length > 0);
    const extraSuffix = extraArgs.length > 0 ? ` ${extraArgs.map(shellQuote).join(' ')}` : '';
    const customInputs = spec.inputs ?? [];
    const dependsOn = spec.dependsOn ?? [];
    const timeoutMs =
      typeof spec.timeoutMs === 'number' && spec.timeoutMs > 0 ? spec.timeoutMs : DEFAULT_STSC_TIMEOUT_MS;
    const killAfterMs =
      typeof spec.killAfterMs === 'number' && spec.killAfterMs > 0 ? spec.killAfterMs : DEFAULT_STSC_KILL_AFTER_MS;

    let command: string;
    let outputs: string[];
    let prepareDir: string | null = null;
    let cleanTarget: string | null = null;

    if (kind === 'check') {
      command = `${shellQuote(bin)} check ${shellQuote(entry)}${extraSuffix}`;
      outputs = [];
    } else {
      if (typeof spec.out !== 'string' || spec.out.trim().length === 0) continue;
      const out = parseSafeProjectRelPath(spec.out, `${targetName}.out`).relPath;
      cleanTarget = spec.cleanOutputs === true ? out : null;

      if (typeof spec.outDir === 'string' && spec.outDir.trim().length > 0) {
        prepareDir = parseSafeProjectRelPath(spec.outDir, `${targetName}.outDir`).relPath;
      } else if (kind === 'emit-js') {
        prepareDir = out;
      } else {
        prepareDir = parentDirOf(out);
      }

      if (kind === 'obj') {
        command = `${shellQuote(bin)} build ${shellQuote(entry)} --emit=obj --out ${shellQuote(out)}${extraSuffix}`;
        outputs = [`{projectRoot}/${out}`];
      } else if (kind === 'wasm') {
        command = `${shellQuote(bin)} build ${shellQuote(entry)} --emit=wasm --out ${shellQuote(out)}${extraSuffix}`;
        outputs = [`{projectRoot}/${out}`];
      } else {
        command = `${shellQuote(bin)} emit ${shellQuote(entry)} --out-dir ${shellQuote(out)}${extraSuffix}`;
        outputs = [`{projectRoot}/${out}/`];
      }
    }

    const roles = leafArtifactRoles(kind);

    targets[targetName] = {
      executor: BOUNDED_EXEC_EXECUTOR,
      cache: true,
      inputs: ['production', '^production', ...customInputs],
      outputs,
      ...(dependsOn.length > 0 ? { dependsOn: [...dependsOn] } : {}),
      ...(roles !== undefined ? { metadata: { artifactRoles: roles } } : {}),
      options: {
        command,
        cwd: facts.projectRoot,
        timeoutMs,
        killAfterMs,
        ...(cleanTarget !== null ? { cleanOutputs: [cleanTarget] } : {}),
        ...(prepareDir !== null ? { prepareOutputDirs: [prepareDir] } : {}),
      },
    };
  }

  return targets;
}
