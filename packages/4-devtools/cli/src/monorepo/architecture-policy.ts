import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, posix, relative, resolve } from 'node:path';
import typia from 'typia';
import type { PackageExports, PackageJson } from '../lib/json.js';
import {
  getWorkspacePackages,
  getWorkspacePatterns,
  type PackageInfo,
  workspaceDependencyFields,
} from '../lib/workspace.js';

export type ArchitectureFindingCode =
  | 'LAYER-FOLDER'
  | 'LAYER-UPWARD-DEP'
  | 'LAYER-NO-IMPORT-VERIFICATION'
  | 'LAYER-INTRA-CYCLE'
  | 'REL-IMPORT-CROSS-PKG'
  | 'MULTIPLAT-CONDITION-ORDER'
  | 'MULTIPLAT-TYPES-EMITTED'
  | 'MULTIPLAT-NO-SUBPATH-IMPORTS'
  | 'MULTIPLAT-DISJOINT-DIST';

export interface ArchitectureFinding {
  readonly code: ArchitectureFindingCode;
  readonly subject: string;
  readonly message: string;
}

/** Closed single-digit 1..9 layer taxonomy. */
export const CANONICAL_LAYER_FOLDERS: Readonly<Record<string, number>> = {
  '1-base': 1,
  '2-storage': 2,
  '3-compiler': 3,
  '4-devtools': 4,
  '5-engine': 5,
  '6-platform': 6,
  '7-adapter': 7,
  '8-domain': 8,
  '9-verification': 9,
};

/** Canonical condition precedence order for multi-platform `package.json#exports`. */
export const MULTIPLAT_CONDITION_ORDER: Readonly<Record<string, number>> = {
  scriptc: 0,
  types: 1,
  workerd: 2,
  'react-native': 3,
  bun: 4,
  development: 5,
  browser: 6,
  node: 7,
  require: 8,
  import: 9,
  default: 10,
};

const SOURCE_SCAN_SKIP_DIRS = new Set([
  'node_modules',
  'dist',
  'dist-bin',
  'dist-test',
  'dist-types',
  'target',
  'coverage',
  'tmp',
  'fixtures',
  'test-fixtures',
  'vendor',
  'managed',
  'build',
]);

function toPosix(path: string): string {
  return path.replaceAll('\\', '/');
}

function isLayeredWorkspace(root: string, packages: readonly PackageInfo[]): boolean {
  const patterns = getWorkspacePatterns(root).map((pattern) => toPosix(pattern).replace(/\/+$/, ''));
  if (patterns.some((pattern) => pattern === 'packages/*/*')) {
    return true;
  }
  return packages.some((pkg) => {
    const parts = toPosix(pkg.path).split('/');
    return parts[0] === 'packages' && parts.length === 3 && /^\d+-/.test(parts[1] ?? '');
  });
}

function resolvePackageLayer(pkgPath: string): { layer: number; folder: string } | null {
  const norm = toPosix(pkgPath);
  const parts = norm.split('/');
  if (parts[0] === 'targets' && parts.length === 2) {
    return { layer: 8, folder: '8-domain' };
  }
  if (parts[0] === 'packages' && parts.length === 3) {
    const folder = parts[1] ?? '';
    const layer = CANONICAL_LAYER_FOLDERS[folder];
    if (layer !== undefined) {
      return { layer, folder };
    }
  }
  return null;
}

function checkLayerFoldersAndDag(root: string, packages: readonly PackageInfo[]): ArchitectureFinding[] {
  if (!isLayeredWorkspace(root, packages)) {
    return [];
  }

  const findings: ArchitectureFinding[] = [];
  const layerByPkg = new Map<string, { layer: number; folder: string; pkg: PackageInfo }>();
  const packagesDir = join(root, 'packages');

  // Check every directory directly under packages/ for invalid layer folders (e.g. 0-*, 10-*, unlayered pkg).
  if (existsSync(packagesDir)) {
    for (const entry of readdirSync(packagesDir, { withFileTypes: true })) {
      if (!entry.isDirectory() || entry.name.startsWith('.')) {
        continue;
      }
      if (CANONICAL_LAYER_FOLDERS[entry.name] === undefined) {
        findings.push({
          code: 'LAYER-FOLDER',
          subject: `packages/${entry.name}`,
          message: `packages/${entry.name} is not a canonical layer folder (allowed: ${Object.keys(CANONICAL_LAYER_FOLDERS).join(', ')})`,
        });
      }
    }
  }

  for (const pkg of packages) {
    const norm = toPosix(pkg.path);
    if (!norm.startsWith('packages/') && !norm.startsWith('targets/')) {
      continue;
    }
    const resolved = resolvePackageLayer(norm);
    if (resolved === null) {
      findings.push({
        code: 'LAYER-FOLDER',
        subject: norm,
        message: `${norm} must live under packages/<1..9>-<layer>/<pkg> or targets/<app>`,
      });
      continue;
    }
    layerByPkg.set(pkg.name, { ...resolved, pkg });
  }

  const adjacency = new Map<string, string[]>();
  for (const [name, entry] of layerByPkg) {
    const deps: string[] = [];
    for (const field of workspaceDependencyFields) {
      const map = entry.pkg.json[field];
      if (!map) continue;
      for (const depName of Object.keys(map)) {
        const target = layerByPkg.get(depName);
        if (!target) continue;
        deps.push(depName);
        if (entry.layer <= 8 && target.layer === 9) {
          findings.push({
            code: 'LAYER-NO-IMPORT-VERIFICATION',
            subject: toPosix(entry.pkg.path),
            message: `${toPosix(entry.pkg.path)} (layer ${entry.layer}) must not depend on verification package ${toPosix(target.pkg.path)} (${field}.${depName})`,
          });
        } else if (target.layer > entry.layer) {
          findings.push({
            code: 'LAYER-UPWARD-DEP',
            subject: toPosix(entry.pkg.path),
            message: `${toPosix(entry.pkg.path)} (layer ${entry.layer}) has upward dependency on ${toPosix(target.pkg.path)} (layer ${target.layer}) via ${field}.${depName}`,
          });
        }
      }
    }
    adjacency.set(name, [...new Set(deps)].sort());
  }

  // Detect dependency cycles (including intra-layer cycles).
  const state = new Map<string, 'visiting' | 'visited'>();
  const stack: string[] = [];
  const reportedCycles = new Set<string>();

  const dfs = (node: string): void => {
    state.set(node, 'visiting');
    stack.push(node);
    for (const next of adjacency.get(node) ?? []) {
      const nextState = state.get(next);
      if (nextState === 'visiting') {
        const cycleStart = stack.indexOf(next);
        const cycleNodes = [...stack.slice(cycleStart), next];
        const minNode = [...cycleNodes.slice(0, -1)].sort()[0] ?? '';
        const canonical = `${minNode}:${cycleNodes.slice(0, -1).sort().join(',')}`;
        if (!reportedCycles.has(canonical)) {
          reportedCycles.add(canonical);
          const subject = toPosix(layerByPkg.get(next)?.pkg.path ?? next);
          findings.push({
            code: 'LAYER-INTRA-CYCLE',
            subject,
            message: `circular workspace dependency cycle: ${cycleNodes.join(' -> ')}`,
          });
        }
      } else if (nextState === undefined) {
        dfs(next);
      }
    }
    stack.pop();
    state.set(node, 'visited');
  };

  for (const name of [...layerByPkg.keys()].sort()) {
    if (state.get(name) === undefined) {
      dfs(name);
    }
  }

  return findings;
}

interface Token {
  readonly kind: 'ident' | 'string' | 'number' | 'regex' | 'punct';
  readonly value: string;
}

const REGEX_PRECEDING_KEYWORDS = new Set([
  'return',
  'case',
  'throw',
  'in',
  'instanceof',
  'typeof',
  'void',
  'delete',
  'new',
  'yield',
  'await',
  'of',
  'else',
  'do',
]);

function canStartRegexLiteral(prev: Token | undefined): boolean {
  if (prev === undefined) return true;
  if (prev.kind === 'ident') return REGEX_PRECEDING_KEYWORDS.has(prev.value);
  if (prev.kind === 'punct')
    return prev.value !== ')' && prev.value !== ']' && prev.value !== '}' && prev.value !== '`';
  return false;
}

function tokenizeJs(source: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  const len = source.length;
  while (i < len) {
    const ch = source[i] ?? '';
    const next = source[i + 1] ?? '';
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n') {
      i++;
      continue;
    }
    if (ch === '/' && next === '/') {
      while (i < len && source[i] !== '\n') i++;
      continue;
    }
    if (ch === '/' && next === '*') {
      i += 2;
      while (i < len && !(source[i] === '*' && source[i + 1] === '/')) i++;
      i += 2;
      continue;
    }
    if (ch === '/' && canStartRegexLiteral(tokens[tokens.length - 1])) {
      i++;
      let inClass = false;
      while (i < len) {
        const c = source[i] ?? '';
        if (c === '\\') {
          i += 2;
          continue;
        }
        if (c === '\n' || c === '\r') break;
        if (c === '[') {
          inClass = true;
        } else if (c === ']' && inClass) {
          inClass = false;
        } else if (c === '/' && !inClass) {
          i++;
          while (i < len && /[A-Za-z]/.test(source[i] ?? '')) i++;
          break;
        }
        i++;
      }
      tokens.push({ kind: 'regex', value: '' });
      continue;
    }
    if (/[0-9]/.test(ch)) {
      i++;
      while (i < len && /[0-9A-Za-z_.]/.test(source[i] ?? '')) i++;
      tokens.push({ kind: 'number', value: '' });
      continue;
    }
    if (ch === "'" || ch === '"') {
      const quote = ch;
      i++;
      let value = '';
      while (i < len) {
        const c = source[i] ?? '';
        if (c === '\\') {
          i += 2;
          continue;
        }
        i++;
        if (c === quote) break;
        value += c;
      }
      tokens.push({ kind: 'string', value });
      continue;
    }
    if (ch === '`') {
      // Skip template literal (including nested ${...} expressions without treating template text as code).
      i++;
      let depth = 0;
      while (i < len) {
        const c = source[i] ?? '';
        if (c === '\\') {
          i += 2;
          continue;
        }
        if (c === '$' && source[i + 1] === '{') {
          depth++;
          i += 2;
          continue;
        }
        if (c === '}' && depth > 0) {
          depth--;
          i++;
          continue;
        }
        i++;
        if (c === '`' && depth === 0) break;
      }
      tokens.push({ kind: 'punct', value: '`' });
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      const start = i;
      i++;
      while (i < len && /[A-Za-z0-9_$]/.test(source[i] ?? '')) i++;
      tokens.push({ kind: 'ident', value: source.slice(start, i) });
      continue;
    }
    tokens.push({ kind: 'punct', value: ch });
    i++;
  }
  return tokens;
}

function extractRelativeModuleSpecifiers(source: string): string[] {
  const tokens = tokenizeJs(source);
  const specifiers: string[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i];
    if (tok === undefined || tok.kind !== 'ident') continue;
    const prev = i > 0 ? tokens[i - 1] : undefined;
    // Skip property accesses like `obj.import(...)` or `obj.require(...)`.
    if (prev?.kind === 'punct' && prev.value === '.') continue;

    if (tok.value === 'import' || tok.value === 'require') {
      const next = tokens[i + 1];
      const arg = tokens[i + 2];
      // Dynamic import('...') or require('...')
      if (next?.kind === 'punct' && next.value === '(' && arg?.kind === 'string') {
        if (arg.value.startsWith('.')) specifiers.push(arg.value);
        continue;
      }
      // Side-effect import '...'
      if (tok.value === 'import' && next?.kind === 'string') {
        if (next.value.startsWith('.')) specifiers.push(next.value);
        continue;
      }
    }

    if (tok.value === 'import' || tok.value === 'export') {
      // Static import/export ... from '...'
      let j = i + 1;
      let braceDepth = 0;
      while (j < tokens.length) {
        const cur = tokens[j];
        if (cur === undefined) break;
        if (cur.kind === 'punct' && cur.value === '{') {
          braceDepth++;
        } else if (cur.kind === 'punct' && cur.value === '}') {
          braceDepth = Math.max(0, braceDepth - 1);
        } else if (braceDepth === 0 && cur.kind === 'punct' && (cur.value === ';' || cur.value === '=')) {
          break;
        } else if (braceDepth === 0 && cur.kind === 'ident' && cur.value === 'from') {
          const target = tokens[j + 1];
          if (target?.kind === 'string' && target.value.startsWith('.')) {
            specifiers.push(target.value);
          }
          break;
        }
        j++;
      }
    }
  }
  return specifiers;
}

function scanRelativeImportsInFile(
  repoRoot: string,
  pkgRoot: string,
  filePath: string,
  findings: ArchitectureFinding[],
): void {
  const source = readFileSync(filePath, 'utf8');
  for (const specifier of extractRelativeModuleSpecifiers(source)) {
    const target = resolve(dirname(filePath), specifier);
    const rel = toPosix(relative(pkgRoot, target));
    if (rel === '..' || rel.startsWith('../')) {
      const relFile = toPosix(relative(repoRoot, filePath));
      findings.push({
        code: 'REL-IMPORT-CROSS-PKG',
        subject: relFile,
        message: `${relFile}: cross-package relative import "${specifier}" escapes package root; import via package.json#exports instead`,
      });
    }
  }
}
function walkPackageSources(repoRoot: string, pkgRoot: string, dir: string, findings: ArchitectureFinding[]): void {
  let entries;
  try {
    entries = readdirSync(dir, { withFileTypes: true });
  } catch {
    return;
  }
  for (const entry of entries) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (SOURCE_SCAN_SKIP_DIRS.has(entry.name) || entry.name.startsWith('.')) {
        continue;
      }
      walkPackageSources(repoRoot, pkgRoot, full, findings);
    } else if (entry.isFile() && /\.(?:[mc]?[jt]sx?)$/.test(entry.name) && !/\.d\.[mc]?ts$/.test(entry.name)) {
      scanRelativeImportsInFile(repoRoot, pkgRoot, full, findings);
    }
  }
}

function checkCrossPackageRelativeImports(root: string, packages: readonly PackageInfo[]): ArchitectureFinding[] {
  const findings: ArchitectureFinding[] = [];
  for (const pkg of packages) {
    const pkgRoot = join(root, pkg.path);
    for (const sub of ['src', 'test', 'tests', 'scripts', 'benchmarks']) {
      const subDir = join(pkgRoot, sub);
      if (existsSync(subDir)) {
        walkPackageSources(root, pkgRoot, subDir, findings);
      }
    }
    // Also check package-root source entrypoints (e.g., App.tsx, index.ts).
    let rootEntries;
    try {
      rootEntries = readdirSync(pkgRoot, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const entry of rootEntries) {
      if (
        entry.isFile() &&
        /\.(?:[mc]?[jt]sx?)$/.test(entry.name) &&
        !/\.d\.[mc]?ts$/.test(entry.name) &&
        !entry.name.endsWith('.config.cjs') &&
        !entry.name.endsWith('.config.js') &&
        !entry.name.endsWith('.config.mjs') &&
        !entry.name.endsWith('.config.ts')
      ) {
        scanRelativeImportsInFile(root, pkgRoot, join(pkgRoot, entry.name), findings);
      }
    }
  }
  return findings;
}

function isTsSourcePath(target: string): boolean {
  return /\.(?:[mc]?ts|tsx)$/.test(target) && !/\.d\.[mc]?ts$/.test(target);
}

function isDeclarationPath(target: string): boolean {
  return /\.d\.[mc]?ts$/.test(target);
}

function hasBuiltRuntimeTarget(value: PackageExports): boolean {
  if (typeof value === 'string') {
    return !isTsSourcePath(value);
  }
  if (value === null || value === undefined) {
    return false;
  }
  return Object.entries(value).some(
    ([key, target]) => key !== 'types' && key !== 'scriptc' && hasBuiltRuntimeTarget(target),
  );
}

function checkExportConditionMap(
  pkgPath: string,
  subpath: string,
  value: PackageExports,
  findings: ArchitectureFinding[],
): void {
  if (value === null || value === undefined || typeof value === 'string') {
    return;
  }
  const entries = Object.entries(value);
  if (entries.some(([key]) => key.startsWith('.'))) {
    for (const [sub, target] of entries) {
      checkExportConditionMap(pkgPath, sub, target, findings);
    }
    return;
  }

  // Condition order check: canonical keys must appear in strictly non-decreasing order.
  let maxRank = -1;
  let prevKey = '';
  for (const [key] of entries) {
    const rank = MULTIPLAT_CONDITION_ORDER[key];
    if (rank === undefined) continue;
    if (rank < maxRank) {
      findings.push({
        code: 'MULTIPLAT-CONDITION-ORDER',
        subject: pkgPath,
        message: `${pkgPath}: exports[${subpath}] places "${key}" after "${prevKey}"; canonical order is scriptc -> types -> workerd -> react-native -> bun -> development -> browser -> node -> require -> import -> default`,
      });
    } else {
      maxRank = rank;
      prevKey = key;
    }
  }

  // `types` target check on built subpaths: must point to emitted .d.ts (not raw .ts source).
  const typesTarget = value.types;
  if (typeof typesTarget === 'string' && hasBuiltRuntimeTarget(value) && !isDeclarationPath(typesTarget)) {
    findings.push({
      code: 'MULTIPLAT-TYPES-EMITTED',
      subject: pkgPath,
      message: `${pkgPath}: exports[${subpath}].types points to "${typesTarget}" instead of an emitted .d.ts declaration file`,
    });
  }

  for (const [cond, nested] of entries) {
    if (typeof nested === 'object' && nested !== null) {
      checkExportConditionMap(pkgPath, `${subpath}[${cond}]`, nested, findings);
    }
  }
}

interface DistOutputEntry {
  readonly path: string;
  readonly isFile: boolean;
}

function normalizeDistOutput(raw: string): DistOutputEntry | null {
  const hadTrailingSlash = raw.endsWith('/');
  const cleaned = toPosix(raw)
    .replace(/^\{projectRoot\}\//, '')
    .replace(/^\.\//, '')
    .replace(/\/+$/, '');
  if (!cleaned.startsWith('dist')) {
    return null;
  }
  const rawSegments = cleaned.split('/').filter((seg) => seg !== '');
  const segments: string[] = [];
  let truncatedByTemplate = false;
  for (const seg of rawSegments) {
    if (seg.includes('{') || seg.includes('*')) {
      truncatedByTemplate = true;
      break;
    }
    segments.push(seg);
  }
  if (segments.length === 0) {
    return null;
  }
  const normalized = posix.normalize(segments.join('/'));
  const last = segments[segments.length - 1] ?? '';
  const isFile = !hadTrailingSlash && !truncatedByTemplate && /\.[a-z0-9]+$/i.test(last) && segments.length > 1;
  return { path: normalized, isFile };
}

function tsOutDirOverlapsNativeOutput(tsOutDir: string, nativeOutput: DistOutputEntry): boolean {
  if (nativeOutput.isFile) {
    // A single emitted file (e.g. dist/kernels.wasm) overlaps tsOutDir only if it sits inside tsOutDir (e.g. outDir="dist").
    return nativeOutput.path === tsOutDir || nativeOutput.path.startsWith(`${tsOutDir}/`);
  }
  return (
    tsOutDir === nativeOutput.path ||
    tsOutDir.startsWith(`${nativeOutput.path}/`) ||
    nativeOutput.path.startsWith(`${tsOutDir}/`)
  );
}

interface TsconfigLibOutDir {
  readonly compilerOptions?: {
    readonly outDir?: string;
  };
}

const isTsconfigLibOutDir = typia.createIs<TsconfigLibOutDir>();

function readTsconfigOutDir(pkgRoot: string): string | null {
  const libConfigPath = join(pkgRoot, 'tsconfig.lib.json');
  if (!existsSync(libConfigPath)) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = Bun.JSONC.parse(readFileSync(libConfigPath, 'utf8'));
  } catch {
    return null;
  }
  if (!isTsconfigLibOutDir(parsed)) {
    return null;
  }
  const outDir = parsed.compilerOptions?.outDir;
  if (outDir === undefined) return null;
  const entry = normalizeDistOutput(outDir);
  return entry ? entry.path : null;
}

function nativeDistOutputsFromManifest(pkgJson: PackageJson): DistOutputEntry[] {
  const outputsByKey = new Map<string, DistOutputEntry>();
  const targets = pkgJson.nx?.targets;
  if (targets && typeof targets === 'object') {
    for (const [targetName, targetConfig] of Object.entries(targets)) {
      if (!/(?:scriptc|bin|native|rust-dist|wasm|npm)/i.test(targetName)) {
        continue;
      }
      const outputs = targetConfig.outputs;
      if (!Array.isArray(outputs)) continue;
      for (const output of outputs) {
        if (typeof output !== 'string') continue;
        const entry = normalizeDistOutput(output);
        if (entry !== null) {
          outputsByKey.set(`${entry.isFile ? 'f' : 'd'}:${entry.path}`, entry);
        }
      }
    }
  }
  return [...outputsByKey.values()];
}
function parseInternalSubpathImportPath(target: string): string | null {
  if (!target.startsWith('./') || target.includes('\\') || target.includes('\0')) {
    return null;
  }
  const rest = target.slice(2);
  if (rest.trim() === '') {
    return null;
  }
  // Reject explicit `..` segments even if an earlier segment would cancel them out.
  if (rest.split('/').includes('..')) {
    return null;
  }
  const normalized = posix.normalize(target);
  if (
    normalized === '.' ||
    normalized === '..' ||
    normalized.startsWith('../') ||
    posix.isAbsolute(normalized) ||
    normalized.split('/').includes('..')
  ) {
    return null;
  }
  const resolved = posix.resolve('/pkg', normalized);
  return resolved.startsWith('/pkg/') ? normalized : null;
}

function findInvalidSubpathImportTarget(value: PackageExports): string | null {
  if (typeof value === 'string') {
    return parseInternalSubpathImportPath(value) === null ? JSON.stringify(value) : null;
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return String(value);
  }
  const entries = Object.entries(value);
  if (entries.length === 0) {
    return '{}';
  }
  for (const [cond, nested] of entries) {
    const invalid = findInvalidSubpathImportTarget(nested);
    if (invalid !== null) {
      return `${cond}:${invalid}`;
    }
  }
  return null;
}

function checkMultiplatformExports(root: string, packages: readonly PackageInfo[]): ArchitectureFinding[] {
  const findings: ArchitectureFinding[] = [];
  for (const pkg of packages) {
    const pkgPath = toPosix(pkg.path);
    if (pkg.json.exports !== undefined) {
      checkExportConditionMap(pkgPath, '.', pkg.json.exports, findings);
    }

    // `#*` subpath `imports` in published packages must stay strictly inside the package.
    if (!pkg.private) {
      const importsField = pkg.json.imports;
      if (importsField !== undefined) {
        const offending: string[] = [];
        for (const [key, target] of Object.entries(importsField)) {
          if (!key.startsWith('#')) continue;
          const invalid = findInvalidSubpathImportTarget(target);
          if (invalid !== null) {
            offending.push(`${key} (${invalid})`);
          }
        }
        if (offending.length > 0) {
          findings.push({
            code: 'MULTIPLAT-NO-SUBPATH-IMPORTS',
            subject: pkgPath,
            message: `${pkgPath}: published package declares #* subpath imports (${offending.join(', ')}) with targets that are invalid or escape the package; keep targets strictly inside ./ without .. traversal or use conditional exports instead`,
          });
        }
      }
    }

    // Disjoint JS/declaration outDir vs native/binary dist* output directories.
    const tsOutDir = readTsconfigOutDir(join(root, pkg.path));
    if (tsOutDir !== null) {
      for (const nativeOutput of nativeDistOutputsFromManifest(pkg.json)) {
        if (tsOutDirOverlapsNativeOutput(tsOutDir, nativeOutput)) {
          findings.push({
            code: 'MULTIPLAT-DISJOINT-DIST',
            subject: pkgPath,
            message: `${pkgPath}: tsconfig.lib.json outDir "${tsOutDir}" overlaps native output "${nativeOutput.path}"; keep JS/declaration and native outputs disjoint (e.g. dist/ts vs dist/bin)`,
          });
        }
      }
    }
  }
  return findings;
}

/** Collect all layered architecture, cross-package relative import, and MULTIPLAT-* export violations. */
export function evaluateArchitecturePolicy(root: string): ArchitectureFinding[] {
  const packages = getWorkspacePackages(root);
  return [
    ...checkLayerFoldersAndDag(root, packages),
    ...checkCrossPackageRelativeImports(root, packages),
    ...checkMultiplatformExports(root, packages),
  ];
}

/** Validate layered architecture, relative-import boundaries, and multi-platform exports. Returns failure count. */
export function validateArchitecturePolicy(root: string): number {
  const findings = evaluateArchitecturePolicy(root);
  for (const finding of findings) {
    console.error(`[${finding.code}] ${finding.message}`);
  }
  return findings.length;
}
