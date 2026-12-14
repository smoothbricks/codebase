import { mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join, posix } from 'node:path';
import type { CreateNodesResultV2, CreateNodesV2 } from 'nx/src/devkit-exports.js';
import { parseJson } from 'nx/src/utils/json.js';
import ts from 'typescript';
import { isRecord } from './type-guards.js';
import { indexDataDirectory, indexedFileData } from './workspace-index.js';

/** Opt-in prefix for a test target's derived read-closure named input: `testReads-<target>`. */
export const TEST_READS_PREFIX = 'testReads-';

export type TestReadsResult<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly reason: string };

export type TestCommand =
  | { readonly kind: 'bun-test'; readonly args: readonly string[] }
  | { readonly kind: 'script'; readonly script: string; readonly args: readonly string[] };

const SHELL = /[;&|<>$`()\\'"]/u;
const SCRIPT = /\.(?:[cm]?[jt]s|[jt]sx)$/u;

function loaderOf(path: string): 'js' | 'jsx' | 'ts' | 'tsx' | undefined {
  const extension = SCRIPT.exec(path)?.[0];
  if (extension === undefined) return undefined;
  return extension === '.tsx' ? 'tsx' : extension === '.jsx' ? 'jsx' : extension.includes('t') ? 'ts' : 'js';
}

function scriptKindOf(path: string): ts.ScriptKind {
  const loader = loaderOf(path) ?? 'ts';
  return loader === 'tsx'
    ? ts.ScriptKind.TSX
    : loader === 'jsx'
      ? ts.ScriptKind.JSX
      : loader === 'js'
        ? ts.ScriptKind.JS
        : ts.ScriptKind.TS;
}

/** Parse a Bun test command (`bun test …` or `bun <script> …`) as a plain word list. */
export function parseTestCommand(command: string): TestReadsResult<TestCommand> {
  if (SHELL.test(command)) return { ok: false, reason: `"${command}" is not a plain word list` };
  const [bun, first, ...rest] = command.trim().split(/\s+/u);
  if (bun !== 'bun' || first === undefined) return { ok: false, reason: `"${command}" does not run bun` };
  if (first === 'test') return { ok: true, value: { kind: 'bun-test', args: rest } };
  if (first.startsWith('-')) return { ok: false, reason: `"${command}" passes bun a flag before its script` };
  return { ok: true, value: { kind: 'script', script: first, args: rest } };
}

/** Extract `[test] preload` entries from a `bunfig.toml` file. */
export function bunfigPreloads(text: string): string[] {
  const section = /^\[test\][^\n]*\n([\s\S]*?)(?=^\[|(?![\s\S]))/mu.exec(text)?.[1] ?? '';
  const value = /^\s*preload\s*=\s*(\[[^\]]*\]|"[^"]*"|'[^']*')/mu.exec(section)?.[1];
  if (value === undefined) return [];
  return [...value.matchAll(/"([^"]*)"|'([^']*)'/gu)].map((match) => match[1] ?? match[2] ?? '');
}

export interface BunTestArguments {
  readonly configs: readonly string[];
  readonly preloads: readonly string[];
  readonly paths: readonly string[];
}

const VALUED = new Set([
  '--config',
  '--preload',
  '-r',
  '--timeout',
  '--rerun-each',
  '--seed',
  '-t',
  '--test-name-pattern',
]);

export function bunTestArguments(args: readonly string[]): BunTestArguments {
  const configs: string[] = [];
  const preloads: string[] = [];
  const paths: string[] = [];
  for (let at = 0; at < args.length; at += 1) {
    const word = args[at] ?? '';
    if (!word.startsWith('-')) {
      paths.push(word);
      continue;
    }
    const equals = word.indexOf('=');
    const flag = equals < 0 ? word : word.slice(0, equals);
    const value = equals < 0 ? (VALUED.has(flag) ? args[++at] : undefined) : word.slice(equals + 1);
    if (value === undefined) continue;
    if (flag === '--config') configs.push(value);
    else if (flag === '--preload' || flag === '-r') preloads.push(value);
  }
  return { configs, preloads, paths };
}

function isSpecifierNode(node: ts.Node): boolean {
  const parent = node.parent;
  if ((ts.isImportDeclaration(parent) || ts.isExportDeclaration(parent)) && parent.moduleSpecifier === node) {
    return true;
  }
  if (ts.isExternalModuleReference(parent) || ts.isLiteralTypeNode(parent)) return true;
  if (!ts.isCallExpression(parent) || parent.arguments[0] !== node) return false;
  const callee = parent.expression;
  return (
    callee.kind === ts.SyntaxKind.ImportKeyword ||
    (ts.isIdentifier(callee) && callee.text === 'require') ||
    (ts.isPropertyAccessExpression(callee) &&
      ts.isIdentifier(callee.expression) &&
      callee.expression.text === 'require' &&
      callee.name.text === 'resolve')
  );
}

/**
 * Whether the emit erases `node` as a type. An ExpressionWithTypeArguments is one only in an `implements` clause: as an
 * instantiation expression (`f<T>`) or a class `extends` clause its expression runs.
 */
function erasedType(node: ts.Node): boolean {
  if (ts.isExpressionWithTypeArguments(node)) {
    return ts.isHeritageClause(node.parent) && node.parent.token === ts.SyntaxKind.ImplementsKeyword;
  }
  return ts.isTypeNode(node);
}
interface SourceFileAnalysis {
  readonly imports: readonly string[];
  readonly literalTails: readonly string[];
}

/** Single-pass TypeScript AST scan extracting both runtime import specifiers and non-specifier literal tails. */
function analyzeSourceFile(path: string, text: string): SourceFileAnalysis {
  const canRunImports = loaderOf(path) !== undefined && !text.includes('\0');
  const source = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true, scriptKindOf(path));
  const runs = new Set<string>();
  const tails = new Set<string>();
  const addTail = (part: string) => {
    const segments = part.split('/').filter((segment) => segment !== '' && segment !== '.' && segment !== '..');
    const last = segments.at(-1);
    if (last === undefined) return;
    tails.add(last);
    if (segments.length > 1) tails.add(`${segments.at(-2)}/${last}`);
  };
  const specifier = (node: ts.Node): string | undefined => {
    if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier !== undefined &&
      ts.isStringLiteralLike(node.moduleSpecifier)
    ) {
      return node.moduleSpecifier.text;
    }
    if (
      ts.isImportEqualsDeclaration(node) &&
      ts.isExternalModuleReference(node.moduleReference) &&
      node.moduleReference.expression !== undefined &&
      ts.isStringLiteralLike(node.moduleReference.expression)
    ) {
      return node.moduleReference.expression.text;
    }
    if (
      ts.isCallExpression(node) &&
      (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
        (ts.isIdentifier(node.expression) && node.expression.text === 'require'))
    ) {
      const arg = node.arguments[0];
      if (arg !== undefined && ts.isStringLiteralLike(arg)) return arg.text;
    }
    return undefined;
  };
  const visit = (node: ts.Node, inheritedRuntime: boolean): void => {
    let executes = inheritedRuntime;
    if (canRunImports && executes) {
      const erased =
        ts.canHaveModifiers(node) &&
        ts
          .getModifiers(node)
          ?.some(
            ({ kind }) =>
              kind === ts.SyntaxKind.DeclareKeyword ||
              (kind === ts.SyntaxKind.AbstractKeyword && !ts.isClassDeclaration(node) && !ts.isClassExpression(node)),
          );
      if (erasedType(node) || ts.isInterfaceDeclaration(node) || ts.isTypeAliasDeclaration(node) || erased) {
        executes = false;
      }
      if (ts.isImportDeclaration(node)) {
        const clause = node.importClause;
        if (clause !== undefined) {
          const bindings = clause.namedBindings;
          executes &&=
            !clause.isTypeOnly &&
            (clause.name !== undefined ||
              bindings === undefined ||
              ts.isNamespaceImport(bindings) ||
              bindings.elements.length === 0 ||
              bindings.elements.some((element) => !element.isTypeOnly));
        }
      } else if (ts.isExportDeclaration(node)) {
        const clause = node.exportClause;
        executes &&=
          !node.isTypeOnly &&
          (clause === undefined ||
            ts.isNamespaceExport(clause) ||
            clause.elements.length === 0 ||
            clause.elements.some((element) => !element.isTypeOnly));
      } else if (ts.isImportEqualsDeclaration(node) || ts.isImportSpecifier(node) || ts.isExportSpecifier(node)) {
        executes &&= !node.isTypeOnly;
      }
      const named = specifier(node);
      if (named !== undefined && executes) runs.add(named);
    }
    if ((ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) && !isSpecifierNode(node)) {
      addTail(node.text);
    } else if (ts.isTemplateExpression(node)) {
      addTail(node.head.text);
      for (const span of node.templateSpans) addTail(span.literal.text);
    }
    ts.forEachChild(node, (child) => visit(child, executes));
  };
  visit(source, canRunImports && !source.isDeclarationFile);
  return { imports: [...runs], literalTails: [...tails] };
}

/** Extract runtime module specifiers (surviving TypeScript type erasure) from a JS/TS source file. */
export function runtimeImportSpecifiers(path: string, text: string): string[] {
  if (loaderOf(path) === undefined || text.includes('\0')) return [];
  return [...analyzeSourceFile(path, text).imports];
}

/**
 * Last path segment (file name) and last two segments (directory tail) of non-specifier string literals in `path`.
 */
export function literalTails(path: string, text: string): string[] {
  return [...analyzeSourceFile(path, text).literalTails];
}

const TEST_NAMED = /(?:^|\/)__tests__\/|\.(?:test|spec)\.[^/]+$/u;

export function isProductionPath(path: string, owner: string): boolean {
  const src = owner === '.' ? 'src/' : `${owner}/src/`;
  return path.startsWith(src) && !TEST_NAMED.test(path);
}

const RESOLVED_EXTENSIONS: Readonly<Record<string, readonly string[]>> = {
  '.js': ['.ts', '.tsx', '.js'],
  '.jsx': ['.tsx', '.jsx'],
  '.mjs': ['.mts', '.mjs'],
  '.cjs': ['.cts', '.cjs'],
};
const BARE_EXTENSIONS = ['.ts', '.tsx', '.mts', '.js', '.mjs', '.cjs', '.json'];

/** The `main` a directory's package.json names, undefined when it names none or does not parse. */
function packageMain(text: string): string | undefined {
  let parsed: unknown;
  try {
    parsed = parseJson(text);
  } catch {
    return undefined;
  }
  return isRecord(parsed) && typeof parsed.main === 'string' && parsed.main !== '' ? parsed.main : undefined;
}

/**
 * The listed files a runtime reads to resolve `specifier` from `importer`, the module last: the file itself, its
 * extension-mapped or bare-extension sibling, or a directory's package.json and the module its `main` names, else its
 * index. Empty when nothing listed resolves it. `following` holds the manifests whose `main` this resolution is already
 * following; reaching one again is a cycle, refused with the manifests in order.
 */
export function resolveRelativeModule(
  importer: string,
  specifier: string,
  listed: ReadonlySet<string>,
  text: (path: string) => string,
  following: readonly string[] = [],
): TestReadsResult<readonly string[]> {
  const path = posix.normalize(posix.join(posix.dirname(importer), specifier));
  if (listed.has(path)) return { ok: true, value: [path] };
  const extension = posix.extname(path);
  const stem = path.slice(0, path.length - extension.length);
  for (const replacement of RESOLVED_EXTENSIONS[extension] ?? []) {
    if (listed.has(stem + replacement)) return { ok: true, value: [stem + replacement] };
  }
  for (const added of BARE_EXTENSIONS) if (listed.has(path + added)) return { ok: true, value: [path + added] };
  const manifest = `${path}/package.json`;
  const read = listed.has(manifest) ? [manifest] : [];
  if (following.includes(manifest)) {
    return {
      ok: false,
      reason: `package.json mains form a cycle: ${[...following.slice(following.indexOf(manifest)), manifest].join(' -> ')}`,
    };
  }
  const main = read.length === 0 ? undefined : packageMain(text(manifest));
  if (main !== undefined && posix.normalize(posix.join(path, main)) !== path) {
    const target = resolveRelativeModule(manifest, main, listed, text, [...following, manifest]);
    if (!target.ok) return target;
    if (target.value.length > 0) return { ok: true, value: [...read, ...target.value] };
  }
  for (const added of BARE_EXTENSIONS) {
    if (listed.has(`${path}/index${added}`)) return { ok: true, value: [...read, `${path}/index${added}`] };
  }
  return { ok: true, value: read };
}

export interface WorkspacePackageExports {
  readonly root: string;
  readonly exports: unknown;
}

function exportTargets(entry: unknown): string[] {
  if (typeof entry === 'string') return [entry];
  if (!isRecord(entry)) return [];
  const targets: string[] = [];
  for (const key of ['workspace-source', 'development', 'bun', 'import', 'default', 'node', 'types']) {
    if (key in entry) targets.push(...exportTargets(entry[key]));
  }
  return targets;
}

const BUILT_SEGMENT = /(?:^|\/)dist(?:-node)?\//u;

export function resolveWorkspacePreload(
  specifier: string,
  packages: ReadonlyMap<string, WorkspacePackageExports>,
  listed: ReadonlySet<string>,
): string | undefined {
  if (specifier.startsWith('.') || specifier.startsWith('/')) return undefined;
  const parts = specifier.split('/');
  const pkgName = specifier.startsWith('@') ? parts.slice(0, 2).join('/') : (parts[0] ?? '');
  if (pkgName === '') return undefined;
  const pkg = packages.get(pkgName);
  if (pkg === undefined) return undefined;
  const rest = specifier.slice(pkgName.length);
  const subpath = rest === '' ? '.' : `.${rest}`;
  const entry =
    typeof pkg.exports === 'string'
      ? subpath === '.'
        ? pkg.exports
        : undefined
      : isRecord(pkg.exports)
        ? pkg.exports[subpath]
        : undefined;
  if (entry === undefined) return undefined;
  for (const target of exportTargets(entry)) {
    if (!target.startsWith('./')) continue;
    const candidate = posix.normalize(posix.join(pkg.root, target));
    if (listed.has(candidate)) return candidate;
    if (!BUILT_SEGMENT.test(candidate)) continue;
    const stem = candidate
      .replace(BUILT_SEGMENT, (match) => (match.startsWith('/') ? '/src/' : 'src/'))
      .replace(/(?:\.d)?\.[cm]?[jt]sx?$/u, '');
    const twin = ['.ts', '.tsx', '.mts', '.js'].map((extension) => `${stem}${extension}`).find((p) => listed.has(p));
    if (twin !== undefined) return twin;
  }
  return undefined;
}

export interface TestReadSource {
  readonly listed: ReadonlySet<string>;
  owner(path: string): string;
  runImports(path: string): readonly string[];
  readonly literalTails?: (path: string) => readonly string[];
  text(path: string): string;
  readonly resolvePreload?: (specifier: string) => string | undefined;
}

export interface TestReadSet {
  readonly files: readonly string[];
  readonly directories: readonly string[];
}

export interface TestReadEntries extends TestReadSet {
  readonly opaque: readonly string[];
  readonly preloads?: readonly string[];
}

function under(path: string, directory: string): boolean {
  return directory === '.' || path.startsWith(`${directory}/`);
}

function stemOf(name: string): string {
  const dot = name.lastIndexOf('.');
  return dot <= 0 ? name : name.slice(0, dot);
}

interface ProjectReadIndex {
  readonly byName: ReadonlyMap<string, readonly string[]>;
  readonly byDirectory: ReadonlyMap<string, readonly string[]>;
  readonly filesUnderDir: ReadonlyMap<string, readonly string[]>;
}

function buildProjectReadIndex(projectRoot: string, listed: ReadonlySet<string>): ProjectReadIndex {
  const byName = new Map<string, string[]>();
  const byDirectory = new Map<string, string[]>();
  const filesUnderDir = new Map<string, string[]>();
  const pushUnique = (map: Map<string, string[]>, key: string, value: string) => {
    const list = map.get(key);
    if (list === undefined) map.set(key, [value]);
    else if (!list.includes(value)) list.push(value);
  };
  const pushFile = (map: Map<string, string[]>, key: string, value: string) => {
    const list = map.get(key);
    if (list === undefined) map.set(key, [value]);
    else list.push(value);
  };
  for (const path of listed) {
    if (!under(path, projectRoot)) continue;
    const isProd = isProductionPath(path, projectRoot);
    if (!isProd) {
      const name = posix.basename(path);
      pushUnique(byName, name, path);
      if (stemOf(name) !== name) pushUnique(byName, stemOf(name), path);
    }
    for (let directory = posix.dirname(path); under(directory, projectRoot); directory = posix.dirname(directory)) {
      pushFile(filesUnderDir, directory, path);
      if (directory === projectRoot) break;
      if (!isProd) {
        pushUnique(byDirectory, `${posix.basename(posix.dirname(directory))}/${posix.basename(directory)}`, directory);
      }
    }
  }
  return { byName, byDirectory, filesUnderDir };
}

/** Close test entries over relative imports and non-production project files/directories named by string literals. */
export function readTestClosure(
  projectRoot: string,
  entries: TestReadEntries,
  source: TestReadSource,
  sealed: ReadonlySet<string>,
  precomputedIndex?: ProjectReadIndex,
): TestReadsResult<TestReadSet> {
  const { byName, byDirectory, filesUnderDir } = precomputedIndex ?? buildProjectReadIndex(projectRoot, source.listed);
  const files = new Set<string>();
  const directories = new Set<string>();
  const queue: string[] = [];
  const reach = (path: string) => {
    if (files.has(path) || isProductionPath(path, source.owner(path))) return;
    files.add(path);
    if (loaderOf(path) !== undefined && !sealed.has(path)) queue.push(path);
  };
  const reachDirectory = (directory: string) => {
    if (directories.has(directory)) return;
    directories.add(directory);
    const indexed = filesUnderDir.get(directory);
    if (indexed !== undefined) {
      for (const path of indexed) reach(path);
    } else {
      for (const path of source.listed) if (under(path, directory)) reach(path);
    }
  };
  const reachLiterals = (path: string) => {
    const tails = source.literalTails !== undefined ? source.literalTails(path) : literalTails(path, source.text(path));
    for (const tail of tails) {
      if (tail.includes('/')) for (const directory of byDirectory.get(tail) ?? []) reachDirectory(directory);
      else for (const named of byName.get(tail) ?? byName.get(stemOf(tail)) ?? []) reach(named);
    }
  };
  for (const path of entries.opaque) files.add(path);
  for (const path of entries.files) reach(path);
  for (const directory of entries.directories) reachDirectory(directory);
  for (const preload of entries.preloads ?? []) {
    if (loaderOf(preload) !== undefined && !sealed.has(preload)) reachLiterals(preload);
  }
  for (let path = queue.pop(); path !== undefined; path = queue.pop()) {
    for (const specifier of source.runImports(path)) {
      if (!specifier.startsWith('.')) continue;
      const targets = resolveRelativeModule(path, specifier, source.listed, (file) => source.text(file));
      if (!targets.ok) return { ok: false, reason: `${path}: ${specifier}: ${targets.reason}` };
      for (const target of targets.value) reach(target);
    }
    reachLiterals(path);
  }
  const inDirectory = (path: string) => [...directories].some((directory) => under(path, directory));
  return {
    ok: true,
    value: {
      files: [...files].filter((path) => !inDirectory(path)).sort(),
      directories: [...directories].filter((d) => ![...directories].some((o) => o !== d && under(d, o))).sort(),
    },
  };
}

export interface TestReadsTarget {
  readonly name: string;
  readonly projectRoot: string;
  readonly command: string;
  readonly cwd: string;
  readonly testFilesModule: string | undefined;
}

export type TestFilesResolver = (
  module: string,
  projectRoot: string,
  args: readonly string[],
) => TestReadsResult<readonly string[]>;

export function testCommandEntries(
  target: TestReadsTarget,
  source: Pick<TestReadSource, 'listed' | 'text' | 'resolvePreload'>,
  testFilesOf: TestFilesResolver,
): TestReadsResult<TestReadEntries> {
  const parsed = parseTestCommand(target.command);
  if (!parsed.ok) return parsed;
  const at = (path: string) => posix.normalize(posix.join(target.cwd, path));
  const files: string[] = [];
  const directories: string[] = [];
  const name = (named: string): TestReadsResult<void> => {
    const directory = named.length > 1 && named.endsWith('/');
    const path = directory ? named.slice(0, -1) : named;
    if (!directory && source.listed.has(path)) files.push(path);
    else if ([...source.listed].some((listed) => under(listed, path))) directories.push(path);
    else return { ok: false, reason: `${named} names no file Nx lists` };
    return { ok: true, value: undefined };
  };
  const tsconfig = at('tsconfig.json');
  if (source.listed.has(tsconfig)) files.push(tsconfig);
  const resolvedPreloads: string[] = [];
  const addPreload = (baseDir: string, preload: string): TestReadsResult<void> => {
    if (preload.startsWith('.')) {
      const resolved = posix.normalize(posix.join(baseDir, preload));
      const named = name(resolved);
      if (!named.ok) return named;
      resolvedPreloads.push(resolved);
      return { ok: true, value: undefined };
    }
    const resolved = source.resolvePreload?.(preload);
    if (resolved !== undefined && source.listed.has(resolved)) resolvedPreloads.push(resolved);
    return { ok: true, value: undefined };
  };
  const configure = (bunfigs: readonly string[]): TestReadsResult<void> => {
    for (const bunfig of bunfigs) {
      const named = name(bunfig);
      if (!named.ok) return named;
      for (const preload of bunfigPreloads(source.text(bunfig))) {
        const added = addPreload(posix.dirname(bunfig), preload);
        if (!added.ok) return added;
      }
    }
    return { ok: true, value: undefined };
  };
  const cwdBunfig = [at('bunfig.toml')].filter((path) => source.listed.has(path));
  if (parsed.value.kind === 'script') {
    const { script, args } = parsed.value;
    const named = name(at(script));
    if (!named.ok) return named;
    if (target.testFilesModule === undefined) {
      return { ok: false, reason: `bun ${script} runs no test files the graph can name: set metadata.testFiles` };
    }
    const configured = configure(cwdBunfig);
    if (!configured.ok) return configured;
    const tests = testFilesOf(target.testFilesModule, target.projectRoot, args);
    if (!tests.ok) return tests;
    for (const test of tests.value) {
      const each = name(at(test));
      if (!each.ok) return each;
    }
    return { ok: true, value: { files, directories, opaque: [target.testFilesModule], preloads: resolvedPreloads } };
  }
  const { configs, preloads: flagged, paths } = bunTestArguments(parsed.value.args);
  const configured = configure(configs.length > 0 ? configs.map(at) : cwdBunfig);
  if (!configured.ok) return configured;
  for (const preload of flagged) {
    const added = addPreload(target.cwd, preload);
    if (!added.ok) return added;
  }
  for (const path of paths) {
    const named = name(at(path));
    if (!named.ok) return named;
  }
  return { ok: true, value: { files, directories, opaque: [], preloads: resolvedPreloads } };
}

export function readSetInputs(reads: TestReadSet): string[] {
  return [
    ...reads.directories.flatMap((directory) => [
      `{workspaceRoot}/${directory}/**/*`,
      `!{workspaceRoot}/${directory}/**/*.md`,
    ]),
    ...reads.files.map((path) => `{workspaceRoot}/${path}`),
  ];
}

export function optedInTestReads(projectRoot: string, manifest: unknown): TestReadsResult<readonly TestReadsTarget[]> {
  const targets =
    isRecord(manifest) && isRecord(manifest.nx) && isRecord(manifest.nx.targets) ? manifest.nx.targets : {};
  const found: TestReadsTarget[] = [];
  for (const [name, declared] of Object.entries(targets)) {
    if (!isRecord(declared) || !Array.isArray(declared.inputs)) continue;
    const named = declared.inputs.filter(
      (input): input is string => typeof input === 'string' && input.startsWith(TEST_READS_PREFIX),
    );
    if (named.length === 0) continue;
    if (named.length !== 1 || named[0] !== `${TEST_READS_PREFIX}${name}`) {
      return {
        ok: false,
        reason: `${projectRoot}:${name} names ${named.join(', ')}; it keys ${TEST_READS_PREFIX}${name}`,
      };
    }
    const options = isRecord(declared.options) ? declared.options : {};
    if (typeof options.command !== 'string') {
      return {
        ok: false,
        reason: `${projectRoot}:${name} declares no command for ${TEST_READS_PREFIX}${name} to read`,
      };
    }
    const cwd = typeof options.cwd === 'string' ? options.cwd : '{workspaceRoot}';
    const metadata = isRecord(declared.metadata) ? declared.metadata : {};
    found.push({
      name,
      projectRoot,
      command: options.command,
      cwd: posix.normalize(cwd.replaceAll('{projectRoot}', projectRoot).replaceAll('{workspaceRoot}', '.')),
      testFilesModule:
        typeof metadata.testFiles === 'string'
          ? posix.normalize(posix.join(projectRoot, metadata.testFiles))
          : undefined,
    });
  }
  return { ok: true, value: found };
}

const DEPENDENCY_PATCHES = ['{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md'] as const;

export function projectTestReads(
  projectRoot: string,
  manifest: unknown,
  source: TestReadSource,
  testFilesOf: TestFilesResolver,
): TestReadsResult<Record<string, string[]>> {
  const targets = optedInTestReads(projectRoot, manifest);
  if (!targets.ok) return targets;
  const namedInputs: Record<string, string[]> = {};
  const sealed = new Set(targets.value.flatMap((target) => target.testFilesModule ?? []));
  const projectIndex = targets.value.length > 0 ? buildProjectReadIndex(projectRoot, source.listed) : undefined;
  for (const target of targets.value) {
    const entries = testCommandEntries(target, source, testFilesOf);
    if (!entries.ok) return { ok: false, reason: `${projectRoot}:${target.name}: ${entries.reason}` };
    const closure = readTestClosure(projectRoot, entries.value, source, sealed, projectIndex);
    if (!closure.ok) return { ok: false, reason: `${projectRoot}:${target.name}: ${closure.reason}` };
    namedInputs[`${TEST_READS_PREFIX}${target.name}`] = [...readSetInputs(closure.value), ...DEPENDENCY_PATCHES];
  }
  return { ok: true, value: namedInputs };
}

function loadTestFiles(workspaceRoot: string): TestFilesResolver {
  const load = createRequire(join(workspaceRoot, 'package.json'));
  const loadedInPass = new Map<string, unknown>();
  return (module, projectRoot, args) => {
    const path = join(workspaceRoot, module);
    let exported = loadedInPass.get(path);
    if (exported === undefined) {
      delete load.cache[load.resolve(path)];
      exported = load(path);
      loadedInPass.set(path, exported);
    }
    const testFiles = isRecord(exported) ? exported.testFiles : undefined;
    if (typeof testFiles !== 'function') return { ok: false, reason: `${module} exports no testFiles function` };
    const answer: unknown = testFiles(join(workspaceRoot, projectRoot), args);
    if (!isRecord(answer) || answer.ok !== true) {
      const reason = isRecord(answer) && typeof answer.reason === 'string' ? answer.reason : 'no answer';
      return { ok: false, reason: `${module} refused ${args.join(' ')}: ${reason}` };
    }
    const files = answer.files;
    if (!Array.isArray(files) || !files.every((file): file is string => typeof file === 'string')) {
      return { ok: false, reason: `${module} answered no file list` };
    }
    return { ok: true, value: files };
  };
}

const TEST_READS_SCAN_CACHE_VERSION = 1;
const TEST_READS_SCAN_CACHE_FILE = 'test-reads-scans.json';

interface PersistedAnalysisEntry {
  readonly file: string;
  readonly hash: string;
  readonly analysis: SourceFileAnalysis;
}

const fileAnalysisMemo = new Map<string, PersistedAnalysisEntry>();
const hydratedWorkspaces = new Set<string>();

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every((item): item is string => typeof item === 'string');
}

function loadPersistedTestReadsScans(workspaceRoot: string, hashByFile: ReadonlyMap<string, string>): void {
  if (hydratedWorkspaces.has(workspaceRoot)) return;
  hydratedWorkspaces.add(workspaceRoot);
  const cachePath = join(indexDataDirectory(workspaceRoot), TEST_READS_SCAN_CACHE_FILE);
  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(cachePath, 'utf8'));
  } catch {
    return;
  }
  if (!isRecord(parsed) || parsed.version !== TEST_READS_SCAN_CACHE_VERSION || !Array.isArray(parsed.records)) {
    return;
  }
  for (const record of parsed.records) {
    if (!Array.isArray(record) || record.length !== 4) continue;
    const [file, hash, imports, tails] = record as readonly unknown[];
    if (
      typeof file !== 'string' ||
      typeof hash !== 'string' ||
      !isStringArray(imports) ||
      !isStringArray(tails) ||
      hashByFile.get(file) !== hash
    ) {
      continue;
    }
    fileAnalysisMemo.set(`${workspaceRoot}\0${file}`, {
      file,
      hash,
      analysis: { imports, literalTails: tails },
    });
  }
}

function persistTestReadsScans(workspaceRoot: string, hashByFile: ReadonlyMap<string, string>): void {
  const records: [string, string, readonly string[], readonly string[]][] = [];
  const prefix = `${workspaceRoot}\0`;
  for (const [key, entry] of fileAnalysisMemo) {
    if (!key.startsWith(prefix)) continue;
    if (hashByFile.get(entry.file) !== entry.hash) continue;
    records.push([entry.file, entry.hash, entry.analysis.imports, entry.analysis.literalTails]);
  }
  const dir = indexDataDirectory(workspaceRoot);
  const cachePath = join(dir, TEST_READS_SCAN_CACHE_FILE);
  const temporary = `${cachePath}.${process.pid}.${Date.now()}.tmp`;
  try {
    mkdirSync(dir, { recursive: true });
    writeFileSync(temporary, JSON.stringify({ version: TEST_READS_SCAN_CACHE_VERSION, records }), {
      flag: 'wx',
      mode: 0o600,
    });
    renameSync(temporary, cachePath);
  } catch {
    try {
      rmSync(temporary, { force: true });
    } catch {
      // Disposable cache; a failed write only costs a cold scan next run.
    }
  }
}

export const createNodesV2: CreateNodesV2 = [
  '**/package.json',
  async (packageJsonPaths, _options, context) => {
    const { workspaceRoot } = context;
    const manifests = new Map<string, unknown>();
    const optedInPaths: string[] = [];
    for (const path of packageJsonPaths) {
      let parsed: unknown;
      try {
        parsed = parseJson(readFileSync(join(workspaceRoot, path), 'utf8'));
      } catch {
        continue;
      }
      manifests.set(path, parsed);
      if (isRecord(parsed) && isRecord(parsed.nx) && JSON.stringify(parsed.nx).includes(TEST_READS_PREFIX)) {
        optedInPaths.push(path);
      }
    }
    if (optedInPaths.length === 0) return [];

    const fileData = await indexedFileData(workspaceRoot);
    const listed = new Set<string>();
    const hashByFile = new Map<string, string>();
    for (const { file, hash } of fileData) {
      listed.add(file);
      hashByFile.set(file, hash);
    }
    loadPersistedTestReadsScans(workspaceRoot, hashByFile);
    // Prune stale entries from the process-local content-hash memo.
    let cacheDirty = false;
    for (const [key, entry] of fileAnalysisMemo) {
      if (key.startsWith(`${workspaceRoot}\0`) && hashByFile.get(entry.file) !== entry.hash) {
        fileAnalysisMemo.delete(key);
        cacheDirty = true;
      }
    }
    const projectRoots = [...new Set(packageJsonPaths.map((path) => posix.dirname(path)))].sort(
      (a, b) => b.length - a.length,
    );
    const packages = new Map<string, WorkspacePackageExports>();
    for (const [path, manifest] of manifests) {
      if (isRecord(manifest) && typeof manifest.name === 'string' && 'exports' in manifest) {
        packages.set(manifest.name, { root: posix.dirname(path), exports: manifest.exports });
      }
    }
    const texts = new Map<string, string>();
    const analysisCache = new Map<string, SourceFileAnalysis>();
    const readText = (path: string): string => {
      let text = texts.get(path);
      if (text === undefined) {
        text = readFileSync(join(workspaceRoot, path), 'utf8');
        texts.set(path, text);
      }
      return text;
    };
    const analyze = (path: string): SourceFileAnalysis => {
      let cached = analysisCache.get(path);
      if (cached !== undefined) return cached;
      const hash = hashByFile.get(path);
      const memoKey = `${workspaceRoot}\0${path}`;
      if (hash !== undefined) {
        const memoized = fileAnalysisMemo.get(memoKey);
        if (memoized !== undefined && memoized.hash === hash) {
          analysisCache.set(path, memoized.analysis);
          return memoized.analysis;
        }
      }
      cached = analyzeSourceFile(path, readText(path));
      analysisCache.set(path, cached);
      if (hash !== undefined) {
        fileAnalysisMemo.set(memoKey, { file: path, hash, analysis: cached });
        cacheDirty = true;
      }
      return cached;
    };
    const source: TestReadSource = {
      listed,
      owner(path) {
        for (const root of projectRoots) {
          if (under(path, root)) return root;
        }
        return '.';
      },
      runImports(path) {
        return analyze(path).imports;
      },
      literalTails(path) {
        return analyze(path).literalTails;
      },
      text: readText,
      resolvePreload: (specifier) => resolveWorkspacePreload(specifier, packages, listed),
    };
    const testFilesOf = loadTestFiles(workspaceRoot);
    const results = packageJsonPaths.map((path): CreateNodesResultV2[number] => {
      const projectRoot = posix.dirname(path);
      const manifest = manifests.get(path);
      if (!optedInPaths.includes(path) || manifest === undefined) return [path, {}];
      const reads = projectTestReads(projectRoot, manifest, source, testFilesOf);
      if (!reads.ok) throw new Error(`test-reads: ${reads.reason}`);
      return [path, { projects: { [projectRoot]: { namedInputs: reads.value } } }];
    });
    if (cacheDirty) {
      persistTestReadsScans(workspaceRoot, hashByFile);
    }
    return results;
  },
];

export default { createNodesV2 };
