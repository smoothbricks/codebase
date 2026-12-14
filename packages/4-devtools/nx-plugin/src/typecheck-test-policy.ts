import { existsSync } from 'node:fs';
import { join, posix } from 'node:path';
import type { Tree } from 'nx/src/devkit-exports.js';
import { getProjects, readJson, readProjectConfiguration } from 'nx/src/devkit-exports.js';
import typia from 'typia';
import { editJsonText } from './managed-files/json-edit.js';
import { formatWithTidy, jsonFileText } from './managed-files/managed-format.js';
import type { ManagedFile } from './managed-files/tree.js';
import {
  includeGlobsFor,
  SOURCE_LISTING_GLOBS,
  type TestProgram,
  type TestProgramFault,
  testProgramFault,
  typeScriptSourcesByProject,
} from './test-program.js';
import {
  applyTestTsconfigReferences,
  collectManagedBuildRoots,
  collectWorkspaceDependencyReferencePaths,
  collectWorkspacePackagesFromDisk,
  collectWorkspacePackagesFromTree,
  diskTsconfigReader,
  evaluateTsconfigReferences,
  isCompositeTsconfig,
  projectTsconfigHasTestReference,
  TEST_DEPENDENCY_FIELDS,
  treeTsconfigReader,
  type TsconfigReader,
  type WorkspacePackageManifest,
} from './tsconfig-references-policy.js';
import { isRecord } from './type-guards.js';
import type { NxPolicyIssue } from './workspace-config-policy.js';
import { freshIndexedFiles, globIndexedFilesSync } from './workspace-index.js';

export type TestRunner = 'bun' | 'vitest';

/**
 * Detect test runners from a package.json object and optional project targets
 * (from project.json or nx config).
 */
export function detectPackageTestRunners(
  pkg: Record<string, unknown>,
  projectTargets?: Record<string, unknown>,
): ReadonlySet<TestRunner> {
  const runners = new Set<TestRunner>();

  // Check package.json scripts
  const scripts = recordProperty(pkg, 'scripts');
  if (scripts) {
    for (const command of Object.values(scripts)) {
      if (typeof command !== 'string') {
        continue;
      }
      const runner = detectTestRunnerFromCommand(command);
      if (runner) {
        runners.add(runner);
      }
    }
  }

  // Check package.json nx.targets
  const nxTargets = recordProperty(recordProperty(pkg, 'nx'), 'targets');
  if (nxTargets) {
    for (const target of Object.values(nxTargets)) {
      if (!isRecord(target)) {
        continue;
      }
      const options = recordProperty(target, 'options');
      const command = (options ? stringProperty(options, 'command') : null) ?? stringProperty(target, 'command');
      if (command) {
        const runner = detectTestRunnerFromCommand(command);
        if (runner) {
          runners.add(runner);
        }
      }
    }
  }

  // Check project.json / project config targets
  if (projectTargets) {
    for (const target of Object.values(projectTargets)) {
      if (!isRecord(target)) {
        continue;
      }
      const options = recordProperty(target, 'options');
      const command = (options ? stringProperty(options, 'command') : null) ?? stringProperty(target, 'command');
      if (command) {
        const runner = detectTestRunnerFromCommand(command);
        if (runner) {
          runners.add(runner);
        }
      }
    }
  }

  return runners;
}

/**
 * Validate tsconfig.test.json contents (in-memory object).
 * Returns policy issues found.
 */
export function checkTypecheckTestConfig(
  tsconfigTest: Record<string, unknown> | null,
  packagePath: string,
): NxPolicyIssue[] {
  if (!tsconfigTest) {
    return [];
  }
  const issues: NxPolicyIssue[] = [];
  const tsconfigTestPath = join(packagePath, 'tsconfig.test.json');
  const compilerOptions = recordProperty(tsconfigTest, 'compilerOptions');

  if (compilerOptions?.noEmit !== true) {
    issues.push({
      path: tsconfigTestPath,
      message: 'compilerOptions.noEmit must be true',
    });
  }
  if (compilerOptions?.composite === true) {
    issues.push({
      path: tsconfigTestPath,
      message:
        'must not set compilerOptions.composite = true. ' +
        'Bun test typechecking is a no-emit validation pass, not a TypeScript build-mode project.',
    });
  }
  if (compilerOptions?.declaration === true) {
    issues.push({
      path: tsconfigTestPath,
      message: 'must not set compilerOptions.declaration = true',
    });
  }
  if (compilerOptions?.declarationMap === true) {
    issues.push({
      path: tsconfigTestPath,
      message: 'must not set compilerOptions.declarationMap = true',
    });
  }
  if (compilerOptions?.outDir === 'dist-test') {
    issues.push({
      path: tsconfigTestPath,
      message: 'must not emit to dist-test',
    });
  }
  if (typeof compilerOptions?.tsBuildInfoFile === 'string' && compilerOptions.tsBuildInfoFile.includes('dist-test')) {
    issues.push({
      path: tsconfigTestPath,
      message: 'must not write tsbuildinfo under dist-test',
    });
  }

  return issues;
}

/**
 * Check if tsconfig.json has a bad reference to ./tsconfig.test.json.
 */
export function checkTsconfigTestReference(
  projectTsconfig: Record<string, unknown> | null,
  packagePath: string,
): NxPolicyIssue[] {
  if (!projectTsconfigHasTestReference(projectTsconfig)) {
    return [];
  }
  return [
    {
      path: join(packagePath, 'tsconfig.json'),
      message:
        'must not reference ./tsconfig.test.json. ' +
        'Test typechecking is run by the inferred typecheck-tests target with tsc --noEmit, not TypeScript build mode.',
    },
  ];
}

/**
 * Apply defaults to a tsconfig.test.json object (in-memory mutation).
 * Returns whether anything changed.
 */
export function applyTypecheckTestDefaults(
  tsconfigTest: Record<string, unknown>,
  options: {
    testRunners: ReadonlySet<TestRunner>;
    /** What the file extends when it names nothing. */
    testExtends: string | string[];
    libCompilerOptions?: Record<string, unknown>;
    referencePaths: string[];
    /** Workspace package roots when reconciling against the workspace (removes stale workspace lib refs). */
    packageRoot?: string;
    workspacePackageRoots?: ReadonlySet<string>;
    managedBuildRoots?: ReadonlySet<string>;
    /** Where the project's sources and tests are: the include is derived from it. */
    program: TestProgram;
    /** The file did not exist: a fresh program gets the globs of where the tests live. */
    isNew?: boolean;
  },
): boolean {
  let changed = !Object.hasOwn(tsconfigTest, 'extends');
  if (changed) tsconfigTest.extends = options.testExtends;

  const compilerOptions = getOrCreateRecord(tsconfigTest, 'compilerOptions');

  // Fill from the lib tsconfig only what the test program has NOT declared. A
  // test program that names its own `lib` is stating a fact the lib program
  // cannot know: it runs on one runtime (Bun's JSC understands
  // change-array-by-copy) while the library's output has to run on the shipping
  // floor. Overwriting it turned `toSorted` into a type error in a suite that
  // calls it every day, and it came back on every `smoo monorepo update`.
  if (options.libCompilerOptions) {
    for (const key of ['baseUrl', 'module', 'moduleResolution', 'jsx', 'lib']) {
      if (Object.hasOwn(options.libCompilerOptions, key) && !Object.hasOwn(compilerOptions, key)) {
        compilerOptions[key] = options.libCompilerOptions[key];
        changed = true;
      }
    }
  }

  changed = setBooleanProperty(compilerOptions, 'composite', false) || changed;
  changed = setBooleanProperty(compilerOptions, 'declaration', false) || changed;
  changed = setBooleanProperty(compilerOptions, 'declarationMap', false) || changed;
  changed = setBooleanProperty(compilerOptions, 'emitDeclarationOnly', false) || changed;
  changed = setBooleanProperty(compilerOptions, 'noEmit', true) || changed;

  // `types`, like `include` below, replaces what `extends` provides the
  // moment it is declared: a program inheriting workers + bun types from its
  // tsconfig.json would be left with `["bun"]` alone. Merge only into a
  // declared list or a new file.
  if (options.testRunners.has('bun') && (options.isNew || Object.hasOwn(compilerOptions, 'types'))) {
    changed = mergeStringListProperty(compilerOptions, 'types', ['bun']) || changed;
  }

  if ('outDir' in compilerOptions) {
    delete compilerOptions.outDir;
    changed = true;
  }
  if ('tsBuildInfoFile' in compilerOptions) {
    delete compilerOptions.tsBuildInfoFile;
    changed = true;
  }

  // A test program that declares no `include` inherits one from `extends`
  // (a package keeping its suites in `test/` alongside src, tooling and
  // scripts as one program). Minting `include` there REPLACES the inherited
  // set with globs that may match nothing, and a program of zero files passes
  // the gate by compiling nothing. Only a program that already declares
  // `include`, or a new file, gets globs merged in, and they come from where
  // the project's tests live (`includeGlobsFor`), not from a fixed `src/`.
  if (options.isNew || Object.hasOwn(tsconfigTest, 'include')) {
    changed =
      mergeStringListProperty(
        tsconfigTest,
        'include',
        includeGlobsFor(options.program, tsconfigTest, options.isNew === true),
      ) || changed;
  }

  if (options.packageRoot !== undefined && options.workspacePackageRoots !== undefined) {
    changed =
      applyTestTsconfigReferences(tsconfigTest, {
        packageRoot: options.packageRoot,
        desiredPaths: options.referencePaths,
        workspacePackageRoots: options.workspacePackageRoots,
        managedBuildRoots: options.managedBuildRoots,
      }) || changed;
  } else {
    for (const referencePath of options.referencePaths) {
      changed = addTsconfigReference(tsconfigTest, referencePath) || changed;
    }
  }

  return changed;
}

/**
 * Remove the ./tsconfig.test.json reference from a tsconfig.json object (in-memory mutation).
 */
export function removeTsconfigTestReference(projectTsconfig: Record<string, unknown>): void {
  if (!projectTsconfigHasTestReference(projectTsconfig)) {
    return;
  }
  const references = Array.isArray(projectTsconfig.references) ? projectTsconfig.references : [];
  projectTsconfig.references = references.filter(
    (entry) =>
      !isRecord(entry) || typeof entry.path !== 'string' || posix.normalize(entry.path) !== 'tsconfig.test.json',
  );
}

/**
 * Check all workspace packages for typecheck test and TypeScript project-reference policy compliance using an Nx Tree.
 */
export function checkTypecheckTestPolicyTree(tree: Tree): NxPolicyIssue[] {
  const issues: NxPolicyIssue[] = [];
  const reader = treeTsconfigReader(tree);
  const { packages, patterns } = collectWorkspacePackagesFromTree(tree);
  const projects = getProjects(tree);
  const sources = typeScriptSourcesByProject(
    treeSourceListing(tree),
    [...projects.values()].map((project) => project.root),
  );

  for (const [projectName, config] of projects) {
    const pkgPath = `${config.root}/package.json`;
    if (!tree.exists(pkgPath)) continue;
    if (config.root === '.' || config.root === '') continue;

    const pkg = readJson<Record<string, unknown>>(tree, pkgPath);

    // Get targets from project config (handles both package.json and project.json)
    const projectConfig = readProjectConfiguration(tree, projectName);
    const projectTargets = projectConfig.targets ?? {};

    const testRunners = detectPackageTestRunners(pkg, projectTargets);
    if (testRunners.size === 0) continue;

    // Check tsconfig.test.json exists
    const tsconfigTestPath = `${config.root}/tsconfig.test.json`;
    if (!tree.exists(tsconfigTestPath)) {
      issues.push({
        path: tsconfigTestPath,
        message: `${formatTestRunnerList(testRunners)} requires tsconfig.test.json because those runners do not typecheck test files by default`,
      });
      continue;
    }

    // Check tsconfig.test.json contents
    const tsconfigTest = readJson<Record<string, unknown>>(tree, tsconfigTestPath);
    issues.push(...checkTypecheckTestConfig(tsconfigTest, config.root));
    const fault = testProgramFault(treeProgram(tree, config.root, sources), tsconfigTest);
    if (fault !== null) {
      issues.push({ path: tsconfigTestPath, message: testProgramFaultMessage(config.root, testRunners, fault) });
    }
  }

  // Check tsconfig.lib.json, package tsconfig.json (including ./tsconfig.test.json refusal), and root tsconfig.json
  // through the single shared project-reference evaluator.
  const refEvaluation = evaluateTsconfigReferences(reader, packages, patterns);
  issues.push(...refEvaluation.issues);

  return issues;
}

/**
 * Render test typechecking and TypeScript project-reference policy from the caller's Tree. The managed generator
 * owns staging, permission checks, and flushing together with its other files.
 * `listing` is {@link treeSourceListing} of the same Tree: the caller holds it, as the render's memo is keyed on it.
 */
export function renderTypecheckTestFiles(tree: Tree, listing: readonly string[]): ManagedFile[] {
  const files: ManagedFile[] = [];
  const reader = treeTsconfigReader(tree);
  const { packages, patterns } = collectWorkspacePackagesFromTree(tree);
  const workspacePackageRoots = new Set(packages.map((pkg) => pkg.path));
  const managedBuildRoots = collectManagedBuildRoots(reader, packages);
  const packagesByName = indexWorkspacePackagesByName(packages);
  const projects = getProjects(tree);
  const sources = typeScriptSourcesByProject(
    listing,
    [...projects.values()].map((project) => project.root),
  );

  for (const [projectName, config] of projects) {
    const pkgPath = `${config.root}/package.json`;
    if (!tree.exists(pkgPath)) continue;
    if (config.root === '.' || config.root === '') continue;

    const pkg = readJson<Record<string, unknown>>(tree, pkgPath);
    const projectConfig = readProjectConfiguration(tree, projectName);
    const projectTargets = projectConfig.targets ?? {};

    const testRunners = detectPackageTestRunners(pkg, projectTargets);
    if (testRunners.size === 0) continue;

    // Apply tsconfig.test.json defaults
    const tsconfigTestPath = `${config.root}/tsconfig.test.json`;
    const isNew = !tree.exists(tsconfigTestPath);
    const tsconfigTest = isNew ? {} : readJson<Record<string, unknown>>(tree, tsconfigTestPath);

    // Read lib tsconfig for extends and compiler options
    const libTsconfigPath = `${config.root}/tsconfig.lib.json`;
    const libTsconfig = reader.readJson(libTsconfigPath);
    // The lib program's base, else the workspace tsconfig.base.json as reached
    // from this project's root: one level up from `tooling`, two from `packages/app`.
    const testExtends = tsconfigExtends(libTsconfig) ?? posix.relative(config.root, 'tsconfig.base.json');
    const libCompilerOptions = libTsconfig ? recordProperty(libTsconfig, 'compilerOptions') : null;

    // Collect reference paths using the shared composite-aware resolver
    const referencePaths = collectTestReferencePaths(reader, config.root, pkg, packagesByName);

    const program = treeProgram(tree, config.root, sources);
    applyTypecheckTestDefaults(tsconfigTest, {
      testRunners,
      testExtends,
      libCompilerOptions: libCompilerOptions ?? undefined,
      referencePaths,
      packageRoot: config.root,
      workspacePackageRoots,
      managedBuildRoots,
      program,
      isNew,
    });
    // A program that would select none of the project's tests is not written: it would typecheck
    // nothing and pass. It does not block the rest of the update either; `smoo monorepo check`
    // reports the project, and the next update writes the file once a test exists to select.
    const fault = testProgramFault(program, tsconfigTest);
    files.push(
      fault === null
        ? renderTsconfig(tree, tsconfigTestPath, tsconfigTest)
        : {
            target: tsconfigTestPath,
            content: null,
            skipReason: testProgramFaultMessage(config.root, testRunners, fault),
          },
    );
  }

  // Reconcile tsconfig.lib.json, package tsconfig.json (including removing ./tsconfig.test.json and ensuring
  // ./tsconfig.lib.json on solution configs), and root solution tsconfig.json through one shared evaluator.
  // Only changed configs are emitted so untouched files keep their exact bytes without extra formatter runs.
  const refEvaluation = evaluateTsconfigReferences(reader, packages, patterns);
  for (const update of refEvaluation.updates) {
    if (update.changed) {
      files.push(renderTsconfig(tree, update.target, update.after));
    }
  }

  return files;
}

/**
 * The bytes a tsconfig the policy touches should have. A file that does not exist is rendered whole. One that does
 * is edited where the policy changed it, so what its authors wrote beside those fields (the comments explaining why
 * a program extends what it extends) survives, and is then laid out as the commit hook would leave it. A policy that
 * changes nothing leaves the file's bytes alone.
 */
function renderTsconfig(tree: Tree, target: string, after: Record<string, unknown>): ManagedFile {
  const path = join(tree.root, target);
  const current = tree.read(target, 'utf8');
  if (current === null) return { target, content: jsonFileText(path, after) };
  let edited: string;
  try {
    edited = editJsonText(current, after);
  } catch (error) {
    throw new Error(`${target}: the policy's change could not be applied to the existing file's text`, {
      cause: error,
    });
  }
  return { target, content: edited === current ? current : formatWithTidy(path, edited) };
}

/**
 * The files a Tree's source listing reads, workspace-relative and sorted: Nx's workspace file index for the Tree's
 * root, with the Tree's pending edits over it, as devkit's own `getProjects` lists project files. The index applies
 * .gitignore and .nxignore, so the listing is what the commit holds, the same in every checkout, and never build
 * output one disk happens to carry; it is read from memory, so no directory is listed and no file probed. A path a
 * pending edit writes is listed whatever its name: the listing passes over what is neither a source nor a manifest.
 */
export function treeSourceListing(tree: Tree): string[] {
  const files = new Set(globIndexedFilesSync(tree.root, SOURCE_LISTING_GLOBS));
  for (const change of tree.listChanges()) {
    if (change.type === 'DELETE') files.delete(change.path);
    else files.add(change.path);
  }
  return [...files].sort();
}

function treeProgram(tree: Tree, projectRoot: string, sources: ReadonlyMap<string, readonly string[]>): TestProgram {
  return {
    projectRoot,
    files: sources.get(projectRoot) ?? [],
    readConfig: (path) => (tree.exists(path) ? readJson<Record<string, unknown>>(tree, path) : null),
  };
}

function diskProgram(
  reader: TsconfigReader,
  projectRoot: string,
  sources: ReadonlyMap<string, readonly string[]>,
): TestProgram {
  return {
    projectRoot,
    files: sources.get(projectRoot) ?? [],
    readConfig: (path) => reader.readJson(path),
  };
}

function testProgramFaultMessage(
  projectRoot: string,
  testRunners: ReadonlySet<TestRunner>,
  fault: TestProgramFault,
): string {
  const selection =
    fault.kind === 'no-tests'
      ? 'matches no file (the project has no test file)'
      : `matches no file of its tests (for example ${fault.tests[0]})`;
  return (
    `${projectRoot}: tsconfig.test.json ${selection}, but the project has a ${formatTestRunnerList(testRunners)} target. ` +
    'A test program that selects none of its tests typechecks nothing and still passes. ' +
    'Tests are *.test.ts and *.spec.ts files (or files under __tests__/) under src/, or in a directory its include names.'
  );
}

/**
 * Check all workspace packages for typecheck test and TypeScript project-reference policy compliance.
 *
 * Uses the same shared policy functions as `renderTypecheckTestFiles` so `smoo monorepo validate` / `check` and
 * `nx sync` / `smoo monorepo update` enforce one exact contract:
 * - For each package that uses bun test or vitest: `tsconfig.test.json` must exist, be noEmit/non-composite/clean,
 *   select at least one test file, and match the canonical test configuration and workspace references.
 * - For each package with `tsconfig.lib.json`: `references` must match its direct non-dev composite workspace deps.
 * - For each package with `tsconfig.json`: must not reference `./tsconfig.test.json`, and solution configs with a
 *   composite `tsconfig.lib.json` must reference `./tsconfig.lib.json`.
 * - For a workspace root solution `tsconfig.json`: must reference every workspace package with `tsconfig.json` and a
 *   composite `tsconfig.lib.json`.
 */
export function checkTypecheckTestPolicy(root: string): NxPolicyIssue[] {
  const issues: NxPolicyIssue[] = [];
  const reader = diskTsconfigReader(root);
  const { packages, patterns } = collectWorkspacePackagesFromDisk(root);
  const workspacePackageRoots = new Set(packages.map((pkg) => pkg.path));
  const managedBuildRoots = collectManagedBuildRoots(reader, packages);
  const packagesByName = indexWorkspacePackagesByName(packages);
  // Files as they are on disk now, through the same ignore rules as the Tree listing.
  const sources = typeScriptSourcesByProject(
    freshIndexedFiles(root, SOURCE_LISTING_GLOBS),
    packages.map((pkg) => pkg.path),
  );

  for (const workspacePkg of packages) {
    const packagePath = workspacePkg.path;
    const pkg = workspacePkg.pkg;

    const testRunners = detectPackageTestRunners(pkg);
    if (testRunners.size === 0) {
      continue;
    }

    // tsconfig.test.json must exist
    const tsconfigTestRelPath = posix.join(packagePath, 'tsconfig.test.json');
    const tsconfigTestPath = join(root, packagePath, 'tsconfig.test.json');
    if (!existsSync(tsconfigTestPath)) {
      issues.push({
        path: tsconfigTestPath,
        message: `${formatTestRunnerList(testRunners)} requires tsconfig.test.json because those runners do not typecheck test files by default`,
      });
      continue;
    }

    // The checker and updater share one normalization function. Detailed invariant
    // diagnostics win; otherwise report any subtler missing canonical field so
    // `smoo monorepo check` cannot be green immediately before update rewrites it.
    const tsconfig = reader.readJson(tsconfigTestRelPath);
    if (tsconfig) {
      const absoluteIssues = checkTypecheckTestConfig(tsconfig, join(root, packagePath));
      issues.push(...absoluteIssues);
      const program = diskProgram(reader, packagePath, sources);
      const fault = testProgramFault(program, tsconfig);
      if (fault !== null) {
        issues.push({ path: tsconfigTestPath, message: testProgramFaultMessage(packagePath, testRunners, fault) });
      }
      if (absoluteIssues.length === 0) {
        const libTsconfig = reader.readJson(posix.join(packagePath, 'tsconfig.lib.json'));
        const testExtends = tsconfigExtends(libTsconfig) ?? posix.relative(packagePath, 'tsconfig.base.json');
        const libCompilerOptions = libTsconfig ? recordProperty(libTsconfig, 'compilerOptions') : null;
        const referencePaths = collectTestReferencePaths(reader, packagePath, pkg, packagesByName);
        const normalized = structuredClone(tsconfig);
        if (
          applyTypecheckTestDefaults(normalized, {
            testRunners,
            testExtends,
            libCompilerOptions: libCompilerOptions ?? undefined,
            referencePaths,
            packageRoot: packagePath,
            workspacePackageRoots,
            managedBuildRoots,
            program,
          })
        ) {
          issues.push({
            path: tsconfigTestPath,
            message: 'must match the canonical no-emit test typecheck configuration',
          });
        }
      }
    }
  }

  const refEvaluation = evaluateTsconfigReferences(reader, packages, patterns);
  for (const issue of refEvaluation.issues) {
    issues.push({
      path: join(root, issue.path),
      message: issue.message,
    });
  }

  return issues;
}

function indexWorkspacePackagesByName(
  packages: readonly WorkspacePackageManifest[],
): Map<string, WorkspacePackageManifest> {
  const byName = new Map<string, WorkspacePackageManifest>();
  for (const pkg of packages) {
    if (pkg.name) byName.set(pkg.name, pkg);
  }
  return byName;
}

function collectTestReferencePaths(
  reader: TsconfigReader,
  packageRoot: string,
  pkg: Record<string, unknown>,
  packagesByName: ReadonlyMap<string, WorkspacePackageManifest>,
): string[] {
  const paths: string[] = [];
  // A project reference is only legal to a `composite` program (TS6306); a
  // lib tsconfig that is not composite — an application target's emit
  // program — is included by the test program's own globs instead.
  // `composite` is usually inherited from tsconfig.base.json, so the option is
  // resolved through the `extends` chain, not read off the one file.
  const libTsconfigPath = posix.join(packageRoot, 'tsconfig.lib.json');
  if (isCompositeTsconfig(reader, libTsconfigPath)) {
    paths.push('./tsconfig.lib.json');
  }
  for (const depRef of collectWorkspaceDependencyReferencePaths(
    reader,
    packageRoot,
    pkg,
    packagesByName,
    TEST_DEPENDENCY_FIELDS,
  )) {
    if (!paths.includes(depRef)) paths.push(depRef);
  }
  return paths;
}

function detectTestRunnerFromCommand(command: string): TestRunner | null {
  const trimmed = parseEnvPrefixedCommand(command).command.trim();
  if (/^bun\s+test(?:\s|$)/.test(trimmed)) {
    return 'bun';
  }
  if (/^vitest(?:\s|$)/.test(trimmed)) {
    return 'vitest';
  }
  return null;
}

function formatTestRunnerList(testRunners: ReadonlySet<TestRunner>): string {
  const labels: string[] = [];
  if (testRunners.has('bun')) {
    labels.push('bun test');
  }
  if (testRunners.has('vitest')) {
    labels.push('vitest');
  }
  return labels.join(' or ');
}

function parseEnvPrefixedCommand(command: string): { command: string; env: Record<string, string> } {
  const env: Record<string, string> = {};
  let rest = command.trimStart();
  while (true) {
    const match = /^([A-Za-z_][A-Za-z0-9_]*)=/.exec(rest);
    if (!match?.[1]) {
      return { command: rest.trim(), env };
    }
    let index = match[0].length;
    let value = '';
    const quote = rest[index];
    if (quote === '"' || quote === "'") {
      index += 1;
      const end = rest.indexOf(quote, index);
      if (end === -1) {
        return { command: command.trim(), env: {} };
      }
      value = rest.slice(index, end);
      index = end + 1;
    } else {
      const end = rest.slice(index).search(/\s/);
      const valueEnd = end === -1 ? rest.length : index + end;
      value = rest.slice(index, valueEnd);
      index = valueEnd;
    }
    if (index < rest.length && !/\s/.test(rest[index] ?? '')) {
      return { command: command.trim(), env: {} };
    }
    env[match[1]] = value;
    rest = rest.slice(index).trimStart();
  }
}

/** TypeScript 5 accepts ordered base-config arrays as well as a single base. */
function tsconfigExtends(config: Record<string, unknown> | null): string | string[] | undefined {
  return typia.assert<string | string[] | undefined>(config?.extends);
}

function stringProperty(record: Record<string, unknown>, key: string): string | null {
  const value = record[key];
  return typeof value === 'string' && value.length > 0 ? value : null;
}

function recordProperty(record: Record<string, unknown> | null, key: string): Record<string, unknown> | null {
  if (!record) return null;
  const value = record[key];
  return isRecord(value) ? value : null;
}

function getOrCreateRecord(record: Record<string, unknown>, key: string): Record<string, unknown> {
  const value = record[key];
  if (isRecord(value)) {
    return value;
  }
  const next: Record<string, unknown> = {};
  record[key] = next;
  return next;
}

function setBooleanProperty(record: Record<string, unknown>, key: string, value: boolean): boolean {
  if (record[key] === value) {
    return false;
  }
  record[key] = value;
  return true;
}

function mergeStringListProperty(record: Record<string, unknown>, key: string, values: string[]): boolean {
  const rawCurrent = record[key];
  const current = Array.isArray(rawCurrent)
    ? rawCurrent.filter((entry): entry is string => typeof entry === 'string')
    : [];
  const next = [...current];
  for (const value of values) {
    if (!next.includes(value)) {
      next.push(value);
    }
  }
  if (
    Array.isArray(rawCurrent) &&
    next.length === rawCurrent.length &&
    next.every((entry, index) => entry === rawCurrent[index])
  ) {
    return false;
  }
  record[key] = next;
  return true;
}

function addTsconfigReference(tsconfig: Record<string, unknown>, path: string): boolean {
  const current = Array.isArray(tsconfig.references)
    ? tsconfig.references.filter((entry): entry is Record<string, unknown> => isRecord(entry))
    : [];
  if (current.some((entry) => entry.path === path)) {
    return false;
  }
  tsconfig.references = [...current, { path }];
  return true;
}
