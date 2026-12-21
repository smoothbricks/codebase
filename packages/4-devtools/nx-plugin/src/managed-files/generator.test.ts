/* eslint-disable no-template-curly-in-string -- Tests assert literal credential and GitHub expressions. */
import { afterEach, describe, expect, it } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readJson, type Tree, updateJson } from 'nx/src/devkit-exports.js';
import { createTreeWithEmptyWorkspace } from 'nx/src/devkit-testing-exports.js';
import { flushChanges, FsTree } from 'nx/src/generators/tree.js';
import { type PackageJson, REACT_WORKSPACE_PACKAGES, workspaceUsesReact } from '../workspace-manifest.js';
import type { WorkspaceProjects } from './context.js';
import { generateManagedFiles } from './generator.js';
import { INLINE_LOCAL_BEGIN, INLINE_LOCAL_END, LOCAL_SECTION_MARKER } from './managed-content.js';
import * as managedFormat from './managed-format.js';
import { OXLINT_BUILT_IN_CATEGORIES, REACT_OXLINT_JS_PLUGINS } from './oxlint-config.js';
import { renderPublishWorkflowYaml } from './publish-workflow.js';
import { assertNoManagedConflicts } from './tree.js';

const repository = 'https://github.com/example/workspace.git';
const projects: WorkspaceProjects = { library: { root: 'packages/library', targets: { build: {}, test: {} } } };
const deployedProjects: WorkspaceProjects = {
  library: {
    root: 'packages/library',
    tags: ['stage-deploy-target'],
    targets: { deploy: { options: { command: 'wrangler deploy' } }, 'test-browser': {}, 'e2e-deployment': {} },
  },
};
const temporaryRoots: string[] = [];
afterEach(() => {
  for (const root of temporaryRoots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function workspace(): Tree {
  const tree = createTreeWithEmptyWorkspace({ formatter: 'none' });
  tree.write(
    'package.json',
    JSON.stringify({ name: '@example/workspace', version: '1.0.0', repository, workspaces: ['packages/*'] }),
  );
  tree.write(
    'packages/library/package.json',
    JSON.stringify({
      name: '@example/library',
      version: '1.0.0',
      repository,
      nx: { name: 'library', tags: ['npm:public'] },
    }),
  );
  tree.write('bun.lock', '{}');
  return tree;
}

async function generate(tree: Tree, graph: WorkspaceProjects = projects): Promise<void> {
  assertNoManagedConflicts(await generateManagedFiles(tree, graph, new Map()));
}

/** Every step of every job in a workflow, as its fields. */
function workflowSteps(yaml: string): Array<Map<string, unknown>> {
  const workflow: unknown = Bun.YAML.parse(yaml);
  if (typeof workflow !== 'object' || workflow === null || !('jobs' in workflow)) return [];
  const jobs = workflow.jobs;
  if (typeof jobs !== 'object' || jobs === null) return [];
  return Object.values(jobs).flatMap((job: unknown) =>
    typeof job === 'object' && job !== null && 'steps' in job && Array.isArray(job.steps)
      ? job.steps.map((step: unknown) => new Map(typeof step === 'object' && step !== null ? Object.entries(step) : []))
      : [],
  );
}

describe('managed-files generator', () => {
  it('generates workflows and packaged bootstrap assets in a virtual workspace', async () => {
    const tree = workspace();
    await generate(tree);
    expect(tree.read('.github/workflows/ci.yml', 'utf8')).toContain('name: CI');
    expect(tree.read('.github/workflows/publish.yml', 'utf8')).toContain('name: Publish');
    expect(tree.read('tooling/direnv/devenv.smoo.nix', 'utf8')).toContain('languages.rust');
    expect(tree.listChanges().find((change) => change.path === 'tooling/devenv')?.options?.mode).toBe(0o755);
  });

  it('passes the real workflow validator for both artifact providers without rule exceptions', async () => {
    for (const actionsProvider of ['github', 'forgejo'] as const) {
      const root = mkdtempSync(join(tmpdir(), 'smoo-workflow-lint-'));
      expect(Bun.spawnSync(['git', 'init', '--quiet', root]).exitCode).toBe(0);
      temporaryRoots.push(root);
      const tree = workspace();
      updateJson<PackageJson>(tree, 'package.json', (pkg) => ({
        ...pkg,
        smoo: { github: { actionsProvider } },
      }));
      flushChanges(root, tree.listChanges());
      const generated = new FsTree(root, false);
      await generate(generated, deployedProjects);
      const producer = renderPublishWorkflowYaml({
        repoName: 'example/workspace',
        actionsProvider,
        platformTargetGlobs: ['*-macos'],
        privateNpm: { scope: '@example', readTokenEnv: 'READ_TOKEN', publishTokenEnv: 'PUBLISH_TOKEN' },
        platformProducer: {
          kind: 'linux-cross',
          preflight: 'test -n "$name$delimiter$SDKROOT"',
          env: {
            name: 'first value',
            delimiter: 'second value',
            __SMOO_ENV_DELIMITER: 'former scratch name',
            SDKROOT: '${{ runner.temp }}/sdk',
            // GitHub refuses NODE_OPTIONS through GITHUB_ENV, so only a step's own env carries it, beside the others.
            NODE_OPTIONS: '--require ${{ runner.temp }}/preload.cjs --max-old-space-size=4096',
            TRUE: 'upper true identifier',
            FALSE: 'upper false identifier',
            NULL: 'upper null identifier',
            // Names generated steps also declare keep the step's own value: the validator rejects a repeated key.
            SMOO_RELEASE_PROJECTS: 'producer-chosen projects',
            PUBLISH_TOKEN: 'producer-chosen credential',
          },
        },
      });
      // The validator must judge the direct env on more than one step, not a workflow that dropped it.
      const carriers = workflowSteps(producer).filter((step) => {
        const env = step.get('env');
        return typeof env === 'object' && env !== null && 'NODE_OPTIONS' in env;
      });
      expect(carriers.length).toBeGreaterThan(1);
      generated.write('.github/workflows/producer.yml', producer);
      flushChanges(root, generated.listChanges());
      const result = Bun.spawnSync(
        [
          'jactionlint',
          '--no-online',
          '--config-file',
          '/dev/null',
          ...(actionsProvider === 'forgejo' ? ['--ignore=missing-permissions'] : []),
          '--strict-exit',
        ],
        {
          cwd: root,
          env: process.env,
        },
      );
      expect(result.stderr.toString() + result.stdout.toString()).toBe('');
      expect(result.exitCode).toBe(0);
    }
  });

  it('uses manifest edits from Tree, not the checkout that runs the tests', async () => {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'package.json', (pkg) => ({
      ...pkg,
      smoo: { github: { pushBranches: ['trunk'], runsOn: 'ubuntu-24.04' } },
    }));
    await generate(tree);
    const ci = tree.read('.github/workflows/ci.yml', 'utf8');
    expect(ci).toContain('      - trunk');
    expect(ci).toContain('    runs-on: ubuntu-24.04');
    expect(ci).not.toContain('nixos-latest');
  });

  // The package policies fail `smoo monorepo check --warn`, so the step must run where a change is
  // judged — pull requests included — while drift healing stays a default-branch concern.
  it('runs the policy check on every CI event and heals drift only from the default branch', async () => {
    const tree = workspace();
    await generate(tree);
    const steps = workflowSteps(tree.read('.github/workflows/ci.yml', 'utf8') ?? '');
    const check = steps.find((step) => step.get('id') === 'managed-drift');
    expect(check?.get('run')).toBe('smoo monorepo check --warn');
    expect(check?.has('if')).toBe(false);
    const dispatch = steps.find((step) => String(step.get('run')).includes('--workflow managed-files.yml'));
    const condition = String(dispatch?.get('if'));
    expect(condition).toContain("github.event_name == 'push'");
    expect(condition).toContain('github.event.repository.default_branch');
    expect(condition).toContain('steps.managed-drift.outputs.drifted');
  });

  it('discovers publication from workspace packages and does not publish another repository', async () => {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'packages/library/package.json', (pkg) => ({
      ...pkg,
      repository: 'https://github.com/example/other.git',
    }));
    await generate(tree);
    expect(tree.exists('.github/workflows/publish.yml')).toBe(false);
  });

  it('uses inferred graph targets rather than requiring explicit package target configuration', async () => {
    const tree = workspace();
    const path = '.github/workflows/ci.yml';
    const proof = [
      '        run: smoo github-ci nx-smart --target e2e-deployment --mode run-many --stage "${{ needs.main.outputs.deployment-stage }}" --stream-output --name "E2E Tests (Deployed Stage)" --step 4',
      `      ${INLINE_LOCAL_BEGIN}`,
      '      - run: ./verify-stage "${{ needs.main.outputs.deployment-stage }}"',
      `      ${INLINE_LOCAL_END}`,
    ].join('\n');
    const policy = [
      '        id: managed-drift',
      `        ${INLINE_LOCAL_BEGIN}`,
      '        env:',
      '          POLICY_MODE: strict',
      `        ${INLINE_LOCAL_END}`,
      '        run: smoo monorepo check --warn',
      `      ${INLINE_LOCAL_BEGIN}`,
      '      - run: ./report-drift "${{ steps.managed-drift.outputs.drifted }}"',
      `      ${INLINE_LOCAL_END}`,
    ].join('\n');
    tree.write(path, `${policy}\n${proof}\n`);
    await generate(tree, deployedProjects);
    const workflow = tree.read(path, 'utf8') ?? '';
    expect(workflow).toContain(proof);
    expect(workflow.slice(0, workflow.indexOf('  pr-validation:'))).toContain(policy);
    expect(Bun.YAML.parse(workflow)).toMatchObject({
      jobs: { 'pr-validation': { needs: 'main' }, 'e2e-deployment': { needs: 'main' } },
    });
    expect(workflow).toContain('Browser Tests');
    expect(tree.exists('.github/workflows/pr-preview-cleanup.yml')).toBe(true);
    expect(readJson<PackageJson>(tree, 'packages/library/package.json').nx?.targets).toBeUndefined();
  });

  it('preserves repository-owned Nix configuration and managed local sections', async () => {
    const tree = workspace();
    tree.write('tooling/direnv/devenv.nix', '{ ... }: { imports = [ ./devenv.smoo.nix ]; }');
    tree.write('.gitattributes', `old\n${LOCAL_SECTION_MARKER}\n*.custom merge=custom\n`);
    await generate(tree);
    expect(tree.read('tooling/direnv/devenv.nix', 'utf8')).toBe('{ ... }: { imports = [ ./devenv.smoo.nix ]; }');
    expect(tree.read('.gitattributes', 'utf8')).toEndWith(`${LOCAL_SECTION_MARKER}\n*.custom merge=custom\n`);
  });

  it('rejects an ownership conflict before callers may flush the Tree', async () => {
    const tree = workspace();
    tree.write('.gitattributes', ['removed anchor', INLINE_LOCAL_BEGIN, 'local', INLINE_LOCAL_END].join('\n'));
    await expect(generate(tree)).rejects.toThrow('before writing');
  });

  it('does not resolve configured secrets or interpolate their values into generated files', async () => {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'package.json', (pkg) => ({
      ...pkg,
      smoo: {
        secrets: { TEST_KEY: { command: ['sh', '-c', 'exit 99'] } },
        privateNpm: { scope: '@private', readTokenEnv: 'TEST_KEY' },
      },
    }));
    await generate(tree);
    expect(tree.read('.github/workflows/ci.yml', 'utf8')).not.toContain('TEST_KEY');
    expect(tree.read('.github/workflows/ci.yml', 'utf8')).not.toContain('exit 99');
  });

  it('uses committed registry configuration from Tree when a private package is actually consumed', async () => {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'package.json', (pkg) => ({
      ...pkg,
      dependencies: { '@private/library': '1.0.0' },
      smoo: { privateNpm: { scope: '@private' } },
    }));
    tree.write(
      '.npmrc',
      '@private:registry=https://registry.example.net/npm/\n//registry.example.net/npm/:_authToken=${PRIVATE_READ}\n',
    );
    await generate(tree);
    expect(tree.read('.github/workflows/ci.yml', 'utf8')).toContain('PRIVATE_READ: ${{ secrets.PRIVATE_READ }}');
    expect(tree.read('.github/workflows/ci.yml', 'utf8')).not.toContain('PRIVATE_WRITE');
  });

  it('stages nothing on a fresh Tree after applying the first generation', async () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-generator-'));
    temporaryRoots.push(root);
    // Both passes must resolve the same consumer formatter configuration.
    // A /virtual first pass and a real second pass disagree when TMPDIR is
    // inside a workspace with inherited Prettier settings.
    flushChanges(root, workspace().listChanges());
    const first = new FsTree(root, false);
    const initialResults = await generateManagedFiles(first, projects, new Map());
    assertNoManagedConflicts(initialResults);
    const initialTargets = initialResults.map((result) => result.target).sort();
    expect(initialTargets).toContain('tooling/devenv');
    flushChanges(root, first.listChanges());
    const second = new FsTree(root, false);
    const results = await generateManagedFiles(second, projects);
    assertNoManagedConflicts(results);
    expect(results.map((result) => result.target).sort()).toEqual(initialTargets);
    expect(second.listChanges()).toEqual([]);
    expect(results.every((result) => result.action === 'unchanged' || result.action === 'skipped')).toBe(true);
    expect(readFileSync(join(root, 'tooling/devenv'), 'utf8')).toBe(first.read('tooling/devenv', 'utf8') ?? '');
  });

  /** The workspace with a Bun-tested library holding one test, so the typecheck policy renders its program. */
  function testedWorkspace(): Tree {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'packages/library/package.json', (pkg) => ({
      ...pkg,
      scripts: { test: 'bun test' },
    }));
    tree.write('packages/library/src/answer.test.ts', 'export {};\n');
    return tree;
  }

  class DirectoryListingAuditTree implements Tree {
    readonly listedDirectories: string[] = [];

    constructor(private readonly inner: Tree) {}

    get root(): string {
      return this.inner.root;
    }

    read(filePath: string): Buffer | null;
    read(filePath: string, encoding: BufferEncoding): string | null;
    read(filePath: string, encoding?: BufferEncoding): Buffer | string | null {
      return encoding === undefined ? this.inner.read(filePath) : this.inner.read(filePath, encoding);
    }

    write(filePath: string, content: Buffer | string, options?: Parameters<Tree['write']>[2]): void {
      this.inner.write(filePath, content, options);
    }

    exists(filePath: string): boolean {
      return this.inner.exists(filePath);
    }

    delete(filePath: string): void {
      this.inner.delete(filePath);
    }

    rename(from: string, to: string): void {
      this.inner.rename(from, to);
    }

    isFile(filePath: string): boolean {
      return this.inner.isFile(filePath);
    }

    children(dirPath: string): string[] {
      this.listedDirectories.push(dirPath);
      return this.inner.children(dirPath);
    }

    listChanges(): ReturnType<Tree['listChanges']> {
      return this.inner.listChanges();
    }

    changePermissions(filePath: string, mode: number): void {
      this.inner.changePermissions(filePath, mode);
    }
  }

  it("finds a project's tests in Nx's file index, listing no directory", async () => {
    const auditedTree = new DirectoryListingAuditTree(testedWorkspace());
    await generate(auditedTree);
    expect(auditedTree.listedDirectories).toEqual([]);
    expect(auditedTree.read('packages/library/tsconfig.test.json', 'utf8')).toContain('src/**/*.test.ts');
  });

  it('renders again only when one of its inputs changed', async () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-generator-memo-'));
    temporaryRoots.push(root);
    flushChanges(root, testedWorkspace().listChanges());
    let formatInvocations = 0;
    const countingFormatter: typeof managedFormat.formatManagedContent = async (workspaceRoot, target, content) => {
      formatInvocations++;
      return managedFormat.formatManagedContent(workspaceRoot, target, content);
    };

    const pass = async (): Promise<number> => {
      const tree = new FsTree(root, false);
      const before = formatInvocations;
      assertNoManagedConflicts(await generateManagedFiles(tree, projects, new Map(), countingFormatter));
      flushChanges(root, tree.listChanges());
      return formatInvocations - before;
    };

    // The first pass writes the files the second reads as they now are: both render.
    expect(await pass()).toBeGreaterThan(0);
    expect(await pass()).toBeGreaterThan(0);
    // Nothing it reads changed: no render, and still nothing to stage.
    expect(await pass()).toBe(0);
    const unchanged = new FsTree(root, false);
    assertNoManagedConflicts(await generateManagedFiles(unchanged, projects, new Map(), countingFormatter));
    expect(unchanged.listChanges()).toEqual([]);
    // An input it read changed on disk: it renders again, and restores what the policy owns.
    const program = join(root, 'packages/library/tsconfig.test.json');
    writeFileSync(program, readFileSync(program, 'utf8').replace('"noEmit": true', '"noEmit": false'));
    expect(await pass()).toBeGreaterThan(0);
    expect(readFileSync(program, 'utf8')).toContain('"noEmit": true');
  });
  it('omits managed patches/nx@24.1.1.patch when smoo.taskRunner is external', async () => {
    const tree = workspace();
    updateJson<PackageJson>(tree, 'package.json', (pkg) => ({
      ...pkg,
      smoo: { ...pkg.smoo, taskRunner: 'external' },
    }));

    await generate(tree);

    expect(tree.exists('patches/nx@24.1.1.patch')).toBe(false);
    expect(tree.exists('patches/ttsc@0.40.1.patch')).toBe(false);
    expect(tree.exists('.envrc')).toBe(true);
  });

  it('detects React workspaces across root and member dependency sections', () => {
    expect(workspaceUsesReact({ name: 'root' }, [{ name: 'lib', dependencies: { typescript: '^6.0.0' } }])).toBe(false);
    for (const reactPkg of REACT_WORKSPACE_PACKAGES) {
      expect(workspaceUsesReact({ dependencies: { [reactPkg]: '^1.0.0' } }, [])).toBe(true);
      expect(workspaceUsesReact({}, [{ devDependencies: { [reactPkg]: '^1.0.0' } }])).toBe(true);
      expect(workspaceUsesReact({}, [{ peerDependencies: { [reactPkg]: '>=18.0.0' } }])).toBe(true);
      expect(workspaceUsesReact({}, [{ optionalDependencies: { [reactPkg]: '^1.0.0' } }])).toBe(true);
    }
  });

  it('emits managed .oxlintrc.json only for React workspaces and disables built-in categories alongside ESLint or bun lint', async () => {
    const nonReact = workspace();
    await generate(nonReact);
    expect(nonReact.exists('.oxlintrc.json')).toBe(false);

    const reactStandalone = workspace();
    updateJson<PackageJson>(reactStandalone, 'packages/library/package.json', (pkg) => ({
      ...pkg,
      peerDependencies: { react: '>=19.0.0' },
    }));
    await generate(reactStandalone);
    expect(reactStandalone.exists('.oxlintrc.json')).toBe(true);
    const standaloneParsed = readJson<{
      categories?: Record<string, string>;
      jsPlugins?: string[];
      rules?: Record<string, string>;
    }>(reactStandalone, '.oxlintrc.json');
    expect(standaloneParsed.categories).toBeUndefined();
    expect(standaloneParsed.jsPlugins).toEqual([...REACT_OXLINT_JS_PLUGINS]);
    expect(standaloneParsed.rules?.['react-doctor/no-derived-state-effect']).toBe('error');
    expect(standaloneParsed.rules?.['react-you-might-not-need-an-effect/no-derived-state']).toBe('error');

    const reactWithEslint = workspace();
    reactWithEslint.write('eslint.config.mjs', 'export default [];\n');
    updateJson<PackageJson>(reactWithEslint, 'packages/library/package.json', (pkg) => ({
      ...pkg,
      dependencies: { next: '^15.0.0' },
    }));
    await generate(reactWithEslint);
    const eslintParsed = readJson<{ categories?: Record<string, string> }>(reactWithEslint, '.oxlintrc.json');
    for (const category of OXLINT_BUILT_IN_CATEGORIES) {
      expect(eslintParsed.categories?.[category]).toBe('off');
    }

    const reactWithBunLint = workspace();
    reactWithBunLint.write('bunfig.toml', '[lint]\nrules = {}\n');
    updateJson<PackageJson>(reactWithBunLint, 'package.json', (pkg) => ({
      ...pkg,
      devDependencies: { expo: '^57.0.0' },
    }));
    await generate(reactWithBunLint);
    const bunLintParsed = readJson<{ categories?: Record<string, string> }>(reactWithBunLint, '.oxlintrc.json');
    for (const category of OXLINT_BUILT_IN_CATEGORIES) {
      expect(bunLintParsed.categories?.[category]).toBe('off');
    }
  });
});
