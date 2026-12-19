import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { $ } from 'bun';
import { decode } from '../lib/run.js';
import type { ProjectTargets } from '../nx/index.js';
import {
  expandNxTargetDependencyRuns,
  expandNxTargetRuns,
  githubCiCollectMacosVerify,
  githubCiMacosVerifyNeeded,
  githubCiNxDeploy,
  githubCiNxRunArrived,
  githubCiNxRunMany,
  type GithubCiNxRunManyDependencies,
  githubCiPushManagedFiles,
  githubCiRestoreReleaseState,
  githubCommitStatusesWritable,
  githubStepUrlForJobs,
  isMacosVerifyGlobalPath,
  nxRunManyArgs,
  nxRunManyBatchArgs,
  nxSmartArgs,
  postGithubStatus,
  previewUrlsForStage,
  publishGithubDeployment,
  readGitHeadSha,
  resolveDeploymentStage,
  selectStageDeployProjects,
} from './index.js';
import {
  applyCollectedOutputs,
  assertCollectedOutputsApplied,
  type CollectedOutputsManifest,
  collectNxOutputs,
  resolveDeclaredOutput,
} from './outputs.js';

const SOURCE_SHA = 'a'.repeat(40);
const OTHER_SHA = 'b'.repeat(40);

const projects: ProjectTargets[] = [
  { project: 'api', root: 'packages/api', targets: ['build', 'test'] },
  { project: 'desktop', root: 'packages/desktop', targets: ['build-macos', 'package-macos', 'test'] },
  { project: 'mobile', root: 'packages/mobile', targets: ['build-ios'] },
];

describe('GitHub commit status permissions', () => {
  it('skips only positively identified fork pull requests', () => {
    const pullRequestEnvironment = {
      GITHUB_EVENT_NAME: 'pull_request',
      GITHUB_REPOSITORY: 'owner/repo',
    };

    expect(
      githubCommitStatusesWritable(pullRequestEnvironment, {
        pull_request: { head: { repo: { full_name: 'fork/repo' } } },
      }),
    ).toBe(false);
    expect(
      githubCommitStatusesWritable(pullRequestEnvironment, {
        pull_request: { head: { repo: { full_name: 'owner/repo' } } },
      }),
    ).toBe(true);
    expect(githubCommitStatusesWritable(pullRequestEnvironment, undefined)).toBe(true);
    expect(
      githubCommitStatusesWritable({ GITHUB_EVENT_NAME: 'push', GITHUB_REPOSITORY: 'owner/repo' }, undefined),
    ).toBe(true);
  });
});

describe('GitHub Actions step links', () => {
  const runUrl = 'https://github.com/smoothbricks/codebase/actions/runs/34967722056';

  it('links the running job on this runner, independently of workflow keys and display names', () => {
    const runner = 'bread-main-s6wltmlyvjgk';
    const jobUrl = `${runUrl}/job/104376095985`;
    const jobs = [
      { name: runner, runner_name: 'another-runner', status: 'in_progress', html_url: `${runUrl}/job/1` },
      { name: 'Validate', runner_name: runner, status: 'completed', html_url: `${runUrl}/job/2` },
      { name: 'Validate', runner_name: runner, status: 'in_progress', html_url: jobUrl },
    ];

    expect(githubStepUrlForJobs(jobs, runner, '8')).toBe(`${jobUrl}#step:8:1`);
    expect(githubStepUrlForJobs(jobs, runner, '')).toBe(jobUrl);
  });

  it('does not select another runner or a finished job when the current job is absent', () => {
    expect(
      githubStepUrlForJobs(
        [{ name: 'Validate', runner_name: 'another-runner', status: 'in_progress', html_url: `${runUrl}/job/1` }],
        'current-runner',
        '8',
      ),
    ).toBeNull();
  });
  it('posts the commit status without a link, and goes on, when the jobs API lists no running job for this runner', async () => {
    // SB CI run 41121957615 died before building: its runner was in no job of the run's listing, and the missing link
    // failed the status post, which failed the whole Nx run.
    const posted: unknown[] = [];
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      async fetch(request) {
        const url = new URL(request.url);
        if (request.method === 'GET' && url.pathname === '/repos/o/r/actions/runs/7/attempts/1/jobs') {
          return Response.json({
            jobs: [
              { name: 'Validate', runner_name: 'another-runner', status: 'in_progress', html_url: `${runUrl}/job/1` },
            ],
          });
        }
        if (request.method === 'POST' && url.pathname === '/repos/o/r/statuses/abc') {
          posted.push(await request.json());
          return Response.json({});
        }
        return new Response('', { status: 404 });
      },
    });
    try {
      const origin = `http://127.0.0.1:${server.port}`;
      await postGithubStatus('build', 'pending', 'Running build...', '8', {
        GITHUB_SERVER_URL: origin,
        GITHUB_API_URL: origin,
        GITHUB_REPOSITORY: 'o/r',
        GITHUB_SHA: 'abc',
        GITHUB_RUN_ID: '7',
        RUNNER_NAME: 'bread-main-dom1t8xtw6tj',
        GITHUB_TOKEN: 'token',
      });
      expect(posted).toEqual([{ state: 'pending', context: 'build', description: 'Running build...' }]);
    } finally {
      await server.stop(true);
    }
  });
});

describe('GitHub CI Nx target expansion', () => {
  it('groups an exact target with only projects that own it', () => {
    const expanded = expandNxTargetRuns(projects, { targets: 'test' });

    expect(expanded.unmatchedGlobs).toEqual([]);
    expect(expanded.runs.map((run) => [run.target, run.projects.map((project) => project.project)])).toEqual([
      ['test', ['api', 'desktop']],
    ]);
    expect(expanded.runs.map((run) => nxRunManyArgs(run))).toEqual([
      ['run-many', '-t', 'test', '--projects=api,desktop', '--parallel=100%'],
    ]);
  });

  it('expands target globs across heterogeneous projects', () => {
    const expanded = expandNxTargetRuns(projects, { targets: '*-macos,*-ios' });

    expect(expanded.unmatchedGlobs).toEqual([]);
    expect(expanded.runs.map((run) => [run.target, run.projects.map((project) => project.project)])).toEqual([
      ['build-macos', ['desktop']],
      ['package-macos', ['desktop']],
      ['build-ios', ['mobile']],
    ]);
    expect(nxRunManyBatchArgs(expanded.runs)).toEqual([
      'run-many',
      '-t',
      'build-macos,package-macos,build-ios',
      '--projects=desktop,mobile',
      '--parallel=100%',
    ]);
  });

  it('selects test owners from target globs and fails if any selected project lacks test', () => {
    const platformProjects = projects.map((project) =>
      project.project === 'mobile' ? { ...project, targets: [...project.targets, 'test'] } : project,
    );
    const expanded = expandNxTargetRuns(platformProjects, {
      targets: 'test',
      projectsWithTargets: '*-macos,*-ios',
    });

    expect(expanded.runs.map((run) => [run.target, run.projects.map((project) => project.project)])).toEqual([
      ['test', ['desktop', 'mobile']],
    ]);
    const [testRun] = expanded.runs;
    if (!testRun) {
      throw new Error('Expected a test target run.');
    }
    expect(nxRunManyArgs(testRun)).toEqual(['run-many', '-t', 'test', '--projects=desktop,mobile', '--parallel=100%']);
    expect(() => expandNxTargetRuns(projects, { targets: 'test', projectsWithTargets: '*-macos,*-ios' })).toThrow(
      'Nx target test is missing for project(s) selected by --projects-with-targets *-macos,*-ios: mobile.',
    );
  });

  it('reports a zero-match glob as an empty run set', () => {
    expect(expandNxTargetRuns(projects, { targets: '*-windows' })).toEqual({
      runs: [],
      unmatchedGlobs: ['*-windows'],
    });
  });

  it('passes an unknown exact target to Nx so Nx retains failure behavior', () => {
    const expanded = expandNxTargetRuns(projects, { targets: 'missing', projects: 'api' });

    expect(expanded.unmatchedGlobs).toEqual([]);
    expect(expanded.runs.map((run) => nxRunManyArgs(run))).toEqual([
      ['run-many', '-t', 'missing', '--projects=api', '--parallel=100%'],
    ]);
  });

  it('scopes glob candidates to selected projects and rejects empty project selections', () => {
    expect(expandNxTargetRuns(projects, { targets: '*-macos', projects: 'api' })).toEqual({
      runs: [],
      unmatchedGlobs: ['*-macos'],
    });
    expect(() => expandNxTargetRuns(projects, { targets: 'test', projects: 'missing-*' })).toThrow(
      'No Nx projects matched',
    );
    expect(expandNxTargetRuns([], { targets: 'missing' })).toEqual({ runs: [], unmatchedGlobs: [] });
    expect(expandNxTargetRuns(projects, { targets: '*-macos', projects: '', allowEmptyProjects: true })).toEqual({
      runs: [],
      unmatchedGlobs: ['*-macos'],
    });
    expect(() => nxRunManyArgs({ target: 'test', projects: [] })).toThrow('have no selected projects');
  });

  it('expands same-project target dependencies in dependency-first order exactly once', () => {
    const project: ProjectTargets = {
      project: 'native',
      root: 'packages/native',
      targets: ['build', 'compile-js', 'package-js'],
      targetDependencies: new Map([
        ['build', ['compile-*', 'compile-js']],
        ['compile-js', ['package-js', '^build']],
      ]),
      targetOutputs: new Map([
        ['build', ['{projectRoot}/dist/']],
        ['compile-js', ['{projectRoot}/dist/**/*.bin']],
        ['package-js', ['{projectRoot}/dist/**/*.tar']],
      ]),
    };

    expect(
      expandNxTargetDependencyRuns([{ target: 'build', projects: [project] }]).map(
        (run) => `${run.projects.map((owner) => owner.project).join(',')}:${run.target}`,
      ),
    ).toEqual(['native:package-js', 'native:compile-js', 'native:build']);
  });

  it('adds optional stage and streaming before the generic target skip tag only to nx-smart', () => {
    expect(nxSmartArgs('e2e-deployment', 'run-many', undefined, 'pr123', true)).toEqual([
      'run-many',
      '-t',
      'e2e-deployment',
      '--stage=pr123',
      '--outputStyle=stream-without-prefixes',
      '--exclude=tag:ci:skip:e2e-deployment',
      '--parallel=100%',
    ]);
    expect(nxRunManyArgs({ target: 'test', projects: projects.slice(0, 1) })).not.toContain(
      '--exclude=tag:ci:skip:test',
    );
  });
});

describe('collected Nx outputs', () => {
  it('derives artifact provenance from the checked-out HEAD', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-output-head-'));
    try {
      await $`git init -q`.cwd(root).quiet();
      await writeFile(join(root, 'artifact-source.txt'), 'release candidate');
      await $`git add artifact-source.txt`.cwd(root).quiet();
      await $`git -c user.name=Test -c user.email=test@example.com commit -q -m initial`.cwd(root).quiet();
      const expected = decode((await $`git rev-parse HEAD`.cwd(root).quiet()).stdout).trim();

      expect(await readGitHeadSha(root)).toBe(expected);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('collects an empty artifact when selected projects have no matching target', async () => {
    await withNxRunManyFixture(async ({ root, artifact, nx, runs }) => {
      const expanded = await githubCiNxRunMany(
        root,
        { targets: '*-linux', projects: 'app', collectOutputs: artifact },
        nx,
      );
      expect(expanded.runs).toEqual([]);
      expect(runs).toEqual([]);

      const sourceSha = await readGitHeadSha(root);
      expect(JSON.parse(await readFile(join(artifact, 'manifest.json'), 'utf8'))).toEqual({
        version: 4,
        sourceSha,
        packageVersions: {},
        files: [],
      });
    });
  });

  it('records the declared source sha when the collecting job commits after checkout', async () => {
    await withNxRunManyFixture(async ({ root, artifact, nx }) => {
      const dispatchSha = await readGitHeadSha(root);
      // Every release-candidate job commits its version bump before building, so
      // HEAD stops naming the commit the publishing job validates against. Matrix
      // producers commit once per leg, so ambient HEAD cannot be that identity.
      await writeFile(join(root, 'bumped.txt'), 'version bump');
      await $`git add bumped.txt`.cwd(root).quiet();
      await $`git -c user.name=Test -c user.email=test@example.com commit -q -m bump`.cwd(root).quiet();
      expect(await readGitHeadSha(root)).not.toBe(dispatchSha);

      await githubCiNxRunMany(
        root,
        { targets: '*-linux', projects: 'app', collectOutputs: artifact, collectOutputsSourceSha: dispatchSha },
        nx,
      );

      expect(JSON.parse(await readFile(join(artifact, 'manifest.json'), 'utf8'))).toEqual({
        version: 4,
        sourceSha: dispatchSha,
        packageVersions: {},
        files: [],
      });
    });
  });

  it('runs test for projects selected by platform target ownership', async () => {
    await withNxRunManyFixture(async ({ root, nx, runs }) => {
      const expanded = await githubCiNxRunMany(root, { targets: 'test', projectsWithTargets: '*-macos,*-ios' }, nx);

      // `lib` has a test but no platform target, and the platform target that selected `app` does not run.
      expect(expanded.runs.map((run) => run.projects.map((project) => project.project))).toEqual([['app']]);
      expect(runs).toEqual([['run-many', '-t', 'test', '--projects=app', '--parallel=100%']]);
    });
  });

  it('runs arrived-artifact consumers alone, excluding the dependencies that built their artifacts', async () => {
    await withNxRunManyFixture(async ({ root, nx, runs }) => {
      // Selected by glob, as CI selects the slice runners of a cross-built test archive.
      const expanded = await githubCiNxRunArrived(root, { targets: 'build-*' }, nx);

      expect(expanded.runs.map((run) => run.target)).toEqual(['build-macos']);
      expect(runs).toEqual([
        ['run-many', '-t', 'build-macos', '--projects=app', '--parallel=100%', '--exclude-task-dependencies'],
      ]);
    });
  });

  it('applies an empty manifest after artifact transport omits its empty workspace directory', async () => {
    await withOutputFixture(async ({ root, artifact }) => {
      const manifest = await collectNxOutputs(root, artifact, [], SOURCE_SHA);

      expect(manifest).toEqual({ version: 4, sourceSha: SOURCE_SHA, packageVersions: {}, files: [] });
      await rm(join(artifact, 'workspace'), { recursive: true });
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [])).resolves.toBeUndefined();
    });
  });

  it('accepts only workspace outputs that still match their collected artifacts', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      outputProject.targets = ['build'];
      outputProject.targetOutputs = new Map([['build', ['{projectRoot}/dist/']]]);
      await mkdir(join(root, 'packages/app/dist'), { recursive: true });
      const outputPath = join(root, 'packages/app/dist/index.js');
      await writeFile(outputPath, 'verified output');
      await collectNxOutputs(root, artifact, [{ target: 'build', projects: [outputProject] }], SOURCE_SHA);

      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).resolves.toBeUndefined();
      await writeFile(outputPath, 'stale output');
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).rejects.toThrow(
        'Size mismatch for applied output packages/app/dist/index.js',
      );

      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).resolves.toBeUndefined();
      await rm(join(root, 'packages/app/dist'), { recursive: true });
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).rejects.toThrow(
        'Applied output file is missing: packages/app/dist/index.js',
      );
    });
  });

  it('refuses independently bumped platform versions before applying or packing their bytes', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      const packagePath = join(root, 'packages/app/package.json');
      const manifest = {
        name: '@fixture/app',
        version: '1.0.0',
        nx: { name: 'app', tags: ['npm:private'] },
      };
      await writeFile(packagePath, JSON.stringify(manifest));
      const outputPath = join(root, 'packages/app/dist/native.bin');
      await writeFile(outputPath, 'platform bytes');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);

      await writeFile(packagePath, JSON.stringify({ ...manifest, version: '1.0.1' }));
      await writeFile(outputPath, 'publisher bytes');
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        /Package version mismatch/,
      );
      expect(await readFile(outputPath, 'utf8')).toBe('publisher bytes');
      await writeFile(outputPath, 'platform bytes');
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).rejects.toThrow(
        /Package version mismatch/,
      );

      await writeFile(packagePath, JSON.stringify(manifest));
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).resolves.toBeUndefined();
    });
  });

  it('refuses a missing platform leg before changing publisher outputs', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      const outputPath = join(root, 'packages/app/dist/native.bin');
      await writeFile(outputPath, 'platform bytes');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);
      await writeFile(outputPath, 'publisher bytes');

      await expect(
        applyCollectedOutputs(root, [artifact, join(temp, 'missing-leg')], SOURCE_SHA, [outputProject]),
      ).rejects.toThrow();
      expect(await readFile(outputPath, 'utf8')).toBe('publisher bytes');
    });
  });

  it('collects aggregate same-project dependency outputs once with dependency ownership', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      outputProject.targets = ['build', 'compile-js', 'package-js'];
      outputProject.targetDependencies = new Map([
        ['build', ['compile-js']],
        ['compile-js', ['package-js']],
      ]);
      outputProject.targetOutputs = new Map([
        ['build', ['{projectRoot}/dist/']],
        ['compile-js', ['{projectRoot}/dist/**/*.bin']],
        ['package-js', ['{projectRoot}/dist/package/**/*.tar']],
      ]);
      await mkdir(join(root, 'packages/app/dist/package'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'linux binary');
      await writeFile(join(root, 'packages/app/dist/package/release.tar'), 'linux package');

      const runs = expandNxTargetDependencyRuns([{ target: 'build', projects: [outputProject] }]);
      const manifest = await collectNxOutputs(root, artifact, runs, SOURCE_SHA);

      expect(manifest.files.map((file) => `${file.project}:${file.target}:${file.path}`)).toEqual([
        'app:package-js:packages/app/dist/package/release.tar',
        'app:compile-js:packages/app/dist/result.bin',
      ]);
    });
  });

  it('leaves platform dependency outputs to the step that selects the platform target', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      outputProject.targets = ['build', 'cli-x64-linux', 'napi-arm64-macos'];
      outputProject.targetDependencies = new Map([['build', ['cli-x64-linux', 'napi-arm64-macos']]]);
      outputProject.targetOutputs = new Map([
        ['build', ['{projectRoot}/dist/ts/**/*.js']],
        ['cli-x64-linux', ['{projectRoot}/dist/bin/linux-x64-gnu/']],
        ['napi-arm64-macos', ['{projectRoot}/dist/native/darwin-arm64/']],
      ]);
      await mkdir(join(root, 'packages/app/dist/bin/linux-x64-gnu'), { recursive: true });
      await mkdir(join(root, 'packages/app/dist/native/darwin-arm64'), { recursive: true });
      await mkdir(join(root, 'packages/app/dist/ts'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/ts/index.js'), 'javascript');
      await writeFile(join(root, 'packages/app/dist/bin/linux-x64-gnu/app'), 'linux binary');
      await writeFile(join(root, 'packages/app/dist/native/darwin-arm64/app.node'), 'macos binding');

      const buildRuns = expandNxTargetDependencyRuns([{ target: 'build', projects: [outputProject] }]);
      expect(buildRuns.map((run) => run.target)).toEqual(['build']);
      const manifest = await collectNxOutputs(root, artifact, buildRuns, SOURCE_SHA);
      expect(manifest.files.map((file) => file.path)).toEqual(['packages/app/dist/ts/index.js']);

      expect(
        expandNxTargetDependencyRuns([{ target: 'cli-x64-linux', projects: [outputProject] }]).map((run) => run.target),
      ).toEqual(['cli-x64-linux']);
    });
  });

  it('collects brace-expanded TypeScript outputs without accepting unresolved Nx placeholders', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      const declaredOutput = '{projectRoot}/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}';
      outputProject.targetOutputs = new Map([['build-macos', [declaredOutput]]]);
      await writeFile(join(root, 'packages/app/dist/index.js'), 'javascript');
      await writeFile(join(root, 'packages/app/dist/index.d.ts'), 'declaration');
      await writeFile(join(root, 'packages/app/dist/index.d.ts.map'), 'source map');
      await writeFile(join(root, 'packages/app/dist/index.css'), 'not declared');

      const manifest = await collectNxOutputs(
        root,
        artifact,
        [{ target: 'build-macos', projects: [outputProject] }],
        SOURCE_SHA,
      );

      expect(resolveDeclaredOutput(declaredOutput, outputProject, 'build-macos', undefined)).toEqual({
        ok: true,
        value: 'packages/app/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}',
      });
      expect(manifest.files.map((file) => file.path)).toEqual([
        'packages/app/dist/index.d.ts',
        'packages/app/dist/index.d.ts.map',
        'packages/app/dist/index.js',
      ]);
      expect(resolveDeclaredOutput('{options.outputPath}', outputProject, 'build-macos', undefined)).toMatchObject({
        ok: false,
        reason: expect.stringContaining('Unsupported Nx output placeholder'),
      });
    });
  });

  it('collects the tree of the configuration the run built and refuses a tree another configuration built', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      outputProject.targetOutputs = new Map([['build-macos', ['{projectRoot}/{options.outputDir}/']]]);
      outputProject.targetOptions = new Map([['build-macos', { outputDir: '.cache/bin/darwin' }]]);
      outputProject.targetConfigurations = new Map([['build-macos', { production: { outputDir: 'dist/bin/darwin' } }]]);
      const runs = [{ target: 'build-macos', projects: [outputProject] }];
      await mkdir(join(root, 'packages/app/.cache/bin/darwin'), { recursive: true });
      await writeFile(join(root, 'packages/app/.cache/bin/darwin/app'), 'development build');

      // A production run declares the production tree, which a development build leaves empty.
      await expect(collectNxOutputs(root, artifact, runs, SOURCE_SHA, 'production')).rejects.toThrow(
        'Declared output packages/app/dist/bin/darwin/ for app:build-macos is missing.',
      );

      await mkdir(join(root, 'packages/app/dist/bin/darwin'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/bin/darwin/app'), 'production build');
      const development = await collectNxOutputs(root, join(temp, 'artifact-development'), runs, SOURCE_SHA);
      expect(development.files.map((file) => [file.output, file.path])).toEqual([
        ['packages/app/.cache/bin/darwin/', 'packages/app/.cache/bin/darwin/app'],
      ]);
      const production = await collectNxOutputs(root, artifact, runs, SOURCE_SHA, 'production');
      expect(production.files.map((file) => [file.output, file.path])).toEqual([
        ['packages/app/dist/bin/darwin/', 'packages/app/dist/bin/darwin/app'],
      ]);

      await rm(join(root, 'packages/app/dist'), { recursive: true });
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);
      expect(await readFile(join(root, 'packages/app/dist/bin/darwin/app'), 'utf8')).toBe('production build');
    });
  });

  it('collects the outputs of the configuration an nx-run-many run builds', async () => {
    await withNxRunManyFixture(async ({ root, artifact, nx, runs }) => {
      const app: ProjectTargets = {
        project: 'app',
        root: 'packages/app',
        targets: ['build-macos'],
        targetOutputs: new Map([['build-macos', ['{projectRoot}/{options.outputDir}/']]]),
        targetOptions: new Map([['build-macos', { outputDir: '.cache/bin/darwin' }]]),
        targetConfigurations: new Map([
          [
            'build-macos',
            {
              production: { outputDir: 'dist/bin/darwin' },
              preview: { outputDir: '.cache/preview/bin/darwin' },
            },
          ],
        ]),
      };
      await mkdir(join(root, 'packages/app/dist/bin/darwin'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/bin/darwin/app'), 'production build');
      await mkdir(join(root, 'packages/app/.cache/preview/bin/darwin'), { recursive: true });
      await writeFile(join(root, 'packages/app/.cache/preview/bin/darwin/app'), 'preview build');

      await githubCiNxRunMany(
        root,
        { targets: 'build-macos', projects: 'app', configuration: 'preview', collectOutputs: artifact },
        { ...nx, readProjectTargets: async () => [app] },
      );

      expect(runs).toEqual([
        ['run-many', '-t', 'build-macos', '--projects=app', '--configuration=preview', '--parallel=100%'],
      ]);
      expect(JSON.parse(await readFile(join(artifact, 'manifest.json'), 'utf8'))).toMatchObject({
        files: [
          { output: 'packages/app/.cache/preview/bin/darwin/', path: 'packages/app/.cache/preview/bin/darwin/app' },
        ],
      });
    });
  });

  it('rejects overlapping outputs from unrelated targets', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      outputProject.targets = ['first-linux', 'second-linux'];
      outputProject.targetOutputs = new Map([
        ['first-linux', ['{projectRoot}/dist/**/*.bin']],
        ['second-linux', ['{projectRoot}/dist/**/*.bin']],
      ]);
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'collision');

      await expect(
        collectNxOutputs(
          root,
          artifact,
          [
            { target: 'first-linux', projects: [outputProject] },
            { target: 'second-linux', projects: [outputProject] },
          ],
          SOURCE_SHA,
        ),
      ).rejects.toThrow('Output collision');
    });
  });

  // The publish workflow collects `build` in one step and the platform targets
  // in another, so a target whose declared output tree swallows a sibling's
  // tree only collides once the two artifacts meet at apply time. Neither
  // collect can see the other, so this refusal is the only thing standing
  // between two producers of one path and a silently overwritten binary.
  it('rejects one path claimed by two targets collected into separate trees', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      outputProject.targets = ['aggregate-linux', 'binary-linux'];
      outputProject.targetOutputs = new Map([
        ['aggregate-linux', ['{projectRoot}/dist/']],
        ['binary-linux', ['{projectRoot}/dist/bin/']],
      ]);
      await mkdir(join(root, 'packages/app/dist/bin'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/bin/app'), 'one binary, two claimants');

      const platformArtifact = join(temp, 'artifact-platform');
      await collectNxOutputs(root, artifact, [{ target: 'aggregate-linux', projects: [outputProject] }], SOURCE_SHA);
      await collectNxOutputs(
        root,
        platformArtifact,
        [{ target: 'binary-linux', projects: [outputProject] }],
        SOURCE_SHA,
      );

      await expect(
        applyCollectedOutputs(root, [artifact, platformArtifact], SOURCE_SHA, [outputProject]),
      ).rejects.toThrow('Output collision across collected trees');
    });
  });

  it('collects declared files and applies a verified overlay', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      const source = join(root, 'packages/app/dist/result.bin');
      await writeFile(source, 'native artifact');

      const manifest = await collectNxOutputs(
        root,
        artifact,
        [{ target: 'build-macos', projects: [outputProject] }],
        SOURCE_SHA,
      );
      expect(manifest).toMatchObject({
        version: 4,
        sourceSha: SOURCE_SHA,
        files: [
          {
            project: 'app',
            target: 'build-macos',
            output: 'packages/app/dist/**/*.bin',
            path: 'packages/app/dist/result.bin',
            size: 15,
          },
        ],
      });
      expect(await readFile(join(artifact, 'workspace/packages/app/dist/result.bin'), 'utf8')).toBe('native artifact');

      await rm(join(root, 'packages/app/dist'), { recursive: true, force: true });
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);
      expect(await readFile(source, 'utf8')).toBe('native artifact');
    });
  });

  it('records output modes and restores them after artifact transport', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      const source = join(root, 'packages/app/dist/result.bin');
      await writeFile(source, 'native artifact');
      await chmod(source, 0o751);

      const manifest = await collectNxOutputs(
        root,
        artifact,
        [{ target: 'build-macos', projects: [outputProject] }],
        SOURCE_SHA,
      );
      expect(manifest.files).toEqual([expect.objectContaining({ path: 'packages/app/dist/result.bin', mode: 0o751 })]);

      const staged = join(artifact, 'workspace/packages/app/dist/result.bin');
      await chmod(staged, 0o644);
      await rm(join(root, 'packages/app/dist'), { recursive: true, force: true });
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);

      expect((await stat(source)).mode & 0o7777).toBe(0o751);
    });
  });

  it('rejects v1, v2 and v3 collected manifests', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'native artifact');
      const manifest = await collectNxOutputs(
        root,
        artifact,
        [{ target: 'build-macos', projects: [outputProject] }],
        SOURCE_SHA,
      );

      for (const version of [1, 2, 3]) {
        await writeFile(join(artifact, 'manifest.json'), `${JSON.stringify({ ...manifest, version })}\n`);
        await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
          'Invalid collected output manifest',
        );
      }
    });
  });

  it('preserves an earlier platform tree when a later overlay uses a broader glob', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      outputProject.targets = ['build', 'build-macos'];
      outputProject.targetOutputs = new Map([
        ['build', ['{projectRoot}/dist/']],
        ['build-macos', ['{projectRoot}/dist/native/darwin-arm64/']],
      ]);

      const darwinDir = join(root, 'packages/app/dist/native/darwin-arm64');
      await mkdir(darwinDir, { recursive: true });
      const darwinFile = join(darwinDir, 'app.node');
      await writeFile(darwinFile, 'darwin native');
      const macosArtifact = join(temp, 'artifact-macos');
      await collectNxOutputs(root, macosArtifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);

      await rm(join(root, 'packages/app/dist/native'), { recursive: true, force: true });
      await mkdir(join(root, 'packages/app/dist/ts'), { recursive: true });
      await writeFile(join(root, 'packages/app/dist/ts/index.js'), 'javascript');
      await collectNxOutputs(root, artifact, [{ target: 'build', projects: [outputProject] }], SOURCE_SHA);

      await applyCollectedOutputs(root, [macosArtifact], SOURCE_SHA, [outputProject]);
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);

      expect(await readFile(darwinFile, 'utf8')).toBe('darwin native');
      expect(await readFile(join(root, 'packages/app/dist/ts/index.js'), 'utf8')).toBe('javascript');
      await expect(assertCollectedOutputsApplied(root, [artifact, macosArtifact], ['app'])).resolves.toBeUndefined();
    });
  });

  it('refuses a leftover native-tree file at the prebuilt pack gate', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'native artifact');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);
      await applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject]);

      await writeFile(join(root, 'packages/app/dist/stale.bin'), 'host native tree');
      await expect(assertCollectedOutputsApplied(root, [artifact], ['app'])).rejects.toThrow(
        'Undeclared workspace output file at merge boundary',
      );
    });
  });

  it('rejects missing, escaping, and symlinked declared outputs', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      await expect(
        collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA),
      ).rejects.toThrow('is missing');

      outputProject.targetOutputs = new Map([['build-macos', ['../outside']]]);
      await expect(
        collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA),
      ).rejects.toThrow('escapes the workspace');

      const outside = join(temp, 'outside-output');
      await mkdir(join(outside, 'dist'), { recursive: true });
      await writeFile(join(outside, 'dist/result.bin'), 'outside');
      await rm(join(root, 'packages/app'), { recursive: true, force: true });
      await symlink(outside, join(root, 'packages/app'), 'dir');
      outputProject.targetOutputs = new Map([['build-macos', ['{projectRoot}/dist/**/*.bin']]]);
      await expect(
        collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA),
      ).rejects.toThrow('symbolic link');
    });
  });

  it('rejects checksum corruption, source mismatches, and undeclared staged files', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'native artifact');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);

      await expect(applyCollectedOutputs(root, [artifact], OTHER_SHA, [outputProject])).rejects.toThrow(
        'Source SHA mismatch',
      );

      const staged = join(artifact, 'workspace/packages/app/dist/result.bin');
      await writeFile(staged, 'corrupt artifact');
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(/mismatch/);

      await writeFile(staged, 'native artifact');
      await writeFile(join(artifact, 'workspace/undeclared.txt'), 'extra');
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'Undeclared staged output',
      );
    });
  });

  it('rejects path injection, exact-shape violations, and collisions before overlaying', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'native artifact');
      const manifest = await collectNxOutputs(
        root,
        artifact,
        [{ target: 'build-macos', projects: [outputProject] }],
        SOURCE_SHA,
      );

      const malicious: CollectedOutputsManifest = {
        ...manifest,
        files: manifest.files.map((file, index) => (index === 0 ? { ...file, path: '../escape.bin' } : file)),
      };
      await writeFile(join(artifact, 'manifest.json'), `${JSON.stringify(malicious)}\n`);
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'escapes the workspace',
      );

      await writeFile(join(artifact, 'manifest.json'), `${JSON.stringify({ ...manifest, unexpected: true })}\n`);
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'Invalid collected output manifest',
      );

      await writeFile(
        join(artifact, 'manifest.json'),
        JSON.stringify({
          ...manifest,
          files: manifest.files.map((file) => ({ ...file, configuration: 'production' })),
        }),
      );
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'Invalid collected output manifest',
      );
      await writeFile(
        join(artifact, 'manifest.json'),
        `${JSON.stringify({
          ...manifest,
          files: manifest.files.map((file) => ({ ...file, output: '{workspaceRoot}/**/*' })),
        })}\n`,
      );
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'is not declared by Nx target',
      );

      await writeFile(
        join(artifact, 'manifest.json'),
        `${JSON.stringify({
          ...manifest,
          files: manifest.files.map((file) => ({ ...file, project: 'unknown-project' })),
        })}\n`,
      );
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'unknown Nx project',
      );

      await writeFile(
        join(artifact, 'manifest.json'),
        `${JSON.stringify({
          ...manifest,
          files: manifest.files.map((file) => ({ ...file, target: '*-macos' })),
        })}\n`,
      );
      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'must be an exact Nx name',
      );

      await writeFile(join(artifact, 'manifest.json'), `${JSON.stringify(manifest)}\n`);
      const secondArtifact = join(temp, 'artifact-two');
      await mkdir(secondArtifact, { recursive: true });
      await Bun.write(join(secondArtifact, 'manifest.json'), JSON.stringify(manifest));
      await mkdir(join(secondArtifact, 'workspace/packages/app/dist'), { recursive: true });
      await Bun.write(join(secondArtifact, 'workspace/packages/app/dist/result.bin'), 'native artifact');
      await expect(
        applyCollectedOutputs(root, [artifact, secondArtifact], SOURCE_SHA, [outputProject]),
      ).rejects.toThrow('Output collision across collected trees');
    });
  });

  it('rejects non-hex source SHAs', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject }) => {
      await expect(
        collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], 'not-a-git-sha'),
      ).rejects.toThrow('40- or 64-character hexadecimal Git SHA');
      await expect(applyCollectedOutputs(root, [artifact], 'not-a-git-sha', [outputProject])).rejects.toThrow(
        '40- or 64-character hexadecimal Git SHA',
      );
    });
  });

  it('rejects symlinks in destination ancestors and destination files', async () => {
    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      await writeFile(join(root, 'packages/app/dist/result.bin'), 'native artifact');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);

      const outside = join(temp, 'outside');
      await mkdir(outside);
      await rm(join(root, 'packages/app'), { recursive: true, force: true });
      await symlink(outside, join(root, 'packages/app'), 'dir');

      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'symbolic link',
      );
      expect(await Bun.file(join(outside, 'dist/result.bin')).exists()).toBe(false);
    });

    await withOutputFixture(async ({ root, artifact, outputProject, temp }) => {
      const output = join(root, 'packages/app/dist/result.bin');
      await writeFile(output, 'native artifact');
      await collectNxOutputs(root, artifact, [{ target: 'build-macos', projects: [outputProject] }], SOURCE_SHA);

      const outside = join(temp, 'outside.bin');
      await writeFile(outside, 'must remain unchanged');
      await rm(output);
      await symlink(outside, output, 'file');

      await expect(applyCollectedOutputs(root, [artifact], SOURCE_SHA, [outputProject])).rejects.toThrow(
        'symbolic link',
      );
      expect(await readFile(outside, 'utf8')).toBe('must remain unchanged');
    });
  });
});

async function withOutputFixture(
  run: (fixture: { root: string; artifact: string; outputProject: ProjectTargets; temp: string }) => Promise<void>,
): Promise<void> {
  const temp = await mkdtemp(join(tmpdir(), 'smoo-platform-output-'));
  const root = join(temp, 'repo');
  const artifact = join(temp, 'artifact');
  const outputProject: ProjectTargets = {
    project: 'app',
    root: 'packages/app',
    targets: ['build-macos'],
    targetOutputs: new Map([['build-macos', ['{projectRoot}/dist/**/*.bin']]]),
  };
  try {
    await mkdir(join(root, 'packages/app/dist'), { recursive: true });
    await run({ root, artifact, outputProject, temp });
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}

/**
 * A committed checkout, the project graph `githubCiNxRunMany` reads, and every
 * `nx` argument list it hands to `runNx`.
 */
async function withNxRunManyFixture(
  run: (fixture: {
    root: string;
    artifact: string;
    nx: GithubCiNxRunManyDependencies;
    runs: string[][];
  }) => Promise<void>,
): Promise<void> {
  const temp = await mkdtemp(join(tmpdir(), 'smoo-run-many-'));
  const root = join(temp, 'repo');
  const artifact = join(temp, 'artifact');
  const projects: ProjectTargets[] = [
    { project: 'app', root: 'packages/app', targets: ['build-macos', 'test'] },
    { project: 'lib', root: 'packages/lib', targets: ['test'] },
  ];
  const runs: string[][] = [];
  const nx: GithubCiNxRunManyDependencies = {
    readProjectTargets: async () => projects,
    runNx: async (args) => {
      runs.push(args);
    },
  };
  try {
    await mkdir(root, { recursive: true });
    await writeFile(join(root, 'readme.md'), 'fixture\n');
    await $`git init --quiet`.cwd(root);
    await $`git add .`.cwd(root).quiet();
    await $`git -c user.name=Test -c user.email=test@example.com commit --quiet -m fixture`.cwd(root);

    await run({ root, artifact, nx, runs });
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}

describe('event-aware stage deployment', () => {
  it('resolves same-repository PR, configured push, release, and explicit production stages', () => {
    expect(
      resolveDeploymentStage(
        undefined,
        { GITHUB_EVENT_NAME: 'pull_request' },
        {
          action: 'synchronize',
          repository: { full_name: 'owner/repo' },
          pull_request: { number: 123, head: { repo: { full_name: 'owner/repo' } } },
        },
        'trunk',
      ),
    ).toBe('pr123');
    expect(
      resolveDeploymentStage(undefined, { GITHUB_EVENT_NAME: 'push', GITHUB_REF_NAME: 'trunk' }, undefined, 'trunk'),
    ).toBe('staging');
    expect(resolveDeploymentStage(undefined, { GITHUB_EVENT_NAME: 'release' }, undefined, 'trunk')).toBe('production');
    expect(resolveDeploymentStage('production', {}, undefined, 'trunk')).toBe('production');
    expect(() =>
      resolveDeploymentStage(
        undefined,
        { GITHUB_EVENT_NAME: 'pull_request' },
        {
          action: 'opened',
          repository: { full_name: 'owner/repo' },
          pull_request: { number: 123, head: { repo: { full_name: 'fork/repo' } } },
        },
        'trunk',
      ),
    ).toThrow(/same-repository/);
  });

  it('selects tagged stage projects plus staging-only infrastructure, and never an untagged one', async () => {
    const definitions: Record<string, unknown> = {
      // A private wrangler project the plugin gave a deploy target and nobody tagged: deployable
      // by hand, invisible to CI. Reading the command instead deployed whatever held a wrangler
      // manifest, including a published library that ships one to document a binding.
      app: {
        targets: {
          deploy: { executor: '@smoothbricks/nx-plugin:wrangler-deploy' },
        },
      },
      'app-backend': {
        tags: ['stage-deploy-target'],
        targets: { deploy: { command: 'bun scripts/deploy-backend.ts --stage={args.stage}' } },
      },
      'e2e-mail-capture': {
        tags: ['staging-deploy-target'],
        targets: { deploy: { options: { command: 'bun scripts/deploy.ts --stage={args.stage}' } } },
      },
      'oauth-redirect': {
        tags: ['permanent-deploy-target'],
        targets: { deploy: { options: { command: 'wrangler deploy --config wrangler.toml' } } },
      },
      website: {
        tags: ['stage-deploy-target'],
        targets: { deploy: { options: { command: 'bun scripts/deploy-website.ts' } } },
      },
    };
    const candidates = Object.keys(definitions);
    const loadProject = async (project: string) => definitions[project];

    await expect(selectStageDeployProjects(candidates, 'staging', undefined, loadProject)).resolves.toEqual([
      'app-backend',
      'e2e-mail-capture',
      'website',
    ]);
    await expect(selectStageDeployProjects(candidates, 'pr123', undefined, loadProject)).resolves.toEqual([
      'app-backend',
      'website',
    ]);
    await expect(selectStageDeployProjects(candidates, 'production', undefined, loadProject)).resolves.toEqual([
      'app-backend',
      'website',
    ]);
  });

  it('publishes GitHub deployment JSON through a real stdin process seam', async () => {
    const calls: Array<{ args: string[]; input: unknown }> = [];
    await publishGithubDeployment(
      'pr123',
      'https://app.pr123.example.test',
      { GITHUB_REPOSITORY: 'owner/repo', GITHUB_SHA: 'abc123' },
      {
        run: async (args, input) => {
          calls.push({ args, input: JSON.parse(input) });
          return {
            exitCode: 0,
            stdout: calls.length === 1 ? JSON.stringify({ id: 42 }) : '',
            stderr: '',
          };
        },
      },
    );

    expect(calls).toEqual([
      {
        args: [
          'api',
          '--method',
          'POST',
          '-H',
          'Accept: application/vnd.github+json',
          '/repos/owner/repo/deployments',
          '--input',
          '-',
        ],
        input: {
          ref: 'abc123',
          environment: 'pr123',
          auto_merge: false,
          required_contexts: [],
          transient_environment: true,
          production_environment: false,
        },
      },
      {
        args: [
          'api',
          '--method',
          'POST',
          '-H',
          'Accept: application/vnd.github+json',
          '/repos/owner/repo/deployments/42/statuses',
          '--input',
          '-',
        ],
        input: {
          state: 'success',
          environment: 'pr123',
          environment_url: 'https://app.pr123.example.test',
          auto_inactive: false,
        },
      },
    ]);
  });

  it('deploys app/backend, publishes PR metadata, and emits the resolved stage', async () => {
    const nxCalls: string[][] = [];
    const listCalls: Array<[string, string, string | undefined]> = [];
    const summaries: string[] = [];
    const deployments: Array<[string, string]> = [];
    const outputs: string[] = [];

    await githubCiNxDeploy(
      '/repo',
      { mode: 'run-many', name: 'Deploy Stage' },
      {
        processEnv: {
          GITHUB_EVENT_NAME: 'pull_request',
          GITHUB_STEP_SUMMARY: '/summary',
          GITHUB_OUTPUT: '/output',
        },
        github: { previewUrls: ['https://app.{stage}.example.com', 'https://site.{stage}.example.com'] },
        setStatus: async () => {},
        eventPayload: {
          action: 'opened',
          repository: { full_name: 'owner/repo' },
          pull_request: { number: 123, head: { repo: { full_name: 'owner/repo' } } },
        },
        listProjects: async (_root, mode, stage, selectTag) => {
          listCalls.push([mode, stage, selectTag]);
          return ['app', 'app-backend'];
        },
        runNx: async (args) => {
          nxCalls.push(args);
          return 0;
        },
        appendSummary: async (_path, content) => {
          summaries.push(content);
        },
        appendOutput: async (_path, content) => {
          outputs.push(content);
        },
        publishDeployment: async (stage, url) => {
          deployments.push([stage, url]);
        },
      },
    );

    expect(listCalls).toEqual([['run-many', 'pr123', undefined]]);
    expect(nxCalls).toHaveLength(1);
    expect(nxCalls[0]).toContain('--projects=app,app-backend');
    expect(nxCalls[0]).toContain('--exclude=tag:permanent-deploy-target,tag:staging-deploy-target');
    expect(nxCalls[0]).toContain('--stage=pr123');
    expect(nxCalls[0]).not.toContain('e2e-deployment');
    // Every configured surface is listed; the first one is what GitHub links from the PR.
    expect(summaries).toEqual([
      '## pr123 deployment\n\n- [https://app.pr123.example.com](https://app.pr123.example.com)\n- [https://site.pr123.example.com](https://site.pr123.example.com)\n',
    ]);
    expect(deployments).toEqual([['pr123', 'https://app.pr123.example.com']]);
    expect(outputs).toEqual(['stage=pr123\n']);
  });

  it('emits no stage when no deploy project exists', async () => {
    const outputs: string[] = [];
    const statuses: string[] = [];

    await githubCiNxDeploy(
      '/repo',
      { stage: 'staging' },
      {
        processEnv: { GITHUB_OUTPUT: '/output' },
        listProjects: async () => [],
        appendOutput: async (_path, content) => {
          outputs.push(content);
        },
        setStatus: async (status) => {
          statuses.push(status);
        },
      },
    );

    expect(outputs).toEqual([]);
    expect(statuses).toEqual(['pending', 'success']);
  });

  it('emits no stage after deployment or output failure', async () => {
    const deploymentOutputs: string[] = [];
    const deploymentStatuses: string[] = [];
    await expect(
      githubCiNxDeploy(
        '/repo',
        { stage: 'staging' },
        {
          processEnv: { GITHUB_OUTPUT: '/output' },
          listProjects: async () => ['app'],
          runNx: async () => 1,
          appendOutput: async (_path, content) => {
            deploymentOutputs.push(content);
          },
          setStatus: async (status) => {
            deploymentStatuses.push(status);
          },
        },
      ),
    ).rejects.toThrow(/failed with exit code 1/);
    expect(deploymentOutputs).toEqual([]);
    expect(deploymentStatuses).toEqual(['pending', 'failure']);

    const outputStatuses: string[] = [];
    await expect(
      githubCiNxDeploy(
        '/repo',
        { stage: 'staging' },
        {
          processEnv: { GITHUB_OUTPUT: '/output' },
          listProjects: async () => ['app'],
          runNx: async () => 0,
          appendOutput: async () => {
            throw new Error('output unavailable');
          },
          setStatus: async (status) => {
            outputStatuses.push(status);
          },
        },
      ),
    ).rejects.toThrow('output unavailable');
    expect(outputStatuses).toEqual(['pending', 'failure']);
  });

  it('passes --select-tag through to the project selection of the production deploy', async () => {
    const listCalls: Array<[string, string, string | undefined]> = [];
    const nxCalls: string[][] = [];

    await githubCiNxDeploy(
      '/repo',
      { stage: 'production', selectTag: 'production-push-deploy-target' },
      {
        processEnv: {},
        setStatus: async () => {},
        listProjects: async (_root, mode, stage, selectTag) => {
          listCalls.push([mode, stage, selectTag]);
          return ['website'];
        },
        runNx: async (args) => {
          nxCalls.push(args);
          return 0;
        },
      },
    );

    expect(listCalls).toEqual([['run-many', 'production', 'production-push-deploy-target']]);
    expect(nxCalls).toHaveLength(1);
    expect(nxCalls[0]).toContain('--projects=website');
    expect(nxCalls[0]).toContain('--stage=production');
  });

  it('refuses a bad preview template before deploying, so the commit status is never left pending', async () => {
    const statuses: string[] = [];
    let listed = 0;
    let deployed = 0;

    await expect(
      githubCiNxDeploy(
        '/repo',
        { mode: 'run-many' },
        {
          processEnv: { GITHUB_EVENT_NAME: 'pull_request' },
          github: { previewUrls: ['https://app.staging.example.com'] },
          eventPayload: {
            action: 'opened',
            repository: { full_name: 'owner/repo' },
            pull_request: { number: 7, head: { repo: { full_name: 'owner/repo' } } },
          },
          setStatus: async (status) => {
            statuses.push(status);
          },
          listProjects: async () => {
            listed += 1;
            return ['app'];
          },
          runNx: async () => {
            deployed += 1;
            return 0;
          },
        },
      ),
    ).rejects.toThrow('preview URL template "https://app.staging.example.com" must contain {stage}');
    expect(statuses).toEqual([]);
    expect(listed).toBe(1);
    expect(deployed).toBe(0);
  });

  it('refuses a pull-request deploy without previewUrls before any status mutation', async () => {
    const statuses: string[] = [];
    let deployed = 0;

    await expect(
      githubCiNxDeploy(
        '/repo',
        { mode: 'run-many' },
        {
          processEnv: { GITHUB_EVENT_NAME: 'pull_request' },
          github: {},
          eventPayload: {
            action: 'opened',
            repository: { full_name: 'owner/repo' },
            pull_request: { number: 7, head: { repo: { full_name: 'owner/repo' } } },
          },
          setStatus: async (status) => {
            statuses.push(status);
          },
          listProjects: async () => ['app'],
          runNx: async () => {
            deployed += 1;
            return 0;
          },
        },
      ),
    ).rejects.toThrow('smoo.github.previewUrls is not configured');
    expect(statuses).toEqual([]);
    expect(deployed).toBe(0);
  });

  it('skips a pull-request stage with no deploy projects without requiring previewUrls', async () => {
    const statuses: string[] = [];

    await githubCiNxDeploy(
      '/repo',
      { mode: 'run-many' },
      {
        processEnv: { GITHUB_EVENT_NAME: 'pull_request' },
        github: {},
        eventPayload: {
          action: 'opened',
          repository: { full_name: 'owner/repo' },
          pull_request: { number: 7, head: { repo: { full_name: 'owner/repo' } } },
        },
        setStatus: async (status) => {
          statuses.push(status);
        },
        listProjects: async () => [],
      },
    );

    expect(statuses).toEqual(['pending', 'success']);
  });

  it('deploys the whole selection in one run-many, leaving the order to the graph', async () => {
    const nxCalls: string[][] = [];
    await githubCiNxDeploy(
      '/repo',
      { stage: 'staging' },
      {
        processEnv: {},
        setStatus: async () => {},
        listProjects: async () => ['app-backend', 'website'],
        runNx: async (args) => {
          nxCalls.push(args);
          return 0;
        },
      },
    );
    expect(nxCalls.map((args) => args.find((arg) => arg.startsWith('--projects=')))).toEqual([
      '--projects=app-backend,website',
    ]);
    expect(nxCalls[0]).toContain('--stage=staging');
    // Only a production deploy ships; staging deploys the dev build.
    expect(nxCalls[0]?.some((arg) => arg.startsWith('--configuration='))).toBe(false);
  });

  it('publishes nothing when the deploy fails', async () => {
    const statuses: string[] = [];
    const summaries: string[] = [];
    const deployments: Array<[string, string]> = [];
    const outputs: string[] = [];
    await expect(
      githubCiNxDeploy(
        '/repo',
        { mode: 'run-many' },
        {
          processEnv: { GITHUB_EVENT_NAME: 'pull_request', GITHUB_OUTPUT: '/output', GITHUB_STEP_SUMMARY: '/summary' },
          github: { previewUrls: ['https://app.{stage}.example.com'] },
          eventPayload: {
            action: 'opened',
            repository: { full_name: 'owner/repo' },
            pull_request: { number: 12, head: { repo: { full_name: 'owner/repo' } } },
          },
          setStatus: async (status) => {
            statuses.push(status);
          },
          listProjects: async () => ['app-backend', 'website'],
          runNx: async () => 1,
          appendSummary: async (_path, content) => {
            summaries.push(content);
          },
          appendOutput: async (_path, content) => {
            outputs.push(content);
          },
          publishDeployment: async (stage, url) => {
            deployments.push([stage, url]);
          },
        },
      ),
    ).rejects.toThrow(/--projects=app-backend,website .*failed with exit code 1/);
    expect(statuses).toEqual(['pending', 'failure']);
    expect(outputs).toEqual([]);
    expect(summaries).toEqual([]);
    expect(deployments).toEqual([]);
  });

  it('verifies and deploys the whole selection with one run-many each', async () => {
    const nxCalls: string[][] = [];
    await githubCiNxDeploy(
      '/repo',
      { stage: 'production', verify: true },
      {
        processEnv: {},
        setStatus: async () => {},
        listProjects: async () => ['app-backend', 'website'],
        runNx: async (args) => {
          nxCalls.push(args);
          return 0;
        },
      },
    );
    expect(nxCalls.map((args) => `${args[2]} ${args[3]}`)).toEqual([
      'build --projects=app-backend,website',
      'lint --projects=app-backend,website',
      'test --projects=app-backend,website',
      'deploy --projects=app-backend,website',
    ]);
    // Production ships what it builds: build and deploy run the release
    // configuration, while lint and test check the dev build.
    expect(nxCalls.map((args) => args.find((arg) => arg.startsWith('--configuration=')) ?? null)).toEqual([
      '--configuration=production',
      null,
      null,
      '--configuration=production',
    ]);
  });
});

describe('resolveDeploymentStage with a configured push branch', () => {
  it('maps a push to the configured branch to staging', () => {
    expect(
      resolveDeploymentStage(undefined, { GITHUB_EVENT_NAME: 'push', GITHUB_REF_NAME: 'trunk' }, undefined, 'trunk'),
    ).toBe('staging');
  });

  it('does not map a push to another branch', () => {
    expect(() =>
      resolveDeploymentStage(undefined, { GITHUB_EVENT_NAME: 'push', GITHUB_REF_NAME: 'main' }, undefined, 'trunk'),
    ).toThrow(/Cannot resolve/);
  });
});

describe('selectStageDeployProjects with a required tag', () => {
  const definitions: Record<string, unknown> = {
    app: { targets: { deploy: { executor: '@smoothbricks/nx-plugin:wrangler-deploy' } } },
    website: {
      tags: ['stage-deploy-target', 'production-push-deploy-target'],
      targets: { deploy: { command: 'bun ../../tooling/deploy-website.ts --stage={args.stage}' } },
    },
  };
  const loadProject = async (project: string) => definitions[project];

  it('keeps only projects carrying the tag, on top of the stage rules', async () => {
    await expect(
      selectStageDeployProjects(Object.keys(definitions), 'production', 'production-push-deploy-target', loadProject),
    ).resolves.toEqual(['website']);
  });

  it('selects only the tagged project on every stage, required tag or not', async () => {
    await expect(selectStageDeployProjects(Object.keys(definitions), 'pr12', undefined, loadProject)).resolves.toEqual([
      'website',
    ]);
  });
});

describe('previewUrlsForStage', () => {
  it('fills the stage into each template', () => {
    expect(previewUrlsForStage(['https://app.{stage}.example.com', 'https://site.{stage}.example.com'], 'pr9')).toEqual(
      ['https://app.pr9.example.com', 'https://site.pr9.example.com'],
    );
  });

  it('refuses to invent a preview hostname when previewUrls is not configured', () => {
    expect(() => previewUrlsForStage(undefined, 'pr9')).toThrow('smoo.github.previewUrls is not configured');
    expect(() => previewUrlsForStage([], 'pr9')).toThrow('smoo.github.previewUrls is not configured');
  });

  it('refuses a template without {stage}, which would publish one URL for every pull request', () => {
    expect(() => previewUrlsForStage(['https://app.staging.example.com'], 'pr9')).toThrow(
      'preview URL template "https://app.staging.example.com" must contain {stage}',
    );
  });
});

describe('githubCiCollectMacosVerify', () => {
  it('collects build, arm64 macOS production targets, and optional cross/go test targets into subdirectories', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'smoo-collect-macos-'));
    try {
      const seen: Array<{ args: string[]; root: string }> = [];
      const projects = [
        {
          project: 'app',
          root: 'packages/app',
          targets: [
            'build',
            'cli-arm64-macos',
            'cargo-cross-test-archive-aarch64-apple-darwin',
            'go-cross-test-build-aarch64-apple-darwin',
          ],
          targetOutputs: new Map([
            ['build', []],
            ['cli-arm64-macos', []],
            ['cargo-cross-test-archive-aarch64-apple-darwin', []],
            ['go-cross-test-build-aarch64-apple-darwin', []],
          ]),
        },
      ];
      // Initialize a tiny git repo so readGitHeadSha succeeds when collectOutputs writes manifests.
      expect(Bun.spawnSync(['git', 'init'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.name', 'Test'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.email', 'test@example.com'], { cwd: dir }).exitCode).toBe(0);
      writeFileSync(join(dir, 'README.md'), 'hi\n');
      expect(Bun.spawnSync(['git', 'add', 'README.md'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'commit', '-m', 'init'], { cwd: dir }).exitCode).toBe(0);

      const outDir = join(dir, 'out');
      await githubCiCollectMacosVerify(
        dir,
        {
          outDir,
          crossTests: 'cargo-cross-test-archive-aarch64-apple-darwin',
          goTests: 'go-cross-test-build-aarch64-apple-darwin',
        },
        {
          readProjectTargets: async () => projects,
          runNx: async (args, root) => {
            seen.push({ args, root });
          },
        },
      );

      expect(seen.map((entry) => entry.args)).toEqual([
        ['run-many', '-t', 'build', '--projects=app', '--parallel=100%'],
        ['run-many', '-t', 'cli-arm64-macos', '--projects=app', '--configuration=production', '--parallel=100%'],
        ['run-many', '-t', 'cargo-cross-test-archive-aarch64-apple-darwin', '--projects=app', '--parallel=100%'],
        ['run-many', '-t', 'go-cross-test-build-aarch64-apple-darwin', '--projects=app', '--parallel=100%'],
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('githubCiRestoreReleaseState', () => {
  it('verifies release-head and restores a bundled commit and rejects a mismatched SHA', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'smoo-restore-release-'));
    try {
      const repo = join(dir, 'repo');
      const stateDir = join(dir, 'state');
      mkdirSync(repo, { recursive: true });
      mkdirSync(stateDir, { recursive: true });
      expect(Bun.spawnSync(['git', 'init'], { cwd: repo }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.name', 'Test'], { cwd: repo }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.email', 'test@example.com'], { cwd: repo }).exitCode).toBe(0);
      writeFileSync(join(repo, 'a.txt'), 'v1\n');
      expect(Bun.spawnSync(['git', 'add', 'a.txt'], { cwd: repo }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'commit', '-m', 'v1'], { cwd: repo }).exitCode).toBe(0);
      const baseSha = Bun.spawnSync(['git', 'rev-parse', 'HEAD'], { cwd: repo }).stdout.toString().trim();

      writeFileSync(join(repo, 'a.txt'), 'v2\n');
      expect(Bun.spawnSync(['git', 'add', 'a.txt'], { cwd: repo }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'commit', '-m', 'v2'], { cwd: repo }).exitCode).toBe(0);
      const releaseSha = Bun.spawnSync(['git', 'rev-parse', 'HEAD'], { cwd: repo }).stdout.toString().trim();
      expect(
        Bun.spawnSync(['git', 'bundle', 'create', join(stateDir, 'release-state.bundle'), 'HEAD', '--tags'], {
          cwd: repo,
        }).exitCode,
      ).toBe(0);
      writeFileSync(join(stateDir, 'release-head'), `${releaseSha}\n`);

      // Reset back to baseSha and restore via githubCiRestoreReleaseState.
      expect(Bun.spawnSync(['git', 'reset', '--hard', baseSha], { cwd: repo }).exitCode).toBe(0);
      await expect(githubCiRestoreReleaseState(repo, stateDir, baseSha)).rejects.toThrow(
        'Release state does not match the validated candidate SHA.',
      );
      await githubCiRestoreReleaseState(repo, stateDir, releaseSha);
      expect(Bun.spawnSync(['git', 'rev-parse', 'HEAD'], { cwd: repo }).stdout.toString().trim()).toBe(releaseSha);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('githubCiPushManagedFiles', () => {
  it('returns cleanly when the repository has no drift and fails closed when workflow edits lack MANAGED_FILES_TOKEN on github.com', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'smoo-push-managed-'));
    try {
      expect(Bun.spawnSync(['git', 'init'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.name', 'Test'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'config', 'user.email', 'test@example.com'], { cwd: dir }).exitCode).toBe(0);
      writeFileSync(join(dir, 'README.md'), 'clean\n');
      expect(Bun.spawnSync(['git', 'add', 'README.md'], { cwd: dir }).exitCode).toBe(0);
      expect(Bun.spawnSync(['git', 'commit', '-m', 'init'], { cwd: dir }).exitCode).toBe(0);

      // Clean tree is a no-op.
      await expect(githubCiPushManagedFiles(dir, {})).resolves.toBeUndefined();

      // Workflow change without MANAGED_FILES_TOKEN on github.com fails before pushing.
      mkdirSync(join(dir, '.github', 'workflows'), { recursive: true });
      writeFileSync(join(dir, '.github', 'workflows', 'ci.yml'), 'name: CI\n');
      await expect(
        githubCiPushManagedFiles(dir, {
          GITHUB_SERVER_URL: 'https://github.com',
          MANAGED_FILES_TOKEN_CONFIGURED: 'false',
        }),
      ).rejects.toThrow('MANAGED_FILES_TOKEN is required to push workflow updates.');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('githubCiMacosVerifyNeeded', () => {
  const sampleProjects: ProjectTargets[] = [
    { project: '@smoothbricks/codebase', root: '.', targets: ['cargo-cross-test-archive-aarch64-apple-darwin'] },
    { project: 'cowshed', root: 'packages/6-platform/cowshed', targets: ['build', 'cli-arm64-macos', 'cargo-test'] },
    {
      project: 'lmao-ttsc',
      root: 'packages/3-compiler/lmao-ttsc',
      targets: ['build', 'go-cross-test-build-aarch64-apple-darwin'],
    },
    { project: 'cli', root: 'packages/4-devtools/cli', targets: ['build', 'test', 'lint'] },
    { project: 'aspects', root: 'packages/1-base/aspects', targets: ['build', 'test', 'lint'] },
  ];

  it('skips macOS verification when only non-Darwin TS/doc packages are affected (ignoring root workspace project)', async () => {
    const outputs: string[] = [];
    const result = await githubCiMacosVerifyNeeded(
      '/repo',
      {
        crossTests: 'cargo-cross-test-archive-aarch64-apple-darwin',
        goTests: 'go-cross-test-build-aarch64-apple-darwin',
      },
      {
        environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: 'aaaa1111', NX_HEAD: 'bbbb2222', GITHUB_OUTPUT: '/out' },
        readChangedFiles: async () => ['packages/1-base/aspects/src/encoding.ts', 'README.md'],
        readAffectedProjects: async () => ['@smoothbricks/codebase', 'aspects', 'cli'],
        readProjectTargets: async () => sampleProjects,
        appendOutput: async (_p, content) => {
          outputs.push(content);
        },
      },
    );
    expect(result.needed).toBe(false);
    expect(outputs).toEqual(['needed=false\n']);
  });

  it('runs macOS verification when a Darwin-verified project is affected', async () => {
    const outputs: string[] = [];
    const result = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      {
        environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: 'aaaa1111', NX_HEAD: 'bbbb2222', GITHUB_OUTPUT: '/out' },
        readChangedFiles: async () => ['packages/6-platform/cowshed/src/index.ts'],
        readAffectedProjects: async () => ['@smoothbricks/codebase', 'cowshed'],
        readProjectTargets: async () => sampleProjects,
        appendOutput: async (_p, content) => {
          outputs.push(content);
        },
      },
    );
    expect(result.needed).toBe(true);
    expect(result.reason).toContain('cowshed');
    expect(outputs).toEqual(['needed=true\n']);
  });

  it('fails closed on workflow_dispatch, missing NX_BASE, global/native paths, or failed git/nx queries', async () => {
    expect(isMacosVerifyGlobalPath('tooling/direnv/devenv.lock')).toBe(true);
    expect(isMacosVerifyGlobalPath('packages/2-storage/lmao/crates/foo/src/lib.rs')).toBe(true);
    expect(isMacosVerifyGlobalPath('packages/1-base/aspects/src/encoding.ts')).toBe(false);

    const dispatch = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      { environment: { GITHUB_EVENT_NAME: 'workflow_dispatch' } },
    );
    expect(dispatch.needed).toBe(true);

    const noBase = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      { environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: '' } },
    );
    expect(noBase.needed).toBe(true);

    const globalChange = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      {
        environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: 'aaaa1111', NX_HEAD: 'bbbb2222' },
        readChangedFiles: async () => ['.github/workflows/ci.yml'],
        readAffectedProjects: async () => [],
        readProjectTargets: async () => sampleProjects,
      },
    );
    expect(globalChange.needed).toBe(true);

    const managedDirenvChange = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      {
        environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: 'aaaa1111', NX_HEAD: 'bbbb2222' },
        readChangedFiles: async () => [
          'packages/4-devtools/nx-plugin/managed/raw/tooling/direnv/github-actions-bootstrap.sh',
        ],
        readAffectedProjects: async () => [],
        readProjectTargets: async () => sampleProjects,
      },
    );
    expect(managedDirenvChange.needed).toBe(true);

    const nxError = await githubCiMacosVerifyNeeded(
      '/repo',
      {},
      {
        environment: { GITHUB_EVENT_NAME: 'push', NX_BASE: 'aaaa1111', NX_HEAD: 'bbbb2222' },
        readChangedFiles: async () => ['packages/1-base/aspects/src/encoding.ts'],
        readAffectedProjects: async () => null,
        readProjectTargets: async () => sampleProjects,
      },
    );
    expect(nxError.needed).toBe(true);
  });
});
