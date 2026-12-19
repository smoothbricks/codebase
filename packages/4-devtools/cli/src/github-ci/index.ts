import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { appendFile } from 'node:fs/promises';
import { join } from 'node:path';
import { PERMANENT_DEPLOY_TAG, stageDeploysProject, STAGING_DEPLOY_TAG } from '@smoothbricks/nx-plugin/deploy-policy';
import { runtimeInputFailureReports } from '@smoothbricks/nx-plugin/runtime-input-policy';
import { PLATFORM_TARGET_GLOBS, RELEASE_CONFIGURATION } from '@smoothbricks/nx-plugin/workspace-config-policy';
import typia from 'typia';
import {
  ciPushBranches,
  isNonEmpty,
  type NonEmptyArray,
  type PackageSmooGithub,
  parseStringArrayText,
  readSmooGithub,
} from '../lib/json.js';
import { remoteChild, RemoteHttpTimeoutError } from '../lib/remote-http.js';
import { CliDiagnosticError, printCommandOutput, run, runResult, runStatus, runText } from '../lib/run.js';
import { type ProjectTargets, readProjectTargets } from '../nx/index.js';
import { type DeploymentStage, isPullRequestStage, parseDeploymentStage, pullRequestStage } from '../wrangler/stage.js';
import { ciApiContext, ciApiRequest, ensureCiPullRequest } from './api.js';
import type { NxTargetRun } from './outputs.js';

export interface GithubActionsEventPayload {
  action?: string;
  repository?: {
    default_branch?: string;
    full_name?: string;
  };
  pull_request?: {
    number?: number;
    head?: {
      repo?: {
        full_name?: string;
      };
    };
  };
}

/**
 * What a deploy candidate is READ for: its tags. `nx show projects --withTarget
 * deploy` already established the target, and the tags decide the rest, so a
 * project whose `tags` is not a string array fails the parse instead of being
 * silently untagged.
 */
interface NxProjectDeployTarget {
  tags?: string[];
}

const parseGithubActionsEvent = typia.json.createIsParse<GithubActionsEventPayload>();
const isGithubDeployment = typia.createIs<{ id: number }>();
const isNxProjectDeployTarget = typia.createIs<NxProjectDeployTarget>();
const parseNxProjectDeployTarget = typia.json.createIsParse<NxProjectDeployTarget>();

type NxSmartMode = 'auto' | 'affected' | 'run-many';

/** Nx workers = host cores (CI runners sized for full machine use). */
const NX_PARALLEL = '100%';

export function nxSmartArgs(
  target: string,
  mode: 'affected' | 'run-many',
  configuration?: string,
  stage?: string,
  streamOutput = false,
): string[] {
  const args = [mode, '-t', target];
  if (configuration) {
    args.push(`--configuration=${configuration}`);
  }
  if (stage) {
    args.push(`--stage=${stage}`);
  }
  if (streamOutput) {
    args.push('--outputStyle=stream-without-prefixes');
  }
  args.push(`--exclude=tag:ci:skip:${target}`, `--parallel=${NX_PARALLEL}`);
  return args;
}

/**
 * Runs Nx and, when it fails, prints the report of each runtime input failure runtime-input.sh retained during the run.
 * Nx names a failed runtime input's tasks and their runtime inputs (`Could not hash …`), not which one failed or why,
 * and drops its stderr, and a CI job has no terminal for the wrapper's own notice: without this, the record naming the
 * command and its cause stays on the runner.
 */
async function runNxStatus(args: string[], root: string): Promise<number> {
  const started = Date.now();
  const status = await runStatus('nx', args, root);
  if (status !== 0) {
    for (const report of runtimeInputFailureReports(root, started)) console.error(report);
  }
  return status;
}

export async function githubCiNxSmart(
  root: string,
  options: {
    target: string;
    name?: string;
    step?: string;
    mode?: NxSmartMode;
    configuration?: string;
    stage?: string;
    streamOutput?: boolean;
  },
): Promise<void> {
  const name = options.name ?? options.target;
  const step = options.step ?? '';
  await createGithubStatus(name, step);
  const mode = resolveNxSmartMode(options.mode ?? 'auto');
  const nxArgs = nxSmartArgs(options.target, mode, options.configuration, options.stage, options.streamOutput);
  const status = await runNxStatus(nxArgs, root);
  await updateGithubStatus(name, status === 0 ? 'success' : 'failure', step);
  if (status !== 0) {
    throw new Error(`nx ${nxArgs.join(' ')} failed with exit code ${status}`);
  }
}

export interface NxRunManyOptions {
  targets: string;
  projects?: string;
  configuration?: string;
  collectOutputs?: string;
  collectOutputsSourceSha?: string;
  allowEmptyProjects?: boolean;
  projectsWithTargets?: string;
}

export interface ExpandedNxTargetRuns {
  runs: NxTargetRun[];
  unmatchedGlobs: string[];
}

export function expandNxTargetRuns(projects: ProjectTargets[], options: NxRunManyOptions): ExpandedNxTargetRuns {
  const namedProjects = selectProjects(projects, options.projects);
  if (options.projects !== undefined && namedProjects.length === 0 && options.allowEmptyProjects !== true) {
    throw new Error(`No Nx projects matched --projects ${options.projects}.`);
  }
  const selectedProjects = selectProjectsWithTargets(namedProjects, options.projectsWithTargets);
  if (
    options.projectsWithTargets !== undefined &&
    selectedProjects.length === 0 &&
    options.allowEmptyProjects !== true
  ) {
    throw new Error(`No Nx projects own targets matching --projects-with-targets ${options.projectsWithTargets}.`);
  }
  const selectedTargetNames = [...new Set(selectedProjects.flatMap((project) => project.targets))].sort((a, b) =>
    a.localeCompare(b),
  );
  const runs: NxTargetRun[] = [];
  const unmatchedGlobs: string[] = [];
  const addedTargets = new Set<string>();
  for (const targetPattern of commaSeparatedValues(options.targets)) {
    const isGlob = isGlobPattern(targetPattern);
    const targets = isGlob
      ? selectedTargetNames.filter((target) => new Bun.Glob(targetPattern).match(target))
      : [targetPattern];
    if (isGlob && targets.length === 0) {
      unmatchedGlobs.push(targetPattern);
    }
    for (const target of targets) {
      if (!isGlob && options.projectsWithTargets !== undefined) {
        const missingProjects = selectedProjects
          .filter((project) => !project.targets.includes(target))
          .map((project) => project.project);
        if (missingProjects.length > 0) {
          throw new Error(
            `Nx target ${target} is missing for project(s) selected by --projects-with-targets ${options.projectsWithTargets}: ${missingProjects.join(', ')}.`,
          );
        }
      }
      if (addedTargets.has(target)) {
        continue;
      }
      const owners = selectedProjects.filter((project) => project.targets.includes(target));
      const runProjects = owners.length > 0 ? owners : selectedProjects;
      if (runProjects.length === 0) {
        continue;
      }
      addedTargets.add(target);
      runs.push({ target, projects: runProjects });
    }
  }
  return { runs, unmatchedGlobs };
}

/**
 * Outputs a collection tree owns: the selected targets plus their dependency
 * closure, minus platform-suffixed dependencies.
 *
 * A platform artifact belongs to the step that selects its platform target, so
 * the same file never lands in two collected trees (`apply-outputs` rejects
 * that, and would have to trust two producers of one path). The aggregate
 * `build` reaches host-platform targets because the runner happens to be that
 * platform - an accident of scheduling, not release-artifact ownership.
 */
export function expandNxTargetDependencyRuns(runs: NxTargetRun[]): NxTargetRun[] {
  const expanded: NxTargetRun[] = [];
  const added = new Set<string>();
  const visiting = new Set<string>();

  const visit = (project: ProjectTargets, target: string): void => {
    const key = `${project.project}:${target}`;
    if (added.has(key)) {
      return;
    }
    if (visiting.has(key)) {
      throw new Error(`Nx target dependency cycle detected at ${key}.`);
    }
    visiting.add(key);
    for (const dependency of project.targetDependencies?.get(target) ?? []) {
      if (dependency.startsWith('^')) {
        continue;
      }
      const dependencyTargets = isGlobPattern(dependency)
        ? project.targets.filter((candidate) => new Bun.Glob(dependency).match(candidate))
        : project.targets.includes(dependency)
          ? [dependency]
          : [];
      for (const dependencyTarget of dependencyTargets
        .filter((candidate) => !isPlatformTargetName(candidate))
        .sort((left, right) => left.localeCompare(right))) {
        visit(project, dependencyTarget);
      }
    }
    visiting.delete(key);
    added.add(key);
    if ((project.targetOutputs?.get(target)?.length ?? 0) > 0) {
      expanded.push({ target, projects: [project] });
    }
  };

  for (const run of runs) {
    for (const project of run.projects) {
      visit(project, run.target);
    }
  }
  return expanded;
}

export function nxRunManyArgs(run: NxTargetRun, configuration?: string): string[] {
  return nxRunManyBatchArgs([run], configuration);
}

/** One `nx run-many` for every selected target so independent rustc graphs overlap. */
export function nxRunManyBatchArgs(runs: NxTargetRun[], configuration?: string): string[] {
  if (runs.length === 0) {
    throw new Error('Nx run-many has no selected targets.');
  }
  const targets = [...new Set(runs.map((run) => run.target))];
  const projects = [...new Set(runs.flatMap((run) => run.projects.map((project) => project.project)))].sort(
    (left, right) => left.localeCompare(right),
  );
  if (projects.length === 0) {
    throw new Error(`Nx targets ${targets.join(',')} have no selected projects.`);
  }
  const nxArgs = ['run-many', '-t', targets.join(','), `--projects=${projects.join(',')}`];
  if (configuration) {
    nxArgs.push(`--configuration=${configuration}`);
  }
  nxArgs.push(`--parallel=${NX_PARALLEL}`);
  return nxArgs;
}

export async function readGitHeadSha(root: string): Promise<string> {
  // GitHub CI requires a valid repository root; runText keeps Git's diagnostics visible.
  return (await runText('git', ['rev-parse', 'HEAD'], root)).trim();
}

/** The Nx boundary of {@link githubCiNxRunMany}: where its project graph comes from, and what runs the run-many. */
export interface GithubCiNxRunManyDependencies {
  readProjectTargets?: (root: string) => Promise<ProjectTargets[]>;
  runNx?: (args: string[], root: string) => Promise<void>;
}

export async function githubCiNxRunMany(
  root: string,
  options: NxRunManyOptions,
  dependencies: GithubCiNxRunManyDependencies = {},
): Promise<ExpandedNxTargetRuns> {
  const projects = await (dependencies.readProjectTargets ?? readProjectTargets)(root);
  const expanded = expandNxTargetRuns(projects, options);
  if (expanded.unmatchedGlobs.length > 0) {
    console.log(`No Nx targets matched target glob(s): ${expanded.unmatchedGlobs.join(', ')}; skipping.`);
  }
  if (expanded.runs.length > 0) {
    const runNx =
      dependencies.runNx ??
      (async (args: string[], commandRoot: string) => {
        const status = await runNxStatus(args, commandRoot);
        if (status !== 0) throw new Error(`nx ${args.join(' ')} failed with exit code ${status}`);
      });
    await runNx(nxRunManyBatchArgs(expanded.runs, options.configuration), root);
  }
  if (options.collectOutputs) {
    const { collectNxOutputs } = await loadOutputBoundary();
    // Ambient HEAD identifies the source only when the collecting job is also the
    // job that publishes it. A job that versions independently commits its own
    // bump, so its HEAD is a coordinate no other job can name; such callers must
    // declare the shared coordinate their consumer validates against instead.
    const sourceSha = options.collectOutputsSourceSha ?? (await readGitHeadSha(root));
    // The run's own configuration picks each task's output tree: a production run collects the production tree.
    await collectNxOutputs(
      root,
      options.collectOutputs,
      expandNxTargetDependencyRuns(expanded.runs),
      sourceSha,
      options.configuration,
    );
  }
  return expanded;
}

/**
 * Runs the selected targets only, never their dependencies, on what those dependencies left on disk: an artifact a
 * previous job built and uploaded (a cross-built test archive on the Mac). Nx hashes no outputs of a dependency it
 * excluded, so each selected target must key the arrived files' bytes itself.
 */
export async function githubCiNxRunArrived(
  root: string,
  options: NxRunManyOptions,
  dependencies: GithubCiNxRunManyDependencies = {},
): Promise<ExpandedNxTargetRuns> {
  const expanded = expandNxTargetRuns(await (dependencies.readProjectTargets ?? readProjectTargets)(root), options);
  if (expanded.unmatchedGlobs.length > 0) {
    console.log(`No Nx targets matched target glob(s): ${expanded.unmatchedGlobs.join(', ')}; skipping.`);
  }
  if (expanded.runs.length > 0) {
    const args = [...nxRunManyBatchArgs(expanded.runs, options.configuration), '--exclude-task-dependencies'];
    if (dependencies.runNx !== undefined) await dependencies.runNx(args, root);
    else {
      const status = await runNxStatus(args, root);
      if (status !== 0) throw new Error(`nx ${args.join(' ')} failed with exit code ${status}`);
    }
  }
  return expanded;
}
export async function githubCiApplyOutputs(
  root: string,
  directories: string[],
  expectedSourceSha: string,
  projects?: ProjectTargets[],
): Promise<void> {
  const { applyCollectedOutputs } = await loadOutputBoundary();
  await applyCollectedOutputs(root, directories, expectedSourceSha, projects);
}

async function loadOutputBoundary() {
  if (import.meta.url.endsWith('/src/github-ci/index.ts')) {
    // The source self-hosting shim has no Typia transform; register it before loading manifest validators.
    await import('@smoothbricks/cli/bun/preload');
  }
  // This boundary must stay lazy because the transformed dist and source self-hosting paths initialize Typia differently.
  return import('./outputs.js');
}

function isGlobPattern(value: string): boolean {
  return /[*?{[]/.test(value);
}

function isPlatformTargetName(target: string): boolean {
  return PLATFORM_TARGET_GLOBS.some((glob) => target.endsWith(glob.slice(1)));
}

function selectProjects(projects: ProjectTargets[], selectors: string | undefined): ProjectTargets[] {
  if (selectors === undefined) {
    return projects.slice().sort((left, right) => left.project.localeCompare(right.project));
  }
  const patterns = commaSeparatedValues(selectors);
  return projects
    .filter((project) => patterns.some((pattern) => new Bun.Glob(pattern).match(project.project)))
    .sort((left, right) => left.project.localeCompare(right.project));
}

function selectProjectsWithTargets(projects: ProjectTargets[], selectors: string | undefined): ProjectTargets[] {
  if (selectors === undefined) {
    return projects;
  }
  const patterns = commaSeparatedValues(selectors);
  return projects.filter((project) =>
    project.targets.some((target) => patterns.some((pattern) => new Bun.Glob(pattern).match(target))),
  );
}

function commaSeparatedValues(value: string): string[] {
  return value
    .split(',')
    .map((entry) => entry.trim())
    .filter(Boolean);
}

export interface GithubCiNxDeployOptions {
  stage?: string;
  mode?: NxSmartMode;
  name?: string;
  step?: string;
  verify?: boolean;
  selectTag?: string;
}

export interface GithubCiNxDeployDependencies {
  listProjects?: (
    root: string,
    mode: 'affected' | 'run-many',
    stage: DeploymentStage,
    selectTag?: string,
  ) => Promise<string[]>;
  runNx?: (args: string[], root: string) => Promise<number>;
  appendSummary?: (summaryPath: string, content: string) => Promise<void>;
  appendOutput?: (outputPath: string, content: string) => Promise<void>;
  publishDeployment?: (stage: `pr${number}`, url: string) => Promise<void>;
  setStatus?: (state: 'pending' | 'success' | 'failure') => Promise<void>;
  processEnv?: NodeJS.ProcessEnv;
  eventPayload?: GithubActionsEventPayload;
  /** The root manifest's `smoo.github` block; read from `root` when absent. */
  github?: PackageSmooGithub;
}

export async function githubCiNxDeploy(
  root: string,
  options: GithubCiNxDeployOptions,
  dependencies: GithubCiNxDeployDependencies = {},
): Promise<void> {
  const processEnv = dependencies.processEnv ?? process.env;
  const eventPayload = dependencies.eventPayload ?? readGithubActionsEvent(processEnv);
  const github = dependencies.github ?? readSmooGithub(root);
  const [stagingPushBranch] = ciPushBranches(github);
  const stage = resolveDeploymentStage(options.stage, processEnv, eventPayload, stagingPushBranch);
  const name = options.name ?? 'Deploy Stage';
  const step = options.step ?? '';
  const setStatus =
    dependencies.setStatus ??
    ((state: 'pending' | 'success' | 'failure') =>
      state === 'pending' ? createGithubStatus(name, step) : updateGithubStatus(name, state, step));
  const mode = resolveNxSmartMode(options.mode ?? 'run-many');
  const listProjects = dependencies.listProjects ?? listNxDeployProjects;
  const runNx = dependencies.runNx ?? runNxStatus;
  const projects = await listProjects(root, mode, stage, options.selectTag);
  if (projects.length === 0) {
    console.log(`No ${mode} deploy projects; skipping ${stage}.`);
    await setStatus('pending');
    await setStatus('success');
    return;
  }
  // Resolved only for a non-empty pull-request selection, before any status mutation or deploy: a missing or bad
  // template must fail here, not after the deploy with the status left pending.
  const preview = isPullRequestStage(stage)
    ? { stage, urls: previewUrlsForStage(github?.previewUrls, stage) }
    : undefined;
  await setStatus('pending');

  const targets = options.verify === true ? ['build', 'lint', 'test', 'deploy'] : ['deploy'];
  const projectList = projects.join(',');
  for (const target of targets) {
    const nxArgs = [
      'run-many',
      '-t',
      target,
      `--projects=${projectList}`,
      `--exclude=${deployExclusions(stage)}`,
      `--parallel=${NX_PARALLEL}`,
    ];
    // A production deploy ships what it builds, so its build and deploy runs, and every dependency Nx forwards the
    // configuration to, compile the release configuration. Lint and test check the dev build like every other run.
    if (stage === 'production' && (target === 'build' || target === 'deploy')) {
      nxArgs.push(`--configuration=${RELEASE_CONFIGURATION}`);
    }
    // Deploy ordering is a `dependsOn` edge in the project graph, not a second round here: one run-many
    // already sequences any depth of `a:deploy -> b:deploy -> c:deploy`.
    if (target === 'deploy') {
      nxArgs.push(`--stage=${stage}`);
    }
    const status = await runNx(nxArgs, root);
    if (status !== 0) {
      await setStatus('failure');
      throw new Error(`nx ${nxArgs.join(' ')} failed with exit code ${status}`);
    }
  }

  if (preview) {
    const summaryPath = processEnv.GITHUB_STEP_SUMMARY;
    if (summaryPath) {
      const appendSummary = dependencies.appendSummary ?? appendFile;
      await appendSummary(
        summaryPath,
        `## ${stage} deployment\n\n${preview.urls.map((url) => `- [${url}](${url})`).join('\n')}\n`,
      );
    }
    const publishDeployment =
      dependencies.publishDeployment ??
      ((token: `pr${number}`, deploymentUrl: string) => publishGithubDeployment(token, deploymentUrl, processEnv));
    // GitHub shows one environment URL per deployment, so the first template is the PR's entry point.
    await publishDeployment(preview.stage, preview.urls[0]);
  }

  const outputPath = processEnv.GITHUB_OUTPUT;
  if (outputPath) {
    try {
      const appendOutput = dependencies.appendOutput ?? appendFile;
      await appendOutput(
        outputPath,
        `stage=${stage}
`,
      );
    } catch (error) {
      await setStatus('failure');
      throw error;
    }
  }
  await setStatus('success');
}

function resolveNxSmartMode(mode: NxSmartMode): 'affected' | 'run-many' {
  if (mode === 'affected' || mode === 'run-many') {
    return mode;
  }
  // No successful-workflow baseline is resolved on Forgejo. A previous commit
  // is not equivalent: it can omit changes from an earlier failed CI run.
  if ((process.env.FORGEJO_REPOSITORY || process.env.GITHUB_REPOSITORY) && ciApiContext().forgejo) {
    return 'run-many';
  }
  const defaultBranch = eventDefaultBranch() ?? 'main';
  if (process.env.GITHUB_EVENT_NAME === 'push') {
    return process.env.GITHUB_REF_NAME === defaultBranch ? 'run-many' : 'affected';
  }
  // A PR into a NON-default branch is an integration surface (e.g. a mirror-sync
  // review branch): its base moves outside the default-branch workflow that
  // affected scoping is calibrated against, so under-selection can pass PR CI
  // and only fail after merge. Validate those PRs in full.
  if (process.env.GITHUB_EVENT_NAME === 'pull_request') {
    const base = process.env.GITHUB_BASE_REF;
    return base && base !== defaultBranch ? 'run-many' : 'affected';
  }
  return 'affected';
}

/** The repository default branch from the Actions event payload. */
function eventDefaultBranch(): string | undefined {
  const eventPath = process.env.GITHUB_EVENT_PATH;
  if (!eventPath) return undefined;
  try {
    const payload = parseGithubActionsEvent(readFileSync(eventPath, 'utf8'));
    return payload?.repository?.default_branch || undefined;
  } catch {
    return undefined;
  }
}

export function resolveDeploymentStage(
  explicit: string | undefined,
  environment: NodeJS.ProcessEnv,
  event: GithubActionsEventPayload | undefined,
  stagingPushBranch: string,
): DeploymentStage {
  if (explicit !== undefined) return parseDeploymentStage(explicit);
  if (environment.GITHUB_EVENT_NAME === 'pull_request') {
    if (!event?.action || !['opened', 'reopened', 'synchronize'].includes(event.action)) {
      throw new Error('Pull-request deployment runs only for opened, reopened, or synchronize events.');
    }
    const repository = event.repository?.full_name;
    const headRepository = event.pull_request?.head?.repo?.full_name;
    if (!repository || !headRepository || repository !== headRepository) {
      throw new Error('Pull-request deployment is restricted to same-repository pull requests.');
    }
    const number = event.pull_request?.number;
    if (number === undefined) throw new Error('GitHub pull_request event is missing its PR number.');
    return pullRequestStage(number);
  }
  if (environment.GITHUB_EVENT_NAME === 'push' && environment.GITHUB_REF_NAME === stagingPushBranch) {
    return 'staging';
  }
  if (environment.GITHUB_EVENT_NAME === 'release') {
    return 'production';
  }
  throw new Error('Cannot resolve a deployment stage from this GitHub event; pass --stage explicitly.');
}

function readGithubActionsEvent(environment: NodeJS.ProcessEnv): GithubActionsEventPayload | undefined {
  const eventPath = environment.GITHUB_EVENT_PATH;
  if (!eventPath) return undefined;
  try {
    return parseGithubActionsEvent(readFileSync(eventPath, 'utf8')) || undefined;
  } catch {
    return undefined;
  }
}

function deployExclusions(stage: DeploymentStage): string {
  const tags = [`tag:${PERMANENT_DEPLOY_TAG}`];
  if (stage !== 'staging') tags.push(`tag:${STAGING_DEPLOY_TAG}`);
  return tags.join(',');
}

/** Preview URLs for a pull-request stage from the configured templates; `{stage}` is the only placeholder. */
export function previewUrlsForStage(templates: string[] | undefined, stage: `pr${number}`): NonEmptyArray<string> {
  if (!templates || !isNonEmpty(templates)) {
    throw new Error(
      'smoo.github.previewUrls is not configured; refusing to invent a preview hostname. ' +
        'SMOO_PREVIEW_ZONE is no longer read: set previewUrls to one or more URL templates containing {stage}.',
    );
  }
  const [first, ...rest] = templates;
  return [previewUrlFromTemplate(first, stage), ...rest.map((template) => previewUrlFromTemplate(template, stage))];
}

/** A template without `{stage}` would publish one URL for every pull request, so it is refused. */
function previewUrlFromTemplate(template: string, stage: string): string {
  if (!template.includes('{stage}')) throw new Error(`preview URL template "${template}" must contain {stage}`);
  return template.replaceAll('{stage}', stage);
}

async function listNxDeployProjects(
  root: string,
  mode: 'affected' | 'run-many',
  stage: DeploymentStage,
  selectTag?: string,
): Promise<string[]> {
  const listArgs = ['show', 'projects'];
  if (mode === 'affected') listArgs.push('--affected');
  listArgs.push('--withTarget', 'deploy', `--exclude=${deployExclusions(stage)}`, '--json');
  const candidates = nxProjectList(await runText('nx', listArgs, root)).sort((left, right) =>
    left.localeCompare(right),
  );
  return selectStageDeployProjects(candidates, stage, selectTag, async (project) => {
    const parsed = parseNxProjectDeployTarget(await runText('nx', ['show', 'project', project, '--json'], root));
    if (!parsed) throw new Error(`nx show project ${project} returned invalid JSON.`);
    return parsed;
  });
}

export async function selectStageDeployProjects(
  candidates: string[],
  stage: DeploymentStage,
  requireTag: string | undefined,
  loadProject: (project: string) => Promise<unknown>,
): Promise<string[]> {
  const selected: string[] = [];
  for (const project of candidates) {
    const definition = await loadProject(project);
    if (!isNxProjectDeployTarget(definition)) continue;
    const tags = definition.tags;
    // A required tag narrows the stage rules; it never selects a project they exclude.
    if (requireTag && !tags?.includes(requireTag)) continue;
    if (stageDeploysProject(tags, stage)) {
      selected.push(project);
    }
  }
  return selected;
}

export interface GithubApiProcessResult {
  exitCode: number;
  stdout: string;
  stderr: string;
}

export interface GithubApiProcessRunner {
  run(args: string[], input: string, cwd: string): Promise<GithubApiProcessResult>;
}

export class NodeGithubApiProcessRunner implements GithubApiProcessRunner {
  async run(args: string[], input: string, cwd: string): Promise<GithubApiProcessResult> {
    const child = spawn('gh', args, { cwd, stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk: string) => {
      stderr += chunk;
    });
    child.stdin.end(input);
    // One GitHub API request through gh: the remote-http bound ends a stalled one (05_gateway.md, "Deadlines").
    let closed: Awaited<ReturnType<typeof remoteChild>>;
    try {
      closed = await remoteChild(`gh ${args.join(' ')}`, child);
    } catch (error) {
      throw new Error(`gh ${args.join(' ')} failed to start`, { cause: error });
    }
    if (!closed.ok) throw new RemoteHttpTimeoutError(closed.error);
    return { exitCode: closed.value.code ?? -1, stdout, stderr };
  }
}

export async function publishGithubDeployment(
  environment: `pr${number}`,
  url: string,
  processEnvironment: NodeJS.ProcessEnv,
  runner: GithubApiProcessRunner = new NodeGithubApiProcessRunner(),
): Promise<void> {
  const repository = processEnvironment.GITHUB_REPOSITORY;
  const sha = processEnvironment.GITHUB_SHA;
  if (!repository || !sha) throw new Error('GITHUB_REPOSITORY and GITHUB_SHA are required to publish a deployment.');
  if (ciApiContext(processEnvironment).forgejo) {
    await ciApiRequest(
      `/statuses/${sha}`,
      'POST',
      {
        state: 'success',
        context: `deployment/${environment}`,
        description: `Deployed ${environment}`,
        target_url: url,
      },
      processEnvironment,
    );
    return;
  }
  const createBody = JSON.stringify({
    ref: sha,
    environment,
    auto_merge: false,
    required_contexts: [],
    transient_environment: true,
    production_environment: false,
  });
  const createArgs = [
    'api',
    '--method',
    'POST',
    '-H',
    'Accept: application/vnd.github+json',
    `/repos/${repository}/deployments`,
    '--input',
    '-',
  ];
  const createResult = await runner.run(createArgs, createBody, process.cwd());
  if (createResult.exitCode !== 0) {
    printCommandOutput(createResult.stdout, createResult.stderr);
    throw new Error(`gh ${createArgs.join(' ')} failed with exit code ${createResult.exitCode}`);
  }
  let deployment: unknown;
  try {
    deployment = JSON.parse(createResult.stdout);
  } catch {
    printCommandOutput(createResult.stdout, createResult.stderr);
    throw new Error(`gh ${createArgs.join(' ')} returned invalid JSON while creating a deployment.`);
  }
  if (!isGithubDeployment(deployment)) {
    printCommandOutput(createResult.stdout, createResult.stderr);
    throw new Error(`gh ${createArgs.join(' ')} returned an invalid deployment response.`);
  }
  const statusBody = JSON.stringify({
    state: 'success',
    environment,
    environment_url: url,
    auto_inactive: false,
  });
  const statusArgs = [
    'api',
    '--method',
    'POST',
    '-H',
    'Accept: application/vnd.github+json',
    `/repos/${repository}/deployments/${deployment.id}/statuses`,
    '--input',
    '-',
  ];
  const statusResult = await runner.run(statusArgs, statusBody, process.cwd());
  if (statusResult.exitCode !== 0) {
    printCommandOutput(statusResult.stdout, statusResult.stderr);
    throw new Error(`gh ${statusArgs.join(' ')} failed with exit code ${statusResult.exitCode}`);
  }
}

function nxProjectList(output: string): string[] {
  return parseStringArrayText(output) ?? [];
}

async function createGithubStatus(name: string, step: string): Promise<void> {
  await postGithubStatus(name, 'pending', `Running ${name}...`, step);
}

async function updateGithubStatus(name: string, state: 'success' | 'failure' | 'error', step: string): Promise<void> {
  const suffix = state === 'success' ? 'passed' : state === 'failure' ? 'failed' : 'errored';
  await postGithubStatus(name, state, `${name} ${suffix}`, step);
}

export async function postGithubStatus(
  name: string,
  state: string,
  description: string,
  step: string,
  environment: NodeJS.ProcessEnv = process.env,
): Promise<void> {
  const repository = environment.GITHUB_REPOSITORY;
  const sha = environment.GITHUB_SHA;
  if (!repository || !sha) {
    return;
  }
  if (!githubCommitStatusesWritable(environment, readGithubActionsEvent(environment))) {
    console.log(`Skipping GitHub commit status ${name}=${state}: fork pull requests receive a read-only GITHUB_TOKEN.`);
    return;
  }
  const targetUrl = await getGithubStepUrl(step, environment);
  await ciApiRequest(
    `/statuses/${sha}`,
    'POST',
    {
      state,
      context: name,
      description,
      ...(targetUrl ? { target_url: targetUrl } : {}),
    },
    environment,
  );
}

interface GithubWorkflowJob {
  name: string;
  status: string;
  runner_name: string | null;
  html_url: string;
}

/** GITHUB_JOB is a workflow key, not the display name returned by the jobs API. */
export function githubStepUrlForJobs(
  jobs: readonly GithubWorkflowJob[],
  runnerName: string,
  step: string,
): string | null {
  const job = jobs.find((candidate) => candidate.runner_name === runnerName && candidate.status === 'in_progress');
  if (!job) return null;
  return step ? `${job.html_url}#step:${step}:1` : job.html_url;
}

/**
 * The link a commit status carries to this job's step, or null when there is none to give. The link is decoration: a
 * runner the jobs API does not list as running, a missing RUNNER_NAME, or a listing the API refuses or garbles leaves
 * the status without one and says why on stderr. It never fails the run the status reports on, as it did in SB CI run
 * 41121957615, which died before building because its runner was in no job of the run's listing.
 */
async function getGithubStepUrl(step: string, environment: NodeJS.ProcessEnv): Promise<string | null> {
  const repository = environment.GITHUB_REPOSITORY;
  const runId = environment.GITHUB_RUN_ID;
  if (!repository || !runId) {
    return null;
  }
  const { forgejo, htmlBase } = ciApiContext(environment);
  if (forgejo) return `${htmlBase}/${repository}/actions/runs/${runId}`;
  const unlinked = (why: string): null => {
    console.warn(`The GitHub commit status goes without a log link: ${why}.`);
    return null;
  };
  const runnerName = environment.RUNNER_NAME;
  if (!runnerName) return unlinked('RUNNER_NAME is unset');
  const attempt = environment.GITHUB_RUN_ATTEMPT ?? '1';
  for (let page = 1; ; page++) {
    let jobs: GithubWorkflowJob[];
    try {
      const listing = await ciApiRequest(
        `/actions/runs/${runId}/attempts/${attempt}/jobs?per_page=100&page=${page}`,
        'GET',
        undefined,
        environment,
      );
      jobs = typia.json.assertParse<{ jobs: GithubWorkflowJob[] }>(listing).jobs;
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      return unlinked(`the jobs of run ${runId} could not be listed: ${reason}`);
    }
    const url = githubStepUrlForJobs(jobs, runnerName, step);
    if (url) return url;
    if (jobs.length < 100) return unlinked(`run ${runId} lists no running job on runner "${runnerName}"`);
  }
}

export function githubCommitStatusesWritable(
  environment: NodeJS.ProcessEnv,
  event: GithubActionsEventPayload | undefined,
): boolean {
  if (environment.GITHUB_EVENT_NAME !== 'pull_request') {
    return true;
  }
  const repository = environment.GITHUB_REPOSITORY;
  const headRepository = event?.pull_request?.head?.repo?.full_name;
  // GitHub downgrades GITHUB_TOKEN to read-only for fork pull_request jobs. Only a
  // positively identified fork is skipped: incomplete payloads still attempt the
  // write and preserve the API error instead of silently hiding a permissions fault.
  return !repository || !headRepository || headRepository === repository;
}

export interface CollectMacosVerifyOptions {
  outDir: string;
  crossTests?: string;
  goTests?: string;
}

export async function githubCiCollectMacosVerify(
  root: string,
  options: CollectMacosVerifyOptions,
  dependencies: GithubCiNxRunManyDependencies = {},
): Promise<void> {
  await githubCiNxRunMany(root, { targets: 'build', collectOutputs: join(options.outDir, 'build') }, dependencies);
  await githubCiNxRunMany(
    root,
    {
      targets: '*-arm64-macos',
      configuration: RELEASE_CONFIGURATION,
      collectOutputs: join(options.outDir, 'macos'),
    },
    dependencies,
  );
  if (options.crossTests) {
    await githubCiNxRunMany(
      root,
      { targets: options.crossTests, collectOutputs: join(options.outDir, 'cross-tests') },
      dependencies,
    );
  }
  if (options.goTests) {
    await githubCiNxRunMany(
      root,
      { targets: options.goTests, collectOutputs: join(options.outDir, 'go-tests') },
      dependencies,
    );
  }
}

export async function githubCiRestoreReleaseState(
  root: string,
  stateDir: string,
  expectedReleaseSha: string,
): Promise<void> {
  const actual = readFileSync(join(stateDir, 'release-head'), 'utf8').trim();
  if (!expectedReleaseSha || actual !== expectedReleaseSha) {
    throw new CliDiagnosticError('Release state does not match the validated candidate SHA.');
  }
  const bundlePath = join(stateDir, 'release-state.bundle');
  await run('git', ['bundle', 'verify', bundlePath], root);
  await run('git', ['fetch', bundlePath, 'HEAD', '--tags'], root);
  const fetchedSha = (await runText('git', ['rev-parse', 'FETCH_HEAD'], root)).trim();
  if (fetchedSha !== expectedReleaseSha) {
    throw new CliDiagnosticError('Release bundle HEAD does not match the validated candidate SHA.');
  }
  await run('git', ['reset', '--hard', expectedReleaseSha], root);
}

export async function githubCiPushManagedFiles(
  root: string,
  environment: NodeJS.ProcessEnv = process.env,
): Promise<void> {
  const status = (await runText('git', ['status', '--porcelain'], root)).trim();
  if (!status) {
    console.log('Managed files are in sync; nothing to do.');
    return;
  }
  console.log('Pending managed-file changes:');
  console.log(status);

  const workflowChanges = (await runText('git', ['status', '--porcelain', '--', '.github/workflows'], root)).trim();
  if (
    workflowChanges &&
    environment.GITHUB_SERVER_URL === 'https://github.com' &&
    environment.MANAGED_FILES_TOKEN_CONFIGURED !== 'true'
  ) {
    console.error(
      [
        '::error title=MANAGED_FILES_TOKEN required::Managed update touches .github/workflows/* but repository secret MANAGED_FILES_TOKEN is not set.',
        '',
        'GitHub refuses pushes that create/update workflow files when the credentials are the default GITHUB_TOKEN / a GitHub App without the workflows permission:',
        '  refusing to allow a GitHub App to create or update workflow ... without `workflows` permission',
        '',
        'Fix:',
        '  1. Create a GitHub App (or PAT) with contents:write, pull-requests:write, workflows:write',
        '  2. Install it on this repo',
        '  3. Store an installation token or PAT as repository secret MANAGED_FILES_TOKEN',
        '  4. Re-run this workflow',
        '',
        'Workflow files that would be updated:',
        workflowChanges,
      ].join('\n'),
    );
    throw new CliDiagnosticError('MANAGED_FILES_TOKEN is required to push workflow updates.');
  }

  await run('git', ['config', 'user.name', 'github-actions[bot]'], root);
  await run('git', ['config', 'user.email', '41898282+github-actions[bot]@users.noreply.github.com'], root);
  await run('git', ['switch', '-C', 'chore/managed-files'], root);
  await run('git', ['add', '-A'], root);
  await run('git', ['commit', '-m', 'chore: regenerate smoo-managed files'], root);

  const push = await runResult('git', ['push', '--force', 'origin', 'chore/managed-files'], root);
  if (push.exitCode !== 0) {
    printCommandOutput(push.stdout, push.stderr);
    if (push.stderr.includes('workflows')) {
      console.error(
        [
          '',
          '::error title=workflows permission missing::Push rejected because the token cannot update GitHub Actions workflow files.',
          'Set repository secret MANAGED_FILES_TOKEN to a GitHub App/PAT with contents:write + pull-requests:write + workflows:write, then re-run.',
        ].join('\n'),
      );
    }
    throw new CliDiagnosticError(`git push --force origin chore/managed-files failed with exit code ${push.exitCode}`);
  }

  const base = environment.GITHUB_REF_NAME;
  if (!base) {
    throw new CliDiagnosticError('GITHUB_REF_NAME is required to open the managed-files pull request.');
  }
  await ensureCiPullRequest({
    head: 'chore/managed-files',
    base,
    title: 'chore: regenerate smoo-managed files',
    body: 'Automated refresh of smoo-managed files after drift (usually a `@smoothbricks/cli` pin bump). One persistent PR; re-runs force-push this branch in place. Review the template changes — do NOT enable auto-merge.',
  });
}

const MACOS_VERIFY_GLOBAL_EXACT = new Set([
  '.github/workflows/ci.yml',
  'Cargo.toml',
  'Cargo.lock',
  '.config/nextest.toml',
  'rust-toolchain',
  'rust-toolchain.toml',
  'package.json',
  'bun.lock',
  'nx.json',
  'go.mod',
  'go.sum',
]);

const MACOS_VERIFY_GLOBAL_PREFIXES = [
  '.github/actions/',
  'tooling/direnv/',
  'packages/4-devtools/nx-plugin/managed/raw/tooling/direnv/',
  '.cargo/',
  'patches/',
  'packages/4-devtools/cli/src/github-ci/',
];

export function isMacosVerifyGlobalPath(rawPath: string): boolean {
  const normalized = rawPath.replaceAll('\\', '/').replace(/^\.\//, '');
  if (MACOS_VERIFY_GLOBAL_EXACT.has(normalized)) return true;
  for (const prefix of MACOS_VERIFY_GLOBAL_PREFIXES) {
    if (normalized.startsWith(prefix)) return true;
  }
  if (
    normalized.endsWith('.rs') ||
    normalized.endsWith('.go') ||
    normalized.endsWith('/Cargo.toml') ||
    normalized.endsWith('/Cargo.lock') ||
    normalized.endsWith('/go.mod') ||
    normalized.endsWith('/go.sum') ||
    normalized.includes('platform-test-runner')
  ) {
    return true;
  }
  return false;
}

export interface MacosVerifyNeededOptions {
  crossTests?: string;
  goTests?: string;
  githubOutput?: string;
}

export interface MacosVerifyNeededDependencies {
  environment?: NodeJS.ProcessEnv;
  readChangedFiles?: (root: string, base: string, head: string) => Promise<string[] | null>;
  readAffectedProjects?: (root: string, base: string, head: string) => Promise<string[] | null>;
  readProjectTargets?: (root: string) => Promise<ProjectTargets[]>;
  appendOutput?: (path: string, content: string) => Promise<void>;
}

export interface MacosVerifyNeededResult {
  needed: boolean;
  reason: string;
}

function splitCsvTargets(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
}

/**
 * Decides whether the downstream `Verify macOS (arm64)` cross-build and hosted
 * macOS test leg is needed for the current CI diff. Fails closed (`needed=true`)
 * on `workflow_dispatch`, missing/invalid `NX_BASE..NX_HEAD`, git/Nx query errors,
 * or any change to root CI/devenv/Rust/Go/platform-runner files. Otherwise returns
 * `needed=false` when `nx show projects --affected` touches zero non-root
 * Darwin-verified projects, avoiding wasted Darwin LTO cross-builds and hosted
 * `macos-latest` runner queue timeouts on pure doc/tooling/TS pushes.
 */
export async function githubCiMacosVerifyNeeded(
  root: string,
  options: MacosVerifyNeededOptions = {},
  dependencies: MacosVerifyNeededDependencies = {},
): Promise<MacosVerifyNeededResult> {
  const env = dependencies.environment ?? process.env;
  const finish = async (result: MacosVerifyNeededResult): Promise<MacosVerifyNeededResult> => {
    console.log(`macos-verify-needed=${String(result.needed)} (${result.reason})`);
    const outputPath = options.githubOutput ?? env.GITHUB_OUTPUT;
    if (outputPath) {
      const appendOutput = dependencies.appendOutput ?? appendFile;
      await appendOutput(outputPath, `needed=${String(result.needed)}\n`);
    }
    return result;
  };

  if (env.GITHUB_EVENT_NAME === 'workflow_dispatch') {
    return finish({ needed: true, reason: 'workflow_dispatch always runs full macOS verification' });
  }

  const base = env.NX_BASE?.trim() ?? '';
  const head = env.NX_HEAD?.trim() || 'HEAD';
  if (!base || base === head || /^0+$/.test(base)) {
    return finish({ needed: true, reason: 'no valid NX_BASE..NX_HEAD diff range' });
  }

  const readChangedFiles =
    dependencies.readChangedFiles ??
    (async (cwd: string, diffBase: string, diffHead: string): Promise<string[] | null> => {
      const result = await runResult('git', ['diff', '--name-only', `${diffBase}..${diffHead}`], cwd);
      if (result.exitCode !== 0) return null;
      return result.stdout
        .split(/\r?\n/)
        .map((line) => line.trim())
        .filter((line) => line.length > 0);
    });

  const changedFiles = await readChangedFiles(root, base, head);
  if (changedFiles === null) {
    return finish({ needed: true, reason: `git diff --name-only ${base}..${head} failed` });
  }
  if (changedFiles.length === 0) {
    return finish({ needed: true, reason: `empty diff range ${base}..${head}` });
  }
  const globalHit = changedFiles.find((file) => isMacosVerifyGlobalPath(file));
  if (globalHit !== undefined) {
    return finish({ needed: true, reason: `global/native path changed: ${globalHit}` });
  }

  const readAffectedProjects =
    dependencies.readAffectedProjects ??
    (async (cwd: string, diffBase: string, diffHead: string): Promise<string[] | null> => {
      const result = await runResult(
        'nx',
        ['show', 'projects', '--affected', `--base=${diffBase}`, `--head=${diffHead}`],
        cwd,
      );
      if (result.exitCode !== 0) return null;
      return result.stdout
        .split(/\r?\n/)
        .map((line) => line.trim())
        .filter((line) => line.length > 0);
    });

  const affected = await readAffectedProjects(root, base, head);
  if (affected === null) {
    return finish({ needed: true, reason: 'nx show projects --affected failed' });
  }

  const explicitTargets = new Set([...splitCsvTargets(options.crossTests), ...splitCsvTargets(options.goTests)]);
  const projectTargets = await (dependencies.readProjectTargets ?? readProjectTargets)(root);
  const darwinVerifiedProjects = new Set<string>();
  for (const project of projectTargets) {
    if (project.root === '.' || project.root === '') continue;
    const hasDarwinTarget = project.targets.some(
      (target) =>
        target.endsWith('-arm64-macos') ||
        target.includes('aarch64-apple-darwin') ||
        target.startsWith('cargo-test') ||
        explicitTargets.has(target),
    );
    if (hasDarwinTarget) {
      darwinVerifiedProjects.add(project.project);
    }
  }

  const matched = affected.filter((project) => darwinVerifiedProjects.has(project));
  if (matched.length > 0) {
    return finish({ needed: true, reason: `affected Darwin-verified projects: ${matched.join(', ')}` });
  }
  return finish({ needed: false, reason: 'no Darwin-verified projects or native/CI paths affected' });
}
