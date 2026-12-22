/* eslint-disable no-template-curly-in-string -- GitHub Actions expressions are emitted literally. */

import { isMap, isScalar, parseDocument } from 'yaml';
import { cargoCrossTestArchiveTargetName } from '../cross-check-policy.js';
import {
  canonicalizeTargetCpu,
  LINUX_PLATFORM_TARGET_GLOBS,
  MACOS_PLATFORM_TARGET_GLOBS,
  RELEASE_CONFIGURATION,
} from '../platform-targets.js';
import type {
  PackageCargoCredentialsConfig,
  PackageMbxRemoteConfig,
  PackagePrivateNpmConfig,
  PackageRemoteCacheConfig,
  PackageSmooGithub,
  PackageSourceCheckoutConfig,
} from '../workspace-manifest.js';
import { isSmoothBricksCodebasePackageName } from '../workspace-package-policy.js';
import {
  artifactStepLines,
  type CacheReach,
  cargoCredentialJobEnvLines,
  cargoCredentialStepLines,
  CI_JOB_ID,
  CI_WORKFLOW_NAME,
  type CiCrossTestArchive,
  type CiGoCrossTestManifest,
  CiWorkflowStepKind,
  type DeployStepSecretConfig,
  deployStepSecretEnvLines,
  githubActionPins,
  mbxRemoteJobEnvLines,
  remoteCacheJobEnvLines,
  sourceCheckoutsStepLines,
  TRACE_DB_ARTIFACT_GLOBS,
} from './ci-workflow.js';
import { GITHUB_HOSTED_LINUX_RUNNER, renderRunsOnLine, type WorkflowRunsOn } from './github-runs-on.js';

/**
 * Carried by every step that builds what ships: the build aggregate and each
 * platform leg. Lint and unit tests keep the default configuration, cargo's
 * dev profile, like every local and CI run.
 */
const RELEASE_BUILD_ARGUMENT = `--configuration ${RELEASE_CONFIGURATION}`;

export type PublishWorkflowBump = 'auto' | 'patch' | 'minor' | 'major' | 'prerelease';
export type PublishWorkflowCondition =
  | 'plan-mode-not-none'
  | 'version-mode-not-none'
  | 'deploy-production'
  | 'deploy-production-standalone'
  | 'failure'
  | 'always';
export type PublishWorkflowNxTarget = 'build' | 'lint' | 'test';
export type PublishWorkflowDeployStage = 'none' | 'production';

export enum PublishWorkflowStepKind {
  Checkout = 'checkout',
  SourceCheckouts = 'source-checkouts',
  CargoCredentials = 'cargo-credentials',
  SetupDevenv = 'setup-devenv',
  ConfigureReleaseAuthor = 'configure-release-author',
  BuildNxVersionActions = 'build-nx-version-actions',
  RepairPendingReleases = 'repair-pending-releases',
  PlanRelease = 'plan-release',
  VersionRelease = 'version-release',
  CheckManagedMonorepoFiles = 'check-managed-monorepo-files',
  Build = 'build',
  Lint = 'lint',
  UnitTests = 'unit-tests',
  UploadTraceDbs = 'upload-trace-dbs',
  ValidateMonorepoConfig = 'validate-monorepo-config',
  TagRelease = 'tag-release',
  PublishRelease = 'publish-release',
  DeployProduction = 'deploy-production',
  SaveNixDevenv = 'save-nix-devenv',
}

export interface PublishWorkflowStep {
  kind: PublishWorkflowStepKind;
  name: string;
  number: number;
  id?: string;
  condition?: PublishWorkflowCondition;
  nxTarget?: PublishWorkflowNxTarget;
}

export interface PublishWorkflowDefinition {
  steps: PublishWorkflowStep[];
}

export interface PublishWorkflowDefinitionOptions extends DeployStepSecretConfig {
  deploy?: boolean;
  /**
   * Whether the repo owns packages this workflow can release. False drops the
   * release half entirely: a repo publishing nothing has no version to gate a
   * production deploy on, and every `smoo release` command throws without one.
   */
  release?: boolean;
  repoName?: string;
  platformTargetGlobs?: readonly string[];
  /**
   * Architectures the macOS platform job fans out over, one job per entry.
   * Empty falls back to a single job selecting every macOS platform family.
   */
  macosPlatformArchitectures?: readonly string[];
  /** Linux jobs only. Default ubuntu-latest. Same smoo.github.runsOn as CI. */
  runsOn?: WorkflowRunsOn;
  /** macOS platform job runs-on labels. Default macos-latest. Same smoo.github.macosRunsOn as CI. */
  macosRunsOn?: WorkflowRunsOn;
  platformProducer?: PackageSmooGithub['platformProducer'];
  actionsProvider?: PackageSmooGithub['actionsProvider'];
  /**
   * Declared private-npm opt-in. The publish step is the only place receiving
   * the publish token; the read token rides along for `.npmrc` `${TOKEN}`
   * expansion. The registry URL is not a job env. No env is emitted without
   * this configuration.
   */
  privateNpm?: PackagePrivateNpmConfig;
  /** Declared sibling source checkouts cloned before SetupDevenv. */
  sourceCheckouts?: PackageSourceCheckoutConfig[];
  /**
   * Declared Cargo private-dependency credentials. Private git origins add a
   * host-gated credential helper step before SetupDevenv; the named secrets
   * become job env because every later cargo fetch resolves them.
   */
  cargoCredentials?: PackageCargoCredentialsConfig;
  /**
   * Declared self-hosted Nx remote cache. Every job here runs Nx targets —
   * the release-candidate build, the platform build, the publish gate — so
   * each carries the server and access token and reuses what CI already
   * built for the same hashes.
   */
  remoteCache?: PackageRemoteCacheConfig;
  /**
   * Declared mbx remote cache. Every job here may build Cargo, so each carries mbx's remote settings; a release
   * dispatched on the default branch publishes what it compiles.
   */
  mbxRemote?: PackageMbxRemoteConfig;
  /** Cross-built Cargo nextest archives (built on Linux and executed in macos-verify for linux-cross repos). */
  crossTestArchives?: readonly CiCrossTestArchive[];
  /** Cross-built Go test manifests (built on Linux and executed in macos-verify for linux-cross repos). */
  goCrossTestManifests?: readonly CiGoCrossTestManifest[];
}

export interface PublishWorkflowInputs {
  bump: PublishWorkflowBump;
  deployStage: PublishWorkflowDeployStage;
  dryRun: boolean;
}

/**
 * The `mode=` output of `smoo release version --github-output`, which every
 * release gate in this workflow reads. `new`: Nx created a release commit.
 * `complete`: HEAD already carries the release (a rerun, or tags moved by
 * `smoo release retag-unpublished`) and publish completes its missing durable
 * state. `dry-run`: the preview of a release. `none`: nothing to release.
 * Every mode but `none` names packages the workflow must build and validate,
 * because `smoo release publish --prebuilt` refuses an unbuilt package.
 */
export type ReleaseVersionMode = 'new' | 'complete' | 'dry-run' | 'none';

export interface PublishWorkflowVersionOutputs {
  mode: ReleaseVersionMode;
  projects: string[];
}

export interface PublishWorkflowSetupOutputs {
  nixCacheHit: string;
  devenvCacheHit: string;
}

export interface PublishWorkflowCallbacks {
  checkout(): Promise<void>;
  setupDevenv(): Promise<PublishWorkflowSetupOutputs>;
  configureReleaseAuthor(): Promise<void>;
  buildNxVersionActions(): Promise<void>;
  repairPendingReleases(input: { dryRun: boolean }): Promise<void>;
  versionRelease(input: { bump: PublishWorkflowBump; dryRun: boolean }): Promise<PublishWorkflowVersionOutputs>;
  /**
   * The selection the bump WILL make, computed without writing anything, so the
   * gates that run before the version commit know what to run over. Defaults to
   * a dry-run `versionRelease` when a caller supplies none.
   */
  planRelease?(input: { bump: PublishWorkflowBump }): Promise<PublishWorkflowVersionOutputs>;
  checkManagedMonorepoFiles(): Promise<void>;
  nxRunMany(input: { target: PublishWorkflowNxTarget; projects: string[] }): Promise<void>;
  uploadTraceDbs(): Promise<void>;
  validateMonorepoConfig(): Promise<void>;
  tagRelease(input: { dryRun: boolean }): Promise<void>;
  publishRelease(input: { bump: PublishWorkflowBump; dryRun: boolean }): Promise<void>;
  deployProduction(): Promise<void>;
  saveNixDevenv(input: PublishWorkflowSetupOutputs): Promise<void>;
}

export interface PublishWorkflowRunContext {
  inputs: PublishWorkflowInputs;
  callbacks: PublishWorkflowCallbacks;
}

export interface PublishWorkflowRunResult {
  version: PublishWorkflowVersionOutputs;
  failed: boolean;
}

type PublishWorkflowStepInput = Omit<PublishWorkflowStep, 'number'>;

export function definePublishWorkflow(options: PublishWorkflowDefinitionOptions = {}): PublishWorkflowDefinition {
  const versionMode = githubExpression('steps.version.outputs.mode');
  if (options.release === false) {
    return { steps: defineDeployOnlyWorkflowSteps(options) };
  }
  const setupSteps: PublishWorkflowStepInput[] = [
    { kind: PublishWorkflowStepKind.Checkout, name: '📥 Checkout' },
    ...(options.cargoCredentials !== undefined
      ? [{ kind: PublishWorkflowStepKind.CargoCredentials, name: CARGO_CREDENTIALS_STEP_NAME }]
      : []),
    ...(options.sourceCheckouts?.length
      ? [{ kind: PublishWorkflowStepKind.SourceCheckouts, name: '📦 Check out sibling sources' }]
      : []),
    { kind: PublishWorkflowStepKind.SetupDevenv, name: '🧱 Setup Nix/devenv', id: 'setup' },
    { kind: PublishWorkflowStepKind.ConfigureReleaseAuthor, name: '🤖 Configure release author' },
  ];
  if (isSmoothBricksCodebasePackageName(options.repoName)) {
    setupSteps.push({
      kind: PublishWorkflowStepKind.BuildNxVersionActions,
      name: '🏗️ Build smoo Nx version actions',
    });
  }
  const releaseSteps: PublishWorkflowStepInput[] = [
    { kind: PublishWorkflowStepKind.TagRelease, name: '🏷️ Tag release' },
    {
      kind: PublishWorkflowStepKind.PublishRelease,
      name: `📦 Publish release (${versionMode})`,
    },
  ];
  if (options.deploy === true) {
    releaseSteps.push({
      kind: PublishWorkflowStepKind.DeployProduction,
      name: '🚀 Deploy production',
      condition: 'deploy-production',
    });
  }
  return {
    steps: numberWorkflowSteps([
      ...setupSteps,
      {
        kind: PublishWorkflowStepKind.RepairPendingReleases,
        name: '🧯 Repair pending releases',
      },
      // Plan first, gate second, bump third. Lint and test hash the source, so
      // running them BEFORE the version commit means their task hashes match
      // the ones ci already computed for the same source — the publish reuses
      // that cache instead of re-running 189 tasks. Build stays after the bump
      // on purpose: an artifact built from pre-bump sources would ship the
      // previous version string.
      { kind: PublishWorkflowStepKind.PlanRelease, name: '🧭 Plan release', id: 'plan' },
      {
        kind: PublishWorkflowStepKind.CheckManagedMonorepoFiles,
        name: '✅ Check managed monorepo files',
        condition: 'plan-mode-not-none',
      },
      {
        kind: PublishWorkflowStepKind.Lint,
        name: '🔍 Lint',
        condition: 'plan-mode-not-none',
        nxTarget: 'lint',
      },
      {
        kind: PublishWorkflowStepKind.UnitTests,
        name: '🧪 Unit Tests',
        condition: 'plan-mode-not-none',
        nxTarget: 'test',
      },
      { kind: PublishWorkflowStepKind.VersionRelease, name: '🔢 Version release', id: 'version' },
      {
        kind: PublishWorkflowStepKind.Build,
        name: `🔨 Build (${versionMode})`,
        condition: 'version-mode-not-none',
        nxTarget: 'build',
      },
      { kind: PublishWorkflowStepKind.UploadTraceDbs, name: '📎 Upload trace DBs', condition: 'failure' },
      {
        kind: PublishWorkflowStepKind.ValidateMonorepoConfig,
        name: `✅ Validate monorepo config (${versionMode})`,
        condition: 'version-mode-not-none',
      },
      ...releaseSteps,
      {
        kind: PublishWorkflowStepKind.SaveNixDevenv,
        name: '🧹 Cleanup and cache Nix/devenv',
        condition: 'always',
      },
    ]),
  };
}

/**
 * Repos that deploy but own no release packages. Build, lint and test are not
 * dropped safety: `nx-deploy --verify` runs all three before it deploys.
 */
function defineDeployOnlyWorkflowSteps(options: PublishWorkflowDefinitionOptions): PublishWorkflowStep[] {
  return numberWorkflowSteps([
    { kind: PublishWorkflowStepKind.Checkout, name: '📥 Checkout' },
    ...(options.cargoCredentials !== undefined
      ? [{ kind: PublishWorkflowStepKind.CargoCredentials, name: CARGO_CREDENTIALS_STEP_NAME }]
      : []),
    ...(options.sourceCheckouts?.length
      ? [{ kind: PublishWorkflowStepKind.SourceCheckouts, name: '📦 Check out sibling sources' }]
      : []),
    { kind: PublishWorkflowStepKind.SetupDevenv, name: '🧱 Setup Nix/devenv', id: 'setup' },
    {
      kind: PublishWorkflowStepKind.DeployProduction,
      name: '🚀 Deploy production',
      condition: 'deploy-production-standalone',
    },
    { kind: PublishWorkflowStepKind.UploadTraceDbs, name: '📎 Upload trace DBs', condition: 'failure' },
    {
      kind: PublishWorkflowStepKind.SaveNixDevenv,
      name: '🧹 Cleanup and cache Nix/devenv',
      condition: 'always',
    },
  ]);
}

function numberWorkflowSteps(steps: PublishWorkflowStepInput[]): PublishWorkflowStep[] {
  return steps.map((step, index) => ({ ...step, number: index + 2 }));
}

export async function runPublishWorkflow(
  workflow: PublishWorkflowDefinition,
  context: PublishWorkflowRunContext,
): Promise<PublishWorkflowRunResult> {
  let setupOutputs: PublishWorkflowSetupOutputs = { nixCacheHit: '', devenvCacheHit: '' };
  let version: PublishWorkflowVersionOutputs = { mode: 'none', projects: [] };
  let plan: PublishWorkflowVersionOutputs = { mode: 'none', projects: [] };
  let failed = false;
  let failure: unknown;
  for (const step of workflow.steps) {
    if (!shouldRunStep(step, version, failed, context.inputs, plan)) {
      continue;
    }
    try {
      switch (step.kind) {
        case PublishWorkflowStepKind.Checkout:
          await context.callbacks.checkout();
          break;
        case PublishWorkflowStepKind.SourceCheckouts:
        case PublishWorkflowStepKind.CargoCredentials:
          // The generated job runs these setup shells; runtime simulation has no callback.
          break;
        case PublishWorkflowStepKind.SetupDevenv:
          setupOutputs = await context.callbacks.setupDevenv();
          break;
        case PublishWorkflowStepKind.ConfigureReleaseAuthor:
          await context.callbacks.configureReleaseAuthor();
          break;
        case PublishWorkflowStepKind.BuildNxVersionActions:
          await context.callbacks.buildNxVersionActions();
          break;
        case PublishWorkflowStepKind.RepairPendingReleases:
          await context.callbacks.repairPendingReleases({
            dryRun: context.inputs.dryRun,
          });
          break;
        case PublishWorkflowStepKind.PlanRelease:
          plan = context.callbacks.planRelease
            ? await context.callbacks.planRelease({ bump: context.inputs.bump })
            : await context.callbacks.versionRelease({ bump: context.inputs.bump, dryRun: true });
          break;
        case PublishWorkflowStepKind.VersionRelease:
          version = await context.callbacks.versionRelease(context.inputs);
          break;
        case PublishWorkflowStepKind.CheckManagedMonorepoFiles:
          await context.callbacks.checkManagedMonorepoFiles();
          break;
        case PublishWorkflowStepKind.Build:
        case PublishWorkflowStepKind.Lint:
        case PublishWorkflowStepKind.UnitTests:
          if (!step.nxTarget) {
            throw new Error(`Workflow step ${step.kind} is missing an Nx target.`);
          }
          // Lint and test run before the bump exists, so they select from the
          // plan; build runs after it and selects from the written version.
          await context.callbacks.nxRunMany({
            target: step.nxTarget,
            projects: step.kind === PublishWorkflowStepKind.Build ? version.projects : plan.projects,
          });
          break;
        case PublishWorkflowStepKind.UploadTraceDbs:
          await context.callbacks.uploadTraceDbs();
          break;
        case PublishWorkflowStepKind.ValidateMonorepoConfig:
          await context.callbacks.validateMonorepoConfig();
          break;
        case PublishWorkflowStepKind.TagRelease:
          await context.callbacks.tagRelease({ dryRun: context.inputs.dryRun });
          break;
        case PublishWorkflowStepKind.PublishRelease:
          await context.callbacks.publishRelease({
            bump: context.inputs.bump,
            dryRun: context.inputs.dryRun,
          });
          break;
        case PublishWorkflowStepKind.DeployProduction:
          await context.callbacks.deployProduction();
          break;
        case PublishWorkflowStepKind.SaveNixDevenv:
          await context.callbacks.saveNixDevenv(setupOutputs);
          break;
      }
    } catch (error) {
      failed = true;
      failure = error;
    }
  }
  if (failure) {
    throw failure;
  }
  return { version, failed };
}

function shouldRunStep(
  step: PublishWorkflowStep,
  version: PublishWorkflowVersionOutputs,
  failed: boolean,
  inputs: PublishWorkflowInputs,
  plan: PublishWorkflowVersionOutputs = version,
): boolean {
  if (step.condition === 'plan-mode-not-none') {
    return plan.mode !== 'none';
  }
  if (step.condition === 'version-mode-not-none') {
    return version.mode !== 'none';
  }
  if (step.condition === 'deploy-production') {
    return version.mode !== 'none' && inputs.deployStage === 'production' && !inputs.dryRun;
  }
  if (step.condition === 'deploy-production-standalone') {
    return inputs.deployStage === 'production' && !inputs.dryRun;
  }
  if (step.condition === 'failure') {
    return failed;
  }
  return true;
}

/**
 * The workflow as this generator composes it. The consumer's own formatter has
 * the last word on the bytes that land on disk — see `formatManagedContent` —
 * so nothing here encodes one repository's Prettier preferences.
 */
export function renderPublishWorkflowYaml(options: PublishWorkflowDefinitionOptions = {}): string {
  if (options.release === false) {
    const steps = definePublishWorkflow(options).steps;
    const rendered =
      skipsPublishHandoff(options) && options.platformProducer !== undefined
        ? renderSingleJobPublishWorkflowSteps(steps, options)
        : renderPublishWorkflowSteps(steps, options);
    return `${renderPublishWorkflowHeader(options)}${rendered}`;
  }
  if (hasMacosPlatformTargets(options) && !skipsPublishHandoff(options)) {
    return renderPlatformPublishWorkflowYaml(options);
  }
  // A linux-cross producer runs the Apple targets on the publisher's own
  // runner. Splitting jobs then buys nothing and costs a real transfer: the
  // outputs get tarred, uploaded, downloaded into a second checkout, and two
  // more devenv setups pay for themselves twice. One job, no artifacts.
  if (
    hasMacosPlatformTargets(options) ||
    hasLinuxPlatformTargets(options) ||
    (skipsPublishHandoff(options) && options.platformProducer !== undefined)
  ) {
    return `${renderPublishWorkflowHeader(options)}${renderSingleJobPublishWorkflowSteps(
      definePublishWorkflow(options).steps,
      options,
    )}`;
  }
  return `${renderPublishWorkflowHeader(options)}${renderPublishWorkflowSteps(definePublishWorkflow(options).steps, options)}`;
}

function renderPublishWorkflowHeader(options: PublishWorkflowDefinitionOptions): string {
  const dryRunDescription =
    options.release === false
      ? 'Skip the deploy and report what would run.'
      : 'Run release commands without writing versions, tags, publishes, or GitHub Releases.';
  const bumpInput =
    options.release === false
      ? ''
      : `
      bump:
        type: choice
        description:
          Use auto for conventional commits, or force a semver bump. Prerelease publishes to next; all others publish to
          latest.
        options: [auto, patch, minor, major, prerelease]
        default: auto
      projects:
        type: string
        description:
          Comma-separated Nx projects to release, or all for every owned release package. Blank releases package-local
          changes since the last release, whatever the bump mode is.
        default: ''`;
  const deployInput =
    options.deploy === true
      ? `
      deploy_stage:
        type: choice
        description: Deploy live systems after a successful publish.
        options: [none, production]
        default: none`
      : '';
  return `name: Publish

on:
  workflow_dispatch:
    inputs:${bumpInput}
      dry_run:
        type: boolean
        description: ${dryRunDescription}
        default: false${deployInput}

permissions:
  contents: write
  id-token: write

concurrency:
  group: release-${githubExpression('github.ref')}
  cancel-in-progress: false

defaults:
  run:
    working-directory: tooling/direnv

jobs:
  publish:
${options.release === false ? renderRunsOnLine(options.runsOn) : publishJobRunsOnLine(options)}
    timeout-minutes: ${options.platformTargetGlobs?.length ? 90 : 45}
    env:
      LMAO_GIT_REVISION: ${githubExpression('github.sha')}
      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, options.release === false ? 'internal' : publisherReach(options))}${cargoCredentialsJobEnv(options)}${privateNpmInstallJobEnv(options)}
    steps:
`;
}

function renderPublishWorkflowSteps(steps: PublishWorkflowStep[], options: PublishWorkflowDefinitionOptions): string {
  const lines: string[] = [];
  for (const step of steps) {
    lines.push(...sectionLinesBefore(step));
    lines.push(...commentLinesForStep(step));
    lines.push(...yamlLinesForStep(step, options));
    lines.push('');
  }
  return `${lines.join('\n').trimEnd()}\n`;
}

function sectionLinesBefore(step: PublishWorkflowStep): string[] {
  if (step.kind === PublishWorkflowStepKind.Checkout) {
    return ['      # --- Setup --------------------------------------------------------------', ''];
  }
  if (step.kind === PublishWorkflowStepKind.CheckManagedMonorepoFiles) {
    return [
      '      # --- Validation ---------------------------------------------------------',
      '',
      '      # Release validation intentionally does not restore persisted Nx task',
      '      # cache. Nx may reuse tasks produced earlier in this same job, but publish',
      '      # never relies on task outputs restored from CI cache. version runs before',
      '      # validation so the commit completed below is the commit that was checked.',
      '',
    ];
  }
  if (step.kind === PublishWorkflowStepKind.TagRelease) {
    return ['      # --- Release ------------------------------------------------------------', ''];
  }
  if (step.kind === PublishWorkflowStepKind.SaveNixDevenv) {
    return ['      # --- Cleanup ------------------------------------------------------------', ''];
  }
  return [];
}

function commentLinesForStep(step: PublishWorkflowStep): string[] {
  if (step.kind === PublishWorkflowStepKind.Checkout) {
    return ['      # Step 1: GitHub adds "Set up job" automatically', '      # Step 2'];
  }
  if (step.kind === PublishWorkflowStepKind.SetupDevenv) {
    return [
      `      # Step ${step.number}. Composite action internals do not affect top-level job step`,
      '      # anchors; update these comments if top-level steps move.',
    ];
  }
  return [`      # Step ${step.number}`];
}

/** The setup-devenv step's `uses` and the scope its task records start from: a release's tests are CI's. */
function setupDevenvUsesLines(): string[] {
  return [
    '        uses: ./.github/actions/setup-devenv',
    '        with:',
    `          records-workflow: ${CI_WORKFLOW_NAME}`,
    `          records-job: ${CI_JOB_ID}`,
  ];
}

function yamlLinesForStep(step: PublishWorkflowStep, options: PublishWorkflowDefinitionOptions): string[] {
  switch (step.kind) {
    case PublishWorkflowStepKind.Checkout:
      return [
        `      - name: ${step.name}`,
        `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
        '        with:',
        '          fetch-depth: 0',
        ...(options.release === false
          ? ['          persist-credentials: false']
          : [
              '          # smoo publish and pending-release repair push release refs.',
              '          persist-credentials: true',
            ]),
      ];
    case PublishWorkflowStepKind.SourceCheckouts:
      return siblingSourceCheckoutStepLines(options);
    case PublishWorkflowStepKind.CargoCredentials:
      return cargoCredentialsStepLines(options);
    case PublishWorkflowStepKind.SetupDevenv:
      return [`      - name: ${step.name}`, '        id: setup', ...setupDevenvUsesLines()];
    case PublishWorkflowStepKind.ConfigureReleaseAuthor:
      return [
        `      - name: ${step.name}`,
        '        run:',
        '          git config user.name "github-actions[bot]" && git config user.email',
        '          "41898282+github-actions[bot]@users.noreply.github.com"',
      ];
    case PublishWorkflowStepKind.BuildNxVersionActions:
      return [
        `      - name: ${step.name}`,
        '        # Nx Release loads @smoothbricks/nx-plugin/version-actions through the',
        '        # export map in its own node process, and versioning runs before the',
        '        # build phase, so the hook must exist in dist first. Downstream',
        '        # consumers install the published package and skip this bootstrap.',
        '        #',
        '        # `nx` cannot do it: the project graph loads this very plugin, so',
        '        # `nx build nx-plugin` deadlocks on the executor it is building.',
        '        # ttsc needs only the package tsconfig -- the bootstrap the shell entry',
        '        # runs (tooling/direnv/enter-shell.ts) -- and emits as the typescript-emit',
        '        # executor does (EMIT_OVERRIDES), so dist holds no build info.',
        '        working-directory: packages/4-devtools/nx-plugin',
        '        run: bun ../../../tooling/ttsc-emit.ts',
      ];
    case PublishWorkflowStepKind.RepairPendingReleases:
      return [
        `      - name: ${step.name}`,
        ...privateNpmPublisherStepEnv(options),
        `        run: smoo release repair-pending --dry-run "${githubExpression('inputs.dry_run')}"`,
      ];
    case PublishWorkflowStepKind.PlanRelease:
      // The same selection the bump will make, computed without writing: the
      // gates need `mode` and `projects` before any version commit exists.
      return [
        `      - name: ${step.name}`,
        '        id: plan',
        '        env:',
        `          SMOO_RELEASE_PROJECTS: ${githubExpression('inputs.projects')}`,
        '        run:',
        `          smoo release version --bump "${githubExpression('inputs.bump')}" --projects "$SMOO_RELEASE_PROJECTS" --dry-run "true" --github-output`,
        '          "$GITHUB_OUTPUT"',
      ];
    case PublishWorkflowStepKind.VersionRelease:
      return [
        `      - name: ${step.name}`,
        '        id: version',
        '        env:',
        `          SMOO_RELEASE_PROJECTS: ${githubExpression('inputs.projects')}`,
        '        run:',
        `          smoo release version --bump "${githubExpression('inputs.bump')}" --projects "$SMOO_RELEASE_PROJECTS" --dry-run "${githubExpression('inputs.dry_run')}" --github-output`,
        '          "$GITHUB_OUTPUT"',
      ];
    case PublishWorkflowStepKind.CheckManagedMonorepoFiles:
      // Drift is derived state with its own remediation PR; publishing only
      // blocks on actual package issues (smoo monorepo validate).
      return conditionalRunStep(step, 'smoo monorepo check --warn');
    case PublishWorkflowStepKind.Build:
      return conditionalRunStep(
        step,
        `smoo github-ci nx-run-many --targets build --projects "${githubExpression('steps.version.outputs.projects')}" ${RELEASE_BUILD_ARGUMENT}`,
      );
    case PublishWorkflowStepKind.Lint:
      return conditionalRunStep(
        step,
        `smoo github-ci nx-run-many --targets lint --projects "${githubExpression('steps.plan.outputs.projects')}"`,
      );
    case PublishWorkflowStepKind.UnitTests:
      return conditionalRunStep(
        step,
        `smoo github-ci nx-run-many --targets test --projects "${githubExpression('steps.plan.outputs.projects')}"`,
      );
    case PublishWorkflowStepKind.UploadTraceDbs:
      return artifactStepLines(
        options.actionsProvider,
        step.name,
        'upload',
        [
          `name: trace-results-${githubExpression('github.run_id')}`,
          'path: |',
          ...TRACE_DB_ARTIFACT_GLOBS.map((glob) => `  ${glob}`),
          'if-no-files-found: ignore',
          'retention-days: 14',
          'include-hidden-files: true',
        ],
        'failure()',
      );
    case PublishWorkflowStepKind.ValidateMonorepoConfig:
      // Scoped to the release's candidates: the build phase and the packed-package
      // checks cover what ships. Unscoped, validate compiled every project - on a
      // release touching no Rust that was 3m30 of the cowshed CLI on the critical
      // path, for a binary the release did not contain. The publish job repairs
      // pending releases before it publishes, so a pin at a tagged version the
      // registry still lacks is published by then (--repairs-pending).
      return conditionalRunStep(
        step,
        `smoo monorepo validate --projects "${githubExpression('steps.version.outputs.projects')}" --repairs-pending`,
      );
    case PublishWorkflowStepKind.TagRelease:
      return tagReleaseStepLines(step.name);
    case PublishWorkflowStepKind.PublishRelease:
      return [
        `      - name: ${step.name}`,
        ...privateNpmPublisherStepEnv(options),
        ...(options.privateNpm
          ? ['        # Private publication uses the declared registry and step-scoped publisher credential.']
          : [
              '        # smoo packs with Bun, then publishes tarballs with npm. Existing',
              '        # packages must already exist on npm and use trusted publishing/OIDC.',
              '        # Missing package names are bootstrapped locally before trust setup.',
            ]),
        `        run: smoo release publish --bump "${githubExpression('inputs.bump')}" --dry-run "${githubExpression('inputs.dry_run')}"`,
      ];
    case PublishWorkflowStepKind.DeployProduction:
      return deployProductionStep(step, options);
    case PublishWorkflowStepKind.SaveNixDevenv:
      return [
        `      - name: ${step.name}`,
        '        # success() is default; always() still saves GH Nix cache after a red job.',
        '        if: always()',
        '        uses: ./.github/actions/save-nix-devenv',
        '        with:',
        `          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`,
      ];
  }
}

/**
 * The one place release tags come into existence. Release candidates version
 * without tagging, so a candidate that fails Build, Lint, or Unit Tests leaves
 * no ref behind and the next run recomputes the same version cleanly. Tagging
 * here — after validation, immediately before the npm publish — preserves the
 * "tagged but not published" state that `smoo release repair-pending`
 * reconciles, because git and npm cannot be written atomically.
 */
function tagReleaseStepLines(name: string): string[] {
  return [
    `      - name: ${name}`,
    '        # Ordered before the publish below so an interrupted release stays',
    '        # detectable by the repair step at the top of this job on a later run.',
    '        # Concurrent workflow_dispatch runs serialize via concurrency; push races',
    '        # against local cowshed lands retry up to SMOO_RELEASE_PUSH_MAX_ATTEMPTS.',
    '        env:',
    "          SMOO_RELEASE_PUSH_MAX_ATTEMPTS: '5'",
    `        run: smoo release tag --dry-run "${githubExpression('inputs.dry_run')}"`,
  ];
}

function deployProductionStep(step: PublishWorkflowStep, options: PublishWorkflowDefinitionOptions): string[] {
  const conditionLines =
    step.condition === 'deploy-production-standalone'
      ? ["        if: ${{ inputs.deploy_stage == 'production' && inputs.dry_run != 'true' }}"]
      : [
          '        if:',
          "          ${{ steps.version.outputs.mode != 'none' && inputs.deploy_stage == 'production' && inputs.dry_run !=",
          "          'true' }}",
        ];
  return [
    `      - name: ${step.name}`,
    ...conditionLines,
    ...deployStepSecretEnvLines(options),
    '        run: smoo github-ci nx-deploy --stage production --mode run-many --verify --name "Deploy Production"',
  ];
}

function conditionalRunStep(step: PublishWorkflowStep, run: string): string[] {
  // A step gated on the plan must read the PLAN's mode: it runs before the
  // version step exists, and `steps.version.outputs.mode` is empty there, which
  // silently skips the gate rather than running it.
  const source = step.condition === 'plan-mode-not-none' ? 'plan' : 'version';
  return [`      - name: ${step.name}`, `        if: steps.${source}.outputs.mode != 'none'`, `        run: ${run}`];
}

function siblingSourceCheckoutStepLines(options: PublishWorkflowDefinitionOptions): string[] {
  const checkouts = options.sourceCheckouts;
  if (!checkouts?.length) {
    return [];
  }
  return sourceCheckoutsStepLines(
    { kind: CiWorkflowStepKind.SourceCheckouts, name: '📦 Check out sibling sources', number: 0 },
    checkouts,
  );
}

const CARGO_CREDENTIALS_STEP_NAME = 'Prepare Cargo credentials';

/**
 * One credential-helper install per job, because the helper is process
 * configuration and every later cargo fetch in that job resolves through it:
 * the release candidate, both native platform legs, and the final publish job
 * whose pending-release repair still builds historical versions from source.
 */
function cargoCredentialsStepLines(options: PublishWorkflowDefinitionOptions): string[] {
  const config = options.cargoCredentials;
  if (config === undefined) {
    return [];
  }
  return cargoCredentialStepLines(
    { kind: CiWorkflowStepKind.CargoCredentials, name: CARGO_CREDENTIALS_STEP_NAME, number: 0 },
    config,
  );
}

/**
 * Cargo credentials are job env, not step env: the helper reads its token at
 * call time from whichever later step runs the fetch, and build, lint, test
 * and platform-output builds all do. Narrowing it to the install step would
 * leave those fetches unauthenticated. Only `${{ secrets.NAME }}` is ever
 * rendered — no token value, URL, or argv. Malformed declarations throw here,
 * on every render path, rather than in CI.
 */
function cargoCredentialsJobEnv(options: PublishWorkflowDefinitionOptions): string {
  const rendered = cargoCredentialJobEnvLines(options.cargoCredentials).trimEnd();
  return rendered === '' ? '' : `\n${rendered}`;
}

/**
 * The remote caches are job env for the same reason: every Nx target in the job
 * reads the Nx cache and every Cargo build the mbx one, and a release build
 * that missed them would rebuild what CI already built for the identical
 * inputs. Only `${{ secrets.NAME }}` is rendered for a token. Malformed
 * declarations throw here, not in CI.
 */
function remoteCacheJobEnv(options: PublishWorkflowDefinitionOptions, reach: CacheReach): string {
  const rendered = (
    remoteCacheJobEnvLines(options.remoteCache, reach) + mbxRemoteJobEnvLines(options.mbxRemote, reach)
  ).trimEnd();
  return rendered === '' ? '' : `\n${rendered}`;
}

function renderSingleJobPublishWorkflowSteps(
  steps: PublishWorkflowStep[],
  options: PublishWorkflowDefinitionOptions,
): string {
  const lines: string[] = [];
  const handoffSkipped = skipsPublishHandoff(options);
  // The declared producer runs only in a job that skips the publish handoff; any other
  // single job renders without it, and so without its environment.
  const producer = handoffSkipped ? options.platformProducer : undefined;
  const crossOnThisRunner = handoffSkipped && hasMacosPlatformTargets(options);
  let stepNumber = 2;
  for (const step of steps) {
    const numberedStep = { ...step, number: stepNumber++ };
    lines.push(...sectionLinesBefore(numberedStep));
    lines.push(...commentLinesForStep(numberedStep));
    lines.push(...yamlLinesForStep(numberedStep, options));
    lines.push('');
    if (producer && step.kind === PublishWorkflowStepKind.Checkout) {
      // A declared producer always runs, even when the graph selects no platform family.
      lines.push(`      # Step ${stepNumber++}`, ...platformProducerPreflightStepLines(producer), '');
    }
    if (
      step.kind === PublishWorkflowStepKind.Build &&
      (hasMacosPlatformTargets(options) || hasLinuxPlatformTargets(options))
    ) {
      lines.push(
        `      # Step ${stepNumber++}`,
        '      - name: 🐧 Build supplemental Linux targets',
        "        if: steps.version.outputs.mode != 'none'",
        '        run:',
        `          smoo github-ci nx-run-many --targets "${LINUX_PLATFORM_TARGET_GLOBS.join(
          ',',
        )}" --projects "${githubExpression('steps.version.outputs.projects')}" ${RELEASE_BUILD_ARGUMENT}`,
        '',
      );
      if (crossOnThisRunner) {
        lines.push(
          `      # Step ${stepNumber++}`,
          '      - name: 🍎 Build selected macOS and iOS release outputs',
          "        if: steps.version.outputs.mode != 'none'",
          '        run:',
          `          smoo github-ci nx-run-many --targets "${macosPlatformFamilies(options).join(
            ',',
          )}" --projects "${githubExpression('steps.version.outputs.projects')}" ${RELEASE_BUILD_ARGUMENT}`,
          '',
        );
      }
    }
  }
  return `${mergeProducerStepEnvironment(lines, producer).join('\n').trimEnd()}\n`;
}

function renderPlatformPublishWorkflowYaml(options: PublishWorkflowDefinitionOptions): string {
  const deployInput =
    options.deploy === true
      ? `
      deploy_stage:
        type: choice
        description: Deploy live systems after a successful publish.
        options: [none, production]
        default: none`
      : '';
  const steps = definePublishWorkflow(options).steps;
  return `name: Publish

on:
  workflow_dispatch:
    inputs:
      bump:
        type: choice
        description:
          Use auto for conventional commits, or force a semver bump. Prerelease publishes to next; all others publish to
          latest.
        options: [auto, patch, minor, major, prerelease]
        default: auto
      projects:
        type: string
        description:
          Comma-separated Nx projects to release, or all for every owned release package. Blank releases package-local
          changes since the last release, whatever the bump mode is.
        default: ''
      dry_run:
        type: boolean
        description: Run release commands without writing versions, tags, publishes, or GitHub Releases.
        default: false${deployInput}

permissions:
  contents: read

concurrency:
  group: release-${githubExpression('github.ref')}
  cancel-in-progress: false

defaults:
  run:
    working-directory: tooling/direnv

jobs:${renderMacosDevenvJob(options)}
  linux-release-candidate:
${renderRunsOnLine(options.runsOn)}
    timeout-minutes: 90
    permissions:
      contents: write
      id-token: ${options.remoteCache?.auth === 'oidc' ? 'write' : 'none'}
    outputs:
      mode: ${githubExpression('steps.version.outputs.mode')}
      release-sha: ${githubExpression('steps.release-state.outputs.sha')}${
        hasLinuxCrossMacosVerify(options)
          ? `\n      macos-has-uncached: ${githubExpression('steps.macos-verify-plan.outputs.has-uncached')}`
          : ''
      }
    env:
      LMAO_GIT_REVISION: ${githubExpression('github.sha')}
      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, 'internal')}${cargoCredentialsJobEnv(options)}${privateNpmInstallJobEnv(options)}
    steps:
${renderLinuxReleaseCandidateSteps(steps, options)}${
    usesSingleLinuxCrossCandidate(options)
      ? ''
      : `

  macos-platform:
${renderMacosJobHeaderLines(options)}
    timeout-minutes: 90
    permissions:
      contents: read
      id-token: ${options.remoteCache?.auth === 'oidc' ? 'write' : 'none'}
    env:
      LMAO_GIT_REVISION: ${githubExpression('github.sha')}
      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, 'public')}${cargoCredentialsJobEnv(options)}${privateNpmInstallJobEnv(options)}
    steps:
${renderMacosPlatformSteps(options)}`
  }${renderMacosVerifyJob(options)}

  publish-on-linux:
    needs: [${publishJobNeeds(options).join(', ')}]
${publishJobRunsOnLine(options)}
    timeout-minutes: 90${
      hasLinuxCrossMacosVerify(options)
        ? `\n    if: ${githubExpression("!cancelled() && needs.linux-release-candidate.result == 'success' && (needs.macos-verify.result == 'success' || needs.macos-verify.result == 'skipped')")}`
        : ''
    }
    permissions:
      contents: write
      id-token: write
    env:
      LMAO_GIT_REVISION: ${githubExpression('github.sha')}
      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, publisherReach(options))}${cargoCredentialsJobEnv(options)}${privateNpmInstallJobEnv(options)}
    steps:
${renderFinalLinuxPublishSteps(options)}
`;
}

function renderLinuxReleaseCandidateSteps(
  steps: PublishWorkflowStep[],
  options: PublishWorkflowDefinitionOptions,
): string {
  const lines: string[] = [];
  const linuxCross = usesSingleLinuxCrossCandidate(options);
  const producer = linuxCross ? options.platformProducer : undefined;
  let stepNumber = 2;
  for (const step of steps) {
    if (
      step.kind === PublishWorkflowStepKind.RepairPendingReleases ||
      step.kind === PublishWorkflowStepKind.TagRelease ||
      step.kind === PublishWorkflowStepKind.PublishRelease ||
      step.kind === PublishWorkflowStepKind.DeployProduction ||
      step.kind === PublishWorkflowStepKind.SaveNixDevenv
    ) {
      continue;
    }
    lines.push(...sectionLinesBefore(step));
    if (step.kind === PublishWorkflowStepKind.Checkout) {
      lines.push('      # Step 1: GitHub adds "Set up job" automatically', `      # Step ${stepNumber}`);
    } else if (step.kind === PublishWorkflowStepKind.SetupDevenv) {
      lines.push(
        `      # Step ${stepNumber}. Composite action internals do not affect top-level job step`,
        '      # anchors; update these comments if top-level steps move.',
      );
    } else {
      lines.push(`      # Step ${stepNumber}`);
    }
    if (step.kind === PublishWorkflowStepKind.Checkout) {
      lines.push(
        `      - name: ${step.name}`,
        `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
        '        with:',
        `          ref: ${githubExpression('github.sha')}`,
        '          fetch-depth: 0',
        '          # Prebuilt repair planning (build-platform-outputs / build-repair-outputs)',
        '          # fetches the release branch and tags from origin. This job pushes nothing,',
        '          # but a private origin refuses that fetch without the checkout credential.',
        '          persist-credentials: true',
      );
    } else if (step.kind === PublishWorkflowStepKind.Build) {
      lines.push(
        `      - name: ${step.name}`,
        "        if: steps.version.outputs.mode != 'none'",
        '        run:',
        `          smoo github-ci nx-run-many --targets build --projects "${githubExpression(
          'steps.version.outputs.projects',
        )}" ${RELEASE_BUILD_ARGUMENT} --collect-outputs "${githubExpression('runner.temp')}/release-build-outputs"`,
      );
    } else {
      lines.push(...yamlLinesForStep(step, options));
    }
    stepNumber += 1;
    if (producer && step.kind === PublishWorkflowStepKind.Checkout) {
      lines.push('', `      # Step ${stepNumber++}`, ...platformProducerPreflightStepLines(producer));
    }
    if (step.kind === PublishWorkflowStepKind.VersionRelease) {
      lines.push(
        '',
        `      # Step ${stepNumber}`,
        '      - name: 🔒 Capture candidate release SHA',
        '        id: release-state',
        '        run: echo "sha=$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"',
      );
      stepNumber += 1;
    }
    if (step.kind === PublishWorkflowStepKind.Build && hasLinuxPlatformTargets(options)) {
      lines.push(
        '',
        `      # Step ${stepNumber}`,
        '      - name: 🐧 Build supplemental Linux targets',
        "        if: steps.version.outputs.mode != 'none'",
        '        run:',
        `          smoo github-ci nx-run-many --targets "${LINUX_PLATFORM_TARGET_GLOBS.join(
          ',',
        )}" --projects "${githubExpression(
          'steps.version.outputs.projects',
        )}" ${RELEASE_BUILD_ARGUMENT} --collect-outputs "${githubExpression('runner.temp')}/linux-platform-outputs"`,
      );
      stepNumber += 1;
    }
    if (step.kind === PublishWorkflowStepKind.Build && linuxCross) {
      const repairLinuxArg = hasLinuxPlatformTargets(options)
        ? ` --repair-linux-targets "${LINUX_PLATFORM_TARGET_GLOBS.join(',')}"`
        : '';
      lines.push(
        '',
        `      # Step ${stepNumber++}`,
        '      - name: 🍎 Build selected macOS and iOS release outputs',
        '        id: platform-outputs',
        '        env:',
        `          SMOO_RELEASE_PROJECTS: ${githubExpression('inputs.projects')}`,
        '        run:',
        `          smoo release build-platform-outputs --bump "${githubExpression(
          'inputs.bump',
        )}" --projects "$SMOO_RELEASE_PROJECTS" --ref "${githubExpression('github.sha')}" --targets "${macosPlatformTargetSelector(options)}" --output`,
        `          "${githubExpression('runner.temp')}/macos-platform-outputs" --repair-outputs "${githubExpression('runner.temp')}/repair-build-outputs"${repairLinuxArg} --github-output "$GITHUB_OUTPUT"`,
      );
      if (hasLinuxCrossMacosVerify(options)) {
        lines.push(
          '',
          `      # Step ${stepNumber++}`,
          '      - name: 🧱 Build macOS verification workspace outputs',
          "        if: steps.version.outputs.mode != 'none'",
          '        run:',
          `          smoo github-ci nx-run-many --targets build ${RELEASE_BUILD_ARGUMENT} --collect-outputs "${githubExpression('runner.temp')}/macos-platform-outputs/verify-build"`,
        );
        const darwinArchives = (options.crossTestArchives ?? []).filter((a) => a.triple.endsWith('-apple-darwin'));
        const darwinGoManifests = (options.goCrossTestManifests ?? []).filter((m) =>
          m.triple.endsWith('-apple-darwin'),
        );
        if (darwinArchives.length > 0) {
          lines.push(
            '',
            `      # Step ${stepNumber++}`,
            '      - name: 🎯 Build macOS cross-target Rust test archives',
            "        if: steps.version.outputs.mode != 'none'",
            '        run:',
            `          smoo github-ci nx-run-many --targets "${darwinArchives.map((a) => cargoCrossTestArchiveTargetName(a.triple)).join(',')}" --collect-outputs "${githubExpression('runner.temp')}/macos-platform-outputs/cross-tests"`,
          );
        }
        if (darwinGoManifests.length > 0) {
          lines.push(
            '',
            `      # Step ${stepNumber++}`,
            '      - name: 🐹 Build macOS cross-target Go test binaries',
            "        if: steps.version.outputs.mode != 'none'",
            '        run:',
            `          smoo github-ci nx-run-many --targets "${[...new Set(darwinGoManifests.map((m) => m.target))].join(',')}" --collect-outputs "${githubExpression('runner.temp')}/macos-platform-outputs/go-tests"`,
          );
        }
        const archiveArgs = darwinArchives.map((a) => ` --archive "@workspace:${a.path}"`).join('');
        const goTestArgs = darwinGoManifests.map((m) => ` --go-tests "${m.project}:${m.path}"`).join('');
        const hasCrossTests = darwinArchives.length > 0 || darwinGoManifests.length > 0;
        lines.push(
          '',
          `      # Step ${stepNumber++}`,
          '      - name: 📋 Plan macOS platform test manifest',
          '        id: macos-verify-plan',
          hasCrossTests
            ? "        if: steps.version.outputs.mode != 'none'"
            : "        if: steps.platform-outputs.outputs.projects != ''",
          '        working-directory: .',
          '        run:',
          `          node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-platform-test-runner.js plan --target aarch64-apple-darwin --source-sha "${githubExpression('github.sha')}" --runtime-tag "${macosRuntimeTag(options)}" --github-output "$GITHUB_OUTPUT" --projects "${githubExpression('steps.platform-outputs.outputs.projects')}"${archiveArgs}${goTestArgs} --output "${githubExpression('runner.temp')}/macos-platform-outputs/platform-test-manifest.json" --stage-runner "${githubExpression('runner.temp')}/macos-platform-outputs/platform-test-runner.mjs"`,
        );
      }
    } else if (step.kind === PublishWorkflowStepKind.Build) {
      const linuxTargetsArg = hasLinuxPlatformTargets(options)
        ? ` --linux-targets "${LINUX_PLATFORM_TARGET_GLOBS.join(',')}"`
        : '';
      lines.push(
        '',
        `      # Step ${stepNumber++}`,
        '      - name: 🛠️ Build pending repair outputs',
        '        run:',
        `          smoo release build-repair-outputs --ref "${githubExpression('github.sha')}" --output "${githubExpression('runner.temp')}/repair-build-outputs"${linuxTargetsArg}`,
      );
    }
    lines.push('');
  }
  lines.push(
    '      # --- Candidate transfer --------------------------------------------------',
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 📦 Bundle validated release state',
    '        run:',
    `          mkdir -p "${githubExpression('runner.temp')}/publish-release-state" && git bundle create`,
    `          "${githubExpression('runner.temp')}/publish-release-state/release-state.bundle" HEAD --tags && git rev-parse HEAD >`,
    `          "${githubExpression('runner.temp')}/publish-release-state/release-head"`,
    '',
    `      # Step ${stepNumber++}`,
    ...artifactStepLines(options.actionsProvider, '📤 Upload validated release state', 'upload', [
      `name: publish-release-state-${githubExpression('github.run_id')}`,
      `path: ${githubExpression('runner.temp')}/publish-release-state`,
      'if-no-files-found: error',
      'retention-days: 1',
    ]),
    '',
    `      # Step ${stepNumber++}`,
    ...artifactStepLines(
      options.actionsProvider,
      '📤 Upload validated build outputs',
      'upload',
      [
        `name: publish-release-outputs-${githubExpression('github.run_id')}`,
        `path: ${githubExpression('runner.temp')}/release-build-outputs`,
        'if-no-files-found: error',
        'retention-days: 1',
        'include-hidden-files: true',
      ],
      "steps.version.outputs.mode != 'none'",
    ),
  );
  if (hasLinuxPlatformTargets(options)) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      ...artifactStepLines(
        options.actionsProvider,
        '📤 Upload supplemental Linux outputs',
        'upload',
        [
          `name: publish-linux-outputs-${githubExpression('github.run_id')}`,
          `path: ${githubExpression('runner.temp')}/linux-platform-outputs`,
          'if-no-files-found: error',
          'retention-days: 1',
          'include-hidden-files: true',
        ],
        "steps.version.outputs.mode != 'none'",
      ),
    );
  }
  if (linuxCross) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      ...artifactStepLines(options.actionsProvider, '📤 Upload macOS platform outputs', 'upload', [
        `name: publish-macos-outputs-${githubExpression('github.run_id')}`,
        `path: ${githubExpression('runner.temp')}/macos-platform-outputs`,
        'if-no-files-found: error',
        'retention-days: 1',
        'include-hidden-files: true',
      ]),
    );
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    ...artifactStepLines(options.actionsProvider, '📤 Upload repair build outputs', 'upload', [
      `name: publish-repair-outputs-${githubExpression('github.run_id')}`,
      `path: ${githubExpression('runner.temp')}/repair-build-outputs`,
      'if-no-files-found: error',
      'retention-days: 1',
      'include-hidden-files: true',
    ]),
    '',
    '      # --- Cleanup ------------------------------------------------------------',
    '',
    `      # Step ${stepNumber}`,
    '      - name: 🧹 Cleanup and cache Nix/devenv',
    '        # success() is default; always() still saves GH Nix cache after a red job.',
    '        if: always()',
    '        uses: ./.github/actions/save-nix-devenv',
    '        with:',
    `          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`,
  );
  return mergeProducerStepEnvironment(lines, producer).join('\n').trimEnd();
}

function renderMacosPlatformSteps(options: PublishWorkflowDefinitionOptions): string {
  let stepNumber = 3;
  const lines = [
    '      # --- Setup --------------------------------------------------------------',
    '',
    '      # Step 1: GitHub adds "Set up job" automatically',
    '      # Step 2',
    '      - name: 📥 Checkout dispatch commit',
    `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
    '        with:',
    `          ref: ${githubExpression('github.sha')}`,
    '          fetch-depth: 0',
    '          # build-platform-outputs fetches the release branch and tags from origin',
    '          # (packages/4-devtools/cli/src/release/index.ts:335). This job pushes nothing, but a private origin refuses',
    '          # that fetch without the checkout credential, so it stays persisted.',
    '          persist-credentials: true',
  ];
  if (options.platformProducer) {
    lines.push('', `      # Step ${stepNumber++}`, ...platformProducerPreflightStepLines(options.platformProducer));
  }
  const macosCargoCredentials = cargoCredentialsStepLines(options);
  if (macosCargoCredentials.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...macosCargoCredentials);
  }
  const siblingSourceCheckouts = siblingSourceCheckoutStepLines(options);
  if (siblingSourceCheckouts.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...siblingSourceCheckouts);
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}. Composite action internals do not affect top-level job step`,
    '      # anchors; update these comments if top-level steps move.',
    '      - name: 🧱 Setup Nix/devenv',
    '        id: setup',
    ...setupDevenvUsesLines(),
    ...(macosPlatformArchitectures(options).length >= 2
      ? [`          cache-scope: macos-platform-${githubExpression('matrix.arch')}`]
      : []),
  );
  if (isSmoothBricksCodebasePackageName(options.repoName)) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      '      - name: 🏗️ Build smoo Nx version actions',
      '        # Nx Release loads @smoothbricks/nx-plugin/version-actions through the',
      '        # export map in its own node process, and versioning runs before the',
      '        # build phase, so the hook must exist in dist first. Downstream',
      '        # consumers install the published package and skip this bootstrap.',
      '        #',
      '        # `nx` cannot do it: the project graph loads this very plugin, so',
      '        # `nx build nx-plugin` deadlocks on the executor it is building.',
      '        # ttsc needs only the package tsconfig -- the bootstrap the shell entry',
      '        # runs (tooling/direnv/enter-shell.ts) -- and emits as the typescript-emit',
      '        # executor does (EMIT_OVERRIDES), so dist holds no build info.',
      '        working-directory: packages/4-devtools/nx-plugin',
      '        run: bun ../../../tooling/ttsc-emit.ts',
    );
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🤖 Configure release author',
    '        run:',
    '          git config user.name "github-actions[bot]" && git config user.email',
    '          "41898282+github-actions[bot]@users.noreply.github.com"',
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🔢 Version release',
    '        id: version',
    '        env:',
    `          SMOO_RELEASE_PROJECTS: ${githubExpression('inputs.projects')}`,
    '        run:',
    `          smoo release version --bump "${githubExpression('inputs.bump')}" --projects "$SMOO_RELEASE_PROJECTS" --dry-run "${githubExpression('inputs.dry_run')}" --github-output`,
    '          "$GITHUB_OUTPUT"',
  );
  const architectures = macosPlatformArchitectures(options);
  const isMatrix = architectures.length >= 2;
  const testArchitecture = macosTestArchitecture(architectures);
  const legLabel = isMatrix ? ` (${githubExpression('matrix.arch')})` : '';
  const testCondition =
    isMatrix && testArchitecture !== undefined
      ? `matrix.arch == '${testArchitecture}' && steps.platform-outputs.outputs.projects != ''`
      : `steps.platform-outputs.outputs.projects != ''`;
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    `      - name: 🍎 Build selected macOS and iOS release outputs${legLabel}`,
    '        id: platform-outputs',
    '        env:',
    `          SMOO_RELEASE_PROJECTS: ${githubExpression('inputs.projects')}`,
    '        run:',
    `          smoo release build-platform-outputs --bump "${githubExpression(
      'inputs.bump',
    )}" --projects "$SMOO_RELEASE_PROJECTS" --ref "${githubExpression('github.sha')}" --targets "${macosPlatformTargetSelector(options)}" --output`,
    `          "${githubExpression('runner.temp')}/macos-platform-outputs" --github-output "$GITHUB_OUTPUT"`,
  );
  if (options.platformProducer?.kind === 'linux-cross' && options.platformProducer.macosVerify === true) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      '      - name: 📋 Plan macOS platform test manifest',
      '        id: macos-verify-plan',
      '        run:',
      `          node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-platform-test-runner.js plan --target aarch64-apple-darwin --source-sha "${githubExpression('github.sha')}" --runtime-tag "${macosRuntimeTag(options)}" --github-output "$GITHUB_OUTPUT" --projects "${githubExpression('steps.platform-outputs.outputs.projects')}" --output "${githubExpression('runner.temp')}/macos-platform-outputs/platform-test-manifest.json"`,
    );
  }
  if (options.platformProducer?.kind !== 'linux-cross') {
    lines.push('', `      # Step ${stepNumber++}`, '      - name: 🧪 Unit test selected macOS and iOS packages');
    if (isMatrix) {
      lines.push(
        '        # Only the runner-native leg can execute what it built; the foreign',
        '        # architecture ships as an artifact without running here.',
      );
    }
    lines.push(
      `        if: ${testCondition}`,
      '        run:',
      '          smoo github-ci nx-run-many --targets test --projects',
      `          "${githubExpression('steps.platform-outputs.outputs.projects')}"`,
    );
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    ...artifactStepLines(options.actionsProvider, `📤 Upload macOS platform outputs${legLabel}`, 'upload', [
      `name: ${
        isMatrix
          ? `publish-macos-${githubExpression('matrix.arch')}-outputs-${githubExpression('github.run_id')}`
          : `publish-macos-outputs-${githubExpression('github.run_id')}`
      }`,
      `path: ${githubExpression('runner.temp')}/macos-platform-outputs`,
      'if-no-files-found: error',
      'retention-days: 1',
      'include-hidden-files: true',
    ]),
    '',
    '      # --- Cleanup ------------------------------------------------------------',
    '',
    `      # Step ${stepNumber}`,
    '      - name: 🧹 Cleanup and cache Nix/devenv',
    '        # success() is default; always() still saves GH Nix cache after a red job.',
    '        if: always()',
    '        uses: ./.github/actions/save-nix-devenv',
    '        with:',
    `          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`,
  );
  return mergeProducerStepEnvironment(lines, options.platformProducer).join('\n').trimEnd();
}

function renderFinalLinuxPublishSteps(options: PublishWorkflowDefinitionOptions): string {
  const mode = 'needs.linux-release-candidate.outputs.mode';
  let stepNumber = 2;
  const lines = [
    '      # --- Setup --------------------------------------------------------------',
    '',
    '      # Step 1: GitHub adds "Set up job" automatically',
    `      # Step ${stepNumber++}`,
    '      - name: 📥 Checkout dispatch commit',
    `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
    '        with:',
    `          ref: ${githubExpression('github.sha')}`,
    '          fetch-depth: 0',
    '          # smoo publish and pending-release repair push release refs.',
    '          persist-credentials: true',
  ];
  const publishCargoCredentials = cargoCredentialsStepLines(options);
  if (publishCargoCredentials.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...publishCargoCredentials);
  }
  const siblingSourceCheckouts = siblingSourceCheckoutStepLines(options);
  if (siblingSourceCheckouts.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...siblingSourceCheckouts);
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🧱 Setup Nix/devenv',
    '        # Pending release repair builds historical npm gaps before the current',
    '        # verified artifacts are restored, so this job still needs the full',
    '        # toolchain even though current release publishing is prebuilt-only.',
    '        id: setup',
    ...setupDevenvUsesLines(),
    '',
    `      # Step ${stepNumber++}`,
    ...artifactStepLines(options.actionsProvider, '📥 Download candidate artifacts', 'download', [
      `pattern: publish-*-${githubExpression('github.run_id')}`,
      `path: ${githubExpression('runner.temp')}/publish-artifacts`,
      'merge-multiple: false',
    ]),
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🤖 Configure release author',
    '        run:',
    '          git config user.name "github-actions[bot]" && git config user.email',
    '          "41898282+github-actions[bot]@users.noreply.github.com"',
  );
  if (isSmoothBricksCodebasePackageName(options.repoName)) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      '      - name: 🏗️ Build smoo Nx version actions',
      '        # Nx Release loads @smoothbricks/nx-plugin/version-actions through the',
      '        # export map in its own node process, and that export has no source',
      '        # condition, so the next-prerelease bump inside smoo release publish',
      '        # needs dist/version-actions.cjs on disk. Downstream consumers install',
      '        # the published package and skip this bootstrap.',
      '        #',
      '        # `nx` cannot do it: the project graph loads this very plugin, so',
      '        # `nx build nx-plugin` deadlocks on the executor it is building.',
      '        # ttsc needs only the package tsconfig -- the bootstrap the shell entry',
      '        # runs (tooling/direnv/enter-shell.ts) -- and emits as the typescript-emit',
      '        # executor does (EMIT_OVERRIDES), so dist holds no build info.',
      '        working-directory: packages/4-devtools/nx-plugin',
      '        run: bun ../../../tooling/ttsc-emit.ts',
    );
  }
  lines.push(
    '',
    '      # --- Repair -------------------------------------------------------------',
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🧯 Repair pending releases',
    '        run:',
    `          smoo release repair-pending --ref "${githubExpression('github.sha')}" --platform-outputs`,
    `          "${macosPlatformArtifactNames(options)
      .map((name) => `${githubExpression('runner.temp')}/publish-artifacts/${name}/repairs`)
      .join(',')}" --repair-outputs`,
    `          "${githubExpression('runner.temp')}/publish-artifacts/publish-repair-outputs-${githubExpression('github.run_id')}"`,
    `          --incoming-release-state`,
    `          "${githubExpression('runner.temp')}/publish-artifacts/publish-release-state-${githubExpression('github.run_id')}"`,
    `          --dry-run "${githubExpression('inputs.dry_run')}"`,
    '',
    `      # Step ${stepNumber++}`,
    '      - name: ♻️ Restore validated release state',
    `        run: smoo github-ci restore-release-state --dir "${githubExpression('runner.temp')}/publish-artifacts/publish-release-state-${githubExpression('github.run_id')}" --expected-sha "${githubExpression('needs.linux-release-candidate.outputs.release-sha')}"`,
  );
  lines.push(
    '',
    '      # --- Validation ---------------------------------------------------------',
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 📦 Apply verified Linux outputs',
    `        if: ${mode} != 'none'`,
    '        run:',
    `          smoo github-ci apply-outputs --source-sha "${githubExpression(
      'needs.linux-release-candidate.outputs.release-sha',
    )}"`,
    `          "${githubExpression('runner.temp')}/publish-artifacts/publish-release-outputs-${githubExpression(
      'github.run_id',
    )}"`,
  );
  if (hasLinuxPlatformTargets(options)) {
    lines.push(
      `          "${githubExpression('runner.temp')}/publish-artifacts/publish-linux-outputs-${githubExpression(
        'github.run_id',
      )}"`,
    );
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🍎 Apply verified macOS outputs',
    `        if: ${mode} != 'none'`,
    '        run:',
    `          smoo github-ci apply-outputs --source-sha "${githubExpression('github.sha')}"`,
    ...macosPlatformArtifactNames(options).map(
      (name) => `          "${githubExpression('runner.temp')}/publish-artifacts/${name}/current"`,
    ),
    '',
    '      # --- Release ------------------------------------------------------------',
    '',
    `      # Step ${stepNumber++}`,
    ...tagReleaseStepLines('🏷️ Tag release'),
    '',
    `      # Step ${stepNumber++}`,
    `      - name: 📦 Publish release (${githubExpression(mode)})`,
    ...privateNpmPublisherStepEnv(options),
    '        # Pack verified outputs; --prebuilt refuses missing artifacts rather than rebuilding.',
    ...(options.privateNpm
      ? ['        # Private publication uses the declared registry and step-scoped publisher credential.']
      : ['        # Public npm packages use trusted publishing/OIDC after local bootstrap.']),
    '        run:',
    '          smoo release publish --prebuilt',
    `          "${githubExpression('runner.temp')}/publish-artifacts/publish-release-outputs-${githubExpression(
      'github.run_id',
    )}"`,
    ...(hasLinuxPlatformTargets(options)
      ? [
          `          "${githubExpression('runner.temp')}/publish-artifacts/publish-linux-outputs-${githubExpression(
            'github.run_id',
          )}"`,
        ]
      : []),
    ...macosPlatformArtifactNames(options).map(
      (name) => `          "${githubExpression('runner.temp')}/publish-artifacts/${name}/current"`,
    ),
    `          --bump "${githubExpression('inputs.bump')}" --dry-run "${githubExpression('inputs.dry_run')}"`,
  );
  if (options.deploy === true) {
    lines.push(
      '',
      `      # Step ${stepNumber++}`,
      '      - name: 🚀 Deploy production',
      '        if:',
      "          ${{ needs.linux-release-candidate.outputs.mode != 'none' && inputs.deploy_stage == 'production' &&",
      "          inputs.dry_run != 'true' }}",
      ...deployStepSecretEnvLines(options),
      '        run: smoo github-ci nx-deploy --stage production --mode run-many --verify --name "Deploy Production"',
    );
  }
  lines.push(
    '',
    '      # --- Cleanup ------------------------------------------------------------',
    '',
    `      # Step ${stepNumber}`,
    '      - name: 🧹 Cleanup and cache Nix/devenv',
    '        if: always()',
    '        uses: ./.github/actions/save-nix-devenv',
    '        with:',
    `          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`,
  );
  return lines.join('\n').trimEnd();
}

function hasMacosPlatformTargets(options: PublishWorkflowDefinitionOptions): boolean {
  return MACOS_PLATFORM_TARGET_GLOBS.some((glob) => options.platformTargetGlobs?.includes(glob) === true);
}

/**
 * The architecture `macos-latest` runs natively. Only that leg can execute the
 * binaries it just built, so it owns the unit-test step; keep this beside the
 * `runs-on` label it describes.
 */
const MACOS_RUNNER_ARCHITECTURE = 'arm64';

function macosPlatformFamilies(options: PublishWorkflowDefinitionOptions): string[] {
  return MACOS_PLATFORM_TARGET_GLOBS.filter((glob) => options.platformTargetGlobs?.includes(glob) === true);
}

/**
 * One matrix leg per architecture. A single runner cannot overlap two platform
 * builds of one package: cargo holds an exclusive lock on the package's whole
 * `target/` directory, so extra Nx workers only queue behind it. Separate
 * runners have separate target directories, so the architectures compile in
 * parallel for real.
 */
function macosPlatformArchitectures(options: PublishWorkflowDefinitionOptions): string[] {
  if (options.platformProducer?.kind === 'linux-cross') return [];
  return hasMacosPlatformTargets(options) ? [...(options.macosPlatformArchitectures ?? [])] : [];
}

function macosTestArchitecture(architectures: readonly string[]): string | undefined {
  return architectures.includes(MACOS_RUNNER_ARCHITECTURE) ? MACOS_RUNNER_ARCHITECTURE : architectures[0];
}

function usesSingleLinuxCrossCandidate(options: PublishWorkflowDefinitionOptions): boolean {
  return options.platformProducer?.kind === 'linux-cross';
}

function hasLinuxCrossMacosVerify(options: PublishWorkflowDefinitionOptions): boolean {
  return (
    usesSingleLinuxCrossCandidate(options) &&
    hasMacosPlatformTargets(options) &&
    options.platformProducer?.macosVerify !== false
  );
}

function publishJobNeeds(options: PublishWorkflowDefinitionOptions): string[] {
  if (usesSingleLinuxCrossCandidate(options)) {
    return hasLinuxCrossMacosVerify(options)
      ? ['linux-release-candidate', 'macos-verify']
      : ['linux-release-candidate'];
  }
  return ['linux-release-candidate', 'macos-platform'];
}

/**
 * Lightweight macOS verification job paired with a linux-cross producer (auto-enabled whenever
 * cross-buildable macOS targets exist unless macosVerify is explicitly false).
 * Boots only outputs.testRuntimeProfile (bun, node, cargo-nextest, plus any repo-declared
 * smoo.testRuntime emulators) with zero compilers and zero Nx daemon startup, applies verified
 * Linux-built outputs through the staged standalone runner, and runs platform verification before
 * publish-on-linux publishes.
 */
function renderMacosVerifyJob(options: PublishWorkflowDefinitionOptions): string {
  if (!hasLinuxCrossMacosVerify(options)) return '';
  const runId = githubExpression('github.run_id');
  const temp = githubExpression('runner.temp');
  const mode = 'needs.linux-release-candidate.outputs.mode';
  const releaseSha = githubExpression('needs.linux-release-candidate.outputs.release-sha');
  const macosArtifacts = macosPlatformArtifactNames(options);
  const macosCurrentArgs = macosArtifacts
    .map((name) => `--optional-dir "${temp}/verify-artifacts/${name}/current"`)
    .join(' ');
  const primaryArtifact = `${temp}/verify-artifacts/${macosArtifacts[0]}`;
  const primaryManifest = `${primaryArtifact}/platform-test-manifest.json`;
  const primaryRunner = `${primaryArtifact}/platform-test-runner.mjs`;
  return `

  macos-verify:
    needs: [linux-release-candidate]
${macosRunsOnLine(options)}
    timeout-minutes: 30
    permissions:
      contents: read
      id-token: ${options.remoteCache?.auth === 'oidc' ? 'write' : 'none'}
    if: ${githubExpression("needs.linux-release-candidate.result == 'success' && needs.linux-release-candidate.outputs.mode != 'none' && needs.linux-release-candidate.outputs.macos-has-uncached != 'false'")}
    env:
      LMAO_GIT_REVISION: ${githubExpression('github.sha')}
      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, 'public')}${privateNpmInstallJobEnv(options)}
    steps:
      # Step 1: GitHub adds "Set up job" automatically
      # Step 2
      - name: 📥 Checkout dispatch commit
        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}
        with:
          ref: ${githubExpression('github.sha')}
          persist-credentials: false

      # Step 3
      - name: 🧱 Setup Nix test runtime
        id: setup
        uses: ./.github/actions/setup-devenv
        with:
          test-runtime-only: true
          cache-scope: macos-verify

      # Step 4
${artifactStepLines(options.actionsProvider, '📥 Download Linux-built release and macOS outputs', 'download', [
  `pattern: publish-*-${runId}`,
  `path: ${temp}/verify-artifacts`,
  'merge-multiple: false',
]).join('\n')}

      # Step 5
      - name: 📦 Apply verified build and macOS outputs
        if: ${mode} != 'none'
        working-directory: .
        run: ./tooling/direnv/github-actions-bootstrap.sh verify-macos-apply --runner "${primaryRunner}" --manifest "${primaryManifest}" --source-sha "${releaseSha}" --optional-source-sha "${githubExpression('github.sha')}" ${macosCurrentArgs} "${primaryArtifact}/verify-build" "${temp}/verify-artifacts/publish-release-outputs-${runId}"${
          (options.crossTestArchives ?? []).some((a) => a.triple.endsWith('-apple-darwin'))
            ? ` "${primaryArtifact}/cross-tests"`
            : ''
        }${
          (options.goCrossTestManifests ?? []).some((m) => m.triple.endsWith('-apple-darwin'))
            ? ` "${primaryArtifact}/go-tests"`
            : ''
        }

      # Step 6
      - name: 🧪 Verify macOS binaries and platform tests
        if: ${mode} != 'none'
        working-directory: .
        run: ./tooling/direnv/github-actions-bootstrap.sh verify-macos-run --runner "${primaryRunner}" --manifest "${primaryManifest}"

      # Step 7
      - name: 🧹 Cleanup and cache Nix/devenv
        if: always()
        uses: ./.github/actions/save-nix-devenv
        with:
          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`;
}

/** The macOS jobs' runner: smoo.github.macosRunsOn, or macos-latest. */
function macosRunsOnLine(options: PublishWorkflowDefinitionOptions): string {
  return options.macosRunsOn === undefined ? '    runs-on: macos-latest' : renderRunsOnLine(options.macosRunsOn);
}

/** Deterministic runtime tag matching `ci-workflow.ts` so CI and Publish share remote macOS verdicts. */
function macosRuntimeTag(options: PublishWorkflowDefinitionOptions): string {
  return options.macosRunsOn === undefined
    ? 'macos-latest'
    : Array.isArray(options.macosRunsOn)
      ? options.macosRunsOn.join(',')
      : options.macosRunsOn;
}

function renderMacosJobHeaderLines(options: PublishWorkflowDefinitionOptions): string {
  if (options.platformProducer?.kind === 'linux-cross') return renderRunsOnLine(options.runsOn);
  const architectures = macosPlatformArchitectures(options);
  const lines = [macosRunsOnLine(options)];
  if (architectures.length >= 2) {
    lines.push(
      '    strategy:',
      '      # One architecture per runner: a leg that fails still leaves the other',
      '      # architecture uploaded for inspection.',
      '      fail-fast: false',
      '      matrix:',
      `        arch: [${architectures.join(', ')}]`,
    );
  }
  lines.push(`    needs: [${MACOS_DEVENV_JOB}]`);
  return lines.join('\n');
}

const MACOS_DEVENV_JOB = 'macos-devenv';

/**
 * The job that makes sure the actions cache holds the macOS legs' Nix store before they start. The legs restore that
 * store; without it each leg builds the shell's own derivations from source (scriptc and its runtimes, mbx, tsc), which
 * no public substituter has. Measured on a cold store: 64 minutes of setup, leaving a leg about 25 minutes of its
 * 90 before it was cancelled with nothing saved. Here the build has the whole deadline to itself, and the store is
 * saved as soon as the shell exists. Every leg runs on the same runner image, so one store serves them all. When the
 * cache already holds the store, the job only looks its key up. Empty when Linux cross-compiles the platform outputs.
 */
function renderMacosDevenvJob(options: PublishWorkflowDefinitionOptions): string {
  if (options.platformProducer?.kind === 'linux-cross') return '';
  let stepNumber = 3;
  const lines = [
    '',
    `  ${MACOS_DEVENV_JOB}:`,
    macosRunsOnLine(options),
    '    timeout-minutes: 90',
    '    permissions:',
    '      contents: read',
    `      id-token: ${options.remoteCache?.auth === 'oidc' ? 'write' : 'none'}`,
    '    env:',
    `      LMAO_GIT_REVISION: ${githubExpression('github.sha')}`,
    `      GH_TOKEN: ${githubExpression('github.token')}${remoteCacheJobEnv(options, 'public')}${cargoCredentialsJobEnv(options)}${privateNpmInstallJobEnv(options)}`,
    '    steps:',
    '      # Step 1: GitHub adds "Set up job" automatically',
    '      # Step 2',
    '      - name: 📥 Checkout dispatch commit',
    `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
    '        with:',
    `          ref: ${githubExpression('github.sha')}`,
    '          # The shell builds from this tree alone; no later step reads or writes a remote.',
    '          persist-credentials: false',
  ];
  const cargoCredentials = cargoCredentialsStepLines(options);
  if (cargoCredentials.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...cargoCredentials);
  }
  const siblingSourceCheckouts = siblingSourceCheckoutStepLines(options);
  if (siblingSourceCheckouts.length > 0) {
    lines.push('', `      # Step ${stepNumber++}`, ...siblingSourceCheckouts);
  }
  lines.push(
    '',
    `      # Step ${stepNumber++}`,
    '      - name: 🧱 Build the macOS Nix store',
    '        id: setup',
    ...setupDevenvUsesLines(),
    `          cache-scope: ${MACOS_DEVENV_JOB}`,
    '          store-only: true',
    '',
    `      # Step ${stepNumber}`,
    '      - name: 🧹 Cleanup and cache Nix/devenv',
    '        if: always()',
    '        uses: ./.github/actions/save-nix-devenv',
    '        with:',
    `          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}`,
    '',
  );
  return lines.join('\n');
}

/** Per-leg target selector, or every macOS family when there is no matrix. */
function macosPlatformTargetSelector(options: PublishWorkflowDefinitionOptions): string {
  const families = macosPlatformFamilies(options);
  const selectors = families.length > 0 ? families : [...MACOS_PLATFORM_TARGET_GLOBS];
  if (macosPlatformArchitectures(options).length < 2) {
    return selectors.join(',');
  }
  return selectors.map((glob) => `*-${githubExpression('matrix.arch')}-${glob.slice(2)}`).join(',');
}

/** Artifact names the final job downloads, one per rendered macOS leg. */
function macosPlatformArtifactNames(options: PublishWorkflowDefinitionOptions): string[] {
  const architectures = macosPlatformArchitectures(options);
  const runId = githubExpression('github.run_id');
  if (architectures.length < 2) {
    return [`publish-macos-outputs-${runId}`];
  }
  return architectures.map((architecture) => `publish-macos-${architecture}-outputs-${runId}`);
}

function hasLinuxPlatformTargets(options: PublishWorkflowDefinitionOptions): boolean {
  return LINUX_PLATFORM_TARGET_GLOBS.some((glob) => options.platformTargetGlobs?.includes(glob) === true);
}

/**
 * Runner for the job that tags and publishes, on GitHub Actions always the
 * GitHub-hosted one.
 *
 * npmjs mints provenance from the job's OIDC token and then rejects the upload
 * with `422 Unsupported GitHub Actions runner environment "self-hosted", only
 * github-hosted supported for provenance`: the tarball is signed, the registry
 * refuses it, and the release is left tagged but unpublished. Publishing from
 * a GitHub-hosted runner is the fix; dropping `--provenance` is not.
 *
 * A `forgejo` actions provider keeps the configured labels: that workflow does
 * not run on GitHub Actions, so `ubuntu-latest` names no runner there and
 * there is no GitHub OIDC to mint provenance from in the first place.
 * Private-registry publishing is unaffected either way — its static publisher
 * token works from any runner, and its packages ride the same job.
 *
 * Build lanes keep `smoo.github.runsOn`: only the publishing job moves. Where
 * build and publish share one job (no macOS platform fan-out) that whole job
 * follows the publisher, because that job is the one npmjs sees.
 */
function publishJobRunsOnLine(options: PublishWorkflowDefinitionOptions): string {
  return renderRunsOnLine(options.actionsProvider === 'forgejo' ? options.runsOn : GITHUB_HOSTED_LINUX_RUNNER);
}

/** The remote-cache reach of the runner publishJobRunsOnLine picks: Forgejo's own runners, or a GitHub-hosted one. */
function publisherReach(options: PublishWorkflowDefinitionOptions): CacheReach {
  return options.actionsProvider === 'forgejo' ? 'internal' : 'public';
}

function githubExpression(expression: string): string {
  return ['$', '{{ ', expression, ' }}'].join('');
}

/**
 * Whether the separate publishing job can be dropped, so the release runs as
 * one job that builds every artifact and publishes them.
 *
 * The hand-off exists for ONE reason: npmjs mints provenance from the
 * publishing job's OIDC token and refuses a self-hosted runner for it, so a
 * release with public packages must publish from the GitHub-hosted runner and
 * therefore has to receive its self-hosted artifacts through an artifact.
 * A release that publishes only to the declared private registry has no such
 * constraint; when its Apple targets are cross-built on the same runner (or it
 * has none), one job holds everything.
 */
function skipsPublishHandoff(options: PublishWorkflowDefinitionOptions): boolean {
  if (options.actionsProvider !== 'forgejo' || options.privateNpm === undefined) {
    return false;
  }
  return !hasMacosPlatformTargets(options) || options.platformProducer?.kind === 'linux-cross';
}

type PlatformProducer = NonNullable<PublishWorkflowDefinitionOptions['platformProducer']>;

/** Names become YAML keys of every step's `env:`, so only portable identifiers are admissible. */
const PLATFORM_PRODUCER_ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * The producer's toolchain preflight, shared by the dedicated producer job and
 * the flattened single job. It is an ordinary step of that job: the declared
 * environment reaches it through `mergeProducerStepEnvironment` exactly as it
 * reaches every other step, so the preflight checks the toolchain the build sees.
 */
function platformProducerPreflightStepLines(producer: PlatformProducer): string[] {
  if (!producer.preflight.trim()) {
    throw new Error('Linux cross-platform production requires a nonempty toolchain preflight command.');
  }
  const preflightLines = producer.preflight.split('\n');
  return [
    '      - name: Check cross-platform toolchain prerequisites',
    '        working-directory: .',
    ...(preflightLines.length === 1
      ? [`        run: ${preflightLines[0]}`]
      : ['        run: |', '          set -euo pipefail', ...preflightLines.map((line) => `          ${line}`)]),
  ];
}

/** One declared producer variable. */
type ProducerEnvEntry = readonly [name: string, value: string];

/**
 * The declared variables, each proved a valid key of a step `env:`. GitHub
 * rejects mapping keys that differ only by case as duplicates, so such a pair
 * cannot share one env mapping: it fails here, naming both, not in CI.
 */
function platformProducerEnvEntries(producer: PlatformProducer | undefined): ProducerEnvEntry[] {
  const entries = Object.entries(producer?.env ?? {});
  const byUpperCase = new Map<string, string>();
  for (const [name] of entries) {
    if (!PLATFORM_PRODUCER_ENV_NAME.test(name)) {
      throw new Error(
        `smoo.github.platformProducer.env name ${JSON.stringify(name)} is not a valid environment variable name.`,
      );
    }
    const upper = name.toUpperCase();
    const twin = byUpperCase.get(upper);
    if (twin !== undefined) {
      throw new Error(
        `smoo.github.platformProducer.env names ${JSON.stringify(twin)} and ${JSON.stringify(name)} differ only by case, which GitHub Actions rejects as a duplicate env key.`,
      );
    }
    byUpperCase.set(upper, name);
  }
  return entries;
}

/** A top-level step opens with exactly this prefix, and its own env mapping with exactly this header. */
const RENDERED_STEP_OPENER = '      - name:';
const RENDERED_STEP_ENV_HEADER = '        env:';

/**
 * The producer's declared environment, carried by every step of its job as that
 * step's own `env:`.
 *
 * Step env is the one transport that carries every declarable name: GitHub
 * forbids `NODE_OPTIONS` in `GITHUB_ENV`, and a job-level `env` cannot evaluate
 * the `runner` context an SDK path under `runner.temp` needs. A step's own fields
 * win: a variable the step already scopes (release inputs, the publisher
 * credential, Cargo and source-checkout secrets) keeps its value and only the
 * producer's copy is omitted from that step, so no step carries a key twice.
 * What cannot be carried fails generation naming the declared variables and the
 * step: a step-local key equal to a declared name ignoring case (GitHub rejects
 * such duplicates), or an `env:` this function cannot read.
 *
 * `lines` are the renderer's own fragments, not arbitrary YAML: every top-level
 * step opens with exactly `      - name:` and its own env is exactly
 * `        env:` with entries nested deeper. Only that block is parsed, and only
 * for its keys; every existing line and comment is kept as written.
 */
function assertPortableReleaseProducerCpu(entries: readonly ProducerEnvEntry[]): void {
  for (const [name, value] of entries) {
    if (name !== 'SMOO_TARGET_CPU' && name !== 'SCRIPTC_TARGET_CPU') continue;
    const canonical = canonicalizeTargetCpu(value);
    if (canonical !== 'apple-m1' && canonical !== 'baseline') {
      throw new Error(
        `publish workflow platformProducer.env.${name}=${JSON.stringify(value)} resolves to non-portable ISA ${canonical}; release builds must target portable baseline (apple-m1 or baseline)`,
      );
    }
  }
}

function mergeProducerStepEnvironment(lines: string[], producer: PlatformProducer | undefined): string[] {
  const entries = platformProducerEnvEntries(producer);
  assertPortableReleaseProducerCpu(entries);
  if (entries.length === 0) {
    return lines;
  }
  const merged: string[] = [];
  let steps = 0;
  let index = 0;
  while (index < lines.length) {
    const line = lines[index];
    if (!line.startsWith(RENDERED_STEP_OPENER)) {
      if (/^ {6}- /.test(line)) {
        throw producerEnvMergeError(
          entries,
          `generated step ${JSON.stringify(line.trim())}`,
          'a top-level step must open with "- name:"',
        );
      }
      merged.push(line);
      index += 1;
      continue;
    }
    // A step runs until the next non-blank line indented no deeper than its opener:
    // the next step, or the anchor comment above it.
    let end = index + 1;
    while (end < lines.length && (lines[end].trim() === '' || /^ {7}/.test(lines[end]))) {
      end += 1;
    }
    merged.push(...mergeStepEnvironment(lines.slice(index, end), entries));
    steps += 1;
    index = end;
  }
  if (steps === 0) {
    throw producerEnvMergeError(entries, 'the rendered job', 'it has no step to carry the environment');
  }
  return merged;
}

/**
 * One step's lines with the producer's variables added to its own `env:`. A step
 * without one gets an empty header under its opener, so both shapes merge the
 * same way; the step's own keys win.
 */
function mergeStepEnvironment(step: readonly string[], entries: readonly ProducerEnvEntry[]): string[] {
  const where = `generated step ${JSON.stringify(step[0].slice(RENDERED_STEP_OPENER.length).trim())}`;
  const envFields = step.flatMap((line, index) => (/^ {8}env:/.test(line) ? [index] : []));
  if (envFields.length > 1) {
    throw producerEnvMergeError(entries, where, 'it declares env more than once');
  }
  const lines = envFields.length === 0 ? [step[0], RENDERED_STEP_ENV_HEADER, ...step.slice(1)] : step;
  const header = envFields.length === 0 ? 1 : envFields[0];
  if (lines[header] !== RENDERED_STEP_ENV_HEADER) {
    throw producerEnvMergeError(
      entries,
      where,
      `its env field ${JSON.stringify(lines[header])} is not a block mapping header`,
    );
  }
  // Entries are indented deeper than the header; the block ends at the next field or step comment.
  let end = header + 1;
  while (end < lines.length && /^ {9}/.test(lines[end])) {
    end += 1;
  }
  const ownKeys =
    envFields.length === 0
      ? []
      : stepEnvKeys(lines.slice(header, end), (reason, cause) => producerEnvMergeError(entries, where, reason, cause));
  const stamped: string[] = [];
  for (const entry of entries) {
    const [name, value] = entry;
    const ownKey = ownKeys.find((key) => key.toUpperCase() === name.toUpperCase());
    if (ownKey === undefined) {
      stamped.push(`          ${JSON.stringify(name)}: ${JSON.stringify(value)}`);
    } else if (ownKey !== name) {
      throw producerEnvMergeError(
        [entry],
        where,
        `its own env key ${JSON.stringify(ownKey)} differs from the declared name only by case, which GitHub Actions rejects as a duplicate key`,
      );
    }
  }
  return [...lines.slice(0, header + 1), ...stamped, ...lines.slice(header + 1)];
}

/** The keys of one step's own `env:` block, read by the YAML parser; the block's lines stay as written. */
function stepEnvKeys(block: readonly string[], fail: (reason: string, cause?: unknown) => Error): string[] {
  const document = parseDocument(block.join('\n'), { prettyErrors: false });
  if (document.errors.length > 0) {
    const reasons = document.errors.map((error) => `${error.message} (${error.code})`).join('; ');
    throw fail(`its env block is not valid YAML: ${reasons}`, document.errors[0]);
  }
  const root = document.contents;
  const field = isMap(root) ? root.items.find((item) => isScalar(item.key) && item.key.value === 'env') : undefined;
  const env = field?.value;
  if (env === null || (isScalar(env) && env.value === null)) {
    return [];
  }
  if (!isMap(env)) {
    throw fail('its env block is not a mapping');
  }
  return env.items.map((pair) => {
    const key = pair.key;
    if (!isScalar(key) || typeof key.value !== 'string') {
      throw fail('its env block has a key that is not a string', pair);
    }
    return key.value;
  });
}

function producerEnvMergeError(
  entries: readonly ProducerEnvEntry[],
  where: string,
  reason: string,
  cause?: unknown,
): Error {
  const names = entries.map(([name]) => JSON.stringify(name)).join(', ');
  return new Error(
    `smoo.github.platformProducer.env ${names} cannot be merged into ${where}: ${reason}.`,
    cause === undefined ? undefined : { cause },
  );
}

function privateNpmInstallJobEnv(options: PublishWorkflowDefinitionOptions): string {
  const tokenEnv = options.privateNpm?.readTokenEnv;
  if (!tokenEnv) {
    return '';
  }
  return ['', `      ${tokenEnv}: ${githubExpression(`secrets.${tokenEnv}`)}`].join('\n');
}

/** Both repair and publish can write packages; neither exposes the credential to setup/build. */
function privateNpmPublisherStepEnv(options: PublishWorkflowDefinitionOptions): string[] {
  const name = options.privateNpm?.publishTokenEnv;
  return name ? ['        env:', `          ${name}: ${githubExpression(`secrets.${name}`)}`] : [];
}
