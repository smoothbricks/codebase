/* eslint-disable no-template-curly-in-string -- GitHub Actions expressions are emitted literally. */

import { parse as parseYaml } from 'yaml';
import {
  cargoCrossTestArchiveDir,
  cargoCrossTestArchiveFile,
  cargoCrossTestArchiveTargetName,
  cargoCrossTestCrateTargetName,
  cargoCrossTestTargetName,
} from '../cross-check-policy.js';
import { PRODUCTION_PUSH_DEPLOY_TAG } from '../deploy-policy.js';
import { MACOS_PLATFORM_TARGET_GLOBS } from '../platform-targets.js';
import type {
  LiteralCacheOrigin,
  NonEmptyArray,
  PackageCargoCredentialsConfig,
  PackageCargoGitOrigin,
  PackageMbxRemoteConfig,
  PackagePrivateNpmConfig,
  PackageRemoteCacheConfig,
  PackageSmooGithub,
  PackageSmooGithubEnvironments,
  PackageSourceCheckoutConfig,
  VariableCacheOrigin,
} from '../workspace-manifest.js';
import { renderRunsOnLine } from './github-runs-on.js';

export const githubActionPins: Readonly<
  Record<
    'checkout' | 'nxSetShas' | 'cacheSave' | 'uploadArtifact' | 'downloadArtifact',
    {
      readonly ref: string;
      readonly version: string;
    }
  >
> = {
  checkout: {
    ref: 'actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1',
    version: 'v7.0.1',
  },
  nxSetShas: {
    ref: 'nrwl/nx-set-shas@e602fada7ad5987b0f7b1905e7a99ea1c661514c',
    version: 'v5.1.0',
  },
  cacheSave: {
    ref: 'actions/cache/save@55cc8345863c7cc4c66a329aec7e433d2d1c52a9',
    version: 'v6.1.0',
  },
  uploadArtifact: {
    ref: 'actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9',
    version: 'v7.0.2',
  },
  downloadArtifact: {
    ref: 'actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333',
    version: 'v8.0.2',
  },
};

export enum CiWorkflowStepKind {
  Checkout = 'checkout',
  SourceCheckouts = 'source-checkouts',
  SetupDevenv = 'setup-devenv',
  CargoCredentials = 'cargo-credentials',
  SetNxShas = 'set-nx-shas',
  RestoreNxCache = 'restore-nx-cache',
  Build = 'build',
  BrowserTests = 'browser-tests',
  Lint = 'lint',
  UnitTests = 'unit-tests',
  CrossToolchainPreflight = 'cross-toolchain-preflight',
  CrossTestArchives = 'cross-test-archives',
  UploadCrossTestArchives = 'upload-cross-test-archives',
  DownloadCrossTestArchives = 'download-cross-test-archives',
  CrossTests = 'cross-tests',
  MacosVerifyCheck = 'macos-verify-check',
  MacosVerifyBuild = 'macos-verify-build',
  MacosVerifyPlan = 'macos-verify-plan',
  UploadMacosVerifyOutputs = 'upload-macos-verify-outputs',
  ManagedFilesCheck = 'managed-files-check',
  ManagedFilesDispatch = 'managed-files-dispatch',
  Deploy = 'deploy',
  SaveNxCache = 'save-nx-cache',
  UploadTraceDbs = 'upload-trace-dbs',
  SaveNixDevenv = 'save-nix-devenv',
}

export interface CiWorkflowStep {
  kind: CiWorkflowStepKind;
  name: string;
  number: number;
}

/**
 * What a deploy step needs to authenticate, as declared configuration. Both
 * workflow generators deploy production with the same credentials, so the
 * declaration and its rendering live here once: a repo that declares
 * `smoo.github.deploySecrets` gets them wherever a managed workflow deploys,
 * not only on CI's stage deploy.
 */
export interface DeployStepSecretConfig {
  deployProvider?: 'cloudflare';
  /** Extra deploy-step secrets, env var name → repository secret name. */
  deploySecrets?: Record<string, string>;
}

/**
 * One foreign target triple's test archive: what the Linux job cross-builds and
 * a native runner executes.
 *
 * Both fields are DERIVED, never hand-written: the triple comes from the cargo
 * workspace's `[workspace.metadata.smoothbricks.test] cross-targets`, and the
 * path is where the inferred `cargo-cross-test-archive-<triple>` target
 * declares its output. That is why this is not a `smoo.github` key — a triple
 * repeated in CI config could name an archive the graph cannot build, and the
 * workflow would only find out on the runner.
 */
export interface CiCrossTestArchive {
  triple: string;
  /** Repository-relative path of the archive file, from the target's output. */
  path: string;
}

/**
 * One foreign target triple's prebuilt Go test manifest (`go-tests.json`),
 * built on the Linux producer via `go-cross-test-build-<triple>` and executed
 * natively on the matching target runner with zero Go compiler installed.
 */
export interface CiGoCrossTestManifest {
  project: string;
  triple: string;
  target: string;
  /** Repository-relative path of `go-tests.json`, inside the target's declared output dir. */
  path: string;
}

export interface CiWorkflowDefinitionOptions extends DeployStepSecretConfig {
  actionsProvider?: PackageSmooGithub['actionsProvider'];
  deploy: boolean;
  browserTests: boolean;
  e2eDeployment: boolean;
  /**
   * The first entry is the branch whose pushes queue behind a running CI run instead of canceling it, and, with
   * deploy, deploy the staging stage.
   */
  pushBranches: NonEmptyArray<string>;
  /** Default ubuntu-latest when omitted. */
  runsOn?: string | string[];
  /**
   * Declared private-npm opt-in. Exposes the read token to the installing job
   * before SetupDevenv so `.npmrc` `${TOKEN}` expansion can run, and skips
   * fork PRs, which never receive secrets. The registry URL lives in `.npmrc`,
   * not job env. Publish tokens never belong here.
   */
  privateNpm?: PackagePrivateNpmConfig;
  /**
   * Declared sibling source checkouts (package.json `smoo.github.sourceCheckouts`).
   * Cloned beside the main checkout before SetupDevenv so path dependencies
   * resolve exactly as in the developer workspace. Absent means none.
   */
  sourceCheckouts?: PackageSourceCheckoutConfig[];
  /**
   * Declared Cargo private-dependency credentials
   * (package.json `smoo.github.cargoCredentials`). Registry tokens ride the
   * job env; private git origins get a host-gated credential helper installed
   * before SetupDevenv. Absent means no private Cargo fetch.
   */
  cargoCredentials?: PackageCargoCredentialsConfig;
  /**
   * Declared self-hosted Nx remote cache (package.json `smoo.remoteCache`).
   * Every job that runs Nx carries the server and the access token, so one
   * cache serves the whole fleet. Absent means each runner caches locally.
   */
  remoteCache?: PackageRemoteCacheConfig;
  /**
   * Declared mbx remote cache (package.json `smoo.mbxRemote`). Every job carries mbx's remote settings, which is
   * what makes setup-devenv route Cargo through mbx. Absent means Cargo builds without mbx.
   */
  mbxRemote?: PackageMbxRemoteConfig;
  /** GitHub Environments: staging for the validate/e2e jobs, production for the production-on-push job. */
  environments?: PackageSmooGithubEnvironments;
  /** Secrets for the e2e-deployment step, env var name → repository secret name. */
  e2eSecrets?: Record<string, string>;
  /** Emit the production-on-push job (some project carries PRODUCTION_PUSH_DEPLOY_TAG). */
  productionOnPush?: boolean;
  /**
   * Cross-built test archives, one per foreign target triple the cargo
   * workspace declares. The Linux job builds and uploads each one; a second job
   * downloads the `*-apple-darwin` ones and EXECUTES them on `macosRunsOn`,
   * which is how a cross compile gets proved by running rather than by linking.
   *
   * Empty or absent renders exactly what a repository without cross archives
   * renders — no step, no job, no numbering shift.
   */
  crossTestArchives?: readonly CiCrossTestArchive[];
  /** Cross-built Go test manifests (`go-cross-test-build-<triple>`) to build on Linux and run natively. */
  goCrossTestManifests?: readonly CiGoCrossTestManifest[];
  /**
   * Platform target globs present in the workspace graph (e.g. `['*-macos', '*-linux']`).
   * Paired with `platformProducer.kind === 'linux-cross'`, any macOS target glob auto-enables
   * Linux cross-build + lightweight `test-runtime-only: true` `macos-verify` unless
   * `platformProducer.macosVerify === false`.
   */
  platformTargetGlobs?: readonly string[];
  /**
   * macOS runner labels for the darwin execution job
   * (`smoo.github.macosRunsOn`, the same labels the publish workflow's macOS
   * legs use). Default macos-latest.
   *
   * A self-hosted label here is one specific machine. That machine being asleep
   * does not skip the job: it queues, and the run FAILS on the job's
   * `timeout-minutes`. That is the trade this opt-in buys — a red run when the
   * Mac is unreachable, in exchange for the darwin binaries being tested by
   * execution at all. `continue-on-error` would buy the green back by making
   * the job unable to report anything, which is worse than not having it.
   */
  macosRunsOn?: string | string[];
  /**
   * Declared Linux cross-platform producer (`smoo.github.platformProducer`):
   * the toolchain preflight and the environment a foreign-target build needs on
   * a Linux runner. The publish workflow already renders this declaration for
   * its cross artifact job, so the cross test archive reuses it rather than
   * carrying a second copy of one repository's SDK and linker setup.
   *
   * Rendered STEP-scoped here, never as job env: this environment turns the
   * repository's native producers into cross producers, and Validate's other
   * steps are host builds that must stay host builds.
   */
  platformProducer?: PackageSmooGithub['platformProducer'];
}

type CiWorkflowStepInput = Omit<CiWorkflowStep, 'number'>;

export function defineCiWorkflow(options: CiWorkflowDefinitionOptions): CiWorkflowStep[] {
  const steps: CiWorkflowStepInput[] = [{ kind: CiWorkflowStepKind.Checkout, name: '📥 Checkout' }];
  if (options.cargoCredentials !== undefined) {
    steps.push({ kind: CiWorkflowStepKind.CargoCredentials, name: 'Prepare Cargo credentials' });
  }
  if (options.sourceCheckouts?.length) {
    steps.push({ kind: CiWorkflowStepKind.SourceCheckouts, name: '📦 Check out sibling sources' });
  }
  steps.push({ kind: CiWorkflowStepKind.SetupDevenv, name: '🧱 Setup Nix/devenv' });
  if (options.actionsProvider !== 'forgejo') {
    steps.push({ kind: CiWorkflowStepKind.SetNxShas, name: '🧭 Set Nx SHAs' });
  }
  steps.push(
    { kind: CiWorkflowStepKind.RestoreNxCache, name: '🧠 Restore Nx cache' },
    { kind: CiWorkflowStepKind.Build, name: '🔨 Build' },
  );
  if (options.deploy) {
    steps.push({ kind: CiWorkflowStepKind.Deploy, name: '🚀 Deploy Stage' });
  }
  steps.push(
    { kind: CiWorkflowStepKind.Lint, name: '🔍 Lint' },
    { kind: CiWorkflowStepKind.UnitTests, name: '🧪 Unit Tests' },
  );
  if (options.browserTests) {
    steps.push({ kind: CiWorkflowStepKind.BrowserTests, name: '🌐 Browser Tests' });
  }
  steps.push(
    { kind: CiWorkflowStepKind.ManagedFilesCheck, name: '🩺 Check monorepo policies and managed-file drift' },
    { kind: CiWorkflowStepKind.ManagedFilesDispatch, name: '🔁 Dispatch managed-file drift healing' },
  );
  // Cross-build and upload verification artifacts only after every Linux test
  // and policy check passes, since the downstream macOS jobs are skipped when
  // Validate fails.
  const hasCrossArchives = Boolean(options.crossTestArchives?.length);
  const hasMacosVerify = hasCiLinuxCrossMacosVerify(options);
  const nonDarwinCrossArchives = crossTestArchives(options).filter(
    (archive) => !archive.triple.endsWith(DARWIN_TRIPLE_SUFFIX),
  );
  if (hasMacosVerify) {
    steps.push({
      kind: CiWorkflowStepKind.MacosVerifyCheck,
      name: '🧭 Check if macOS verification is needed',
    });
  }
  if ((hasCrossArchives || hasMacosVerify) && options.platformProducer !== undefined) {
    steps.push({
      kind: CiWorkflowStepKind.CrossToolchainPreflight,
      name: 'Check cross-platform toolchain prerequisites',
    });
  }
  // When macos-verify is active (linux-cross with macOS targets), it builds,
  // uploads, and executes Darwin cross-test archives inside the single
  // macos-verify job so CI does not boot a second redundant macOS runner.
  if (hasCrossArchives && (!hasMacosVerify || nonDarwinCrossArchives.length > 0)) {
    steps.push({ kind: CiWorkflowStepKind.CrossTestArchives, name: '🎯 Build cross-target test archives' });
    if (!hasMacosVerify && darwinCrossTestArchives(options).length > 0) {
      steps.push({ kind: CiWorkflowStepKind.UploadCrossTestArchives, name: '📤 Upload cross-target test archives' });
    }
  }
  if (hasMacosVerify) {
    steps.push(
      { kind: CiWorkflowStepKind.MacosVerifyBuild, name: '🍎 Cross-build macOS arm64 verification outputs' },
      { kind: CiWorkflowStepKind.MacosVerifyPlan, name: '📋 Plan macOS verification manifest' },
      { kind: CiWorkflowStepKind.UploadMacosVerifyOutputs, name: '📤 Upload macOS verification outputs' },
    );
  }
  steps.push(
    { kind: CiWorkflowStepKind.SaveNxCache, name: '💾 Save Nx cache' },
    { kind: CiWorkflowStepKind.UploadTraceDbs, name: '📎 Upload trace DBs' },
    { kind: CiWorkflowStepKind.SaveNixDevenv, name: '🧹 Cleanup and cache Nix/devenv' },
  );
  return steps.map((step, index) => ({ ...step, number: index + 2 }));
}

/**
 * CI's concurrency group: one per pull request, by its number, and one per ref
 * for pushes. The PR preview cleanup joins the same group, so a pull request's
 * close cancels its running CI and the cleanup starts only after that run's
 * stage deploy has stopped. The number, not `github.ref`, names a pull
 * request's group: a close that merged it carries the base branch's ref, which
 * would put the cleanup in the base branch's own group, and a forge may spell a
 * pull request's ref after its merge or after its head. Spelled literally
 * rather than from `github.workflow`, which a forge may fill with the file name.
 */
export const CI_CONCURRENCY_GROUP = 'CI-${{ github.event.pull_request.number || github.ref }}';

/**
 * The CI workflow's name and its push job's id. A workflow whose tests are CI's (a release's) hands them to the
 * setup-devenv action as `records-workflow` and `records-job`, so a task its Nx scope holds no record of is charged what
 * CI's pushes last recorded of it (specs/cowshed/05_gateway.md, "Without mbx, every Nx run budgets itself").
 */
export const CI_WORKFLOW_NAME = 'CI';
export const CI_JOB_ID = 'main';

const STAGE_PR = [
  "github.event_name == 'pull_request'",
  `contains(fromJSON('["opened","reopened","synchronize"]'), github.event.action)`,
  'github.event.pull_request.head.repo.full_name == github.repository',
];

export function renderCiWorkflowYaml(options: CiWorkflowDefinitionOptions): string {
  const steps = defineCiWorkflow(options);
  // Platform artifacts must still be produced after validation, on the same runner.
  const overlap =
    options.actionsProvider !== 'forgejo' &&
    options.deploy &&
    options.e2eDeployment &&
    !options.crossTestArchives?.length &&
    !options.goCrossTestManifests?.length &&
    !hasCiLinuxCrossMacosVerify(options);
  return [
    renderCiWorkflowHeader(options, overlap),
    renderCiWorkflowSteps(steps, options, overlap ? 'producer' : 'serial'),
    overlap ? renderPrValidationJob(steps, options) : '',
    renderCrossTestExecutionJob(options),
    renderCiMacosVerifyJob(options),
    renderE2eDeploymentJob(options),
    renderProductionDeployJob(options),
  ].join('');
}

function renderCiWorkflowHeader(options: CiWorkflowDefinitionOptions, overlap: boolean): string {
  const forgejo = options.actionsProvider === 'forgejo';
  const workflowPermissions = forgejo
    ? ''
    : `
permissions:
  contents: read
`;
  const mainPermissions = forgejo
    ? ''
    : `    permissions:
      # actions:write lets the drift step dispatch the managed-files workflow.
      actions: write
      contents: read
${options.deploy ? '      deployments: write\n' : ''}${options.remoteCache?.auth === 'oidc' ? '      id-token: write\n' : ''}      statuses: write
`;
  return `name: ${CI_WORKFLOW_NAME}

on:
  push:
    branches:
${renderYamlList(options.pushBranches.map(yamlScalar), 6)}
  pull_request:
  workflow_dispatch:
${workflowPermissions}
concurrency:
  # One in-flight run per pull request, and per ref for pushes. Pushes to the first
  # push branch queue behind a running workflow instead of canceling it, so every
  # push there ends in a finished run and a newer push never cancels a deploy job
  # mid-flight. Pull requests and other branches keep canceling superseded runs.
  group: ${CI_CONCURRENCY_GROUP}
  cancel-in-progress: \${{ github.ref != ${stagingRefLiteral(options)} }}

defaults:
  run:
    working-directory: tooling/direnv

jobs:
  ${CI_JOB_ID}:
${overlap ? `    # prettier-ignore\n    name: ${githubExpression(`${STAGE_PR.join(' && ')} && 'Build and deploy' || 'Validate'`)}` : '    name: Validate'}
${renderRunsOnLine(options.runsOn)}
    timeout-minutes: 45
${mainPermissions}${
    options.privateNpm?.readTokenEnv ||
    options.cargoCredentials !== undefined ||
    options.remoteCache !== undefined ||
    options.mbxRemote !== undefined
      ? `    # Fork PRs receive no secrets, so neither a private dependency install nor an
    # authenticated remote cache read can run there.
    if: \${{ github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository }}
`
      : ''
  }${environmentLine(options.deploy ? options.environments?.staging : undefined)}${renderMainJobOutputs(options)}${renderValidationEnv(options)}`;
}

function renderValidationEnv(options: CiWorkflowDefinitionOptions): string {
  return `    env:
      GH_TOKEN: ${githubExpression('github.token')}
${remoteCacheJobEnvLines(options.remoteCache, 'internal')}${mbxRemoteJobEnvLines(options.mbxRemote, 'internal')}${cargoCredentialJobEnvLines(options.cargoCredentials)}${privateNpmReadTokenJobEnv(options)}    steps:
`;
}

function renderPrValidationJob(steps: CiWorkflowStep[], options: CiWorkflowDefinitionOptions): string {
  // A skipped required job counts as passing. Own Validate even when main fails,
  // and fail before checkout in that case. An empty stage skips E2E, not validation.
  const validation = steps
    .filter(
      ({ kind }) =>
        kind !== CiWorkflowStepKind.Build &&
        kind !== CiWorkflowStepKind.Deploy &&
        // Keep repository-owned policy blocks on a single, unconditional step in main.
        kind !== CiWorkflowStepKind.ManagedFilesCheck &&
        kind !== CiWorkflowStepKind.ManagedFilesDispatch &&
        kind !== CiWorkflowStepKind.SaveNxCache,
    )
    .map((step, index) => ({ ...step, number: index + 3 }));
  return `
  pr-validation:
    # prettier-ignore
    name: ${githubExpression(`${STAGE_PR.join(' && ')} && 'Validate' || 'PR validation'`)}
    needs: main
    # prettier-ignore
    if: ${githubExpression(`!cancelled() && ${STAGE_PR.join(' && ')}`)}
${renderRunsOnLine(options.runsOn)}
    timeout-minutes: 45
    permissions:
      actions: read
      contents: read
${options.remoteCache?.auth === 'oidc' ? '      id-token: write\n' : ''}      statuses: write
${environmentLine(options.environments?.staging)}${renderValidationEnv(options)}      # Step 1: GitHub adds "Set up job" automatically
      # Step 2
      - name: Require successful build and stage deploy
        if: needs.main.result != 'success'
        working-directory: .
        run: exit 1

${renderCiWorkflowSteps(validation, options, 'validator')}`;
}

function renderMainJobOutputs(options: CiWorkflowDefinitionOptions): string {
  const entries: string[] = [];
  if (options.e2eDeployment) {
    entries.push(`      deployment-stage: ${githubExpression('steps.deploy.outputs.stage')}`);
  }
  if (hasCiLinuxCrossMacosVerify(options)) {
    entries.push(
      `      macos-verify-needed: ${githubExpression("steps.macos-verify-check.outputs.needed == 'true' && steps.macos-verify-plan.outputs.has-uncached != 'false'")}`,
    );
  }
  if (entries.length === 0) return '';
  return `    outputs:\n${entries.join('\n')}\n`;
}

function githubExpression(expression: string): string {
  return `$${`{{ ${expression} }}`}`;
}

/** Job env for `.npmrc` token expansion. Registry URL is not a GitHub variable. */
export function privateNpmReadTokenJobEnv(options: Pick<CiWorkflowDefinitionOptions, 'privateNpm'>): string {
  const tokenEnv = options.privateNpm?.readTokenEnv;
  if (!tokenEnv) {
    return '';
  }
  return `      ${tokenEnv}: ${githubExpression(`secrets.${tokenEnv}`)}\n`;
}

type ValidationLane = 'serial' | 'producer' | 'validator';

// A successful PR deploy hands off validation even if no project emitted a stage.
const INLINE_VALIDATION = ["        if: github.event_name != 'pull_request' || steps.deploy.outcome == 'skipped'"];
const UNCONDITIONAL: string[] = [];

function renderCiWorkflowSteps(
  steps: CiWorkflowStep[],
  options: CiWorkflowDefinitionOptions,
  lane: ValidationLane = 'serial',
): string {
  const lines: string[] = [];
  for (const step of steps) {
    lines.push(...sectionLinesBefore(step, options));
    lines.push(...commentLinesForStep(step));
    lines.push(...yamlLinesForStep(step, options, lane));
    lines.push('');
  }
  return `${lines.join('\n').trimEnd()}\n`;
}

function sectionLinesBefore(step: CiWorkflowStep, options: CiWorkflowDefinitionOptions): string[] {
  if (
    step.kind === CiWorkflowStepKind.SetNxShas ||
    (options.actionsProvider === 'forgejo' && step.kind === CiWorkflowStepKind.RestoreNxCache)
  ) {
    return ['      # --- Nx -----------------------------------------------------------------', ''];
  }
  if (step.kind === CiWorkflowStepKind.SaveNixDevenv) {
    return ['      # --- Cleanup ------------------------------------------------------------', ''];
  }
  return [];
}

function commentLinesForStep(step: CiWorkflowStep): string[] {
  if (step.kind === CiWorkflowStepKind.Checkout && step.number === 2) {
    return ['      # Step 1: GitHub adds "Set up job" automatically', '      # Step 2'];
  }
  if (step.kind === CiWorkflowStepKind.CargoCredentials) {
    return [
      `      # Step ${step.number}`,
      '      # Installs a host-gated git credential helper for private Cargo git',
      '      # dependencies through GITHUB_ENV: CARGO_NET_GIT_FETCH_WITH_CLI makes',
      '      # cargo shell out to git, whose per-process GIT_CONFIG_* environment',
      '      # names the helper. The helper reads the token from the environment',
      '      # when git calls it, answers only for the declared origins, and an',
      '      # empty credential.helper reset keeps an ambient credential store',
      '      # (osxkeychain, store) from persisting the token after a fetch. The',
      '      # token never reaches a URL, argv, or stored git/cargo configuration.',
    ];
  }
  if (step.kind === CiWorkflowStepKind.SetupDevenv) {
    return [
      `      # Step ${step.number}. Composite action internals do not affect top-level job step`,
      '      # anchors; update the nx-smart --step values below if top-level steps move.',
    ];
  }
  if (step.kind === CiWorkflowStepKind.SetNxShas) {
    return [`      # Step ${step.number}`, '      # Sets the base and head SHAs required for the nx affected commands'];
  }
  if (step.kind === CiWorkflowStepKind.SaveNxCache) {
    return [
      `      # Step ${step.number}`,
      "      # Nx's database cache needs artifact files and .nx/workspace-data DB",
      '      # metadata restored together; GitHub Actions cache is only the archive',
      '      # transport. Save runs only after prior required steps succeed on the default',
      '      # branch, so PRs may restore shared cache but cannot publish it.',
      '      #',
      '      # Host-nix runners skip the transport entirely: setup-devenv puts their',
      '      # Nx cache on the shared /var/cache/ci bind, which already survives the',
      '      # job, so shipping it through the Actions cache would upload a copy of a',
      '      # cache the next job reads directly.',
    ];
  }
  return [`      # Step ${step.number}`];
}

function yamlLinesForStep(step: CiWorkflowStep, options: CiWorkflowDefinitionOptions, lane: ValidationLane): string[] {
  const inline = lane === 'producer' ? INLINE_VALIDATION : UNCONDITIONAL;
  const cleanup = lane === 'validator' ? "always() && needs.main.result == 'success'" : 'always()';
  switch (step.kind) {
    case CiWorkflowStepKind.Checkout:
      return [
        `      - name: ${step.name}`,
        `        uses: ${githubActionPins.checkout.ref} # ${githubActionPins.checkout.version}`,
        '        with:',
        '          # Full history includes blobs needed by nx affected after checkout credentials are removed.',
        '          fetch-depth: 0',
        '          persist-credentials: false',
      ];
    case CiWorkflowStepKind.SourceCheckouts:
      return sourceCheckoutsStepLines(step, options.sourceCheckouts ?? []);
    case CiWorkflowStepKind.CargoCredentials:
      return cargoCredentialStepLines(step, normalizeCargoCredentials(options.cargoCredentials ?? {}));
    case CiWorkflowStepKind.SetupDevenv:
      // One step everywhere. setup-devenv detects host-nix (GARM) vs ephemeral
      // and skips GH install/cache steps internally — same for ci/publish/managed.
      return [`      - name: ${step.name}`, '        id: setup', '        uses: ./.github/actions/setup-devenv'];

    case CiWorkflowStepKind.SetNxShas:
      return [
        `      - name: ${step.name}`,
        "        if: github.server_url == 'https://github.com' || endsWith(github.api_url, '/api/v3')",
        `        uses: ${githubActionPins.nxSetShas.ref} # ${githubActionPins.nxSetShas.version}`,
        '        with:',
        '          workflow-id: ci.yml',
      ];
    case CiWorkflowStepKind.RestoreNxCache:
      return [
        `      - name: ${step.name}`,
        '        id: nx-cache',
        // The shared bind is the cache on host runners; a restore there would
        // overwrite it with an older archive.
        "        if: steps.setup.outputs.host-runner != 'true'",
        '        uses: ./.github/actions/cache-nx',
      ];
    case CiWorkflowStepKind.Build:
      return nxSmartStep(step, 'build', 'Build');
    case CiWorkflowStepKind.BrowserTests:
      return nxSmartStep(step, 'test-browser', 'Browser Tests', inline);
    case CiWorkflowStepKind.Lint:
      return nxSmartStep(step, 'lint', 'Lint', inline);
    case CiWorkflowStepKind.UnitTests:
      return nxSmartStep(step, 'test', 'Unit Tests', inline);
    case CiWorkflowStepKind.MacosVerifyCheck: {
      const darwinArchives = darwinCrossTestArchives(options);
      const darwinGoManifests = darwinGoCrossTestManifests(options);
      const crossTestsArg =
        darwinArchives.length > 0
          ? ` --cross-tests "${darwinArchives.map((a) => cargoCrossTestArchiveTargetName(a.triple)).join(',')}"`
          : '';
      const goTestsArg =
        darwinGoManifests.length > 0
          ? ` --go-tests "${[...new Set(darwinGoManifests.map((m) => m.target))].join(',')}"`
          : '';
      return [
        `      - name: ${step.name}`,
        '        id: macos-verify-check',
        `        run: smoo github-ci macos-verify-needed${crossTestsArg}${goTestsArg}`,
      ];
    }
    case CiWorkflowStepKind.CrossToolchainPreflight: {
      const preflightLines = crossToolchainPreflight(options);
      const nonDarwinArchives = crossTestArchives(options).filter(
        (archive) => !archive.triple.endsWith(DARWIN_TRIPLE_SUFFIX),
      );
      const macosOnlyGate =
        hasCiLinuxCrossMacosVerify(options) && nonDarwinArchives.length === 0
          ? ["        if: steps.macos-verify-check.outputs.needed == 'true'"]
          : [];
      return [
        `      - name: ${step.name}`,
        ...macosOnlyGate,
        '        working-directory: .',
        ...platformProducerStepEnvLines(options),
        ...(preflightLines.length === 1
          ? [`        run: ${preflightLines[0]}`]
          : ['        run: |', '          set -euo pipefail', ...preflightLines.map((line) => `          ${line}`)]),
      ];
    }
    case CiWorkflowStepKind.CrossTestArchives: {
      const targets = (
        hasCiLinuxCrossMacosVerify(options)
          ? crossTestArchives(options).filter((archive) => !archive.triple.endsWith(DARWIN_TRIPLE_SUFFIX))
          : crossTestArchives(options)
      ).map((archive) => cargoCrossTestArchiveTargetName(archive.triple));
      return [
        `      - name: ${step.name}`,
        ...platformProducerStepEnvLines(options),
        `        run: smoo github-ci nx-run-many --targets "${targets.join(',')}"`,
      ];
    }
    case CiWorkflowStepKind.UploadCrossTestArchives:
      // Exactly the archives the sibling job EXECUTES, which is what keeps the
      // artifact's root where the download expects it: upload-artifact roots an
      // artifact at the least common ancestor of the files it uploaded, so a
      // foreign triple's archive under another cargo workspace would raise that
      // root to the repository and restore every path one directory too deep.
      // retention-days: 1 — the only consumer is that job in this same run, and
      // these archives are the whole workspace's test binaries.
      return artifactStepLines(options.actionsProvider, step.name, 'upload', [
        `name: ${CROSS_TEST_ARCHIVE_ARTIFACT}`,
        'path: |',
        ...darwinCrossTestArchives(options).map((archive) => `  ${archive.path}`),
        // error, not ignore: a missing archive means the cross build silently
        // produced nothing, and the execute job would then have nothing to run
        // and no reason to say so.
        'if-no-files-found: error',
        'retention-days: 1',
      ]);
    case CiWorkflowStepKind.DownloadCrossTestArchives:
      // Restores each archive at the path its own Nx target declares as output,
      // which is where the runner target reads it from. upload-artifact roots
      // the artifact at the least common ancestor of what it uploaded, so the
      // download path is that shared directory.
      return artifactStepLines(options.actionsProvider, step.name, 'download', [
        `name: ${CROSS_TEST_ARCHIVE_ARTIFACT}`,
        `path: ${crossTestArchiveDirectory(options)}`,
      ]);
    case CiWorkflowStepKind.CrossTests:
      // EXECUTES, and that is all it can do: every slice runner is `nextest run
      // --archive-file`, which extracts prebuilt binaries into its own temporary
      // directory and never invokes cargo (measured). The archives arrived from the
      // Linux job, so the runners run with their archive dependencies excluded; each
      // runner keys on its archive file's bytes.
      return [
        `      - name: ${step.name}`,
        `        run: smoo github-ci nx-run-arrived --targets "${darwinCrossTestRunnerGlobs(options).join(',')}"`,
      ];
    case CiWorkflowStepKind.MacosVerifyBuild: {
      const darwinArchives = darwinCrossTestArchives(options);
      const darwinGoManifests = darwinGoCrossTestManifests(options);
      const crossTestsArg =
        darwinArchives.length > 0
          ? ` --cross-tests "${darwinArchives.map((a) => cargoCrossTestArchiveTargetName(a.triple)).join(',')}"`
          : '';
      const goTestsArg =
        darwinGoManifests.length > 0
          ? ` --go-tests "${[...new Set(darwinGoManifests.map((m) => m.target))].join(',')}"`
          : '';
      return [
        `      - name: ${step.name}`,
        "        if: steps.macos-verify-check.outputs.needed == 'true'",
        ...platformProducerStepEnvLines(options),
        `        run: smoo github-ci collect-macos-verify --out-dir "${githubExpression('runner.temp')}/ci-macos-verify"${crossTestsArg}${goTestsArg}`,
      ];
    }
    case CiWorkflowStepKind.MacosVerifyPlan: {
      const archiveArgs = darwinCrossTestArchives(options)
        .map((archive) => ` --archive "@workspace:${archive.path}"`)
        .join('');
      const goTestArgs = darwinGoCrossTestManifests(options)
        .map((manifest) => ` --go-tests "${manifest.project}:${manifest.path}"`)
        .join('');
      const runtimeTag =
        options.macosRunsOn === undefined
          ? 'macos-latest'
          : Array.isArray(options.macosRunsOn)
            ? options.macosRunsOn.join(',')
            : options.macosRunsOn;
      return [
        `      - name: ${step.name}`,
        '        id: macos-verify-plan',
        "        if: steps.macos-verify-check.outputs.needed == 'true'",
        '        working-directory: .',
        '        run:',
        `          node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-platform-test-runner.js plan --target aarch64-apple-darwin --source-sha "${githubExpression('github.sha')}" --runtime-tag "${runtimeTag}" --github-output "$GITHUB_OUTPUT"${archiveArgs}${goTestArgs} --output "${githubExpression('runner.temp')}/ci-macos-verify/platform-test-manifest.json" --stage-runner "${githubExpression('runner.temp')}/ci-macos-verify/platform-test-runner.mjs"`,
      ];
    }
    case CiWorkflowStepKind.UploadMacosVerifyOutputs:
      return artifactStepLines(
        options.actionsProvider,
        step.name,
        'upload',
        [
          `name: ci-macos-verify-${githubExpression('github.run_id')}`,
          `path: ${githubExpression('runner.temp')}/ci-macos-verify`,
          'if-no-files-found: error',
          'retention-days: 1',
          'include-hidden-files: true',
        ],
        "success() && steps.macos-verify-check.outputs.needed == 'true' && steps.macos-verify-plan.outputs.has-uncached != 'false'",
      );
    case CiWorkflowStepKind.ManagedFilesCheck:
      // Runs on every event, pull requests included: the package policies fail the job, since
      // nothing heals them, while --warn keeps managed-file drift non-blocking and publishes the
      // step output `drifted=<count>` for the dispatch step below. The check is nearly free here
      // (devenv is already up).
      return [`      - name: ${step.name}`, '        id: managed-drift', '        run: smoo monorepo check --warn'];
    case CiWorkflowStepKind.ManagedFilesDispatch:
      // Dispatches the managed-files workflow, which maintains the persistent
      // review PR, from the default branch only. workflow_dispatch is exempt from
      // GitHub's GITHUB_TOKEN recursion guard, so the default token suffices.
      return [
        `      - name: ${step.name}`,
        '        if: >-',
        "          ${{ github.event_name == 'push' && github.ref == format('refs/heads/{0}',",
        "          github.event.repository.default_branch) && steps.managed-drift.outputs.drifted != '' &&",
        "          steps.managed-drift.outputs.drifted != '0' }}",
        '        run: smoo github-ci dispatch-workflow --workflow managed-files.yml --ref "$GITHUB_REF_NAME"',
      ];
    case CiWorkflowStepKind.Deploy:
      return [
        `      - name: ${step.name}`,
        '        id: deploy',
        '        if: >-',
        '          ${{',
        `            (${STAGE_PR.join(' &&\n              ')}) ||`,
        `            (github.event_name == 'push' && github.ref == ${stagingRefLiteral(options)})`,
        '          }}',
        ...deployStepSecretEnvLines(options),
        `        run: smoo github-ci nx-deploy --mode run-many --name "Deploy Stage" --step ${step.number}`,
      ];
    case CiWorkflowStepKind.SaveNxCache:
      return [
        `      - name: ${step.name}`,
        '        if:',
        "          ${{ steps.setup.outputs.host-runner != 'true' && github.event_name == 'push' && github.ref ==",
        "          format('refs/heads/{0}', github.event.repository.default_branch) && steps.nx-cache.outputs.cache-hit != 'true'",
        '          }}',
        `        uses: ${githubActionPins.cacheSave.ref} # ${githubActionPins.cacheSave.version}`,
        '        with:',
        '          path: |',
        '            .nx/cache',
        '            .nx/workspace-data/*.db*',
        '          key: ${{ runner.os }}-${{ runner.arch }}-nx-db-v1-${{ github.sha }}',
      ];
    case CiWorkflowStepKind.UploadTraceDbs:
      return artifactStepLines(
        options.actionsProvider,
        step.name,
        'upload',
        [
          'name: trace-results-${{ github.run_id }}',
          'path: |',
          ...TRACE_DB_ARTIFACT_GLOBS.map((glob) => `  ${glob}`),
          "  ${{ job.status == 'failure' && format('{0}/project-graph.json', env.NX_WORKSPACE_DATA_DIRECTORY || '.nx/workspace-data') || '' }}",
          "  ${{ job.status == 'failure' && format('{0}/d/daemon.log', env.NX_WORKSPACE_DATA_DIRECTORY || '.nx/workspace-data') || '' }}",
          'if-no-files-found: ignore',
          'retention-days: 14',
          'include-hidden-files: true',
        ],
        lane === 'producer'
          ? "always() && (github.event_name != 'pull_request' || steps.deploy.outcome == 'skipped' || !success())"
          : cleanup,
      );
    case CiWorkflowStepKind.SaveNixDevenv:
      return [
        `      - name: ${step.name}`,
        '        # always() still saves after a red job. Nix NAR is ephemeral-only;',
        '        # devenv eval-cache also saves on host-nix when setup missed.',
        `        if: ${cleanup}`,
        '        uses: ./.github/actions/save-nix-devenv',
        '        with:',
        '          devenv-cache-hit: ${{ steps.setup.outputs.devenv-cache-hit }}',
      ];
  }
}

/**
 * One clone command per declared sibling source, pinned to its configured
 * ref. The step's `if` keeps fork PRs — which receive no secrets — from
 * touching source-read credentials, and their builds would lack the private
 * siblings anyway. The clone URL stays clean: authorization rides per git
 * command through `GIT_CONFIG_*` environment config whose
 * `http.<origin>.extraheader` key names the exact origin, so the token never
 * reaches argv, a file, the sibling's stored `.git/config`, or any other
 * host. The token itself is only ever a shell expansion of the step env.
 */
function shellArg(value: string): string {
  if (/^[A-Za-z0-9_./:=+@~-]+$/.test(value)) {
    return value;
  }
  return `'${value.replaceAll("'", "'\\''")}'`;
}

export function sourceCheckoutsStepLines(
  step: CiWorkflowStep,
  checkouts: readonly PackageSourceCheckoutConfig[],
): string[] {
  const lines = [`      - name: ${step.name}`, ...SAME_REPO_GATE_FOLDED];
  const tokenEnvs = [
    ...new Set(checkouts.map((checkout) => checkout.tokenEnv).filter((env): env is string => env !== undefined)),
  ];
  if (tokenEnvs.length > 0) {
    lines.push('        env:');
    for (const env of tokenEnvs) {
      lines.push(`          ${env}: ${githubExpression(`secrets.${env}`)}`);
    }
  }
  const args: string[] = [];
  for (const checkout of checkouts.map(normalizeSourceCheckout)) {
    args.push(
      '--checkout',
      shellArg(checkout.path),
      shellArg(checkout.repository),
      shellArg(checkout.ref ?? ''),
      shellArg(checkout.tokenEnv ?? ''),
    );
  }
  lines.push(`        run: ./github-actions-bootstrap.sh checkout-sibling-sources ${args.join(' ')}`);
  return lines;
}

/** Mechanism errors surface at managed-file render time, never inside CI. */
export function normalizeSourceCheckout(config: PackageSourceCheckoutConfig): PackageSourceCheckoutConfig {
  if (config.path === undefined || config.path === '' || config.path.startsWith('/')) {
    throw new Error(
      `smoo.github.sourceCheckouts entry needs a path relative to the workspace root, got ${JSON.stringify(config.path)}`,
    );
  }
  let url: URL | null = null;
  try {
    url = config.repository === undefined ? null : new URL(config.repository);
  } catch {
    url = null;
  }
  if (
    url === null ||
    url.protocol !== 'https:' ||
    url.username !== '' ||
    url.password !== '' ||
    url.search !== '' ||
    url.hash !== ''
  ) {
    throw new Error(
      `smoo.github.sourceCheckouts entry needs a credential-free https repository URL, got ${JSON.stringify(config.repository)}`,
    );
  }
  if (config.tokenEnv !== undefined && !/^[A-Z_][A-Z0-9_]*$/.test(config.tokenEnv)) {
    throw new Error(
      `smoo.github.sourceCheckouts entry needs an upper-case secret env name, got ${JSON.stringify(config.tokenEnv)}`,
    );
  }
  return config;
}

/**
 * Job env lines carrying the declared Nx remote cache. The pair rides the job
 * env rather than a step because every Nx invocation in the job — build, lint,
 * tests, deploy — reads it, and Nx enables the cache on a nonempty server
 * alone: an empty or absent token would make it authenticate with nothing and
 * fail every task on 401, which is why the job carries the same fork-PR gate
 * as a private dependency install (see `renderCiWorkflowHeader`).
 *
 * A declared `internalServer` is the address the repository's own runners use, exactly as a git origin's
 * `internalMirror` is: both say those runners sit inside that network. A job on any other runner — a GitHub-hosted
 * one, a macOS label — sits outside it and reaches the public `server`, as a developer shell does. Each job names
 * its reach, so no job is pointed at an address its runner cannot route to.
 * Mechanism errors surface at managed-file render time, never inside CI.
 */
export function remoteCacheJobEnvLines(config: PackageRemoteCacheConfig | undefined, reach: CacheReach): string {
  if (config === undefined) {
    return '';
  }
  const normalized = normalizeRemoteCache(config);
  const publicOrigin = publicCacheOrigin(normalized);
  const server = reach === 'internal' ? (normalized.internalServer ?? publicOrigin) : publicOrigin;
  const lines = [`      NX_SELF_HOSTED_REMOTE_CACHE_SERVER: ${server}\n`];
  if (normalized.auth === 'oidc') {
    lines.push(`      NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE: ${publicOrigin}\n`);
  }
  if (normalized.tokenSecret !== undefined) {
    lines.push(
      `      NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN: ${githubExpression(`secrets.${normalized.tokenSecret}`)}\n`,
    );
  }
  for (const extraEnv of normalized.extraServerEnv ?? []) {
    lines.push(`      ${extraEnv}: ${server}\n`);
  }
  return lines.join('');
}

/**
 * Which origin of a declared remote cache a job reaches: `internal` for a job on the repository's own runners
 * (`smoo.github.runsOn`), inside the network `internalServer` names; `public` for any other runner, which reaches
 * only `server`.
 */
export type CacheReach = 'internal' | 'public';

/**
 * The public origin as a job env value: the declared origin, or the expression that reads the repository variable
 * naming it.
 */
function publicCacheOrigin(config: LiteralCacheOrigin | VariableCacheOrigin): string {
  return 'serverVariable' in config ? githubExpression(`vars.${config.serverVariable}`) : config.server;
}

/** Mechanism errors surface at managed-file render time, never inside CI. */
export function normalizeRemoteCache(config: PackageRemoteCacheConfig): PackageRemoteCacheConfig {
  const literal = 'server' in config ? config.server : undefined;
  if ('server' in config && 'serverVariable' in config) {
    throw new Error('smoo.remoteCache names its public origin twice; declare server or serverVariable, not both');
  }
  if (literal !== undefined) {
    assertCacheOrigin('smoo.remoteCache', 'server', literal);
  } else if (!('serverVariable' in config) || !/^[A-Z_][A-Z0-9_]*$/.test(config.serverVariable)) {
    throw new Error(
      `smoo.remoteCache needs server, or an upper-case repository variable name for serverVariable, got ${JSON.stringify(config)}`,
    );
  }
  if (config.internalServer !== undefined) {
    assertCacheOrigin('smoo.remoteCache', 'internalServer', config.internalServer);
    if (config.internalServer === literal) {
      throw new Error(
        `smoo.remoteCache internalServer repeats server ${literal}; drop internalServer or point it at the address internal runners reach`,
      );
    }
  }
  const auth = config.auth ?? 'token';
  if (auth !== 'token' && auth !== 'oidc') {
    throw new Error(`smoo.remoteCache.auth must be "token" or "oidc", got ${JSON.stringify(config.auth)}`);
  }
  if (auth === 'token') {
    if (typeof config.tokenSecret !== 'string' || !/^[A-Z_][A-Z0-9_]*$/.test(config.tokenSecret)) {
      throw new Error(
        `smoo.remoteCache needs an upper-case secret name for tokenSecret, got ${JSON.stringify(config.tokenSecret)}`,
      );
    }
  } else if (config.tokenSecret !== undefined && !/^[A-Z_][A-Z0-9_]*$/.test(config.tokenSecret)) {
    throw new Error(
      `smoo.remoteCache needs an upper-case secret name for tokenSecret, got ${JSON.stringify(config.tokenSecret)}`,
    );
  }
  if (config.extraServerEnv !== undefined) {
    if (!Array.isArray(config.extraServerEnv)) {
      throw new Error('smoo.remoteCache.extraServerEnv must be an array of upper-case variable names');
    }
    const seen = new Set<string>(['NX_SELF_HOSTED_REMOTE_CACHE_SERVER', 'NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE']);
    for (const envName of config.extraServerEnv) {
      if (typeof envName !== 'string' || !/^[A-Z_][A-Z0-9_]*$/.test(envName)) {
        throw new Error(
          `smoo.remoteCache.extraServerEnv needs upper-case variable names, got ${JSON.stringify(envName)}`,
        );
      }
      if (seen.has(envName)) {
        throw new Error(`smoo.remoteCache.extraServerEnv duplicates ${envName}`);
      }
      seen.add(envName);
    }
  }
  return config;
}

/**
 * A cache origin is exactly `scheme://host[:port]`. Nx appends
 * `/v1/cache/<hash>` to it, so a trailing slash silently requests a doubled
 * slash the server routes nowhere, and a path or credential would be dropped
 * or leaked rather than honored.
 */
function assertCacheOrigin(declaration: string, field: 'server' | 'internalServer', value: string): void {
  let url: URL | null = null;
  try {
    url = new URL(value);
  } catch {
    url = null;
  }
  if (
    url === null ||
    (url.protocol !== 'https:' && url.protocol !== 'http:') ||
    url.pathname !== '/' ||
    value.endsWith('/') ||
    url.username !== '' ||
    url.password !== '' ||
    url.search !== '' ||
    url.hash !== ''
  ) {
    throw new Error(
      `${declaration} ${field} needs a credential-free http(s) origin with no path and no trailing slash, got ${JSON.stringify(value)}`,
    );
  }
}

/**
 * The default branch's own runs: a push to it, or a workflow dispatched on it (a release). These are the only lanes
 * given the mbx write token. A pull request's ref is never the default branch, and `pull_request_target` is left out
 * because its ref is the base branch while the code it runs is not.
 */
const DEFAULT_BRANCH_LANE =
  "(github.event_name == 'push' || github.event_name == 'workflow_dispatch') && github.ref == format('refs/heads/{0}', github.event.repository.default_branch)";

/**
 * Job env lines carrying the declared mbx remote cache (`smoo.mbxRemote`). setup-devenv routes Cargo through mbx's
 * Cargo shim when `MBX_REMOTE_URL` is set, so these lines are what turn mbx on for the job; `reach` picks the origin
 * exactly as for the Nx cache. The token is chosen by lane: the write token and `MBX_REMOTE_TRUST_WRITES` on the
 * default branch's own runs, the read-only token everywhere else. mbx's own write policy cannot make that call here:
 * it requires `GITHUB_REF_PROTECTED`, which Forgejo Actions never sets, and it reads a release's `workflow_dispatch`
 * as untrusted. The server's grant on the token is what stops any other job publishing.
 * Mechanism errors surface at managed-file render time, never inside CI.
 */
export function mbxRemoteJobEnvLines(config: PackageMbxRemoteConfig | undefined, reach: CacheReach): string {
  if (config === undefined) {
    return '';
  }
  const normalized = normalizeMbxRemote(config);
  const server =
    reach === 'internal' ? (normalized.internalServer ?? publicCacheOrigin(normalized)) : publicCacheOrigin(normalized);
  const token = `${DEFAULT_BRANCH_LANE} && secrets.${normalized.writeTokenSecret} || secrets.${normalized.readTokenSecret}`;
  return [
    `      MBX_REMOTE_URL: ${server}\n`,
    `      MBX_REMOTE_NAMESPACE: ${normalized.namespace}\n`,
    // One expression per line: a folded scalar would split the lane condition, and Prettier refolds it otherwise.
    '      # prettier-ignore\n',
    `      MBX_REMOTE_TOKEN: ${githubExpression(token)}\n`,
    '      # prettier-ignore\n',
    `      MBX_REMOTE_TRUST_WRITES: ${githubExpression(DEFAULT_BRANCH_LANE)}\n`,
  ].join('');
}

/** Mechanism errors surface at managed-file render time, never inside CI. */
export function normalizeMbxRemote(config: PackageMbxRemoteConfig): PackageMbxRemoteConfig {
  if ('server' in config && 'serverVariable' in config) {
    throw new Error('smoo.mbxRemote names its public origin twice; declare server or serverVariable, not both');
  }
  if ('server' in config) {
    assertMbxOrigin('server', config.server);
  } else if (!/^[A-Z_][A-Z0-9_]*$/.test(config.serverVariable)) {
    throw new Error(
      `smoo.mbxRemote needs server, or an upper-case repository variable name for serverVariable, got ${JSON.stringify(config)}`,
    );
  }
  if (config.internalServer !== undefined) {
    assertMbxOrigin('internalServer', config.internalServer);
  }
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]*(\/[A-Za-z0-9][A-Za-z0-9._-]*)*$/.test(config.namespace)) {
    throw new Error(
      `smoo.mbxRemote namespace must be slash-separated segments of letters, digits, '.', '_' and '-', got ${JSON.stringify(config.namespace)}`,
    );
  }
  for (const [field, name] of [
    ['writeTokenSecret', config.writeTokenSecret],
    ['readTokenSecret', config.readTokenSecret],
  ] as const) {
    if (!/^[A-Z_][A-Z0-9_]*$/.test(name)) {
      throw new Error(`smoo.mbxRemote needs an upper-case secret name for ${field}, got ${JSON.stringify(name)}`);
    }
  }
  if (config.writeTokenSecret === config.readTokenSecret) {
    throw new Error(
      `smoo.mbxRemote writeTokenSecret and readTokenSecret both name ${config.writeTokenSecret}; untrusted jobs would hold the write token`,
    );
  }
  return config;
}

/**
 * An mbx origin is a cache origin mbx will send its token to: HTTPS, or plain HTTP to a loopback address only, which
 * is mbx's own rule (it refuses the remote otherwise), checked here so a bad declaration fails at render time.
 */
function assertMbxOrigin(field: 'server' | 'internalServer', value: string): void {
  assertCacheOrigin('smoo.mbxRemote', field, value);
  const url = new URL(value);
  const loopback =
    url.hostname === 'localhost' || url.hostname === '[::1]' || /^127\.\d+\.\d+\.\d+$/.test(url.hostname);
  if (url.protocol === 'http:' && !loopback) {
    throw new Error(
      `smoo.mbxRemote ${field} ${JSON.stringify(value)} is plain HTTP to a non-loopback host; mbx sends its token only over HTTPS or to loopback`,
    );
  }
}

/**
 * Job env lines carrying the declared Cargo credential secrets. Both registry
 * tokens and git-origin tokens ride the job env so the credential helper is
 * still in scope when cargo spawns git much later in the build. Fork PRs
 * receive empty values and skip the helper step, so nothing answers for a
 * private origin there.
 */
export function cargoCredentialJobEnvLines(config: PackageCargoCredentialsConfig | undefined): string {
  if (config === undefined) {
    return '';
  }
  const tokenEnvs = distinctCargoTokenEnvs(normalizeCargoCredentials(config));
  if (tokenEnvs.length === 0) {
    return '';
  }
  return tokenEnvs.map((env) => `      ${env}: ${githubExpression(`secrets.${env}`)}\n`).join('');
}

/**
 * The credential-transport step preflights every declared token, then writes a
 * host-gated helper script into `$RUNNER_TEMP` for git origins and points the
 * per-process `GIT_CONFIG_*` environment at it through GITHUB_ENV, plus
 * `CARGO_NET_GIT_FETCH_WITH_CLI` so Cargo shells out to git. Runners whose
 * egress requires a proxy export it as `HTTP(S)_PROXY`, which cargo honors
 * natively but git never reads, so the step mirrors it into git config or
 * Cargo git fetches bypass the proxy and fail to connect. Origins with an
 * `internalMirror` are rewritten to the mirror with `url.<mirror>.insteadOf`
 * and the helper answers the same credential for the mirror's host, since git
 * passes helpers the rewritten URL. The helper reads the environment at call
 * time and answers only for declared origins. Declared `sshOrigins` rewrite
 * onto the same mirror and stay credential-free: the rewrite happens before
 * transport, so git only ever asks for the mirror, and an SSH pin the runner
 * has no key for fails loudly instead of collecting a token.
 * Mechanism errors surface at managed-file render time, never inside CI.
 */
export function cargoCredentialStepLines(step: CiWorkflowStep, config: PackageCargoCredentialsConfig): string[] {
  const normalized = normalizeCargoCredentials(config);
  const origins = normalized.gitOrigins ?? [];
  const tokenEnvs = distinctCargoTokenEnvs(normalized);
  const lines = [`      - name: ${step.name}`, ...SAME_REPO_GATE_FOLDED];
  lines.push('        env:');
  for (const env of tokenEnvs) {
    lines.push(`          ${env}: ${githubExpression(`secrets.${env}`)}`);
  }
  const args: string[] = [];
  for (const env of tokenEnvs) {
    args.push('--require-env', shellArg(env));
  }
  for (const origin of origins) {
    const url = new URL(origin.origin);
    args.push('--origin', shellArg(`${url.protocol}//${url.host}`), shellArg(origin.tokenEnv));
    if (origin.internalMirror !== undefined) {
      const mirror = new URL(origin.internalMirror);
      const scheme = mirror.protocol === 'http:' ? 'http' : 'https';
      args.push('--origin', shellArg(`${scheme}://${mirror.host}`), shellArg(origin.tokenEnv));
      const mirrorBase = `${mirror.protocol}//${mirror.host}/`;
      for (const prefix of mirrorRewritePrefixes(origin)) {
        args.push('--rewrite', shellArg(mirrorBase), shellArg(prefix));
      }
    }
  }
  lines.push(`        run: ./github-actions-bootstrap.sh prepare-cargo-credentials ${args.join(' ')}`);
  return lines;
}

/**
 * Every URL prefix a mirrored origin rewrites from: the declared https origin
 * first, then each declared SSH spelling of the same forge. One `insteadOf`
 * value per prefix, because git matches them as literal prefixes and derives
 * no spelling from another. Rendering runs after `normalizeCargoCredentials`,
 * which parsed and refused every malformed entry.
 */
function mirrorRewritePrefixes(origin: PackageCargoGitOrigin): string[] {
  const originUrl = new URL(origin.origin);
  return [
    `${originUrl.protocol}//${originUrl.host}/`,
    ...(origin.sshOrigins ?? []).map((spelling) => sshRewritePrefix(new URL(spelling))),
  ];
}

/**
 * The SSH spelling as a rewritable prefix: userinfo is part of the spelling
 * git matches, and the trailing slash keeps `ssh://host:2223` from also
 * rewriting `ssh://host:22230/`.
 */
function sshRewritePrefix(spelling: URL): string {
  return `ssh://${spelling.username === '' ? '' : `${spelling.username}@`}${spelling.host}/`;
}

function distinctCargoTokenEnvs(config: PackageCargoCredentialsConfig): string[] {
  const seen = new Set<string>();
  for (const env of config.registryTokenEnvs ?? []) {
    seen.add(env);
  }
  for (const origin of config.gitOrigins ?? []) {
    seen.add(origin.tokenEnv);
  }
  return [...seen];
}

/** Mechanism errors surface at managed-file render time, never inside CI. */
export function normalizeCargoCredentials(config: PackageCargoCredentialsConfig): PackageCargoCredentialsConfig {
  for (const env of config.registryTokenEnvs ?? []) {
    if (!/^CARGO_REGISTRIES_[A-Z0-9_]+_TOKEN$/.test(env)) {
      throw new Error(
        `smoo.github.cargoCredentials needs upper-case secret env names matching CARGO_REGISTRIES_<NAME>_TOKEN for registryTokenEnvs, got ${JSON.stringify(env)}`,
      );
    }
  }
  const hosts = new Set<string>();
  const sshPrefixes = new Set<string>();
  for (const origin of config.gitOrigins ?? []) {
    const host = new URL(normalizeCargoGitOrigin(origin).origin).host;
    if (hosts.has(host)) {
      throw new Error(`smoo.github.cargoCredentials repeats git origin host ${host}; declare one token per origin`);
    }
    hosts.add(host);
    for (const spelling of origin.sshOrigins ?? []) {
      // One spelling, one rewrite, whole config: a repeat renders two
      // identical insteadOf keys and git silently keeps the last one read.
      const prefix = sshRewritePrefix(assertSshOrigin(spelling));
      if (sshPrefixes.has(prefix)) {
        throw new Error(
          `smoo.github.cargoCredentials repeats the sshOrigins spelling ${prefix}; declare each spelling once, on the origin whose mirror rewrites it`,
        );
      }
      sshPrefixes.add(prefix);
    }
  }
  if ((config.registryTokenEnvs?.length ?? 0) === 0 && (config.gitOrigins?.length ?? 0) === 0) {
    throw new Error(
      'smoo.github.cargoCredentials needs at least one gitOrigins or registryTokenEnvs entry, got an empty configuration',
    );
  }
  return config;
}

function normalizeCargoGitOrigin(origin: PackageCargoGitOrigin): PackageCargoGitOrigin {
  let url: URL | null = null;
  try {
    url = origin.origin === undefined ? null : new URL(origin.origin);
  } catch {
    url = null;
  }
  if (
    url === null ||
    url.protocol !== 'https:' ||
    url.pathname !== '/' ||
    url.username !== '' ||
    url.password !== '' ||
    url.search !== '' ||
    url.hash !== ''
  ) {
    throw new Error(
      `smoo.github.cargoCredentials gitOrigins entry needs a credential-free https origin without a path, got ${JSON.stringify(origin.origin)}`,
    );
  }
  if (!/^[A-Z_][A-Z0-9_]*$/.test(origin.tokenEnv)) {
    throw new Error(
      `smoo.github.cargoCredentials gitOrigins entry needs an upper-case secret env name, got ${JSON.stringify(origin.tokenEnv)}`,
    );
  }
  if (origin.internalMirror !== undefined) {
    let mirror: URL | null = null;
    try {
      mirror = new URL(origin.internalMirror);
    } catch {
      mirror = null;
    }
    if (
      mirror === null ||
      (mirror.protocol !== 'https:' && mirror.protocol !== 'http:') ||
      mirror.pathname !== '/' ||
      mirror.username !== '' ||
      mirror.password !== '' ||
      mirror.search !== '' ||
      mirror.hash !== ''
    ) {
      throw new Error(
        `smoo.github.cargoCredentials gitOrigins entry needs a credential-free http(s) internalMirror origin without a path, got ${JSON.stringify(origin.internalMirror)}`,
      );
    }
    if (mirror.host === url.host && mirror.protocol === url.protocol) {
      throw new Error(
        `smoo.github.cargoCredentials gitOrigins entry rewrites ${origin.origin} to itself; drop internalMirror or point it at the internal mirror`,
      );
    }
  }
  if (origin.sshOrigins !== undefined) {
    if (origin.internalMirror === undefined) {
      throw new Error(
        `smoo.github.cargoCredentials gitOrigins entry declares sshOrigins for ${origin.origin} without an internalMirror to rewrite them onto; an SSH spelling is a rewrite source and nothing else`,
      );
    }
    if (origin.sshOrigins.length === 0) {
      throw new Error(
        `smoo.github.cargoCredentials gitOrigins entry for ${origin.origin} declares an empty sshOrigins list; name every SSH spelling a lockfile can carry, or omit the field`,
      );
    }
    for (const spelling of origin.sshOrigins) {
      assertSshOrigin(spelling);
    }
  }
  return origin;
}

/**
 * One declared SSH spelling, parsed. Credential-free and path-free: a
 * password here would be a secret committed in package.json, and a path
 * would rewrite a single repository instead of the forge. scp syntax
 * (`git@host:org/repo.git`) is no URL, so git cannot rewrite it from a Cargo
 * or uv pin at all; the `ssh://` spelling is the one to declare.
 */
function assertSshOrigin(spelling: string): URL {
  let ssh: URL | null = null;
  try {
    ssh = new URL(spelling);
  } catch {
    ssh = null;
  }
  if (
    ssh === null ||
    ssh.protocol !== 'ssh:' ||
    ssh.host === '' ||
    (ssh.pathname !== '' && ssh.pathname !== '/') ||
    ssh.password !== '' ||
    ssh.search !== '' ||
    ssh.hash !== ''
  ) {
    throw new Error(
      `smoo.github.cargoCredentials gitOrigins entry needs credential-free ssh:// sshOrigins without a path, got ${JSON.stringify(spelling)}`,
    );
  }
  return ssh;
}

/**
 * The same-repo gate as prettier folds it: the raw single line exceeds the
 * print width, so the generator emits the folded form itself to keep the
 * checked-in managed output byte-identical across regeneration and hooks.
 */
export const SAME_REPO_GATE_FOLDED = [
  '        if:',
  "          ${{ github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository",
  '          }}',
];

/**
 * The first push branch is the one whose pushes queue behind a running CI run, and, with deploy, deploy the staging
 * stage.
 */
function stagingPushBranch(options: CiWorkflowDefinitionOptions): string {
  return options.pushBranches[0];
}

/**
 * A YAML scalar for operator-configured names. Plain-safe names stay bare so
 * generated output stays readable; anything YAML-significant is double-quoted
 * (JSON string syntax is valid YAML for these values) rather than rejecting
 * names the platform itself accepts.
 */
function yamlScalar(value: string): string {
  if (/^[A-Za-z0-9_][A-Za-z0-9_./-]*$/.test(value) && parseYaml(value) === value) {
    return value;
  }
  return JSON.stringify(value);
}

/**
 * A `refs/heads/<branch>` GitHub expression literal. Single quotes double
 * inside expression literals; the branch itself is never restricted here
 * because git permits quotes in ref names.
 */
function stagingRefLiteral(options: CiWorkflowDefinitionOptions): string {
  return `'refs/heads/${stagingPushBranch(options).replaceAll("'", "''")}'`;
}

/** A job's `environment:` line, or nothing when no GitHub Environment is declared. */
export function environmentLine(name: string | undefined): string {
  return name ? `    environment: ${yamlScalar(name)}\n` : '';
}

/** The Cloudflare credentials a deploy step carries, env var name → default repository secret name. */
const CLOUDFLARE_DEPLOY_SECRETS: Record<string, string> = {
  CLOUDFLARE_API_TOKEN: 'CLOUDFLARE_API_TOKEN',
  CLOUDFLARE_ACCOUNT_ID: 'CLOUDFLARE_ACCOUNT_ID',
};

/**
 * The step-scoped `env:` block for a deploy step. Step scope is the property
 * being rendered, not an accident of indentation: job env would hand the
 * deployment credentials to every other step in that job — checkout, setup,
 * build, and in the publish workflow the pending-release repair and the npm
 * publish itself.
 *
 * An explicit declaration wins over the provider default, so a repo whose
 * Cloudflare credentials live under different repository secret names says so
 * once in `deploySecrets` instead of being overridden here.
 */
export function deployStepSecretEnvLines(config: DeployStepSecretConfig): string[] {
  const cloudflare = config.deployProvider === 'cloudflare' ? CLOUDFLARE_DEPLOY_SECRETS : {};
  return secretEnvLines({ ...cloudflare, ...config.deploySecrets });
}

/**
 * The step env for a step that acts on Cloudflare as the stage deploy did: the
 * two Cloudflare credentials, read from the secrets `deployStepSecretEnvLines`
 * names for them, and none of the other deploy secrets, which such a step
 * never uses.
 */
export function cloudflareCredentialEnvLines(deploySecrets: Record<string, string> | undefined): string[] {
  const credentials = Object.entries(CLOUDFLARE_DEPLOY_SECRETS).map(([name, secret]) => [
    name,
    deploySecrets?.[name] ?? secret,
  ]);
  return secretEnvLines(Object.fromEntries(credentials));
}

/** A step-level `env:` block mapping env var names to repository secrets; nothing when there are none. */
function secretEnvLines(secrets: Record<string, string>): string[] {
  const entries = Object.entries(secrets);
  if (entries.length === 0) return [];
  return [
    '        env:',
    ...entries.map(([name, secret]) => `          ${name}: ${githubExpression(`secrets.${secret}`)}`),
  ];
}

/** Optional lines as a newline-terminated block, or nothing, so templates never gain a blank line. */
function renderOptionalLines(lines: string[]): string {
  return lines.length > 0 ? `${lines.join('\n')}\n` : '';
}

function nxSmartStep(step: CiWorkflowStep, target: string, name: string, conditions = UNCONDITIONAL): string[] {
  return [
    `      - name: ${step.name}`,
    ...conditions,
    `        run: ${step.kind === CiWorkflowStepKind.Build ? 'NX_VERBOSE_LOGGING=true ' : ''}smoo github-ci nx-smart --target ${target} --name "${name}" --step ${step.number}`,
  ];
}

function renderYamlList(values: string[], spaces: number): string {
  const indent = ' '.repeat(spaces);
  return values.map((value) => `${indent}- ${value}`).join('\n');
}
/**
 * Top-level step numbers for the jobs after Validate. Checkout is always 2 (1
 * is GitHub's automatic "Set up job"); every preflight the main job runs also
 * runs here before SetupDevenv, so the middle and cleanup anchors shift with
 * the configuration instead of baking a fixed step number.
 *
 * `middle` is the FIRST of the job's own steps. A job with more than one — the
 * cross-test job downloads before it runs — passes how many it has, so the
 * cleanup anchor stays the number of the step GitHub will actually report.
 */
interface FollowUpStepNumbers {
  cargo: number | undefined;
  sources: number | undefined;
  setup: number;
  middle: number;
  cleanup: number;
}

function followUpStepNumbers(options: CiWorkflowDefinitionOptions, middleSteps = 1): FollowUpStepNumbers {
  let number = 3;
  const cargo = options.cargoCredentials !== undefined ? number++ : undefined;
  const sources = options.sourceCheckouts?.length ? number++ : undefined;
  const setup = number++;
  const middle = number;
  number += middleSteps;
  const cleanup = number++;
  return { cargo, sources, setup, middle, cleanup };
}

/** Checkout plus every preflight the main job runs, numbered so later anchors track the configuration. */
function followUpSetupSteps(options: CiWorkflowDefinitionOptions, numbers: FollowUpStepNumbers): CiWorkflowStep[] {
  const steps: CiWorkflowStep[] = [{ kind: CiWorkflowStepKind.Checkout, name: '📥 Checkout', number: 2 }];
  if (numbers.cargo !== undefined && options.cargoCredentials !== undefined) {
    steps.push({ kind: CiWorkflowStepKind.CargoCredentials, name: 'Prepare Cargo credentials', number: numbers.cargo });
  }
  if (numbers.sources !== undefined) {
    steps.push({
      kind: CiWorkflowStepKind.SourceCheckouts,
      name: '📦 Check out sibling sources',
      number: numbers.sources,
    });
  }
  steps.push({ kind: CiWorkflowStepKind.SetupDevenv, name: '🧱 Setup Nix/devenv', number: numbers.setup });
  return steps;
}

/** The final cache-save step, at its configured anchor. */
function followUpCleanupStep(numbers: FollowUpStepNumbers): CiWorkflowStep[] {
  return [{ kind: CiWorkflowStepKind.SaveNixDevenv, name: '🧹 Cleanup and cache Nix/devenv', number: numbers.cleanup }];
}

/**
 * How long the darwin execution job may take, download included. Generous
 * because the archive is the whole workspace's test binaries, and bounded
 * because the runner behind `macosRunsOn` may be one person's laptop: an
 * unreachable runner queues, and this number is when the run says so.
 */
const CROSS_TEST_JOB_TIMEOUT_MINUTES = 30;

/** Rust names every Apple-desktop triple this way; iOS and simulator do not. */
const DARWIN_TRIPLE_SUFFIX = '-apple-darwin';

/** One artifact carrying every triple's archive, scoped to the run that built it. */
const CROSS_TEST_ARCHIVE_ARTIFACT = `cross-test-archives-${githubExpression('github.run_id')}`;

/**
 * Executes the cross-built test binaries on a machine where they are native.
 *
 * This job COMPILES NOTHING, and cannot: its only Rust input is the archive the
 * Validate job uploaded, and `nextest run --archive-file` extracts prebuilt
 * binaries rather than invoking cargo (measured: zero cargo invocations). It
 * needs the checkout for the workspace `--workspace-remap .` points at and for
 * Nx to resolve the target, and setup-devenv for `nx` and `cargo-nextest`
 * themselves — the repository's ordinary shell, not a cross toolchain, no SDK,
 * no `rustup target add`.
 *
 * `needs: main` and a success gate rather than `!cancelled()`: an archive that
 * was never uploaded cannot be executed, and a job that starts anyway would
 * fail on a missing artifact and report it as a test failure.
 *
 * Only `*-apple-darwin` archives run here, because macOS runner labels are the
 * only native runner this declaration names. A repository declaring some other
 * foreign triple still gets its archive BUILT — which proves that triple
 * compiles — and no execution job, which is the honest rendering of having
 * nowhere to run it.
 */
function renderCrossTestExecutionJob(options: CiWorkflowDefinitionOptions): string {
  if (hasCiLinuxCrossMacosVerify(options)) return '';
  const archives = darwinCrossTestArchives(options);
  if (archives.length === 0) return '';
  const numbers = followUpStepNumbers(options, 2);
  const middleSteps: CiWorkflowStep[] = [
    {
      kind: CiWorkflowStepKind.DownloadCrossTestArchives,
      name: '📥 Download cross-target test archives',
      number: numbers.middle,
    },
    { kind: CiWorkflowStepKind.CrossTests, name: '🧪 Cross-Target Unit Tests', number: numbers.middle + 1 },
  ];
  const setupYaml = renderCiWorkflowSteps(followUpSetupSteps(options, numbers), options).replace(
    '        uses: ./.github/actions/setup-devenv',
    '        uses: ./.github/actions/setup-devenv\n        with:\n          test-runtime-only: true',
  );
  return `
  macos-cross-tests:
    name: Unit Tests (${archives.map((archive) => archive.triple).join(', ')})
    needs: main
${options.macosRunsOn === undefined ? '    runs-on: macos-latest' : renderRunsOnLine(options.macosRunsOn)}
    timeout-minutes: ${CROSS_TEST_JOB_TIMEOUT_MINUTES}
${options.actionsProvider !== 'forgejo' && options.remoteCache?.auth === 'oidc' ? '    permissions:\n      contents: read\n      id-token: write\n' : ''}    if: \${{ needs.main.result == 'success' }}
    env:
      GH_TOKEN: \${{ github.token }}
${remoteCacheJobEnvLines(options.remoteCache, 'public')}${mbxRemoteJobEnvLines(options.mbxRemote, 'public')}${cargoCredentialJobEnvLines(options.cargoCredentials)}${privateNpmReadTokenJobEnv(options)}    steps:
${setupYaml}
${renderCiWorkflowSteps(middleSteps, options)}
${renderCiWorkflowSteps(followUpCleanupStep(numbers), options)}`;
}

/**
 * The declared archives, checked against the naming the Nx graph would have
 * produced. A path that is not `cargoCrossTestArchiveFile(triple)` under some
 * project root cannot have come from that target, so it is refused here rather
 * than uploaded as an artifact nothing on the other side can find.
 */
function crossTestArchives(options: CiWorkflowDefinitionOptions): CiCrossTestArchive[] {
  return (options.crossTestArchives ?? []).map((archive) => {
    const fileSuffix = cargoCrossTestArchiveFile(archive.triple);
    const dirSuffix = cargoCrossTestArchiveDir(archive.triple);
    const path = archive.path.split('\\').join('/');
    if (!/^[a-z0-9][a-z0-9._-]*$/.test(archive.triple)) {
      throw new Error(`smoo cross test archive triple must be a target triple, got ${JSON.stringify(archive.triple)}`);
    }
    const matchesFile = path === fileSuffix || path.endsWith(`/${fileSuffix}`);
    const matchesDir = path === dirSuffix || path.endsWith(`/${dirSuffix}`);
    if (!matchesFile && !matchesDir) {
      throw new Error(
        `smoo cross test archive for ${archive.triple} must be a repository-relative ${fileSuffix} or ${dirSuffix}, got ${archive.path}`,
      );
    }
    if (path.startsWith('/') || path.split('/').includes('..')) {
      throw new Error(`smoo cross test archive path must stay inside the repository, got ${archive.path}`);
    }
    return { triple: archive.triple, path };
  });
}

/**
 * The declared preflight, as lines. A declaration with nothing in it is a
 * mechanism error, and it surfaces here at render time rather than as a step
 * whose `run:` block is empty.
 */
function crossToolchainPreflight(options: CiWorkflowDefinitionOptions): string[] {
  const preflight = options.platformProducer?.preflight ?? '';
  if (preflight.trim().length === 0) {
    throw new Error('smoo.github.platformProducer requires a nonempty toolchain preflight command.');
  }
  return preflight.split('\n');
}

/** The producer environment, step-scoped, quoted exactly as the publish workflow quotes it. */
function platformProducerStepEnvLines(options: CiWorkflowDefinitionOptions): string[] {
  const entries = Object.entries(options.platformProducer?.env ?? {});
  if (entries.length === 0) return [];
  return ['        env:', ...entries.map(([name, value]) => `          ${name}: ${JSON.stringify(value)}`)];
}

function darwinCrossTestArchives(options: CiWorkflowDefinitionOptions): CiCrossTestArchive[] {
  return crossTestArchives(options).filter((archive) => archive.triple.endsWith(DARWIN_TRIPLE_SUFFIX));
}

function darwinGoCrossTestManifests(options: CiWorkflowDefinitionOptions): CiGoCrossTestManifest[] {
  return (options.goCrossTestManifests ?? []).filter((manifest) => manifest.triple.endsWith(DARWIN_TRIPLE_SUFFIX));
}

/**
 * The runners of each darwin triple's archives: the workspace runner `cargo-cross-test-<triple>` (an aggregate when the
 * workspace has packages) and every slice runner `cargo-cross-test-run-<slice>-<triple>`.
 */
function darwinCrossTestRunnerGlobs(options: CiWorkflowDefinitionOptions): string[] {
  return darwinCrossTestArchives(options).flatMap((archive) => [
    cargoCrossTestTargetName(archive.triple),
    cargoCrossTestCrateTargetName('*', archive.triple),
  ]);
}

/**
 * Where the download lands, and the artifact's root by construction: the upload
 * step carries exactly these archives, and upload-artifact roots an artifact at
 * the least common ancestor of the files it uploaded.
 *
 * One cargo workspace's triples all share `.cache/nextest` and travel together.
 * Two workspaces that each declare a darwin triple do not: their common
 * ancestor is above the directory the runner targets read from, so the pair is
 * refused here instead of restoring both archives one directory too high.
 */
function crossTestArchiveDirectory(options: CiWorkflowDefinitionOptions): string {
  const darwin = darwinCrossTestArchives(options);
  if (darwin.length === 1) {
    const only = darwin[0];
    if (only !== undefined && !only.path.endsWith('.tar.zst')) {
      return only.path.replace(/\/$/, '');
    }
  }
  const directories = new Set(
    darwin.map((archive) => archive.path.slice(0, archive.path.lastIndexOf('/') + 1) || './'),
  );
  if (directories.size > 1) {
    throw new Error(
      `smoo cross test archives must share one directory to travel as one artifact, got ${[...directories].join(', ')}`,
    );
  }
  const [directory] = [...directories];
  return (directory ?? './').replace(/\/$/, '');
}

function hasCiLinuxCrossMacosVerify(options: CiWorkflowDefinitionOptions): boolean {
  return (
    options.platformProducer?.kind === 'linux-cross' &&
    options.platformProducer.macosVerify !== false &&
    (MACOS_PLATFORM_TARGET_GLOBS.some((glob) => options.platformTargetGlobs?.includes(glob) === true) ||
      darwinGoCrossTestManifests(options).length > 0)
  );
}

/**
 * Lightweight zero-compiler macOS verification job for CI when a repository declares
 * `platformProducer.kind === 'linux-cross'` and owns cross-buildable macOS targets.
 * Boots only `outputs.testRuntimeProfile` (`test-runtime-only: true`), applies the
 * Linux-built outputs through the staged standalone runner (zero Nx), and runs Mach-O
 * checks plus native macOS test suites on Apple Silicon.
 */
function renderCiMacosVerifyJob(options: CiWorkflowDefinitionOptions): string {
  if (!hasCiLinuxCrossMacosVerify(options)) return '';
  const runId = githubExpression('github.run_id');
  const temp = githubExpression('runner.temp');
  const artifactDir = `${temp}/ci-macos-verify`;
  const runner = `${artifactDir}/platform-test-runner.mjs`;
  const manifest = `${artifactDir}/platform-test-manifest.json`;
  return `
  macos-verify:
    name: Verify macOS (arm64)
    needs: main
${options.macosRunsOn === undefined ? '    runs-on: macos-latest' : renderRunsOnLine(options.macosRunsOn)}
    timeout-minutes: ${CROSS_TEST_JOB_TIMEOUT_MINUTES}
${options.actionsProvider !== 'forgejo' && options.remoteCache?.auth === 'oidc' ? '    permissions:\n      contents: read\n      id-token: write\n' : ''}    if: ${githubExpression("needs.main.result == 'success' && needs.main.outputs.macos-verify-needed == 'true'")}
    env:
      GH_TOKEN: ${githubExpression('github.token')}
${remoteCacheJobEnvLines(options.remoteCache, 'public')}${privateNpmReadTokenJobEnv(options)}    steps:
      # Step 1: GitHub adds "Set up job" automatically
      # Step 2
      - name: 📥 Checkout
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
${artifactStepLines(options.actionsProvider, '📥 Download macOS verification outputs', 'download', [
  `name: ci-macos-verify-${runId}`,
  `path: ${artifactDir}`,
]).join('\n')}

      # Step 5
      - name: 📦 Apply macOS verification outputs
        working-directory: .
        run: ./tooling/direnv/github-actions-bootstrap.sh verify-macos-apply --runner "${runner}" --manifest "${manifest}" --source-sha "${githubExpression('github.sha')}" "${artifactDir}/build" "${artifactDir}/macos"${
          darwinCrossTestArchives(options).length > 0 ? ` "${artifactDir}/cross-tests"` : ''
        }${darwinGoCrossTestManifests(options).length > 0 ? ` "${artifactDir}/go-tests"` : ''}

      # Step 6
      - name: 🧪 Verify macOS binaries and platform tests
        working-directory: .
        run: ./tooling/direnv/github-actions-bootstrap.sh verify-macos-run --runner "${runner}" --manifest "${manifest}"

      # Step 7
      - name: 🧹 Cleanup and cache Nix/devenv
        if: always()
        uses: ./.github/actions/save-nix-devenv
        with:
          devenv-cache-hit: ${githubExpression('steps.setup.outputs.devenv-cache-hit')}
`;
}

function renderE2eDeploymentJob(options: CiWorkflowDefinitionOptions): string {
  if (!options.e2eDeployment) return '';
  const numbers = followUpStepNumbers(options);
  return `
  e2e-deployment:
    name: E2E Tests (Deployed Stage)
    needs: main
${renderRunsOnLine(options.runsOn)}
    timeout-minutes: 15
${options.actionsProvider === 'forgejo' ? '' : `    permissions:\n      contents: read\n${options.remoteCache?.auth === 'oidc' ? '      id-token: write\n' : ''}      statuses: write\n`}${environmentLine(options.environments?.staging)}    if: \${{ needs.main.result == 'success' && needs.main.outputs.deployment-stage != '' }}
    env:
      GH_TOKEN: \${{ github.token }}
${remoteCacheJobEnvLines(options.remoteCache, 'internal')}${mbxRemoteJobEnvLines(options.mbxRemote, 'internal')}${cargoCredentialJobEnvLines(options.cargoCredentials)}${privateNpmReadTokenJobEnv(options)}    steps:
${renderCiWorkflowSteps(followUpSetupSteps(options, numbers), options)}
      # Step ${numbers.middle}
      - name: E2E Tests (Deployed Stage)
${renderOptionalLines(secretEnvLines(options.e2eSecrets ?? {}))}        # prettier-ignore
        run: smoo github-ci nx-smart --target e2e-deployment --mode run-many --stage "\${{ needs.main.outputs.deployment-stage }}" --stream-output --name "E2E Tests (Deployed Stage)" --step ${numbers.middle}

${renderCiWorkflowSteps(followUpCleanupStep(numbers), options)}`;
}

/**
 * Deploys the tagged projects to production on a push to the staging push branch, once Validate and the e2e job
 * succeed. `!cancelled()` lets the job evaluate its own gate when the e2e job was skipped rather than inheriting a skip.
 * A `'skipped'` e2e result is allowed so a repo without e2e-deployment projects still deploys production.
 */
function renderProductionDeployJob(options: CiWorkflowDefinitionOptions): string {
  if (!options.deploy || !options.productionOnPush) return '';
  const needs = options.e2eDeployment ? '[main, e2e-deployment]' : '[main]';
  const e2eGate = options.e2eDeployment
    ? " && (needs.e2e-deployment.result == 'success' || needs.e2e-deployment.result == 'skipped')"
    : '';
  const numbers = followUpStepNumbers(options);
  return `
  deploy-production:
    name: Deploy Production
    needs: ${needs}
${renderRunsOnLine(options.runsOn)}
    timeout-minutes: 30
${options.actionsProvider === 'forgejo' ? '' : `    permissions:\n      contents: read\n      deployments: write\n${options.remoteCache?.auth === 'oidc' ? '      id-token: write\n' : ''}      statuses: write\n`}    # prettier-ignore
    if: \${{ !cancelled() && github.event_name == 'push' && github.ref == ${stagingRefLiteral(options)} && needs.main.result == 'success'${e2eGate} }}
${environmentLine(options.environments?.production)}    env:
      GH_TOKEN: \${{ github.token }}
${remoteCacheJobEnvLines(options.remoteCache, 'internal')}${mbxRemoteJobEnvLines(options.mbxRemote, 'internal')}${cargoCredentialJobEnvLines(options.cargoCredentials)}${privateNpmReadTokenJobEnv(options)}    steps:
${renderCiWorkflowSteps(followUpSetupSteps(options, numbers), options)}
      # Step ${numbers.middle}
      - name: 🚀 Deploy Production
${renderOptionalLines(deployStepSecretEnvLines(options))}        # prettier-ignore
        run: smoo github-ci nx-deploy --stage production --mode run-many --select-tag ${PRODUCTION_PUSH_DEPLOY_TAG} --name "Deploy Production" --step ${numbers.middle}

${renderCiWorkflowSteps(followUpCleanupStep(numbers), options)}`;
}

/**
 * Every package's lmao trace sink, under the checkout's one sink directory, with its WAL sidecars: a run killed before a
 * checkpoint leaves its committed frames in `-wal`, and without them the
 * uploaded database reads `no such table: spans`. lmao's
 * `TRACE_DB_DIRECTORY`/`TRACE_DB_FILENAME` own the path; the plugin cannot
 * import them at runtime (lmao is not a runtime dependency), so a test pins
 * this glob to them.
 */
/**
 * One recursive glob, confined to the checkout's sink directory, which holds
 * nothing but sinks: `packages/**` made `actions/upload-artifact` spend
 * 4-6 minutes walking nested `node_modules/` and Rust `target/` trees.
 */
export const TRACE_DB_ARTIFACT_GLOBS = ['.cache/lmao/**/trace-results.db*'] as const;

export const TRACE_DB_ARTIFACT_GLOB = TRACE_DB_ARTIFACT_GLOBS.join('\n');

export function artifactStepLines(
  provider: PackageSmooGithub['actionsProvider'],
  name: string,
  kind: 'upload' | 'download',
  inputs: readonly string[],
  condition = 'success()',
): string[] {
  // Local adapters keep both providers in GitHub's workflow grammar while
  // Forgejo runs its exact pinned clients without the GitHub GHES rejection.
  const action =
    provider === 'forgejo'
      ? kind === 'upload'
        ? './.github/actions/forgejo-upload-artifact'
        : './.github/actions/forgejo-download-artifact'
      : kind === 'upload'
        ? `${githubActionPins.uploadArtifact.ref} # ${githubActionPins.uploadArtifact.version}`
        : `${githubActionPins.downloadArtifact.ref} # ${githubActionPins.downloadArtifact.version}`;
  return [
    `      - name: ${name}`,
    `        if: ${condition}`,
    `        uses: ${action}`,
    '        with:',
    ...inputs.map((input) => `          ${input}`),
  ];
}
