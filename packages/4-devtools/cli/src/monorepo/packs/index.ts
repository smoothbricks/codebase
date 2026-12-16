import { chmodSync, existsSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { printCommandOutput, runResult, runStatus } from '../../lib/run.js';
import { type ProjectTargets, readProjectTargets } from '../../nx/index.js';
import { validateArchitecturePolicy } from '../architecture-policy.js';
import {
  applyCargoFeatureUnification,
  validateCargoCachePolicy,
  validateCargoToolchainInputs,
  validateCrossCompiledTestGating,
  validateGoToolchainInputs,
} from '../cargo-policy.js';
import { validateConsumedScopedDependenciesExist, validateNoMachineLocalSpecifiers } from '../consumed-scope.js';
import { validateDevenvReleaseLock } from '../devenv-release.js';
import { validateGitSourcesPolicy } from '../git-sources.js';
import { validateGitHubActions } from '../github-actions.js';
import { syncBunLockfileVersions, validateBunLockfileVersions } from '../lockfile.js';
import { validateDevenvModuleImport, warnOnManagedFileDrift } from '../managed-files.js';
import { fixNxSync, validateNxSync } from '../nx-sync.js';
import { fixPackageHygiene, validatePackageHygiene } from '../package-hygiene.js';
import {
  applyFixableMonorepoDefaults,
  applyNxReleaseDefaults,
  applyPublicPackageDefaults,
  applyWorkspaceDependencyDefaults,
  type ResolvedProjectTargets,
  validateNoStaleTestOutput,
  validateNxProjectNames,
  validateNxReleaseConfig,
  validatePublicPackageMetadata,
  validatePublicTags,
  validateRootPackagePolicy,
  validateTestFileLocations,
  validateWorkspaceDependencies,
} from '../package-policy.js';
import {
  validatePackedPublishablePackageManifest,
  validatePackedPublishablePackagePublint,
  validatePackedPublishablePackageTypes,
} from '../packed-package.js';
import { syncRootRuntimeVersions, validateRootRuntimeVersions } from '../runtime.js';
import { applyToolConfigDefaults, validateToolConfig } from '../tool-validation.js';
import { applyWranglerDefaults, validateWrangler } from '../wrangler.js';

export interface MonorepoContext {
  root: string;
  syncRuntime: boolean;
  verbose?: boolean;
  /**
   * Nx project names the validation is about, when a caller knows: the
   * release's candidates. The build phase and the packed-package packs scope
   * to them; manifest-level packs still see the whole repository, because a
   * package's hygiene does not depend on which packages ship today. Absent,
   * everything is validated and everything is built.
   */
  projects?: readonly string[];
  /**
   * The run repairs pending releases before it publishes (Publish's repair step), so a
   * packed pin at a tagged version the registry lacks is published by then.
   */
  repairsPending?: boolean;
  /**
   * Reads the resolved Nx project graph the post-build packs check. Absent,
   * Nx resolves it (`readProjectTargets`).
   */
  readProjectTargets?: (root: string) => Promise<ProjectTargets[]>;
}

export interface ValidatePackOptions {
  failFast?: boolean;
  fix?: boolean;
  verbose?: boolean;
}

export interface MonorepoPack {
  name: string;
  init?(ctx: MonorepoContext): Promise<void> | void;
  fixPreBuild?(ctx: MonorepoContext): Promise<void> | void;
  fixPostBuild?(ctx: MonorepoContext): Promise<void> | void;
  validatePreBuild?(ctx: MonorepoContext): Promise<number> | number;
  validatePostBuild?(ctx: MonorepoContext): Promise<number> | number;
}

export interface ValidatePackRunHooks {
  packs?: readonly MonorepoPack[];
  runBuild?: (ctx: MonorepoContext, options?: ValidatePackOptions) => Promise<number> | number;
  onCheckFailed?: (label: string, failures: number) => void;
}

export interface ValidatePackResult {
  failures: number;
  failedChecks: number;
}

interface CapturedOutput {
  logs: string[];
  errors: string[];
}

const packs: MonorepoPack[] = [
  {
    name: 'github-actions',
    validatePreBuild(ctx) {
      return validateGitHubActions(ctx.root, ctx.verbose === true);
    },
  },
  {
    name: 'core',
    async init(ctx) {
      ensureLocalSmooShim(ctx.root);
      applyNxReleaseDefaults(ctx.root);
      if (ctx.syncRuntime) {
        await syncRootRuntimeVersions(ctx.root);
      } else {
        console.log('skip           root runtime versions (outside devenv; pass --sync-runtime to force)');
      }
    },
    async fixPreBuild(ctx) {
      applyFixableMonorepoDefaults(ctx.root);
      await applyToolConfigDefaults(ctx.root);
      syncBunLockfileVersions(ctx.root);
      await fixNxSync(ctx.root, ctx.verbose === true);
      applyWorkspaceDependencyDefaults(ctx.root, { resolvedTargetsByProject: await readResolvedTargetsByProject(ctx) });
    },
    async validatePreBuild(ctx) {
      // Runtime pins validate against the live PATH runtimes (devenv shell),
      // never a stored template — outside devenv the PATH is not authoritative,
      // mirroring the init-time syncRuntime gate above.
      const runtimeFailures = ctx.syncRuntime ? await validateRootRuntimeVersions(ctx.root) : 0;
      // Managed-file drift is derived state (CLI template x pinned version) with
      // its own remediation flow; it warns instead of failing so validation only
      // blocks on actual package issues. See warnOnManagedFileDrift.
      await warnOnManagedFileDrift(ctx.root);
      return (
        runtimeFailures +
        validateRootPackagePolicy(ctx.root) +
        validateToolConfig(ctx.root) +
        validateNxProjectNames(ctx.root) +
        validateNxReleaseConfig(ctx.root) +
        validateBunLockfileVersions(ctx.root) +
        (await validateNxSync(ctx.root, ctx.verbose === true)) +
        validateTestFileLocations(ctx.root) +
        validateNoStaleTestOutput(ctx.root) +
        validateArchitecturePolicy(ctx.root)
      );
    },
  },
  {
    name: 'devenv',
    validatePreBuild(ctx) {
      return validateDevenvModuleImport(ctx.root) + validateDevenvReleaseLock(ctx.root);
    },
  },
  {
    // Cargo's build-cache and feature-unification conventions. `--fix` writes
    // the workspace feature unification a multi-crate workspace needs; the rest
    // of the policy is a verdict a human has to act on.
    name: 'cargo',
    fixPreBuild(ctx) {
      applyCargoFeatureUnification(ctx.root);
    },
    validatePreBuild(ctx) {
      return validateCargoCachePolicy(ctx.root);
    },
    // Post-build: the toolchain identity is read off the RESOLVED graph, which
    // means running the inference plugin, which means its dist has to exist.
    async validatePostBuild(ctx) {
      const projects = await (ctx.readProjectTargets ?? readProjectTargets)(ctx.root);
      return (
        validateCargoToolchainInputs(ctx.root, projects) +
        validateGoToolchainInputs(ctx.root, projects) +
        validateCrossCompiledTestGating(ctx.root, projects)
      );
    },
  },
  {
    name: 'publishing',
    init(ctx) {
      applyPublicPackageDefaults(ctx.root);
    },
    fixPreBuild(ctx) {
      applyPublicPackageDefaults(ctx.root);
    },
    validatePreBuild(ctx) {
      return validatePublicTags(ctx.root) + validatePublicPackageMetadata(ctx.root);
    },
  },
  {
    name: 'consumed-scoped-dependencies',
    async validatePreBuild(ctx) {
      return (
        validateNoMachineLocalSpecifiers(ctx.root) +
        validateGitSourcesPolicy(ctx.root) +
        (await validateConsumedScopedDependenciesExist(ctx.root))
      );
    },
  },
  {
    name: 'workspace-dependencies',
    init(ctx) {
      applyWorkspaceDependencyDefaults(ctx.root);
    },
    async fixPostBuild(ctx) {
      applyWorkspaceDependencyDefaults(ctx.root, { resolvedTargetsByProject: await readResolvedTargetsByProject(ctx) });
    },
    async validatePostBuild(ctx) {
      return validateWorkspaceDependencies(ctx.root, {
        resolvedTargetsByProject: await readResolvedTargetsByProject(ctx),
      });
    },
  },
  {
    name: 'package-hygiene',
    async init(ctx) {
      await fixPackageHygiene(ctx.root, ctx.verbose === true);
    },
    async fixPostBuild(ctx) {
      await fixPackageHygiene(ctx.root);
    },
    async validatePostBuild(ctx) {
      return validatePackageHygiene(ctx.root, ctx.verbose === true);
    },
  },
  {
    name: 'packed-package-publint',
    validatePostBuild(ctx) {
      return validatePackedPublishablePackagePublint(ctx.root, ctx.projects);
    },
  },
  {
    name: 'packed-package-manifest',
    validatePostBuild(ctx) {
      return validatePackedPublishablePackageManifest(ctx.root, ctx.projects, ctx.repairsPending === true);
    },
  },
  {
    name: 'packed-package-types',
    validatePostBuild(ctx) {
      return validatePackedPublishablePackageTypes(ctx.root, ctx.projects);
    },
  },
  {
    name: 'wrangler',
    init(ctx) {
      applyWranglerDefaults(ctx.root);
    },
    fixPreBuild(ctx) {
      applyWranglerDefaults(ctx.root);
    },
    validatePreBuild(ctx) {
      return validateWrangler(ctx.root);
    },
  },
];

/** Test seam exposing the production pack composition. */
export const packsForTest = packs;

export async function runInitPacks(ctx: MonorepoContext): Promise<void> {
  for (const pack of packs) {
    await pack.init?.(ctx);
  }
}

export async function runValidatePacks(
  ctx: MonorepoContext,
  options: ValidatePackOptions = {},
  hooks: ValidatePackRunHooks = {},
): Promise<ValidatePackResult> {
  const selectedPacks = hooks.packs ?? packs;
  const build = hooks.runBuild ?? runBuild;

  if (options.fix) {
    await runFixPhase(ctx, selectedPacks, 'pre-build', 'fixPreBuild');
    const buildFailures = await build(ctx, options);
    if (buildFailures > 0) {
      hooks.onCheckFailed?.('build', buildFailures);
      return { failures: buildFailures, failedChecks: 1 };
    }
    await runFixPhase(ctx, selectedPacks, 'post-build', 'fixPostBuild');
    return runValidationPhases(ctx, selectedPacks, options, false, hooks.onCheckFailed);
  }

  const preBuild = await runValidationPhase(
    ctx,
    selectedPacks,
    options,
    'pre-build',
    'validatePreBuild',
    false,
    hooks.onCheckFailed,
  );
  if (preBuild.failures > 0 && options.failFast) {
    return preBuild;
  }
  const buildFailures = await build(ctx, options);
  if (buildFailures > 0) {
    hooks.onCheckFailed?.('build', buildFailures);
    return { failures: preBuild.failures + buildFailures, failedChecks: preBuild.failedChecks + 1 };
  }
  return sumResults(
    preBuild,
    await runValidationPhase(ctx, selectedPacks, options, 'post-build', 'validatePostBuild', true, hooks.onCheckFailed),
  );
}

async function runValidationPhases(
  ctx: MonorepoContext,
  selectedPacks: readonly MonorepoPack[],
  options: ValidatePackOptions,
  printedBefore: boolean,
  onCheckFailed?: (label: string, failures: number) => void,
): Promise<ValidatePackResult> {
  const preBuild = await runValidationPhase(
    ctx,
    selectedPacks,
    options,
    'pre-build',
    'validatePreBuild',
    printedBefore,
    onCheckFailed,
  );
  if (preBuild.failures > 0 && options.failFast) {
    return preBuild;
  }
  return sumResults(
    preBuild,
    await runValidationPhase(ctx, selectedPacks, options, 'post-build', 'validatePostBuild', true, onCheckFailed),
  );
}

async function runValidationPhase(
  ctx: MonorepoContext,
  selectedPacks: readonly MonorepoPack[],
  options: ValidatePackOptions,
  phase: 'pre-build' | 'post-build',
  method: 'validatePreBuild' | 'validatePostBuild',
  printedBefore: boolean,
  onCheckFailed?: (label: string, failures: number) => void,
): Promise<ValidatePackResult> {
  let failures = 0;
  let failedChecks = 0;
  let checkedPacks = 0;
  let hasPrinted = printedBefore;
  for (const pack of selectedPacks) {
    const validate = pack[method];
    if (!validate) {
      continue;
    }
    const label = `${pack.name} (${phase})`;
    if (options.verbose) {
      printCheckHeading(label, hasPrinted || checkedPacks > 0);
    }
    hasPrinted = true;
    checkedPacks++;
    let packFailures: number;
    let output = emptyCapturedOutput();
    try {
      if (options.verbose) {
        packFailures = await validate(ctx);
      } else {
        const captured = await captureConsoleOutput(() => validate(ctx));
        packFailures = captured.result;
        output = captured.output;
      }
    } catch (error) {
      if (!options.verbose) {
        printCheckHeading(label, true);
        if (error instanceof CapturedConsoleError) {
          output = error.output;
        }
        printCapturedOutput(output);
      }
      throw error instanceof CapturedConsoleError ? error.cause : error;
    }
    failures += packFailures;
    if (packFailures > 0) {
      failedChecks++;
      onCheckFailed?.(label, packFailures);
    }
    if (!options.verbose && packFailures > 0) {
      printCheckHeading(label, true);
      printCapturedOutput(output);
    }
    printCheckStatus(label, packFailures);
    if (packFailures > 0 && options.failFast) {
      break;
    }
  }
  return { failures, failedChecks };
}

function sumResults(left: ValidatePackResult, right: ValidatePackResult): ValidatePackResult {
  return { failures: left.failures + right.failures, failedChecks: left.failedChecks + right.failedChecks };
}

async function runFixPhase(
  ctx: MonorepoContext,
  selectedPacks: readonly MonorepoPack[],
  phase: 'pre-build' | 'post-build',
  method: 'fixPreBuild' | 'fixPostBuild',
): Promise<void> {
  let checkedPacks = 0;
  for (const pack of selectedPacks) {
    const fix = pack[method];
    if (!fix) {
      continue;
    }
    const label = `${pack.name} (${phase} fix)`;
    if (ctx.verbose) {
      printCheckHeading(label, checkedPacks > 0);
    }
    checkedPacks++;
    if (ctx.verbose) {
      await fix(ctx);
      continue;
    }
    let output = emptyCapturedOutput();
    try {
      output = (await captureConsoleOutput(() => fix(ctx))).output;
    } catch (error) {
      if (error instanceof CapturedConsoleError) {
        output = error.output;
      }
      printCheckHeading(label, true);
      printCapturedOutput(output);
      throw error instanceof CapturedConsoleError ? error.cause : error;
    }
  }
}

async function runBuild(ctx: MonorepoContext, options: ValidatePackOptions = {}): Promise<number> {
  if (options.verbose) {
    printCheckHeading('build', true);
  }
  const args = ['run-many', '-t', 'build', ...(ctx.projects?.length ? ['-p', ctx.projects.join(',')] : [])];
  const result = options.verbose
    ? { exitCode: await runStatus('nx', args, ctx.root, false), stdout: '', stderr: '' }
    : await runResult('nx', args, ctx.root);
  const status = result.exitCode;
  if (status !== 0) {
    if (!options.verbose) {
      printCheckHeading('build', true);
      printCommandOutput(result.stdout, result.stderr);
    }
    console.error('nx run-many -t build failed');
    printCheckStatus('build', 1);
    return 1;
  }
  printCheckStatus('build', 0);
  return 0;
}

function printCheckStatus(label: string, failures: number): void {
  if (failures === 0) {
    console.log(`🆗 ${label}`);
    return;
  }
  const noun = failures === 1 ? 'problem' : 'problems';
  console.log(`👎 ${label} (${failures} ${noun})\n`);
}

function printCheckHeading(label: string, separate: boolean): void {
  console.log(`${separate ? '\n' : ''}== ${label} ==`);
}

function emptyCapturedOutput(): CapturedOutput {
  return { logs: [], errors: [] };
}

async function captureConsoleOutput<T>(fn: () => Promise<T> | T): Promise<{ result: T; output: CapturedOutput }> {
  const output = emptyCapturedOutput();
  const originalLog = console.log;
  const originalError = console.error;
  console.log = (...args: unknown[]) => {
    output.logs.push(args.join(' '));
  };
  console.error = (...args: unknown[]) => {
    output.errors.push(args.join(' '));
  };
  try {
    return { result: await fn(), output };
  } catch (error) {
    throw new CapturedConsoleError(error, output);
  } finally {
    console.log = originalLog;
    console.error = originalError;
  }
}

class CapturedConsoleError extends Error {
  constructor(
    public override readonly cause: unknown,
    public readonly output: CapturedOutput,
  ) {
    super(cause instanceof Error ? cause.message : String(cause));
  }
}

function printCapturedOutput(output: CapturedOutput): void {
  for (const line of output.logs) {
    console.log(line);
  }
  for (const line of output.errors) {
    console.log(line);
  }
}

export function resolvedTargetsByProject(projects: ProjectTargets[]): Map<string, ResolvedProjectTargets> {
  return new Map(
    projects.map((project) => [
      project.project,
      {
        ...(project.root ? { root: project.root } : {}),
        targets: new Set(project.targets),
        ...(project.targetDependencies ? { targetDependencies: project.targetDependencies } : {}),
        ...(project.targetExecutors ? { targetExecutors: project.targetExecutors } : {}),
        ...(project.targetOptions ? { targetOptions: project.targetOptions } : {}),
        ...(project.targetScripts ? { targetScripts: project.targetScripts } : {}),
      },
    ]),
  );
}

async function readResolvedTargetsByProject(ctx: MonorepoContext): Promise<Map<string, ResolvedProjectTargets>> {
  return resolvedTargetsByProject(await (ctx.readProjectTargets ?? readProjectTargets)(ctx.root));
}

function ensureLocalSmooShim(root: string): void {
  const shim = join(root, 'tooling', 'smoo');
  if (!existsSync(shim)) {
    return;
  }
  if ((statSync(shim).mode & 0o755) === 0o755) {
    console.log('unchanged      tooling/smoo executable bit');
    return;
  }
  chmodSync(shim, 0o755);
  console.log('updated        tooling/smoo executable bit');
}
