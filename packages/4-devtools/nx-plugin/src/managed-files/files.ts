import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { managedAssetsRoot } from '../managed-assets.js';
import { type ManagedNativeBinTrampolineSpec, renderManagedNativeBinTrampolines } from '../native-bin-trampoline.js';
import type {
  NonEmptyArray,
  PackageCargoCredentialsConfig,
  PackageMbxRemoteConfig,
  PackageNixBinaryCacheConfig,
  PackagePrivateNpmConfig,
  PackageRemoteCacheConfig,
  PackageSmooGithub,
  PackageSmooGithubEnvironments,
  PackageSourceCheckoutConfig,
} from '../workspace-manifest.js';
import {
  type CiCrossTestArchive,
  type CiGoCrossTestManifest,
  privateNpmReadTokenJobEnv,
  renderCiWorkflowYaml,
} from './ci-workflow.js';
import { renderRunsOnLine } from './github-runs-on.js';
import { renderNixBinaryCacheScript } from './nix-binary-cache.js';
import { renderOxlintConfigJson } from './oxlint-config.js';
import { renderPrPreviewCleanupWorkflowYaml, renderPrStageSweepWorkflowYaml } from './pr-preview-cleanup-workflow.js';
import { renderPublishWorkflowYaml } from './publish-workflow.js';
import type { ManagedFile } from './tree.js';

type ManagedKind = 'raw' | 'template' | 'generated';

interface ManagedFileDescriptor {
  kind: ManagedKind;
  source: string;
  target: string;
  executable?: boolean;
  releasePackagesOnly?: boolean;
  cloudflareDeployOnly?: boolean;
  nxPatchOnly?: boolean;
  nixBinaryCacheOnly?: boolean;
  reactOnly?: boolean;
}

export interface ManagedFileContext {
  hasReleasePackages: boolean;
  hasStagingDeployTargets: boolean;
  hasProductionDeployTargets: boolean;
  hasBrowserTestTargets: boolean;
  hasE2eDeploymentTargets: boolean;
  hasProductionPushDeployTargets: boolean;
  hasReact: boolean;
  hasEslintConfig: boolean;
  stagingDeployProvider?: 'cloudflare';
  productionDeployProvider?: 'cloudflare';
  ciPushBranches: NonEmptyArray<string>;
  ciRunsOn: string | string[];
  /** macOS platform job runs-on labels from the root smoo config; default macos-latest. */
  macosRunsOn: string | string[];
  platformProducer?: PackageSmooGithub['platformProducer'];
  actionsProvider?: PackageSmooGithub['actionsProvider'];
  ciEnvironments?: PackageSmooGithubEnvironments;
  ciDeploySecrets: Record<string, string>;
  ciE2eSecrets: Record<string, string>;
  nodeModulesCacheKey: string;
  repoName: string;
  platformTargetGlobs: string[];
  /** Platform families the release workflow produces; excluded families are absent. */
  releasePlatformTargetGlobs: string[];
  macosPlatformArchitectures: string[];
  /** Declared private-npm opt-in from the root smoo config; absent means fully public. */
  privateNpm?: PackagePrivateNpmConfig;
  /** Declared sibling source checkouts from the root smoo config; absent means none. */
  sourceCheckouts?: PackageSourceCheckoutConfig[];
  /** Declared Cargo private-dependency credentials from the root smoo config; absent means none. */
  cargoCredentials?: PackageCargoCredentialsConfig;
  /** Declared self-hosted Nx remote cache from the root smoo config; absent means local caching only. */
  remoteCache?: PackageRemoteCacheConfig;
  /** Declared public Nix binary cache substituter(s) from the root smoo config; absent omits nix-binary-cache.sh. */
  nixBinaryCache?: PackageNixBinaryCacheConfig;
  /** Declared mbx remote cache from the root smoo config; absent means Cargo builds without mbx. */
  mbxRemote?: PackageMbxRemoteConfig;
  /** Task runner owning workspace execution: 'nx' (default) or 'external'. */
  taskRunner?: 'nx' | 'external';
  /**
   * Cross-built test archives the graph can produce, one per foreign target
   * triple the cargo workspace declares. Empty for a repository that declares
   * none, which renders a CI workflow with no cross steps and no macOS job.
   */
  crossTestArchives: CiCrossTestArchive[];
  /** Cross-built Go test manifests discovered from `go-cross-test-build-<triple>` targets. */
  goCrossTestManifests?: readonly CiGoCrossTestManifest[];
  /** Optional managed POSIX `sh` ISA-probing trampolines for native-CLI packages. */
  nativeBinTrampolines?: readonly ManagedNativeBinTrampolineSpec[];
}

/** Maintained Nx 24.1.1 repairs, applied as an ordinary Bun patchedDependency over the registry release. */
export const managedNxPatch = {
  version: '24.1.1',
  key: 'nx@24.1.1',
  path: 'patches/nx@24.1.1.patch',
} as const;

const managedFiles: ManagedFileDescriptor[] = [
  {
    kind: 'raw',
    source: managedNxPatch.path,
    target: managedNxPatch.path,
    nxPatchOnly: true,
  },
  {
    kind: 'raw',
    source: 'envrc',
    target: '.envrc',
  },
  {
    kind: 'raw',
    source: 'tooling/devenv',
    target: 'tooling/devenv',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/repo-path',
    target: 'tooling/direnv/repo-path',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/github-actions-bootstrap.sh',
    target: 'tooling/direnv/github-actions-bootstrap.sh',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/setup-environment.ts',
    target: 'tooling/direnv/setup-environment.ts',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/cargo-fetch-bound.ts',
    target: 'tooling/direnv/cargo-fetch-bound.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/cargo-fetch-run.ts',
    target: 'tooling/direnv/cargo-fetch-run.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/developer-links.ts',
    target: 'tooling/direnv/developer-links.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/file-lock.ts',
    target: 'tooling/direnv/file-lock.ts',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/installed-bun-links.ts',
    target: 'tooling/direnv/installed-bun-links.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/linked-snapshots.ts',
    target: 'tooling/direnv/linked-snapshots.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/secret-references.ts',
    target: 'tooling/direnv/secret-references.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/uv-relocation.ts',
    target: 'tooling/direnv/uv-relocation.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/toolchain-stamp.ts',
    target: 'tooling/direnv/toolchain-stamp.ts',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/devenv.smoo.nix',
    target: 'tooling/direnv/devenv.smoo.nix',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/nx-socket-dir.sh',
    target: 'tooling/direnv/nx-socket-dir.sh',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/ttsc-env.sh',
    target: 'tooling/direnv/ttsc-env.sh',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/apple-developer.sh',
    target: 'tooling/direnv/apple-developer.sh',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/compiler-variables.sh',
    target: 'tooling/direnv/compiler-variables.sh',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/nix-post-build-hook.sh',
    target: 'tooling/direnv/nix-post-build-hook.sh',
    executable: true,
  },
  {
    kind: 'generated',
    source: 'nix-binary-cache',
    target: 'tooling/direnv/nix-binary-cache.sh',
    nixBinaryCacheOnly: true,
  },
  {
    kind: 'raw',
    source: 'tooling/git-hooks/pre-commit.sh',
    target: 'tooling/git-hooks/pre-commit.sh',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/git-hooks/post-commit.sh',
    target: 'tooling/git-hooks/post-commit.sh',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/git-hooks/commit-msg.sh',
    target: 'tooling/git-hooks/commit-msg.sh',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/git-hooks/pre-push.sh',
    target: 'tooling/git-hooks/pre-push.sh',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'tooling/git-hooks/pinned-revisions-served.ts',
    target: 'tooling/git-hooks/pinned-revisions-served.ts',
  },
  {
    kind: 'raw',
    source: 'tooling/git-reword-commit',
    target: 'tooling/git-reword-commit',
    executable: true,
  },
  {
    kind: 'raw',
    source: 'git-format-staged.yml',
    target: '.git-format-staged.yml',
  },
  {
    kind: 'raw',
    source: 'gitattributes',
    target: '.gitattributes',
  },
  {
    kind: 'raw',
    source: 'tooling/direnv/merge-newer-pins.sh',
    target: 'tooling/direnv/merge-newer-pins.sh',
    executable: true,
  },
  {
    kind: 'generated',
    source: 'oxlint-config',
    target: '.oxlintrc.json',
    reactOnly: true,
  },
  {
    kind: 'generated',
    source: 'ci-workflow',
    target: '.github/workflows/ci.yml',
  },
  {
    kind: 'generated',
    source: 'pr-preview-cleanup-workflow',
    target: '.github/workflows/pr-preview-cleanup.yml',
    cloudflareDeployOnly: true,
  },
  {
    kind: 'generated',
    source: 'pr-stage-sweep-workflow',
    target: '.github/workflows/pr-stage-sweep.yml',
    cloudflareDeployOnly: true,
  },
  {
    kind: 'generated',
    source: 'publish-workflow',
    target: '.github/workflows/publish.yml',
    releasePackagesOnly: true,
  },
  {
    kind: 'template',
    source: 'github/workflows/managed-files.yml',
    target: '.github/workflows/managed-files.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/cache-nix-devenv/action.yml',
    target: '.github/actions/cache-nix-devenv/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/setup-devenv/action.yml',
    target: '.github/actions/setup-devenv/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/save-nix-devenv/action.yml',
    target: '.github/actions/save-nix-devenv/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/cache-node-modules/action.yml',
    target: '.github/actions/cache-node-modules/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/cache-ttsc-plugins/action.yml',
    target: '.github/actions/cache-ttsc-plugins/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/cache-nx/action.yml',
    target: '.github/actions/cache-nx/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/forgejo-upload-artifact/action.yml',
    target: '.github/actions/forgejo-upload-artifact/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/forgejo-upload-artifact/index.cjs',
    target: '.github/actions/forgejo-upload-artifact/index.cjs',
  },
  {
    kind: 'template',
    source: 'github/actions/forgejo-download-artifact/action.yml',
    target: '.github/actions/forgejo-download-artifact/action.yml',
  },
  {
    kind: 'template',
    source: 'github/actions/forgejo-download-artifact/index.cjs',
    target: '.github/actions/forgejo-download-artifact/index.cjs',
  },
  {
    kind: 'template',
    source: 'github/actions/forgejo-artifact.cjs',
    target: '.github/actions/forgejo-artifact.cjs',
  },
];

export const managedFileTargetsForTest = managedFiles.map(({ target, executable }) => ({ target, executable }));

/**
 * Whether a repository of this shape has the file at all. A repository that owns
 * no packages has nothing to publish, and one the stage flow does not deploy to
 * Cloudflare has no preview stage to clean up.
 */
function managedFileApplies(file: ManagedFileDescriptor, context: ManagedFileContext): boolean {
  if (file.nxPatchOnly === true && context.taskRunner === 'external') {
    return false;
  }
  if (file.nixBinaryCacheOnly === true && context.nixBinaryCache === undefined) {
    return false;
  }
  if (file.reactOnly === true && !context.hasReact) {
    return false;
  }
  if (file.releasePackagesOnly === true && !context.hasReleasePackages && !context.hasProductionDeployTargets) {
    return false;
  }
  return file.cloudflareDeployOnly !== true || context.stagingDeployProvider === 'cloudflare';
}

/** Test seam: the managed targets a repository of this shape gets, in file order. */
export function managedFileTargetsForContext(context: ManagedFileContext): string[] {
  return [
    ...managedFiles.filter((file) => managedFileApplies(file, context)).map((file) => file.target),
    ...(context.nativeBinTrampolines ?? []).map((spec) => spec.target),
  ];
}

/** Render all packaged templates before staging any workspace changes. */
export function renderManagedFiles(context: ManagedFileContext): ManagedFile[] {
  return [
    ...managedFiles.map((file) => ({
      target: file.target,
      content: managedFileApplies(file, context) ? getManagedContent(file, context) : null,
      executable: file.executable,
    })),
    ...renderManagedNativeBinTrampolines(context.nativeBinTrampolines ?? []),
  ];
}

/** Renders a generated workflow through its real managed-file descriptor, so the context wiring is covered. */
export function renderManagedWorkflowForTest(
  source: 'ci-workflow' | 'publish-workflow' | 'pr-preview-cleanup-workflow' | 'pr-stage-sweep-workflow',
  context: ManagedFileContext,
): string {
  const file = managedFiles.find((candidate) => candidate.kind === 'generated' && candidate.source === source);
  if (!file) {
    throw new Error(`${source} is no longer a managed file`);
  }
  return getManagedContent(file, context);
}

function getManagedContent(file: ManagedFileDescriptor, context: ManagedFileContext): string {
  if (file.kind === 'generated') {
    if (file.source === 'nix-binary-cache') {
      if (context.nixBinaryCache === undefined) {
        throw new Error('nix-binary-cache managed file requires smoo.nixBinaryCache');
      }
      return renderNixBinaryCacheScript(context.nixBinaryCache);
    }
    if (file.source === 'oxlint-config') {
      return renderOxlintConfigJson({ hasEslintConfig: context.hasEslintConfig });
    }
    if (file.source === 'ci-workflow') {
      return renderCiWorkflowYaml({
        actionsProvider: context.actionsProvider,
        deploy: context.hasStagingDeployTargets,
        // The production job's Cloudflare env pair keys off this too: it can only select stage-derived projects,
        // whose provider is computed identically for staging and production.
        deployProvider: context.stagingDeployProvider,
        browserTests: context.hasBrowserTestTargets,
        e2eDeployment: context.hasStagingDeployTargets && context.hasE2eDeploymentTargets,
        pushBranches: context.ciPushBranches,
        runsOn: context.ciRunsOn,
        privateNpm: context.privateNpm,
        sourceCheckouts: context.sourceCheckouts,
        cargoCredentials: context.cargoCredentials,
        remoteCache: context.remoteCache,
        mbxRemote: context.mbxRemote,
        environments: context.ciEnvironments,
        deploySecrets: context.ciDeploySecrets,
        e2eSecrets: context.ciE2eSecrets,
        productionOnPush: context.hasProductionPushDeployTargets,
        crossTestArchives: context.crossTestArchives,
        goCrossTestManifests: context.goCrossTestManifests,
        platformTargetGlobs: context.platformTargetGlobs,
        macosRunsOn: context.macosRunsOn,
        platformProducer: context.platformProducer,
      });
    }
    if (file.source === 'publish-workflow') {
      return renderPublishWorkflowYaml({
        deploy: context.hasProductionDeployTargets,
        // A repo reaches this file on deploy targets alone. Without owned
        // packages every release step throws, so render the deploy-only shape.
        release: context.hasReleasePackages,
        deployProvider: context.productionDeployProvider,
        repoName: context.repoName,
        platformTargetGlobs: context.releasePlatformTargetGlobs,
        macosPlatformArchitectures: context.macosPlatformArchitectures,
        runsOn: context.ciRunsOn,
        macosRunsOn: context.macosRunsOn,
        platformProducer: context.platformProducer,
        actionsProvider: context.actionsProvider,
        privateNpm: context.privateNpm,
        sourceCheckouts: context.sourceCheckouts,
        cargoCredentials: context.cargoCredentials,
        remoteCache: context.remoteCache,
        mbxRemote: context.mbxRemote,
        deploySecrets: context.ciDeploySecrets,
        crossTestArchives: context.crossTestArchives,
        goCrossTestManifests: context.goCrossTestManifests,
      });
    }
    if (file.source === 'pr-preview-cleanup-workflow' || file.source === 'pr-stage-sweep-workflow') {
      const render =
        file.source === 'pr-preview-cleanup-workflow'
          ? renderPrPreviewCleanupWorkflowYaml
          : renderPrStageSweepWorkflowYaml;
      return render({
        runsOn: context.ciRunsOn,
        privateNpm: context.privateNpm,
        sourceCheckouts: context.sourceCheckouts,
        cargoCredentials: context.cargoCredentials,
        environments: context.ciEnvironments,
        deploySecrets: context.ciDeploySecrets,
      });
    }
    throw new Error(`Unknown generated managed file source ${file.source}`);
  }
  const sourcePath = join(managedAssetsRoot, file.kind === 'raw' ? 'raw' : 'templates', file.source);
  const content = readFileSync(sourcePath, 'utf8');
  if (file.kind === 'raw') {
    return content;
  }
  return renderTemplate(context, content);
}

function renderTemplate(context: ManagedFileContext, template: string): string {
  return template
    .replaceAll('{{REPO_NAME}}', context.repoName)
    .replaceAll('__SMOO_CI_PUSH_BRANCHES__', renderYamlFlowList(context.ciPushBranches))
    .replaceAll('__SMOO_CI_RUNS_ON__', renderRunsOnLine(context.ciRunsOn))
    .replaceAll(
      '__SMOO_PRIVATE_INSTALL_ENV__',
      context.privateNpm ? `    env:\n${privateNpmReadTokenJobEnv(context)}` : '',
    )
    .replaceAll('{{NODE_MODULES_CACHE_KEY}}', context.nodeModulesCacheKey);
}

function renderYamlFlowList(values: string[]): string {
  return JSON.stringify(values);
}
