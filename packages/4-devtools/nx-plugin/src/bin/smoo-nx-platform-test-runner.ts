#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { appendFileSync, chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import typia from 'typia';
import {
  applyCollectedOutputsZeroNx,
  type MinimalProjectNode,
  planPlatformTestManifest,
  PLATFORM_TEST_MANIFEST_FILENAME,
  prunePlatformTestManifestWithRemoteCache,
  readPlatformTestManifest,
  renderPlatformTestRunnerScript,
  runPlatformTestManifest,
  writePlatformTestManifest,
} from '../platform-test-runner.js';

function readArg(args: readonly string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx === -1 || idx + 1 >= args.length) return undefined;
  return args[idx + 1];
}

interface GraphJsonEnvelope {
  readonly graph?: { readonly nodes?: Readonly<Record<string, { readonly data?: MinimalProjectNode }>> };
  readonly projects?: Readonly<Record<string, MinimalProjectNode>>;
}

interface PackageJsonEnvelope {
  readonly name?: string;
  readonly napi?: { readonly binaryName?: string; readonly targets?: readonly string[] };
  readonly scriptc?: { readonly entries?: Readonly<Record<string, string>> };
  readonly nx?: { readonly name?: string; readonly targets?: MinimalProjectNode['targets'] };
}

const assertGraphJson = typia.createAssert<GraphJsonEnvelope>();
const assertPackageJson = typia.createAssert<PackageJsonEnvelope>();

function readMultiArg(args: readonly string[], flag: string): string[] {
  const out: string[] = [];
  for (let i = 0; i < args.length; i += 1) {
    const next = args[i + 1];
    if (args[i] === flag && next !== undefined) {
      out.push(next);
      i += 1;
    }
  }
  return out;
}

const SKIP_PACKAGE_DIRS = new Set(['node_modules', 'dist', '.cache', 'target', 'crates', 'src', 'test-fixtures']);

function collectPackageDirs(baseDir: string, depth: number, out: string[]): void {
  if (depth > 2 || !existsSync(baseDir)) return;
  for (const entry of readdirSync(baseDir, { withFileTypes: true })) {
    if (!entry.isDirectory() || entry.name.startsWith('.') || SKIP_PACKAGE_DIRS.has(entry.name)) continue;
    const candidate = path.join(baseDir, entry.name);
    if (existsSync(path.join(candidate, 'package.json'))) {
      out.push(candidate);
      continue;
    }
    if (depth < 2) {
      collectPackageDirs(candidate, depth + 1, out);
    }
  }
}

function discoverWorkspaceProjects(
  workspaceRoot: string,
  graphJsonPath?: string,
): { readonly projects: Record<string, MinimalProjectNode>; readonly nativeProjects: readonly string[] } {
  if (graphJsonPath !== undefined) {
    const parsed = assertGraphJson(JSON.parse(readFileSync(graphJsonPath, 'utf8')));
    if (parsed.projects !== undefined) return { projects: { ...parsed.projects }, nativeProjects: [] };
    if (parsed.graph?.nodes !== undefined) {
      const out: Record<string, MinimalProjectNode> = {};
      for (const [name, node] of Object.entries(parsed.graph.nodes)) {
        if (node.data !== undefined) out[name] = node.data;
      }
      return { projects: out, nativeProjects: [] };
    }
  }

  const projects: Record<string, MinimalProjectNode> = {};
  const nativeProjects: string[] = [];
  const pkgsDir = path.join(workspaceRoot, 'packages');
  if (!existsSync(pkgsDir)) return { projects, nativeProjects };

  const packageDirs: string[] = [];
  collectPackageDirs(pkgsDir, 1, packageDirs);

  for (const absDir of packageDirs) {
    const pkgJsonPath = path.join(absDir, 'package.json');
    try {
      const parsed = assertPackageJson(JSON.parse(readFileSync(pkgJsonPath, 'utf8')));
      const relRoot = path.relative(workspaceRoot, absDir).split(path.sep).join('/');
      const projectName = parsed.nx?.name ?? parsed.name ?? path.basename(absDir);
      const targets: Record<string, NonNullable<MinimalProjectNode['targets']>[string]> = {
        ...(parsed.nx?.targets ?? {}),
      };
      if (
        parsed.napi !== undefined &&
        !('napi-test' in targets) &&
        existsSync(path.join(absDir, 'src/native.test.ts'))
      ) {
        const configFlag = existsSync(path.join(absDir, 'bunfig.napi-test.toml'))
          ? ' --config=../bunfig.napi-test.toml'
          : ' --config=../bunfig.toml';
        targets['napi-test'] = {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          options: {
            command: `bun test${configFlag} --timeout=0 native.test.ts`,
            cwd: `${relRoot}/src`,
          },
        };
      }
      const hasNativeTarget =
        parsed.napi !== undefined ||
        parsed.scriptc !== undefined ||
        Object.keys(targets).some(
          (name) => name.endsWith('-macos') || name.endsWith('-darwin') || name.startsWith('go-cross-test-build-'),
        );
      if (hasNativeTarget) {
        nativeProjects.push(projectName);
      }
      projects[projectName] = {
        root: relRoot,
        ...(Object.keys(targets).length === 0 ? {} : { targets }),
      };
    } catch {
      // skip malformed package.json
    }
  }
  return { projects, nativeProjects };
}

function stageStandaloneRunner(destPath: string): void {
  const selfPath = fileURLToPath(import.meta.url);
  const absDest = path.resolve(destPath);
  mkdirSync(path.dirname(absDest), { recursive: true });
  const built = spawnSync('bun', ['build', selfPath, '--target=node', '--outfile', absDest], {
    stdio: 'inherit',
    timeout: 60_000,
  });
  if (built.error) throw built.error;
  if (built.status !== 0) {
    throw new Error(`bun build standalone platform-test-runner exited ${String(built.status ?? built.signal)}`);
  }
  chmodSync(absDest, 0o755);
}

async function main(): Promise<void> {
  const [subcommand, ...rest] = process.argv.slice(2);
  const workspaceRoot = path.resolve(readArg(rest, '--workspace-root') ?? process.cwd());

  if (subcommand === 'plan') {
    const targetTriple = readArg(rest, '--target');
    const outputPath = readArg(rest, '--output') ?? path.join(workspaceRoot, PLATFORM_TEST_MANIFEST_FILENAME);
    if (targetTriple === undefined || targetTriple.length === 0) {
      console.error('smoo-nx-platform-test-runner plan: --target <triple> is required');
      process.exit(2);
    }
    const projectsFlagPresent = rest.includes('--projects');
    const projectsRaw = readArg(rest, '--projects');
    const selectedProjects = !projectsFlagPresent
      ? undefined
      : (projectsRaw ?? '')
          .split(',')
          .map((p) => p.trim())
          .filter((p) => p.length > 0);
    const binaryRootsRaw = readArg(rest, '--binary-roots');
    const binaryRoots =
      binaryRootsRaw === undefined || binaryRootsRaw.trim().length === 0
        ? undefined
        : binaryRootsRaw
            .split(',')
            .map((p) => p.trim())
            .filter((p) => p.length > 0);
    const archiveSpecs = readMultiArg(rest, '--archive').map((spec) => {
      const colon = spec.indexOf(':');
      if (colon <= 0) return { project: '@workspace', archivePath: spec };
      return { project: spec.slice(0, colon), archivePath: spec.slice(colon + 1) };
    });
    const goTestSpecs = readMultiArg(rest, '--go-tests').map((spec) => {
      const colon = spec.indexOf(':');
      if (colon <= 0) return { project: '@workspace', manifestPath: spec };
      return { project: spec.slice(0, colon), manifestPath: spec.slice(colon + 1) };
    });

    const { projects, nativeProjects } = discoverWorkspaceProjects(workspaceRoot, readArg(rest, '--graph'));
    const effectiveProjects =
      selectedProjects !== undefined ? selectedProjects : nativeProjects.length > 0 ? nativeProjects : undefined;
    const runtimeTag = readArg(rest, '--runtime-tag');
    const disableRemoteCache = rest.includes('--no-remote-cache');
    const githubOutputPath = readArg(rest, '--github-output');
    const rawManifest = planPlatformTestManifest({
      workspaceRoot,
      targetTriple,
      projects,
      ...(effectiveProjects === undefined ? {} : { selectedProjects: effectiveProjects }),
      ...(readArg(rest, '--source-sha') === undefined ? {} : { sourceSha: readArg(rest, '--source-sha') }),
      ...(runtimeTag === undefined || runtimeTag.length === 0 ? {} : { runtimeTag }),
      ...(archiveSpecs.length === 0 ? {} : { nextestArchives: archiveSpecs }),
      ...(goTestSpecs.length === 0 ? {} : { goTestManifests: goTestSpecs }),
      ...(binaryRoots === undefined ? {} : { binaryRoots }),
    });
    const pruned = disableRemoteCache
      ? {
          manifest: rawManifest,
          cacheEnabled: false,
          totalItems:
            rawManifest.binaryChecks.length +
            rawManifest.nextestArchives.length +
            (rawManifest.goTestManifests?.length ?? 0) +
            rawManifest.tsTests.length,
          cachedItems: 0,
          uncachedItems:
            rawManifest.binaryChecks.length +
            rawManifest.nextestArchives.length +
            (rawManifest.goTestManifests?.length ?? 0) +
            rawManifest.tsTests.length,
        }
      : await prunePlatformTestManifestWithRemoteCache(rawManifest, { env: process.env });
    const manifest = pruned.manifest;
    writePlatformTestManifest(path.resolve(outputPath), manifest);
    const stageRunnerPath = readArg(rest, '--stage-runner');
    if (stageRunnerPath !== undefined && stageRunnerPath.length > 0) {
      stageStandaloneRunner(stageRunnerPath);
    }
    if (pruned.cacheEnabled) {
      console.log(
        `[platform-test-runner] remote cache: ${String(pruned.cachedItems)}/${String(pruned.totalItems)} verified item(s) cached, ${String(pruned.uncachedItems)} remaining to run on ${targetTriple}`,
      );
    }
    console.log(
      `planned ${manifest.binaryChecks.length} binary check(s), ${manifest.nextestArchives.length} nextest archive(s), ${manifest.goTestManifests?.length ?? 0} Go test manifest(s), ${manifest.tsTests.length} TS test target(s) -> ${outputPath}`,
    );
    if (githubOutputPath !== undefined && githubOutputPath.length > 0) {
      const hasUncached = pruned.uncachedItems > 0;
      appendFileSync(
        githubOutputPath,
        `has-uncached=${String(hasUncached)}\ncached-count=${String(pruned.cachedItems)}\nuncached-count=${String(pruned.uncachedItems)}\n`,
        'utf8',
      );
    }
    return;
  }

  if (subcommand === 'apply') {
    const sourceSha = readArg(rest, '--source-sha');
    if (sourceSha === undefined || sourceSha.length === 0) {
      console.error('smoo-nx-platform-test-runner apply: --source-sha <sha> is required');
      process.exit(2);
    }
    const directories: string[] = [];
    for (let i = 0; i < rest.length; i += 1) {
      const arg = rest[i];
      if (arg === undefined) continue;
      if (arg === '--source-sha' || arg === '--workspace-root') {
        i += 1;
        continue;
      }
      if (!arg.startsWith('-')) {
        directories.push(arg);
      }
    }
    const count = applyCollectedOutputsZeroNx(workspaceRoot, directories, sourceSha);
    console.log(
      `[platform-test-runner] applied ${String(count)} verified output file(s) for ${sourceSha.slice(0, 12)}`,
    );
    return;
  }

  if (subcommand === 'run') {
    const manifestPath = path.resolve(readArg(rest, '--manifest') ?? PLATFORM_TEST_MANIFEST_FILENAME);
    const verdictPath = readArg(rest, '--verdict');
    const failFast = rest.includes('--fail-fast');
    const quiet = rest.includes('--quiet');
    const allowBinaryChecksOnly = rest.includes('--allow-binary-checks-only');
    const disableRemoteCache = rest.includes('--no-remote-cache');
    const manifest = readPlatformTestManifest(manifestPath);
    const verdict = await runPlatformTestManifest(manifest, {
      workspaceRoot,
      ...(verdictPath === undefined ? {} : { verdictPath: path.resolve(verdictPath) }),
      failFast,
      quiet,
      allowBinaryChecksOnly,
      ...(disableRemoteCache ? { remoteCache: false } : {}),
    });
    const passed = verdict.items.filter((i) => i.ok && !i.skipped).length;
    const skipped = verdict.items.filter((i) => i.skipped).length;
    const failed = verdict.items.filter((i) => !i.ok).length;
    console.log(
      `[platform-test-runner] ${verdict.ok ? 'PASS' : 'FAIL'}: ${passed} passed, ${skipped} skipped, ${failed} failed in ${verdict.durationMs}ms`,
    );
    if (!verdict.ok) {
      for (const item of verdict.items.filter((i) => !i.ok)) {
        console.error(`  FAIL [${item.kind}] ${item.id}: ${item.detail ?? `exit ${String(item.exitCode)}`}`);
      }
      process.exit(1);
    }
    return;
  }

  if (subcommand === 'render-script') {
    const manifestRel = readArg(rest, '--manifest') ?? PLATFORM_TEST_MANIFEST_FILENAME;
    const script = renderPlatformTestRunnerScript(manifestRel);
    const outPath = readArg(rest, '--output');
    if (outPath !== undefined) {
      const abs = path.resolve(outPath);
      writeFileSync(abs, script, 'utf8');
      chmodSync(abs, 0o755);
    } else {
      process.stdout.write(script);
    }
    return;
  }

  console.error('Usage: smoo-nx-platform-test-runner <plan|apply|run|render-script> [options]');
  process.exit(2);
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? (err.stack ?? err.message) : String(err));
  process.exit(1);
});
