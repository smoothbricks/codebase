#!/usr/bin/env node
import { chmodSync, existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import typia from 'typia';
import {
  type MinimalProjectNode,
  planPlatformTestManifest,
  PLATFORM_TEST_MANIFEST_FILENAME,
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

function discoverWorkspaceProjects(workspaceRoot: string, graphJsonPath?: string): Record<string, MinimalProjectNode> {
  if (graphJsonPath !== undefined) {
    const parsed = assertGraphJson(JSON.parse(readFileSync(graphJsonPath, 'utf8')));
    if (parsed.projects !== undefined) return { ...parsed.projects };
    if (parsed.graph?.nodes !== undefined) {
      const out: Record<string, MinimalProjectNode> = {};
      for (const [name, node] of Object.entries(parsed.graph.nodes)) {
        if (node.data !== undefined) out[name] = node.data;
      }
      return out;
    }
  }

  const projects: Record<string, MinimalProjectNode> = {};
  const pkgsDir = path.join(workspaceRoot, 'packages');
  if (!existsSync(pkgsDir)) return projects;

  for (const entry of readdirSync(pkgsDir, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    const pkgJsonPath = path.join(pkgsDir, entry.name, 'package.json');
    if (!existsSync(pkgJsonPath)) continue;
    try {
      const parsed = assertPackageJson(JSON.parse(readFileSync(pkgJsonPath, 'utf8')));
      const projectName = parsed.nx?.name ?? parsed.name ?? entry.name;
      projects[projectName] = {
        root: `packages/${entry.name}`,
        ...(parsed.nx?.targets === undefined ? {} : { targets: parsed.nx.targets }),
      };
    } catch {
      // skip malformed package.json
    }
  }
  return projects;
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
    const projectsRaw = readArg(rest, '--projects');
    const selectedProjects =
      projectsRaw === undefined || projectsRaw.trim().length === 0
        ? undefined
        : projectsRaw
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

    const projects = discoverWorkspaceProjects(workspaceRoot, readArg(rest, '--graph'));
    const manifest = planPlatformTestManifest({
      workspaceRoot,
      targetTriple,
      projects,
      ...(selectedProjects === undefined ? {} : { selectedProjects }),
      ...(readArg(rest, '--source-sha') === undefined ? {} : { sourceSha: readArg(rest, '--source-sha') }),
      ...(archiveSpecs.length === 0 ? {} : { nextestArchives: archiveSpecs }),
      ...(binaryRoots === undefined ? {} : { binaryRoots }),
    });
    writePlatformTestManifest(path.resolve(outputPath), manifest);
    console.log(
      `planned ${manifest.binaryChecks.length} binary check(s), ${manifest.nextestArchives.length} nextest archive(s), ${manifest.tsTests.length} TS test target(s) -> ${outputPath}`,
    );
    return;
  }

  if (subcommand === 'run') {
    const manifestPath = path.resolve(readArg(rest, '--manifest') ?? PLATFORM_TEST_MANIFEST_FILENAME);
    const verdictPath = readArg(rest, '--verdict');
    const failFast = rest.includes('--fail-fast');
    const quiet = rest.includes('--quiet');
    const manifest = readPlatformTestManifest(manifestPath);
    const verdict = await runPlatformTestManifest(manifest, {
      workspaceRoot,
      ...(verdictPath === undefined ? {} : { verdictPath: path.resolve(verdictPath) }),
      failFast,
      quiet,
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

  console.error('Usage: smoo-nx-platform-test-runner <plan|run|render-script> [options]');
  process.exit(2);
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? (err.stack ?? err.message) : String(err));
  process.exit(1);
});
