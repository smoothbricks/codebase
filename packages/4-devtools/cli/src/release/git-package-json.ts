import { $ } from 'bun';
import type { PackageJson } from '../lib/json.js';
import { parsePackageJsonText } from '../lib/json.js';
import { decode } from '../lib/run.js';
import { escapeRegex } from '../lib/workspace.js';

const workspaceManifestIndexCache = new Map<string, Promise<Map<string, PackageJson>>>();

function normalizePattern(pattern: string): string {
  return pattern.replaceAll('\\', '/').replace(/^\.\//, '').replace(/\/+$/, '');
}

function patternToRegex(pattern: string): RegExp {
  const normalized = normalizePattern(pattern);
  const body = normalized
    .split('/')
    .map((segment) => (segment === '*' ? '[^/]+' : segment === '**' ? '.+' : escapeRegex(segment)))
    .join('/');
  return new RegExp(`^${body}$`);
}

function workspacePatternsFromRoot(manifest: PackageJson | null): string[] | null {
  const raw = manifest?.workspaces;
  if (Array.isArray(raw)) {
    return raw.filter((item): item is string => typeof item === 'string' && item.length > 0);
  }
  if (raw && typeof raw === 'object' && Array.isArray(raw.packages)) {
    return raw.packages.filter((item): item is string => typeof item === 'string' && item.length > 0);
  }
  return null;
}

function matchesWorkspaceDir(dir: string, patterns: readonly string[] | null): boolean {
  if (!dir) return false;
  if (dir.split('/').includes('node_modules')) return false;
  if (!patterns || patterns.length === 0) {
    return !dir.split('/').includes('__tests__');
  }
  const positive: RegExp[] = [];
  const negative: RegExp[] = [];
  for (const pattern of patterns) {
    if (pattern.startsWith('!')) {
      negative.push(patternToRegex(pattern.slice(1)));
    } else {
      positive.push(patternToRegex(pattern));
    }
  }
  const normalized = normalizePattern(dir);
  return positive.some((re) => re.test(normalized)) && !negative.some((re) => re.test(normalized));
}

async function showPackageJson(root: string, spec: string): Promise<PackageJson | null> {
  const result = await $`git show ${spec}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    return null;
  }
  try {
    return parsePackageJsonText(decode(result.stdout));
  } catch {
    return null;
  }
}

async function resolveCommitSha(root: string, ref: string): Promise<string | null> {
  const result = await $`git rev-parse --verify ${`${ref}^{commit}`}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    return null;
  }
  const sha = decode(result.stdout).trim();
  return sha.length > 0 ? sha : null;
}

async function batchReadGitBlobs(root: string, blobShas: readonly string[]): Promise<Map<string, string>> {
  const contents = new Map<string, string>();
  if (blobShas.length === 0) {
    return contents;
  }
  const proc = Bun.spawn(['git', 'cat-file', '--batch'], {
    cwd: root,
    stdin: new TextEncoder().encode(`${blobShas.join('\n')}\n`),
    stdout: 'pipe',
    stderr: 'ignore',
  });
  const stdout = new Uint8Array(await new Response(proc.stdout).arrayBuffer());
  const exitCode = await proc.exited;
  if (exitCode !== 0) {
    return contents;
  }
  const textDecoder = new TextDecoder();
  let offset = 0;
  while (offset < stdout.length) {
    const nl = stdout.indexOf(10, offset);
    if (nl === -1) break;
    const header = textDecoder.decode(stdout.subarray(offset, nl));
    offset = nl + 1;
    const parts = header.split(' ');
    const sha = parts[0];
    const kind = parts[1];
    const sizeText = parts[2];
    if (!sha || !kind || kind === 'missing') {
      continue;
    }
    const size = Number(sizeText);
    if (!Number.isSafeInteger(size) || size < 0 || offset + size > stdout.length) {
      break;
    }
    if (kind === 'blob') {
      contents.set(sha, textDecoder.decode(stdout.subarray(offset, offset + size)));
    }
    offset += size + 1; // trailing LF after each object body
  }
  return contents;
}

async function buildWorkspaceManifestIndex(root: string, commitSha: string): Promise<Map<string, PackageJson>> {
  const byName = new Map<string, PackageJson>();
  const [rootManifest, treeResult] = await Promise.all([
    showPackageJson(root, `${commitSha}:package.json`),
    $`git ls-tree -r ${commitSha}`.cwd(root).quiet().nothrow(),
  ]);
  if (treeResult.exitCode !== 0) {
    return byName;
  }
  const patterns = workspacePatternsFromRoot(rootManifest);
  const blobEntries: Array<{ sha: string; path: string }> = [];
  for (const line of decode(treeResult.stdout).split('\n')) {
    if (!line) continue;
    const tab = line.indexOf('\t');
    if (tab === -1) continue;
    const filePath = line.slice(tab + 1);
    if (!filePath.endsWith('/package.json')) continue;
    const dir = filePath.slice(0, -'/package.json'.length);
    if (!matchesWorkspaceDir(dir, patterns)) continue;
    const meta = line.slice(0, tab).split(' ');
    const type = meta[1];
    const sha = meta[2];
    if (type === 'blob' && sha) {
      blobEntries.push({ sha, path: filePath });
    }
  }
  const blobs = await batchReadGitBlobs(
    root,
    blobEntries.map((entry) => entry.sha),
  );
  for (const entry of blobEntries) {
    const text = blobs.get(entry.sha);
    if (!text) continue;
    try {
      const parsed = parsePackageJsonText(text);
      if (parsed?.name && !byName.has(parsed.name)) {
        byName.set(parsed.name, parsed);
      }
    } catch {
      // Skip malformed manifests in historical trees.
    }
  }
  return byName;
}

function workspaceManifestsAtCommit(root: string, commitSha: string): Promise<Map<string, PackageJson>> {
  const key = `${root}\0${commitSha}`;
  let pending = workspaceManifestIndexCache.get(key);
  if (!pending) {
    pending = buildWorkspaceManifestIndex(root, commitSha);
    workspaceManifestIndexCache.set(key, pending);
  }
  return pending;
}

/**
 * Read a workspace package's `package.json` at `ref`.
 *
 * Fast-paths `${ref}:${packagePath}/package.json`. When a package moved directories
 * since `ref` (for example across a workspace relayering) and `packageName` is known,
 * falls back to locating the manifest by npm `name` inside the commit's workspace tree.
 */
export async function readPackageJsonAtRef(
  root: string,
  ref: string,
  packagePath: string,
  packageName?: string,
): Promise<PackageJson | null> {
  const direct = await showPackageJson(root, `${ref}:${packagePath}/package.json`);
  if (direct && (!packageName || direct.name === packageName)) {
    return direct;
  }
  if (!packageName) {
    return null;
  }
  const commitSha = await resolveCommitSha(root, ref);
  if (!commitSha) {
    return null;
  }
  const byName = await workspaceManifestsAtCommit(root, commitSha);
  return byName.get(packageName) ?? null;
}

/** Clear cached historical workspace indexes (used by tests reusing temp paths). */
export function clearPackageJsonAtRefCache(): void {
  workspaceManifestIndexCache.clear();
}
