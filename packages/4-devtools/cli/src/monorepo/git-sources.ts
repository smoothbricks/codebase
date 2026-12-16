import { existsSync } from 'node:fs';
import { join, posix, resolve } from 'node:path';
import { linkAnchor } from '@smoothbricks/nx-plugin/managed/direnv/linked-snapshots';
import type { PackageGitSourceConfig } from '@smoothbricks/nx-plugin/workspace-manifest';
import { readJsonObject, writeJsonObject } from '../lib/json.js';
import { CliDiagnosticError, runResult } from '../lib/run.js';

const GIT_SOURCE_ALIAS = /^[A-Za-z0-9._-]+$/;
const GIT_COMMIT_OID = /^[0-9a-f]{40}$/;

function siblingAliasAndSubpath(directory: string): { alias: string; subpath: string } | null {
  const normalized = posix.normalize(directory.replaceAll('\\', '/'));
  if (!normalized.startsWith('../') || normalized.startsWith('../../')) return null;
  const rest = normalized.slice(3);
  const slash = rest.indexOf('/');
  if (slash <= 0) return null;
  const alias = rest.slice(0, slash);
  const subpath = rest.slice(slash + 1);
  if (!subpath || subpath === '.' || subpath === '..' || subpath.startsWith('../')) return null;
  return { alias, subpath };
}

function remoteConfigFailure(alias: string, remote: string | undefined): string | null {
  if (typeof remote !== 'string' || remote.trim() === '' || /\s/.test(remote)) {
    return `package.json: smoo.gitSources.${alias}.remote must be a non-empty Git remote URL.`;
  }
  try {
    const parsed = new URL(remote);
    if (parsed.username !== '' || parsed.password !== '') {
      return `package.json: smoo.gitSources.${alias}.remote must not embed credentials.`;
    }
  } catch {
    // Non-URL Git remotes (e.g. local filesystem paths in offline fixtures) carry no URL userinfo.
  }
  return null;
}

/**
 * Offline validation of `smoo.gitSources` and its pairing with `smoo.developerLinks`.
 * Runs inside `smoo monorepo check` and `smoo monorepo validate` with zero network calls.
 */
export function validateGitSourcesPolicy(root: string): number {
  const manifest = readJsonObject(join(root, 'package.json'));
  const gitSources = manifest?.smoo?.gitSources;
  if (gitSources === undefined) return 0;

  let failures = 0;
  const declaredAliases = new Set<string>();
  for (const [alias, config] of Object.entries(gitSources)) {
    if (!GIT_SOURCE_ALIAS.test(alias) || alias === '.' || alias === '..') {
      console.error(
        `package.json: smoo.gitSources key ${JSON.stringify(alias)} is not a valid sibling directory alias.`,
      );
      failures++;
      continue;
    }
    declaredAliases.add(alias);
    const remoteFailure = remoteConfigFailure(alias, config?.remote);
    if (remoteFailure !== null) {
      console.error(remoteFailure);
      failures++;
    }
    const rev = config?.rev;
    if (typeof rev !== 'string' || !GIT_COMMIT_OID.test(rev)) {
      console.error(
        `package.json: smoo.gitSources.${alias}.rev must be 40 lowercase hex digits (not a branch or tag), got ${JSON.stringify(rev)}.`,
      );
      failures++;
    }
  }

  if (declaredAliases.size > 0) {
    for (const [pkgName, entry] of Object.entries(manifest?.smoo?.developerLinks ?? {})) {
      const directory = typeof entry === 'string' ? entry : entry.directory;
      const fixedPin = typeof entry !== 'string' && typeof entry.snapshot === 'string';
      if (fixedPin || typeof directory !== 'string') continue;
      const parsed = siblingAliasAndSubpath(directory);
      if (parsed !== null && !declaredAliases.has(parsed.alias)) {
        console.error(
          `package.json: smoo.developerLinks[${JSON.stringify(pkgName)}] targets sibling "../${parsed.alias}/${parsed.subpath}" without a matching smoo.gitSources.${parsed.alias} declaration.`,
        );
        failures++;
      }
    }
  }

  return failures;
}

async function isCommitReachableOnRemote(
  siblingDir: string,
  remote: string,
  head: string,
): Promise<{ reachable: true } | { reachable: false; detail: string }> {
  const listed = await runResult('git', ['ls-remote', '--heads', '--tags', '--', remote], siblingDir, {
    GIT_TERMINAL_PROMPT: '0',
  });
  if (listed.exitCode !== 0) {
    return {
      reachable: false,
      detail: listed.stderr.trim() || `git ls-remote ${remote} exited ${listed.exitCode}`,
    };
  }
  const remoteOids = new Set<string>();
  for (const line of listed.stdout.split('\n')) {
    const oid = line.split('\t')[0]?.trim();
    if (oid !== undefined && GIT_COMMIT_OID.test(oid)) {
      remoteOids.add(oid);
    }
  }
  if (remoteOids.has(head)) {
    return { reachable: true };
  }
  const missingLocally: string[] = [];
  for (const oid of remoteOids) {
    const present = await runResult('git', ['cat-file', '-e', `${oid}^{commit}`], siblingDir);
    if (present.exitCode === 0) {
      const ancestor = await runResult('git', ['merge-base', '--is-ancestor', head, oid], siblingDir);
      if (ancestor.exitCode === 0) return { reachable: true };
    } else {
      missingLocally.push(oid);
    }
  }
  if (missingLocally.length > 0) {
    const fetched = await runResult(
      'git',
      ['fetch', '--quiet', '--no-tags', '--', remote, '+refs/heads/*:refs/remotes/__smoo_pin_check/*'],
      siblingDir,
      { GIT_TERMINAL_PROMPT: '0' },
    );
    try {
      if (fetched.exitCode === 0) {
        const contains = await runResult(
          'git',
          ['for-each-ref', '--format=%(refname)', '--contains', head, 'refs/remotes/__smoo_pin_check/'],
          siblingDir,
        );
        if (contains.exitCode === 0 && contains.stdout.trim() !== '') {
          return { reachable: true };
        }
      }
    } finally {
      const refs = await runResult(
        'git',
        ['for-each-ref', '--format=%(refname)', 'refs/remotes/__smoo_pin_check/'],
        siblingDir,
      );
      for (const ref of refs.stdout
        .split('\n')
        .map((r) => r.trim())
        .filter(Boolean)) {
        await runResult('git', ['update-ref', '-d', ref], siblingDir);
      }
    }
  }
  return {
    reachable: false,
    detail: `commit ${head} is not reachable from any branch or tag on ${remote}`,
  };
}

/**
 * Stamps `smoo.gitSources.<alias>.rev` from each sibling checkout's 40-hex `HEAD`,
 * refusing dirty linked closures or unpushed commits with `UNPUSHED_LINK_REV`.
 */
export async function pinGitSources(root: string): Promise<void> {
  const manifestPath = join(root, 'package.json');
  const manifest = readJsonObject(manifestPath);
  const gitSources = manifest?.smoo?.gitSources;
  if (!manifest || !gitSources || Object.keys(gitSources).length === 0) {
    throw new CliDiagnosticError(
      'package.json declares no smoo.gitSources entries to pin. Add smoo.gitSources.<alias>.remote first.',
    );
  }

  const anchor = linkAnchor(root);
  const subpathsByAlias = new Map<string, Set<string>>();
  for (const entry of Object.values(manifest.smoo?.developerLinks ?? {})) {
    const directory = typeof entry === 'string' ? entry : entry.directory;
    if (typeof directory !== 'string') continue;
    const parsed = siblingAliasAndSubpath(directory);
    if (parsed !== null && !parsed.subpath.startsWith('node_modules/')) {
      const set = subpathsByAlias.get(parsed.alias) ?? new Set<string>();
      set.add(parsed.subpath);
      subpathsByAlias.set(parsed.alias, set);
    }
  }

  const nextSources: Record<string, PackageGitSourceConfig> = {};
  let updatedAny = false;

  for (const [alias, current] of Object.entries(gitSources)) {
    if (!current?.remote || current.remote.trim() === '') {
      throw new CliDiagnosticError(`UNPUSHED_LINK_REV: smoo.gitSources.${alias}.remote is missing.`);
    }
    const siblingDir = resolve(anchor, '..', alias);
    if (!existsSync(siblingDir)) {
      throw new CliDiagnosticError(
        `UNPUSHED_LINK_REV: sibling checkout for "${alias}" does not exist at ${siblingDir}.`,
      );
    }
    const headRes = await runResult('git', ['rev-parse', '--verify', 'HEAD'], siblingDir);
    const head = headRes.stdout.trim();
    if (headRes.exitCode !== 0 || !GIT_COMMIT_OID.test(head)) {
      throw new CliDiagnosticError(
        `UNPUSHED_LINK_REV: cannot resolve 40-hex HEAD in ${siblingDir}: ${headRes.stderr.trim() || head}`,
      );
    }

    const linkedPaths = [...(subpathsByAlias.get(alias) ?? [])].sort();
    const rootFiles = ['package.json', 'bun.lock', 'Cargo.toml', 'Cargo.lock'].filter((f) =>
      existsSync(join(siblingDir, f)),
    );
    const statusArgs = ['status', '--porcelain', '--untracked-files=normal'];
    if (linkedPaths.length > 0) {
      statusArgs.push('--', ...rootFiles, ...linkedPaths);
    }
    const statusRes = await runResult('git', statusArgs, siblingDir);
    if (statusRes.exitCode !== 0) {
      throw new CliDiagnosticError(`UNPUSHED_LINK_REV: git status failed in ${siblingDir}: ${statusRes.stderr.trim()}`);
    }
    const dirtyLines = statusRes.stdout
      .split('\n')
      .map((line) => line.trim())
      .filter((line) => line !== '');
    if (dirtyLines.length > 0) {
      throw new CliDiagnosticError(
        `UNPUSHED_LINK_REV: sibling "${alias}" (${siblingDir}) has uncommitted or untracked files in its linked closure:\n  ${dirtyLines.join('\n  ')}`,
      );
    }

    const reach = await isCommitReachableOnRemote(siblingDir, current.remote, head);
    if (!reach.reachable) {
      throw new CliDiagnosticError(
        `UNPUSHED_LINK_REV: sibling "${alias}" HEAD ${head} is not pushed to ${current.remote} (${reach.detail}). Push ${alias} first.`,
      );
    }

    const changed = current.rev !== head;
    nextSources[alias] = { remote: current.remote, rev: head };
    if (changed) {
      updatedAny = true;
      console.log(`updated        smoo.gitSources.${alias}.rev -> ${head}`);
    } else {
      console.log(`unchanged      smoo.gitSources.${alias}.rev (${head})`);
    }
  }

  if (updatedAny && manifest.smoo) {
    manifest.smoo.gitSources = nextSources;
    writeJsonObject(manifestPath, manifest);
  }
}
