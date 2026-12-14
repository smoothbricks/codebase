import {
  isPublishablePackage,
  type RepositoryInfo,
  repositoryInfo,
} from '@smoothbricks/nx-plugin/workspace-package-policy';

export {
  isPublishablePackage,
  type RepositoryInfo,
  repositoryInfo,
} from '@smoothbricks/nx-plugin/workspace-package-policy';

import { readdirSync, statSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { isSmoothBricksCodebasePackageName } from './cli-package.js';
import {
  isPackageJson,
  type PackageJson,
  type PackageNxConfig,
  type PackageRepository,
  readJson,
  readJsonObject,
  workspacePackagePatterns,
} from './json.js';

export type { PackageJson, PackageNxConfig, PackageRepository };

export interface PackageInfo {
  name: string;
  projectName: string;
  version: string;
  private: boolean;
  tags: string[];
  path: string;
  packageJsonPath: string;
  json: PackageJson;
}

export interface WorkspacePackageManifest {
  name: string;
  projectName: string;
  private: boolean;
  path: string;
  packageJsonPath: string;
  json: PackageJson;
}

export const workspaceDependencyFields = [
  'dependencies',
  'devDependencies',
  'peerDependencies',
  'optionalDependencies',
] as const;

export type WorkspaceDependencyField = (typeof workspaceDependencyFields)[number];

/** Runtime dependency fields shared by release closure selection and packed pin freshness. */
export const runtimeDependencyFields = ['dependencies', 'optionalDependencies', 'peerDependencies'] as const;

export const publishableNpmTags = ['npm:public', 'npm:private'] as const;

export type PublishableNpmTag = (typeof publishableNpmTags)[number];

/**
 * Publishable packages are non-private with exactly one publishable tag.
 * private:true still means NEVER publish, not "publish privately"; both tags
 * together are rejected by tag validation.
 */

export function listPrivatePackages(root: string): PackageInfo[] {
  return getWorkspacePackages(root).filter((pkg) => isPublishablePackage(pkg) && pkg.tags.includes('npm:private'));
}

export function listPublicPackages(root: string): PackageInfo[] {
  return getWorkspacePackages(root).filter((pkg) => isPublishablePackage(pkg) && pkg.tags.includes('npm:public'));
}

/** Every package releasable through any registry: npm:public plus npm:private. */
export function listPublishablePackages(root: string): PackageInfo[] {
  return getWorkspacePackages(root).filter(isPublishablePackage);
}

export function listReleasePackages(
  root: string,
  rootPackage = readPackageJson(join(root, 'package.json')),
): PackageInfo[] {
  const rootRepository = rootPackage ? repositoryInfo(rootPackage.json) : null;
  if (!rootRepository) {
    return [];
  }
  return listPublishablePackages(root).filter((pkg) => isOwnedPackage(rootRepository, pkg));
}

/**
 * Owned npm:public packages only. npmjs bootstrap and trusted-publisher setup
 * are public-registry operations; private packages must never flow through
 * them.
 */
export function listPublicReleasePackages(
  root: string,
  rootPackage = readPackageJson(join(root, 'package.json')),
): PackageInfo[] {
  const rootRepository = rootPackage ? repositoryInfo(rootPackage.json) : null;
  if (!rootRepository) {
    return [];
  }
  return listPublicPackages(root).filter((pkg) => isOwnedPackage(rootRepository, pkg));
}

export function rootRepositoryInfo(root: string): RepositoryInfo | null {
  const rootPackage = readPackageJson(join(root, 'package.json'));
  return rootPackage ? repositoryInfo(rootPackage.json) : null;
}

export function rootPackageName(root: string): string | null {
  const rootPackage = readPackageJsonObject(join(root, 'package.json'));
  return rootPackage?.name ?? null;
}

export function isSmoothBricksCodebase(root: string): boolean {
  return isSmoothBricksCodebasePackageName(rootPackageName(root) ?? undefined);
}

export function packageRepositoryInfo(pkg: PackageInfo): RepositoryInfo | null {
  return repositoryInfo(pkg.json);
}

export function isOwnedPackage(rootRepository: RepositoryInfo, pkg: PackageInfo): boolean {
  const packageRepository = packageRepositoryInfo(pkg);
  return packageRepository !== null && packageRepository.url === rootRepository.url;
}

export function getWorkspacePackages(root: string): PackageInfo[] {
  return getWorkspacePackagesForPatterns(root, getWorkspacePatterns(root));
}

export function getWorkspacePackageManifests(root: string): WorkspacePackageManifest[] {
  return getWorkspacePackageManifestsForPatterns(root, getWorkspacePatterns(root));
}

function getWorkspacePackagesForPatterns(root: string, workspacePatterns: string[]): PackageInfo[] {
  const packages: PackageInfo[] = [];
  for (const path of listWorkspacePackageJsonPaths(root, workspacePatterns)) {
    const pkg = readPackageJson(path);
    if (!pkg) {
      continue;
    }
    packages.push({
      ...pkg,
      path: relative(root, dirname(path)),
    });
  }
  return packages.sort((a, b) => a.name.localeCompare(b.name));
}

function getWorkspacePackageManifestsForPatterns(
  root: string,
  workspacePatterns: string[],
): WorkspacePackageManifest[] {
  const packages: WorkspacePackageManifest[] = [];
  for (const path of listWorkspacePackageJsonPaths(root, workspacePatterns)) {
    const pkg = readWorkspacePackageManifest(path);
    if (!pkg) {
      continue;
    }
    packages.push({
      ...pkg,
      path: relative(root, dirname(path)),
    });
  }
  return packages.sort((a, b) => a.name.localeCompare(b.name));
}

function normalizeWorkspacePattern(pattern: string): string {
  return pattern.replaceAll('\\', '/').replace(/^\.\//, '').replace(/\/+$/, '');
}

function workspaceGlobToRegex(pattern: string): RegExp {
  const normalized = normalizeWorkspacePattern(pattern);
  const regexBody = normalized
    .split('/')
    .map((segment) => (segment === '*' ? '[^/]+' : segment === '**' ? '.+' : escapeRegex(segment)))
    .join('/');
  return new RegExp(`^${regexBody}$`);
}

function matchesNegatedPattern(relDir: string, negPattern: string): boolean {
  const normDir = normalizeWorkspacePattern(relDir);
  return workspaceGlobToRegex(negPattern).test(normDir);
}

function expandWorkspacePattern(root: string, pattern: string): string[] {
  const segments = normalizeWorkspacePattern(pattern).split('/').filter(Boolean);
  let candidates = [''];
  for (const segment of segments) {
    const next: string[] = [];
    for (const current of candidates) {
      const parentDir = current === '' ? root : join(root, current);
      if (segment === '*') {
        let entries: string[];
        try {
          entries = readdirSync(parentDir);
        } catch {
          continue;
        }
        for (const entry of entries) {
          const candidateRel = current === '' ? entry : `${current}/${entry}`;
          try {
            if (statSync(join(root, candidateRel)).isDirectory()) {
              next.push(candidateRel);
            }
          } catch {
            // skip unreadable entry
          }
        }
      } else {
        const candidateRel = current === '' ? segment : `${current}/${segment}`;
        try {
          if (statSync(join(root, candidateRel)).isDirectory()) {
            next.push(candidateRel);
          }
        } catch {
          // skip missing directory
        }
      }
    }
    candidates = next;
  }
  const results: string[] = [];
  for (const dir of candidates) {
    if (dir === '') continue;
    try {
      if (statSync(join(root, dir, 'package.json')).isFile()) {
        results.push(dir);
      }
    } catch {
      // skip directories without package.json
    }
  }
  return results;
}

function listWorkspacePackageJsonPaths(root: string, workspacePatterns: string[]): string[] {
  const positive = workspacePatterns.filter((p) => !p.startsWith('!'));
  const negative = workspacePatterns.filter((p) => p.startsWith('!')).map((p) => p.slice(1));
  const dirs = new Set<string>();
  for (const pattern of positive) {
    for (const dir of expandWorkspacePattern(root, pattern)) {
      dirs.add(dir);
    }
  }
  const paths: string[] = [];
  for (const dir of dirs) {
    if (negative.some((neg) => matchesNegatedPattern(dir, neg))) {
      continue;
    }
    paths.push(join(root, dir, 'package.json'));
  }
  return paths;
}

export function listWorkspaceManifestPaths(root: string): string[] {
  const paths: string[] = [];
  const rootManifest = join(root, 'package.json');
  try {
    if (statSync(rootManifest).isFile()) {
      paths.push(rootManifest);
    }
  } catch {
    // missing root manifest
  }
  paths.push(...listWorkspacePackageJsonPaths(root, getWorkspacePatterns(root)));
  return paths;
}

export function listPackageJsonRecords(root: string): PackageInfo[] {
  const rootPackage = readPackageJson(join(root, 'package.json'));
  if (!rootPackage) {
    return getWorkspacePackages(root);
  }
  return [
    { ...rootPackage, path: '.' },
    ...getWorkspacePackagesForPatterns(root, workspacePackagePatterns(rootPackage.json.workspaces) ?? ['packages/*']),
  ];
}

export function getWorkspacePatterns(root: string): string[] {
  const raw = readJson(join(root, 'package.json'));
  const pkg = isPackageJson(raw) ? raw : null;
  return (pkg ? workspacePackagePatterns(pkg.workspaces) : undefined) ?? ['packages/*'];
}

export function readPackageJson(path: string): PackageInfo | null {
  const parsed = readPackageJsonObject(path);
  return parsed ? packageInfo(path, parsed) : null;
}

/** The workspace view of an already-parsed manifest; null without the name and version a package needs. */
export function packageInfo(path: string, parsed: PackageJson): PackageInfo | null {
  if (!parsed.name || !parsed.version) {
    return null;
  }
  return {
    name: parsed.name,
    projectName: packageNxProjectName(parsed),
    version: parsed.version,
    private: parsed.private === true,
    tags: getNxTags(parsed),
    path: dirname(path),
    packageJsonPath: path,
    json: parsed,
  };
}

export function readWorkspacePackageManifest(path: string): WorkspacePackageManifest | null {
  const parsed = readPackageJsonObject(path);
  if (!parsed?.name) {
    return null;
  }
  return {
    name: parsed.name,
    projectName: packageNxProjectName(parsed),
    private: parsed.private === true,
    path: dirname(path),
    packageJsonPath: path,
    json: parsed,
  };
}

function packageNxProjectName(pkg: PackageJson): string {
  return pkg.nx?.name ?? pkg.name ?? '';
}

export function readPackageJsonObject(path: string): PackageJson | null {
  return readJsonObject(path);
}

export function getNxTags(pkg: PackageJson): string[] {
  const tags = pkg.nx?.tags;
  if (!Array.isArray(tags)) {
    return [];
  }
  return tags.filter((tag): tag is string => typeof tag === 'string');
}

export function sameRepositoryAfterNormalization(left: string, right: string): boolean {
  return normalizedRepositoryUrl(left) === normalizedRepositoryUrl(right);
}

function normalizedRepositoryUrl(url: string): string {
  const trimmed = url.trim().replace(/\.git$/i, '');
  const ssh = /^git@github\.com:(.+)$/i.exec(trimmed);
  if (ssh?.[1]) {
    const [owner, repo] = ssh[1].split('/');
    if (owner && repo) {
      return githubRepositoryKey(owner, repo);
    }
  }
  try {
    const parsed = new URL(trimmed.includes('://') ? trimmed : `https://${trimmed}`);
    if (parsed.hostname.replace(/^www\./i, '').toLowerCase() === 'github.com') {
      const [owner, repo] = parsed.pathname.replace(/^\//, '').split('/');
      if (owner && repo) {
        return githubRepositoryKey(owner, repo);
      }
    }
  } catch {
    // fall through
  }
  return trimmed.toLowerCase();
}

function githubRepositoryKey(owner: string, repo: string): string {
  return `github:${owner.toLowerCase()}/${repo.toLowerCase()}`;
}

export function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
