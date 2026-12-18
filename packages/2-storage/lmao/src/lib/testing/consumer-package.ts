/**
 * Resolve the consumer package whose tests are running.
 *
 * WHY nearest-package.json, anchored on cwd: standard resolution semantics
 * identify "the package whose tests are running" identically in every layout —
 * a monorepo checkout, a consumer of the Bun isolated store
 * (`node_modules/.bun/…`), or plain node_modules. This module ships inside an
 * installed dependency, so nothing may ever be derived from its own file
 * location; the test process cwd is the only truthful anchor.
 */

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../sqlite/trace-db-path.js';

export type ConsumerTarget =
  | { readonly kind: 'package'; readonly packageRoot: string }
  | { readonly kind: 'workspace-root'; readonly workspaceRoot: string; readonly packageRoots: readonly string[] }
  | { readonly kind: 'not-found'; readonly searched: readonly string[] };

/**
 * WHY a hand-rolled structural probe instead of Typia: this runs on the
 * preload bootstrap path, before the validation toolchain is guaranteed to be
 * registered, and a malformed package.json must degrade to "plain package
 * root", never to a crash that disables tracing.
 */
function readWorkspacePatterns(packageJsonPath: string): readonly string[] | null {
  try {
    const parsed: unknown = JSON.parse(readFileSync(packageJsonPath, 'utf8'));
    if (typeof parsed !== 'object' || parsed === null) return null;
    const workspaces: unknown = Reflect.get(parsed, 'workspaces');
    // Both declared forms: the array, and the object whose `packages` holds it.
    const declared: unknown = Array.isArray(workspaces) ? workspaces : Reflect.get(Object(workspaces), 'packages');
    const patterns = Array.isArray(declared) ? declared : null;
    if (!patterns) return null;
    return patterns.filter((entry): entry is string => typeof entry === 'string');
  } catch {
    return null;
  }
}

/**
 * Expand workspace member patterns to existing package roots. Supports the
 * forms Bun workspaces support in practice: a literal directory and a single
 * trailing `/*` glob.
 */
function expandWorkspaceMembers(workspaceRoot: string, patterns: readonly string[]): readonly string[] {
  const roots: string[] = [];
  for (const pattern of patterns) {
    if (pattern.endsWith('/*')) {
      const parent = join(workspaceRoot, pattern.slice(0, -2));
      if (!existsSync(parent)) continue;
      for (const entry of readdirSync(parent, { withFileTypes: true })) {
        if (!entry.isDirectory()) continue;
        const candidate = join(parent, entry.name);
        if (existsSync(join(candidate, 'package.json'))) roots.push(candidate);
      }
    } else {
      const candidate = join(workspaceRoot, pattern);
      if (existsSync(join(candidate, 'package.json'))) roots.push(candidate);
    }
  }
  return roots;
}

/**
 * The nearest directory at or above `startDir` holding a `package.json`, with
 * every path probed. The search ends at the top of the repository checkout
 * `startDir` is in, after probing it: a manifest above that belongs to another
 * repository, which is not the consumer whose tests are running.
 */
function nearestManifest(startDir: string): {
  readonly directory: string | null;
  readonly searched: readonly string[];
} {
  const searched: string[] = [];
  let directory = resolve(startDir);
  while (true) {
    const packageJsonPath = join(directory, 'package.json');
    searched.push(packageJsonPath);
    if (existsSync(packageJsonPath)) return { directory, searched };
    const parent = dirname(directory);
    if (parent === directory || isCheckoutTop(directory)) return { directory: null, searched };
    directory = parent;
  }
}

/**
 * Walk up from `startDir` to the nearest directory holding a `package.json`,
 * no higher than the top of its repository checkout.
 * A nearest package.json that declares `workspaces` is a workspace-root run
 * (cwd sits at or under the root but inside no member package — a member's own
 * package.json would have been nearer); its members are expanded for the
 * cross-package tracer scan.
 */
export function resolveConsumerTarget(startDir: string): ConsumerTarget {
  const { directory, searched } = nearestManifest(startDir);
  if (directory === null) return { kind: 'not-found', searched };
  const workspacePatterns = readWorkspacePatterns(join(directory, 'package.json'));
  if (workspacePatterns === null) return { kind: 'package', packageRoot: directory };
  return {
    kind: 'workspace-root',
    workspaceRoot: directory,
    packageRoots: expandWorkspaceMembers(directory, workspacePatterns),
  };
}

/** Whether `directory` is the top of a repository checkout: it holds `.git`, a directory or a worktree's file. */
function isCheckoutTop(directory: string): boolean {
  return existsSync(join(directory, '.git'));
}

function checkoutRoot(directory: string): string {
  let root = directory;
  let at = directory;
  while (true) {
    if (readWorkspacePatterns(join(at, 'package.json')) !== null) root = at;
    if (isCheckoutTop(at)) return root;
    const parent = dirname(at);
    if (parent === at) return root;
    at = parent;
  }
}

/**
 * The trace sink of the package at `packageRoot`:
 * `<checkout root>/.cache/lmao/<package path>/trace-results.db`.
 *
 * One directory at the checkout root holds every package's sink, each under
 * the package's path from that root, so a workspace manager declares one path
 * for the whole checkout, where a directory in each package cost it one entry
 * per package (cowshed: 146 build-volume links in one consumer repository).
 *
 * The checkout root is the outermost ancestor whose `package.json` declares
 * `workspaces`, searched no higher than the top of the package's own
 * repository checkout (the directory holding `.git`). Outermost, because a
 * checkout may hold a nested workspace of its own; bounded, because a
 * checkout cloned under another repository's workspace keeps its sinks in its
 * own tree, where its own build state is declared. A package no workspace
 * holds is its own root.
 */
export function traceDbPath(packageRoot: string): string {
  const directory = resolve(packageRoot);
  const root = checkoutRoot(directory);
  return join(root, TRACE_DB_DIRECTORY, relative(root, directory), TRACE_DB_FILENAME);
}

/**
 * The sink used whenever a caller configures SQLite output without naming one:
 * that of the package `cwd` is in, or of `cwd` itself where its repository
 * checkout holds no `package.json` at or above it.
 */
export function defaultTraceDbPath(cwd: string = process.cwd()): string {
  return traceDbPath(nearestManifest(cwd).directory ?? cwd);
}
