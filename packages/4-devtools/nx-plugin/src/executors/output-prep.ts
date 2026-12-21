import { mkdir, rm } from 'node:fs/promises';
import { isAbsolute, relative, resolve, sep } from 'node:path';

export interface OutputPrepOptions {
  /** Paths (relative to `cwd`, or absolute inside `workspaceRoot`) removed recursively before a task runs. */
  readonly cleanOutputs?: readonly string[];
  /** Directories (relative to `cwd`, or absolute inside `workspaceRoot`) ensured via `mkdir -p` before a task runs. */
  readonly prepareOutputDirs?: readonly string[];
}

interface ConfinedOutputTarget {
  readonly absolutePath: string;
}

function isStrictlyInside(parent: string, child: string): boolean {
  const rel = relative(parent, child);
  return rel.length > 0 && rel !== '..' && !rel.startsWith(`..${sep}`) && !isAbsolute(rel);
}

function isSameOrAncestor(candidate: string, target: string): boolean {
  const rel = relative(candidate, target);
  return rel === '' || (!rel.startsWith(`..${sep}`) && rel !== '..' && !isAbsolute(rel));
}

function parseConfinedOutputTarget(
  workspaceRootAbs: string,
  cwdAbs: string,
  rawPath: string,
  optionName: 'cleanOutputs' | 'prepareOutputDirs',
): ConfinedOutputTarget {
  const trimmed = rawPath.trim();
  if (trimmed.length === 0) {
    throw new Error(`${optionName} entries must be non-empty paths`);
  }
  const resolved = isAbsolute(trimmed) ? resolve(trimmed) : resolve(cwdAbs, trimmed);
  if (!isStrictlyInside(workspaceRootAbs, resolved)) {
    throw new Error(`${optionName} path "${rawPath}" must stay strictly inside workspace root ${workspaceRootAbs}`);
  }
  if (optionName === 'cleanOutputs' && isSameOrAncestor(resolved, cwdAbs)) {
    throw new Error(`${optionName} path "${rawPath}" cannot remove cwd (${cwdAbs}) or an ancestor directory`);
  }
  return { absolutePath: resolved };
}

/**
 * Clean declared output paths and ensure output directories exist before a compiler or task executes,
 * removing the need for `rm -rf ... && mkdir -p ... && <cmd>` shell chains.
 */
export async function prepareTaskOutputs(
  workspaceRoot: string,
  cwd: string,
  options: OutputPrepOptions,
): Promise<void> {
  const workspaceRootAbs = resolve(workspaceRoot);
  const cwdAbs = isAbsolute(cwd) ? resolve(cwd) : resolve(workspaceRootAbs, cwd);

  const cleanTargets: ConfinedOutputTarget[] = [];
  for (const entry of new Set(options.cleanOutputs ?? [])) {
    cleanTargets.push(parseConfinedOutputTarget(workspaceRootAbs, cwdAbs, entry, 'cleanOutputs'));
  }

  const prepareTargets: ConfinedOutputTarget[] = [];
  for (const entry of new Set(options.prepareOutputDirs ?? [])) {
    prepareTargets.push(parseConfinedOutputTarget(workspaceRootAbs, cwdAbs, entry, 'prepareOutputDirs'));
  }

  for (const target of cleanTargets) {
    await rm(target.absolutePath, { recursive: true, force: true });
  }
  for (const dir of prepareTargets) {
    await mkdir(dir.absolutePath, { recursive: true });
  }
}
