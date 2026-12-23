// Pure sandbox spawn-command planner (`sandbox-exec` on macOS, named `cowshed-sandbox-exec` on Linux).
// Mirrors `cowshed-core/src/sandbox.rs` (`Launcher::launch_arguments`).
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32 } from '@smoothbricks/aspects';
import { invalidPathErr, pathParent, validateSandboxPath } from './paths_and_denies.js';
import type { SandboxError } from './policy.js';
import { err, ok, type Result } from './result.js';
import { BUILD_VOLUME_PARAM, SCRATCH_DIR_PARAM, SCRATCH_PARENT_PARAM } from './seatbelt_macos.js';

export const MACOS_SANDBOX_EXEC = '/usr/bin/sandbox-exec';
export const LINUX_SANDBOX_EXEC_NAME = 'cowshed-sandbox-exec';

export type SandboxPlatform = 'darwin' | 'linux';

export interface SpawnPlanOptions extends Acyclic {
  readonly platform: SandboxPlatform;
  readonly profilePath: string;
  readonly program: string;
  readonly args: readonly string[];
  readonly buildVolume?: string;
  readonly scratchDir?: string;
  /** Required on Linux: absolute path to `cowshed-sandbox-exec` (or self-launcher image). */
  readonly linuxLauncherPath?: string;
  /** Optional leading launcher verb on Linux (e.g. `__sandbox-exec` for self-launcher). */
  readonly linuxLauncherVerb?: string;
}

export interface SpawnPlan extends Acyclic {
  readonly program: string;
  readonly args: readonly string[];
}

/**
 * Build the exact launcher program + argv wrapping `[program, ...args]` under `profilePath`.
 */
/** @checkfree */
export function buildSpawnPlan(options: SpawnPlanOptions): CheckFree<Result<SpawnPlan, SandboxError>> {
  const profileCheck = validateSandboxPath(options.profilePath);
  if (!profileCheck.ok) return profileCheck;

  if (options.program.length === 0) {
    return err(invalidPathErr(options.program, 'command program must not be empty'));
  }

  let launcherProgram: string;
  const outArgs: string[] = [];

  if (options.platform === 'darwin') {
    launcherProgram = MACOS_SANDBOX_EXEC;
  } else {
    if (options.linuxLauncherPath === undefined || options.linuxLauncherPath.length === 0) {
      return err(
        invalidPathErr(
          LINUX_SANDBOX_EXEC_NAME,
          `linux launcher path is required (name the ${LINUX_SANDBOX_EXEC_NAME} binary)`,
        ),
      );
    }
    const launcherCheck = validateSandboxPath(options.linuxLauncherPath);
    if (!launcherCheck.ok) return launcherCheck;
    launcherProgram = options.linuxLauncherPath;
    if (options.linuxLauncherVerb !== undefined && options.linuxLauncherVerb.length > 0) {
      outArgs.push(options.linuxLauncherVerb);
    }
  }

  if (options.buildVolume !== undefined) {
    const volCheck = validateSandboxPath(options.buildVolume);
    if (!volCheck.ok) return volCheck;
    outArgs.push('-D');
    outArgs.push(`${BUILD_VOLUME_PARAM}=${options.buildVolume}`);
  }

  if (options.scratchDir !== undefined) {
    const scratchCheck = validateSandboxPath(options.scratchDir);
    if (!scratchCheck.ok) return scratchCheck;
    outArgs.push('-D');
    outArgs.push(`${SCRATCH_DIR_PARAM}=${options.scratchDir}`);
    const parent = pathParent(options.scratchDir);
    if (parent !== null) {
      outArgs.push('-D');
      outArgs.push(`${SCRATCH_PARENT_PARAM}=${parent}`);
    }
  }

  outArgs.push('-f');
  outArgs.push(options.profilePath);
  outArgs.push('--');
  outArgs.push(options.program);
  for (let i: Int32 = 0; i < (options.args.length | 0); i = (i + 1) | 0) {
    outArgs.push(options.args[i]);
  }

  return ok({
    program: launcherProgram,
    args: outArgs,
  });
}
