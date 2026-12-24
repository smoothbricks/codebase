// Ephemeral per-task CoWShed sandbox lifecycle (`prepareEphemeralTaskSandbox` & `runInCowshedSandbox`).
// Provisions sibling `work/` (workspaceMount) and `state/` (`home/`, `tmp/`, `run/profiles/`, `port-zero.cjs`),
// claims a kernel PortBlock on macOS, renders the 4-layer SBPL (or Linux Landlock) profile, writes it 0o400
// atomically outside `workDir`, wraps commands via `buildSpawnPlan`, and cleans up deterministically.

import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { chmodSync, mkdirSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Acyclic, CheckFree, Int32, NoThrow } from '@smoothbricks/aspects';
import { buildSandboxEnv, type EnvEntry } from '../core/environment_plan.js';
import { compileLinuxProfile, serializeLinuxProfile } from '../core/landlock_linux.js';
import { COWSHED_ROOT, defaultMountRoot, pathsIntersect } from '../core/paths_and_denies.js';
import type {
  CapabilityGrant,
  RunSandboxMode,
  SandboxConfig,
  SandboxError,
  SandboxProfileRole,
} from '../core/policy.js';
import type { PortAllocation, PortBlock, PortBlockBitset } from '../core/port_block.js';
import { PORT_ZERO_PRELOAD_CJS, PORT_ZERO_PRELOAD_NAME } from '../core/port_zero_preload.js';
import { err, hexLower, ok, type Result } from '../core/result.js';
import { renderSeatbeltProfile } from '../core/seatbelt_macos.js';
import { buildSpawnPlan, type SandboxPlatform, type SpawnPlan } from '../core/spawn_plan.js';
import { type ClaimedPortBlock, claimKernelPortBlock, type PortClaimError } from './port_claimer.js';
import { type ProfileStoreError, writeProfileFileAtomic } from './profile_store.js';

export type EphemeralSandboxError =
  | SandboxError
  | PortClaimError
  | ProfileStoreError
  | { readonly code: 'HostIoFailed'; readonly path: string; readonly message: string }
  | { readonly code: 'UnsupportedPlatform'; readonly platform: string; readonly message: string };

export interface EphemeralTaskSandboxOptions extends Acyclic {
  /** Base directory where `cs-sbx-<id>/` will be created (defaults to `os.tmpdir()`, or `/tmp` if inside `/private/cowshed`). */
  readonly sandboxBaseDir?: string;
  /** Optional explicit task id suffix (defaults to 8 random hex chars). */
  readonly id?: string;
  /** Host HOME directory (defaults to `realpathSync(os.homedir())`). */
  readonly hostHome?: string;
  /** Host mount root (defaults to `defaultMountRoot(hostHome)`). */
  readonly mountRoot?: string;
  /** Target platform (defaults to `process.platform === 'darwin' ? 'darwin' : 'linux'`). */
  readonly platform?: SandboxPlatform;
  /** Sandbox mode (defaults to `'read-write'`). */
  readonly mode?: RunSandboxMode;
  /** Authority role (defaults to `'executed-child'`). */
  readonly role?: SandboxProfileRole;
  /** Port allocation partition on macOS (defaults to `'fixture'`). */
  readonly portAllocation?: PortAllocation;
  /** Optional explicit port block (skips kernel claim when supplied). */
  readonly portBlock?: PortBlock;
  /** Optional shared occupancy bitset across concurrent tasks in the same host process. */
  readonly portBitset?: PortBlockBitset;
  /** Extra read grants (validated against hard denies). */
  readonly readGrants?: readonly string[];
  /** Extra write grants (validated against hard denies). */
  readonly writeGrants?: readonly string[];
  /** Workspace-relative read+write denies. */
  readonly deny?: readonly string[];
  /** Workspace-relative write denies. */
  readonly denyWrite?: readonly string[];
  /** Extra absolute hard denies. */
  readonly additionalDenies?: readonly string[];
  /** Extra allowed Unix socket literals. */
  readonly allowedUnixSockets?: readonly string[];
  /** Extra capability grants. */
  readonly capabilityGrants?: readonly CapabilityGrant[];
  /** Escape hatch: allow outbound loopback TCP to any port on macOS. */
  readonly loopbackAny?: boolean;
  /** Required when `platform === 'linux'`: absolute path to `cowshed-sandbox-exec`. */
  readonly linuxLauncherPath?: string;
  /** Optional leading verb for Linux self-launcher. */
  readonly linuxLauncherVerb?: string;
}

export interface EphemeralTaskSandbox {
  readonly id: string;
  readonly platform: SandboxPlatform;
  readonly rootDir: string;
  readonly workDir: string;
  readonly stateDir: string;
  readonly stateHomeDir: string;
  readonly stateTmpDir: string;
  readonly profileDir: string;
  readonly profilePath: string;
  readonly preloadPath: string;
  readonly portBlock: PortBlock | null;
  readonly sbplText: string;
  buildEnv(options?: {
    readonly extraEnv?: readonly EnvEntry[];
    readonly inheritedEnv?: readonly EnvEntry[];
    readonly path?: string;
  }): Result<readonly EnvEntry[], SandboxError>;
  wrapCommand(program: string, args: readonly string[]): Result<SpawnPlan, SandboxError>;
  cleanup(): Promise<void>;
}

/** @checkfree */
export function envEntriesToObject(entries: readonly EnvEntry[]): NoThrow<CheckFree<Record<string, string>>> {
  const out: Record<string, string> = {};
  for (let i: Int32 = 0; i < (entries.length | 0); i = (i + 1) | 0) {
    const entry = entries[i];
    if (entry !== undefined) {
      out[entry.key] = entry.value;
    }
  }
  return out;
}

function detectPlatform(explicit?: SandboxPlatform): Result<SandboxPlatform, EphemeralSandboxError> {
  if (explicit !== undefined) return ok(explicit);
  if (process.platform === 'darwin') return ok('darwin');
  if (process.platform === 'linux') return ok('linux');
  return err({
    code: 'UnsupportedPlatform',
    platform: process.platform,
    message: `unsupported sandbox platform: ${process.platform}`,
  });
}

/**
 * Provision an ephemeral CoWShed task sandbox with sibling `work/` and `state/` trees,
 * a claimed kernel `PortBlock` (on macOS), `port-zero.cjs`, and an atomically written `0o400`
 * sandbox profile outside `workDir`.
 */
export async function prepareEphemeralTaskSandbox(
  options: EphemeralTaskSandboxOptions = {},
): Promise<Result<EphemeralTaskSandbox, EphemeralSandboxError>> {
  const platRes = detectPlatform(options.platform);
  if (!platRes.ok) return platRes;
  const platform = platRes.value;

  const id = options.id ?? hexLower(new Uint8Array(randomBytes(4)), 4);
  let baseRaw = options.sandboxBaseDir ?? tmpdir();

  let hostHome: string;
  let mountRoot: string;
  let rootDir: string;
  let workDir: string;
  let stateDir: string;
  let stateHomeDir: string;
  let stateTmpDir: string;
  let profileDir: string;
  let preloadPath: string;

  try {
    hostHome = realpathSync(options.hostHome ?? homedir());
    mountRoot = options.mountRoot ?? defaultMountRoot(hostHome);
    if (options.sandboxBaseDir === undefined) {
      const candidate = realpathSync(baseRaw);
      if (pathsIntersect(candidate, COWSHED_ROOT) || pathsIntersect(candidate, mountRoot)) {
        baseRaw = '/tmp';
      }
    }
    mkdirSync(baseRaw, { recursive: true, mode: 0o700 });
    const baseCanonical = realpathSync(baseRaw);
    rootDir = join(baseCanonical, `cs-sbx-${id}`);
    workDir = join(rootDir, 'work');
    stateDir = join(rootDir, 'state');
    stateHomeDir = join(stateDir, 'home');
    stateTmpDir = join(stateDir, 'tmp');
    profileDir = join(stateDir, 'run', 'profiles');
    preloadPath = join(stateDir, PORT_ZERO_PRELOAD_NAME);

    mkdirSync(workDir, { recursive: true, mode: 0o755 });
    mkdirSync(stateHomeDir, { recursive: true, mode: 0o700 });
    mkdirSync(stateTmpDir, { recursive: true, mode: 0o700 });
    mkdirSync(join(stateTmpDir, 'run'), { recursive: true, mode: 0o700 });
    mkdirSync(profileDir, { recursive: true, mode: 0o700 });

    writeFileSync(preloadPath, PORT_ZERO_PRELOAD_CJS, { encoding: 'utf8', mode: 0o444 });
    chmodSync(preloadPath, 0o444);
  } catch (error) {
    return err({
      code: 'HostIoFailed',
      path: baseRaw,
      message: error instanceof Error ? error.message : String(error),
    });
  }

  let claimed: ClaimedPortBlock | null = null;
  let portBlock: PortBlock | null = null;
  if (platform === 'darwin') {
    if (options.portBlock !== undefined) {
      portBlock = options.portBlock;
    } else {
      const claimRes = await claimKernelPortBlock(options.portAllocation ?? 'fixture', {
        bitset: options.portBitset,
      });
      if (!claimRes.ok) {
        try {
          rmSync(rootDir, { recursive: true, force: true });
        } catch {
          // Best-effort cleanup on failed claim.
        }
        return claimRes;
      }
      claimed = claimRes.value;
      portBlock = claimed.block;
    }
  }

  const rollback = async (): Promise<void> => {
    if (claimed !== null) {
      await claimed.release();
    }
    try {
      rmSync(rootDir, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup on failed setup.
    }
  };

  const mode: RunSandboxMode = options.mode ?? 'read-write';
  const role: SandboxProfileRole = options.role ?? 'executed-child';

  const writeGrants: string[] = [stateHomeDir];
  if (options.writeGrants !== undefined) {
    for (let i = 0; i < options.writeGrants.length; i += 1) {
      writeGrants.push(options.writeGrants[i]);
    }
  }

  const additionalDenies: string[] = [profileDir];
  if (options.additionalDenies !== undefined) {
    for (let i = 0; i < options.additionalDenies.length; i += 1) {
      additionalDenies.push(options.additionalDenies[i]);
    }
  }

  const capabilityGrants: CapabilityGrant[] = [{ path: preloadPath, scope: 'literal', access: 'read' }];
  if (options.capabilityGrants !== undefined) {
    for (let i = 0; i < options.capabilityGrants.length; i += 1) {
      capabilityGrants.push(options.capabilityGrants[i]);
    }
  }

  const config: SandboxConfig = {
    home: hostHome,
    mountRoot,
    workspaceMount: workDir,
    execTempDir: stateTmpDir,
    storeRoot: stateDir,
    portBlock: portBlock ?? undefined,
    mode,
    grants: {
      read: options.readGrants ?? [],
      write: writeGrants,
      denyWrite: options.denyWrite ?? [],
      deny: options.deny ?? [],
      egress: [],
      loopbackAny: options.loopbackAny ?? false,
    },
    allowedUnixSockets: options.allowedUnixSockets,
    additionalDenies,
    capabilityGrants,
  };

  let profileText: string;
  if (platform === 'darwin') {
    const rendered = renderSeatbeltProfile(config, role);
    if (!rendered.ok) {
      await rollback();
      return rendered;
    }
    profileText = rendered.value.text;
  } else {
    const compiled = compileLinuxProfile(config, role);
    if (!compiled.ok) {
      await rollback();
      return compiled;
    }
    profileText = serializeLinuxProfile(compiled.value);
  }

  const stored = writeProfileFileAtomic(profileDir, profileText);
  if (!stored.ok) {
    await rollback();
    return stored;
  }
  const profilePath = stored.value.path;

  let cleaned = false;
  return ok({
    id,
    platform,
    rootDir,
    workDir,
    stateDir,
    stateHomeDir,
    stateTmpDir,
    profileDir,
    profilePath,
    preloadPath,
    portBlock,
    sbplText: profileText,
    buildEnv(envOpts) {
      return buildSandboxEnv({
        home: stateHomeDir,
        tmpDir: stateTmpDir,
        portBlock: portBlock ?? undefined,
        preloadPath: platform === 'darwin' ? preloadPath : undefined,
        path: envOpts?.path,
        inheritedEnv: envOpts?.inheritedEnv,
        extraEnv: envOpts?.extraEnv,
      });
    },
    wrapCommand(program: string, args: readonly string[]) {
      return buildSpawnPlan({
        platform,
        profilePath,
        program,
        args,
        linuxLauncherPath: options.linuxLauncherPath,
        linuxLauncherVerb: options.linuxLauncherVerb,
      });
    },
    async cleanup(): Promise<void> {
      if (cleaned) return;
      cleaned = true;
      if (claimed !== null) {
        await claimed.release();
      }
      try {
        rmSync(rootDir, { recursive: true, force: true });
      } catch {
        // Ignore already-removed directory.
      }
    },
  });
}

export interface RunInCowshedSandboxOptions extends EphemeralTaskSandboxOptions {
  readonly program: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly path?: string;
  readonly extraEnv?: readonly EnvEntry[];
  readonly inheritedEnv?: readonly EnvEntry[];
  /** Reuse an already-prepared sandbox instead of creating and cleaning up a new one. */
  readonly sandbox?: EphemeralTaskSandbox;
}

export interface SandboxRunOutput extends Acyclic {
  readonly exitCode: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly stdout: string;
  readonly stderr: string;
  readonly workDir: string;
  readonly portBlock: PortBlock | null;
}

/**
 * Execute `[program, ...args]` inside a CoWShed sandbox (creating and cleaning up an ephemeral
 * sandbox unless `options.sandbox` is supplied).
 */
export async function runInCowshedSandbox(
  options: RunInCowshedSandboxOptions,
): Promise<Result<SandboxRunOutput, EphemeralSandboxError>> {
  let ownedSandbox: EphemeralTaskSandbox | null = null;
  let sandbox: EphemeralTaskSandbox;
  if (options.sandbox !== undefined) {
    sandbox = options.sandbox;
  } else {
    const prep = await prepareEphemeralTaskSandbox(options);
    if (!prep.ok) return prep;
    ownedSandbox = prep.value;
    sandbox = prep.value;
  }

  try {
    const envRes = sandbox.buildEnv({
      path: options.path,
      extraEnv: options.extraEnv,
      inheritedEnv: options.inheritedEnv,
    });
    if (!envRes.ok) return envRes;

    const planRes = sandbox.wrapCommand(options.program, options.args ?? []);
    if (!planRes.ok) return planRes;

    const plan = planRes.value;
    const envObj = envEntriesToObject(envRes.value);
    const cwd = options.cwd ?? sandbox.workDir;

    // smoo-lint-ignore WAIT-PROMISE -- WHY unbounded: executes caller-selected sandboxed child process until exit or signal termination
    const runResult = await new Promise<Result<SandboxRunOutput, EphemeralSandboxError>>((resolve) => {
      const child = spawn(plan.program, [...plan.args], {
        cwd,
        env: envObj,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      const stdoutChunks: Buffer[] = [];
      const stderrChunks: Buffer[] = [];
      child.stdout.on('data', (chunk: Buffer) => {
        stdoutChunks.push(chunk);
      });
      child.stderr.on('data', (chunk: Buffer) => {
        stderrChunks.push(chunk);
      });
      child.once('error', (error: Error) => {
        resolve(
          err({
            code: 'HostIoFailed',
            path: plan.program,
            message: error.message,
          }),
        );
      });
      child.once('close', (exitCode, signal) => {
        resolve(
          ok({
            exitCode,
            signal,
            stdout: Buffer.concat(stdoutChunks).toString('utf8'),
            stderr: Buffer.concat(stderrChunks).toString('utf8'),
            workDir: sandbox.workDir,
            portBlock: sandbox.portBlock,
          }),
        );
      });
    });

    return runResult;
  } finally {
    if (ownedSandbox !== null) {
      await ownedSandbox.cleanup();
    }
  }
}
