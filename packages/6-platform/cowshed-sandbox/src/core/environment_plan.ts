// Clean sandbox environment planner for `@smoothbricks/cowshed-sandbox`.
// Scrubs ambient secrets/CI/agent-socket variables and injects isolated HOME/TMPDIR/XDG,
// git no-system config, port block, and Node/Bun port-zero loader options.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { joinPosix, validateSandboxPath } from './paths_and_denies.js';
import type { SandboxError } from './policy.js';
import { isPortBlock, type PortBlock } from './port_block.js';
import { appendLoaderOption, loaderOptions } from './port_zero_preload.js';
import { compareStringsUtf8, err, ok, type Result } from './result.js';

export const DEFAULT_CLEAN_PATH = '/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin';

/** Ambient environment variable names always stripped when inheriting from a host environment. */
export const STRIPPED_AMBIENT_ENV_KEYS: readonly string[] = [
  'CI',
  'GITHUB_ACTIONS',
  'SSH_AUTH_SOCK',
  'SSH_AGENT_PID',
  'GPG_AGENT_INFO',
  'AWS_ACCESS_KEY_ID',
  'AWS_SECRET_ACCESS_KEY',
  'AWS_SESSION_TOKEN',
  'AWS_PROFILE',
  'GH_TOKEN',
  'GITHUB_TOKEN',
  'NPM_TOKEN',
  'NODE_AUTH_TOKEN',
  'ANTHROPIC_API_KEY',
  'OPENAI_API_KEY',
  'GEMINI_API_KEY',
  'GOOGLE_API_KEY',
  'COWSHED_TOKEN',
  'COWSHED_PORT_BASE',
  'COWSHED_PORT_BLOCK_SIZE',
  'NODE_OPTIONS',
  'BUN_OPTIONS',
  'LD_PRELOAD',
  'LD_LIBRARY_PATH',
  'GIT_CONFIG_GLOBAL',
  'GIT_CONFIG_SYSTEM',
  'GIT_CONFIG_NOSYSTEM',
  'GIT_ATTR_NOSYSTEM',
  'GIT_SSH',
  'GIT_SSH_COMMAND',
  'GIT_ASKPASS',
  'SSH_ASKPASS',
];

/** Ambient environment variable prefixes always stripped when inheriting from a host environment. */
export const STRIPPED_AMBIENT_ENV_PREFIXES: readonly string[] = [
  'DYLD_',
  'GIT_CONFIG_',
  'COWSHED_SECRET_',
  'AWS_SECRET_',
  'GITHUB_TOKEN',
];

export interface EnvEntry extends Acyclic {
  readonly key: string;
  readonly value: string;
}

export interface SandboxEnvOptions extends Acyclic {
  readonly home: string;
  readonly tmpDir: string;
  readonly xdgConfigHome?: string;
  readonly xdgCacheHome?: string;
  readonly xdgDataHome?: string;
  readonly xdgStateHome?: string;
  readonly xdgRuntimeDir?: string;
  readonly portBlock?: PortBlock;
  readonly preloadPath?: string;
  readonly path?: string;
  readonly term?: string;
  readonly lang?: string;
  readonly inheritedEnv?: readonly EnvEntry[];
  readonly extraEnv?: readonly EnvEntry[];
}

/**
 * O(1) Int32 lead-byte jump table matching `STRIPPED_AMBIENT_ENV_KEYS` and `STRIPPED_AMBIENT_ENV_PREFIXES`.
 *
 * @checkfree
 */
export function isStrippedAmbientEnvKey(key: string): NoThrow<CheckFree<Steady<boolean>>> {
  switch (key.charCodeAt(0) | 0) {
    case 0x41: // 'A'
      return (
        key === 'AWS_ACCESS_KEY_ID' ||
        key === 'AWS_SECRET_ACCESS_KEY' ||
        key === 'AWS_SESSION_TOKEN' ||
        key === 'AWS_PROFILE' ||
        key === 'ANTHROPIC_API_KEY' ||
        key.startsWith('AWS_SECRET_')
      );
    case 0x42: // 'B'
      return key === 'BUN_OPTIONS';
    case 0x43: // 'C'
      return (
        key === 'CI' ||
        key === 'COWSHED_TOKEN' ||
        key === 'COWSHED_PORT_BASE' ||
        key === 'COWSHED_PORT_BLOCK_SIZE' ||
        key.startsWith('COWSHED_SECRET_')
      );
    case 0x44: // 'D'
      return key.startsWith('DYLD_');
    case 0x47: // 'G'
      return (
        key === 'GITHUB_ACTIONS' ||
        key === 'GPG_AGENT_INFO' ||
        key === 'GH_TOKEN' ||
        key === 'GEMINI_API_KEY' ||
        key === 'GOOGLE_API_KEY' ||
        key === 'GIT_ATTR_NOSYSTEM' ||
        key === 'GIT_SSH' ||
        key === 'GIT_SSH_COMMAND' ||
        key === 'GIT_ASKPASS' ||
        key.startsWith('GIT_CONFIG_') ||
        key.startsWith('GITHUB_TOKEN')
      );
    case 0x4c: // 'L'
      return key === 'LD_PRELOAD' || key === 'LD_LIBRARY_PATH';
    case 0x4e: // 'N'
      return key === 'NPM_TOKEN' || key === 'NODE_AUTH_TOKEN' || key === 'NODE_OPTIONS';
    case 0x4f: // 'O'
      return key === 'OPENAI_API_KEY';
    case 0x53: // 'S'
      return key === 'SSH_AUTH_SOCK' || key === 'SSH_AGENT_PID' || key === 'SSH_ASKPASS';
    default:
      return false;
  }
}

interface IndexedEnvEntry extends Acyclic {
  readonly key: string;
  readonly value: string;
  readonly seq: number;
}

const ENV_SHELL_GAPS = new Int32Array([701, 301, 132, 57, 23, 10, 4, 1]);

/** @checkfree */
function compareIndexedEnv(a: IndexedEnvEntry, b: IndexedEnvEntry): CheckFree<Steady<Int32>> {
  const kc = compareStringsUtf8(a.key, b.key);
  if (kc !== 0) return kc;
  return a.seq < b.seq ? -1 : a.seq > b.seq ? 1 : 0;
}

/**
 * Build a deterministic, sorted, clean environment variable list for a sandboxed child.
 * Last write wins on duplicate keys; sorted in ascending UTF-8 key order (zero Map/Set).
 */
/** @checkfree */
function sortIndexedEnvInPlace(items: IndexedEnvEntry[]): CheckFree<Steady<void>> {
  const n: Int32 = items.length | 0;
  if (n <= 1) return;
  for (let gi: Int32 = 0; gi < ENV_SHELL_GAPS.length; gi = (gi + 1) | 0) {
    if (gi < 0 || gi >= ENV_SHELL_GAPS.length) break;
    const gap: Int32 = ENV_SHELL_GAPS[gi] | 0;
    if (gap >= n) continue;
    for (let i: Int32 = gap; i < n; i = (i + 1) | 0) {
      const temp = items[i];
      let j: Int32 = i;
      while (j >= gap && compareIndexedEnv(items[(j - gap) | 0], temp) > 0) {
        items[j] = items[(j - gap) | 0];
        j = (j - gap) | 0;
      }
      items[j] = temp;
    }
  }
}

/** @checkfree */
export function buildSandboxEnv(options: SandboxEnvOptions): CheckFree<Result<readonly EnvEntry[], SandboxError>> {
  const homeCheck = validateSandboxPath(options.home);
  if (!homeCheck.ok) return homeCheck;
  const tmpCheck = validateSandboxPath(options.tmpDir);
  if (!tmpCheck.ok) return tmpCheck;

  if (options.portBlock !== undefined && !isPortBlock(options.portBlock.base, options.portBlock.size)) {
    return err({
      code: 'InvalidPortBlock',
      base: options.portBlock.base | 0,
      size: options.portBlock.size | 0,
      message: `invalid port block at ${String(options.portBlock.base)} with size ${String(options.portBlock.size)}`,
    });
  }

  let nodeOptAppend: string | null = null;
  let bunOptAppend: string | null = null;
  if (options.preloadPath !== undefined) {
    const optsRes = loaderOptions(options.preloadPath);
    if (!optsRes.ok) return optsRes;
    nodeOptAppend = optsRes.value[0][1];
    bunOptAppend = optsRes.value[1][1];
  }

  const rawEntries: IndexedEnvEntry[] = [];
  const put = (key: string, value: string): void => {
    rawEntries.push({ key, value, seq: rawEntries.length });
  };

  if (options.inheritedEnv !== undefined) {
    for (let i: Int32 = 0; i < (options.inheritedEnv.length | 0); i = (i + 1) | 0) {
      const entry = options.inheritedEnv[i];
      if (entry !== undefined && !isStrippedAmbientEnvKey(entry.key)) {
        put(entry.key, entry.value);
      }
    }
  }

  const xdgConfig = options.xdgConfigHome ?? joinPosix(options.home, '.config');
  const xdgCache = options.xdgCacheHome ?? joinPosix(options.home, '.cache');
  const xdgData = options.xdgDataHome ?? joinPosix(options.home, '.local/share');
  const xdgState = options.xdgStateHome ?? joinPosix(options.home, '.local/state');
  const xdgRuntime = options.xdgRuntimeDir ?? joinPosix(options.tmpDir, 'run');

  put('HOME', options.home);
  put('TMPDIR', options.tmpDir);
  put('XDG_CONFIG_HOME', xdgConfig);
  put('XDG_CACHE_HOME', xdgCache);
  put('XDG_DATA_HOME', xdgData);
  put('XDG_STATE_HOME', xdgState);
  put('XDG_RUNTIME_DIR', xdgRuntime);
  put('GIT_CONFIG_GLOBAL', '/dev/null');
  put('GIT_CONFIG_NOSYSTEM', '1');
  put('GIT_ATTR_NOSYSTEM', '1');
  put('PATH', options.path ?? DEFAULT_CLEAN_PATH);
  put('TERM', options.term ?? 'xterm-256color');
  put('LANG', options.lang ?? 'en_US.UTF-8');

  let extraNodeOptions: string | undefined;
  let extraBunOptions: string | undefined;
  if (options.extraEnv !== undefined) {
    for (let i: Int32 = 0; i < (options.extraEnv.length | 0); i = (i + 1) | 0) {
      const entry = options.extraEnv[i];
      if (entry.key === 'NODE_OPTIONS') {
        extraNodeOptions = entry.value;
      } else if (entry.key === 'BUN_OPTIONS') {
        extraBunOptions = entry.value;
      } else {
        put(entry.key, entry.value);
      }
    }
  }

  if (options.portBlock !== undefined) {
    put('COWSHED_PORT_BASE', String(options.portBlock.base));
    put('COWSHED_PORT_BLOCK_SIZE', String(options.portBlock.size));
  }
  if (nodeOptAppend !== null && bunOptAppend !== null) {
    put('NODE_OPTIONS', appendLoaderOption(extraNodeOptions, nodeOptAppend));
    put('BUN_OPTIONS', appendLoaderOption(extraBunOptions, bunOptAppend));
  } else {
    if (extraNodeOptions !== undefined) put('NODE_OPTIONS', extraNodeOptions);
    if (extraBunOptions !== undefined) put('BUN_OPTIONS', extraBunOptions);
  }

  sortIndexedEnvInPlace(rawEntries);
  const sorted: EnvEntry[] = [];
  const total: Int32 = rawEntries.length | 0;
  for (let i: Int32 = 0; i < total; i = (i + 1) | 0) {
    const cur = rawEntries[i];
    if (((i + 1) | 0) < total && rawEntries[(i + 1) | 0].key === cur.key) {
      continue;
    }
    sorted.push({ key: cur.key, value: cur.value });
  }
  return ok(sorted);
}
