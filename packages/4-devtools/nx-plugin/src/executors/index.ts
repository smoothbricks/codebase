import typia from 'typia';
import allVerdictsExecutor from './all-verdicts/executor.js';
import type { AllVerdictsOptions } from './all-verdicts/schema.js';
import boundedExecExecutor, {
  type NxTaskContext,
  recordContext,
  runBoundedExec,
  runDefaultBoundedExec,
} from './bounded-exec/executor.js';
import type { BoundedExecOptions } from './bounded-exec/schema.js';
import cargoZigbuildExecutor from './cargo-zigbuild/executor.js';
import type { CargoZigbuildOptions } from './cargo-zigbuild/schema.js';
import devenvToolExecutor, { runDevenvTool } from './devenv-tool/executor.js';
import type { DevenvToolOptions } from './devenv-tool/schema.js';
import scriptcNativeExecutor, { runScriptcNative } from './scriptc-native/executor.js';
import type { ScriptcNativeOptions } from './scriptc-native/schema.js';
import shardTimingsExecutor from './shard-timings/executor.js';
import type { ShardTimingsOptions } from './shard-timings/schema.js';
import typescriptEmitExecutor, { runTypeScriptEmit } from './typescript-emit/executor.js';
import type { TypeScriptEmitOptions } from './typescript-emit/schema.js';
import wranglerDeployExecutor from './wrangler-deploy/executor.js';
import type { WranglerDeployOptions } from './wrangler-deploy/schema.js';

export {
  allVerdictsExecutor,
  boundedExecExecutor,
  cargoZigbuildExecutor,
  devenvToolExecutor,
  recordContext,
  runBoundedExec,
  runDefaultBoundedExec,
  runDevenvTool,
  runScriptcNative,
  runTypeScriptEmit,
  scriptcNativeExecutor,
  shardTimingsExecutor,
  typescriptEmitExecutor,
  wranglerDeployExecutor,
};

export type {
  AllVerdictsOptions,
  BoundedExecOptions,
  CargoZigbuildOptions,
  DevenvToolOptions,
  NxTaskContext,
  ScriptcNativeOptions,
  ShardTimingsOptions,
  TypeScriptEmitOptions,
  WranglerDeployOptions,
};

export const SMOO_EXECUTOR_NAMES = [
  'all-verdicts',
  'bounded-exec',
  'cargo-zigbuild',
  'devenv-tool',
  'scriptc-native',
  'shard-timings',
  'typescript-emit',
  'wrangler-deploy',
] as const;

export type SmooExecutorName = (typeof SMOO_EXECUTOR_NAMES)[number];

export interface SmooExecutorContext {
  readonly root: string;
  readonly cwd?: string;
  readonly projectName?: string;
  readonly targetName?: string;
  readonly configurationName?: string;
  readonly isVerbose?: boolean;
  readonly taskGraph?: { tasks: Record<string, { hash?: string }> };
  readonly projectsConfigurations?: { readonly projects: Readonly<Record<string, { readonly root: string }>> };
}

export interface SmooExecutorResult {
  readonly success: boolean;
}

const EXECUTOR_NAME_SET: ReadonlySet<string> = new Set(SMOO_EXECUTOR_NAMES);

const validateAllVerdictsOptions = typia.createValidate<AllVerdictsOptions>();
const validateBoundedExecOptions = typia.createValidate<BoundedExecOptions>();
const validateCargoZigbuildOptions = typia.createValidate<CargoZigbuildOptions>();
const validateDevenvToolOptions = typia.createValidate<DevenvToolOptions>();
const validateScriptcNativeOptions = typia.createValidate<ScriptcNativeOptions>();
const validateShardTimingsOptions = typia.createValidate<ShardTimingsOptions>();
const validateTypeScriptEmitOptions = typia.createValidate<TypeScriptEmitOptions>();
const validateWranglerDeployOptions = typia.createValidate<WranglerDeployOptions>();

export function isSmooExecutorName(name: string): name is SmooExecutorName {
  return EXECUTOR_NAME_SET.has(name);
}

/**
 * Resolve a `@smoothbricks/nx-plugin:<name>` executor string to its short executor name,
 * or `null` when `executorSpec` does not target this package's built-in executors.
 */
export function parseSmooExecutorSpec(executorSpec: string): SmooExecutorName | null {
  const prefix = '@smoothbricks/nx-plugin:';
  if (!executorSpec.startsWith(prefix)) return null;
  const shortName = executorSpec.slice(prefix.length);
  return isSmooExecutorName(shortName) ? shortName : null;
}

function failInvalidOptions(
  name: SmooExecutorName,
  errors: readonly { readonly path: string; readonly expected: string }[],
): Promise<SmooExecutorResult> {
  const summary = errors
    .slice(0, 4)
    .map((e) => `${e.path}: expected ${e.expected}`)
    .join('; ');
  console.error(`@smoothbricks/nx-plugin:${name}: invalid executor options (${summary})`);
  return Promise.resolve({ success: false });
}

/**
 * Run a built-in `@smoothbricks/nx-plugin` executor directly by name with Typia-validated
 * options and an Nx-compatible task context, avoiding `executors.json` path indirection.
 */
export function runSmooExecutor(
  name: SmooExecutorName,
  options: unknown,
  context: SmooExecutorContext,
): Promise<SmooExecutorResult> {
  switch (name) {
    case 'all-verdicts': {
      const checked = validateAllVerdictsOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return allVerdictsExecutor(checked.data, { root: context.root });
    }
    case 'bounded-exec': {
      const checked = validateBoundedExecOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      const taskCtx: NxTaskContext = {
        root: context.root,
        ...(context.projectName !== undefined ? { projectName: context.projectName } : {}),
        ...(context.targetName !== undefined ? { targetName: context.targetName } : {}),
        ...(context.configurationName !== undefined ? { configurationName: context.configurationName } : {}),
        ...(context.taskGraph !== undefined ? { taskGraph: context.taskGraph } : {}),
      };
      return boundedExecExecutor(checked.data, taskCtx);
    }
    case 'cargo-zigbuild': {
      const checked = validateCargoZigbuildOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return cargoZigbuildExecutor(checked.data, { root: context.root });
    }
    case 'devenv-tool': {
      const checked = validateDevenvToolOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return devenvToolExecutor(checked.data, { root: context.root });
    }
    case 'scriptc-native': {
      const checked = validateScriptcNativeOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return scriptcNativeExecutor(checked.data, { root: context.root });
    }
    case 'shard-timings': {
      const checked = validateShardTimingsOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return shardTimingsExecutor(checked.data, {
        root: context.root,
        ...(context.projectName !== undefined ? { projectName: context.projectName } : {}),
      });
    }
    case 'typescript-emit': {
      const checked = validateTypeScriptEmitOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return typescriptEmitExecutor(checked.data, { root: context.root });
    }
    case 'wrangler-deploy': {
      const checked = validateWranglerDeployOptions(options);
      if (!checked.success) return failInvalidOptions(name, checked.errors);
      return wranglerDeployExecutor(checked.data, {
        root: context.root,
        ...(context.projectName !== undefined ? { projectName: context.projectName } : {}),
        projectsConfigurations: context.projectsConfigurations ?? { projects: {} },
      });
    }
  }
}
