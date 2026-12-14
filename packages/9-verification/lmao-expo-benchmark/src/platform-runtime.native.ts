import { createTraceRoot } from '@smoothbricks/lmao/es';
import type { ScenarioRuntime } from '@smoothbricks/lmao/testing/plugin-scenario/scenario';
import { createJsScenarioRuntime } from '@smoothbricks/lmao/testing/plugin-scenario/scenario';
import type { SuperblockBenchmarkResult } from './superblock-benchmark';

export function createPlatformRuntime(): ScenarioRuntime {
  return createJsScenarioRuntime(createTraceRoot);
}

export function runPlatformSuperblockBenchmark(_runtime: ScenarioRuntime): SuperblockBenchmarkResult | undefined {
  return undefined;
}
