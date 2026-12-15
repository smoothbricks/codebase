/**
 * A run again after the kernel killed the command for memory (specs/cowshed/05_gateway.md, "Host scheduling"):
 * re-exported from `@smoothbricks/exec-schedule/memory-retry` (backed by the output-neutral `pool-kernel`).
 */
export {
  type Ending,
  killedFromOutside,
  type RunOutcome,
  runUntilNotKilledForMemory,
} from '@smoothbricks/exec-schedule/memory-retry';
