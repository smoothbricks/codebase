/**
 * Physical CPU core detection excluding SMT hyperthreads, clamped to `os.availableParallelism()`:
 * re-exported from `@smoothbricks/exec-schedule/host-cores`.
 */
export {
  parseLinuxPhysicalCores,
  type PhysicalCoresOptions,
  physicalCores,
  readLinuxSysfsPhysicalCores,
} from '@smoothbricks/exec-schedule/host-cores';
