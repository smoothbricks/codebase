/**
 * Which of a run's bounds is armed, and when each expires: re-exported from `@smoothbricks/exec-schedule/bounds`
 * (backed by the keyed Bend2-proven `sizing-kernel`).
 */
export {
  type AdmissionWait,
  type AdmissionWaitEvent,
  admissionWaitMs,
  type BoundEvent,
  type BoundKind,
  type BoundLimits,
  type Bounds,
  DEFAULT_CPU_ACTIVE_MULTIPLIER,
  earliestBound,
  effectiveCpuActiveMs,
  NO_ADMISSION_WAIT,
  stepAdmissionWait,
  stepBounds,
  UNARMED,
} from '@smoothbricks/exec-schedule/bounds';
