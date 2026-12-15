/**
 * How a runner's parallelism is read from its command and sized to the tokens its CPU pool lends
 * (specs/cowshed/05_gateway.md, "Host scheduling", "Parallelism inside a job"): re-exported from
 * `@smoothbricks/exec-schedule/runner-sizing` (backed by the keyed `sizing-kernel`).
 */
export {
  type ConcurrencyCeilings,
  CPU_TOKENS_ENV,
  type Demand,
  GRANTED_CPUS_ENV,
  grantedSizing,
  invocationSpan,
  parseInheritedTokens,
  type ReservedDemand,
  runnerDemand,
  type RunnerKind,
  sizeRunner,
  sizeRunnerToGrant,
  type TestThreadCeilings,
  WANT_ENV,
  withInvocationFlag,
} from '@smoothbricks/exec-schedule/runner-sizing';
