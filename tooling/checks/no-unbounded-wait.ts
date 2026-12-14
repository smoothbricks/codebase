// Pure TypeScript Compiler API re-export of the unbounded-wait checker.
// Owned by packages/4-devtools/cli/src/lint/unbounded-wait.ts (zero ESLint dependency).
export {
  type Finding,
  lintUnboundedWaits,
  type WaitFinding,
  type WaitLintDiagnostic,
  walkWaits,
} from '../../packages/4-devtools/cli/src/lint/unbounded-wait.ts';
