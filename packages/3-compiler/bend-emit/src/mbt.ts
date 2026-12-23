// Model-based state-machine testing barrel (`./mbt/*`).

export { exploreMachine, simplePaths, transitionCoveragePaths, transitionEdgeKey } from './mbt/explore-and-paths.js';
export type {
  CannotDrive,
  DrivenPath,
  ExcludedTransition,
  Machine,
  MachineBinding,
  MachinePath,
  MbtFailure,
  MbtResult,
  ModelGraph,
  ModelTransition,
  PathStep,
  StateBudget,
  TransitionKey,
  WalkOptions,
} from './mbt/types.js';
export { walkMachine } from './mbt/walk-machine.js';
