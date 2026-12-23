import type { Acyclic } from '@smoothbricks/aspects';
// Public types and interfaces for `@smoothbricks/bend-emit/mbt` model-based state-machine verification.

export type CannotDrive = 'cannot-drive';

export interface Machine<S, I> {
  readonly name: string;
  init(): S;
  step(state: S, input: I): S;
  inputs(): readonly I[];
  showState(state: S): string;
  showInput(input: I): string;
  /** Optional model predicate declaring self-loops that are genuinely handled transitions (not unhandled). */
  readonly isHandledSelfLoop?: (state: S, input: I) => boolean;
}

export interface ExcludedTransition extends Acyclic {
  readonly state: string;
  readonly input: string;
  readonly why: string;
}

export interface MachineBinding<S, I, Impl> {
  create(): Impl;
  apply(impl: Impl, input: I): Impl | CannotDrive;
  project(impl: Impl): S;
  readonly excluded?: readonly ExcludedTransition[];
}

export interface TransitionKey extends Acyclic {
  readonly state: string;
  readonly input: string;
}

export interface ModelTransition<S, I> {
  readonly from: S;
  readonly fromKey: string;
  readonly input: I;
  readonly inputKey: string;
  readonly to: S;
  readonly toKey: string;
  /** True iff toKey === fromKey and not declared handled by machine.isHandledSelfLoop. */
  readonly unhandled: boolean;
}

export interface PathStep<S, I> {
  readonly fromKey: string;
  readonly input: I;
  readonly inputKey: string;
  readonly expected: S;
  readonly expectedKey: string;
  readonly unhandled: boolean;
}

export interface MachinePath<S, I> {
  readonly initKey: string;
  readonly steps: readonly PathStep<S, I>[];
  readonly targetKey: string;
}

export interface StateBudget extends Acyclic {
  readonly maxStates: number;
  readonly exploredStates: number;
  readonly exhausted: boolean;
  readonly unexploredFrontier: number;
}

export interface ModelGraph<S, I> {
  readonly init: S;
  readonly initKey: string;
  readonly states: ReadonlyMap<string, S>;
  readonly transitions: readonly ModelTransition<S, I>[];
  readonly budget: StateBudget;
  readonly duplicateInputKeys: readonly string[];
}

export interface DrivenPath extends Acyclic {
  readonly steps: readonly TransitionKey[];
  readonly targetKey: string;
  readonly ok: boolean;
}

export type MbtFailure =
  | { readonly kind: 'init-mismatch'; readonly expectedKey: string; readonly actualKey: string }
  | {
      readonly kind: 'state-mismatch';
      readonly path: readonly TransitionKey[];
      readonly stepIndex: number;
      readonly state: string;
      readonly input: string;
      readonly expectedKey: string;
      readonly actualKey: string;
    }
  | {
      readonly kind: 'unhandled-changed-state';
      readonly path: readonly TransitionKey[];
      readonly stepIndex: number;
      readonly state: string;
      readonly input: string;
      readonly actualKey: string;
    }
  | {
      readonly kind: 'uncovered-transition';
      readonly state: string;
      readonly input: string;
      readonly reason: 'cannot-drive' | 'not-reached';
      readonly path?: readonly TransitionKey[];
    }
  | {
      readonly kind: 'invalid-exclusion';
      readonly state: string;
      readonly input: string;
      readonly why: string;
      readonly reason: 'unknown-transition' | 'duplicate-exclusion' | 'empty-why';
    }
  | {
      readonly kind: 'state-budget-exhausted';
      readonly maxStates: number;
      readonly exploredStates: number;
      readonly unexploredFrontier: number;
    }
  | { readonly kind: 'path-budget-exhausted'; readonly maxPaths: number; readonly generatedPaths: number }
  | {
      readonly kind: 'coverage-incomplete';
      readonly covered: number;
      readonly required: number;
      readonly total: number;
      readonly excluded: number;
    }
  | { readonly kind: 'duplicate-input-key'; readonly inputKey: string };

export interface MbtResult {
  readonly ok: boolean;
  readonly generator: 'transition-coverage' | 'simple-paths';
  readonly paths: readonly DrivenPath[];
  readonly transitions: {
    readonly covered: number;
    readonly total: number;
    readonly uncovered: readonly TransitionKey[];
  };
  readonly excluded: readonly ExcludedTransition[];
  readonly unhandled: {
    readonly checked: number;
    readonly total: number;
    readonly failed: number;
  };
  readonly budget: StateBudget & {
    readonly maxPaths?: number;
    readonly pathsExhausted?: boolean;
  };
  readonly failures: readonly MbtFailure[];
}

export type WalkOptions =
  | {
      readonly generator: 'transition-coverage';
      readonly maxStates: number;
    }
  | {
      readonly generator: 'simple-paths';
      readonly maxDepth: number;
      readonly maxStates: number;
      readonly maxPaths?: number;
    };
