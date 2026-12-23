// Synchronous state-machine conformance walker using dense `edgeId` bitmaps
// (zero `JSON.stringify` edge keys and zero `Set<string>` hashing in the execution loop).

import {
  exploreMachineWithMeta,
  type IndexedPathsBundle,
  simplePathsIndexed,
  transitionCoverageIndexed,
} from './explore-and-paths.js';
import type {
  DrivenPath,
  ExcludedTransition,
  Machine,
  MachineBinding,
  MbtFailure,
  MbtResult,
  TransitionKey,
  WalkOptions,
} from './types.js';

/** @checkfree */
export function walkMachine<S, I, Impl>(
  machine: Machine<S, I>,
  binding: MachineBinding<S, I, Impl>,
  options: WalkOptions,
): MbtResult {
  const { graph, meta } = exploreMachineWithMeta(machine, options.maxStates);
  const total = graph.transitions.length;
  const failures: MbtFailure[] = [];

  for (const inputKey of graph.duplicateInputKeys) {
    failures.push({ kind: 'duplicate-input-key', inputKey });
  }
  if (graph.budget.exhausted) {
    failures.push({
      kind: 'state-budget-exhausted',
      maxStates: graph.budget.maxStates,
      exploredStates: graph.budget.exploredStates,
      unexploredFrontier: graph.budget.unexploredFrontier,
    });
  }

  let excludedBitmap: Uint8Array | null = null;
  let excludedCount = 0;
  const validExcluded: ExcludedTransition[] = [];
  if (binding.excluded !== undefined && binding.excluded.length > 0) {
    excludedBitmap = new Uint8Array(total);
    for (const ex of binding.excluded) {
      if (ex.why.trim().length === 0) {
        failures.push({
          kind: 'invalid-exclusion',
          state: ex.state,
          input: ex.input,
          why: ex.why,
          reason: 'empty-why',
        });
        continue;
      }
      const edgeId = meta.edgeByStateAndInput.get(ex.state)?.get(ex.input);
      if (edgeId === undefined) {
        failures.push({
          kind: 'invalid-exclusion',
          state: ex.state,
          input: ex.input,
          why: ex.why,
          reason: 'unknown-transition',
        });
        continue;
      }
      if (excludedBitmap[edgeId] !== 0) {
        failures.push({
          kind: 'invalid-exclusion',
          state: ex.state,
          input: ex.input,
          why: ex.why,
          reason: 'duplicate-exclusion',
        });
        continue;
      }
      excludedBitmap[edgeId] = 1;
      excludedCount++;
      validExcluded.push(ex);
    }
    if (excludedCount === 0) excludedBitmap = null;
  }

  let bundle: IndexedPathsBundle<S, I>;
  let maxPathsBudget: number | undefined;
  let pathsExhausted: boolean | undefined;

  if (options.generator === 'transition-coverage') {
    bundle = transitionCoverageIndexed(graph, meta, excludedBitmap);
  } else {
    const sp = simplePathsIndexed(graph, meta, {
      maxDepth: options.maxDepth,
      ...(options.maxPaths !== undefined ? { maxPaths: options.maxPaths } : {}),
    });
    bundle = sp;
    maxPathsBudget = sp.maxPaths;
    pathsExhausted = sp.exhausted;
    if (sp.exhausted) {
      failures.push({
        kind: 'path-budget-exhausted',
        maxPaths: sp.maxPaths,
        generatedPaths: sp.paths.length,
      });
    }
  }

  const coveredBitmap = new Uint8Array(total);
  const unhandledChecked = new Uint8Array(total);
  const unhandledFailed = new Uint8Array(total);
  let covered = 0;
  let unhandledCheckedCount = 0;
  let unhandledFailedCount = 0;
  const cannotDrivePaths = new Map<number, readonly TransitionKey[]>();
  const drivenPaths: DrivenPath[] = [];

  for (let pIdx = 0; pIdx < bundle.paths.length; pIdx++) {
    const p = bundle.paths[pIdx];
    const steps = bundle.indexedSteps[pIdx];
    if (p === undefined || steps === undefined) continue;

    const stepLen = steps.length;
    const stepKeys: TransitionKey[] = [];
    for (let k = 0; k < stepLen; k++) {
      const st = steps[k];
      if (st !== undefined) stepKeys.push(st.keyObj);
    }

    let impl = binding.create();
    const initProj = binding.project(impl);
    const initActual = initProj === graph.init ? graph.initKey : machine.showState(initProj);
    if (initActual !== p.initKey) {
      failures.push({ kind: 'init-mismatch', expectedKey: p.initKey, actualKey: initActual });
      drivenPaths.push({ steps: stepKeys, targetKey: p.targetKey, ok: false });
      continue;
    }

    let pathOk = true;
    for (let stepIndex = 0; stepIndex < stepLen; stepIndex++) {
      const step = steps[stepIndex];
      if (step === undefined) continue;
      const edgeId = step.edgeId;
      const isExcluded = excludedBitmap !== null && excludedBitmap[edgeId] !== 0;
      const nextImpl = binding.apply(impl, step.input);

      if (nextImpl === 'cannot-drive') {
        if (!isExcluded) {
          pathOk = false;
          if (!cannotDrivePaths.has(edgeId)) {
            cannotDrivePaths.set(edgeId, stepKeys.slice(0, stepIndex + 1));
          }
        }
        break;
      }

      const projected = binding.project(nextImpl);
      if (step.unhandled) {
        const actualKey = projected === step.from ? step.fromKey : machine.showState(projected);
        if (actualKey !== step.fromKey) {
          pathOk = false;
          if (unhandledFailed[edgeId] === 0) {
            unhandledFailed[edgeId] = 1;
            unhandledFailedCount++;
          }
          failures.push({
            kind: 'unhandled-changed-state',
            path: stepKeys.slice(0, stepIndex + 1),
            stepIndex,
            state: step.fromKey,
            input: step.inputKey,
            actualKey,
          });
          break;
        }
        if (unhandledChecked[edgeId] === 0) {
          unhandledChecked[edgeId] = 1;
          unhandledCheckedCount++;
        }
        if (!isExcluded && coveredBitmap[edgeId] === 0) {
          coveredBitmap[edgeId] = 1;
          covered++;
        }
      } else {
        const actualKey = projected === step.expected ? step.expectedKey : machine.showState(projected);
        if (actualKey !== step.expectedKey) {
          pathOk = false;
          failures.push({
            kind: 'state-mismatch',
            path: stepKeys.slice(0, stepIndex + 1),
            stepIndex,
            state: step.fromKey,
            input: step.inputKey,
            expectedKey: step.expectedKey,
            actualKey,
          });
          break;
        }
        if (!isExcluded && coveredBitmap[edgeId] === 0) {
          coveredBitmap[edgeId] = 1;
          covered++;
        }
      }

      impl = nextImpl;
    }

    drivenPaths.push({ steps: stepKeys, targetKey: p.targetKey, ok: pathOk });
  }

  const uncovered: TransitionKey[] = [];
  for (let e = 0; e < total; e++) {
    if (excludedBitmap !== null && excludedBitmap[e] !== 0) continue;
    if (coveredBitmap[e] === 0) {
      const keyObj = meta.edgeKeys[e];
      if (keyObj === undefined) continue;
      uncovered.push(keyObj);
      if (options.generator === 'transition-coverage') {
        const cdPath = cannotDrivePaths.get(e);
        failures.push({
          kind: 'uncovered-transition',
          state: keyObj.state,
          input: keyObj.input,
          reason: cdPath !== undefined ? 'cannot-drive' : 'not-reached',
          ...(cdPath !== undefined ? { path: cdPath } : {}),
        });
      }
    }
  }

  const required = total - excludedCount;
  if (options.generator === 'transition-coverage' && covered < required) {
    failures.push({
      kind: 'coverage-incomplete',
      covered,
      required,
      total,
      excluded: excludedCount,
    });
  }

  return {
    ok: failures.length === 0,
    generator: options.generator,
    paths: drivenPaths,
    transitions: {
      covered,
      total,
      uncovered,
    },
    excluded: validExcluded,
    unhandled: {
      checked: unhandledCheckedCount,
      total: meta.unhandledTotal,
      failed: unhandledFailedCount,
    },
    budget: {
      ...graph.budget,
      ...(maxPathsBudget !== undefined ? { maxPaths: maxPathsBudget } : {}),
      ...(pathsExhausted !== undefined ? { pathsExhausted } : {}),
    },
    failures,
  };
}
