// Dense-integer-indexed BFS reachability, parent-tree transition-coverage generator,
// and zero-Set-clone backtracking simple-paths generator.

import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';
import type { Machine, MachinePath, ModelGraph, ModelTransition, PathStep, TransitionKey } from './types.js';

const DEFAULT_MAX_PATHS = 10_000;

export interface IndexedPathStep<S, I> extends PathStep<S, I>, Acyclic {
  readonly from: S;
  readonly edgeId: number;
  readonly keyObj: TransitionKey;
}

export interface IndexedGraphTopology extends Acyclic {
  readonly stateCount: number;
  readonly stateKeys: readonly string[];
  readonly stateIdByKey: ReadonlyMap<string, number>;
  readonly edgeFromId: Int32Array;
  readonly edgeToId: Int32Array;
  readonly edgeKeys: readonly TransitionKey[];
  readonly outgoingEdges: readonly (readonly number[])[];
  readonly edgeByStateAndInput: ReadonlyMap<string, ReadonlyMap<string, number>>;
  readonly unhandledTotal: number;
}

export interface IndexedGraphMeta<S, I> extends IndexedGraphTopology {
  readonly edgeSteps: readonly IndexedPathStep<S, I>[];
}

export interface IndexedPathsBundle<S, I> extends Acyclic {
  readonly paths: readonly MachinePath<S, I>[];
  readonly indexedSteps: readonly (readonly IndexedPathStep<S, I>[])[];
  readonly exhausted?: boolean;
  readonly maxPaths?: number;
}

const TOPOLOGY_CACHE = new WeakMap<object, IndexedGraphTopology>();

/** @checkfree */
export function transitionEdgeKey(stateKey: string, inputKey: string): CheckFree<NoThrow<string>> {
  return JSON.stringify([stateKey, inputKey]);
}

function registerEdgeLookup(
  byState: Map<string, Map<string, number>>,
  stateKey: string,
  inputKey: string,
  edgeId: number,
): void {
  let inner = byState.get(stateKey);
  if (inner === undefined) {
    inner = new Map();
    byState.set(stateKey, inner);
  }
  inner.set(inputKey, edgeId);
}

function buildStepsFromTopology<S, I>(
  graph: ModelGraph<S, I>,
  topo: IndexedGraphTopology,
): readonly IndexedPathStep<S, I>[] {
  const edgeCount = graph.transitions.length;
  const edgeSteps: IndexedPathStep<S, I>[] = [];
  for (let e = 0; e < edgeCount; e++) {
    const t = graph.transitions[e];
    if (t === undefined) continue;
    const keyObj = topo.edgeKeys[e] ?? { state: t.fromKey, input: t.inputKey };
    edgeSteps.push({
      from: t.from,
      fromKey: t.fromKey,
      input: t.input,
      inputKey: t.inputKey,
      expected: t.to,
      expectedKey: t.toKey,
      unhandled: t.unhandled,
      edgeId: e,
      keyObj,
    });
  }
  return edgeSteps;
}

function buildIndexedGraphMeta<S, I>(graph: ModelGraph<S, I>): IndexedGraphMeta<S, I> {
  const cachedTopo = TOPOLOGY_CACHE.get(graph);
  if (cachedTopo !== undefined) {
    return {
      ...cachedTopo,
      edgeSteps: buildStepsFromTopology(graph, cachedTopo),
    };
  }
  const stateKeys: string[] = [];
  const stateIdByKey = new Map<string, number>();
  for (const key of graph.states.keys()) {
    stateIdByKey.set(key, stateKeys.length);
    stateKeys.push(key);
  }
  const stateCount = stateKeys.length;
  const edgeCount = graph.transitions.length;
  const edgeFromId = new Int32Array(edgeCount);
  const edgeToId = new Int32Array(edgeCount);
  const edgeSteps: IndexedPathStep<S, I>[] = [];
  const edgeKeys: TransitionKey[] = [];
  const outgoingEdges: number[][] = Array.from({ length: stateCount }, () => []);
  const edgeByStateAndInput = new Map<string, Map<string, number>>();
  let unhandledTotal = 0;

  for (let e = 0; e < edgeCount; e++) {
    const t = graph.transitions[e];
    if (t === undefined) continue;
    const fId = stateIdByKey.get(t.fromKey) ?? -1;
    const tId = stateIdByKey.get(t.toKey) ?? -1;
    edgeFromId[e] = fId;
    edgeToId[e] = tId;
    if (t.unhandled) unhandledTotal++;
    const keyObj: TransitionKey = { state: t.fromKey, input: t.inputKey };
    edgeKeys.push(keyObj);
    edgeSteps.push({
      from: t.from,
      fromKey: t.fromKey,
      input: t.input,
      inputKey: t.inputKey,
      expected: t.to,
      expectedKey: t.toKey,
      unhandled: t.unhandled,
      edgeId: e,
      keyObj,
    });
    registerEdgeLookup(edgeByStateAndInput, t.fromKey, t.inputKey, e);
    if (fId >= 0 && tId >= 0 && fId !== tId) {
      outgoingEdges[fId]?.push(e);
    }
  }

  const topo: IndexedGraphTopology = {
    stateCount,
    stateKeys,
    stateIdByKey,
    edgeFromId,
    edgeToId,
    edgeKeys,
    outgoingEdges,
    edgeByStateAndInput,
    unhandledTotal,
  };
  TOPOLOGY_CACHE.set(graph, topo);
  return { ...topo, edgeSteps };
}

/** @checkfree */
export function exploreMachineWithMeta<S, I>(
  machine: Machine<S, I>,
  maxStates: number,
): { readonly graph: ModelGraph<S, I>; readonly meta: IndexedGraphMeta<S, I> } {
  if (!Number.isInteger(maxStates) || maxStates < 1) {
    throw new RangeError(`maxStates must be a positive integer, got ${String(maxStates)}`);
  }

  const seenInputKeys = new Set<string>();
  const duplicateInputKeys: string[] = [];
  const uniqueInputs: { readonly input: I; readonly key: string }[] = [];
  for (const input of machine.inputs()) {
    const key = machine.showInput(input);
    if (seenInputKeys.has(key)) {
      duplicateInputKeys.push(key);
      continue;
    }
    seenInputKeys.add(key);
    uniqueInputs.push({ input, key });
  }

  const init = machine.init();
  const initKey = machine.showState(init);
  const states = new Map<string, S>([[initKey, init]]);
  const stateKeys: string[] = [initKey];
  const stateValues: S[] = [init];
  const stateIdByKey = new Map<string, number>([[initKey, 0]]);
  const outgoingEdges: number[][] = [[]];
  const edgeByStateAndInput = new Map<string, Map<string, number>>();
  const transitions: ModelTransition<S, I>[] = [];
  const edgeSteps: IndexedPathStep<S, I>[] = [];
  const edgeKeys: TransitionKey[] = [];
  const rawFromIds: number[] = [];
  const rawToIds: number[] = [];
  const frontier = new Set<string>();
  const isHandledFn = machine.isHandledSelfLoop;
  let unhandledTotal = 0;

  for (let fromId = 0; fromId < stateKeys.length; fromId++) {
    const fromKey = stateKeys[fromId];
    const from = stateValues[fromId];
    if (fromKey === undefined || from === undefined) continue;
    const fromMap = new Map<string, number>();
    edgeByStateAndInput.set(fromKey, fromMap);
    const outList = outgoingEdges[fromId];

    for (let u = 0; u < uniqueInputs.length; u++) {
      const ui = uniqueInputs[u];
      if (ui === undefined) continue;
      const { input, key: inputKey } = ui;
      const to = machine.step(from, input);
      let toKey: string;
      let isSelfLoop: boolean;
      if (to === from) {
        toKey = fromKey;
        isSelfLoop = true;
      } else {
        toKey = machine.showState(to);
        isSelfLoop = toKey === fromKey;
      }
      const handledSelfLoop = isSelfLoop && (isHandledFn !== undefined ? isHandledFn(from, input) : false);
      const unhandled = isSelfLoop && !handledSelfLoop;
      if (unhandled) unhandledTotal++;

      let toId = isSelfLoop ? fromId : (stateIdByKey.get(toKey) ?? -1);
      if (toId < 0) {
        if (stateKeys.length < maxStates) {
          toId = stateKeys.length;
          states.set(toKey, to);
          stateIdByKey.set(toKey, toId);
          stateKeys.push(toKey);
          stateValues.push(to);
          outgoingEdges.push([]);
        } else {
          frontier.add(toKey);
        }
      }

      const edgeId = transitions.length;
      transitions.push({ from, fromKey, input, inputKey, to, toKey, unhandled });
      const keyObj: TransitionKey = { state: fromKey, input: inputKey };
      edgeKeys.push(keyObj);
      edgeSteps.push({
        from,
        fromKey,
        input,
        inputKey,
        expected: to,
        expectedKey: toKey,
        unhandled,
        edgeId,
        keyObj,
      });
      rawFromIds.push(fromId);
      rawToIds.push(toId);
      fromMap.set(inputKey, edgeId);
      if (toId >= 0 && toId !== fromId) {
        outList?.push(edgeId);
      }
    }
  }

  const graph: ModelGraph<S, I> = {
    init,
    initKey,
    states,
    transitions,
    budget: {
      maxStates,
      exploredStates: states.size,
      exhausted: frontier.size > 0,
      unexploredFrontier: frontier.size,
    },
    duplicateInputKeys,
  };

  const topo: IndexedGraphTopology = {
    stateCount: stateKeys.length,
    stateKeys,
    stateIdByKey,
    edgeFromId: Int32Array.from(rawFromIds),
    edgeToId: Int32Array.from(rawToIds),
    edgeKeys,
    outgoingEdges,
    edgeByStateAndInput,
    unhandledTotal,
  };
  TOPOLOGY_CACHE.set(graph, topo);
  return { graph, meta: { ...topo, edgeSteps } };
}

/** Pure BFS reachability up to maxStates. General over any Machine<S, I>. */
/** @checkfree */
export function exploreMachine<S, I>(machine: Machine<S, I>, maxStates: number): ModelGraph<S, I> {
  return exploreMachineWithMeta(machine, maxStates).graph;
}

/** @checkfree */
export function transitionCoverageIndexed<S, I>(
  graph: ModelGraph<S, I>,
  meta: IndexedGraphMeta<S, I>,
  excludedBitmap: Uint8Array | null,
): IndexedPathsBundle<S, I> {
  const V = meta.stateCount;
  const initId = meta.stateIdByKey.get(graph.initKey) ?? 0;
  const reached = new Uint8Array(V);
  const parentState = new Int32Array(V).fill(-1);
  const parentEdge = new Int32Array(V).fill(-1);
  const bfsQueue = new Int32Array(V);
  let reachedCount = 0;

  if (V > 0 && initId >= 0 && initId < V) {
    reached[initId] = 1;
    reachedCount = 1;
  }

  const runBfs = (allowExcluded: boolean): void => {
    let qLen = 0;
    for (let s = 0; s < V; s++) {
      if (reached[s] !== 0) {
        bfsQueue[qLen] = s;
        qLen++;
      }
    }
    for (let head = 0; head < qLen; head++) {
      const sId = bfsQueue[head] ?? 0;
      const out = meta.outgoingEdges[sId];
      if (out === undefined) continue;
      for (let i = 0; i < out.length; i++) {
        const eId = out[i] ?? -1;
        if (eId < 0) continue;
        if (!allowExcluded && excludedBitmap !== null && excludedBitmap[eId] !== 0) continue;
        const toId = meta.edgeToId[eId] ?? -1;
        if (toId < 0 || reached[toId] !== 0) continue;
        reached[toId] = 1;
        reachedCount++;
        parentState[toId] = sId;
        parentEdge[toId] = eId;
        bfsQueue[qLen] = toId;
        qLen++;
      }
    }
  };

  runBfs(false);
  if (excludedBitmap !== null && reachedCount < V) {
    runBfs(true);
  }

  const prefixByState: (IndexedPathStep<S, I>[] | undefined)[] = Array.from({ length: V }, () => undefined);
  const getPrefix = (sId: number): IndexedPathStep<S, I>[] | undefined => {
    if (sId < 0 || reached[sId] === 0) return undefined;
    const existing = prefixByState[sId];
    if (existing !== undefined) return existing;
    const revEdges: IndexedPathStep<S, I>[] = [];
    let cur = sId;
    while (cur !== initId) {
      const pEdge = parentEdge[cur] ?? -1;
      const step = meta.edgeSteps[pEdge];
      if (pEdge < 0 || step === undefined) break;
      revEdges.push(step);
      cur = parentState[cur] ?? initId;
    }
    revEdges.reverse();
    prefixByState[sId] = revEdges;
    return revEdges;
  };

  const paths: MachinePath<S, I>[] = [];
  const indexedSteps: IndexedPathStep<S, I>[][] = [];
  const T = graph.transitions.length;
  for (let e = 0; e < T; e++) {
    if (excludedBitmap !== null && excludedBitmap[e] !== 0) continue;
    const fromId = meta.edgeFromId[e] ?? -1;
    const prefix = getPrefix(fromId);
    const step = meta.edgeSteps[e];
    const tr = graph.transitions[e];
    if (prefix === undefined || step === undefined || tr === undefined) continue;
    const fullSteps = prefix.length === 0 ? [step] : [...prefix, step];
    indexedSteps.push(fullSteps);
    paths.push({
      initKey: graph.initKey,
      steps: fullSteps,
      targetKey: tr.toKey,
    });
  }

  if (paths.length === 0) {
    const empty: IndexedPathStep<S, I>[] = [];
    indexedSteps.push(empty);
    paths.push({ initKey: graph.initKey, steps: empty, targetKey: graph.initKey });
  }
  return { paths, indexedSteps };
}

/** @checkfree */
export function transitionCoveragePaths<S, I>(
  graph: ModelGraph<S, I>,
  excludedKeys?: ReadonlySet<string>,
): readonly MachinePath<S, I>[] {
  const meta = buildIndexedGraphMeta(graph);
  let excludedBitmap: Uint8Array | null = null;
  if (excludedKeys !== undefined && excludedKeys.size > 0) {
    excludedBitmap = new Uint8Array(graph.transitions.length);
    for (let e = 0; e < graph.transitions.length; e++) {
      const t = graph.transitions[e];
      if (t !== undefined && excludedKeys.has(transitionEdgeKey(t.fromKey, t.inputKey))) {
        excludedBitmap[e] = 1;
      }
    }
  }
  return transitionCoverageIndexed(graph, meta, excludedBitmap).paths;
}

/** @checkfree */
export function simplePathsIndexed<S, I>(
  graph: ModelGraph<S, I>,
  meta: IndexedGraphMeta<S, I>,
  options: { readonly maxDepth: number; readonly maxPaths?: number },
): IndexedPathsBundle<S, I> & { readonly exhausted: boolean; readonly maxPaths: number } {
  const { maxDepth } = options;
  const maxPaths = options.maxPaths ?? DEFAULT_MAX_PATHS;
  if (!Number.isInteger(maxDepth) || maxDepth < 0) {
    throw new RangeError(`maxDepth must be a non-negative integer, got ${String(maxDepth)}`);
  }
  if (!Number.isInteger(maxPaths) || maxPaths < 1) {
    throw new RangeError(`maxPaths must be a positive integer, got ${String(maxPaths)}`);
  }

  const V = meta.stateCount;
  const initId = meta.stateIdByKey.get(graph.initKey) ?? 0;
  const visited = new Uint8Array(V);
  if (V > 0 && initId >= 0 && initId < V) visited[initId] = 1;

  const paths: MachinePath<S, I>[] = [];
  const indexedSteps: IndexedPathStep<S, I>[][] = [];
  const stepStack: IndexedPathStep<S, I>[] = [];
  let exhausted = false;

  const visit = (sId: number): void => {
    if (stepStack.length >= maxDepth) return;
    const out = meta.outgoingEdges[sId];
    if (out === undefined) return;
    for (let i = 0; i < out.length; i++) {
      const eId = out[i] ?? -1;
      if (eId < 0) continue;
      const toId = meta.edgeToId[eId] ?? -1;
      if (toId < 0 || visited[toId] !== 0) continue;
      if (paths.length >= maxPaths) {
        exhausted = true;
        return;
      }
      const step = meta.edgeSteps[eId];
      if (step === undefined) continue;
      stepStack.push(step);
      const snapshot = stepStack.slice();
      indexedSteps.push(snapshot);
      paths.push({ initKey: graph.initKey, steps: snapshot, targetKey: step.expectedKey });
      visited[toId] = 1;
      visit(toId);
      visited[toId] = 0;
      stepStack.pop();
      if (exhausted) return;
    }
  };

  if (maxDepth > 0 && V > 0 && initId >= 0 && initId < V) {
    visit(initId);
  }

  if (paths.length === 0) {
    const empty: IndexedPathStep<S, I>[] = [];
    indexedSteps.push(empty);
    paths.push({ initKey: graph.initKey, steps: empty, targetKey: graph.initKey });
  }
  return { paths, indexedSteps, exhausted, maxPaths };
}

/** @checkfree */
export function simplePaths<S, I>(
  graph: ModelGraph<S, I>,
  options: { readonly maxDepth: number; readonly maxPaths?: number },
): { readonly paths: readonly MachinePath<S, I>[]; readonly exhausted: boolean; readonly maxPaths: number } {
  const meta = buildIndexedGraphMeta(graph);
  const res = simplePathsIndexed(graph, meta, options);
  return { paths: res.paths, exhausted: res.exhausted, maxPaths: res.maxPaths };
}
