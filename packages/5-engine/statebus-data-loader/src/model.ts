import type { Acyclic, CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import type { StateInterest } from '@smoothbricks/statebus-core';
import type { LoadFingerprint, LoadRequestId } from './identifiers.js';

export interface Loaded<T> {
  readonly value: T;
  readonly receivedAt: number;
}

export interface LoadRequest extends Acyclic {
  readonly interest: StateInterest;
  readonly requestId: LoadRequestId;
  readonly fingerprint: LoadFingerprint;
  readonly at: number;
  readonly reason: 'interest' | 'refresh' | 'retry';
  readonly policy: 'drop-duplicate' | 'latest-wins';
}

export interface ByteSample extends Acyclic {
  readonly direction: 'upload' | 'download';
  readonly transferred: number;
  readonly total?: number;
}

export interface ByteCount extends Acyclic {
  readonly transferred: number;
  readonly total?: number;
}

export interface LoadProgress extends Acyclic {
  readonly attempt: number;
  readonly upload?: ByteCount;
  readonly download?: ByteCount;
}

export type LoadState<T, Failure> =
  | NotRequestedLoadState
  | {
      readonly kind: 'loading';
      readonly request: LoadRequest;
      readonly previous?: Loaded<T>;
      readonly progress: LoadProgress;
    }
  | { readonly kind: 'ready'; readonly request: LoadRequest; readonly data: Loaded<T> }
  | { readonly kind: 'failed'; readonly request: LoadRequest; readonly error: Failure; readonly previous?: Loaded<T> }
  | { readonly kind: 'cancelled'; readonly request: LoadRequest; readonly previous?: Loaded<T> };

export type LoaderEvent<T, Failure> =
  | LoadRequestedEvent
  | LoadAttemptStartedEvent
  | LoadProgressedEvent
  | { readonly type: 'loadSucceeded'; readonly request: LoadRequest; readonly value: T; readonly at: number }
  | { readonly type: 'loadFailed'; readonly request: LoadRequest; readonly error: Failure }
  | LoadCancelledEvent;

export interface LoadRequestedEvent extends Acyclic {
  readonly type: 'loadRequested';
  readonly request: LoadRequest;
}
export interface LoadAttemptStartedEvent extends Acyclic {
  readonly type: 'loadAttemptStarted';
  readonly request: LoadRequest;
  readonly attempt: number;
}
export interface LoadProgressedEvent extends Acyclic {
  readonly type: 'loadProgressed';
  readonly request: LoadRequest;
  readonly attempt: number;
  readonly sample: ByteSample;
  readonly at: number;
}
export interface LoadCancelledEvent extends Acyclic {
  readonly type: 'loadCancelled';
  readonly request: LoadRequest;
  readonly reason: 'unobserved' | 'superseded' | 'cancelled';
}

export interface NotRequestedLoadState extends Acyclic {
  readonly kind: 'not-requested';
}
const NOT_REQUESTED: NotRequestedLoadState = Object.freeze({ kind: 'not-requested' } as const);
/** @checkfree */
export function initialLoadState<T, Failure>(): NoThrow<CheckFree<Steady<LoadState<T, Failure>>>> {
  return NOT_REQUESTED;
}

/** @checkfree */
export function previousData<T, Failure>(state: LoadState<T, Failure>): CheckFree<Steady<Loaded<T> | undefined>> {
  if (state.kind === 'not-requested') return undefined;
  return state.kind === 'ready' ? state.data : state.previous;
}

/** @checkfree */
export function admitLoadRequest<T, Failure>(
  state: LoadState<T, Failure>,
  request: LoadRequest,
): CheckFree<Steady<'accepted' | 'duplicate' | 'request-id-conflict' | 'different-resource'>> {
  if (state.kind !== 'not-requested' && !sameResource(state.request, request)) return 'different-resource';
  if (state.kind !== 'not-requested' && state.request.requestId === request.requestId) {
    return state.request.fingerprint === request.fingerprint ? 'duplicate' : 'request-id-conflict';
  }
  if (
    state.kind === 'loading' &&
    request.policy === 'drop-duplicate' &&
    state.request.fingerprint === request.fingerprint
  )
    return 'duplicate';
  return 'accepted';
}

/** @checkfree */
function sameResource(left: LoadRequest, right: LoadRequest): NoThrow<CheckFree<Steady<boolean>>> {
  return left.interest.key === right.interest.key && left.interest.id === right.interest.id;
}

/** @checkfree */
export function sameLoadRequest(left: LoadRequest, right: LoadRequest): NoThrow<CheckFree<Steady<boolean>>> {
  return sameResource(left, right) && left.requestId === right.requestId && left.fingerprint === right.fingerprint;
}

/** @checkfree */
export function isLoadAccepted<T, Failure>(
  state: LoadState<T, Failure>,
  request: LoadRequest,
): NoThrow<CheckFree<Steady<boolean>>> {
  return state.kind === 'loading' && sameLoadRequest(state.request, request);
}

/** Unknown or incomparable totals remain unknown, never a guessed percentage. */
/** @checkfree */
export function comparableByteTotal(
  transferred: number,
  total: number | undefined,
): CheckFree<Steady<number | undefined>> {
  return total !== undefined && Number.isSafeInteger(total) && total >= transferred ? total : undefined;
}

/** Progress is monotone within one attempt/direction; a retry starts a new byte count. */
/** @checkfree */
export function reduceByteProgress(
  progress: LoadProgress,
  attempt: number,
  sample: ByteSample,
): NoThrow<CheckFree<LoadProgress>> {
  if (!Number.isSafeInteger(attempt) || attempt < 1 || attempt < progress.attempt) return progress;
  if (!Number.isSafeInteger(sample.transferred) || sample.transferred < 0) return progress;
  const sameAttempt = attempt === progress.attempt;
  const previous = sameAttempt ? progress[sample.direction] : undefined;
  if (previous && sample.transferred < previous.transferred) return progress;
  const total =
    sample.total !== undefined && Number.isSafeInteger(sample.total) && sample.total >= sample.transferred
      ? sample.total
      : undefined;
  if (previous && previous.transferred === sample.transferred && previous.total === total) return progress;
  const bytes: ByteCount = { transferred: sample.transferred, total };
  // Fixed field order and shape; no transient base object or dynamically shaped spread.
  return {
    attempt,
    upload: sample.direction === 'upload' ? bytes : sameAttempt ? progress.upload : undefined,
    download: sample.direction === 'download' ? bytes : sameAttempt ? progress.download : undefined,
  };
}

/** Reduce a single address only. A composed reducer selects the exact entry from event.request.interest. */
/** @checkfree */
export function reduceLoadState<T, Failure>(
  state: LoadState<T, Failure>,
  event: LoaderEvent<T, Failure>,
): CheckFree<LoadState<T, Failure>> {
  if (event.type === 'loadRequested') {
    if (admitLoadRequest(state, event.request) !== 'accepted') return state;
    return { kind: 'loading', request: event.request, previous: previousData(state), progress: { attempt: 0 } };
  }
  if (state.kind !== 'loading' || !isLoadAccepted(state, event.request)) return state;
  switch (event.type) {
    case 'loadAttemptStarted':
      if (!Number.isSafeInteger(event.attempt) || event.attempt <= state.progress.attempt) return state;
      return { ...state, progress: { attempt: event.attempt } };
    case 'loadProgressed': {
      const progress = reduceByteProgress(state.progress, event.attempt, event.sample);
      return progress === state.progress ? state : { ...state, progress };
    }
    case 'loadSucceeded':
      return { kind: 'ready', request: state.request, data: { value: event.value, receivedAt: event.at } };
    case 'loadFailed':
      return { kind: 'failed', request: state.request, error: event.error, previous: state.previous };
    case 'loadCancelled':
    default:
      return { kind: 'cancelled', request: state.request, previous: state.previous };
  }
}

/** All inputs, including time, are supplied by the provider; QueryClient is not a state authority. */
/** @checkfree */
export function needsLoad<T, Failure>(input: {
  readonly state: LoadState<T, Failure>;
  readonly subscribers: number;
  readonly previousSubscribers: number;
  readonly now: number;
  readonly staleAfterMs: number;
}): CheckFree<Steady<boolean>> {
  if (input.subscribers <= 0 || input.previousSubscribers > 0 || input.state.kind === 'loading') return false;
  const value = previousData(input.state);
  return input.state.kind !== 'ready' || value === undefined || input.now - value.receivedAt >= input.staleAfterMs;
}
