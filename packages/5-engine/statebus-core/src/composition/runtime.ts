import type { Acyclic, CheckFree, Steady } from '@smoothbricks/aspects';
import { computed, react, type Signal, transaction } from '@tldraw/state';
import { DispatchQueue, type DispatchScheduler, microtaskScheduler } from '../dispatch.js';
import { StateInterestBatch, type StateInterestChange, StateInterestRegistry } from '../interest.js';
import {
  type DeclarationMetadata,
  type EncodedEvent,
  type KeyedHandle,
  type ReadableHandle,
  ReducerState,
  type StateDeclaration,
  type StateInterestHandle,
  type StateReader,
} from './handles.js';
import type { EventDeclaration, EventHandle, MountedLibrary, Publication } from './library.js';

export interface RuntimeOptions {
  readonly scheduler?: DispatchScheduler;
  readonly mode?: 'live' | 'replay';
  readonly onError?: (cause: unknown) => void;
}
export interface ExternalStore<T> {
  readonly getSnapshot: () => T;
  readonly subscribe: (listener: () => void) => () => void;
}
export interface WaveObserver {
  /** Only successful waves arrive here. Borrowed queue slots must not be retained. */
  committed(wave: number, events: readonly (Publication | InterestPublication | undefined)[], count: number): void;
}
interface InterestPublication extends Acyclic {
  readonly kind: 'interest';
  readonly changes: readonly StateInterestChange[];
}
export class StateBusComposition {
  readonly metadata: readonly DeclarationMetadata[];
  readonly owners: ReadonlySet<object>;
  readonly states: readonly StateDeclaration[];
  readonly events: ReadonlyMap<string, EventDeclaration>;
  constructor(readonly mounts: readonly MountedLibrary<unknown>[]) {
    const names = new Set<string>();
    const owners = new Set<object>();
    const states: StateDeclaration[] = [];
    const events = new Map<string, EventDeclaration>();
    for (const mount of mounts) {
      if (names.has(mount.owner) || owners.has(mount.scope.ownerToken))
        throw new Error(`Duplicate ownership: ${mount.owner}`);
      names.add(mount.owner);
      owners.add(mount.scope.ownerToken);
      states.push(...mount.scope.states);
      for (const event of mount.scope.events) events.set(event.metadata.key, event);
    }
    for (const mount of mounts)
      for (const owner of mount.scope.references)
        if (!owners.has(owner)) throw new Error('A reducer requires an uncomposed library.');
    this.owners = owners;
    this.states = Object.freeze(states);
    this.events = events;
    this.metadata = Object.freeze([...states, ...events.values()].map((entry) => entry.metadata));
  }
  createRuntime(options: RuntimeOptions = {}): ComposedRuntime {
    return new ComposedRuntime(this, options);
  }
}
export function composeLibraries(...mounts: readonly MountedLibrary<unknown>[]): StateBusComposition {
  return new StateBusComposition(Object.freeze([...mounts]));
}

export class ComposedRuntime implements StateReader {
  readonly mode: 'live' | 'replay';
  readonly reader: StateReader;
  private readonly scheduler: DispatchScheduler;
  private readonly cleanups = new Set<() => void>();
  private readonly interestListeners = new Set<(changes: readonly StateInterestChange[]) => void>();
  private readonly waveObservers = new Set<WaveObserver>();
  private readonly interestBatch = new StateInterestBatch();
  private readonly interests = new StateInterestRegistry((changes) => {
    if (this.closing) this.interestBatch.append(changes);
    else this.queue.publish({ kind: 'interest', changes });
  });
  private readonly queue: DispatchQueue<Publication | InterestPublication>;
  private scheduled = false;
  private closing = false;
  private closed = false;
  private inReducer = false;
  private wave = 0;
  private readonly flushScheduled = () => {
    this.scheduled = false;
    if (!this.closed) {
      try {
        this.flush();
      } catch (cause) {
        this.reportError(cause);
      }
    }
  };
  constructor(
    readonly composition: StateBusComposition,
    private readonly options: RuntimeOptions = {},
  ) {
    this.mode = options.mode ?? 'live';
    this.scheduler = options.scheduler ?? microtaskScheduler;
    this.reader = Object.freeze({
      read: <T>(handle: ReadableHandle<T>) => this.read(handle),
      readKeyed: <T, ID extends string | number>(handle: KeyedHandle<T, ID>, id: ID) => this.readKeyed(handle, id),
    });
    this.queue = new DispatchQueue(
      (events, count) => this.dispatchWave(events, count),
      () => {
        if (!this.scheduled && !this.closed) {
          this.scheduled = true;
          this.scheduler.schedule(this.flushScheduled);
        }
      },
    );
    try {
      for (const state of composition.states) state.initialize(this);
      for (const event of composition.events.values()) event.initialize(this);
      for (const mount of composition.mounts) {
        const state = new ReducerState(this, mount.scope.ownerToken);
        for (const install of mount.scope.installations) install(this, state);
      }
    } catch (cause) {
      this.dispose();
      throw cause;
    }
  }
  /** @checkfree */
  get disposed(): CheckFree<Steady<boolean>> {
    return this.closed || this.closing;
  }
  /** @internal */
  /** @checkfree */
  get reducing(): CheckFree<Steady<boolean>> {
    return this.inReducer;
  }
  /** @checkfree */
  get idle(): CheckFree<Steady<boolean>> {
    return this.queue.idle;
  }
  assertOwner(owner: object): void {
    if (this.disposed || !this.composition.owners.has(owner)) throw new Error('Foreign handle or disposed runtime.');
  }
  read<T>(handle: ReadableHandle<T>): T {
    return handle.signal(this).get();
  }
  readKeyed<T, ID extends string | number>(handle: KeyedHandle<T, ID>, id: ID): T {
    return handle.signal(this, id).get();
  }
  publish<T>(event: EventHandle<T>, payload: NoInfer<T>): void {
    this.assertOwner(event.ownerToken);
    this.queue.publish(event.publication(payload));
  }
  publisher<T>(event: EventHandle<T>): (payload: T) => void {
    this.assertOwner(event.ownerToken);
    return event.publisher(this);
  }
  listen<T>(event: EventHandle<T>, listener: (payload: T, admitted: boolean) => void): () => void {
    return event.listen(this, listener);
  }
  manage(cleanup: () => void): () => void {
    if (this.disposed) {
      cleanup();
      return () => {};
    }
    let active = true;
    const stop = () => {
      if (!active) return;
      active = false;
      this.cleanups.delete(stop);
      cleanup();
    };
    this.cleanups.add(stop);
    return stop;
  }
  reportError(cause: unknown): void {
    // Error reporters must not turn an already handled async failure into an unhandled rejection.
    try {
      if (this.options.onError) this.options.onError(cause);
      else console.error('StateBus boundary error', cause);
    } catch (error) {
      console.error('StateBus error reporter failed', error);
    }
  }
  acquire(handles: readonly StateInterestHandle[]): () => void {
    for (const handle of handles) this.assertOwner(handle.ownerToken);
    return this.manage(this.interests.acquire(handles.map((handle) => handle.interest)));
  }
  readonly interestSource = {
    snapshot: (): readonly StateInterestChange[] => this.interests.snapshot(),
    subscribe: (listener: (changes: readonly StateInterestChange[]) => void): (() => void) => {
      if (this.disposed) throw new Error('Disposed runtime.');
      this.interestListeners.add(listener);
      return this.manage(() => {
        this.interestListeners.delete(listener);
      });
    },
  };
  binding<T>(handle: ReadableHandle<T>): ExternalStore<T> {
    return this.bindSignal(handle.signal(this), [handle]);
  }
  selection<T>(
    name: string,
    select: (state: StateReader) => T,
    interests: readonly StateInterestHandle[] = [],
  ): ExternalStore<T> {
    for (const interest of interests) this.assertOwner(interest.ownerToken);
    return this.bindSignal(
      computed(name, () => select(this.reader)),
      interests,
    );
  }
  private bindSignal<T>(signal: Signal<T>, interests: readonly StateInterestHandle[]): ExternalStore<T> {
    const getSnapshot = () => signal.get();
    return Object.freeze({
      getSnapshot,
      subscribe: (listener: () => void) => {
        if (this.disposed) throw new Error('Disposed runtime.');
        const release = this.acquire(interests);
        try {
          let previous = signal.get();
          const stop = react('StateBus subscription', () => {
            const value = signal.get();
            if (!Object.is(previous, value)) {
              previous = value;
              listener();
            }
          });
          return this.manage(() => {
            stop();
            release();
          });
        } catch (cause) {
          release();
          throw cause;
        }
      },
    });
  }
  observeWaves(observer: WaveObserver): () => void {
    this.waveObservers.add(observer);
    return this.manage(() => {
      this.waveObservers.delete(observer);
    });
  }
  private dispatchWave(events: readonly (Publication | InterestPublication | undefined)[], count: number): void {
    try {
      try {
        transaction(() => {
          this.inReducer = true;
          try {
            for (let index = 0; index < count; index++) {
              const event = events[index];
              if (event !== undefined && event.kind === 'event') event.reduce(this);
            }
          } finally {
            this.inReducer = false;
          }
        });
      } catch (cause) {
        // Leases describe live subscriptions, not reducer state. A rollback must not lose
        // their acquisition/final-zero facts. Requeue only interest in a successor wave;
        // never retry the failed domain events or notify their execution boundaries.
        if (!this.disposed)
          for (let index = 0; index < count; index++) {
            const event = events[index];
            if (event !== undefined && event.kind === 'interest') this.queue.publish(event);
          }
        throw cause;
      }
      const wave = ++this.wave;
      for (const observer of this.waveObservers) {
        try {
          observer.committed(wave, events, count);
        } catch (cause) {
          // Capture/diagnostic failures must not suppress effects after committed admission.
          this.reportError(cause);
        }
      }
      for (let index = 0; index < count && !this.disposed; index++) {
        const event = events[index];
        if (event !== undefined) {
          if (event.kind === 'event') event.notify(this);
          else this.interestBatch.append(event.changes);
        }
      }
      const changes = this.interestBatch.take();
      if (changes.length > 0)
        for (const listener of this.interestListeners) {
          try {
            listener(changes);
          } catch (cause) {
            this.reportError(cause);
          }
        }
    } finally {
      this.interestBatch.clear();
    }
  }
  flush(): void {
    this.scheduler.cancel(this.flushScheduled);
    this.scheduled = false;
    this.queue.flush();
  }
  /** @internal Replay accepts validated declarations, never a serialized execution plan. */
  enqueueRecorded(event: EncodedEvent): void {
    if (this.mode !== 'replay') throw new Error('Recorded events require a replay-only runtime.');
    const declaration = this.composition.events.get(event.key);
    if (!declaration) throw new Error('Unknown recorded event.');
    this.queue.publish(declaration.decode(event));
  }
  dispose(): void {
    if (this.disposed) return;
    const finalInterest = this.interests.snapshot().map(({ interest }) => Object.freeze({ interest, subscribers: 0 }));
    this.closing = true;
    if (finalInterest.length > 0)
      for (const listener of this.interestListeners) {
        try {
          listener(finalInterest);
        } catch (cause) {
          this.reportError(cause);
        }
      }
    for (const stop of this.cleanups) {
      try {
        stop();
      } catch (cause) {
        this.reportError(cause);
      }
    }
    this.cleanups.clear();
    this.queue.dispose();
    this.scheduler.cancel(this.flushScheduled);
    this.interestBatch.clear();
    this.interestListeners.clear();
    this.waveObservers.clear();
    for (const event of this.composition.events.values()) event.release(this);
    for (const state of this.composition.states) state.release(this);
    this.closed = true;
    this.closing = false;
  }
}
