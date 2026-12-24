import {
  type BindingIdentity,
  type Capability,
  type DeclarationMetadata,
  type DeclarationOptions,
  decode,
  encode,
  type EncodedEvent,
  KeyedHandle,
  type Owner,
  type ReducerState,
  ResourceHandle,
  ScalarHandle,
  type StateDeclaration,
  type ValueCodec,
} from './handles.js';
import type { ComposedRuntime } from './runtime.js';

interface EventSlot<T> {
  readonly publisher: (payload: T) => void;
  readonly reducers: ((payload: T) => void)[];
  readonly listeners: Set<(payload: T, admitted: boolean) => void>;
  admission?: (payload: T) => boolean;
}
export interface EventDeclaration {
  readonly ownerToken: Owner;
  readonly metadata: DeclarationMetadata;
  initialize(runtime: ComposedRuntime): void;
  release(runtime: ComposedRuntime): void;
  decode(event: EncodedEvent): Publication;
}
export interface Publication {
  readonly kind: 'event';
  reduce(runtime: ComposedRuntime): void;
  notify(runtime: ComposedRuntime): void;
  capture(): EncodedEvent;
}
function createTypedPublication<T>(handle: EventHandle<T>, payload: T): Publication {
  let admitted = false;
  return {
    kind: 'event',
    reduce(runtime: ComposedRuntime): void {
      admitted = handle.reduce(runtime, payload);
    },
    notify(runtime: ComposedRuntime): void {
      handle.notify(runtime, payload, admitted);
    },
    capture(): EncodedEvent {
      return handle.capture(payload);
    },
  };
}
export class EventHandle<T> implements EventDeclaration {
  private readonly slots = new WeakMap<ComposedRuntime, EventSlot<T>>();
  constructor(
    readonly ownerToken: Owner,
    readonly metadata: DeclarationMetadata,
    private readonly options: DeclarationOptions<T>,
  ) {}
  initialize(runtime: ComposedRuntime): void {
    this.slots.set(runtime, {
      reducers: [],
      listeners: new Set(),
      publisher: (payload) => runtime.publish(this, payload),
    });
  }
  release(runtime: ComposedRuntime): void {
    this.slots.delete(runtime);
  }
  private slot(runtime: ComposedRuntime): EventSlot<T> {
    const slot = this.slots.get(runtime);
    if (!slot) throw new Error('Event handle does not belong to this live runtime.');
    return slot;
  }
  /** @internal */ addReducer(runtime: ComposedRuntime, reducer: (payload: T) => void): void {
    this.slot(runtime).reducers.push(reducer);
  }
  /** @internal */ setAdmission(runtime: ComposedRuntime, admission: (payload: T) => boolean): void {
    this.slot(runtime).admission = admission;
  }
  /** @internal */ reduce(runtime: ComposedRuntime, payload: T): boolean {
    const slot = this.slot(runtime);
    if (slot.admission && !slot.admission(payload)) return false;
    for (const reducer of slot.reducers) reducer(payload);
    return true;
  }
  /** @internal */ notify(runtime: ComposedRuntime, payload: T, admitted: boolean): void {
    for (const listener of this.slot(runtime).listeners) {
      if (runtime.disposed) break;
      try {
        listener(payload, admitted);
      } catch (cause) {
        runtime.reportError(cause);
      }
    }
  }
  listen(runtime: ComposedRuntime, listener: (payload: T, admitted: boolean) => void): () => void {
    const listeners = this.slot(runtime).listeners;
    listeners.add(listener);
    return runtime.manage(() => {
      listeners.delete(listener);
    });
  }
  publisher(runtime: ComposedRuntime): (payload: T) => void {
    return this.slot(runtime).publisher;
  }
  publication(payload: T): Publication {
    return createTypedPublication(this, payload);
  }
  capture(payload: T): EncodedEvent {
    return { key: this.metadata.key, payload: encode(this.options, payload) };
  }
  decode(event: EncodedEvent): Publication {
    return this.publication(decode(this.options.codec, event.payload));
  }
}

export interface LibraryDefinition<Exports> {
  readonly name: string;
  readonly requires: readonly { readonly name: string; resolve(binding: BindingIdentity | undefined): unknown }[];
  readonly setup: (scope: LibraryScope) => Exports;
}
export function defineLibrary<Exports>(definition: LibraryDefinition<Exports>): LibraryDefinition<Exports> {
  return Object.freeze({ ...definition, requires: Object.freeze([...definition.requires]) });
}
export interface MountedLibrary<Exports> {
  readonly definition: LibraryDefinition<Exports>;
  readonly owner: string;
  readonly exports: Exports;
  /** @internal */ readonly scope: LibraryScope;
}
export class LibraryScope {
  readonly ownerToken: Owner;
  readonly states: StateDeclaration[] = [];
  readonly events: EventDeclaration[] = [];
  readonly references = new Set<object>();
  readonly installations: ((runtime: ComposedRuntime, state: ReducerState) => void)[] = [];
  private readonly names = new Set<string>();
  private sealed = false;
  constructor(
    owner: string,
    private readonly bindings: ReadonlyMap<object, BindingIdentity>,
    private readonly requirements: ReadonlySet<object>,
  ) {
    this.ownerToken = Object.freeze({ name: owner });
  }
  private metadata<T>(
    name: string,
    kind: DeclarationMetadata['kind'],
    options: DeclarationOptions<T>,
  ): DeclarationMetadata {
    if (this.sealed || this.names.has(name) || name.length === 0)
      throw new Error(`Duplicate or closed declaration: ${name}`);
    if (
      options.codec &&
      (!Number.isSafeInteger(options.codec.version) || options.codec.version < 1 || !options.codec.schema)
    )
      throw new Error('A codec needs a nonempty schema and positive integer version.');
    this.names.add(name);
    const owner = this.ownerToken.name;
    return Object.freeze({
      key: `${owner.length}:${owner}${name.length}:${name}`,
      owner,
      name,
      kind,
      schema: options.codec?.schema,
      version: options.codec?.version,
      description: options.description,
    });
  }
  require<T>(capability: Capability<T>): T {
    if (this.sealed) throw new Error('Bindings are resolved only during library setup.');
    if (!this.requirements.has(capability)) throw new Error(`Undeclared required binding: ${capability.name}`);
    const value = capability.resolve(this.bindings.get(capability));
    // Handle-valued requirements also require their owning mount in the composition.
    if (
      value instanceof ScalarHandle ||
      value instanceof KeyedHandle ||
      value instanceof ResourceHandle ||
      value instanceof EventHandle
    )
      this.references.add(value.ownerToken);
    return value;
  }
  scalar<T>(name: string, initial: () => T, options: DeclarationOptions<T> = {}): ScalarHandle<T> {
    const handle = new ScalarHandle(this.ownerToken, this.metadata(name, 'scalar', options), initial, options);
    this.states.push(handle);
    return handle;
  }
  keyed<T, ID extends string | number>(
    name: string,
    initial: (id: ID) => T,
    options: DeclarationOptions<T> & { readonly idCodec: ValueCodec<ID> },
  ): KeyedHandle<T, ID> {
    const handle = new KeyedHandle(this.ownerToken, this.metadata(name, 'keyed', options), initial, options);
    this.states.push(handle);
    return handle;
  }
  event<T>(name: string, options: DeclarationOptions<T> = {}): EventHandle<T> {
    const handle = new EventHandle<T>(this.ownerToken, this.metadata(name, 'event', options), options);
    this.events.push(handle);
    return handle;
  }
  command<T>(
    name: string,
    admit: (state: ReducerState, payload: T) => boolean,
    options: DeclarationOptions<T> = {},
  ): EventHandle<T> {
    const handle = new EventHandle<T>(this.ownerToken, this.metadata(name, 'command', options), options);
    this.events.push(handle);
    this.installations.push((runtime, state) => handle.setAdmission(runtime, (payload) => admit(state, payload)));
    return handle;
  }
  reduce<T>(event: EventHandle<T>, reducer: (state: ReducerState, payload: T) => void): void {
    if (this.sealed) throw new Error('Cannot change a mounted library.');
    this.references.add(event.ownerToken);
    this.installations.push((runtime, state) => event.addReducer(runtime, (payload) => reducer(state, payload)));
  }
  /** @internal */ seal(): void {
    this.sealed = true;
    Object.freeze(this.states);
    Object.freeze(this.events);
    Object.freeze(this.installations);
  }
}
export function mountLibrary<Exports>(
  definition: LibraryDefinition<Exports>,
  owner: string,
  bindings: readonly BindingIdentity[] = [],
): MountedLibrary<Exports> {
  if (!owner) throw new Error('A library mount needs an owner.');
  const required = new Set<object>(definition.requires);
  if (required.size !== definition.requires.length) throw new Error('Duplicate required capability.');
  const supplied = new Map<object, BindingIdentity>();
  for (const binding of bindings) {
    if (!required.has(binding.capability) || supplied.has(binding.capability))
      throw new Error('Duplicate or incompatible capability binding.');
    supplied.set(binding.capability, binding);
  }
  for (const capability of definition.requires) capability.resolve(supplied.get(capability));
  const scope = new LibraryScope(owner, supplied, required);
  const exports = definition.setup(scope);
  scope.seal();
  return Object.freeze({ definition, owner, exports, scope });
}
