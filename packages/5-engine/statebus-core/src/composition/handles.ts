import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';
import { type Atom, atom, type Signal } from '@tldraw/state';
import type { StateInterest } from '../interest.js';
import type { ComposedRuntime } from './runtime.js';

/** @establish Boundary value codec validating untrusted inputs, including branded identifiers. */
export interface ValueCodec<T> {
  readonly schema: string;
  readonly version: number;
  /** Return an owned representation. Validation and redaction belong at this boundary. */
  encode(value: T): unknown;
  /** @establish Validate untrusted input, including branded identifiers, before returning T. */
  decode(value: unknown): T;
}
export type SupportClassification = 'public' | 'sensitive' | 'excluded';
export interface DeclarationOptions<T> {
  readonly codec?: ValueCodec<T>;
  readonly classify?: (value: T) => SupportClassification;
  readonly description?: string;
}
export interface DeclarationMetadata extends Acyclic {
  readonly key: string;
  readonly owner: string;
  readonly name: string;
  readonly kind: 'scalar' | 'keyed' | 'event' | 'command';
  readonly schema?: string;
  readonly version?: number;
  readonly description?: string;
}
export interface EncodedValue {
  readonly schema: string;
  readonly version: number;
  readonly value: unknown;
  readonly classification: SupportClassification;
}
export interface EncodedState {
  readonly key: string;
  readonly entries: readonly {
    readonly id?: EncodedValue;
    readonly value: EncodedValue;
  }[];
}
function makeEncodedState(
  key: string,
  entries: readonly {
    readonly id?: EncodedValue;
    readonly value: EncodedValue;
  }[],
): EncodedState {
  return { key, entries };
}
export interface EncodedEvent {
  readonly key: string;
  readonly payload: EncodedValue;
}
export function encode<T>(options: DeclarationOptions<T>, value: T): EncodedValue {
  const codec = options.codec;
  if (!codec) throw new Error('Replay requires a codec for every retained declaration.');
  return Object.freeze({
    schema: codec.schema,
    version: codec.version,
    value: codec.encode(value),
    classification: options.classify?.(value) ?? 'public',
  });
}
export function decode<T>(codec: ValueCodec<T> | undefined, value: EncodedValue): T {
  if (!codec || codec.schema !== value.schema || codec.version !== value.version)
    throw new Error('Incompatible codec/schema version.');
  return codec.decode(value.value);
}
export interface Owner {
  readonly name: string;
}
export interface BindingIdentity {
  readonly capability: object;
}
export class CapabilityBinding<T> implements BindingIdentity {
  // Invariant type witness; no consumer casts or ambient augmentation are needed.
  declare private readonly type: (value: T) => T;
  constructor(readonly capability: object) {
    Object.freeze(this);
  }
}
export class Capability<T> {
  private readonly values = new WeakMap<BindingIdentity, { value: T }>();
  constructor(readonly name: string) {}
  provide(value: T): CapabilityBinding<T> {
    const binding = new CapabilityBinding<T>(this);
    this.values.set(binding, { value });
    return binding;
  }
  /** @internal Resolution is performed exactly once, while mounting. */
  resolve(binding: BindingIdentity | undefined): T {
    const entry = binding && this.values.get(binding);
    if (!entry) throw new Error(`Missing or incompatible required binding: ${this.name}`);
    return entry.value;
  }
}
/** @checkfree */
export function defineCapability<T>(name: string): NoThrow<CheckFree<Capability<T>>> {
  return new Capability(name);
}

export interface StateDeclaration {
  readonly ownerToken: Owner;
  readonly metadata: DeclarationMetadata;
  initialize(runtime: ComposedRuntime): void;
  release(runtime: ComposedRuntime): void;
  capture(runtime: ComposedRuntime): EncodedState;
  restore(runtime: ComposedRuntime, state: EncodedState): void;
}
export interface StateInterestHandle {
  readonly ownerToken: object;
  readonly interest: StateInterest;
}
export interface ReadableHandle<T> extends StateInterestHandle {
  signal(runtime: ComposedRuntime): Signal<T>;
}
export interface WritableHandle<T> extends ReadableHandle<T> {
  write(state: ReducerState, value: T): void;
}

export class ScalarHandle<T> implements StateDeclaration, WritableHandle<T> {
  private readonly cells = new WeakMap<ComposedRuntime, Atom<T>>();
  readonly interest: StateInterest;
  constructor(
    readonly ownerToken: Owner,
    readonly metadata: DeclarationMetadata,
    private readonly initial: () => T,
    private readonly options: DeclarationOptions<T>,
  ) {
    const noId: string | number | undefined = undefined;
    const raw: StateInterest = { key: metadata.key, id: noId };
    this.interest = Object.freeze(raw);
  }
  initialize(runtime: ComposedRuntime): void {
    this.cells.set(runtime, atom(this.metadata.key, this.initial()));
  }
  release(runtime: ComposedRuntime): void {
    this.cells.delete(runtime);
  }
  private cell(runtime: ComposedRuntime): Atom<T> {
    const cell = this.cells.get(runtime);
    if (!cell) throw new Error('State handle does not belong to this live runtime.');
    return cell;
  }
  signal(runtime: ComposedRuntime): Signal<T> {
    return this.cell(runtime);
  }
  write(state: ReducerState, value: T): void {
    this.cell(writableRuntime(state, this.ownerToken)).set(value);
  }
  capture(runtime: ComposedRuntime): EncodedState {
    return makeEncodedState(this.metadata.key, [
      { id: undefined, value: encode(this.options, this.cell(runtime).get()) },
    ]);
  }
  restore(runtime: ComposedRuntime, state: EncodedState): void {
    if (state.entries.length !== 1 || state.entries[0].id !== undefined) throw new Error('Invalid scalar checkpoint.');
    this.cell(runtime).set(decode(this.options.codec, state.entries[0].value));
  }
}

interface KeyedCell<T> {
  readonly signal: Atom<T>;
  readonly initial: T;
}
export class KeyedHandle<T, ID extends string | number> implements StateDeclaration {
  private readonly cells = new WeakMap<ComposedRuntime, Map<ID, KeyedCell<T>>>();
  private readonly idEncodeOptions: DeclarationOptions<ID>;
  private readonly valueEncodeOptions: DeclarationOptions<T>;
  constructor(
    readonly ownerToken: Owner,
    readonly metadata: DeclarationMetadata,
    private readonly initial: (id: ID) => T,
    private readonly options: DeclarationOptions<T> & {
      readonly idCodec: ValueCodec<ID>;
    },
  ) {
    this.idEncodeOptions = {
      codec: options.idCodec,
      classify: undefined,
      description: undefined,
    };
    this.valueEncodeOptions = {
      codec: options.codec,
      classify: options.classify,
      description: options.description,
    };
  }
  initialize(runtime: ComposedRuntime): void {
    this.cells.set(runtime, new Map());
  }
  release(runtime: ComposedRuntime): void {
    this.cells.delete(runtime);
  }
  private map(runtime: ComposedRuntime): Map<ID, KeyedCell<T>> {
    const map = this.cells.get(runtime);
    if (!map) throw new Error('State handle does not belong to this live runtime.');
    return map;
  }
  private cell(runtime: ComposedRuntime, id: ID): Atom<T> {
    const map = this.map(runtime);
    let cell = map.get(id);
    if (!cell) {
      if (typeof id === 'number' && !Number.isFinite(id)) throw new RangeError('Resource IDs must be finite.');
      // The diagnostic name was resolved at composition, never stringify IDs on reads.
      const initial = this.initial(id);
      cell = { signal: atom(this.metadata.key, initial), initial };
      map.set(id, cell);
    }
    return cell.signal;
  }
  signal(runtime: ComposedRuntime, id: ID): Signal<T> {
    return this.cell(runtime, id);
  }
  at(id: ID): ResourceHandle<T, ID> {
    return new ResourceHandle(this, id);
  }
  write(state: ReducerState, id: ID, value: T): void {
    this.cell(writableRuntime(state, this.ownerToken), id).set(value);
  }
  /** Validated bridge from an existing loader's wire address to this branded resource. */
  resourceId(interest: StateInterest): ID {
    if (interest.key !== this.metadata.key || interest.id === undefined)
      throw new Error('Foreign or non-keyed resource interest.');
    return this.options.idCodec.decode(interest.id);
  }
  capture(runtime: ComposedRuntime): EncodedState {
    const entries: {
      readonly id?: EncodedValue;
      readonly value: EncodedValue;
    }[] = [];
    for (const [id, cell] of this.map(runtime)) {
      const value = cell.signal.get();
      // Merely reading a default must not become application state or change replay equivalence.
      if (!Object.is(value, cell.initial)) {
        const encodedId: EncodedValue | undefined = encode(this.idEncodeOptions, id);
        entries.push({
          id: encodedId,
          value: encode(this.valueEncodeOptions, value),
        });
      }
    }
    return makeEncodedState(this.metadata.key, entries);
  }
  restore(runtime: ComposedRuntime, state: EncodedState): void {
    const map = this.map(runtime);
    if (map.size !== 0) throw new Error('Restore requires a fresh runtime.');
    for (const entry of state.entries) {
      if (!entry.id) throw new Error('Missing resource ID in checkpoint.');
      const id = decode(this.options.idCodec, entry.id);
      if (map.has(id)) throw new Error('Duplicate resource in checkpoint.');
      map.set(id, {
        signal: atom(this.metadata.key, decode(this.options.codec, entry.value)),
        initial: this.initial(id),
      });
    }
  }
}
export class ResourceHandle<T, ID extends string | number> implements WritableHandle<T> {
  readonly state: KeyedHandle<T, ID>;
  readonly id: ID;
  readonly ownerToken: object;
  readonly interest: StateInterest;
  constructor(state: KeyedHandle<T, ID>, id: ID) {
    this.state = state;
    this.id = id;
    this.ownerToken = state.ownerToken;
    const resourceId: string | number | undefined = id;
    const raw: StateInterest = { key: state.metadata.key, id: resourceId };
    this.interest = Object.freeze(raw);
  }
  signal(runtime: ComposedRuntime): Signal<T> {
    return this.state.signal(runtime, this.id);
  }
  write(state: ReducerState, value: T): void {
    this.state.write(state, this.id, value);
  }
}
export interface StateReader {
  read<T>(handle: ReadableHandle<T>): T;
  readKeyed<T, ID extends string | number>(handle: KeyedHandle<T, ID>, id: ID): T;
}
const reducerContexts = new WeakMap<ReducerState, { readonly runtime: ComposedRuntime; readonly owner: Owner }>();
function reducerContext(state: ReducerState) {
  const context = reducerContexts.get(state);
  if (!context) throw new Error('Unknown reducer context.');
  return context;
}
function writableRuntime(state: ReducerState, owner: object): ComposedRuntime {
  const context = reducerContext(state);
  if (context.owner !== owner || !context.runtime.reducing) throw new Error('State writes require the owning reducer.');
  return context.runtime;
}
export class ReducerState implements StateReader {
  constructor(runtime: ComposedRuntime, owner: Owner) {
    reducerContexts.set(this, { runtime, owner });
  }
  read<T>(handle: ReadableHandle<T>): T {
    return reducerContext(this).runtime.read(handle);
  }
  readKeyed<T, ID extends string | number>(handle: KeyedHandle<T, ID>, id: ID): T {
    return reducerContext(this).runtime.readKeyed(handle, id);
  }
  set<T>(handle: WritableHandle<T>, value: NoInfer<T>): void {
    handle.write(this, value);
  }
  setKeyed<T, ID extends string | number>(handle: KeyedHandle<T, ID>, id: ID, value: NoInfer<T>): void {
    handle.write(this, id, value);
  }
}
