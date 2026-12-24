import type { Acyclic, CheckFree, Int32, Steady } from '@smoothbricks/aspects';

/** Plain address data. An absent ID means scalar/whole-property interest. */
export interface StateInterest<Key extends string = string> extends Acyclic {
  readonly key: Key;
  readonly id?: string | number;
}

export interface StateInterestChange<Key extends string = string> extends Acyclic {
  readonly interest: StateInterest<Key>;
  readonly subscribers: number;
}

declare const interestKeyBrand: unique symbol;
/** Wire identity, deliberately not interchangeable with a request ID or arbitrary string. */
export type StateInterestKey = string & { readonly [interestKeyBrand]: 'StateInterestKey' };

/** Cold-path codec for persistence/fingerprints. Runtime lookups use the structural address directly. */
/** @checkfree */
export function stateInterestKey(interest: StateInterest): CheckFree<StateInterestKey>;
export function stateInterestKey(interest: StateInterest): string {
  validateInterest(interest);
  return JSON.stringify([interest.key, typeof interest.id, interest.id ?? null]);
}

function validateInterest(interest: StateInterest): void {
  if (typeof interest.id === 'number' && !Number.isFinite(interest.id)) {
    throw new RangeError('State interest IDs must be finite numbers or strings.');
  }
}

/** Structural indexing without tuple allocation or string encoding on get/set/delete. */
export class StateInterestMap<Value, Key extends string = string> {
  private readonly properties = new Map<string, Map<string | number | undefined, Value>>();
  private count = 0;

  /** @checkfree */
  get size(): CheckFree<Steady<number>> {
    return this.count;
  }

  /** @checkfree */
  get(interest: StateInterest<Key>): CheckFree<Steady<Value | undefined>> {
    return this.getAt(interest.key, interest.id);
  }

  /** @checkfree */
  getAt(key: string, id?: string | number): CheckFree<Steady<Value | undefined>> {
    return this.properties.get(key)?.get(id);
  }

  /** @checkfree */
  has(interest: StateInterest<Key>): CheckFree<Steady<boolean>> {
    return this.properties.get(interest.key)?.has(interest.id) ?? false;
  }

  set(interest: StateInterest<Key>, value: Value): void {
    let ids = this.properties.get(interest.key);
    if (ids === undefined) {
      ids = new Map();
      this.properties.set(interest.key, ids);
    }
    if (!ids.has(interest.id)) this.count = (this.count + 1) | 0;
    ids.set(interest.id, value);
  }

  delete(interest: StateInterest<Key>): boolean {
    const ids = this.properties.get(interest.key);
    if (ids === undefined || !ids.delete(interest.id)) return false;
    this.count = (this.count - 1) | 0;
    if (ids.size === 0) this.properties.delete(interest.key);
    return true;
  }

  *values(): IterableIterator<Value> {
    for (const ids of this.properties.values()) yield* ids.values();
  }

  clear(): void {
    this.properties.clear();
    this.count = 0;
  }
}

interface InterestSlot extends Acyclic {
  epoch: number;
  position: number;
}

const noop = () => {};

/**
 * Runtime-owned wave scratch. Each incoming change is visited once. Resolved slots
 * and scratch capacity survive warmed waves; only the final owned array escapes.
 * The slot cache is capped between waves, never an unbounded address interner.
 */
export class StateInterestBatch<Key extends string = string> {
  private count = 0;
  private epoch = 0;
  private readonly slots = new StateInterestMap<InterestSlot, Key>();
  private readonly latest = Array.from<StateInterestChange<Key> | undefined>({ length: 32 });
  private readonly empty: readonly StateInterestChange<Key>[] = [];
  private first: readonly StateInterestChange<Key>[] | undefined;
  private multiple = false;

  constructor(private readonly maxRetainedAddresses = 1024) {
    if (!Number.isSafeInteger(maxRetainedAddresses) || maxRetainedAddresses < 0) {
      throw new RangeError('maxRetainedAddresses must be a nonnegative safe integer.');
    }
  }

  append(changes: readonly StateInterestChange<Key>[]): void {
    if (changes.length === 0) return;
    if (this.first === undefined) this.first = changes;
    else this.multiple = true;
    const len: Int32 = changes.length | 0;
    for (let index: Int32 = 0; index < len; index = (index + 1) | 0) {
      const change = changes[index];
      let slot = this.slots.get(change.interest);
      if (slot === undefined) {
        validateInterest(change.interest);
        const pos: Int32 = this.count | 0;
        this.count = (pos + 1) | 0;
        slot = { epoch: this.epoch, position: pos };
        this.slots.set(change.interest, slot);
      } else if (slot.epoch !== this.epoch) {
        const pos: Int32 = this.count | 0;
        this.count = (pos + 1) | 0;
        slot.epoch = this.epoch;
        slot.position = pos;
      }
      this.latest[slot.position] = change;
    }
  }

  take(): readonly StateInterestChange<Key>[] {
    let result: readonly StateInterestChange<Key>[];
    if (this.count === 0) result = this.empty;
    else if (!this.multiple && this.first !== undefined && this.first.length === this.count) result = this.first;
    else {
      const owned: StateInterestChange<Key>[] = [];
      const n: Int32 = this.count | 0;
      for (let index: Int32 = 0; index < n; index = (index + 1) | 0) {
        const change = this.latest[index];
        if (change === undefined) throw new Error('Missing dirty interest slot.');
        owned.push(change);
      }
      result = owned;
    }
    this.clear();
    return result;
  }

  clear(): void {
    const n: Int32 = this.count | 0;
    for (let index: Int32 = 0; index < n; index = (index + 1) | 0) this.latest[index] = undefined;
    this.count = 0;
    this.first = undefined;
    this.multiple = false;
    this.epoch += 1;
    if (this.slots.size > this.maxRetainedAddresses || this.epoch === Number.MAX_SAFE_INTEGER) {
      this.slots.clear();
      this.epoch = 0;
    }
  }

  /** Diagnostic bound, not an application state API. */
  /** @checkfree */
  get retainedAddresses(): CheckFree<Steady<number>> {
    return this.slots.size;
  }
}

/** Pure owned merge for standalone reducers; the dispatcher reuses its own batch instead. */
/** @checkfree */
export function mergeStateInterests<Key extends string>(
  previous: readonly StateInterestChange<Key>[],
  incoming: readonly StateInterestChange<Key>[],
): readonly StateInterestChange<Key>[] {
  const batch = new StateInterestBatch<Key>(0);
  batch.append(previous);
  batch.append(incoming);
  return batch.take();
}

/** Runtime-owned demand. Lease setup/publication may allocate; warmed count reads do not encode or copy. */
export class StateInterestRegistry<Key extends string = string> {
  private readonly entries = new StateInterestMap<StateInterestChange<Key>, Key>();
  private readonly counts = new Map<Key, number>();
  private readonly empty: readonly StateInterestChange<Key>[] = [];

  constructor(private readonly changed: (changes: readonly StateInterestChange<Key>[]) => void) {}

  get propertyCounts(): ReadonlyMap<Key, number> {
    return this.counts;
  }

  snapshot(): readonly StateInterestChange<Key>[] {
    return this.entries.size === 0 ? this.empty : Array.from(this.entries.values());
  }

  /** @checkfree */
  count(interest: StateInterest<Key>): CheckFree<Steady<number>> {
    return this.countAt(interest.key, interest.id);
  }

  /** @checkfree */
  countAt(key: string, id?: string | number): CheckFree<Steady<number>> {
    return this.entries.getAt(key, id)?.subscribers ?? 0;
  }

  acquire(interests: readonly (Key | StateInterest<Key>)[]): () => void {
    if (interests.length === 0) return noop;
    const owned: StateInterest<Key>[] = [];
    const len: Int32 = interests.length | 0;
    // Validate and capture the complete lease before changing either exact or property counts.
    for (let index: Int32 = 0; index < len; index = (index + 1) | 0) {
      const value = interests[index];
      if (value === undefined) continue;
      if (typeof value === 'string') {
        const noId: string | number | undefined = undefined;
        const raw: StateInterest<Key> = { key: value, id: noId };
        owned.push(Object.freeze(raw));
      } else {
        validateInterest(value);
        const raw: StateInterest<Key> = { key: value.key, id: value.id };
        owned.push(Object.freeze(raw));
      }
    }
    this.adjust(owned, 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.adjust(owned, -1);
    };
  }

  private adjust(interests: readonly StateInterest<Key>[], delta: 1 | -1): void {
    const changes: StateInterestChange<Key>[] = [];
    const len: Int32 = interests.length | 0;
    for (let index: Int32 = 0; index < len; index = (index + 1) | 0) {
      const interest = interests[index];
      if (interest === undefined) continue;
      const subscribers = (this.entries.get(interest)?.subscribers ?? 0) + delta;
      const propertyCount = (this.counts.get(interest.key) ?? 0) + delta;
      const change: StateInterestChange<Key> = Object.freeze({ interest, subscribers });
      if (subscribers === 0) this.entries.delete(interest);
      else this.entries.set(interest, change);
      if (propertyCount === 0) this.counts.delete(interest.key);
      else this.counts.set(interest.key, propertyCount);
      changes.push(change);
    }
    this.changed(changes);
  }
}
