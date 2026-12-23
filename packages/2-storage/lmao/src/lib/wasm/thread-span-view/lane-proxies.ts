/**
 * Zero-closure ProxyHandler implementations and lazy system lane prototype
 * accessors for {@link ThreadSpanView}'s indexed message, static-template-ID,
 * timestamp/entry_type/line, and system string value lanes.
 */

import { EMPTY_UINT16, parseNonNegIndex, SHARED_MSG_TARGET, type ThreadLaneScalar } from './cells.js';

export const SHARED_STRING_LANE_TARGET: string[] = [];

/** Minimal structural host required by {@link ThreadSpanView} lane proxies and lazy system getters. */
export interface ThreadLaneProxyHost {
  _ts0: bigint;
  _ts1: bigint;
  _et0: number;
  _et1: number;
  _line0: number;
  _timestampView: BigInt64Array | undefined;
  _entryTypeView: Uint8Array | undefined;
  _lineValuesView: Float64Array | undefined;
  _msgLane: (string | undefined)[] | undefined;
  _msgIdsLane: Uint16Array | undefined;
  _errCodeLane: string[] | undefined;
  _excStackLane: string[] | undefined;
  _ffValueLane: string[] | undefined;
  _writeMessageAt(index: number, value: ThreadLaneScalar): void;
  _writeStaticIdAt(index: number, localId: number): void;
  physicalRow(index: number): number;
  writeNamed(name: string, row: number, value: ThreadLaneScalar): unknown;
}

export class MessageValuesHandler implements ProxyHandler<(string | undefined)[]> {
  highWater = 0;
  readonly view: ThreadLaneProxyHost;

  constructor(view: ThreadLaneProxyHost) {
    this.view = view;
  }

  get(obj: (string | undefined)[], prop: string | symbol, receiver: unknown): unknown {
    if (prop === 'length') return this.highWater;
    return Reflect.get(obj, prop, receiver);
  }

  set(obj: (string | undefined)[], prop: string | symbol, value: ThreadLaneScalar): boolean {
    if (typeof prop === 'string') {
      const index = parseNonNegIndex(prop);
      if (index >= 0) {
        this.view._writeMessageAt(index, value);
        if (index >= this.highWater) this.highWater = index + 1;
        return true;
      }
      if (prop === 'length') {
        this.highWater = Number(value);
        return true;
      }
    }
    Reflect.set(obj, prop, value);
    return true;
  }
}

export class MessageIdsHandler implements ProxyHandler<Uint16Array> {
  highWater = 0;
  readonly view: ThreadLaneProxyHost;

  constructor(view: ThreadLaneProxyHost) {
    this.view = view;
  }

  get(obj: Uint16Array, prop: string | symbol, receiver: unknown): unknown {
    if (prop === 'length') return this.highWater;
    return Reflect.get(obj, prop, receiver);
  }

  set(obj: Uint16Array, prop: string | symbol, value: ThreadLaneScalar): boolean {
    if (typeof prop === 'string') {
      const index = parseNonNegIndex(prop);
      if (index >= 0) {
        this.view._writeStaticIdAt(index, Number(value));
        if (index >= this.highWater) this.highWater = index + 1;
        return true;
      }
      if (prop === 'length') {
        this.highWater = Number(value);
        return true;
      }
    }
    Reflect.set(obj, prop, value);
    return true;
  }
}

/**
 * Prototype-backed ProxyHandler for system string columns (`error_code`,
 * `exception_stack`, `ff_value`) avoiding per-getter closure allocations.
 */
export class NamedFieldLaneHandler implements ProxyHandler<string[]> {
  highWater = 0;
  readonly view: ThreadLaneProxyHost;
  readonly fieldName: string;

  constructor(view: ThreadLaneProxyHost, fieldName: string) {
    this.view = view;
    this.fieldName = fieldName;
  }

  get(obj: string[], prop: string | symbol, receiver: unknown): unknown {
    if (prop === 'length') return this.highWater;
    return Reflect.get(obj, prop, receiver);
  }

  set(obj: string[], prop: string | symbol, value: ThreadLaneScalar): boolean {
    if (typeof prop === 'string') {
      const index = parseNonNegIndex(prop);
      if (index >= 0) {
        this.view.writeNamed(this.fieldName, this.view.physicalRow(index), value);
        if (index >= this.highWater) this.highWater = index + 1;
        return true;
      }
      if (prop === 'length') {
        this.highWater = Number(value);
        return true;
      }
    }
    Reflect.set(obj, prop, value);
    return true;
  }
}

/** Install lazy TypedArray and Proxy lane getters on `ThreadSpanView.prototype`. */
export function installLazySystemLaneAccessors(proto: object): void {
  Object.defineProperties(proto, {
    timestamp: {
      get(this: ThreadLaneProxyHost): BigInt64Array {
        let view = this._timestampView;
        if (view === undefined) {
          view = new BigInt64Array(2);
          view[0] = this._ts0;
          view[1] = this._ts1;
          this._timestampView = view;
        }
        return view;
      },
      configurable: true,
    },
    entry_type: {
      get(this: ThreadLaneProxyHost): Uint8Array {
        let view = this._entryTypeView;
        if (view === undefined) {
          view = new Uint8Array(2);
          view[0] = this._et0;
          view[1] = this._et1;
          this._entryTypeView = view;
        }
        return view;
      },
      configurable: true,
    },
    line_values: {
      get(this: ThreadLaneProxyHost): Float64Array {
        let view = this._lineValuesView;
        if (view === undefined) {
          view = new Float64Array(1);
          view[0] = this._line0;
          this._lineValuesView = view;
        }
        return view;
      },
      configurable: true,
    },
    message_values: {
      get(this: ThreadLaneProxyHost): (string | undefined)[] {
        const existing = this._msgLane;
        if (existing !== undefined) return existing;
        const lane = new Proxy(SHARED_MSG_TARGET, new MessageValuesHandler(this));
        this._msgLane = lane;
        return lane;
      },
      configurable: true,
    },
    _messageIds: {
      get(this: ThreadLaneProxyHost): Uint16Array {
        const existing = this._msgIdsLane;
        if (existing !== undefined) return existing;
        const lane = new Proxy(EMPTY_UINT16, new MessageIdsHandler(this));
        this._msgIdsLane = lane;
        return lane;
      },
      configurable: true,
    },
    error_code_values: {
      get(this: ThreadLaneProxyHost): string[] {
        const existing = this._errCodeLane;
        if (existing !== undefined) return existing;
        const lane = new Proxy(SHARED_STRING_LANE_TARGET, new NamedFieldLaneHandler(this, 'error_code'));
        this._errCodeLane = lane;
        return lane;
      },
      configurable: true,
    },
    exception_stack_values: {
      get(this: ThreadLaneProxyHost): string[] {
        const existing = this._excStackLane;
        if (existing !== undefined) return existing;
        const lane = new Proxy(SHARED_STRING_LANE_TARGET, new NamedFieldLaneHandler(this, 'exception_stack'));
        this._excStackLane = lane;
        return lane;
      },
      configurable: true,
    },
    ff_value_values: {
      get(this: ThreadLaneProxyHost): string[] {
        const existing = this._ffValueLane;
        if (existing !== undefined) return existing;
        const lane = new Proxy(SHARED_STRING_LANE_TARGET, new NamedFieldLaneHandler(this, 'ff_value'));
        this._ffValueLane = lane;
        return lane;
      },
      configurable: true,
    },
  });
}
