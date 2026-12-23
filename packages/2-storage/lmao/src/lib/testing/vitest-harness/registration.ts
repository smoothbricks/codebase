export type VitestBodyRunner = (body: () => unknown) => unknown;
export type VitestBodyWrapper = (name: string) => VitestBodyRunner;

interface DescribeTagTarget {
  readonly describe?: unknown;
  readonly with?: unknown;
}

interface MaybePromiseLike {
  readonly then?: unknown;
}

const EMPTY_ARGS: readonly unknown[] = [];

/**
 * @establish Checks whether a callback return value is a Promise or thenable needing async resolution.
 */
export function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  if (value instanceof Promise) return true;
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return false;
  const candidate: MaybePromiseLike = value;
  return typeof candidate.then === 'function';
}

export function writeDescribeTag<TTag>(tag: TTag, describePath: string | null): void {
  if (!describePath || tag === null || (typeof tag !== 'object' && typeof tag !== 'function')) {
    return;
  }
  const target: DescribeTagTarget = tag;
  const describeWriter = target.describe;
  if (typeof describeWriter === 'function') {
    describeWriter.call(tag, describePath);
    return;
  }
  const batchWriter = target.with;
  if (typeof batchWriter === 'function') {
    batchWriter.call(tag, { describe: describePath });
  }
}

/**
 * Decorate registration without restating Vitest's overloads or rebuilding its chain context.
 * Caches modifier/factory proxies per key, short-circuits identity conditional modifiers (`runIf(true)`,
 * `skipIf(false)`), and avoids `Proxy` wrapping on `describe` suite callbacks.
 */
export function wrapVitestRegistration<F extends object>(
  original: F,
  wrapBody: VitestBodyWrapper,
  wrapSuite: VitestBodyWrapper = wrapBody,
): F {
  let modifierCache: Map<string | symbol, object> | undefined;
  let conditionalTargetCache: WeakMap<object, object> | undefined;
  const isSuiteOnly = wrapBody === wrapSuite;

  const selfProxy: F = new Proxy(original, {
    apply(target, receiver: unknown, args: unknown[]) {
      if (typeof target !== 'function') throw new Error('Vitest registration is not callable');
      const index = typeof args[1] === 'function' ? 1 : typeof args[2] === 'function' ? 2 : -1;
      const callback = args[index];
      if (typeof callback === 'function') {
        const name = args[0];
        const run = wrapBody(typeof name === 'function' ? name.name : String(name));
        if (isSuiteOnly) {
          const callZeroSuite = (): unknown => Reflect.apply(callback, undefined, EMPTY_ARGS);
          args[index] = function (this: unknown, ...params: unknown[]): unknown {
            if (this === undefined && params.length === 0) {
              return run(callZeroSuite);
            }
            return run(() => Reflect.apply(callback, this, params));
          };
        } else {
          const callZeroTest = (): unknown => Reflect.apply(callback, undefined, EMPTY_ARGS);
          args[index] = new Proxy(callback, {
            apply(body, thisArg: unknown, params: unknown[]) {
              if (thisArg === undefined && params.length === 0) {
                return run(callZeroTest);
              }
              // Each/concurrent invocations with arguments need their own closure, not a shared argument slot.
              return run(() => Reflect.apply(body, thisArg, params));
            },
            get(body, key) {
              // Vitest discovers fixture dependencies by parsing callback.toString().
              return key === 'toString' ? body.toString.bind(body) : Reflect.get(body, key);
            },
          });
        }
      }
      return Reflect.apply(target, receiver, args);
    },
    get(target, key) {
      const member: unknown = Reflect.get(target, key);
      if (typeof member !== 'function') return member;
      switch (key) {
        case 'each':
        case 'for':
        case 'skipIf':
        case 'runIf':
        case 'extend': {
          const cached = modifierCache?.get(key);
          if (cached !== undefined) return cached;
          const wrappedFactory = new Proxy(member, {
            apply(factory, _receiver: unknown, args: unknown[]) {
              const registration: unknown = Reflect.apply(factory, target, args);
              if (registration === target) return selfProxy;
              if (typeof registration !== 'function') return registration;
              const cachedReg = conditionalTargetCache?.get(registration);
              if (cachedReg !== undefined) return cachedReg;
              const wrappedReg = wrapVitestRegistration(registration, wrapBody, wrapSuite);
              if (key === 'skipIf' || key === 'runIf') {
                conditionalTargetCache ??= new WeakMap<object, object>();
                conditionalTargetCache.set(registration, wrappedReg);
              }
              return wrappedReg;
            },
          });
          modifierCache ??= new Map<string | symbol, object>();
          modifierCache.set(key, wrappedFactory);
          return wrappedFactory;
        }
        case 'skip':
        case 'only':
        case 'todo':
        case 'concurrent':
        case 'sequential':
        case 'shuffle':
        case 'fails': {
          const cached = modifierCache?.get(key);
          if (cached !== undefined) return cached;
          const wrapped = wrapVitestRegistration(member, wrapBody, wrapSuite);
          modifierCache ??= new Map<string | symbol, object>();
          modifierCache.set(key, wrapped);
          return wrapped;
        }
        case 'describe':
        case 'suite': {
          const cached = modifierCache?.get(key);
          if (cached !== undefined) return cached;
          const wrapped = wrapVitestRegistration(member, wrapSuite);
          modifierCache ??= new Map<string | symbol, object>();
          modifierCache.set(key, wrapped);
          return wrapped;
        }
        default:
          return member;
      }
    },
  });

  return selfProxy;
}
