import type { CallbackRun } from './callbacks.js';

const CI_ONLY_DISABLED_MESSAGE =
  '.only is disabled in CI environments to prevent accidentally skipping tests. To override, set the environment variable CI=false.';
const EMPTY_VALUES: unknown[] = [];

function disabledOnly(): never {
  throw new Error(CI_ONLY_DISABLED_MESSAGE);
}

/**
 * Wraps a bun:test registration (`describe`, `it`/`test`, or any member chain of them) so every callback it registers
 * runs through `wrapCallback(label)`, caching modifier proxies per key and skipping rest-array/closure allocations
 * on 0-argument invocations.
 */
export function wrapBunRegistration<F extends object>(
  registration: F,
  wrapCallback: (label: string) => CallbackRun,
  thisArg?: object,
): F {
  let modifierCache: Map<string | symbol, object> | undefined;

  return new Proxy(registration, {
    apply(target, _receiver: unknown, args: unknown[]) {
      if (typeof target !== 'function') throw new TypeError('bun:test registration is not callable');
      const index = typeof args[1] === 'function' ? 1 : 2;
      const callback = args[index];
      if (typeof callback === 'function') {
        const label = args[0];
        const run = wrapCallback(typeof label === 'function' ? label.name : String(label));
        const arity = callback.length;
        if (arity === 0) {
          const callZero = (callArgs: unknown[]): unknown => Reflect.apply(callback, undefined, callArgs);
          args[index] = function (this: unknown, ...values: unknown[]): unknown {
            if (values.length === 0 && this === undefined) {
              return run(EMPTY_VALUES, 0, callZero);
            }
            return run(values, 0, (callArgs) => Reflect.apply(callback, this, callArgs));
          };
        } else {
          args[index] = function (this: unknown, ...values: unknown[]): unknown {
            return run(values, arity, (callArgs) => Reflect.apply(callback, this, callArgs));
          };
        }
      }
      return Reflect.apply(target, thisArg, args);
    },
    get(target, key) {
      const member: unknown = Reflect.get(target, key);
      if (typeof member !== 'function') return member;
      if (key === 'only' && process.env.CI) {
        return disabledOnly;
      }
      switch (key) {
        case 'only':
        case 'skip':
        case 'todo':
        case 'failing':
        case 'concurrent':
        case 'serial': {
          const cached = modifierCache?.get(key);
          if (cached !== undefined) return cached;
          const wrapped = wrapBunRegistration(member, wrapCallback, target);
          modifierCache ??= new Map<string | symbol, object>();
          modifierCache.set(key, wrapped);
          return wrapped;
        }
        case 'each':
        case 'if':
        case 'skipIf':
        case 'todoIf':
        case 'failingIf':
        case 'concurrentIf':
        case 'serialIf': {
          const cached = modifierCache?.get(key);
          if (cached !== undefined) return cached;
          const wrappedFactory = new Proxy(member, {
            apply(factory, _factoryReceiver: unknown, factoryArgs: unknown[]) {
              const chosen: unknown = Reflect.apply(factory, target, factoryArgs);
              if (typeof chosen !== 'function') {
                throw new TypeError(`bun:test ${String(key)}() returned no registration function`);
              }
              return wrapBunRegistration(chosen, wrapCallback, target);
            },
          });
          modifierCache ??= new Map<string | symbol, object>();
          modifierCache.set(key, wrappedFactory);
          return wrappedFactory;
        }
        default:
          return member;
      }
    },
  });
}
