import type { CallbackRun } from './callbacks.js';

const CI_ONLY_DISABLED_MESSAGE =
  '.only is disabled in CI environments to prevent accidentally skipping tests. To override, set the environment variable CI=false.';

function disabledOnly(): never {
  throw new Error(CI_ONLY_DISABLED_MESSAGE);
}

/**
 * Wraps a bun:test registration (`describe`, `it`/`test`, or any member chain of them) so every callback it registers
 * runs through `wrapCallback(label)`, matching vitest-harness.ts `wrapVitestRegistration`.
 */
export function wrapBunRegistration<F extends object>(
  registration: F,
  wrapCallback: (label: string) => CallbackRun,
  thisArg?: object,
): F {
  return new Proxy(registration, {
    apply(target, _receiver: unknown, args: unknown[]) {
      if (typeof target !== 'function') throw new TypeError('bun:test registration is not callable');
      const index = typeof args[1] === 'function' ? 1 : 2;
      const callback = args[index];
      if (typeof callback === 'function') {
        const label = args[0];
        const run = wrapCallback(typeof label === 'function' ? label.name : String(label));
        args[index] = function (this: unknown, ...values: unknown[]): unknown {
          return run(values, callback.length, (callArgs) => Reflect.apply(callback, this, callArgs));
        };
      }
      return Reflect.apply(target, thisArg, args);
    },
    get(target, key) {
      const member: unknown = Reflect.get(target, key);
      if (typeof member !== 'function') return member;
      switch (key) {
        case 'only':
          return process.env.CI ? disabledOnly : wrapBunRegistration(member, wrapCallback, target);
        case 'skip':
        case 'todo':
        case 'failing':
        case 'concurrent':
        case 'serial':
          return wrapBunRegistration(member, wrapCallback, target);
        case 'each':
        case 'if':
        case 'skipIf':
        case 'todoIf':
        case 'failingIf':
        case 'concurrentIf':
        case 'serialIf':
          return new Proxy(member, {
            apply(factory, _factoryReceiver: unknown, factoryArgs: unknown[]) {
              const chosen: unknown = Reflect.apply(factory, target, factoryArgs);
              if (typeof chosen !== 'function') {
                throw new TypeError(`bun:test ${String(key)}() returned no registration function`);
              }
              return wrapBunRegistration(chosen, wrapCallback, target);
            },
          });
        default:
          return member;
      }
    },
  });
}
