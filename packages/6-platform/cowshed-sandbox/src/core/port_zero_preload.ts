// CoWShed port-0 preload script and Node/Bun loader option builder.
// Embeds the exact canonical `cowshed-core/src/port_zero.cjs` verbatim.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import type { UnsafeLoaderPathError } from './policy.js';
import { err, ok, type Result } from './result.js';

/** Canonical filename of the port-0 preload script inside the sandbox state directory. */
export const PORT_ZERO_PRELOAD_NAME = 'port-zero.cjs';

/** Exact canonical CoWShed `port-zero.cjs` preload script. */
export const PORT_ZERO_PRELOAD_CJS: string =
  "'use strict';\n// cowshed's port-0 preload (specs/cowshed/04_sandbox.md, \"A sandboxed job binds its listeners in its block\").\n//\n// On macOS a job may connect only to its workspace's port block, so a listener on an OS-picked port binds but nothing in\n// the workspace can reach it. Every job runs Node with `NODE_OPTIONS=--require=<this file>` and Bun with\n// `BUN_OPTIONS=--preload=<this file>`; this file then gives every port-0 listen a free port of the block instead, and\n// rewrites a child's `--inspect…=<host>:0` argument to one, because the inspector binds natively where no listen() is seen.\n(() => {\n  const loaded = Symbol.for('cowshed.portZero');\n  if (globalThis[loaded]) return;\n  globalThis[loaded] = true;\n\n  const baseText = process.env.COWSHED_PORT_BASE;\n  const sizeText = process.env.COWSHED_PORT_BLOCK_SIZE;\n  // Outside a workspace, and on Linux, whose workspaces own a private loopback, no block is exported: nothing to do.\n  if (baseText === undefined && sizeText === undefined) return;\n  const base = Number(baseText);\n  const size = Number(sizeText);\n  if (\n    !/^[0-9]+$/.test(baseText ?? '') ||\n    !/^[0-9]+$/.test(sizeText ?? '') ||\n    size < 2 ||\n    (size & (size - 1)) !== 0 ||\n    base % size !== 0 ||\n    base + size > 65536\n  ) {\n    throw new Error(\n      `cowshed: COWSHED_PORT_BASE=${baseText ?? '(unset)'} COWSHED_PORT_BLOCK_SIZE=${sizeText ?? '(unset)'} is not a port block`,\n    );\n  }\n\n  // `base` is the gateway's own listener, and an even offset is the session port only the holder of the service port\n  // below it binds (08_testing.md, the block's claim protocol): the candidates are the odd-offset service ports\n  // `base+size-1, base+size-3, … base+1`, highest first, so tool-internal listeners stay away from a test's fixtures,\n  // which scan up. Each process and thread starts at its own offset so the processes sharing a block start apart, and\n  // every candidate handed out moves the cursor past it: a caller that binds, closes and passes the number on\n  // (probe-then-reuse) never gets the same port twice from one process.\n  const count = size / 2;\n  const { threadId } = require('node:worker_threads');\n  let cursor = (process.pid + threadId) % count;\n  /** One allocation: `next()` yields the next candidate, `last` is true once every candidate has been tried. */\n  const sweep = () => {\n    let tried = 0;\n    return {\n      next() {\n        const port = base + size - 1 - 2 * cursor;\n        cursor = (cursor + 1) % count;\n        tried += 1;\n        return port;\n      },\n      get last() {\n        return tried >= count;\n      },\n    };\n  };\n  const inUse = (error) => error !== null && typeof error === 'object' && error.code === 'EADDRINUSE';\n  const isZero = (port) => port === 0 || port === '0' || port === null || port === undefined;\n\n  // `--inspect=127.0.0.1:0`, `--inspect-brk=0`, `--inspect-wait=ws://localhost:0/x`, `--inspect-port=0`.\n  const inspectZero = /^(--inspect(?:-brk|-wait|-port)?=(?:.*:)?)0(\\/.*)?$/;\n  const { basename } = require('node:path');\n  /**\n   * `args` (argv after argv[0]) with each port-0 inspector option of a Node or Bun `program` given a probed port of the\n   * block, or `args` itself. Only an argument that is certainly the runtime's own option changes. The scan walks the\n   * leading `=`-joined options (and, for Bun, one `test` or `run` subcommand) and stops at the first bare flag,\n   * whose operand it cannot know, at the entrypoint and at `--`. Everything from there on is passed unchanged: an\n   * option's operand, the child's own arguments, every other program's. An inspector text past the stop is named on\n   * stderr, because it keeps port 0 and nothing in the workspace can connect to it.\n   */\n  const rewrite = (program, args, probe) => {\n    const name = typeof program === 'string' ? basename(program) : '';\n    const self = program === process.execPath;\n    const bun = name === 'bun' || (self && process.versions.bun !== undefined);\n    if (!bun && name !== 'node' && !self) return args;\n    let subcommand = bun;\n    let end = 0;\n    let stopper;\n    for (; end < args.length; end++) {\n      const arg = args[end];\n      if (typeof arg !== 'string') {\n        stopper = 'a non-string argument';\n        break;\n      }\n      if (arg === '--') {\n        stopper = '`--`';\n        break;\n      }\n      if (arg.startsWith('-')) {\n        if (arg.includes('=')) continue;\n        stopper = `the bare flag \\`${arg}\\`, whose operand the preload cannot know`;\n        break;\n      }\n      if (subcommand && (arg === 'test' || arg === 'run')) {\n        subcommand = false;\n        continue;\n      }\n      stopper = `the entrypoint \\`${arg}\\``;\n      break;\n    }\n    const unmapped = args.slice(end).find((arg) => typeof arg === 'string' && inspectZero.test(arg));\n    if (unmapped !== undefined) {\n      process.stderr.write(\n        `cowshed: ${unmapped} for ${program} was not mapped into the workspace port block: the scan of its runtime ` +\n          `options stopped at ${stopper}. If it is the runtime's own inspector option it keeps port 0, which nothing in ` +\n          'the workspace can connect to: put it before that point with every option before it joined with `=` ' +\n          '(`--flag=value`), or grant the workspace --loopback-any.\\n',\n      );\n    }\n    if (!args.slice(0, end).some((arg) => inspectZero.test(arg))) return args;\n    return args.map((arg, index) =>\n      index < end ? arg.replace(inspectZero, (_, head, tail) => `${head}${probe()}${tail ?? ''}`) : arg,\n    );\n  };\n\n  if (process.versions.bun !== undefined) {\n    // Bun's node:net and node:http listen through these globals, so they cover every Bun listener.\n    const remap = (bind) =>\n      function (options, ...rest) {\n        if (options === null || typeof options !== 'object' || options.unix !== undefined) {\n          return bind.call(this, options, ...rest);\n        }\n        if (options.port !== 0 && options.port !== '0') return bind.call(this, options, ...rest);\n        const ports = sweep();\n        for (;;) {\n          // A derived object keeps the caller's handlers and getters, prototype included.\n          const placed = Object.create(options, { port: { value: ports.next(), enumerable: true } });\n          try {\n            return bind.call(this, placed, ...rest);\n          } catch (error) {\n            if (!inUse(error) || ports.last) throw error;\n          }\n        }\n      };\n    const listen = Bun.listen;\n    Bun.serve = remap(Bun.serve);\n    Bun.listen = remap(listen);\n    const probe = () => {\n      const ports = sweep();\n      for (;;) {\n        const port = ports.next();\n        try {\n          listen({ hostname: '127.0.0.1', port, socket: { data() {} } }).stop(true);\n          return port;\n        } catch (error) {\n          if (!inUse(error) || ports.last) throw error;\n        }\n      }\n    };\n    const spawn = Bun.spawn;\n    Bun.spawn = function (command, ...rest) {\n      const cmd = Array.isArray(command) ? command : command?.cmd;\n      if (Array.isArray(cmd) && cmd.length > 0) {\n        const tail = cmd.slice(1);\n        const args = rewrite(cmd[0], tail, probe);\n        if (args !== tail) {\n          const placed = [cmd[0], ...args];\n          return spawn.call(this, Array.isArray(command) ? placed : { ...command, cmd: placed }, ...rest);\n        }\n      }\n      return spawn.call(this, command, ...rest);\n    };\n    return;\n  }\n\n  const net = require('node:net');\n  const listen = net.Server.prototype.listen;\n  /** The arguments of a port-0 TCP listen, rebuilt for a chosen port, or null for any other listen. */\n  const plan = (args) => {\n    const [first] = args;\n    if (first !== null && typeof first === 'object') {\n      // listen(options[, cb]); a handle, a descriptor or a path is not a TCP port.\n      if (!('port' in first) || !isZero(first.port)) return null;\n      if (\n        first.path !== undefined ||\n        first.fd !== undefined ||\n        first.handle !== undefined ||\n        first._handle !== undefined\n      ) {\n        return null;\n      }\n      return { callback: typeof args[1] === 'function' ? args[1] : undefined, args: (port) => [{ ...first, port }] };\n    }\n    // listen([port[, host[, backlog]]][, cb]) with the port absent or zero.\n    if (typeof first !== 'function' && !isZero(first)) return null;\n    const rest = typeof first === 'function' ? args : args.slice(1);\n    const callback = typeof rest[rest.length - 1] === 'function' ? rest[rest.length - 1] : undefined;\n    const positional = callback === undefined ? rest : rest.slice(0, -1);\n    return { callback, args: (port) => [port, ...positional] };\n  };\n  net.Server.prototype.listen = function (...args) {\n    const placed = plan(args);\n    if (placed === null) return listen.apply(this, args);\n    if (placed.callback !== undefined) this.once('listening', placed.callback);\n    const ports = sweep();\n    const attempt = () => {\n      // A failed listen reports on 'error' a tick later; an in-use candidate is taken back and the next one tried, so\n      // the caller sees only the listen that succeeded or the last candidate's own error.\n      const owned = Object.hasOwn(this, 'emit');\n      const emit = this.emit;\n      const restore = () => {\n        if (owned) this.emit = emit;\n        else delete this.emit;\n      };\n      this.emit = function (event, ...payload) {\n        if (event === 'error' || event === 'listening') {\n          restore();\n          if (event === 'error' && inUse(payload[0]) && !ports.last) {\n            attempt();\n            return true;\n          }\n        }\n        return emit.call(this, event, ...payload);\n      };\n      try {\n        listen.apply(this, placed.args(ports.next()));\n      } catch (error) {\n        restore();\n        throw error;\n      }\n    };\n    attempt();\n    return this;\n  };\n\n  const probe = () => {\n    // Node has no synchronous listen, and spawn() is synchronous: a bare handle's bind and listen show the port is free.\n    // libuv defers a bind's EADDRINUSE to the listen that follows it, so only the listen's status counts.\n    const { TCP, constants: tcp } = process.binding('tcp_wrap');\n    const addressInUse = -require('node:os').constants.errno.EADDRINUSE;\n    const ports = sweep();\n    for (;;) {\n      const port = ports.next();\n      const handle = new TCP(tcp.SERVER);\n      let syscall = 'bind';\n      let status = handle.bind('127.0.0.1', port);\n      if (status === 0) {\n        syscall = 'listen';\n        status = handle.listen(1);\n      }\n      handle.close();\n      if (status === 0) return port;\n      if (status !== addressInUse || ports.last) {\n        const code = require('node:util').getSystemErrorName(status);\n        throw Object.assign(new Error(`${syscall} ${code} 127.0.0.1:${port}`), {\n          code,\n          errno: status,\n          syscall,\n          address: '127.0.0.1',\n          port,\n        });\n      }\n    }\n  };\n  const { ChildProcess } = require('node:child_process');\n  const spawn = ChildProcess.prototype.spawn;\n  ChildProcess.prototype.spawn = function (options) {\n    if (options !== null && typeof options === 'object' && Array.isArray(options.args) && options.args.length > 0) {\n      const [argv0, ...rest] = options.args;\n      const args = rewrite(options.file, rest, probe);\n      if (args !== rest) return spawn.call(this, { ...options, args: [argv0, ...args] });\n    }\n    return spawn.call(this, options);\n  };\n})();\n";

export type LoaderOptionsPair = readonly [readonly ['NODE_OPTIONS', string], readonly ['BUN_OPTIONS', string]];

/** @checkfree */
function isAsciiWhitespace(code: Int32): NoThrow<CheckFree<Steady<boolean>>> {
  return (
    code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d || code === 0x0b || code === 0x0c || code === 0xa0
  );
}

/**
 * Validate a preload path for `NODE_OPTIONS` / `BUN_OPTIONS`: refuses empty, whitespace,
 * single quotes, double quotes, backslashes, and NUL bytes.
 */
/** @checkfree */
export function validateLoaderPath(preloadPath: string): NoThrow<CheckFree<Result<string, UnsafeLoaderPathError>>> {
  const len: Int32 = preloadPath.length | 0;
  if (len === 0) {
    return err({
      code: 'UnsafeLoaderPath',
      path: preloadPath,
      message: `${preloadPath} cannot be named in NODE_OPTIONS or BUN_OPTIONS: path is empty`,
    });
  }
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const c: Int32 = preloadPath.charCodeAt(i) | 0;
    if (c === 0 || isAsciiWhitespace(c) || c === 0x22 || c === 0x27 || c === 0x5c) {
      return err({
        code: 'UnsafeLoaderPath',
        path: preloadPath,
        message: `${preloadPath} cannot be named in NODE_OPTIONS or BUN_OPTIONS, which split on whitespace and do not unquote alike`,
      });
    }
  }
  return ok(preloadPath);
}

/**
 * Return the one-word loader options for Node and Bun:
 * `[['NODE_OPTIONS', `--require=${path}`], ['BUN_OPTIONS', `--preload=${path}`]]`.
 */
/** @checkfree */
export function loaderOptions(preloadPath: string): CheckFree<Result<LoaderOptionsPair, UnsafeLoaderPathError>> {
  const check = validateLoaderPath(preloadPath);
  if (!check.ok) return check;
  return ok([
    ['NODE_OPTIONS', `--require=${check.value}`],
    ['BUN_OPTIONS', `--preload=${check.value}`],
  ]);
}

/** Append a loader option to an existing `NODE_OPTIONS` / `BUN_OPTIONS` string. */
/** @checkfree */
export function appendLoaderOption(existing: string | undefined, option: string): NoThrow<CheckFree<string>> {
  if (existing === undefined || existing.length === 0) {
    return option;
  }
  return `${existing} ${option}`;
}
