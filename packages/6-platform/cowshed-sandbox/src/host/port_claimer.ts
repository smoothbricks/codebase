// Kernel-backed macOS port-block claimer using `PortBlockBitset` (`ctz32`)
// and real `node:net` TCP binds on `127.0.0.1`.
// Keeps the `base` anchor port bound until `release()` and closes `base+1..base+size-1` so child
// processes can bind them via `port-zero.cjs` / `COWSHED_PORT_BASE`.

import { createServer, type Server } from 'node:net';
import type { Int32 } from '@scriptc/types';
import {
  macosPortBlockCandidates,
  NEW_PORT_BLOCK_SIZE,
  type PortAllocation,
  type PortBlock,
  PortBlockBitset,
  portBlockLast,
} from '../core/port_block.js';
import { err, ok, type Result } from '../core/result.js';

export interface PortClaimError {
  readonly code: 'PortBlocksExhausted' | 'PortBindFailed';
  readonly message: string;
  readonly port?: number;
}

export interface ClaimedPortBlock {
  readonly block: PortBlock;
  readonly slot: number;
  release(): Promise<void>;
}

export interface ClaimPortBlockOptions {
  /** Power-of-two block size (default `NEW_PORT_BLOCK_SIZE = 64`). */
  readonly size?: number;
  /** Scan from highest candidate down (defaults to `true` for `'fixture'`, `false` for `'host'`). */
  readonly fromEnd?: boolean;
  /** Optional shared `PortBlockBitset` across in-process claimants for O(1) slot coordination. */
  readonly bitset?: PortBlockBitset;
}

function getErrnoCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) {
    return undefined;
  }
  const { code } = error;
  return typeof code === 'string' ? code : undefined;
}

function bindLoopbackPort(port: Int32): Promise<Result<Server, { readonly code: string; readonly message: string }>> {
  // smoo-lint-ignore WAIT-PROMISE -- WHY unbounded: local loopback bind(2)/listen(2) settles immediately from the kernel with listening or error
  return new Promise((resolve) => {
    const server = createServer();
    server.unref();
    const onError = (error: Error): void => {
      server.removeListener('listening', onListening);
      const code = getErrnoCode(error) ?? 'UNKNOWN';
      resolve(err({ code, message: error.message }));
    };
    const onListening = (): void => {
      server.removeListener('error', onError);
      resolve(ok(server));
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen({ host: '127.0.0.1', port, exclusive: true });
  });
}

function closeServer(server: Server): Promise<void> {
  // smoo-lint-ignore WAIT-PROMISE -- WHY unbounded: local loopback anchor server accepts no client connections and closes its fd immediately
  return new Promise((resolve) => {
    server.close(() => resolve());
  });
}

async function closeAllServers(servers: readonly Server[]): Promise<void> {
  for (let i: Int32 = 0; i < (servers.length | 0); i = (i + 1) | 0) {
    await closeServer(servers[i]);
  }
}

/**
 * Probe candidate blocks in `allocation` using `PortBlockBitset` (`ctz32`) and real kernel TCP binds
 * across every port in the candidate (`base..=base+size-1`).
 */
export async function claimKernelPortBlock(
  allocation: PortAllocation = 'fixture',
  options?: ClaimPortBlockOptions,
): Promise<Result<ClaimedPortBlock, PortClaimError>> {
  const size: Int32 = (options?.size ?? NEW_PORT_BLOCK_SIZE) | 0;
  const candidates = macosPortBlockCandidates(allocation, size);
  const total: Int32 = candidates.length | 0;
  if (total === 0) {
    return err({
      code: 'PortBlocksExhausted',
      message: `no valid port-block candidates exist in allocation ${allocation} for size ${String(size)}`,
    });
  }

  const fromEnd = options?.fromEnd ?? allocation === 'fixture';
  const sharedBitset = options?.bitset;
  const probeBitset = new PortBlockBitset(total);
  if (sharedBitset !== undefined) {
    for (let i: Int32 = 0; i < total; i = (i + 1) | 0) {
      if (sharedBitset.isOccupied(i)) {
        probeBitset.markOccupied(i);
      }
    }
  }

  while (true) {
    const slot: Int32 = fromEnd ? probeBitset.allocateLastFree() : probeBitset.allocateFirstFree();
    if (slot < 0) {
      return err({
        code: 'PortBlocksExhausted',
        message: `every port block of size ${String(size)} in allocation ${allocation} has at least one port in use`,
      });
    }
    if (sharedBitset !== undefined && !sharedBitset.markOccupied(slot)) {
      continue;
    }

    const block = candidates[slot];
    const endPort: Int32 = portBlockLast(block);
    const bound: Server[] = [];
    let busy = false;
    let fatalError: PortClaimError | null = null;

    for (let port: Int32 = block.base | 0; port <= endPort; port = (port + 1) | 0) {
      const bindRes = await bindLoopbackPort(port);
      if (bindRes.ok) {
        bound.push(bindRes.value);
      } else if (bindRes.error.code === 'EADDRINUSE' || bindRes.error.code === 'EACCES') {
        busy = true;
        break;
      } else {
        fatalError = {
          code: 'PortBindFailed',
          port,
          message: `failed to probe port ${String(port)} in block ${String(block.base)}+${String(block.size)}: ${bindRes.error.code} ${bindRes.error.message}`,
        };
        break;
      }
    }

    if (fatalError !== null) {
      await closeAllServers(bound);
      if (sharedBitset !== undefined) {
        sharedBitset.release(slot);
      }
      return err(fatalError);
    }

    if (busy) {
      await closeAllServers(bound);
      if (sharedBitset !== undefined) {
        sharedBitset.release(slot);
      }
      continue;
    }

    const anchor = bound[0];
    const serviceServers = bound.slice(1);
    await closeAllServers(serviceServers);

    let released = false;
    return ok({
      block,
      slot,
      async release(): Promise<void> {
        if (released) return;
        released = true;
        await closeServer(anchor);
        if (sharedBitset !== undefined) {
          sharedBitset.release(slot);
        }
      },
    });
  }
}
