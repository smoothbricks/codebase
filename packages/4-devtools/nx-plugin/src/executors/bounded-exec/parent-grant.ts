import { takeParentCpuTokens, type TokenGrant } from './cpu-pool.js';
import type { CpuWaitRow } from './lease-wait.js';
import type { MemoryModel } from './pool-admission.js';
import type { InheritedCpuPool } from './pool-environment.js';

/**
 * What a run asks its parent's CPU pool and says of the answer. How many tokens the pool lends, how long the run waits
 * and what it is charged are values that differ between runs of one task key; what a token count does to the command is
 * `runner-sizing.ts`'s, keyed (README, "Bounded exec key").
 */

/** Tokens a parent pool lent, held until released. */
export type GrantedTokens = Extract<TokenGrant, { granted: true }>;

/** The parent pool's answer to a run: a grant, a refusal that fails the run, or neither, and what to say of it. */
export interface ParentGrant {
  readonly grant: GrantedTokens | null;
  /** A pool that answered and refused is a live budget, and the run fails rather than run beside it. */
  readonly refusal: string | null;
  readonly wait: CpuWaitRow | undefined;
  /** What the run says, in order. */
  readonly said: readonly string[];
}

/** What a run asks for: its count, its tagged memory model (or legacy charge), optional floor & lock set, and flags. */
export interface Ask {
  readonly want: number;
  readonly memory?: MemoryModel | null | undefined;
  readonly charge?: number | null | undefined;
  /** The tokens the task was lent when its recorded peak was measured (used only with legacy `charge`). */
  readonly parallelism?: number | null | undefined;
  readonly floorBytes?: number | undefined;
  readonly lockIds?: readonly string[] | undefined;
  readonly alone: boolean;
  readonly task: string | undefined;
  /** Its cases each ask the pool for a token of their own (case-gate.ts). */
  readonly gated: boolean;
  /** Optional abort signal to withdraw a queued wait cleanly on caller cancellation. */
  readonly withdrawn?: AbortSignal | undefined;
}

/**
 * Ask the parent pool for the run's tokens. A run that inherits no pool runs as asked and says nothing; a pool whose
 * endpoint is gone (its holder exited) lends nothing, and the run goes on as asked.
 */
export async function askParentPool(inherited: InheritedCpuPool | null, ask: Ask): Promise<ParentGrant> {
  if (inherited === null) {
    return { grant: null, refusal: null, wait: undefined, said: [] };
  }
  const memory: MemoryModel | number | null = ask.memory !== undefined ? ask.memory : (ask.charge ?? null);
  const answer = await takeParentCpuTokens(inherited, ask.want, memory, {
    parallelism: ask.memory !== undefined ? undefined : (ask.parallelism ?? undefined),
    floorBytes: ask.floorBytes,
    lockIds: ask.lockIds,
    alone: ask.alone ? true : undefined,
    task: ask.task,
    gated: ask.gated ? true : undefined,
    withdrawn: ask.withdrawn,
  });
  if (answer.granted) {
    return { grant: answer, refusal: null, wait: undefined, said: [] };
  }
  if (answer.cause === 'absent') {
    return {
      grant: null,
      refusal: null,
      wait: undefined,
      said: [`cowshed: cpu-pool parent pool absent: ${answer.reason}; running the command as asked\n`],
    };
  }
  return { grant: null, refusal: answer.reason, wait: answer.wait, said: [] };
}

/** What a run says once its grant is in hand. */
export function describeGrant(
  grant: GrantedTokens,
  run: { waitedMs: number; want: number; runner: string; charge: number | null },
): string[] {
  const said = [
    `cowshed: cpu-pool wait done elapsed=${run.waitedMs}ms status=ok tokens=${grant.tokens}/${run.want} runner=${run.runner} memory=${run.charge ?? 'none'}${grant.charged !== null && grant.charged !== run.charge ? ` charged=${grant.charged}` : ''}\n`,
  ];
  if (grant.oversized !== null) {
    const shown = grant.charged ?? run.charge;
    said.push(
      `cowshed: cpu-pool granted while nothing else holds memory: this task's last peak of ${shown} bytes alone exceeds the run's ${grant.oversized.memory} bytes\n`,
    );
  }
  return said;
}
