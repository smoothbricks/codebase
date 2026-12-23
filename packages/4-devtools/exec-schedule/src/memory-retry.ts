import type { Acyclic, CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import { killed_from_outside } from './pool-kernel.js';

/**
 * Outside OOM-kill classification and single alone-retry helper backed directly by the Bend2-proven
 * `pool-kernel`.
 */

export interface RunOutcome extends Acyclic {
  success: boolean;
  terminalOutput: string;
  killedForMemory?: boolean;
}

export interface Ending extends Acyclic {
  readonly sentSignal: boolean;
  readonly bounded: boolean;
  readonly exitSignal: NodeJS.Signals | null;
  readonly code: number;
}

/** @checkfree */
export function killedFromOutside(ending: Ending): NoThrow<CheckFree<Steady<boolean>>> {
  return killed_from_outside(
    ending.sentSignal,
    ending.bounded,
    ending.exitSignal === 'SIGKILL',
    Math.max(0, Math.floor(ending.code)),
  );
}

export async function runUntilNotKilledForMemory(
  run: (alone: boolean) => Promise<RunOutcome>,
  pooled: boolean,
  task: string | undefined,
): Promise<RunOutcome> {
  const first = await run(false);
  if (first.killedForMemory !== true || !pooled) {
    return first;
  }
  const note = `cowshed: the kernel killed the command for memory (a SIGKILL this executor did not send${
    task === undefined ? '' : `: ${task}`
  }); running it once more, alone in its run's pool\n`;
  process.stderr.write(note);
  const again = await run(true);
  return {
    success: again.success,
    terminalOutput: `${first.terminalOutput}${note}${again.terminalOutput}`,
    ...(again.killedForMemory === true ? { killedForMemory: true } : {}),
  };
}
