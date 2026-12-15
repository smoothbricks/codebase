import { lease_look_at, lease_remaining_ms } from '@smoothbricks/exec-schedule/pool-kernel';
import type { tags } from 'typia';

/** Peer wait classes from specs/cowshed/05_gateway.md, "Deadlines". */
export const CONTROL_MS = 5_000;
export const REAP_MS = 5_000;
export const HEARTBEAT_MS = 5_000;
export const HEARTBEAT_SILENCE_MS = 15_000;

/** The CPU pool's actor-authored progress, shared by its server and lease client. */
export interface CpuLeaseProgress {
  ok: true;
  progress: number;
}

/**
 * The CPU pool's queue acknowledgement, shared by its server and lease client. `server` is the pid of the process the
 * pool runs in, so a wait that falls silent names the process to look at.
 */
export interface CpuLeaseQueued {
  ok: true;
  lease: 'queued';
  server: number & tags.Type<'uint32'>;
}

type CpuWaitState =
  { kind: 'sending' } | { kind: 'waiting'; at: number; last: string; sequence: number; server: number | null };

/** A failed wait, not a failed command: expiry ends this client's admission only. */
export interface CpuWaitFailure {
  code: 'TIMEOUT' | 'SILENT';
  boundMs: number;
  elapsedMs: number;
  last: string;
  /** The last advancing heartbeat sequence the client read; 0 before the first. */
  sequence: number;
  /** The pool's pid as its queue acknowledgement named it; null before one, or from a pool that names none. */
  server: number | null;
}

/** An expired CPU wait as its client keeps it: the failure, and the socket of the pool it waited on. */
export interface CpuWaitRow extends CpuWaitFailure {
  socket: string;
}

/** Pure CPU admission policy; its injected monotonic clock performs no I/O or scheduling. */
export class CpuLeaseWait {
  private readonly started: number;
  private state: CpuWaitState = { kind: 'sending' };
  /** When the client last looked at its wait or read a frame of it. */
  private looked: number;

  constructor(private readonly now: () => number = () => performance.now()) {
    this.started = now();
    this.looked = this.started;
  }

  /** The kernel took the complete request; only peer silence bounds the answer from here. */
  sent(): void {
    this.looked = this.now();
    if (this.state.kind === 'sending') {
      this.state = { kind: 'waiting', at: this.now(), last: 'request sent', sequence: 0, server: null };
    }
  }

  /**
   * A queue entry proves actor progress, not a deadline for returning a token. It names the pool's pid when the pool
   * says it.
   */
  queued(server: number | null): void {
    this.sent();
    if (this.state.kind === 'waiting') {
      this.state = { ...this.state, at: this.now(), last: 'queued', server };
    }
  }

  /** Only an advancing actor sequence renews silence; duplicate or invalid progress proves nothing. */
  heartbeat(sequence: number): boolean {
    this.sent();
    if (this.state.kind !== 'waiting' || !Number.isSafeInteger(sequence) || sequence <= this.state.sequence)
      return false;
    this.state = { ...this.state, at: this.now(), last: `heartbeat ${sequence}`, sequence };
    return true;
  }

  /**
   * The client looks at its wait before judging it. A look later than the silence bound plus a heartbeat
   * after its previous look or frame means the client's own event loop did not run (a loaded host), so
   * what the pool sent meanwhile is unread: the pool gets one heartbeat more from now (05_gateway.md
   * "Deadlines"). A client that looks in time judges the pool at the bound.
   */
  look(): void {
    const now = this.now();
    if (this.state.kind === 'waiting') {
      this.state = { ...this.state, at: lease_look_at(this.state.at, now, this.looked) };
    }
    this.looked = now;
  }

  /** Milliseconds until the current phase's bound, clipped at zero. */
  remainingMs(): number {
    const due = this.state.kind === 'sending' ? this.started + CONTROL_MS : this.state.at + HEARTBEAT_SILENCE_MS;
    return lease_remaining_ms(due, this.now());
  }

  /** No total queue age exists: an advancing heartbeat keeps the wait alive indefinitely. */
  expired(): CpuWaitFailure | null {
    if (this.remainingMs() > 0) return null;
    const elapsedMs = this.now() - this.started;
    if (this.state.kind === 'sending') {
      const last = 'connecting or sending request';
      return { code: 'TIMEOUT', boundMs: CONTROL_MS, elapsedMs, last, sequence: 0, server: null };
    }
    const { last, sequence, server } = this.state;
    return { code: 'SILENT', boundMs: HEARTBEAT_SILENCE_MS, elapsedMs, last, sequence, server };
  }
}
