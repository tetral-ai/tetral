import type { ProviderGatewayMetricsRegistry } from "./metrics.js";

export interface TurnAdmissionLimits {
  readonly maxConcurrentTurns: number;
  readonly maxQueuedTurns: number;
  readonly maxQueuedBytes: number;
  readonly maxQueueWaitMs: number;
}

export const DefaultTurnAdmissionLimits: TurnAdmissionLimits = {
  maxConcurrentTurns: 16,
  maxQueuedTurns: 32,
  maxQueuedBytes: 64 * 1024 * 1024,
  maxQueueWaitMs: 15_000,
};

export type TurnRefusal = "cancelled" | "timed_out" | "overflow" | "binding_expired" | "shutdown_drained";
export type TurnQueueOutcome = "admitted" | TurnRefusal;

export type TurnAdmission =
  | { readonly outcome: "admitted"; readonly release: () => void }
  | { readonly outcome: TurnRefusal };

export interface ArrivingTurn {
  readonly workspaceId: string;
  readonly requestBytes: () => number;
  readonly abortSignal: AbortSignal;
  readonly remainingMs: number;
  readonly bindingHolds: () => boolean;
}

interface WorkspaceShare {
  active: number;
  queuedBytes: number;
  lastGrant: number;
  readonly waiters: Set<Waiter>;
}

interface Waiter {
  readonly turn: ArrivingTurn;
  readonly share: WorkspaceShare;
  readonly bytes: number;
  readonly since: number;
  readonly settle: (admission: TurnAdmission) => void;
}

export class TurnAdmissionQueue {
  private inFlight = 0;
  private queuedBytes = 0;
  private grants = 0;
  private closed = false;
  private readonly waiters = new Set<Waiter>();
  private readonly shares = new Map<string, WorkspaceShare>();
  private readonly workspaceQueuedTurns: number;
  private readonly workspaceQueuedBytes: number;

  constructor(
    private readonly limits: TurnAdmissionLimits,
    private readonly metrics: ProviderGatewayMetricsRegistry,
    private readonly clock: () => number,
  ) {
    const { maxQueuedTurns, maxQueuedBytes } = limits;
    this.workspaceQueuedTurns = maxQueuedTurns < 2 ? maxQueuedTurns : maxQueuedTurns - 1;
    this.workspaceQueuedBytes = maxQueuedTurns < 2 ? maxQueuedBytes : maxQueuedBytes - Math.floor(maxQueuedBytes / maxQueuedTurns);
    observe(() => metrics.setTurnLimit(limits.maxConcurrentTurns));
    observe(() => metrics.setOldestQueuedTurn(() => this.oldestWaitMs()));
  }

  admit(turn: ArrivingTurn): Promise<TurnAdmission> {
    if (this.closed) return this.refused("shutdown_drained");
    if (turn.abortSignal.aborted) return this.refused("cancelled");
    if (this.waiters.size === 0 && this.inFlight < this.limits.maxConcurrentTurns) {
      return Promise.resolve({ outcome: "admitted", release: this.take(this.shareOf(turn.workspaceId)) });
    }
    const share = this.shares.get(turn.workspaceId);
    if (this.waiters.size >= this.limits.maxQueuedTurns || (share?.waiters.size ?? 0) >= this.workspaceQueuedTurns) {
      return this.refused("overflow");
    }
    const bytes = turn.requestBytes();
    if (this.queuedBytes + bytes > this.limits.maxQueuedBytes || (share?.queuedBytes ?? 0) + bytes > this.workspaceQueuedBytes) {
      return this.refused("overflow");
    }
    return this.wait(turn, this.shareOf(turn.workspaceId), bytes);
  }

  close(): void {
    this.closed = true;
    for (const waiter of [...this.waiters]) this.leave(waiter, "shutdown_drained");
  }

  private wait(turn: ArrivingTurn, share: WorkspaceShare, bytes: number): Promise<TurnAdmission> {
    return new Promise((resolve) => {
      const waiter: Waiter = {
        turn,
        share,
        bytes,
        since: this.clock(),
        settle: (admission) => {
          clearTimeout(timer);
          turn.abortSignal.removeEventListener("abort", cancelled);
          resolve(admission);
        },
      };
      const cancelled = (): void => this.leave(waiter, "cancelled");
      const timer = setTimeout(
        () => this.leave(waiter, "timed_out"),
        Math.max(0, Math.min(this.limits.maxQueueWaitMs, turn.remainingMs)),
      );
      turn.abortSignal.addEventListener("abort", cancelled, { once: true });
      this.waiters.add(waiter);
      share.waiters.add(waiter);
      this.queuedBytes += bytes;
      share.queuedBytes += bytes;
      this.observeQueue();
    });
  }

  private leave(waiter: Waiter, outcome: TurnRefusal): void {
    if (this.dequeue(waiter, outcome)) waiter.settle({ outcome });
  }

  private dequeue(waiter: Waiter, outcome: TurnQueueOutcome): boolean {
    if (!this.waiters.delete(waiter)) return false;
    waiter.share.waiters.delete(waiter);
    this.queuedBytes -= waiter.bytes;
    waiter.share.queuedBytes -= waiter.bytes;
    if (this.waiters.size === 0) this.forgetIdleShares();
    this.observeQueue();
    observe(() => this.metrics.turnLeftQueue(outcome, (this.clock() - waiter.since) / 1000));
    return true;
  }

  private refused(outcome: TurnRefusal): Promise<TurnAdmission> {
    observe(() => this.metrics.turnNotQueued(outcome));
    return Promise.resolve({ outcome });
  }

  private shareOf(workspaceId: string): WorkspaceShare {
    let share = this.shares.get(workspaceId);
    if (share === undefined) {
      share = { active: 0, queuedBytes: 0, lastGrant: 0, waiters: new Set() };
      this.shares.set(workspaceId, share);
    }
    return share;
  }

  private forgetIdleShares(): void {
    for (const [workspaceId, share] of this.shares) {
      if (share.active === 0) this.shares.delete(workspaceId);
    }
  }

  private take(share: WorkspaceShare): () => void {
    this.inFlight += 1;
    share.active += 1;
    share.lastGrant = ++this.grants;
    observe(() => this.metrics.turnAdmitted(this.inFlight));
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.inFlight -= 1;
      share.active -= 1;
      observe(() => this.metrics.turnReleased(this.inFlight));
      if (this.waiters.size === 0) this.forgetIdleShares();
      this.grantWaiting();
    };
  }

  private grantWaiting(): void {
    while (this.inFlight < this.limits.maxConcurrentTurns) {
      const waiter = this.nextWaiter();
      if (waiter === undefined) return;
      if (!waiter.turn.bindingHolds()) {
        this.leave(waiter, "binding_expired");
        continue;
      }
      const release = this.take(waiter.share);
      this.dequeue(waiter, "admitted");
      waiter.settle({ outcome: "admitted", release });
    }
  }

  private nextWaiter(): Waiter | undefined {
    let next: WorkspaceShare | undefined;
    for (const share of this.shares.values()) {
      if (share.waiters.size === 0) continue;
      if (
        next === undefined ||
        share.active < next.active ||
        (share.active === next.active && share.lastGrant < next.lastGrant)
      ) {
        next = share;
      }
    }
    const [oldest] = next?.waiters ?? [];
    return oldest;
  }

  private oldestWaitMs(): number {
    const [oldest] = this.waiters;
    return oldest === undefined ? 0 : this.clock() - oldest.since;
  }

  private observeQueue(): void {
    observe(() => this.metrics.setQueuedTurns(this.waiters.size, this.queuedBytes));
  }
}

function observe(report: () => void): void {
  try { report(); } catch { }
}
