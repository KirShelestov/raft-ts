import type { LeaseCommand, LogIndex, OperationResult } from "./types.js";

export interface LeaseRecord {
  readonly ownerId: string;
  readonly version: LogIndex;
  readonly recoveryTtlMs: number;
}

export class LeaseStateMachine {
  private readonly leases = new Map<string, LeaseRecord>();
  private readonly retired = new Set<string>();

  apply(entry: LeaseCommand, index: LogIndex): OperationResult {
    const { key } = entry.command;
    const current = this.leases.get(key);
    if (entry.kind === "lease-expire") {
      if (current?.version === entry.command.version) {
        this.retired.add(current.ownerId);
        this.leases.delete(key);
      }
      return { error: null };
    }
    const { owner_id: ownerId } = entry.command;
    if (entry.kind === "lease-release") {
      if (current?.ownerId !== ownerId) return { error: "owner_retired" };
      if (current.version !== entry.command.version) return { error: "lease_changed" };
      this.retired.add(ownerId);
      this.leases.delete(key);
      return { error: null };
    }
    if (this.retired.has(ownerId)) return { error: "owner_retired" };
    if (current !== undefined && current.ownerId !== ownerId) return { error: "lease_held" };
    this.leases.set(key, { ownerId, version: index,
      recoveryTtlMs: Math.max(current?.recoveryTtlMs ?? 0, entry.command.ttlMs) });
    return { error: null };
  }

  get(key: string): LeaseRecord | undefined {
    const lease = this.leases.get(key);
    return lease === undefined ? undefined : { ...lease };
  }

  snapshot(): readonly (readonly [string, LeaseRecord])[] {
    return [...this.leases].map(([key, lease]) => [key, { ...lease }] as const);
  }

  reset(): void {
    this.leases.clear();
    this.retired.clear();
  }
}
