import type { LogIndex, NodeId } from "./types.js";

export interface LeaderStateSnapshot {
  readonly nextIndex: Readonly<Record<NodeId, LogIndex>>;
  readonly matchIndex: Readonly<Record<NodeId, LogIndex>>;
}

export class LeaderState {
  private readonly nextIndex = new Map<NodeId, LogIndex>();
  private readonly matchIndex = new Map<NodeId, LogIndex>();

  constructor(peers: readonly NodeId[], lastLogIndex: LogIndex) {
    for (const peer of peers) {
      this.nextIndex.set(peer, lastLogIndex + 1);
      this.matchIndex.set(peer, 0);
    }
  }

  nextIndexFor(peer: NodeId): LogIndex {
    const index = this.nextIndex.get(peer);
    if (index === undefined) {
      throw new Error(`Unknown peer: ${peer}`);
    }
    return index;
  }

  matchIndexFor(peer: NodeId): LogIndex {
    this.nextIndexFor(peer);
    return this.matchIndex.get(peer)!;
  }

  acknowledge(peer: NodeId, index: LogIndex): void {
    const matched = Math.max(this.matchIndexFor(peer), index);
    this.matchIndex.set(peer, matched);
    this.nextIndex.set(peer, matched + 1);
  }

  backtrack(peer: NodeId): void {
    this.nextIndex.set(peer, Math.max(this.matchIndexFor(peer) + 1, this.nextIndexFor(peer) - 1));
  }

  snapshot(): LeaderStateSnapshot {
    return {
      nextIndex: Object.fromEntries(this.nextIndex),
      matchIndex: Object.fromEntries(this.matchIndex),
    };
  }
}
