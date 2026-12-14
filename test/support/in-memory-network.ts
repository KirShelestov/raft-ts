import { setImmediate as nextTick, setTimeout as delay } from "node:timers/promises";
import type {
  AppendEntriesArgs,
  AppendEntriesResult,
  RequestVoteArgs,
  RequestVoteResult,
} from "../../src/core/messages.js";
import type { RaftNode } from "../../src/core/raft-node.js";
import type { RaftTransport } from "../../src/core/transport.js";
import type { NodeId } from "../../src/core/types.js";

interface DeliveryFault {
  readonly requestDelayMs: number;
  readonly responseDelayMs: number;
  readonly dropRequest: boolean;
  readonly dropResponse: boolean;
  readonly duplicate: boolean;
}

export class InMemoryNetwork {
  private readonly nodes = new Map<NodeId, RaftNode>();
  private readonly isolated = new Set<NodeId>();
  private readonly blocked = new Map<NodeId, Set<NodeId>>();
  private faults: (() => DeliveryFault) | undefined;

  partition(groups: readonly (readonly NodeId[])[]): void {
    this.blocked.clear();
    for (const group of groups) {
      for (const id of group) {
        this.blocked.set(id, new Set(groups.flat().filter((peer) => !group.includes(peer))));
      }
    }
  }

  block(from: NodeId, to: NodeId): void {
    const peers = this.blocked.get(from) ?? new Set<NodeId>();
    peers.add(to);
    this.blocked.set(from, peers);
  }

  healAll(): void {
    this.isolated.clear();
    this.blocked.clear();
    this.faults = undefined;
  }

  injectFaults(faults: () => DeliveryFault): void {
    this.faults = faults;
  }

  attach(node: RaftNode): void {
    this.nodes.set(node.id, node);
  }

  detach(id: NodeId): void {
    this.nodes.delete(id);
  }

  isolate(id: NodeId): void {
    this.isolated.add(id);
  }

  heal(id: NodeId): void {
    this.isolated.delete(id);
  }

  transportFor(from: NodeId): RaftTransport {
    return {
      requestVote: (peer: NodeId, args: RequestVoteArgs): Promise<RequestVoteResult> =>
        this.deliver(from, peer, (node) => node.handleRequestVote(args)),
      appendEntries: (peer: NodeId, args: AppendEntriesArgs): Promise<AppendEntriesResult> =>
        this.deliver(from, peer, (node) => node.handleAppendEntries(args)),
    };
  }

  private async deliver<T>(from: NodeId, to: NodeId, call: (node: RaftNode) => T): Promise<T> {
    const fault = this.faults?.();
    await nextTick();
    if (fault?.requestDelayMs) await delay(fault.requestDelayMs);
    if (fault?.dropRequest) throw new Error("Request lost");
    const result = call(this.reachable(from, to));
    if (fault?.duplicate) call(this.reachable(from, to));
    await nextTick();
    if (fault?.responseDelayMs) await delay(fault.responseDelayMs);
    this.reachable(from, to);
    this.reachable(to, from);
    if (fault?.dropResponse) throw new Error("Response lost");
    return result;
  }

  private reachable(from: NodeId, to: NodeId): RaftNode {
    const target = this.nodes.get(to);
    if (target === undefined || !this.nodes.has(from) || this.isolated.has(from) || this.isolated.has(to)
      || this.blocked.get(from)?.has(to)) {
      throw new Error(`${to} is unreachable from ${from}`);
    }
    return target;
  }
}
