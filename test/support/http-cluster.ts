import { once } from "node:events";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createHttpServer } from "../../src/api/http-server.js";
import { RaftNode } from "../../src/core/raft-node.js";
import type { StateStorage } from "../../src/core/storage.js";
import type { RaftTiming } from "../../src/core/timing.js";
import { MemoryStateStorage } from "../../src/storage/memory-state-storage.js";
import { HttpTransport } from "../../src/transport/http-transport.js";
import { waitFor } from "./wait.js";

export class HttpCluster {
  readonly urls = new Map<string, string>();
  private readonly nodes = new Map<string, RaftNode>();
  private readonly servers = new Map<string, Server>();
  private readonly storages = new Map<string, StateStorage>();

  constructor(readonly ids: readonly string[], private readonly options: {
    monotonicNow?: () => number;
    storage?: (id: string) => StateStorage;
    timing?: RaftTiming;
  } = {}) {}

  node(id: string): RaftNode {
    const node = this.nodes.get(id);
    if (node === undefined) throw new Error(`Node ${id} is not running`);
    return node;
  }

  url(id: string): string {
    const url = this.urls.get(id);
    if (url === undefined) throw new Error(`Node ${id} has no address`);
    return url;
  }

  async start(): Promise<void> {
    for (const id of this.ids) await this.boot(id, false);
    for (const node of this.nodes.values()) node.start();
  }

  async crash(id: string): Promise<void> {
    this.node(id).stop();
    const server = this.servers.get(id)!;
    this.nodes.delete(id);
    this.servers.delete(id);
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }

  async restart(id: string): Promise<void> {
    await this.boot(id, true);
  }

  async close(): Promise<void> {
    await Promise.all([...this.nodes.keys()].map((id) => this.crash(id)));
  }

  async leader(): Promise<RaftNode> {
    return waitFor(() => {
      const states = [...this.nodes.values()].map((node) => node.status());
      const leaders = states.filter((s) => s.role === "leader");
      const leader = leaders[0];
      return leaders.length === 1 && leader !== undefined && leader.lastApplied === leader.lastLogIndex
        && states.every((s) => s.leaderId === leader.id && s.currentTerm === leader.currentTerm)
        ? this.node(leader.id) : undefined;
    }, 8000);
  }

  async applied(index: number): Promise<void> {
    await waitFor(() => [...this.nodes.values()].every((node) => node.status().lastApplied >= index) || undefined, 8000);
  }

  private async boot(id: string, run: boolean): Promise<void> {
    const storage = this.storages.get(id) ?? this.options.storage?.(id) ?? new MemoryStateStorage();
    this.storages.set(id, storage);
    const node = new RaftNode({ id, peers: this.ids.filter((peer) => peer !== id), storage,
      transport: new HttpTransport(this.urls, 800), monotonicNow: this.options.monotonicNow,
      timing: this.options.timing ?? { electionTimeoutMinMs: 600, electionTimeoutMaxMs: 1000, heartbeatIntervalMs: 50 } });
    const server = createHttpServer(node, this.urls);
    const priorUrl = this.urls.get(id);
    server.listen(priorUrl === undefined ? 0 : Number(new URL(priorUrl).port), "127.0.0.1");
    await once(server, "listening");
    this.urls.set(id, `http://127.0.0.1:${(server.address() as AddressInfo).port}`);
    this.nodes.set(id, node);
    this.servers.set(id, server);
    if (run) node.start();
  }
}
