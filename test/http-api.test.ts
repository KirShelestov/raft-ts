import assert from "node:assert/strict";
import { once } from "node:events";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import { createHttpServer, type RaftHttpNode } from "../src/api/http-server.js";
import { RaftNode } from "../src/core/raft-node.js";
import type { NodeStatus } from "../src/core/status.js";
import { Role, type NodeId } from "../src/core/types.js";
import { maxJsonBodyBytes } from "../src/rpc/limits.js";
import { MemoryStateStorage } from "../src/storage/memory-state-storage.js";
import { HttpTransport } from "../src/transport/http-transport.js";
import { waitFor } from "./support/wait.js";

const ids: readonly NodeId[] = ["n1", "n2", "n3"];
const nodes = new Map<NodeId, RaftNode>();
const servers = new Map<NodeId, Server>();
const urls = new Map<NodeId, string>();
const appendBatches: number[] = [];

function lateBound(id: NodeId): RaftHttpNode {
  const node = (): RaftNode => {
    const resolved = nodes.get(id);
    if (resolved === undefined) {
      throw new Error(`${id} is not ready`);
    }
    return resolved;
  };
  return {
    status: () => node().status(),
    showLog: () => node().showLog(),
    showKeyValueLog: () => node().showKeyValueLog(),
    submitEntries: (commands) => node().submitEntries(commands),
    setValue: (entry) => node().setValue(entry),
    compareAndSet: (entry) => node().compareAndSet(entry),
    acquireLease: (entry) => node().acquireLease(entry),
    releaseLease: (entry) => node().releaseLease(entry),
    getValue: (key) => node().getValue(key),
    handleRequestVote: (args) => node().handleRequestVote(args),
    handleAppendEntries: (args) => {
      if (args.entries.length > 0) {
        appendBatches.push(args.entries.length);
      }
      return node().handleAppendEntries(args);
    },
  };
}

function urlOf(id: NodeId): string {
  const url = urls.get(id);
  assert.ok(url);
  return url;
}

async function fetchStatus(id: NodeId): Promise<NodeStatus> {
  const response = await fetch(new URL("/status", urlOf(id)));
  assert.equal(response.status, 200);
  return (await response.json()) as NodeStatus;
}

function postJson(id: NodeId, path: string, body: unknown): Promise<Response> {
  return fetch(new URL(path, urlOf(id)), {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

describe("HTTP API over a real 3-node cluster", () => {
  before(async () => {
    for (const id of ids) {
      const server = createHttpServer(lateBound(id), urls);
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      servers.set(id, server);
      urls.set(id, `http://127.0.0.1:${(server.address() as AddressInfo).port}`);
    }
    for (const id of ids) {
      const peers = ids.filter((peer) => peer !== id);
      const node = new RaftNode({
        id,
        peers,
        storage: new MemoryStateStorage(),
        transport: new HttpTransport(new Map(peers.map((peer) => [peer, urlOf(peer)])), 500),
        timing: { electionTimeoutMinMs: 500, electionTimeoutMaxMs: 900, heartbeatIntervalMs: 50 },
      });
      nodes.set(id, node);
      node.start();
    }
  });

  after(() => {
    for (const node of nodes.values()) {
      node.stop();
    }
    for (const server of servers.values()) {
      server.close();
      server.closeAllConnections();
    }
  });

  it("exposes a status in which all nodes agree on one leader", async () => {
    const leader = await waitFor(async () => {
      const statuses = await Promise.all(ids.map(fetchStatus));
      const leaders = statuses.filter((status) => status.role === Role.Leader);
      const candidate = leaders[0];
      if (leaders.length !== 1 || candidate === undefined) {
        return undefined;
      }
      const agreed = statuses.every(
        (status) => status.leaderId === candidate.id && status.currentTerm === candidate.currentTerm,
      );
      const replicated = candidate.peers.every(
        (peer) => candidate.leaderState?.matchIndex[peer] === candidate.lastLogIndex,
      );
      return agreed && replicated ? candidate : undefined;
    });
    assert.ok(leader.leaderState);
    assert.deepEqual(Object.keys(leader.leaderState.nextIndex).sort(), [...leader.peers].sort());
    assert.deepEqual(Object.values(leader.leaderState.nextIndex), leader.peers.map(() => leader.lastLogIndex + 1));
    assert.deepEqual(Object.values(leader.leaderState.matchIndex), leader.peers.map(() => leader.lastLogIndex));
    assert.ok(leader.lastLogIndex >= 1);
  });

  it("answers RequestVote over HTTP and refuses a stale candidate", async () => {
    const response = await postJson("n1", "/raft/request-vote", {
      term: 0,
      candidateId: "intruder",
      lastLogIndex: 0,
      lastLogTerm: 0,
    });
    assert.equal(response.status, 200);
    const result = (await response.json()) as { term: number; voteGranted: boolean };
    assert.equal(result.voteGranted, false);
    assert.ok(result.term >= 1);
  });

  it("rejects malformed RPC bodies with 400", async () => {
    const response = await postJson("n1", "/raft/append-entries", { term: "one" });
    assert.equal(response.status, 400);
  });

  it("returns applied results through REST and exposes the replicated log on all nodes", async () => {
    const statuses = await Promise.all(ids.map(fetchStatus));
    const leader = statuses.find((status) => status.role === Role.Leader)!;
    const commands = ["hello", { action: "example", value: 42 }, null];
    const firstIndex = leader.lastLogIndex + 1;
    const lastIndex = leader.lastLogIndex + commands.length;
    const response = await postJson(leader.id, "/entries", { commands });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), {
      firstIndex,
      lastIndex,
      term: leader.currentTerm,
      results: ["'hello'", "{ action: 'example', value: 42 }", "null"],
    });
    assert.equal(nodes.get(leader.id)!.status().lastApplied, lastIndex);
    await waitFor(async () => {
      const current = await Promise.all(ids.map(fetchStatus));
      return current.every((s) => s.commitIndex === lastIndex) || undefined;
    });
    for (const id of ids) {
      const logResponse = await fetch(new URL("/raft/log", urlOf(id)));
      assert.equal(logResponse.status, 200);
      const log = await logResponse.json() as ReturnType<RaftNode["showLog"]>;
      assert.equal(log.commitIndex, lastIndex);
      assert.equal(log.lastApplied, lastIndex);
      assert.deepEqual(log.entries[leader.lastLogIndex - 1], {
        index: leader.lastLogIndex, term: leader.currentTerm, kind: "noop", command: null,
      });
      assert.deepEqual(log.entries.slice(firstIndex - 1),
        commands.map((command, i) => ({ index: firstIndex + i, term: leader.currentTerm, command })));

      const clientLog = await fetch(new URL("/log", urlOf(id)));
      assert.equal(clientLog.status, 200);
      assert.deepEqual(await clientLog.json(), []);
    }
  });

  it("returns 409 with the known leader for a follower write", async () => {
    const statuses = await Promise.all(ids.map(fetchStatus));
    const follower = statuses.find((s) => s.role === Role.Follower)!;
    const response = await postJson(follower.id, "/entries", { commands: ["rejected"] });
    assert.equal(response.status, 409);
    assert.equal((await response.json() as { leaderId: string }).leaderId, follower.leaderId);
    assert.equal(nodes.get(follower.id)!.status().lastLogIndex, follower.lastLogIndex);
  });

  it("rejects malformed add-entries requests without changing the log", async () => {
    const { lastLogIndex } = await fetchStatus("n1");
    for (const body of [{}, { commands: [] }, { commands: "no" }, null, ["no"]]) {
      assert.equal((await postJson("n1", "/entries", body)).status, 400);
    }
    const response = await fetch(new URL("/entries", urlOf("n1")), { method: "POST", body: "{" });
    assert.equal(response.status, 400);
    assert.equal(nodes.get("n1")!.status().lastLogIndex, lastLogIndex);
  });

  it("returns 404 for unknown routes", async () => {
    const response = await fetch(new URL("/nope", urlOf("n1")));
    assert.equal(response.status, 404);
  });

  it("splits a client batch when AppendEntries metadata would exceed the HTTP batch size", async () => {
    const leader = (await Promise.all(ids.map(fetchStatus))).find((status) => status.role === Role.Leader)!;
    const half = Math.floor((maxJsonBodyBytes - JSON.stringify({ commands: ["", ""] }).length) / 2);
    const commands = ["a".repeat(half), "b".repeat(half)];
    appendBatches.length = 0;
    const response = await postJson(leader.id, "/entries", { commands });
    assert.equal(response.status, 200);
    const { lastIndex } = await response.json() as { lastIndex: number };
    assert.equal(lastIndex, leader.lastLogIndex + commands.length);
    await waitFor(async () => (await Promise.all(ids.map(fetchStatus))).every((s) => s.lastApplied === lastIndex) || undefined);
    assert.ok(appendBatches.length >= 4);
    assert.ok(appendBatches.every((size) => size === 1));
    for (const id of ids) {
      assert.deepEqual(nodes.get(id)!.showLog().entries.slice(-2).map(({ command }) => command), commands);
    }
  });

  it("replicates typed KV entries over HTTP without exposing read entries in /log", async () => {
    const leader = (await Promise.all(ids.map(fetchStatus))).find((status) => status.role === Role.Leader)!;
    const entry = { key: "color", value: ["blue", { active: true }] };
    const write = await postJson(leader.id, "/query", entry);
    assert.equal(write.status, 200);
    assert.deepEqual(await write.json(), { leader_log_index: leader.lastLogIndex + 1 });
    const read = await fetch(new URL("/query?key=color", urlOf(leader.id)));
    assert.equal(read.status, 200);
    assert.deepEqual(await read.json(), entry);

    const appliedIndex = nodes.get(leader.id)!.status().lastApplied;
    await waitFor(() => ids.every((id) => nodes.get(id)!.status().lastApplied >= appliedIndex) || undefined);
    for (const id of ids) {
      assert.deepEqual(nodes.get(id)!.showLog().entries.slice(-1).map(({ kind, command }) => ({ kind, command })), [
        { kind: "kv-set", command: entry },
      ]);
      const log = await fetch(new URL("/log", urlOf(id)));
      assert.equal(log.status, 200);
      assert.deepEqual(await log.json(), [entry]);
    }
  });

  it("redirects KV requests and replicates complex values with exact numbers", async () => {
    const leader = (await Promise.all(ids.map(fetchStatus))).find((status) => status.role === Role.Leader)!;
    const follower = ids.find((id) => id !== leader.id)!;
    const key = "number /?#";
    const body = '{"key":"number /?#","value":{"flag":true,"nested":[9007199254740993,0.123456789012345678901,1e309,1e-400]}}';
    const request = { method: "POST", headers: { "content-type": "application/json" }, body };
    const redirect = await fetch(new URL("/query", urlOf(follower)), { ...request, redirect: "manual" });
    assert.equal(redirect.status, 307);
    assert.equal(redirect.headers.get("location"), new URL("/query", urlOf(leader.id)).href);

    const write = await fetch(new URL("/query", urlOf(follower)), request);
    assert.equal(write.status, 200);
    assert.equal(write.redirected, true);
    assert.deepEqual(await write.json(), { leader_log_index: leader.lastLogIndex + 1 });

    const read = await fetch(new URL("/query?" + new URLSearchParams({ key }), urlOf(follower)));
    assert.equal(read.status, 200);
    assert.equal(read.redirected, true);
    assert.equal(await read.text(), body);

    const appliedIndex = nodes.get(leader.id)!.status().lastApplied;
    await waitFor(() => ids.every((id) => nodes.get(id)!.status().lastApplied >= appliedIndex) || undefined);
    for (const id of ids) {
      const log = await fetch(new URL("/log", urlOf(id)));
      assert.ok((await log.text()).includes(body));
    }
  });

  it("round-trips a KV value larger than the legacy request limit", async () => {
    const leader = (await Promise.all(ids.map(fetchStatus))).find((status) => status.role === Role.Leader)!;
    const entry = { key: "large", value: "a".repeat(2 * maxJsonBodyBytes) };
    const write = await postJson(leader.id, "/query", entry);
    assert.equal(write.status, 200);
    assert.deepEqual(await write.json(), { leader_log_index: leader.lastLogIndex + 1 });
    const read = await fetch(new URL("/query?key=large", urlOf(leader.id)));
    assert.equal(read.status, 200);
    assert.deepEqual(await read.json(), entry);
  });
  it("returns distinct applied indices for 40 concurrent HTTP writes and the final overwrite", async () => {
    const leader = (await Promise.all(ids.map(fetchStatus))).find((status) => status.role === Role.Leader)!;
    const writes = Array.from({ length: 40 }, (_, i) => ({ key: `parallel-${i}`, value: [i, false, null] }));
    const results = await Promise.all(writes.map(async (entry) => {
      const response = await postJson(leader.id, "/query", entry);
      assert.equal(response.status, 200);
      return (await response.json() as { leader_log_index: number }).leader_log_index;
    }));
    assert.equal(new Set(results).size, writes.length);
    for (const entry of writes) {
      const response = await fetch(new URL("/query?" + new URLSearchParams({ key: entry.key }), urlOf(leader.id)));
      assert.equal(response.status, 200);
      assert.deepEqual(await response.json(), entry);
    }
    const overwritten = { key: writes[0]!.key, value: true };
    assert.equal((await postJson(leader.id, "/query", overwritten)).status, 200);
    assert.deepEqual(await (await fetch(new URL("/query?key=" + overwritten.key, urlOf(leader.id)))).json(), overwritten);
  });

});
