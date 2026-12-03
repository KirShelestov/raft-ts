import assert from "node:assert/strict";
import { setImmediate as nextTurn, setTimeout as delay } from "node:timers/promises";
import { describe, it } from "node:test";
import type { AppendEntriesArgs, AppendEntriesResult } from "../src/core/messages.js";
import { NotLeaderError, RaftNode } from "../src/core/raft-node.js";
import { Role } from "../src/core/types.js";
import { MemoryStateStorage } from "../src/storage/memory-state-storage.js";
import { fastTiming, TestCluster } from "./support/test-cluster.js";
import { unreachableTransport } from "./support/single-node.js";
import { waitFor } from "./support/wait.js";

describe("log replication", () => {
  it("sends client additions together on the next heartbeat, even with an RPC in flight", async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
    const requests: AppendEntriesArgs[] = [];
    let acknowledgeHeartbeat: ((result: AppendEntriesResult) => void) | undefined;
    const storage = new MemoryStateStorage();
    const node = new RaftNode({ id: "n1", peers: ["n2"], storage, timing: fastTiming, random: () => 0,
      transport: {
        requestVote: async (_peer, args) => ({ term: args.term, voteGranted: true }),
        appendEntries: async (_peer, args) => {
          requests.push(args);
          if (requests.length === 1) {
            return new Promise((resolve) => { acknowledgeHeartbeat = resolve; });
          }
          return { term: args.term, success: true };
        },
      } });
    t.after(() => node.stop());
    node.start();
    t.mock.timers.tick(fastTiming.electionTimeoutMinMs);
    await nextTurn();
    const noop = { term: node.status().currentTerm, kind: "noop", command: null };
    assert.deepEqual(requests.map(({ entries }) => entries), [[noop]]);
    assert.ok(acknowledgeHeartbeat);

    node.addEntries(["first"]);
    node.addEntries(["second"]);
    assert.deepEqual(storage.load().log.map(({ command }) => command), [null, "first", "second"]);
    assert.equal(node.status().lastApplied, 0);
    acknowledgeHeartbeat({ term: node.status().currentTerm, success: true });
    await nextTurn();
    assert.deepEqual(requests.map(({ entries }) => entries), [[noop], []]);
    assert.equal(requests[1]?.leaderCommit, 1);

    t.mock.timers.tick(fastTiming.heartbeatIntervalMs);
    await nextTurn();
    assert.deepEqual(requests[2]?.entries.map(({ command }) => command), ["first", "second"]);
    assert.equal(node.status().lastApplied, 3);
  });

  it("commits a batch on every node and rejects follower writes", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const follower = cluster.node(cluster.ids.find((id) => id !== leader.id)!);
    assert.throws(() => follower.addEntries(["no"]), NotLeaderError);
    const firstIndex = leader.status().lastLogIndex + 1;
    const lastIndex = firstIndex + 2;
    assert.deepEqual(leader.addEntries(["a", { value: 2 }, null]), {
      firstIndex, lastIndex, term: leader.status().currentTerm,
    });
    await waitFor(() => cluster.statuses().every((s) => s.commitIndex === lastIndex) || undefined);
    for (const id of cluster.ids) {
      assert.deepEqual(cluster.node(id).showLog(), leader.showLog());
    }
  });

  it("catches up a crashed follower and restores its log on restart", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const lagging = cluster.ids.find((id) => id !== leader.id)!;
    cluster.crash(lagging);
    const { lastIndex } = leader.addEntries(["a", "b"]);
    await waitFor(() => leader.status().commitIndex === lastIndex || undefined);
    cluster.restart(lagging);
    await waitFor(() => cluster.node(lagging).status().commitIndex === lastIndex || undefined);
    cluster.crash(lagging);
    const restored = cluster.restart(lagging);
    assert.deepEqual(restored.showLog().entries, leader.showLog().entries);
    await waitFor(() => restored.status().commitIndex === lastIndex || undefined);
  });

  it("does not commit without quorum and replaces an isolated leader's conflicting suffix", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const oldLeader = cluster.node((await cluster.waitForLeader()).id);
    const committed = oldLeader.addEntries(["committed"]);
    await waitFor(() => cluster.statuses().every((s) => s.commitIndex === committed.lastIndex) || undefined);
    cluster.network.isolate(oldLeader.id);
    const discarded = oldLeader.addEntries(["discard"]);
    const majority = cluster.ids.filter((id) => id !== oldLeader.id);
    const newLeader = cluster.node((await cluster.waitForLeader(majority)).id);
    assert.equal(oldLeader.status().commitIndex, committed.lastIndex);
    assert.equal(oldLeader.status().lastApplied, committed.lastIndex);
    assert.deepEqual(newLeader.showLog().entries[discarded.firstIndex - 1], {
      index: discarded.firstIndex, term: newLeader.status().currentTerm, kind: "noop", command: null,
    });
    const { lastIndex } = newLeader.addEntries(["replacement", "tail"]);
    await waitFor(() => newLeader.status().commitIndex === lastIndex || undefined);
    cluster.network.heal(oldLeader.id);
    await waitFor(() => cluster.statuses().every((s) => s.commitIndex === lastIndex) || undefined);
    assert.deepEqual(oldLeader.showLog().entries, newLeader.showLog().entries);
    assert.equal(oldLeader.status().role, Role.Follower);
  });

  it("commits immediately in a single-node cluster", async (t) => {
    const node = new RaftNode({ id: "solo", peers: [], storage: new MemoryStateStorage(),
      transport: unreachableTransport, timing: fastTiming });
    t.after(() => node.stop());
    node.start();
    await waitFor(() => node.status().role === Role.Leader || undefined);
    const { firstIndex, lastIndex } = node.addEntries(["one"]);
    assert.equal(firstIndex, 2);
    assert.equal(node.status().commitIndex, lastIndex);
    assert.equal(node.status().lastApplied, lastIndex);
    node.stop();
    assert.throws(() => node.addEntries(["two"]), NotLeaderError);
  });

  it("commits older-term entries once the new leader's NoOp reaches quorum", async (t) => {
    const acknowledgements = new Map<string, (result: AppendEntriesResult) => void>();
    const requests: AppendEntriesArgs[] = [];
    const node = new RaftNode({ id: "n1", peers: ["n2", "n3"], timing: fastTiming,
      storage: new MemoryStateStorage({ currentTerm: 2, votedFor: null, log: [{ term: 1, command: "old" }] }),
      transport: {
        requestVote: async (_peer, args) => ({ term: args.term, voteGranted: true }),
        appendEntries: async (peer, args) => {
          if (args.entries.length === 0) {
            return { term: args.term, success: true };
          }
          requests.push(args);
          return new Promise((resolve) => acknowledgements.set(peer, resolve));
        },
      } });
    t.after(() => node.stop());
    node.start();
    const acknowledge = await waitFor(() => acknowledgements.get("n2"));
    const term = node.status().currentTerm;
    assert.equal(requests[0]?.prevLogIndex, 1);
    assert.deepEqual(requests[0]?.entries, [{ term, kind: "noop", command: null }]);
    assert.equal(node.status().commitIndex, 0);
    assert.equal(node.status().lastApplied, 0);
    acknowledge({ term, success: true });
    await waitFor(() => node.status().commitIndex === 2 || undefined);
    assert.equal(node.status().lastApplied, 2);
  });

  it("ignores successful replies from a previous leadership term", async (t) => {
    const pending: { term: number; resolve: (result: AppendEntriesResult) => void }[] = [];
    const node = new RaftNode({ id: "n1", peers: ["n2", "n3"], timing: fastTiming,
      storage: new MemoryStateStorage(),
      transport: {
        requestVote: async (_peer, args) => ({ term: args.term, voteGranted: true }),
        appendEntries: (_peer, args) => new Promise((resolve) => pending.push({ term: args.term, resolve })),
      } });
    t.after(() => node.stop());
    node.start();
    await waitFor(() => pending.length === 2 || undefined);
    node.addEntries(["uncommitted"]);
    const oldTerm = node.status().currentTerm;
    node.handleAppendEntries({ term: oldTerm + 1, leaderId: "n2", prevLogIndex: 0,
      prevLogTerm: 0, entries: [], leaderCommit: 0 });
    await waitFor(() => node.status().role === Role.Leader || undefined);
    const progress = node.status().leaderState;
    assert.ok(progress);
    for (const request of pending.filter((request) => request.term === oldTerm)) {
      request.resolve({ term: oldTerm, success: true });
    }
    await delay(5);
    assert.equal(node.status().commitIndex, 0);
    assert.deepEqual(node.status().leaderState, progress);
  });

  it("replicates concurrent additions while RPCs are in flight", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    for (let index = 0; index < 30; index++) {
      leader.addEntries([index]);
      await delay(1);
    }
    const { lastLogIndex } = leader.status();
    await waitFor(() => cluster.statuses().every((s) => s.commitIndex === lastLogIndex) || undefined);
    for (const id of cluster.ids) {
      assert.deepEqual(cluster.node(id).showLog().entries.slice(-30).map((e) => e.command),
        Array.from({ length: 30 }, (_, i) => i));
    }
  });
});
