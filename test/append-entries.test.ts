import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { RaftNode } from "../src/core/raft-node.js";
import { Role } from "../src/core/types.js";
import { MemoryStateStorage } from "../src/storage/memory-state-storage.js";
import { createIdleNode, unreachableTransport } from "./support/single-node.js";

const heartbeat = { leaderId: "n2", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0 };

describe("AppendEntries receiver (heartbeat)", () => {
  it("rejects a leader whose term is older than currentTerm", () => {
    const { node } = createIdleNode({ currentTerm: 3, votedFor: null, log: [] });
    const result = node.handleAppendEntries({ ...heartbeat, term: 2 });
    assert.deepEqual(result, { term: 3, success: false });
    assert.equal(node.status().leaderId, null);
  });

  it("accepts a heartbeat from the current leader and remembers it", () => {
    const { node } = createIdleNode({ currentTerm: 3, votedFor: null, log: [] });
    const result = node.handleAppendEntries({ ...heartbeat, term: 3 });
    assert.deepEqual(result, { term: 3, success: true });
    assert.equal(node.status().leaderId, "n2");
  });

  it("adopts the newer term of a leader", () => {
    const { node } = createIdleNode({ currentTerm: 1, votedFor: "n1", log: [] });
    const result = node.handleAppendEntries({ ...heartbeat, term: 4 });
    assert.deepEqual(result, { term: 4, success: true });
    assert.equal(node.status().currentTerm, 4);
    assert.equal(node.status().votedFor, null);
    assert.equal(node.status().role, Role.Follower);
  });

  it("fails the consistency check when prevLogIndex is missing from the log", () => {
    const { node } = createIdleNode({ currentTerm: 2, votedFor: null, log: [] });
    const result = node.handleAppendEntries({ ...heartbeat, term: 2, prevLogIndex: 1, prevLogTerm: 1 });
    assert.deepEqual(result, { term: 2, success: false });
  });
});

describe("AppendEntries log replication", () => {
  const entry = (term: number, command: unknown) => ({ term, command });
  const initial = [entry(1, "a"), entry(2, "b"), entry(2, "c")];

  it("persists new entries before acknowledging them", () => {
    const { node, storage } = createIdleNode();
    assert.equal(node.handleAppendEntries({ ...heartbeat, term: 1, entries: [entry(1, "a")] }).success, true);
    assert.deepEqual(storage.load().log, [entry(1, "a")]);
    assert.equal(node.showLog().entries[0]?.index, 1);
  });

  it("rejects a mismatched prefix without changing log or commit index", () => {
    const { node, storage } = createIdleNode({ currentTerm: 3, votedFor: null, log: initial });
    const result = node.handleAppendEntries({ ...heartbeat, term: 3, prevLogIndex: 2, prevLogTerm: 1,
      entries: [entry(3, "replacement")], leaderCommit: 3 });
    assert.equal(result.success, false);
    assert.deepEqual(storage.load().log, initial);
    assert.equal(node.status().commitIndex, 0);
  });

  it("truncates only at the first conflict and appends the new suffix", () => {
    const { node, storage } = createIdleNode({ currentTerm: 3, votedFor: null, log: initial });
    const args = { ...heartbeat, term: 3, entries: [entry(1, "a"), entry(3, "replacement")], leaderCommit: 10 };
    node.handleAppendEntries(args);
    node.handleAppendEntries(args);
    assert.deepEqual(storage.load().log, [entry(1, "a"), entry(3, "replacement")]);
    assert.equal(node.status().commitIndex, 2);
  });

  it("preserves the suffix on a shorter matching request and limits commit to the proven prefix", () => {
    const { node, storage } = createIdleNode({ currentTerm: 3, votedFor: null, log: initial });
    node.handleAppendEntries({ ...heartbeat, term: 3, entries: [entry(1, "a")], leaderCommit: 3 });
    assert.deepEqual(storage.load().log, initial);
    assert.equal(node.status().commitIndex, 1);
    node.handleAppendEntries({ ...heartbeat, term: 3, prevLogIndex: 3, prevLogTerm: 2, leaderCommit: 3 });
    node.handleAppendEntries({ ...heartbeat, term: 3 });
    assert.equal(node.status().commitIndex, 3);
  });

  it("prints each confirmed entry in index order, once per run", () => {
    const output: string[] = [];
    const node = new RaftNode({ id: "n1", peers: ["n2"], storage: new MemoryStateStorage(),
      transport: unreachableTransport, logger: { info: (message) => output.push(message), warn: () => {} } });
    node.handleAppendEntries({ ...heartbeat, term: 1, entries: [entry(1, "hello"), entry(1, null)] });
    assert.equal(node.status().lastApplied, 0);
    assert.equal(output.some((message) => message.startsWith("state machine applied")), false);

    const confirmed = { ...heartbeat, term: 1, prevLogIndex: 2, prevLogTerm: 1, leaderCommit: 2 };
    node.handleAppendEntries(confirmed);
    node.handleAppendEntries(confirmed);
    assert.equal(node.status().lastApplied, 2);
    assert.deepEqual(output.filter((message) => message.startsWith("state machine applied")), [
      "state machine applied index=1 term=1 result='hello'",
      "state machine applied index=2 term=1 result=null",
    ]);
  });

  it("returns detached snapshots", () => {
    const { node } = createIdleNode({ currentTerm: 1, votedFor: null, log: [entry(1, { value: 1 })] });
    (node.showLog().entries[0]?.command as { value: number }).value = 99;
    assert.deepEqual(node.showLog().entries[0]?.command, { value: 1 });
  });
});
