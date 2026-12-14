import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LeaderNotReadyError, OperationRejectedError } from "../src/core/raft-node.js";
import { LeaseStateMachine } from "../src/core/lease-state-machine.js";
import type { LeaseCommand, OperationError } from "../src/core/types.js";
import { TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

const timing = { electionTimeoutMinMs: 300, electionTimeoutMaxMs: 550, heartbeatIntervalMs: 30 };
const rejected = (error: OperationError) => (value: unknown) => value instanceof OperationRejectedError && value.code === error;

async function ready(cluster: TestCluster, among = cluster.ids) {
  const node = cluster.node((await cluster.waitForLeader(among, 8000)).id);
  await waitFor(() => node.status().lastApplied === node.status().lastLogIndex || undefined);
  return node;
}

describe("replicated exclusive leases", () => {
  it("makes expiration and release conditional on the applied lease version", () => {
    const state = new LeaseStateMachine();
    const lock = (owner_id: string, ttlMs: number): LeaseCommand => ({ kind: "lease-acquire", command: { key: "k", owner_id, ttlMs } });
    assert.deepEqual(state.apply(lock("one", 1000), 1), { error: null });
    assert.deepEqual(state.apply(lock("two", 1000), 2), { error: "lease_held" });
    assert.deepEqual(state.apply(lock("one", 2000), 3), { error: null });
    assert.deepEqual(state.apply({ kind: "lease-release", command: { key: "k", owner_id: "one", version: 1 } }, 4), { error: "lease_changed" });
    assert.deepEqual(state.apply({ kind: "lease-expire", command: { key: "k", version: 1 } }, 5), { error: null });
    assert.equal(state.get("k")?.ownerId, "one");
    assert.deepEqual(state.apply({ kind: "lease-expire", command: { key: "k", version: 3 } }, 6), { error: null });
    assert.deepEqual(state.apply(lock("one", 1000), 7), { error: "owner_retired" });
    assert.deepEqual(state.apply(lock("two", 1000), 8), { error: null });
    assert.deepEqual(state.apply({ kind: "lease-release", command: { key: "k", owner_id: "one", version: 3 } }, 9), { error: "owner_retired" });
    assert.equal(state.get("k")?.ownerId, "two");
  });

  it("keeps KV independent, renews live owners, retires expired tokens and never shortens a live grant", async (t) => {
    let now = 0;
    const cluster = new TestCluster(["n1"], timing, () => now);
    t.after(() => cluster.shutdown());
    const leader = await ready(cluster);
    await leader.setValue({ key: "same", value: true });
    await leader.acquireLease({ key: "same", owner_id: "a", ttl: 1 });
    await assert.rejects(leader.acquireLease({ key: "same", owner_id: "b", ttl: 1 }), rejected("lease_held"));
    await leader.compareAndSet({ key: "same", expected: true, new: false });
    assert.deepEqual(await leader.getValue("same"), { key: "same", value: false });
    now = 200;
    await leader.acquireLease({ key: "same", owner_id: "a", ttl: 0.1 });
    now = 500;
    await assert.rejects(leader.acquireLease({ key: "same", owner_id: "b", ttl: 1 }), rejected("lease_held"));
    now = 1002;
    await assert.rejects(leader.acquireLease({ key: "same", owner_id: "a", ttl: 1 }), rejected("owner_retired"));
    await leader.acquireLease({ key: "same", owner_id: "b", ttl: 1 });
    await assert.rejects(leader.releaseLease({ key: "same", owner_id: "a" }), rejected("owner_retired"));
    await leader.releaseLease({ key: "same", owner_id: "b" });
    await assert.rejects(leader.releaseLease({ key: "same", owner_id: "b" }), rejected("owner_retired"));
    await assert.rejects(leader.acquireLease({ key: "another", owner_id: "b", ttl: 1 }), rejected("owner_retired"));
    await leader.acquireLease({ key: "same", owner_id: "c", ttl: 1 });
  });

  it("extends a live lease on renewal and rejects a release captured before a competing renewal", async (t) => {
    let now = 0;
    const cluster = new TestCluster(["n1", "n2", "n3"], timing, () => now);
    t.after(() => cluster.shutdown());
    const leader = await ready(cluster);
    await leader.acquireLease({ key: "resource", owner_id: "one", ttl: 1 });
    now = 900;
    const renew = leader.acquireLease({ key: "resource", owner_id: "one", ttl: 2 });
    const release = leader.releaseLease({ key: "resource", owner_id: "one" });
    const releaseCheck = assert.rejects(release, rejected("lease_changed"));
    await renew;
    await releaseCheck;
    now = 1900;
    await assert.rejects(leader.acquireLease({ key: "resource", owner_id: "two", ttl: 1 }), rejected("lease_held"));
    now = 2902;
    await leader.acquireLease({ key: "resource", owner_id: "two", ttl: 1 });
  });

  it("lets exactly one of 50 concurrent owners acquire a free key", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], timing, () => 0);
    t.after(() => cluster.shutdown());
    const leader = await ready(cluster);
    const results = await Promise.allSettled(Array.from({ length: 50 }, (_, i) =>
      leader.acquireLease({ key: "race", owner_id: `owner-${i}`, ttl: 10 })));
    assert.equal(results.filter((result) => result.status === "fulfilled").length, 1);
    for (const result of results) if (result.status === "rejected") assert.ok(rejected("lease_held")(result.reason));
  });

  it("protects inherited leases for a full recovery TTL after a leader failure and retires released tokens", async (t) => {
    let now = 0;
    const cluster = new TestCluster(["n1", "n2", "n3"], timing, () => now);
    t.after(() => cluster.shutdown());
    let leader = await ready(cluster);
    await leader.acquireLease({ key: "live", owner_id: "holder", ttl: 1 });
    await leader.acquireLease({ key: "retired", owner_id: "old-token", ttl: 1 });
    await leader.releaseLease({ key: "retired", owner_id: "old-token" });
    const failed = leader.id;
    now = 800;
    cluster.crash(failed);
    leader = await ready(cluster, cluster.ids.filter((id) => id !== failed));
    now = 1100;
    await assert.rejects(leader.acquireLease({ key: "live", owner_id: "intruder", ttl: 1 }), rejected("lease_held"));
    await assert.rejects(leader.acquireLease({ key: "retired", owner_id: "old-token", ttl: 1 }), rejected("owner_retired"));
    now = 1802;
    await leader.acquireLease({ key: "live", owner_id: "successor", ttl: 1 });
    await assert.rejects(leader.acquireLease({ key: "live", owner_id: "holder", ttl: 1 }), rejected("owner_retired"));
    cluster.restart(failed);
  });

  it("rejects lease requests before the new leader commits its NoOp", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], timing, () => 0);
    t.after(() => cluster.shutdown());
    cluster.network.injectFaults(() => ({ requestDelayMs: 120, responseDelayMs: 0,
      dropRequest: false, dropResponse: false, duplicate: false }));
    const leader = await waitFor(() => cluster.statuses().find((s) => s.role === "leader"), 8000);
    const node = cluster.node(leader.id);
    await assert.rejects(node.acquireLease({ key: "k", owner_id: "a", ttl: 1 }), LeaderNotReadyError);
    await assert.rejects(node.releaseLease({ key: "k", owner_id: "a" }), LeaderNotReadyError);
    cluster.network.healAll();
    await waitFor(() => node.status().lastApplied === node.status().lastLogIndex || undefined, 8000);
    await node.acquireLease({ key: "k", owner_id: "a", ttl: 1 });
  });
});
