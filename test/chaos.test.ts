import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApplyTimeoutError, EntryLostError, KeyNotFoundError } from "../src/core/raft-node.js";
import type { KeyValue } from "../src/core/types.js";
import { TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 4294967296;
  };
}

const timing = { electionTimeoutMinMs: 300, electionTimeoutMaxMs: 550, heartbeatIntervalMs: 35 };
const ids = ["n1", "n2", "n3", "n4", "n5"];
const seeds = process.env["RAFT_CHAOS_SEEDS"]?.split(",").map(Number)
  ?? [7, 42, 20261214, 0xdeadbeef, 0x12345678, 987654321];
assert.ok(seeds.length > 0 && seeds.every((seed) => Number.isInteger(seed) && seed > 0 && seed <= 0xffffffff),
  "RAFT_CHAOS_SEEDS must contain comma-separated positive 32-bit integers");

async function converge(cluster: TestCluster): Promise<void> {
  await cluster.waitForLeader(undefined, 8000);
  await waitFor(() => {
    const states = cluster.statuses();
    const index = Math.max(...states.map((s) => s.lastLogIndex));
    return states.every((s) => s.lastApplied === index && s.commitIndex === index) || undefined;
  }, 8000);
  const logs = cluster.ids.map((id) => cluster.node(id).showLog().entries);
  for (const log of logs) assert.deepEqual(log, logs[0]);
}

function checkSafety(cluster: TestCluster): void {
  const states = cluster.statuses();
  const leaders = states.filter((s) => s.role === "leader");
  assert.equal(new Set(leaders.map((s) => s.currentTerm)).size, leaders.length);
  for (const state of states) {
    assert.ok(state.lastApplied <= state.commitIndex);
    assert.ok(state.commitIndex <= state.lastLogIndex);
  }
  for (let a = 0; a < states.length; a++) {
    for (let b = a + 1; b < states.length; b++) {
      const left = states[a]!;
      const right = states[b]!;
      const shared = Math.min(left.commitIndex, right.commitIndex);
      assert.deepEqual(cluster.node(left.id).showLog().entries.slice(0, shared),
        cluster.node(right.id).showLog().entries.slice(0, shared));
    }
  }
}

describe("adversarial Raft safety and recovery", () => {
  it("orders 150 competing overwrites by the returned log index and preserves the winner after failover", async (t) => {
    const cluster = new TestCluster(ids, timing);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const results = await Promise.all(Array.from({ length: 150 }, async (_, sequence) => {
      const entry = { key: "same-key", value: { sequence, text: "same-key🌊", enabled: sequence % 2 === 0 } };
      const { leader_log_index: index } = await leader.setValue(entry);
      const log = leader.showLog();
      assert.ok(log.lastApplied >= index);
      assert.deepEqual(log.entries[index - 1]!.command, entry);
      return { index, entry };
    }));
    assert.equal(new Set(results.map((result) => result.index)).size, results.length);
    const winner = results.sort((a, b) => a.index - b.index).at(-1)!;
    assert.deepEqual(await leader.getValue("same-key"), winner.entry);
    cluster.crash(leader.id);
    const remaining = ids.filter((id) => id !== leader.id);
    const next = cluster.node((await cluster.waitForLeader(remaining)).id);
    await waitFor(() => next.status().lastApplied >= winner.index || undefined);
    assert.deepEqual(await next.getValue("same-key"), winner.entry);
    cluster.restart(leader.id);
    await converge(cluster);
    checkSafety(cluster);
  });

  it("never commits in a two-node minority and replaces 25 conflicting writes after healing", async (t) => {
    const cluster = new TestCluster(ids, timing);
    t.after(() => cluster.shutdown());
    const old = cluster.node((await cluster.waitForLeader()).id);
    await old.setValue({ key: "shared", value: "confirmed-prefix" });
    await converge(cluster);
    const minority = [old.id, ids.find((id) => id !== old.id)!];
    const majority = ids.filter((id) => !minority.includes(id));
    const before = old.status().commitIndex;
    cluster.network.partition([minority, majority]);
    const unconfirmed = Array.from({ length: 25 }, (_, i) => old.setValue({ key: "shared", value: `lost-${i}` }));
    const rejected = Promise.all(unconfirmed.map((promise) => assert.rejects(promise, EntryLostError)));
    void rejected.catch(() => {});
    const next = cluster.node((await cluster.waitForLeader(majority)).id);
    const winner = { key: "shared", value: "majority-wins" };
    await next.setValue(winner);
    for (let i = 0; i < 10; i++) await next.setValue({ key: `new-${i}`, value: [i, false, null] });
    assert.equal(old.status().commitIndex, before);
    assert.deepEqual(await old.getValue("shared"), { key: "shared", value: "confirmed-prefix" });
    checkSafety(cluster);
    cluster.network.healAll();
    await rejected;
    await converge(cluster);
    const current = cluster.node((await cluster.waitForLeader()).id);
    assert.deepEqual(await current.getValue("shared"), winner);
    assert.ok(current.showKeyValueLog().every((e) => !String(e.value).startsWith("lost-")));
    checkSafety(cluster);
  });

  it("requires both members of a two-node cluster and recovers when its peer returns", async (t) => {
    const cluster = new TestCluster(["n1", "n2"], timing);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const follower = cluster.ids.find((id) => id !== leader.id)!;
    await leader.setValue({ key: "key", value: "before" });
    cluster.crash(follower);
    let settled = false;
    const pending = leader.setValue({ key: "key", value: "after" }).finally(() => { settled = true; });
    const checked = pending.then((result) => result);
    void checked.catch(() => {});
    await delay(3 * timing.heartbeatIntervalMs);
    assert.equal(settled, false);
    assert.deepEqual(await leader.getValue("key"), { key: "key", value: "before" });
    cluster.restart(follower);
    await checked;
    assert.deepEqual(await leader.getValue("key"), { key: "key", value: "after" });
    await converge(cluster);
  });

  it("does not confirm writes when replication succeeds but every acknowledgement is lost", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], timing);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    await leader.setValue({ key: "ack", value: "before" });
    await converge(cluster);
    const before = leader.status().commitIndex;
    for (const peer of leader.status().peers) cluster.network.block(peer, leader.id);
    let completed = false;
    const pending = leader.setValue({ key: "ack", value: "after" }).finally(() => { completed = true; });
    void pending.catch(() => {});
    await waitFor(() => cluster.statuses().filter((s) => s.id !== leader.id)
      .every((s) => s.lastLogIndex > before) || undefined);
    assert.equal(completed, false);
    assert.equal(leader.status().commitIndex, before);
    assert.deepEqual(await leader.getValue("ack"), { key: "ack", value: "before" });
    cluster.network.healAll();
    await pending;
    await converge(cluster);
    assert.deepEqual(await leader.getValue("ack"), { key: "ack", value: "after" });
  });

  it("can apply an operation after its caller timed out without duplicating it", async (t) => {
    const cluster = new TestCluster(["n1", "n2"], timing);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const peer = cluster.ids.find((id) => id !== leader.id)!;
    await leader.setValue({ key: "eventually", value: "before" });
    cluster.crash(peer);
    const index = leader.status().lastLogIndex + 1;
    const entry = { key: "eventually", value: "after-timeout" };
    await assert.rejects(leader.setValue(entry), ApplyTimeoutError);
    assert.deepEqual(await leader.getValue(entry.key), { key: entry.key, value: "before" });
    assert.equal(leader.status().lastLogIndex, index);
    cluster.restart(peer);
    await waitFor(() => leader.status().lastApplied >= index || undefined);
    assert.deepEqual(await leader.getValue(entry.key), entry);
    assert.equal(leader.showKeyValueLog().filter((e) => e.value === entry.value).length, 1);
    await converge(cluster);
  });

  for (const seed of seeds) {
    it(`keeps a reference KV model through repeated faults, seed=${seed}`, async (t) => {
      const rng = random(seed);
      const traffic = random(seed ^ 0xa5a5a5a5);
      const cluster = new TestCluster(ids, timing);
      t.after(() => cluster.shutdown());
      const expected = new Map<string, KeyValue>();
      let operation = 0;
      const record = async (count: number, among = ids): Promise<void> => {
        const leader = cluster.node((await cluster.waitForLeader(among, 8000)).id);
        const writes = Array.from({ length: count }, () => ({ key: `model-${Math.floor(rng() * 15)}`,
          value: { sequence: operation++, payload: [null, rng() > 0.5, Math.floor(rng() * 10000), "Ж🌊"] } }));
        const results = await Promise.all(writes.map(async (entry) => ({ entry,
          index: (await leader.setValue(entry)).leader_log_index })));
        for (const { entry } of results.sort((a, b) => a.index - b.index)) expected.set(entry.key, entry);
        checkSafety(cluster);
      };
      for (let round = 0; round < 6; round++) {
        await record(12);
        const leader = (await cluster.waitForLeader()).id;
        if (round % 3 === 0) {
          cluster.crash(leader);
          await record(8, ids.filter((id) => id !== leader));
          cluster.restart(leader);
        } else if (round % 3 === 1) {
          const follower = ids.filter((id) => id !== leader)[Math.floor(rng() * 4)]!;
          cluster.network.isolate(follower);
          cluster.network.injectFaults(() => ({ requestDelayMs: Math.floor(traffic() * 8),
            responseDelayMs: Math.floor(traffic() * 12), dropRequest: traffic() < 0.08,
            dropResponse: traffic() < 0.12, duplicate: traffic() < 0.2 }));
          await record(8, ids.filter((id) => id !== follower));
          cluster.network.healAll();
        } else {
          const second = ids.find((id) => id !== leader)!;
          const minority = [leader, second];
          const majority = ids.filter((id) => !minority.includes(id));
          cluster.network.partition([minority, majority]);
          await record(8, majority);
          cluster.network.healAll();
        }
        await converge(cluster);
        const current = cluster.node((await cluster.waitForLeader()).id);
        for (const entry of expected.values()) assert.deepEqual(await current.getValue(entry.key), entry);
        await assert.rejects(current.getValue("never-written"), KeyNotFoundError);
        checkSafety(cluster);
      }
      for (const id of ids) cluster.crash(id);
      for (const id of [...ids].reverse()) cluster.restart(id);
      await converge(cluster);
      const recovered = cluster.node((await cluster.waitForLeader()).id);
      for (const entry of expected.values()) assert.deepEqual(await recovered.getValue(entry.key), entry);
      t.diagnostic(`seed=${seed}, acknowledged writes=${operation}, keys=${expected.size}`);
    });
  }
});
