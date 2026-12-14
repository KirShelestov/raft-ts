import assert from "node:assert/strict";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { describe, it, type TestContext } from "node:test";
import { createHttpServer } from "../src/api/http-server.js";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { maxQueryBodyBytes } from "../src/rpc/limits.js";
import { TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

async function serve(t: TestContext, cluster: TestCluster, id: string): Promise<string> {
  const server = createHttpServer(cluster.node(id));
  t.after(() => { server.close(); server.closeAllConnections(); });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

function post(base: string, body: unknown): Promise<Response> {
  return fetch(base + "/query", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  });
}

describe("updated third-part query contract", () => {
  it("returns leader_unknown before election and when a follower cannot redirect", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], {
      electionTimeoutMinMs: 2000, electionTimeoutMaxMs: 3000, heartbeatIntervalMs: 100,
    });
    t.after(() => cluster.shutdown());
    const base = await serve(t, cluster, "n1");
    for (const response of [await post(base, { key: "k", value: true }), await fetch(base + "/query?key=k")]) {
      assert.equal(response.status, 503);
      assert.deepEqual(await response.json(), { error: "leader_unknown" });
    }
    assert.equal(cluster.node("n1").status().lastLogIndex, 0);
  });

  it("validates keys, required values, malformed JSON and the body limit without appending", async (t) => {
    const cluster = TestCluster.ofSize(1);
    t.after(() => cluster.shutdown());
    await cluster.waitForLeader();
    const base = await serve(t, cluster, "n1");
    const before = cluster.node("n1").status().lastLogIndex;
    for (const body of [null, [], {}, { key: "k" }, { value: true }, { key: 1, value: true }, { key: null, value: false }]) {
      const response = await post(base, body);
      assert.equal(response.status, 422);
      const { detail } = await response.json() as { detail: { loc: unknown[]; msg: string; type: string }[] };
      assert.ok(detail.length > 0);
      assert.ok(detail[0]!.loc.length > 0);
    }
    for (const body of ["", "{", '{"key":"k","value":NaN}', JSON.stringify({ key: "k", value: "x".repeat(maxQueryBodyBytes) })]) {
      const response = await fetch(base + "/query", { method: "POST", body });
      assert.equal(response.status, 422);
      await response.arrayBuffer();
    }
    assert.equal(cluster.node("n1").status().lastLogIndex, before);
  });

  it("distinguishes missing keys, null, false and zero without adding read entries", async (t) => {
    const cluster = TestCluster.ofSize(1);
    t.after(() => cluster.shutdown());
    await cluster.waitForLeader();
    const base = await serve(t, cluster, "n1");
    for (const value of [null, false, 0, "", [], {}, { __proto__: null, a: [true, null] }]) {
      const written = await post(base, { key: "key", value });
      assert.equal(written.status, 200);
      const { leader_log_index: index } = await written.json() as { leader_log_index: number };
      assert.ok(Number.isInteger(index));
      assert.equal(cluster.node("n1").showLog().entries[index - 1]!.kind, "kv-set");
      const read = await fetch(base + "/query?key=key");
      assert.equal(read.status, 200);
      assert.deepEqual(await read.json(), JSON.parse(JSON.stringify({ key: "key", value })));
      assert.equal(cluster.node("n1").status().lastLogIndex, index);
    }
    const missing = await fetch(base + "/query?key=absent");
    assert.equal(missing.status, 404);
    assert.deepEqual(await missing.json(), { error: "not_found" });
  });

  it("times out an uncommitted write with apply_timeout and keeps reads on the applied prefix", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    await leader.setValue({ key: "k", value: "confirmed" });
    const base = await serve(t, cluster, leader.id);
    cluster.network.isolate(leader.id);
    const response = await post(base, { key: "k", value: "unconfirmed" });
    assert.equal(response.status, 503);
    assert.deepEqual(await response.json(), { error: "apply_timeout" });
    assert.deepEqual(await leader.getValue("k"), { key: "k", value: "confirmed" });
  });

  it("returns entry_lost instead of redirecting an already accepted write after stepping down", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    const base = await serve(t, cluster, leader.id);
    cluster.network.isolate(leader.id);
    const before = leader.status().lastLogIndex;
    const pending = post(base, { key: "k", value: "pending" });
    await waitFor(() => leader.status().lastLogIndex > before || undefined);
    leader.handleRequestVote({ term: leader.status().currentTerm + 10, candidateId: "nobody",
      lastLogIndex: 0, lastLogTerm: 0 });
    const response = await pending;
    assert.equal(response.status, 409);
    assert.deepEqual(await response.json(), { error: "entry_lost" });
    assert.equal(response.headers.get("location"), null);
  });

  it("preserves 100 concurrent writes through leader failure, catch-up and a full restart", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3", "n4", "n5"], {
      electionTimeoutMinMs: 500, electionTimeoutMaxMs: 900, heartbeatIntervalMs: 50,
    });
    t.after(() => cluster.shutdown());
    let leader = cluster.node((await cluster.waitForLeader()).id);
    const writes = Array.from({ length: 100 }, (_, i) => ({ key: `key /?&Ж${i}`,
      value: { enabled: i % 2 === 0, array: [null, i, { text: "Привет 🌊" }] } }));
    const indices = await Promise.all(writes.map((entry) => leader.setValue(entry)));
    assert.equal(new Set(indices.map((result) => result.leader_log_index)).size, writes.length);
    const committed = leader.status().lastApplied;
    await waitFor(() => cluster.statuses().every((s) => s.lastApplied >= committed) || undefined);
    const crashedId = leader.id;
    cluster.crash(crashedId);
    leader = cluster.node((await cluster.waitForLeader(cluster.ids.filter((id) => id !== crashedId))).id);
    for (const entry of writes) assert.deepEqual(await leader.getValue(entry.key), entry);
    cluster.restart(crashedId);
    await waitFor(() => cluster.statuses().every((s) => s.lastApplied >= leader.status().lastApplied) || undefined);
    for (const id of cluster.ids) cluster.crash(id);
    for (const id of cluster.ids) cluster.restart(id);
    leader = cluster.node((await cluster.waitForLeader()).id);
    await waitFor(() => leader.status().lastApplied === leader.status().lastLogIndex || undefined);
    for (const entry of writes) assert.deepEqual(await leader.getValue(entry.key), entry);
  });

  it("keeps numeric JSON tokens exact through cloning and serialization", () => {
    for (const token of ["9007199254740993", "-9007199254740993", "1e309", "1e-400", "0.123456789012345678901", "-0", "1e20"]) {
      const parsed = parseJson(`{"value":${token}}`);
      const encoded = stringifyJson(structuredClone(parsed));
      assert.equal(stringifyJson(parseJson(encoded)), encoded);
      if (!["-0", "1e20"].includes(token)) assert.equal(encoded, `{"value":${token}}`);
    }
  });
});
