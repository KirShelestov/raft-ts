import assert from "node:assert/strict";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { describe, it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createHttpServer } from "../src/api/http-server.js";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { HttpCluster } from "./support/http-cluster.js";
import { TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

async function post(base: string, path: string, body: unknown): Promise<Response> {
  return fetch(base + path, { method: "POST", body: stringifyJson(body) });
}

async function expectError(response: Response, status: number, error: string): Promise<void> {
  assert.equal(response.status, status);
  assert.deepEqual(await response.json(), { error });
}

describe("fourth-part HTTP contract", () => {
  it("redirects all mutations, isolates namespaces, expires tokens and returns applied indices", async (t) => {
    let now = 0;
    const cluster = new HttpCluster(["n1", "n2", "n3"], { monotonicNow: () => now });
    t.after(() => cluster.close());
    await cluster.start();
    const leader = await cluster.leader();
    const follower = cluster.ids.find((id) => id !== leader.id)!;
    const base = cluster.url(follower);
    for (const [path, body] of [["/cas", { key: "k", expected: null, new: true }],
      ["/lock", { key: "k", owner_id: "a", ttl: 1 }], ["/release", { key: "k", owner_id: "a" }]] as const) {
      const response = await fetch(base + path, { method: "POST", body: JSON.stringify(body), redirect: "manual" });
      assert.equal(response.status, 307);
      assert.equal(response.headers.get("location"), cluster.url(leader.id) + path);
      await response.arrayBuffer();
    }
    const submit = async (path: string, body: unknown, kind: string): Promise<number> => {
      const response = await post(base, path, body);
      assert.equal(response.status, 200, await response.clone().text());
      const payload = await response.json() as { leader_log_index: number };
      assert.deepEqual(Object.keys(payload), ["leader_log_index"]);
      assert.equal(leader.showLog().entries[payload.leader_log_index - 1]!.kind, kind);
      assert.ok(leader.status().lastApplied >= payload.leader_log_index);
      return payload.leader_log_index;
    };
    await submit("/query", { key: "k", value: null }, "kv-set");
    await submit("/lock", { key: "k", owner_id: "a", ttl: 1 }, "lease-acquire");
    await submit("/cas", { key: "k", expected: null, new: true }, "kv-cas");
    await expectError(await post(base, "/lock", { key: "k", owner_id: "b", ttl: 1 }), 412, "lease_held");
    await expectError(await post(base, "/release", { key: "k", owner_id: "b" }), 412, "owner_retired");
    now = 900;
    await submit("/lock", { key: "k", owner_id: "a", ttl: 2 }, "lease-acquire");
    now = 2000;
    await expectError(await post(base, "/lock", { key: "k", owner_id: "b", ttl: 1 }), 412, "lease_held");
    const released = await submit("/release", { key: "k", owner_id: "a" }, "lease-release");
    await expectError(await post(base, "/release", { key: "k", owner_id: "a" }), 412, "owner_retired");
    await expectError(await post(base, "/lock", { key: "k", owner_id: "a", ttl: 1 }), 412, "owner_retired");
    await submit("/lock", { key: "k", owner_id: "b", ttl: 0.1 }, "lease-acquire");
    now = 2102;
    await expectError(await post(base, "/release", { key: "k", owner_id: "b" }), 412, "owner_retired");
    await submit("/lock", { key: "k", owner_id: "c", ttl: 1 }, "lease-acquire");
    assert.deepEqual(await leader.getValue("k"), { key: "k", value: true });
    await cluster.applied(released);
  });

  it("validates every required field, numeric TTL boundaries and malformed JSON without appending", async (t) => {
    const cluster = new HttpCluster(["n1"]);
    t.after(() => cluster.close());
    await cluster.start();
    const leader = await cluster.leader();
    const base = cluster.url(leader.id);
    const invalid: [string, unknown][] = [
      ["/cas", null], ["/cas", []], ["/cas", {}], ["/cas", { key: "x", new: null }],
      ["/cas", { key: "x", expected: null }], ["/cas", { key: true, expected: null, new: 1 }],
      ["/lock", null], ["/lock", []], ["/lock", {}], ["/lock", { key: "x", owner_id: "a" }],
      ["/lock", { key: "", owner_id: "a", ttl: 1 }], ["/lock", { key: "x", owner_id: "", ttl: 1 }],
      ["/release", {}], ["/release", { key: "x" }], ["/release", { key: "", owner_id: "a" }],
      ["/release", { key: "x", owner_id: 1 }],
    ];
    for (const ttl of [0, -0, -1, 86401, "1", true, false, null, [], {}, "NaN"]) {
      invalid.push(["/lock", { key: "x", owner_id: "a", ttl }]);
    }
    const before = leader.status().lastLogIndex;
    for (const [path, body] of invalid) {
      const response = await post(base, path, body);
      assert.equal(response.status, 422, `${path} ${JSON.stringify(body)}`);
      const payload = await response.json() as { detail: { loc: unknown[]; msg: string; type: string }[] };
      assert.ok(payload.detail[0]?.loc.length);
      assert.equal(typeof payload.detail[0]?.msg, "string");
      assert.equal(typeof payload.detail[0]?.type, "string");
    }
    for (const ttl of ["86400.00000000000000001", "-1e-400", "1e309", "1e100000", "NaN"]) {
      const response = await fetch(base + "/lock", { method: "POST", body: `{"key":"x","owner_id":"a","ttl":${ttl}}` });
      assert.equal(response.status, 422, ttl);
      await response.arrayBuffer();
    }
    for (const path of ["/cas", "/lock", "/release"]) {
      const response = await fetch(base + path, { method: "POST", body: "{" });
      assert.equal(response.status, 422);
      await response.arrayBuffer();
    }
    assert.equal(leader.status().lastLogIndex, before);
    for (const [key, ttl] of [["tiny", "1e-400"], ["max", "86400"], ["fraction", "0.0001"]]) {
      const response = await post(base, "/lock", parseJson(`{"key":"${key}","owner_id":"${key}","ttl":${ttl}}`));
      assert.equal(response.status, 200);
      await response.arrayBuffer();
    }
    await leader.setValue({ key: "", value: null });
    const empty = await post(base, "/cas", { key: "", expected: null, new: false });
    assert.equal(empty.status, 200);
    await empty.arrayBuffer();
  });

  it("honors a real client deadline and allows a fresh owner after the server TTL expires", async (t) => {
    const cluster = new HttpCluster(["n1", "n2", "n3"]);
    t.after(() => cluster.close());
    await cluster.start();
    const leader = await cluster.leader();
    const base = cluster.url(cluster.ids.find((id) => id !== leader.id)!);
    const sentAt = performance.now();
    const acquired = await post(base, "/lock", { key: "clock", owner_id: "real-one", ttl: 0.6 });
    assert.equal(acquired.status, 200);
    await acquired.arrayBuffer();
    const receivedAt = performance.now();
    assert.ok(receivedAt < sentAt + 600, "acquire response must arrive before the client deadline to use the lease");
    await expectError(await post(base, "/lock", { key: "clock", owner_id: "real-two", ttl: 1 }), 412, "lease_held");
    await delay(Math.max(0, receivedAt + 650 - performance.now()));
    const next = await post(base, "/lock", { key: "clock", owner_id: "real-two", ttl: 1 });
    assert.equal(next.status, 200);
    await next.arrayBuffer();
    await expectError(await post(base, "/lock", { key: "clock", owner_id: "real-one", ttl: 1 }), 412, "owner_retired");
  });

  it("times out CAS, acquire and release without confirming state changes when quorum is lost", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], {
      electionTimeoutMinMs: 300, electionTimeoutMaxMs: 500, heartbeatIntervalMs: 30,
    }, () => 0);
    t.after(() => cluster.shutdown());
    const leader = cluster.node((await cluster.waitForLeader()).id);
    await waitFor(() => leader.status().lastApplied === leader.status().lastLogIndex || undefined);
    await leader.setValue({ key: "k", value: 0 });
    await leader.acquireLease({ key: "existing", owner_id: "one", ttl: 1 });
    const before = leader.status().commitIndex;
    cluster.network.isolate(leader.id);
    const server = createHttpServer(leader);
    t.after(() => { server.close(); server.closeAllConnections(); });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const responses = await Promise.all([
      post(base, "/cas", { key: "k", expected: 0, new: 1 }),
      post(base, "/lock", { key: "new", owner_id: "two", ttl: 1 }),
      post(base, "/release", { key: "existing", owner_id: "one" }),
    ]);
    for (const response of responses) await expectError(response, 503, "apply_timeout");
    assert.equal(leader.status().commitIndex, before);
    assert.deepEqual(await leader.getValue("k"), { key: "k", value: 0 });
  });

  it("returns leader_unknown for all new methods before election", async (t) => {
    const cluster = new HttpCluster(["n1"], { timing: {
      electionTimeoutMinMs: 2000, electionTimeoutMaxMs: 3000, heartbeatIntervalMs: 100,
    } });
    t.after(() => cluster.close());
    await cluster.start();
    for (const [path, body] of [["/cas", { key: "k", expected: null, new: true }],
      ["/lock", { key: "k", owner_id: "a", ttl: 1 }], ["/release", { key: "k", owner_id: "a" }]] as const) {
      await expectError(await post(cluster.url("n1"), path, body), 503, "leader_unknown");
    }
    assert.equal(cluster.node("n1").status().lastLogIndex, 0);
  });

  it("exposes leader_not_ready before the NoOp and entry_lost for an accepted command on step-down", async (t) => {
    const cluster = new TestCluster(["n1", "n2", "n3"], {
      electionTimeoutMinMs: 400, electionTimeoutMaxMs: 650, heartbeatIntervalMs: 30,
    }, () => 0);
    t.after(() => cluster.shutdown());
    cluster.network.injectFaults(() => ({ requestDelayMs: 100, responseDelayMs: 0,
      dropRequest: false, dropResponse: false, duplicate: false }));
    const status = await waitFor(() => cluster.statuses().find((state) => state.role === "leader"), 8000);
    const leader = cluster.node(status.id);
    cluster.network.isolate(leader.id);
    const server = createHttpServer(leader);
    t.after(() => { server.close(); server.closeAllConnections(); });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    for (const path of ["/lock", "/release"]) {
      await expectError(await post(base, path, { key: "k", owner_id: "a", ttl: 1 }), 503, "leader_not_ready");
    }
    cluster.network.healAll();
    await waitFor(() => leader.status().lastApplied === leader.status().lastLogIndex || undefined, 8000);
    cluster.network.isolate(leader.id);
    const before = leader.status().lastLogIndex;
    const pending = post(base, "/lock", { key: "k", owner_id: "a", ttl: 1 });
    await waitFor(() => leader.status().lastLogIndex > before || undefined);
    leader.handleRequestVote({ term: leader.status().currentTerm + 10, candidateId: "outsider", lastLogIndex: 0, lastLogTerm: 0 });
    await expectError(await pending, 409, "entry_lost");
  });
});
