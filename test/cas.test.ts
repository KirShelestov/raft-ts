import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { jsonValuesEqual, compareJsonNumbers } from "../src/core/json-equality.js";
import type { JsonValue } from "../src/core/types.js";
import { HttpCluster } from "./support/http-cluster.js";

function json(text: string): JsonValue { return parseJson(text) as JsonValue; }

async function post(cluster: HttpCluster, id: string, path: string, body: unknown): Promise<Response> {
  return fetch(cluster.url(id) + path, { method: "POST", body: stringifyJson(body) });
}

describe("atomic compare-and-set", () => {
  it("compares JSON by value, ignores object order and distinguishes booleans from numbers", () => {
    const equal = [["1", "1.0"], ["-0", "0e10000"], ["1e1000", "100e998"], ["1e-1000", "0.1e-999"],
      ['{"a":1,"b":[null,true]}', '{"b":[null,true],"a":1.0}'],
      ["9007199254740993", "9007199254740993.0"], ["0.123456789012345678901", "123456789012345678901e-21"]];
    for (const [left, right] of equal) assert.equal(jsonValuesEqual(json(left!), json(right!)), true, `${left} vs ${right}`);
    const different = [["true", "1"], ["false", "0"], ["null", "0"], ["[1,2]", "[2,1]"], ["[]", "{}"],
      ["9007199254740993", "9007199254740992"], ["1e309", "2e309"], ["1e-400", "2e-400"],
      ['{"__proto__":1}', '{}'], ['{"constructor":true}', '{"constructor":1}']];
    for (const [left, right] of different) assert.equal(jsonValuesEqual(json(left!), json(right!)), false, `${left} vs ${right}`);
    for (const [left, right, order] of [["-2", "-1", -1], ["0", "-1", 1], ["1e1000", "9e999", 1],
      ["1e-1000", "2e-1000", -1], ["-0", "0", 0]] as const) {
      assert.equal(compareJsonNumbers(json(left) as number, json(right) as number), order);
    }
  });

  it("compares long numeric tokens without expanding huge exponents or rounding away significant digits", () => {
    const digits = "1" + "0".repeat(200_000) + "1";
    const precise = json(digits + "e-200000");
    assert.equal(jsonValuesEqual(precise, json("10")), false);
    assert.equal(jsonValuesEqual(precise, json(digits + "0e-200001")), true);
    assert.equal(jsonValuesEqual(json("1e1000000000"), json("10e999999999")), true);
    assert.equal(jsonValuesEqual(json("1e-1000000000"), json("0")), false);
  });

  it("matches an independent BigInt comparison oracle on 1200 generated decimal pairs and equivalent spellings", () => {
    let state = 0x12345678;
    const rng = () => { state = (Math.imul(state, 1664525) + 1013904223) >>> 0; return state / 4294967296; };
    const number = () => {
      const digits = String(1 + Math.floor(rng() * 9)) + Array.from({ length: Math.floor(rng() * 40) },
        () => Math.floor(rng() * 10)).join("");
      const signed = (rng() < 0.5 ? "-" : "") + digits;
      const exponent = Math.floor(rng() * 60) - 30;
      return { signed, exponent, token: `${signed}e${exponent}` };
    };
    for (let i = 0; i < 1200; i++) {
      const a = number();
      const b = number();
      const exponent = Math.min(a.exponent, b.exponent);
      const left = BigInt(a.signed) * 10n ** BigInt(a.exponent - exponent);
      const right = BigInt(b.signed) * 10n ** BigInt(b.exponent - exponent);
      const order = left === right ? 0 : left < right ? -1 : 1;
      assert.equal(compareJsonNumbers(json(a.token) as number, json(b.token) as number), order);
      assert.equal(jsonValuesEqual(json(a.token), json(b.token)), order === 0);
      const alias = `${a.signed}0e${a.exponent - 1}`;
      assert.equal(jsonValuesEqual(json(a.token), json(alias)), true);
    }
  });

  it("handles missing keys, stored null, structural equality, redirects and precise numbers over real HTTP", async (t) => {
    const cluster = new HttpCluster(["n1", "n2", "n3"]);
    t.after(() => cluster.close());
    await cluster.start();
    const leader = await cluster.leader();
    const follower = cluster.ids.find((id) => id !== leader.id)!;
    const missing = await post(cluster, leader.id, "/cas", { key: "missing", expected: null, new: true });
    assert.equal(missing.status, 404);
    assert.deepEqual(await missing.json(), { error: "not_found" });
    const saved = json('{"a":9007199254740993,"b":[true,null,1e309]}');
    assert.equal((await post(cluster, leader.id, "/query", { key: "key", value: saved })).status, 200);
    const mismatch = await post(cluster, leader.id, "/cas", { key: "key", expected: json('{"a":9007199254740992,"b":[true,null,1e309]}'), new: false });
    assert.equal(mismatch.status, 412);
    assert.deepEqual(await mismatch.json(), { error: "mismatch" });
    const redirect = await fetch(cluster.url(follower) + "/cas?tag=a%2Bb", { method: "POST", redirect: "manual",
      body: '{"key":"key","expected":null,"new":1}' });
    assert.equal(redirect.status, 307);
    assert.equal(redirect.headers.get("location"), cluster.url(leader.id) + "/cas?tag=a%2Bb");
    const result = await post(cluster, follower, "/cas", { key: "key", expected: json('{"b":[true,null,1e309],"a":9007199254740993.0}'), new: null });
    assert.equal(result.status, 200);
    assert.equal(result.redirected, true);
    const { leader_log_index: index } = await result.json() as { leader_log_index: number };
    assert.equal(leader.showLog().entries[index - 1]!.kind, "kv-cas");
    assert.deepEqual(await leader.getValue("key"), { key: "key", value: null });
    const nullable = await post(cluster, follower, "/cas", { key: "key", expected: null, new: false });
    assert.equal(nullable.status, 200);
    await nullable.arrayBuffer();
    const boolean = await post(cluster, follower, "/cas", { key: "key", expected: 0, new: "wrong" });
    assert.equal(boolean.status, 412);
    await boolean.arrayBuffer();
    assert.deepEqual(await leader.getValue("key"), { key: "key", value: false });
  });

  it("allows exactly one of 60 competing CAS operations to replace the same expected value", async (t) => {
    const cluster = new HttpCluster(["n1", "n2", "n3"]);
    t.after(() => cluster.close());
    await cluster.start();
    let leader = await cluster.leader();
    await leader.setValue({ key: "race", value: 0 });
    const results = await Promise.all(Array.from({ length: 60 }, async (_, i) => {
      const response = await post(cluster, cluster.ids[i % 3]!, "/cas", { key: "race", expected: 0, new: i + 1 });
      const payload = await response.json() as { error?: string; leader_log_index?: number };
      if (response.status === 200) {
        assert.equal(leader.showLog().entries[payload.leader_log_index! - 1]!.kind, "kv-cas");
      } else {
        assert.equal(response.status, 412);
        assert.deepEqual(payload, { error: "mismatch" });
      }
      return { status: response.status, value: i + 1 };
    }));
    const winners = results.filter((result) => result.status === 200);
    assert.equal(winners.length, 1);
    assert.deepEqual(await leader.getValue("race"), { key: "race", value: winners[0]!.value });
    const failed = leader.id;
    await cluster.crash(failed);
    leader = await cluster.leader();
    assert.deepEqual(await leader.getValue("race"), { key: "race", value: winners[0]!.value });
    await cluster.restart(failed);
    await cluster.applied(leader.status().lastApplied);
  });

  it("serializes successful counter increments with retries against the latest committed value", async (t) => {
    const cluster = new HttpCluster(["n1", "n2", "n3"]);
    t.after(() => cluster.close());
    await cluster.start();
    const leader = await cluster.leader();
    await leader.setValue({ key: "counter", value: 0 });
    const successes = new Set<number>();
    await Promise.all(Array.from({ length: 8 }, async (_, client) => {
      for (let step = 0; step < 8; step++) {
        for (let attempt = 0; ; attempt++) {
          assert.ok(attempt < 200);
          const read = await leader.getValue("counter");
          const value = read.value as number;
          const response = await post(cluster, cluster.ids[client % 3]!, "/cas", { key: "counter", expected: value, new: value + 1 });
          const payload = await response.json() as { leader_log_index?: number; error?: string };
          if (response.status === 200) {
            assert.ok(!successes.has(payload.leader_log_index!));
            successes.add(payload.leader_log_index!);
            break;
          }
          assert.equal(response.status, 412);
          assert.deepEqual(payload, { error: "mismatch" });
        }
      }
    }));
    assert.equal(successes.size, 64);
    assert.deepEqual(await leader.getValue("counter"), { key: "counter", value: 64 });
  });
});
