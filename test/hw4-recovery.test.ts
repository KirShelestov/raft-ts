import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { OperationRejectedError } from "../src/core/raft-node.js";
import type { KeyValue } from "../src/core/types.js";
import { FileStateStorage } from "../src/storage/file-state-storage.js";
import { HttpCluster } from "./support/http-cluster.js";
import { TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

const held = (error: unknown) => error instanceof OperationRejectedError && error.code === "lease_held";
const retired = (error: unknown) => error instanceof OperationRejectedError && error.code === "owner_retired";

function random(seed: number): () => number {
  let value = seed;
  return () => { value = (Math.imul(value, 1664525) + 1013904223) >>> 0; return value / 4294967296; };
}

describe("fourth-part recovery and lease safety", () => {
  it("replays CAS, expirations and released owners from files and protects leases with a new clock origin", async (t) => {
    let now = 0;
    const directory = mkdtempSync(join(tmpdir(), "raft-hw4-recovery-"));
    const cluster = new HttpCluster(["n1", "n2", "n3"], { monotonicNow: () => now,
      storage: (id) => new FileStateStorage(join(directory, `${id}.json`)) });
    t.after(async () => { await cluster.close(); rmSync(directory, { recursive: true, force: true }); });
    await cluster.start();
    let leader = await cluster.leader();
    const saved = parseJson('{"key":"value","value":{"a":9007199254740993,"b":[null,true,1e309]}}') as KeyValue;
    await leader.setValue({ key: saved.key, value: null });
    await leader.compareAndSet({ key: saved.key, expected: null, new: saved.value });
    await leader.acquireLease({ key: "live", owner_id: "live-owner", ttl: 1 });
    await leader.acquireLease({ key: "released", owner_id: "released-owner", ttl: 1 });
    await leader.releaseLease({ key: "released", owner_id: "released-owner" });
    await leader.acquireLease({ key: "expired", owner_id: "expired-owner", ttl: 0.1 });
    now = 102;
    await leader.acquireLease({ key: "expired", owner_id: "replacement", ttl: 1 });
    const last = leader.status().lastApplied;
    await cluster.applied(last);
    await cluster.close();
    now = -1_000_000_000;
    for (const id of cluster.ids) await cluster.restart(id);
    leader = await cluster.leader();
    assert.equal(stringifyJson(await leader.getValue(saved.key)), stringifyJson(saved));
    await assert.rejects(leader.acquireLease({ key: "released", owner_id: "released-owner", ttl: 1 }), retired);
    await assert.rejects(leader.acquireLease({ key: "expired", owner_id: "expired-owner", ttl: 1 }), retired);
    await assert.rejects(leader.acquireLease({ key: "live", owner_id: "other", ttl: 1 }), held);
    now += 900;
    await assert.rejects(leader.acquireLease({ key: "live", owner_id: "other", ttl: 1 }), held);
    now += 102;
    await leader.acquireLease({ key: "live", owner_id: "other", ttl: 1 });
    await assert.rejects(leader.acquireLease({ key: "live", owner_id: "live-owner", ttl: 1 }), retired);
    now += 1002;
    await leader.acquireLease({ key: "live", owner_id: "third", ttl: 1 });
  });

  for (const seed of [17, 91, 12345]) {
    it(`never grants overlapping client lease intervals through failovers, seed=${seed}`, async (t) => {
      let now = 0;
      const rng = random(seed);
      const cluster = new TestCluster(["n1", "n2", "n3"], {
        electionTimeoutMinMs: 300, electionTimeoutMaxMs: 550, heartbeatIntervalMs: 25,
      }, () => now);
      t.after(() => cluster.shutdown());
      let leader = cluster.node((await cluster.waitForLeader()).id);
      await waitFor(() => leader.status().lastApplied === leader.status().lastLogIndex || undefined);
      const clients = new Map<string, { owner: string; until: number }>();
      let grants = 0;
      for (let step = 0; step < 60; step++) {
        now += Math.floor(rng() * 200);
        if (step % 15 === 14) {
          const failed = leader.id;
          cluster.crash(failed);
          leader = cluster.node((await cluster.waitForLeader(cluster.ids.filter((id) => id !== failed))).id);
          await waitFor(() => leader.status().lastApplied === leader.status().lastLogIndex || undefined);
          cluster.restart(failed);
        }
        const key = `resource-${Math.floor(rng() * 3)}`;
        const previous = clients.get(key);
        const live = previous !== undefined && now < previous.until;
        if (live && rng() < 0.2) {
          await leader.releaseLease({ key, owner_id: previous.owner });
          clients.delete(key);
          await assert.rejects(leader.acquireLease({ key, owner_id: previous.owner, ttl: 1 }), retired);
          continue;
        }
        const owner = live && rng() < 0.5 ? previous.owner : `s${seed}-step${step}`;
        const ttl = 0.3 + Math.floor(rng() * 5) / 10;
        try {
          await leader.acquireLease({ key, owner_id: owner, ttl });
          assert.ok(!live || previous.owner === owner, `overlap at seed=${seed}, step=${step}, key=${key}`);
          clients.set(key, { owner, until: now + ttl * 1000 });
          grants++;
        } catch (error) {
          assert.ok(held(error), String(error));
        }
      }
      assert.ok(grants > 10);
      t.diagnostic(`seed=${seed}, successful grants/renewals=${grants}, forced leader failures=4`);
    });
  }
});
