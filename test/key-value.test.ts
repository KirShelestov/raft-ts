import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, rmdirSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { createHttpServer } from "../src/api/http-server.js";
import { parseQueryWrite } from "../src/api/codec.js";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { EntryLostError, RaftNode } from "../src/core/raft-node.js";
import { Role } from "../src/core/types.js";
import { FileStateStorage } from "../src/storage/file-state-storage.js";
import { unreachableTransport } from "./support/single-node.js";
import { fastTiming, TestCluster } from "./support/test-cluster.js";
import { waitFor } from "./support/wait.js";

async function readJson(response: Response, status: number): Promise<unknown> {
  assert.equal(response.status, status);
  return response.json();
}

describe("replicated key-value API", () => {
  it("validates /query, returns applied indices and exposes only user writes in /log", async (t) => {
    const cluster = TestCluster.ofSize(1);
    const node = cluster.node("n1");
    const server = createHttpServer(node);
    t.after(() => {
      cluster.shutdown();
      server.close();
      server.closeAllConnections();
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const get = (path: string): Promise<Response> => fetch(new URL(path, base));
    const post = (path: string, body: unknown): Promise<Response> => fetch(new URL(path, base), {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
    });
    await cluster.waitForLeader();

    const key = "hello /?#";
    const first = { key, value: { flags: [true, null, "ready"] } };
    const second = { key, value: 42 };
    const nullable = { key: "empty", value: null };
    const emptyKey = { key: "", value: "stored" };
    const bool = { key: "off", value: false };
    const query = `/query?${new URLSearchParams({ key })}`;

    assert.deepEqual(await readJson(await get("/log"), 200), []);
    assert.deepEqual(await readJson(await post("/query", first), 200), { leader_log_index: 2 });
    const firstRead = await get(query);
    assert.equal(firstRead.headers.get("cache-control"), "no-store");
    assert.deepEqual(await readJson(firstRead, 200), first);
    assert.deepEqual(await readJson(await post("/query", second), 200), { leader_log_index: 3 });
    assert.deepEqual(await readJson(await get(query), 200), second);
    assert.deepEqual(await readJson(await post("/query", nullable), 200), { leader_log_index: 4 });
    assert.deepEqual(await readJson(await get("/query?key=empty"), 200), nullable);
    assert.deepEqual(await readJson(await post("/query", emptyKey), 200), { leader_log_index: 5 });
    assert.deepEqual(await readJson(await post("/query", bool), 200), { leader_log_index: 6 });
    assert.deepEqual(await readJson(await get("/query?key=off"), 200), bool);

    const forgedValue = { key: "forged", value: "from a legacy command" };
    const opaque = { kind: "kv-set", ...forgedValue, command: forgedValue };
    await readJson(await post("/entries", { commands: [opaque] }), 200);
    assert.deepEqual(await readJson(await get("/query?key=forged"), 404), { error: "not_found" });

    const invalid = [
      { response: await get("/query"), loc: ["query", "key"] },
      { response: await get("/query?key="), loc: ["query", "key"] },
      { response: await post("/query", { key: "invalid" }), loc: ["body", "value"] },
      { response: await fetch(new URL("/query", base), {
        method: "POST", headers: { "content-type": "application/json" },
        body: '{"key":"invalid","value":[01]}',
      }), loc: ["body"] },
    ];
    for (const { response, loc } of invalid) {
      const payload = await readJson(response, 422) as {
        detail: { loc: unknown[]; msg: string; type: string }[];
      };
      const issue = payload.detail[0];
      assert.ok(issue);
      assert.deepEqual(issue.loc, loc);
      assert.equal(typeof issue.msg, "string");
      assert.equal(typeof issue.type, "string");
    }

    assert.deepEqual(await readJson(await get("/log"), 200), [first, second, nullable, emptyKey, bool]);
    const diagnostic = await readJson(await get("/raft/log"), 200) as {
      entries: { kind?: string; command: unknown }[];
    };
    assert.ok(diagnostic.entries.some(({ kind }) => kind === "noop"));
    assert.ok(diagnostic.entries.every(({ kind }) => kind !== "kv-get"));
    assert.ok(diagnostic.entries.some(({ kind, command }) =>
      kind === undefined && (command as { key?: string } | null)?.key === "forged"));
  });

  it("allows local reads but never confirms isolated writes after the majority elects a successor", async (t) => {
    const cluster = TestCluster.ofSize(3);
    t.after(() => cluster.shutdown());
    const oldLeader = cluster.node((await cluster.waitForLeader()).id);
    assert.ok((await oldLeader.setValue({ key: "color", value: "blue" })).leader_log_index > 0);
    const initialIndex = oldLeader.status().lastApplied;
    await waitFor(() => cluster.statuses().every(({ lastApplied }) => lastApplied >= initialIndex) || undefined);

    cluster.network.isolate(oldLeader.id);
    let staleReadSettled = false;
    const isolatedWrite = oldLeader.setValue({ key: "color", value: "uncommitted" })
      .finally(() => { staleReadSettled = true; });
    const rejected = assert.rejects(isolatedWrite, EntryLostError);
    void rejected.catch(() => {});

    const majority = cluster.ids.filter((id) => id !== oldLeader.id);
    const successor = cluster.node((await cluster.waitForLeader(majority)).id);
    const updated = { key: "color", value: "green" };
    await successor.setValue(updated);
    assert.deepEqual(await successor.getValue("color"), updated);
    assert.equal(staleReadSettled, false);
    assert.deepEqual(await oldLeader.getValue("color"), { key: "color", value: "blue" });
    cluster.network.heal(oldLeader.id);
    await rejected;
    await waitFor(() => oldLeader.status().lastApplied >= successor.status().lastApplied || undefined);
    assert.deepEqual(oldLeader.showKeyValueLog(), [{ key: "color", value: "blue" }, updated]);
  });

  it("replays file-backed writes using the new leader's NoOp before receiving a client request", async (t) => {
    const directory = mkdtempSync(join(tmpdir(), "raft-kv-"));
    const path = join(directory, "n1.json");
    let active: RaftNode | undefined;
    t.after(() => {
      active?.stop();
      rmSync(path, { force: true });
      rmSync(`${path}.tmp`, { force: true });
      rmdirSync(directory);
    });
    const boot = async (): Promise<RaftNode> => {
      const node = new RaftNode({
        id: "n1", peers: [], storage: new FileStateStorage(path),
        transport: unreachableTransport, timing: fastTiming,
      });
      active = node;
      node.start();
      await waitFor(() => node.status().role === Role.Leader || undefined);
      return node;
    };

    const original = await boot();
    const raw = '{"key":"persisted","value":["from disk",false,9007199254740993,1e309]}';
    const saved = parseQueryWrite(parseJson(raw));
    await original.setValue(saved);
    assert.ok(readFileSync(path, "utf8").includes(raw));
    const writeIndex = original.status().lastApplied;
    const previousTerm = original.status().currentTerm;
    original.stop();

    const restarted = await boot();
    assert.ok(restarted.status().currentTerm > previousTerm);
    assert.equal(restarted.status().commitIndex, writeIndex + 1);
    assert.equal(restarted.status().lastApplied, writeIndex + 1);
    assert.equal(restarted.showLog().entries.at(-1)?.kind, "noop");
    assert.deepEqual(await restarted.getValue(saved.key), saved);
    assert.equal(stringifyJson(await restarted.getValue(saved.key)), raw);
    assert.deepEqual(restarted.showKeyValueLog(), [saved]);
  });
});
