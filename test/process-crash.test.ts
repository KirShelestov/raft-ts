import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import type { NodeStatus } from "../src/core/status.js";
import { waitFor } from "./support/wait.js";

describe("abrupt file-backed process failures", () => {
  it("preserves KV, CAS and live leases through SIGKILL of leaders and an abrupt full-cluster restart", async (t) => {
    const directory = mkdtempSync(join(tmpdir(), "raft-sigkill-"));
    const children = new Map<string, ChildProcess>();
    const members: { id: string; url: string }[] = [];
    let output = "";
    for (let i = 0; i < 3; i++) {
      const server = createServer();
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      members.push({ id: `n${i + 1}`, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}` });
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    const config = join(directory, "cluster.json");
    writeFileSync(config, JSON.stringify({ nodes: members, timing: {
      electionTimeoutMinMs: 600, electionTimeoutMaxMs: 1000, heartbeatIntervalMs: 75,
    }, rpcTimeoutMs: 500 }));
    const start = (id: string): void => {
      const child = spawn(process.execPath, ["--import", "tsx", "src/main.ts", "--id", id,
        "--config", config, "--data-dir", join(directory, "data")], { stdio: ["ignore", "pipe", "pipe"] });
      child.stdout?.on("data", (chunk) => { output += String(chunk); });
      child.stderr?.on("data", (chunk) => { output += String(chunk); });
      children.set(id, child);
    };
    const kill = async (id: string): Promise<void> => {
      const child = children.get(id)!;
      if (child.exitCode === null && child.signalCode === null) {
        const exited = once(child, "exit"); child.kill("SIGKILL"); await exited;
      }
      children.delete(id);
    };
    t.after(async () => {
      await Promise.all([...children.keys()].map(kill));
      rmSync(directory, { recursive: true, force: true });
    });
    const statuses = (): Promise<NodeStatus[]> => Promise.all(members.filter((m) => children.has(m.id)).map(async (m) => {
      const response = await fetch(m.url + "/status", { signal: AbortSignal.timeout(1000) });
      assert.equal(response.status, 200);
      return await response.json() as NodeStatus;
    }));
    const elect = async (): Promise<{ id: string; url: string }> => {
      try {
        return await waitFor(async () => {
          let states: NodeStatus[];
          try { states = await statuses(); } catch { return undefined; }
          const leaders = states.filter((s) => s.role === "leader");
          const leader = leaders[0];
          return leaders.length === 1 && leader && states.every((s) => s.leaderId === leader.id)
            && leader.lastApplied === leader.lastLogIndex ? members.find((m) => m.id === leader.id) : undefined;
        }, 10000);
      } catch (error) { throw new Error(output, { cause: error }); }
    };
    const expected = new Map<string, { key: string; value: unknown }>();
    const write = async (leader: { url: string }, round: number): Promise<number> => {
      const entry = { key: `confirmed-${round}`, value: { enabled: round % 2 === 0,
        nested: [null, "Ж🌊", round], bulk: "a".repeat(128 * 1024) } };
      const response = await fetch(leader.url + "/query", { method: "POST", body: JSON.stringify(entry) });
      assert.equal(response.status, 200, await response.clone().text());
      const result = await response.json() as { leader_log_index: number };
      assert.ok(Number.isInteger(result.leader_log_index));
      expected.set(entry.key, entry);
      return result.leader_log_index;
    };
    const casValue = '{"key":"cas-persist","value":{"enabled":true,"exact":[9007199254740993,1e309]}}';
    const verify = async (leader: { url: string }): Promise<void> => {
      const casRead = await fetch(leader.url + "/query?key=cas-persist");
      assert.equal(casRead.status, 200);
      assert.equal(await casRead.text(), casValue);
      for (const [key, owner_id, error] of [["protected-key", "intruder", "lease_held"],
        ["retired-key", "old-token", "owner_retired"]]) {
        const response = await fetch(leader.url + "/lock", { method: "POST",
          body: JSON.stringify({ key, owner_id, ttl: 60 }) });
        assert.equal(response.status, 412);
        assert.deepEqual(await response.json(), { error });
      }
      for (const entry of expected.values()) {
        const response = await fetch(leader.url + "/query?" + new URLSearchParams({ key: entry.key }));
        assert.equal(response.status, 200);
        assert.deepEqual(await response.json(), entry);
      }
    };
    for (const member of members) start(member.id);
    let leader = await elect();
    const initial = await fetch(leader.url + "/query", { method: "POST", body: '{"key":"cas-persist","value":null}' });
    assert.equal(initial.status, 200);
    await initial.arrayBuffer();
    const casWrite = await fetch(leader.url + "/cas", { method: "POST",
      body: '{"key":"cas-persist","expected":null,"new":{"enabled":true,"exact":[9007199254740993,1e309]}}' });
    assert.equal(casWrite.status, 200);
    await casWrite.arrayBuffer();
    for (const [key, owner_id] of [["protected-key", "holder"], ["retired-key", "old-token"]]) {
      const response = await fetch(leader.url + "/lock", { method: "POST", body: JSON.stringify({ key, owner_id, ttl: 60 }) });
      assert.equal(response.status, 200);
      await response.arrayBuffer();
    }
    const released = await fetch(leader.url + "/release", { method: "POST", body: '{"key":"retired-key","owner_id":"old-token"}' });
    assert.equal(released.status, 200);
    await released.arrayBuffer();
    for (let round = 0; round < 4; round++) {
      await write(leader, round);
      const failed = leader.id;
      await kill(failed);
      leader = await elect();
      await verify(leader);
      start(failed);
      await elect();
      const last = await write(leader, round + 10);
      await waitFor(async () => {
        try { return (await statuses()).every((s) => s.lastApplied >= last) || undefined; }
        catch { return undefined; }
      }, 10000);
    }
    const before = await statuses();
    await Promise.all([...children.keys()].map(kill));
    for (const member of [...members].reverse()) start(member.id);
    leader = await elect();
    await verify(leader);
    const after = await statuses();
    assert.ok(after.every((s) => s.currentTerm > Math.max(...before.map((s) => s.currentTerm))));
    assert.equal(expected.size, 8);
    t.diagnostic("four leader SIGKILLs, persistent CAS/exact numbers/active and retired owners, full SIGKILL restart");
  });
});
