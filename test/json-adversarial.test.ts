import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { createHttpServer } from "../src/api/http-server.js";
import { parseJson, stringifyJson } from "../src/codec/validation.js";
import { RaftNode } from "../src/core/raft-node.js";
import { maxQueryBodyBytes } from "../src/rpc/limits.js";
import { FileStateStorage } from "../src/storage/file-state-storage.js";
import { unreachableTransport } from "./support/single-node.js";
import { waitFor } from "./support/wait.js";

function random(seed: number): () => number {
  let value = seed >>> 0;
  return () => { value = (Math.imul(value, 1664525) + 1013904223) >>> 0; return value / 4294967296; };
}

function numericValue(token: string): string {
  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(token)!;
  const fraction = match[3] ?? "";
  let coefficient = BigInt(match[1]! + match[2]! + fraction);
  let exponent = BigInt(match[4] ?? "0") - BigInt(fraction.length);
  if (coefficient === 0n) return "0";
  while (coefficient % 10n === 0n) { coefficient /= 10n; exponent++; }
  return `${coefficient}e${exponent}`;
}

describe("adversarial JSON and HTTP payloads", () => {
  it("preserves the independent BigInt decimal value of 3000 seeded JSON numbers", () => {
    const rng = random(20261214);
    const tokens = ["-0", "0.0", "5e-324", "2.2250738585072014e-308", "1.7976931348623157e308",
      "1.7976931348623159e308", "9007199254740993", "-9007199254740993", "1e-1000000000", "1e1000000000"];
    for (let i = 0; i < 3000; i++) {
      const digits = Array.from({ length: 1 + Math.floor(rng() * 75) }, () => Math.floor(rng() * 10)).join("");
      const whole = (1 + Math.floor(rng() * 9)) + digits;
      const fraction = rng() < 0.6 ? "." + digits : "";
      tokens.push(`${rng() < 0.5 ? "-" : ""}${whole}${fraction}e${Math.floor(rng() * 1200) - 600}`);
    }
    for (const token of tokens) {
      const encoded = stringifyJson(structuredClone(parseJson(token)));
      assert.equal(numericValue(encoded), numericValue(token), `number changed: ${token} -> ${encoded}`);
      assert.equal(stringifyJson(parseJson(encoded)), encoded);
    }
  });

  it("round-trips hostile keys, generated JSON, exact numbers, deep objects and byte limits through disk", async (t) => {
    const directory = mkdtempSync(join(tmpdir(), "raft-json-adversarial-"));
    const storage = new FileStateStorage(join(directory, "node.json"));
    let node!: RaftNode;
    let server!: ReturnType<typeof createHttpServer>;
    t.after(() => {
      node?.stop(); server?.close(); server?.closeAllConnections();
      rmSync(directory, { recursive: true, force: true });
    });
    const boot = async (): Promise<string> => {
      node = new RaftNode({ id: "n1", peers: [], storage, transport: unreachableTransport,
        timing: { electionTimeoutMinMs: 30, electionTimeoutMaxMs: 60, heartbeatIntervalMs: 10 } });
      node.start();
      await waitFor(() => node.status().role === "leader" || undefined);
      server = createHttpServer(node);
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    };
    let base = await boot();
    const rng = random(42);
    const text = ["", "\u0000\u0001\b\n\r\t", "Ж 日本語 🌊", "\ud800", "\udfff", '"\\/<>', "__proto__"];
    const value = (depth = 0): unknown => {
      const choice = Math.floor(rng() * (depth >= 4 ? 5 : 7));
      switch (choice) {
        case 0: return null;
        case 1: return rng() > 0.5;
        case 2: return (rng() - 0.5) * 1e20;
        case 3: return text[Math.floor(rng() * text.length)];
        case 4: return Math.floor(rng() * 10000);
        case 5: return Array.from({ length: Math.floor(rng() * 5) }, () => value(depth + 1));
        default: return Object.fromEntries(Array.from({ length: Math.floor(rng() * 5) }, (_, i) =>
          [text[Math.floor(rng() * text.length)]! + i, value(depth + 1)]));
      }
    };
    const keys = ["__proto__", "constructor", "toString", "hasOwnProperty", "null", "undefined", " ", "0",
      "\u0000\n\r\t", "a+b & /?#=%", "é", "e\u0301", "Ж日本語🌊", "\ud800"];
    const expected = new Map<string, string>();
    const write = async (body: string): Promise<void> => {
      const pair = JSON.parse(body) as { key: string };
      const before = node.status().lastLogIndex;
      const response = await fetch(base + "/query", { method: "POST", body });
      assert.equal(response.status, 200, await response.clone().text());
      assert.deepEqual(await response.json(), { leader_log_index: before + 1 });
      expected.set(pair.key, stringifyJson(parseJson(body)));
    };
    for (let i = 0; i < 160; i++) {
      const key = i < keys.length ? keys[i]! : `generated-${i}`;
      await write(JSON.stringify({ key, value: value() }));
    }
    await write('{"key":"exact","value":{"__proto__":{"polluted":true},"constructor":false,"numbers":[9007199254740993,1e309,1e-400,0.123456789012345678901]}}');
    let deep: unknown = true;
    for (let i = 0; i < 120; i++) deep = { nested: [deep] };
    await write(JSON.stringify({ key: "deep", value: deep }));
    await write(JSON.stringify({ key: "wide", value: Object.fromEntries(Array.from({ length: 1500 }, (_, i) => [`k${i}`, i % 2 === 0])) }));
    const check = async (): Promise<void> => {
      for (const [key, body] of expected) {
        if (key === "\ud800") {
          assert.equal(stringifyJson(await node.getValue(key)), body);
          continue;
        }
        const response = await fetch(base + "/query?" + new URLSearchParams({ key }));
        assert.equal(response.status, 200, `key=${JSON.stringify(key)}`);
        assert.equal(stringifyJson(parseJson(await response.text())), body, `key=${JSON.stringify(key)}`);
      }
      assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
    };
    await check();
    const emptyBody = JSON.stringify({ key: "boundary", value: "" });
    const available = maxQueryBodyBytes - Buffer.byteLength(emptyBody);
    const exactBody = JSON.stringify({ key: "boundary", value: "я".repeat(Math.floor(available / 2))
      + (available % 2 === 0 ? "" : "x") });
    assert.equal(Buffer.byteLength(exactBody), maxQueryBodyBytes);
    await write(exactBody);
    const rejected = await fetch(base + "/query", { method: "POST", body: exactBody + " " });
    assert.equal(rejected.status, 422);
    await rejected.arrayBuffer();
    node.stop();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
    base = await boot();
    await check();
    assert.equal((await fetch(base + "/status")).status, 200);
    t.diagnostic(`file-backed payloads=${expected.size}, boundaryBytes=${Buffer.byteLength(exactBody)}`);
  });
});
