import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createConnection, createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { waitFor } from "./support/wait.js";

async function rawRequest(port: number, chunks: readonly (string | Buffer)[], end = false): Promise<string> {
  const socket = createConnection({ port, host: "127.0.0.1" });
  socket.setTimeout(3000, () => socket.destroy(new Error("Raw HTTP response timed out")));
  let response = "";
  socket.on("data", (chunk) => { response += chunk.toString(); });
  const closed = new Promise<string>((resolve, reject) => {
    socket.on("error", reject);
    socket.on("close", () => resolve(response));
  });
  await once(socket, "connect");
  for (const chunk of chunks) {
    socket.write(chunk);
    await delay(1);
  }
  if (end) socket.end();
  return closed;
}

describe("HTTP process resilience", () => {
  it("survives malformed request targets, interrupted bodies, split UTF-8 and disconnected clients", async (t) => {
    const directory = mkdtempSync(join(tmpdir(), "raft-http-resilience-"));
    const reservation = createServer();
    reservation.listen(0, "127.0.0.1");
    await once(reservation, "listening");
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>((resolve) => reservation.close(() => resolve()));
    const config = join(directory, "cluster.json");
    writeFileSync(config, JSON.stringify({ nodes: [{ id: "n1", url: `http://127.0.0.1:${port}` }] }));
    const child = spawn(process.execPath, ["--import", "tsx", "src/main.ts", "--id", "n1", "--config", config,
      "--data-dir", join(directory, "data")], { stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    child.stdout.on("data", (chunk) => { output += String(chunk); });
    child.stderr.on("data", (chunk) => { output += String(chunk); });
    t.after(async () => {
      if (child.exitCode === null && child.signalCode === null) {
        const exited = once(child, "exit"); child.kill("SIGTERM"); await exited;
      }
      rmSync(directory, { recursive: true, force: true });
    });
    const base = `http://127.0.0.1:${port}`;
    await waitFor(async () => {
      try {
        const response = await fetch(base + "/status");
        const status = await response.json() as { role: string };
        return status.role === "leader" || undefined;
      } catch { return undefined; }
    }, 5000);
    const healthy = async (): Promise<void> => {
      assert.equal(child.exitCode, null, output);
      assert.equal(child.signalCode, null, output);
      const response = await fetch(base + "/status");
      assert.equal(response.status, 200);
      await response.arrayBuffer();
    };
    for (const target of ["http://[broken/query", "//[broken/query", "http://%/query", "http://[::1/query"]) {
      const response = await rawRequest(port, [`GET ${target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n`]);
      assert.match(response, /^HTTP\/1\.1 400 /, `target=${target}; process output=${output}`);
      await healthy();
    }
    await rawRequest(port, ['POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Length: 500\r\nConnection: close\r\n\r\n{"key":"partial","value":'], true);
    await healthy();
    const partial = await fetch(base + "/query?key=partial");
    assert.equal(partial.status, 404);
    await partial.arrayBuffer();
    const entry = { key: "byte-splits", value: "Ж🌊日本語\u0000" };
    const bytes = Buffer.from(JSON.stringify(entry));
    const chunks: (string | Buffer)[] = [`POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: ${bytes.length}\r\nConnection: close\r\n\r\n`];
    for (const byte of bytes) chunks.push(Buffer.from([byte]));
    assert.match(await rawRequest(port, chunks), /^HTTP\/1\.1 200 /);
    const read = await fetch(base + "/query?key=byte-splits");
    assert.equal(read.status, 200);
    assert.deepEqual(await read.json(), entry);
    const disconnected = createConnection({ port, host: "127.0.0.1" });
    await once(disconnected, "connect");
    const body = '{"key":"disconnected","value":true}';
    disconnected.end(`POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
    disconnected.destroy();
    await delay(30);
    await healthy();
    const final = await fetch(base + "/query", { method: "POST", body: '{"key":"after-abort","value":false}' });
    assert.equal(final.status, 200);
    await final.arrayBuffer();
  });
});
