import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { ApplyTimeoutError, EntryLostError, KeyNotFoundError, NotLeaderError, type RaftNode } from "../core/raft-node.js";
import { InvalidMessageError, parseJson, stringifyJson } from "../codec/validation.js";
import type { NodeId } from "../core/types.js";
import { parseAppendEntriesArgs, parseRequestVoteArgs } from "../rpc/codec.js";
import { maxAppendEntriesBodyBytes, maxJsonBodyBytes, maxQueryBodyBytes } from "../rpc/limits.js";
import { parseCommands, parseQueryKey, parseQueryWrite, QueryValidationError } from "./codec.js";
import { RaftRoutes } from "../rpc/routes.js";

export type RaftHttpNode = Pick<RaftNode, "status" | "handleRequestVote" | "handleAppendEntries" | "showLog"
  | "submitEntries" | "getValue" | "setValue" | "showKeyValueLog">;

type RouteHandler = (body: unknown, query: URLSearchParams) => unknown;

export function createHttpServer(node: RaftHttpNode, peerUrls: ReadonlyMap<NodeId, string> = new Map()): Server {
  const routes = new Map<string, RouteHandler>([
    ["GET /status", () => node.status()],
    ["GET /log", () => node.showKeyValueLog()],
    ["GET /raft/log", () => node.showLog()],
    ["POST /entries", (body) => node.submitEntries(parseCommands(body))],
    ["POST /query", (body) => node.setValue(parseQueryWrite(body))],
    ["GET /query", (_body, query) => node.getValue(parseQueryKey(query))],
    [`POST ${RaftRoutes.requestVote}`, (body) => node.handleRequestVote(parseRequestVoteArgs(body))],
    [`POST ${RaftRoutes.appendEntries}`, (body) => node.handleAppendEntries(parseAppendEntriesArgs(body))],
  ]);

  return createServer((request, response) => {
    void handleRequest(routes, peerUrls, request, response);
  });
}

async function handleRequest(
  routes: ReadonlyMap<string, RouteHandler>,
  peerUrls: ReadonlyMap<NodeId, string>,
  request: IncomingMessage,
  response: ServerResponse,
): Promise<void> {
  let url: URL;
  try {
    url = new URL(request.url ?? "/", "http://localhost");
  } catch {
    sendJson(response, 400, { error: "Invalid request URL" });
    return;
  }
  const { pathname, search, searchParams } = url;
  const handler = routes.get(`${request.method} ${pathname}`);
  if (handler === undefined) {
    sendJson(response, 404, { error: `Route ${request.method} ${pathname} not found` });
    return;
  }
  if (request.method === "GET" && pathname === "/query") {
    response.setHeader("cache-control", "no-store");
  }
  try {
    const maxBodyBytes = pathname === RaftRoutes.appendEntries ? maxAppendEntriesBodyBytes
      : pathname === "/query" ? maxQueryBodyBytes : maxJsonBodyBytes;
    const body = request.method === "POST" ? await readJsonBody(request, maxBodyBytes) : undefined;
    sendJson(response, 200, await handler(body, searchParams));
  } catch (error) {
    if (pathname === "/query" && error instanceof KeyNotFoundError) {
      sendJson(response, 404, { error: "not_found" });
      return;
    }
    if (pathname === "/query" && error instanceof EntryLostError) {
      sendJson(response, 409, { error: "entry_lost" });
      return;
    }
    if (error instanceof NotLeaderError) {
      const leaderUrl = pathname === "/query" && error.leaderId !== null ? peerUrls.get(error.leaderId) : undefined;
      const payload = { error: error.message, leaderId: error.leaderId };
      if (leaderUrl !== undefined) {
        response.setHeader("location", new URL(pathname + search, leaderUrl).href);
        sendJson(response, 307, payload);
        return;
      }
      sendJson(response, pathname === "/query" ? 503 : 409,
        pathname === "/query" ? { error: "leader_unknown" } : payload);
      return;
    }
    if (error instanceof ApplyTimeoutError) {
      sendJson(response, 503, { error: pathname === "/query" ? "apply_timeout" : error.message });
      return;
    }
    if (error instanceof QueryValidationError) {
      sendJson(response, 422, { detail: [{ loc: error.loc, msg: error.message, type: error.type }] });
      return;
    }
    if (error instanceof InvalidMessageError) {
      if (pathname === "/query") {
        sendJson(response, 422, { detail: [{ loc: ["body"], msg: error.message, type: "value_error" }] });
        return;
      }
      sendJson(response, 400, { error: error.message });
      return;
    }
    sendJson(response, 500, { error: "Internal server error" });
  }
}

async function readJsonBody(request: IncomingMessage, maxBodyBytes: number): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    const buffer = chunk as Buffer;
    size += buffer.length;
    if (size > maxBodyBytes) {
      throw new InvalidMessageError("Request body is too large");
    }
    chunks.push(buffer);
  }
  return parseJson(Buffer.concat(chunks).toString("utf8"));
}

function sendJson(response: ServerResponse, statusCode: number, payload: unknown): void {
  const body = stringifyJson(payload);
  response.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(body),
  });
  response.end(body);
}
