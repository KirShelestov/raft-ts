import { stringifyJson } from "../codec/validation.js";
import type {
  AppendEntriesArgs,
  AppendEntriesResult,
  RequestVoteArgs,
  RequestVoteResult,
} from "../core/messages.js";
import type { RaftTransport } from "../core/transport.js";
import type { NodeId } from "../core/types.js";
import { parseAppendEntriesResult, parseRequestVoteResult } from "../rpc/codec.js";
import { maxJsonBodyBytes } from "../rpc/limits.js";
import { RaftRoutes } from "../rpc/routes.js";

export class HttpTransport implements RaftTransport {
  constructor(
    private readonly peerUrls: ReadonlyMap<NodeId, string>,
    private readonly timeoutMs: number,
  ) {}

  requestVote(peer: NodeId, args: RequestVoteArgs): Promise<RequestVoteResult> {
    return this.call(peer, RaftRoutes.requestVote, JSON.stringify(args), parseRequestVoteResult);
  }

  async appendEntries(peer: NodeId, args: AppendEntriesArgs): Promise<AppendEntriesResult> {
    const body = stringifyJson(args);
    if (args.entries.length <= 1 || Buffer.byteLength(body) <= maxJsonBodyBytes) {
      return this.call(peer, RaftRoutes.appendEntries, body, parseAppendEntriesResult);
    }

    const midpoint = Math.floor(args.entries.length / 2);
    const entries = args.entries.slice(0, midpoint);
    const result = await this.appendEntries(peer, { ...args, entries });
    if (!result.success || result.term !== args.term) {
      return result;
    }
    return this.appendEntries(peer, {
      ...args,
      prevLogIndex: args.prevLogIndex + midpoint,
      prevLogTerm: entries[midpoint - 1]!.term,
      entries: args.entries.slice(midpoint),
    });
  }

  private async call<T>(peer: NodeId, path: string, body: string, parse: (value: unknown) => T): Promise<T> {
    const baseUrl = this.peerUrls.get(peer);
    if (baseUrl === undefined) {
      throw new Error(`Unknown peer: ${peer}`);
    }
    const response = await fetch(new URL(path, baseUrl), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!response.ok) {
      throw new Error(`${peer} responded with HTTP ${response.status}`);
    }
    return parse(await response.json());
  }
}
