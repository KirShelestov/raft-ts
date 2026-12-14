import { setTimeout as delay } from "node:timers/promises";
import { inspect } from "node:util";
import { LeaseStateMachine } from "./lease-state-machine.js";
import { KeyValueStateMachine } from "./key-value-state-machine.js";
import { LeaderState } from "./leader-state.js";
import { silentLogger, type Logger } from "./logger.js";
import type {
  AppendEntriesArgs,
  AppendEntriesResult,
  RequestVoteArgs,
  RequestVoteResult,
} from "./messages.js";
import { PersistentState } from "./persistent-state.js";
import { isAtLeastAsUpToDate } from "./raft-log.js";
import type { NodeStatus } from "./status.js";
import type { StateStorage } from "./storage.js";
import { ElectionTimer, HeartbeatTimer } from "./timers.js";
import { assertValidTiming, defaultTiming, type RaftTiming } from "./timing.js";
import type { RaftTransport } from "./transport.js";
import { Role, type KeyValue, type LogCommand, type LogEntry, type LogIndex,
  type NodeId, type Term, type CompareAndSet, type LeaseCommand, type LeaseInput, type LeaseOwner,
  type OperationError, type OperationResult } from "./types.js";

export interface RaftNodeOptions {
  readonly id: NodeId;
  readonly peers: readonly NodeId[];
  readonly storage: StateStorage;
  readonly transport: RaftTransport;
  readonly timing?: RaftTiming;
  readonly logger?: Logger;
  readonly random?: () => number;
  readonly monotonicNow?: () => number;
}

export class NotLeaderError extends Error {
  constructor(readonly leaderId: NodeId | null) {
    super("Client requests require a running leader");
  }
}

export class EntryLostError extends NotLeaderError {}

export class KeyNotFoundError extends Error {}

export class LeaderNotReadyError extends Error {}

export class OperationRejectedError extends Error {
  constructor(readonly code: OperationError) {
    super(code);
  }
}

export class ApplyTimeoutError extends Error {
  constructor() {
    super("Timed out waiting for log entries to be applied");
  }
}

interface AddedBatch {
  readonly firstIndex: LogIndex;
  readonly lastIndex: LogIndex;
  readonly term: Term;
}

type ApplyResult = string | KeyValue | OperationResult;

interface AppliedBatch<Result = ApplyResult> extends AddedBatch {
  readonly results: readonly Result[];
}

interface PendingApply {
  accept(result: ApplyResult): void;
  fail(error: unknown): void;
}

export class RaftNode {
  readonly id: NodeId;
  private readonly peers: readonly NodeId[];
  private readonly transport: RaftTransport;
  private readonly timing: RaftTiming;
  private readonly logger: Logger;
  private readonly state: PersistentState;
  private readonly keyValue = new KeyValueStateMachine();
  private readonly leases = new LeaseStateMachine();
  private readonly monotonicNow: () => number;
  private leaseReadyIndex: LogIndex | null = null;
  private readonly leaseDeadlines = new Map<string, { version: LogIndex; deadline: number }>();
  private readonly electionTimer: ElectionTimer;
  private readonly heartbeatTimer: HeartbeatTimer;

  private running = false;
  private role: Role = Role.Follower;
  private leaderId: NodeId | null = null;
  private commitIndex: LogIndex = 0;
  private lastApplied: LogIndex = 0;
  private leaderState: LeaderState | null = null;
  private votesReceived = new Set<NodeId>();
  private readonly replicationInFlight = new Map<NodeId, LeaderState>();
  // Keyed by the next result each client is waiting for.
  private readonly pendingApplies = new Map<LogIndex, PendingApply>();

  constructor(options: RaftNodeOptions) {
    if (options.peers.includes(options.id)) {
      throw new Error(`Node ${options.id} must not be listed among its own peers`);
    }
    if (new Set(options.peers).size !== options.peers.length) {
      throw new Error("Peer ids must be unique");
    }
    this.monotonicNow = options.monotonicNow ?? (() => performance.now());
    this.id = options.id;
    this.peers = [...options.peers];
    this.transport = options.transport;
    this.timing = options.timing ?? defaultTiming;
    assertValidTiming(this.timing);
    this.logger = options.logger ?? silentLogger;
    this.state = new PersistentState(options.storage);
    this.electionTimer = new ElectionTimer(
      this.timing.electionTimeoutMinMs,
      this.timing.electionTimeoutMaxMs,
      () => this.onElectionTimeout(),
      options.random,
    );
    this.heartbeatTimer = new HeartbeatTimer(this.timing.heartbeatIntervalMs, () => this.replicateToPeers());
  }

  start(): void {
    if (this.running) {
      return;
    }
    this.running = true;
    this.role = Role.Follower;
    this.leaderId = null;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.keyValue.reset();
    this.leases.reset();
    this.leaseReadyIndex = null;
    this.leaseDeadlines.clear();
    this.leaderState = null;
    this.replicationInFlight.clear();
    this.votesReceived.clear();
    this.logger.info(`started as follower in term ${this.state.currentTerm}`);
    this.electionTimer.reset();
  }

  stop(): void {
    if (!this.running) {
      return;
    }
    this.running = false;
    this.electionTimer.stop();
    this.heartbeatTimer.stop();
    this.rejectPendingApplies(null);
    this.logger.info("stopped");
  }

  status(): NodeStatus {
    return {
      id: this.id,
      role: this.role,
      currentTerm: this.state.currentTerm,
      votedFor: this.state.votedFor,
      leaderId: this.leaderId,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      lastLogIndex: this.state.log.lastIndex,
      lastLogTerm: this.state.log.lastTerm,
      peers: [...this.peers],
      leaderState: this.leaderState?.snapshot() ?? null,
    };
  }

  showLog(): { entries: readonly (LogEntry & { index: LogIndex })[]; commitIndex: LogIndex; lastApplied: LogIndex } {
    return {
      entries: this.state.log.toArray().map((entry, offset) => ({ index: offset + 1, ...entry })),
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
    };
  }

  showKeyValueLog(): readonly KeyValue[] {
    return this.state.log.toArray().flatMap((entry) => entry.kind === "kv-set" ? [entry.command] : []);
  }

  async setValue(entry: KeyValue): Promise<{ leader_log_index: LogIndex }> {
    const batch = await this.submitCommands([{ kind: "kv-set", command: entry }]);
    return { leader_log_index: batch.lastIndex };
  }

  async compareAndSet(entry: CompareAndSet): Promise<{ leader_log_index: LogIndex }> {
    return this.submitOperation([{ kind: "kv-cas", command: entry }]);
  }

  async acquireLease(input: LeaseInput): Promise<{ leader_log_index: LogIndex }> {
    this.requireLeaseLeader();
    if (!Number.isFinite(input.ttl) || input.ttl <= 0 || input.ttl > 86400) throw new RangeError("Invalid lease TTL");
    const commands = this.expireLeaseCommands(input.key);
    commands.push({ kind: "lease-acquire", command: { key: input.key, owner_id: input.owner_id,
      ttlMs: Math.ceil(input.ttl * 1000) + 1 } });
    return this.submitOperation(commands);
  }

  async releaseLease(input: LeaseOwner): Promise<{ leader_log_index: LogIndex }> {
    this.requireLeaseLeader();
    const commands = this.expireLeaseCommands(input.key);
    commands.push({ kind: "lease-release", command: { ...input, version: this.leases.get(input.key)?.version ?? 0 } });
    return this.submitOperation(commands);
  }

  private async submitOperation(commands: readonly LogCommand[]): Promise<{ leader_log_index: LogIndex }> {
    const batch = await this.submitCommands(commands);
    const result = batch.results.at(-1);
    if (typeof result !== "object" || !("error" in result)) throw new Error("Expected an operation result");
    if (result.error !== null) throw new OperationRejectedError(result.error);
    return { leader_log_index: batch.lastIndex };
  }

  private requireLeaseLeader(): void {
    this.requireLeader();
    if (this.leaseReadyIndex === null || this.lastApplied < this.leaseReadyIndex) throw new LeaderNotReadyError();
  }

  private expireLeaseCommands(key: string): LeaseCommand[] {
    const current = this.leases.get(key);
    if (current === undefined) return [];
    const deadline = this.leaseDeadlines.get(key);
    if (deadline?.version !== current.version) throw new LeaderNotReadyError();
    return this.monotonicNow() >= deadline.deadline
      ? [{ kind: "lease-expire", command: { key, version: current.version } }] : [];
  }

  async getValue(key: string): Promise<KeyValue> {
    this.requireLeader();
    const value = this.keyValue.get(key);
    if (value === undefined) {
      throw new KeyNotFoundError();
    }
    return value;
  }

  addEntries(commands: readonly unknown[]): AddedBatch {
    this.requireLeader();
    const batch = this.appendLocal(commands.map((command) => ({ command })));
    this.advanceCommitIndex();
    return batch;
  }

  async submitEntries(commands: readonly unknown[]): Promise<AppliedBatch<string>> {
    const batch = await this.submitCommands(commands.map((command) => ({ command })));
    return { ...batch, results: batch.results.map(String) };
  }

  private async submitCommands(commands: readonly LogCommand[]): Promise<AppliedBatch> {
    this.requireLeader();
    const batch = this.appendLocal(commands);

    return new Promise((resolve, reject) => {
      const results: ApplyResult[] = [];
      let nextIndex = batch.firstIndex;
      const timeout = setTimeout(() => pending.fail(new ApplyTimeoutError()), 5_000);

      const pending: PendingApply = {
        accept: (result) => {
          this.pendingApplies.delete(nextIndex);
          results.push(result);
          if (nextIndex === batch.lastIndex) {
            clearTimeout(timeout);
            resolve({ ...batch, results });
          } else {
            nextIndex++;
            this.pendingApplies.set(nextIndex, pending);
          }
        },
        fail: (error) => {
          this.pendingApplies.delete(nextIndex);
          clearTimeout(timeout);
          reject(error);
        },
      };

      this.pendingApplies.set(nextIndex, pending);
      try {
        this.advanceCommitIndex();
      } catch (error) {
        pending.fail(error);
      }
    });
  }

  private requireLeader(): void {
    if (!this.running || this.role !== Role.Leader) {
      throw new NotLeaderError(this.leaderId);
    }
  }

  private appendLocal(commands: readonly LogCommand[]): AddedBatch {
    if (commands.length === 0) {
      throw new RangeError("At least one command is required");
    }
    const firstIndex = this.state.log.lastIndex + 1;
    const term = this.state.currentTerm;
    this.state.replaceLog([
      ...this.state.log.toArray(),
      ...commands.map((command) => ({ term, ...command })),
    ]);
    return { firstIndex, lastIndex: this.state.log.lastIndex, term };
  }

  private rejectPendingApplies(leaderId: NodeId | null): void {
    const error = new EntryLostError(leaderId);
    for (const pending of this.pendingApplies.values()) {
      pending.fail(error);
    }
  }

  handleRequestVote(args: RequestVoteArgs): RequestVoteResult {
    this.observeTerm(args.term);
    if (args.term < this.state.currentTerm) {
      return this.voteResult(false);
    }
    const votedFor = this.state.votedFor;
    const canVote = votedFor === null || votedFor === args.candidateId;
    const candidateLog = { index: args.lastLogIndex, term: args.lastLogTerm };
    if (!canVote || !isAtLeastAsUpToDate(candidateLog, this.state.log.lastPosition())) {
      return this.voteResult(false);
    }
    if (votedFor === null) {
      this.state.recordVote(args.candidateId);
      this.logger.info(`voted for ${args.candidateId} in term ${args.term}`);
    }
    this.resetElectionTimer();
    return this.voteResult(true);
  }

  handleAppendEntries(args: AppendEntriesArgs): AppendEntriesResult {
    this.observeTerm(args.term);
    if (args.term < this.state.currentTerm) {
      return this.appendResult(false);
    }
    if (this.role === Role.Candidate) {
      this.becomeFollower();
    }
    this.recognizeLeader(args.leaderId);
    this.resetElectionTimer();
    if (this.state.log.termAt(args.prevLogIndex) !== args.prevLogTerm) {
      return this.appendResult(false);
    }
    const incoming = args.entries;
    const conflict = incoming.findIndex((entry, offset) =>
      this.state.log.termAt(args.prevLogIndex + offset + 1) !== entry.term);
    if (conflict !== -1) {
      this.state.replaceLog([
        ...this.state.log.toArray().slice(0, args.prevLogIndex + conflict),
        ...incoming.slice(conflict),
      ]);
    }
    this.commitUpTo(Math.min(args.leaderCommit, args.prevLogIndex + incoming.length));
    return this.appendResult(true);
  }

  private observeTerm(term: Term): boolean {
    if (term <= this.state.currentTerm) {
      return false;
    }
    this.logger.info(`observed newer term ${term} (was ${this.state.currentTerm})`);
    this.state.enterTerm(term);
    this.leaderId = null;
    this.becomeFollower();
    return true;
  }

  private onElectionTimeout(): void {
    if (!this.running || this.role === Role.Leader) {
      return;
    }
    if (this.role === Role.Candidate) {
      const quorum = Math.floor((this.peers.length + 1) / 2) + 1;
      this.logger.warn(
        `election in term ${this.state.currentTerm} timed out: received ${this.votesReceived.size}/${quorum} required votes `
        + `(cluster size ${this.peers.length + 1}); no quorum, retrying`,
      );
    }
    this.startElection();
  }

  private startElection(): void {
    this.role = Role.Candidate;
    this.leaderId = null;
    this.state.enterTerm(this.state.currentTerm + 1, this.id);
    this.votesReceived = new Set([this.id]);
    this.resetElectionTimer();
    this.logger.info(`election timeout, became candidate in term ${this.state.currentTerm}`);

    if (this.isMajority(this.votesReceived.size)) {
      this.becomeLeader();
      return;
    }

    const args: RequestVoteArgs = {
      term: this.state.currentTerm,
      candidateId: this.id,
      lastLogIndex: this.state.log.lastIndex,
      lastLogTerm: this.state.log.lastTerm,
    };
    for (const peer of this.peers) {
      this.requestVote(peer, args);
    }
  }

  private async requestVote(peer: NodeId, args: RequestVoteArgs): Promise<void> {
    while (this.isCandidateIn(args.term)) {
      try {
        const result = await this.transport.requestVote(peer, args);
        this.handleVoteResult(peer, args.term, result);
        return;
      } catch {
        await delay(this.timing.heartbeatIntervalMs);
      }
    }
  }

  private handleVoteResult(peer: NodeId, electionTerm: Term, result: RequestVoteResult): void {
    if (!this.running || this.observeTerm(result.term)) {
      return;
    }
    if (!this.isCandidateIn(electionTerm) || !result.voteGranted) {
      return;
    }
    this.votesReceived.add(peer);
    if (this.isMajority(this.votesReceived.size)) {
      this.becomeLeader();
    }
  }

  private becomeLeader(): void {
    const leaderState = new LeaderState(this.peers, this.state.log.lastIndex);
    try {
      // Replicating a current-term entry commits the inherited prefix too.
      this.leaseReadyIndex = this.appendLocal([{ kind: "noop", command: null }]).lastIndex;
      this.leaseDeadlines.clear();
    } catch (error) {
      this.logger.warn(`could not persist leader no-op: ${String(error)}`);
      return;
    }
    this.role = Role.Leader;
    this.leaderId = this.id;
    this.votesReceived.clear();
    this.leaderState = leaderState;
    this.electionTimer.stop();
    this.logger.info(`became leader in term ${this.state.currentTerm}`);
    this.advanceCommitIndex();
    this.heartbeatTimer.start();
  }

  private becomeFollower(): void {
    const previousRole = this.role;
    this.role = Role.Follower;
    this.leaseReadyIndex = null;
    this.leaseDeadlines.clear();
    this.leaderState = null;
    this.replicationInFlight.clear();
    this.votesReceived.clear();
    this.heartbeatTimer.stop();
    if (previousRole === Role.Leader) {
      this.rejectPendingApplies(this.leaderId);
      this.resetElectionTimer();
    }
    if (previousRole !== Role.Follower) {
      this.logger.info(`stepped down from ${previousRole} to follower in term ${this.state.currentTerm}`);
    }
  }

  private recognizeLeader(leaderId: NodeId): void {
    if (this.leaderId !== leaderId) {
      this.leaderId = leaderId;
      this.logger.info(`recognized ${leaderId} as leader of term ${this.state.currentTerm}`);
    }
  }

  private replicateToPeers(): void {
    // Retries in this round only carry entries already present at the tick.
    const lastLogIndex = this.state.log.lastIndex;
    for (const peer of this.peers) {
      void this.replicateToPeer(peer, lastLogIndex);
    }
  }

  private async replicateToPeer(peer: NodeId, lastLogIndex: LogIndex): Promise<void> {
    const progress = this.leaderState;
    if (!this.running || progress === null || this.replicationInFlight.get(peer) === progress) {
      return;
    }
    this.replicationInFlight.set(peer, progress);
    try {
      while (this.running && this.leaderState === progress) {
        const prevLogIndex = progress.nextIndexFor(peer) - 1;
        const args: AppendEntriesArgs = {
          term: this.state.currentTerm,
          leaderId: this.id,
          prevLogIndex,
          prevLogTerm: this.state.log.requireTermAt(prevLogIndex),
          entries: this.state.log.entriesFrom(prevLogIndex + 1, lastLogIndex),
          leaderCommit: Math.min(this.commitIndex, lastLogIndex),
        };
        const result = await this.transport.appendEntries(peer, args);
        if (!this.running || this.observeTerm(result.term) || this.leaderState !== progress
          || result.term !== args.term) {
          return;
        }
        if (!result.success) {
          progress.backtrack(peer);
          if (progress.nextIndexFor(peer) === prevLogIndex + 1) {
            return;
          }
          continue;
        }
        progress.acknowledge(peer, prevLogIndex + args.entries.length);
        this.advanceCommitIndex();
        if (progress.nextIndexFor(peer) > lastLogIndex
          && args.leaderCommit === Math.min(this.commitIndex, lastLogIndex)) {
          return;
        }
      }
    } catch {
    } finally {
      if (this.replicationInFlight.get(peer) === progress) {
        this.replicationInFlight.delete(peer);
      }
    }
  }

  private advanceCommitIndex(): void {
    const progress = this.leaderState;
    if (progress === null) {
      return;
    }
    for (let index = this.state.log.lastIndex; index > this.commitIndex; index--) {
      if (this.state.log.termAt(index) !== this.state.currentTerm) {
        continue;
      }
      const replicated = 1 + this.peers.filter((peer) => progress.matchIndexFor(peer) >= index).length;
      if (this.isMajority(replicated)) {
        this.commitUpTo(index);
        return;
      }
    }
  }

  private commitUpTo(index: LogIndex): void {
    this.commitIndex = Math.max(this.commitIndex, index);
    if (this.lastApplied === this.commitIndex) {
      return;
    }
    const inspectOptions = { breakLength: Infinity, customInspect: false, maxStringLength: 200 };
    for (const entry of this.state.log.entriesFrom(this.lastApplied + 1, this.commitIndex)) {
      const appliedIndex = this.lastApplied + 1;
      if (entry.kind === "noop") {
        this.lastApplied = appliedIndex;
        if (this.role === Role.Leader && appliedIndex === this.leaseReadyIndex) {
          const now = this.monotonicNow();
          for (const [key, lease] of this.leases.snapshot()) {
            this.leaseDeadlines.set(key, { version: lease.version, deadline: now + lease.recoveryTtlMs });
          }
        }
        continue;
      }
      const result = this.applyCommand(entry, appliedIndex, inspectOptions);
      this.lastApplied = appliedIndex;
      this.pendingApplies.get(appliedIndex)?.accept(result);
      const text = typeof result === "string" ? result : inspect(result, inspectOptions);
      this.logger.info(`state machine applied index=${appliedIndex} term=${entry.term} result=${text}`);
    }
  }

  private applyCommand(entry: LogEntry, index: LogIndex, inspectOptions: { breakLength: number;
    customInspect: boolean; maxStringLength: number }): ApplyResult {
    if (entry.kind === undefined) return inspect(entry.command, inspectOptions);
    if (entry.kind === "noop") return "noop";
    if (entry.kind === "kv-set" || entry.kind === "kv-get" || entry.kind === "kv-cas") return this.keyValue.apply(entry);
    const result = this.leases.apply(entry, index);
    if (this.role === Role.Leader && this.leaseReadyIndex !== null && index > this.leaseReadyIndex
      && result.error === null) {
      const { key } = entry.command;
      if (entry.kind === "lease-acquire") {
        const previous = this.leaseDeadlines.get(key)?.deadline ?? Number.NEGATIVE_INFINITY;
        this.leaseDeadlines.set(key, { version: index, deadline: Math.max(previous,
          this.monotonicNow() + entry.command.ttlMs) });
      } else if (this.leases.get(key) === undefined) {
        this.leaseDeadlines.delete(key);
      }
    }
    return result;
  }

  private resetElectionTimer(): void {
    if (this.running) {
      this.electionTimer.reset();
    }
  }

  private isCandidateIn(term: Term): boolean {
    return this.running && this.role === Role.Candidate && this.state.currentTerm === term;
  }

  private isMajority(count: number): boolean {
    return count * 2 > this.peers.length + 1;
  }

  private voteResult(voteGranted: boolean): RequestVoteResult {
    return { term: this.state.currentTerm, voteGranted };
  }

  private appendResult(success: boolean): AppendEntriesResult {
    return { term: this.state.currentTerm, success };
  }
}
