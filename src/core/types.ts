import type { ExactJsonNumber } from "./exact-json-number.js";

export type NodeId = string;
export type Term = number;
export type LogIndex = number;

export const Role = {
  Follower: "follower",
  Candidate: "candidate",
  Leader: "leader",
} as const;

export type Role = (typeof Role)[keyof typeof Role];

export type JsonValue = string | number | boolean | null | ExactJsonNumber | JsonObject | readonly JsonValue[];

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export interface KeyValue {
  readonly key: string;
  readonly value: JsonValue;
}

export interface CompareAndSet {
  readonly key: string;
  readonly expected: JsonValue;
  readonly new: JsonValue;
}

export interface LeaseOwner {
  readonly key: string;
  readonly owner_id: string;
}

export interface LeaseInput extends LeaseOwner {
  readonly ttl: number;
}

export type OperationError = "not_found" | "mismatch" | "lease_held" | "owner_retired" | "lease_changed";

export interface OperationResult {
  readonly error: OperationError | null;
}

export type LeaseCommand =
  | { readonly kind: "lease-acquire"; readonly command: LeaseOwner & { readonly ttlMs: number } }
  | { readonly kind: "lease-release"; readonly command: LeaseOwner & { readonly version: LogIndex } }
  | { readonly kind: "lease-expire"; readonly command: { readonly key: string; readonly version: LogIndex } };

export type KeyValueCommand =
  | { readonly kind: "kv-set"; readonly command: KeyValue }
  | { readonly kind: "kv-get"; readonly command: string }
  | { readonly kind: "kv-cas"; readonly command: CompareAndSet };

export type LogCommand = KeyValueCommand | LeaseCommand
  | { readonly kind: "noop"; readonly command: null }
  | { readonly kind?: undefined; readonly command: unknown };

export type LogEntry = LogCommand & { readonly term: Term };
