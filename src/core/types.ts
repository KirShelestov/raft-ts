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

export type KeyValueCommand =
  | { readonly kind: "kv-set"; readonly command: KeyValue }
  | { readonly kind: "kv-get"; readonly command: string };

export type LogCommand = KeyValueCommand
  | { readonly kind: "noop"; readonly command: null }
  | { readonly kind?: undefined; readonly command: unknown };

export type LogEntry = LogCommand & { readonly term: Term };
