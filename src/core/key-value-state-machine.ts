import { jsonValuesEqual } from "./json-equality.js";
import type { KeyValue, KeyValueCommand, OperationResult } from "./types.js";

export class KeyValueStateMachine {
  private readonly values = new Map<string, KeyValue["value"]>();

  apply(entry: KeyValueCommand): KeyValue | OperationResult {
    if (entry.kind === "kv-set") {
      const { key, value } = entry.command;
      this.values.set(key, value);
      return structuredClone(entry.command);
    }

    if (entry.kind === "kv-cas") {
      const { key, expected, new: replacement } = entry.command;
      if (!this.values.has(key)) return { error: "not_found" };
      if (!jsonValuesEqual(this.values.get(key)!, expected)) return { error: "mismatch" };
      this.values.set(key, structuredClone(replacement));
      return { error: null };
    }

    const key = entry.command;
    return { key, value: structuredClone(this.values.get(key) ?? null) };
  }

  get(key: string): KeyValue | undefined {
    if (!this.values.has(key)) {
      return undefined;
    }
    return { key, value: structuredClone(this.values.get(key)!) };
  }

  reset(): void {
    this.values.clear();
  }
}
