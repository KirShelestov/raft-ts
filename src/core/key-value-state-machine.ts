import type { KeyValue, KeyValueCommand } from "./types.js";

export class KeyValueStateMachine {
  private readonly values = new Map<string, KeyValue["value"]>();

  apply(entry: KeyValueCommand): KeyValue {
    if (entry.kind === "kv-set") {
      const { key, value } = entry.command;
      this.values.set(key, value);
      return structuredClone(entry.command);
    }

    const key = entry.command;
    return { key, value: structuredClone(this.values.get(key) ?? null) };
  }

  reset(): void {
    this.values.clear();
  }
}
