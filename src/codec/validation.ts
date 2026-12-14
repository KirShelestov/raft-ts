import { exactJsonNumber, exactJsonNumberText, isExactJsonNumber } from "../core/exact-json-number.js";
import type { KeyValue, LogEntry } from "../core/types.js";

export class InvalidMessageError extends Error {
  override readonly name = "InvalidMessageError";
}

export type Fields = Readonly<Record<string, unknown>>;

// Node 22 provides the source argument and rawJSON; the ES2023 types omit them.
const nativeJson = JSON as JSON & {
  parse(text: string, reviver: (key: string, value: unknown, context: { source?: string }) => unknown): unknown;
  rawJSON(text: string): object;
};

export function parseJson(text: string): unknown {
  try {
    return nativeJson.parse(text, (_key: string, value: unknown, { source }: { source?: string }) => {
      if (typeof value !== "number") {
        return value;
      }
      const serialized = String(value);
      if (source === serialized || (Number.isFinite(value) && source !== undefined
        && decimalValue(source) === decimalValue(serialized))) {
        return value === 0 ? 0 : value;
      }
      if (source === undefined) {
        throw new InvalidMessageError("JSON number source is unavailable");
      }
      return exactJsonNumber(source);
    });
  } catch (error) {
    if (error instanceof InvalidMessageError) {
      throw error;
    }
    throw new InvalidMessageError("Request body must be valid JSON");
  }
}

// Compare decimal values without converting the significant digits to Number.
function decimalValue(source: string): string {
  const negative = source.startsWith("-");
  const [mantissa, exponent = "0"] = source.slice(negative ? 1 : 0).toLowerCase().split("e", 2);
  const [whole, fraction = ""] = mantissa!.split(".", 2);
  const digits = (whole! + fraction).replace(/^0+/, "");
  if (digits.length === 0) {
    return "0";
  }
  let end = digits.length;
  while (digits[end - 1] === "0") {
    end--;
  }
  const significant = digits.slice(0, end);
  const scale = Number(exponent) - fraction.length + digits.length - end;
  return `${negative ? "-" : ""}${significant}e${scale}`;
}

export function stringifyJson(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) =>
    isExactJsonNumber(item) ? nativeJson.rawJSON(exactJsonNumberText(item)) : item);
}

export function isKeyValueValue(value: unknown): value is KeyValue["value"] {
  const pending = [value];
  while (pending.length > 0) {
    const item = pending.pop();
    if (item === null || typeof item === "string" || typeof item === "boolean" || isExactJsonNumber(item)
      || (typeof item === "number" && Number.isFinite(item))) {
      continue;
    }
    if (typeof item !== "object" || (!Array.isArray(item) && Object.getPrototypeOf(item) !== Object.prototype)) {
      return false;
    }
    for (const nested of Object.values(item)) {
      pending.push(nested);
    }
  }
  return true;
}

export function asFields(value: unknown, what: string): Fields {
  if (typeof value !== "object" || value === null || Array.isArray(value) || isExactJsonNumber(value)) {
    throw new InvalidMessageError(`${what} must be a JSON object`);
  }
  return value as Fields;
}

export function readNonNegativeInteger(fields: Fields, key: string): number {
  const value = fields[key];
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new InvalidMessageError(`"${key}" must be a non-negative integer`);
  }
  return value;
}

export function readNodeId(fields: Fields, key: string): string {
  const value = fields[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new InvalidMessageError(`"${key}" must be a non-empty string`);
  }
  return value;
}

export function readNullableNodeId(fields: Fields, key: string): string | null {
  return fields[key] === null ? null : readNodeId(fields, key);
}

export function readBoolean(fields: Fields, key: string): boolean {
  const value = fields[key];
  if (typeof value !== "boolean") {
    throw new InvalidMessageError(`"${key}" must be a boolean`);
  }
  return value;
}

export function parseLogEntries(value: unknown, key = "entries"): LogEntry[] {
  if (!Array.isArray(value)) {
    throw new InvalidMessageError(`"${key}" must be an array`);
  }
  return value.map((item, position) => {
    const fields = asFields(item, `${key}[${position}]`);
    if (!("command" in fields)) {
      throw new InvalidMessageError(`${key}[${position}] must contain "command"`);
    }
    const term = readNonNegativeInteger(fields, "term");
    const command = fields["command"];
    const kind = fields["kind"];
    if (kind === undefined) {
      return { term, command };
    }
    if (kind === "noop" && command === null) {
      return { term, kind, command };
    }
    if (kind === "kv-get" && typeof command === "string") {
      return { term, kind, command };
    }
    if (kind === "kv-cas") {
      const payload = asFields(command, `${key}[${position}].command`);
      if (typeof payload["key"] === "string" && isKeyValueValue(payload["expected"])
        && isKeyValueValue(payload["new"])) {
        return { term, kind, command: { key: payload["key"], expected: payload["expected"], new: payload["new"] } };
      }
    }
    if (kind === "lease-acquire" || kind === "lease-release" || kind === "lease-expire") {
      const payload = asFields(command, `${key}[${position}].command`);
      const name = readNodeId(payload, "key");
      if (kind === "lease-expire") {
        return { term, kind, command: { key: name, version: readNonNegativeInteger(payload, "version") } };
      }
      const owner_id = readNodeId(payload, "owner_id");
      if (kind === "lease-release") {
        return { term, kind, command: { key: name, owner_id, version: readNonNegativeInteger(payload, "version") } };
      }
      const ttlMs = readNonNegativeInteger(payload, "ttlMs");
      if (ttlMs === 0 || ttlMs > 86_400_001) throw new InvalidMessageError("Invalid lease duration");
      return { term, kind, command: { key: name, owner_id, ttlMs } };
    }
    if (kind === "kv-set") {
      const payload = asFields(command, `${key}[${position}].command`);
      const name = payload["key"];
      const value = payload["value"];
      if (typeof name === "string" && isKeyValueValue(value)) {
        return { term, kind, command: { key: name, value } };
      }
    }
    throw new InvalidMessageError(`${key}[${position}] must contain a valid log command`);
  });
}
