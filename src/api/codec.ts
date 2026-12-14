import { asFields, InvalidMessageError, isKeyValueValue } from "../codec/validation.js";
import { exactJsonNumberText, isExactJsonNumber } from "../core/exact-json-number.js";
import { compareJsonNumbers } from "../core/json-equality.js";
import type { CompareAndSet, KeyValue, LeaseInput, LeaseOwner } from "../core/types.js";

export class QueryValidationError extends Error {
  constructor(readonly loc: readonly string[], message: string, readonly type: string) {
    super(message);
  }
}

export function parseCommands(value: unknown): readonly unknown[] {
  const fields = asFields(value, "Add entries arguments");
  const commands = fields["commands"];
  if (!Array.isArray(commands) || commands.length === 0) {
    throw new InvalidMessageError('"commands" must be a non-empty array');
  }
  return commands;
}

export function parseQueryWrite(body: unknown): KeyValue {
  let fields;
  try {
    fields = asFields(body, "Query body");
  } catch {
    throw new QueryValidationError(["body"], "Expected a JSON object", "model_attributes_type");
  }

  const key = fields["key"];
  if (key === undefined || fields["value"] === undefined) {
    throw new QueryValidationError(["body", key === undefined ? "key" : "value"], "Field required", "missing");
  }
  if (typeof key !== "string") {
    throw new QueryValidationError(["body", "key"], "Expected a string", "string_type");
  }
  const value = fields["value"];
  if (!isKeyValueValue(value)) {
    throw new QueryValidationError(["body", "value"], "Expected a JSON value", "value_error");
  }
  return { key, value };
}

export function parseQueryKey(query: URLSearchParams): string {
  const key = query.get("key");
  if (key === null) {
    throw new QueryValidationError(["query", "key"], "Field required", "missing");
  }
  if (key.length === 0) {
    throw new QueryValidationError(["query", "key"], "Expected a non-empty key", "string_too_short");
  }
  return key;
}


function clientFields(body: unknown): ReturnType<typeof asFields> {
  try {
    return asFields(body, "Client body");
  } catch {
    throw new QueryValidationError(["body"], "Expected a JSON object", "model_attributes_type");
  }
}

function requiredString(fields: ReturnType<typeof asFields>, key: string, nonEmpty = false): string {
  const value = fields[key];
  if (value === undefined) throw new QueryValidationError(["body", key], "Field required", "missing");
  if (typeof value !== "string") throw new QueryValidationError(["body", key], "Expected a string", "string_type");
  if (nonEmpty && value.length === 0) {
    throw new QueryValidationError(["body", key], "Expected a non-empty string", "string_too_short");
  }
  return value;
}

export function parseCompareAndSet(body: unknown): CompareAndSet {
  const fields = clientFields(body);
  const key = requiredString(fields, "key");
  for (const name of ["expected", "new"]) {
    if (fields[name] === undefined) throw new QueryValidationError(["body", name], "Field required", "missing");
    if (!isKeyValueValue(fields[name])) {
      throw new QueryValidationError(["body", name], "Expected a JSON value", "value_error");
    }
  }
  return { key, expected: fields["expected"] as CompareAndSet["expected"], new: fields["new"] as CompareAndSet["new"] };
}

export function parseLeaseOwner(body: unknown): LeaseOwner {
  const fields = clientFields(body);
  return { key: requiredString(fields, "key", true), owner_id: requiredString(fields, "owner_id", true) };
}

export function parseLeaseInput(body: unknown): LeaseInput {
  const owner = parseLeaseOwner(body);
  const fields = clientFields(body);
  const value = fields["ttl"];
  if (value === undefined) throw new QueryValidationError(["body", "ttl"], "Field required", "missing");
  if ((typeof value !== "number" && !isExactJsonNumber(value))
    || (typeof value === "number" && !Number.isFinite(value))) {
    throw new QueryValidationError(["body", "ttl"], "Expected a number", "float_type");
  }
  if (compareJsonNumbers(value, 0) <= 0 || compareJsonNumbers(value, 86400) > 0) {
    throw new QueryValidationError(["body", "ttl"], "TTL must be greater than zero and at most 86400 seconds", "value_error");
  }
  const ttl = typeof value === "number" ? value : Math.max(Number.MIN_VALUE, Number(exactJsonNumberText(value)));
  return { ...owner, ttl };
}
