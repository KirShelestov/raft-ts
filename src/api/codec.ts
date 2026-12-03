import { asFields, InvalidMessageError, isKeyValueValue } from "../codec/validation.js";
import type { KeyValue } from "../core/types.js";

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
    throw new QueryValidationError(["body", "value"], "Expected a string, number, array, object, or null", "value_error");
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
