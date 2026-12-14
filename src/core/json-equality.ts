import { exactJsonNumberText, isExactJsonNumber, type ExactJsonNumber } from "./exact-json-number.js";
import type { JsonValue } from "./types.js";

type JsonNumber = number | ExactJsonNumber;

function decimal(value: JsonNumber): { negative: boolean; digits: string; exponent: bigint } {
  const text = typeof value === "number" ? String(value) : exactJsonNumberText(value);
  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (match === null) throw new RangeError("Expected a finite JSON number");
  const fraction = match[3] ?? "";
  const full = (match[2]! + fraction).replace(/^0+/, "");
  if (full.length === 0) return { negative: false, digits: "0", exponent: 0n };
  let end = full.length;
  while (full[end - 1] === "0") end--;
  return { negative: match[1] === "-", digits: full.slice(0, end),
    exponent: BigInt(match[4] ?? "0") - BigInt(fraction.length) + BigInt(full.length - end) };
}

export function compareJsonNumbers(left: JsonNumber, right: JsonNumber): number {
  const a = decimal(left);
  const b = decimal(right);
  if (a.negative !== b.negative) return a.negative ? -1 : 1;
  const sign = a.negative ? -1 : 1;
  if (a.digits === "0" || b.digits === "0") {
    return a.digits === b.digits ? 0 : (a.digits === "0" ? -sign : sign);
  }
  const aMagnitude = BigInt(a.digits.length) + a.exponent;
  const bMagnitude = BigInt(b.digits.length) + b.exponent;
  if (aMagnitude !== bMagnitude) return (aMagnitude < bMagnitude ? -1 : 1) * sign;
  const length = Math.max(a.digits.length, b.digits.length);
  const aDigits = a.digits.padEnd(length, "0");
  const bDigits = b.digits.padEnd(length, "0");
  return aDigits === bDigits ? 0 : (aDigits < bDigits ? -1 : 1) * sign;
}

export function jsonValuesEqual(left: JsonValue, right: JsonValue): boolean {
  const pending: [JsonValue, JsonValue][] = [[left, right]];
  while (pending.length > 0) {
    const [a, b] = pending.pop()!;
    if (a === b) continue;
    const aNumber = typeof a === "number" || isExactJsonNumber(a);
    const bNumber = typeof b === "number" || isExactJsonNumber(b);
    if (aNumber || bNumber) {
      if (!aNumber || !bNumber || compareJsonNumbers(a as JsonNumber, b as JsonNumber) !== 0) return false;
      continue;
    }
    if (a === null || b === null || typeof a !== "object" || typeof b !== "object") return false;
    if (Array.isArray(a) || Array.isArray(b)) {
      if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
      for (let i = 0; i < a.length; i++) pending.push([a[i]!, b[i]!]);
      continue;
    }
    const aFields = a as Readonly<Record<string, JsonValue>>;
    const bFields = b as Readonly<Record<string, JsonValue>>;
    const keys = Object.keys(aFields);
    if (keys.length !== Object.keys(bFields).length) return false;
    for (const key of keys) {
      if (!Object.hasOwn(bFields, key)) return false;
      pending.push([aFields[key]!, bFields[key]!]);
    }
  }
  return true;
}
