// A Map survives structuredClone and cannot be confused with a JSON object.
const numberText = "json-number";
export type ExactJsonNumber = ReadonlyMap<typeof numberText, string>;

export function exactJsonNumber(source: string): ExactJsonNumber {
  return new Map([[numberText, source]]);
}

export function isExactJsonNumber(value: unknown): value is ExactJsonNumber {
  return value instanceof Map && value.size === 1 && typeof value.get(numberText) === "string";
}

export function exactJsonNumberText(value: ExactJsonNumber): string {
  return value.get(numberText)!;
}
