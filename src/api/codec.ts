import { asFields, InvalidMessageError } from "../codec/validation.js";

export function parseCommands(value: unknown): readonly unknown[] {
  const fields = asFields(value, "Add entries arguments");
  const commands = fields["commands"];
  if (!Array.isArray(commands) || commands.length === 0) {
    throw new InvalidMessageError('"commands" must be a non-empty array');
  }
  return commands;
}
