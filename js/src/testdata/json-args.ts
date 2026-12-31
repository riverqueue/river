import { exactJsonNumber, type JsonValue } from "../json.js";

/**
 * Job args of every JSON type, including values that are easily stored as a
 * different one. Every River implementation tests the same list in the same
 * order, so keep it matching the others.
 */
export const JSON_ARGS: readonly JsonValue[] = [
  { id: 1 },
  {},
  [1, "2"],
  [],
  3333,
  1.5,
  "hello",
  "",
  "5",
  "[1]",
  "null",
  "<a> & \u2028",
  true,
  false,
  null,
  { a: [{ b: exactJsonNumber("9007199254740993") }, null] },
  exactJsonNumber("9007199254740993"),
];
