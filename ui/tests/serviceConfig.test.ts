import { expect, test } from "bun:test";
import { draftValues, needsConfig, validateConfig } from "../src/serviceConfig";
import type { ConfigForm } from "../src/types";

const form: Pick<ConfigForm, "fields" | "initial_values"> = {
  fields: [{ name: "n", type: "int", change: "UNCHANGED" }, { name: "prefix", type: "str", change: "ADDED" }],
  initial_values: { n: 0 },
};

test("missing and empty values remain distinct", () => {
  const draft = draftValues(form.initial_values);
  expect(validateConfig(form, draft).valid).toBe(false);
  const parsed = validateConfig(form, { ...draft, prefix: "" });
  expect(parsed.valid).toBe(true);
  expect(parsed.changes).toEqual(["prefix"]);
  expect(parsed.values).toEqual({ n: 0, prefix: "" });
  expect(validateConfig(form, { n: "-1", prefix: "  " }).values).toEqual({ n: -1, prefix: "  " });
});

test("strict integer and Unicode limits", () => {
  for (const n of ["", " ", "1.5", "1e4", "9007199254740992", "-9007199254740992", "+3", "0x1"]) {
    expect(validateConfig(form, { n, prefix: "" }).valid).toBe(false);
  }
  expect(validateConfig(form, { n: "-9007199254740991", prefix: "🍎".repeat(4096) }).valid).toBe(true);
  expect(validateConfig(form, { n: "0", prefix: "a".repeat(4097) }).valid).toBe(false);
  expect(validateConfig(form, { n: "0", prefix: "\0" }).valid).toBe(false);
});

test("removing the class requires a decision just like missing fields", () => {
  expect(needsConfig("PENDING")).toBe(true);
  expect(needsConfig("REMOVAL_PENDING")).toBe(true);
  expect(needsConfig("COMPLETE")).toBe(false);
  expect(needsConfig("NOT_REQUIRED")).toBe(false);
});
