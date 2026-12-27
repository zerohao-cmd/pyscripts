import { expect, test } from "bun:test";
import { configGroups, draftValues, needsConfig, removalNotice, validateConfig } from "../src/serviceConfig";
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

test("multi-class fields are grouped by module and class with independent edits", () => {
  const db = "app.db:Settings.port";
  const cache = "app.cache:Settings.port";
  const mode = "app.cache:Settings.mode";
  const multi = {
    fields: [db, cache, mode].map(name => ({
      name, type: name === mode ? "str" as const : "int" as const, change: "ADDED" as const,
    })),
    initial_values: { [db]: 5432 },
  };
  const groups = configGroups(multi.fields);
  expect(groups.map(g => g.declaration)).toEqual(["app.cache:Settings", "app.db:Settings"]);
  expect(groups[0].fields.map(f => f.label)).toEqual(["port", "mode"]);
  expect(groups[1].fields[0].label).toBe("port");
  const draft = draftValues(multi.initial_values);
  expect(Object.keys(validateConfig(multi, draft).errors)).toEqual([cache, mode]);
  const result = validateConfig(multi, { ...draft, [cache]: "6379", [mode]: "" });
  expect(result.valid).toBe(true);
  expect(result.values).toEqual({ [db]: 5432, [cache]: 6379, [mode]: "" });
  expect(result.changes).toEqual([cache, mode]);
  expect(configGroups(form.fields)[0].declaration).toBe("");
  expect(configGroups(form.fields)[0].fields[0].label).toBe("n");
});

test("removal prompts distinguish one missing group from all production fields", () => {
  expect(removalNotice([], false)).toBe("");
  const partial = removalNotice(["cache:Settings"], false);
  expect(partial).toContain("cache:Settings");
  expect(partial).not.toContain("全部");
  expect(removalNotice(["db:Settings", "cache:Settings"], true)).toContain("全部生产配置");
});
