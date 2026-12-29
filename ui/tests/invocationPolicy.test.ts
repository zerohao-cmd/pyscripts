import { expect, test } from "bun:test";
import { endpointParameters, endpointTimeout, invocationPolicy } from "../src/invocationPolicy";
import type { Endpoint } from "../src/types";

const hook: Endpoint = { id: "add", entrypoint: "app:add", task_type: "compute" };

test("legacy business fields and endpoint policy remain independent", () => {
  const field = { type: "Int64" };
  const endpoint: Endpoint = {
    ...hook, log_mode: field, log_retention_count: field, time_out: field, task_id: field,
    $time_out: 4, $invocation_policy: { retention_count: 13 },
  };
  expect(endpointParameters(endpoint)).toEqual(["log_mode", "log_retention_count", "time_out", "task_id"]);
  expect(endpointTimeout(endpoint)).toBe(4);
  expect(invocationPolicy(endpoint)).toEqual({ retention_count: 13 });
});

test("old flat endpoint policy still works and absent settings default to 100", () => {
  const old: Endpoint = { ...hook, log_retention_count: 10, log_mode: "ALL", time_out: 6 };
  expect(endpointParameters(old)).toEqual([]);
  expect(invocationPolicy(old)).toEqual({ retention_count: 10 });
  expect(invocationPolicy(hook)).toEqual({ retention_count: 100 });
});
