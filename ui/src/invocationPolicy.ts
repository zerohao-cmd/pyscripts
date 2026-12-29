import type { Endpoint, Revision } from "./types";

const endpointMetadataFields = new Set([
  "id",
  "task_type",
  "entrypoint",
  "io_type",
  "response_schema",
  "grpc",
  "num_cpus",
  "num_gpus",
  "$invocation_policy",
  "$time_out",
]);

export function endpointParameters(endpoint: Revision["endpoints"][number]): string[] {
  return Object.keys(endpoint).filter((key) =>
    !endpointMetadataFields.has(key) &&
    (!["time_out", "log_mode", "log_retention_count"].includes(key) || typeof endpoint[key] === "object")
  );
}

export function invocationPolicy(endpoint: Endpoint) {
  return endpoint.$invocation_policy ?? {
    retention_count: typeof endpoint.log_retention_count === "number" ? endpoint.log_retention_count : 100,
  };
}

export function endpointTimeout(endpoint: Revision["endpoints"][number]): number | undefined {
  return typeof endpoint.time_out === "number" ? endpoint.time_out : endpoint.$time_out;
}
