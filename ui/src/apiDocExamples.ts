import { restPaths } from "./apiRoutes";
import type { PublicEndpoint, PublicService } from "./types";

export type Transport = "rest" | "grpc";
export type Schema = Record<string, unknown>;

export const typeMappings = [
  ["Float", "float", "number", "float", "REST 限制为 32 位范围内有限数，也接受整数，不强制转为 float。"],
  ["Double", "float", "number", "double", "64 位浮点数；REST 不接受 NaN / Infinity。"],
  ["Int32", "int", "integer", "int32", "−2³¹ 至 2³¹−1"],
  ["Int64", "int", "integer", "int64", "−2⁶³ 至 2⁶³−1"],
  ["Uint32", "int", "integer", "uint32", "0 至 2³²−1"],
  ["Uint64", "int", "integer", "uint64", "0 至 2⁶⁴−1"],
  ["Sint32", "int", "integer", "sint32", "−2³¹ 至 2³¹−1；ZigZag 编码。"],
  ["Sint64", "int", "integer", "sint64", "−2⁶³ 至 2⁶³−1；ZigZag 编码。"],
  ["Fixed32", "int", "integer", "fixed32", "0 至 2³²−1；固定 4 字节。"],
  ["Fixed64", "int", "integer", "fixed64", "0 至 2⁶⁴−1；固定 8 字节。"],
  ["Sfixed32", "int", "integer", "sfixed32", "−2³¹ 至 2³¹−1；固定 4 字节。"],
  ["Sfixed64", "int", "integer", "sfixed64", "−2⁶³ 至 2⁶³−1；固定 8 字节。"],
  ["Int", "int", "integer", "sint32", "32 位有符号整数别名。"],
  ["Bigint", "int", "integer", "sint64", "64 位有符号整数，非任意精度整数。"],
  ["Bool", "bool", "boolean", "bool", "REST 使用 true / false，不接受 0 / 1。"],
  ["String", "str", "string", "string", "Unicode 字符串。"],
  ["Bytes", "bytes", "string（Base64）", "bytes", "JSON 使用标准 Base64，保留所需的 = 填充，不含空白；空字节为 \"\"。"],
  ["Date", "datetime.date", "object {year, month, day}", "PyscriptsDate", "年月日均为 sint32；必须为有效日期，不接受 ISO 日期字符串。"],
  ["Datetime", "datetime.datetime", "integer（毫秒）", "sint64", "Unix 毫秒；转为无时区对象。网关与 Worker 使用相同本地时区。"],
  ["DatetimeTz", "datetime.datetime", "object {timestamp, offset_minutes}", "PyscriptsDatetimeTz", "timestamp 为 sint64 毫秒；offset_minutes 为 sint32，范围 −1439…1439；不保存时区名称。"],
  ["ArrowTable", "pyarrow.Table", "string（Base64 IPC stream）", "bytes（IPC stream）", "Arrow IPC stream 保留 Schema、metadata 和空值；空表也需有效 IPC。"],
  ["list[T]", "list", "array", "repeated T", "递归转换元素。REST 支持嵌套列表；gRPC 的嵌套列表需用 message 包一层。"],
  ["TypedDict", "dict", "object", "message", "固定字段结构，嵌套字段递归转换；不是 google.protobuf.Struct。REST 所有声明字段必填，拒绝额外字段。"],
] as const;

// A valid Arrow IPC stream with an empty schema, not an arbitrary placeholder.
export const emptyArrowStream = "/////zAAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAAAAAD/////AAAAAA==";
const int64Types = new Set(["Int64", "Uint64", "Sint64", "Fixed64", "Sfixed64", "Bigint", "Datetime"]);

export function sampleValue(schema: Schema, transport: Transport): unknown {
  const type = schema.type;
  if (type === "Struct") return Object.fromEntries(
    Object.entries((schema.properties ?? {}) as Record<string, Schema>)
      .map(([name, child]) => [name, sampleValue(child, transport)]),
  );
  if (type === "List") return [sampleValue((schema.items ?? {}) as Schema, transport)];
  if (type === "Date") return { year: 2024, month: 2, day: 29 };
  if (type === "DatetimeTz") return { timestamp: transport === "grpc" ? "1720000000123" : 1720000000123, offset_minutes: 480 };
  if (type === "Datetime") return transport === "grpc" ? "1720000000123" : 1720000000123;
  if (type === "ArrowTable") return emptyArrowStream;
  if (type === "Bytes") return "AP8=";
  if (type === "Bool") return true;
  if (type === "String") return "example";
  if (type === "Float" || type === "Double") return 1.5;
  if (typeof type === "string" && typeMappings.some(([name]) => name === type)) {
    return transport === "grpc" && int64Types.has(type) ? "1" : 1;
  }
  return null;
}

export function requestSample(endpoint: PublicEndpoint, transport: Transport) {
  return Object.fromEntries(Object.entries(endpoint.parameters).map(([name, schema]) => [name, sampleValue(schema, transport)]));
}

export function responseSample(service: PublicService, endpoint: PublicEndpoint, transport: Transport) {
  const result = sampleValue(endpoint.response_schema, transport);
  const execution = {
    request_id: sampleTaskId, service: service.name,
    revision: service.revision,
    ...(transport === "grpc" ? { endpoint: endpoint.id } : {}),
    status: transport === "grpc" ? "PYSCRIPTS_EXECUTION_STATUS_SUCCEEDED" : "SUCCEEDED",
    error: transport === "grpc" ? "" : null,
    logs: [],
    log_bytes: transport === "grpc" ? "0" : 0, logs_truncated: false,
  };
  if (transport === "rest") return { ...execution, task_id: execution.request_id, error_detail: null, result };
  return { ...(endpoint.response_schema.type === "Struct" ? result as Record<string, unknown> : { result }), execution };
}

export function protocolType(schema: Schema, transport: Transport): string {
  if (schema.type === "Struct") return transport === "rest" ? "object" : "message";
  if (schema.type === "List") {
    const item = protocolType((schema.items ?? {}) as Schema, transport);
    return transport === "rest" ? `array<${item}>` : `repeated ${item}`;
  }
  const row = typeMappings.find(([name]) => name === schema.type);
  return row ? row[transport === "rest" ? 2 : 3] : "未知类型";
}

export function schemaRows(schema: Schema, transport: Transport, path = "", depth = 0): { path: string; type: string; detail: string; depth: number }[] {
  const row = typeMappings.find(([name]) => name === schema.type);
  const current = path ? [{ path, type: protocolType(schema, transport), detail: row?.[4] ?? "", depth }] : [];
  if (schema.type === "Struct") return [...current, ...Object.entries((schema.properties ?? {}) as Record<string, Schema>)
    .flatMap(([name, child]) => schemaRows(child, transport, path ? `${path}.${name}` : name, depth + (path ? 1 : 0)))];
  if (schema.type === "List") return [...current, ...schemaRows((schema.items ?? {}) as Schema, transport, `${path}[]`, depth + 1)];
  return current;
}

export const demoEndpoint: PublicEndpoint = {
  id: "add", task_type: "compute", io_type: ["rest", "grpc"],
  timeout_seconds: null, timeout_source: null,
  parameters: { x: { type: "Int64" }, y: { type: "Int64" } }, response_schema: { type: "Int64" },
  rest_path: "/v1/services/example/add",
  grpc_submit_method: "/pyscripts.generated.example_s11111111222233334444555555555555.v1.tasks.ExampleTasks/SubmitAdd",
  grpc_result_method: "/pyscripts.generated.example_s11111111222233334444555555555555.v1.tasks.ExampleTasks/GetAddResult",
  grpc_service: "pyscripts.generated.example_s11111111222233334444555555555555.v1.ExampleService", grpc_method: "Add",
};
export const demoService: PublicService = { name: "example", revision: "example-revision", endpoints: [demoEndpoint], grpc_contract_url: null };

export const sampleTaskId = "00000000-0000-4000-8000-000000000001";

export function taskInfoSample(service: PublicService, endpoint: PublicEndpoint, transport: Transport, done: boolean) {
  const paths = restPaths(service.name, endpoint.id, endpoint);
  return {
    task_id: sampleTaskId, service: service.name, endpoint: endpoint.id, revision: service.revision,
    transport: transport.toUpperCase(), status: done ? "SUCCEEDED" : "RUNNING",
    ...(transport === "rest" ? {
      status_url: paths.status.replace("{task_id}", sampleTaskId),
      result_url: paths.result.replace("{task_id}", sampleTaskId),
    } : {}),
    created_at: "2026-01-01T10:00:00Z", started_at: "2026-01-01T10:00:01Z",
    finished_at: done ? "2026-01-01T10:00:03Z" : null,
    available_formats: done ? endpoint.io_type.map(x => x.toUpperCase()) : [],
    result_expires_at: done ? "2026-01-02T10:00:03Z" : null,
    dedup_expires_at: done ? "2026-01-08T10:00:03Z" : null,
    error: null, error_code: null, format_errors: {},
    contract_id: endpoint.grpc_result_method ? "00000000-0000-4000-8000-000000000002" : null,
    grpc_result_method: endpoint.grpc_result_method ?? null, retry_after_ms: done ? 0 : 1000,
  };
}

export function restCommand(service: PublicService, endpoint: PublicEndpoint, origin: string,
  operation: "sync" | "submit" | "status" | "result") {
  const paths = restPaths(service.name, endpoint.id, endpoint);
  const method = { sync: "POST", submit: "PUT", status: "GET", result: "GET" }[operation];
  const url = origin + paths[operation].replace("{task_id}", "${TASK_ID:?}");
  const lines = [`curl --fail-with-body -X ${method} "${url}"`, '  -H "Authorization: Bearer ${PYSCRIPTS_API_TOKEN:?}"'];
  if (method !== "GET") {
    lines.push("  -H 'Content-Type: application/json'", `  --data '${JSON.stringify(requestSample(endpoint, "rest"))}'`);
  }
  return lines.join(" \\\n");
}

export function taskSample(service: PublicService, endpoint: PublicEndpoint, transport: Transport, origin: string) {
  if (transport === "rest") {
    const paths = restPaths(service.name, endpoint.id, endpoint);
    const body = JSON.stringify(requestSample(endpoint, "rest"));
    return `import json, os, time, requests

# 业务方在首次提交前生成并保存 UUID，断线恢复时复用
task_id = os.environ["TASK_ID"]
submit_url = "${origin}${paths.submit}".replace("{task_id}", task_id)
status_url = "${origin}${paths.status}".replace("{task_id}", task_id)
headers = {"Authorization": "Bearer " + os.environ["PYSCRIPTS_API_TOKEN"]}
body = json.loads(r'''${body}''')
response = requests.put(submit_url, headers=headers, json=body, timeout=50)
response.raise_for_status()
info = response.json()
while info["status"] in ("ACCEPTED", "RUNNING"):
    time.sleep(info["retry_after_ms"] / 1000)
    response = requests.get(status_url, headers=headers, timeout=10)
    response.raise_for_status()
    info = response.json()
if "REST" in info["available_formats"]:
    response = requests.get("${origin}" + info["result_url"], headers=headers, timeout=10)
    response.raise_for_status()
    print(response.json())
else:
    print(info["status"], info["error_code"], info["format_errors"])`;
  }
  const submit = endpoint.grpc_submit_method?.split("/").pop();
  const result = endpoint.grpc_result_method?.split("/").pop();
  return `import os, time
from pyscripts_tasks.v1 import tasks_pb2, tasks_pb2_grpc

# jobs 是 ${endpoint.grpc_submit_method?.split("/")[1]?.split(".").pop()}Stub(channel)，request 与同步调用共用
control = tasks_pb2_grpc.TaskServiceStub(channel)
task_id = os.environ["TASK_ID"]
ref = tasks_pb2.TaskRef(task_id=task_id)
auth = (("authorization", "Bearer " + os.environ["PYSCRIPTS_API_TOKEN"]),)
info = jobs.${submit}(request, metadata=auth + (("pyscripts-task-id", task_id),), timeout=50)
while info.status in (tasks_pb2.ACCEPTED, tasks_pb2.RUNNING):
    time.sleep(info.retry_after_ms / 1000)
    info = control.GetTaskStatus(ref, metadata=auth, timeout=10)
if "GRPC" in info.available_formats:
    response = jobs.${result}(ref, metadata=auth, timeout=10)
    print(response.execution)
else:
    print(info.status, info.error_code, info.format_errors)`;
}
