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
    request_id: "00000000-0000-4000-8000-000000000001", service: service.name,
    revision: service.revision,
    ...(transport === "grpc" ? { endpoint: endpoint.id } : {}),
    status: transport === "grpc" ? "PYSCRIPTS_EXECUTION_STATUS_SUCCEEDED" : "SUCCEEDED",
    error: transport === "grpc" ? "" : null,
    logs: [{ sequence: 0, stream: transport === "grpc" ? "PYSCRIPTS_LOG_STREAM_STDOUT" : "STDOUT", content: "ok\n", emitted_at: "2024-07-03T09:46:40Z" }],
    log_bytes: transport === "grpc" ? "3" : 3, logs_truncated: false,
  };
  if (transport === "rest") return { ...execution, result };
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
  grpc_service: "pyscripts.generated.example_s11111111222233334444555555555555.v1.ExampleService", grpc_method: "Add",
};
export const demoService: PublicService = { name: "example", revision: "example-revision", endpoints: [demoEndpoint], grpc_contract_url: null };
