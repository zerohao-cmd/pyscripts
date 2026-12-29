import { docLink, docPages, restPaths } from "../src/apiRoutes";
import { describe, expect, test } from "bun:test";
import {
  demoEndpoint, demoService, emptyArrowStream,
  restCommand, taskInfoSample, taskSample, requestSample, responseSample, sampleValue, schemaRows, typeMappings, protocolType,
} from "../src/apiDocExamples";

const structured = {
  ...demoEndpoint,
  parameters: { rows: { type: "List", items: { type: "Struct", properties: {
    raw: { type: "Bytes" }, day: { type: "Date" }, at: { type: "DatetimeTz" }, table: { type: "ArrowTable" },
  } } } },
  response_schema: { type: "Struct", properties: { total: { type: "Int64" }, done: { type: "Bool" } } },
};

describe("API documentation examples", () => {
  test("task examples reuse the saved ID and the selected service methods", () => {
    const rest = taskSample(demoService, demoEndpoint, "rest", "http://localhost");
    expect(rest).toContain('os.environ["TASK_ID"]');
    expect(rest).toContain('http://localhost/v1/tasks/');
    expect(rest).toContain("http://localhost/v1/services/example/add/{task_id}");
    expect(rest).toContain('{"x":1,"y":1}');
    expect(rest).not.toContain('"params":');
    expect(rest).toContain('info["result_url"]');
    const grpc = taskSample(demoService, demoEndpoint, "grpc", "");
    expect(grpc).toContain("jobs.SubmitAdd(");
    expect(grpc).toContain("control.GetTaskStatus(");
    expect(grpc).toContain("jobs.GetAddResult(");
    expect(grpc).toContain("pyscripts-task-id");
  });
  test("docs separate protocols and modes and preserve deep links", () => {
    expect(docPages.map(x => x.path)).toEqual([
      "/api-docs/rest", "/api-docs/rest/async", "/api-docs/grpc", "/api-docs/grpc/async", "/api-docs/types",
    ]);
    expect(docLink("/api-docs/rest/async", "my-service", "call_it")).toBe(
      "/api-docs/rest/async?service=my-service&endpoint=call_it",
    );
  });
  test("POST and PUT share flat data even with envelope-like parameter names", () => {
    const endpoint = { ...demoEndpoint, parameters: {
      params: { type: "Int64" }, service: { type: "String" }, task_id: { type: "Int64" },
    } };
    const cmd = (op: "sync" | "submit" | "status" | "result") => restCommand(demoService, endpoint, "http://host", op);
    expect(cmd("sync")).toContain('POST "http://host/v1/services/example/add"');
    expect(cmd("submit")).toContain('PUT "http://host/v1/services/example/add/${TASK_ID:?}"');
    expect(cmd("submit").split("--data ")[1]).toBe(cmd("sync").split("--data ")[1]);
    expect(cmd("submit")).toContain('{"params":1,"service":"example","task_id":1}');
    expect(cmd("status")).toContain('GET "http://host/v1/tasks/${TASK_ID:?}"');
    expect(cmd("result")).toContain('GET "http://host/v1/services/example/add/${TASK_ID:?}/result"');
    expect(cmd("result")).not.toContain("--data");
    const info = taskInfoSample(demoService, endpoint, "rest", true);
    expect(info.result_url).toBe("/v1/services/example/add/" + info.task_id + "/result");
    expect(info.status_url).toBe("/v1/tasks/" + info.task_id);
    expect(taskInfoSample(demoService, endpoint, "grpc", false)).not.toHaveProperty("status_url");
    expect(restPaths("jobs", "add", { ...endpoint, rest_submit_path: "/custom/{task_id}" }).submit).toBe("/custom/{task_id}");
  });
  test("REST uses flat parameters, including empty requests", () => {
    expect(requestSample(demoEndpoint, "rest")).toEqual({ x: 1, y: 1 });
    expect(requestSample({ ...demoEndpoint, parameters: {} }, "rest")).toEqual({});
  });
  test("all 64-bit ProtoJSON integers are strings; REST integers stay numeric", () => {
    for (const type of ["Int64", "Uint64", "Sint64", "Fixed64", "Sfixed64", "Bigint", "Datetime"]) {
      expect(typeof sampleValue({ type }, "grpc")).toBe("string");
      expect(typeof sampleValue({ type }, "rest")).toBe("number");
    }
    expect(sampleValue({ type: "Int" }, "grpc")).toBe(1);
  });
  test("extended wire types recurse through lists and structs", () => {
    expect(requestSample(structured, "rest")).toEqual({ rows: [{
      raw: "AP8=", day: { year: 2024, month: 2, day: 29 },
      at: { timestamp: 1720000000123, offset_minutes: 480 }, table: emptyArrowStream,
    }] });
    expect(protocolType({ type: "List", items: { type: "Int64" } }, "rest")).toBe("array<integer>");
    expect(protocolType({ type: "List", items: { type: "Int64" } }, "grpc")).toBe("repeated int64");
    expect(protocolType({ type: "Struct" }, "rest")).toBe("object");
    expect(protocolType({ type: "Struct" }, "grpc")).toBe("message");
    expect(protocolType({ type: "Int64" }, "grpc")).toBe("int64");
    expect(schemaRows({ type: "Struct", properties: structured.parameters }, "rest").map((row) => row.path))
      .toEqual(["rows", "rows[]", "rows[].raw", "rows[].day", "rows[].at", "rows[].table"]);
  });
  test("REST always wraps result while gRPC flattens Struct responses", () => {
    const rest = responseSample(demoService, structured, "rest") as Record<string, unknown>;
    const grpc = responseSample(demoService, structured, "grpc") as Record<string, unknown>;
    expect(rest.result).toEqual({ total: 1, done: true });
    expect(rest.status).toBe("SUCCEEDED");
    expect(grpc.total).toBe("1");
    expect(grpc).not.toHaveProperty("result");
    expect(grpc).toHaveProperty("execution.status", "PYSCRIPTS_EXECUTION_STATUS_SUCCEEDED");
    const list = { ...structured, response_schema: { type: "List", items: { type: "Int64" } } };
    expect(responseSample(demoService, list, "grpc")).toHaveProperty("result", ["1"]);
  });
  test("mapping includes every Hook BaseType and collection form", () => {
    expect(typeMappings.map(([type]) => type).sort()).toEqual([
      "Float", "Double", "ArrowTable", "Int32", "Int64", "Uint32", "Uint64", "Sint32", "Sint64",
      "Fixed32", "Fixed64", "Sfixed32", "Sfixed64", "Bool", "String", "Bytes", "Date", "Datetime",
      "DatetimeTz", "Int", "Bigint", "list[T]", "TypedDict",
    ].sort());
  });
});
