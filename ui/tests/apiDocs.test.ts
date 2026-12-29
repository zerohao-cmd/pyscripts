import { describe, expect, test } from "bun:test";
import {
  demoEndpoint, demoService, emptyArrowStream,
  taskSample, requestSample, responseSample, sampleValue, schemaRows, typeMappings, protocolType,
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
    expect(rest).toContain('"params":{"x":1,"y":1}');
    const grpc = taskSample(demoService, demoEndpoint, "grpc", "");
    expect(grpc).toContain("jobs.SubmitAdd(");
    expect(grpc).toContain("control.GetTaskStatus(");
    expect(grpc).toContain("jobs.GetAddResult(");
    expect(grpc).toContain("pyscripts-task-id");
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
