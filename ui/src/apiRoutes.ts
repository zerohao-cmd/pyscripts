import type { PublicEndpoint } from "./types";

export const docPages = [
  { path: "/api-docs/rest", title: "REST 同步", detail: "POST · 直接返回" },
  { path: "/api-docs/rest/async", title: "REST 异步", detail: "PUT / GET · 按 ID 查询" },
  { path: "/api-docs/grpc", title: "gRPC 同步", detail: "业务 RPC" },
  { path: "/api-docs/grpc/async", title: "gRPC 异步", detail: "任务 RPC" },
  { path: "/api-docs/types", title: "数据类型", detail: "Hook / JSON / Protobuf" },
] as const;

export function docLink(path: string, service?: string, endpoint?: string) {
  if (!service || !endpoint) return path;
  return path + "?" + new URLSearchParams({ service, endpoint }).toString();
}

export function restPaths(service: string, id: string, catalog?: PublicEndpoint) {
  const sync = catalog?.rest_path ?? `/v1/services/${service}/${id}`;
  const submit = catalog?.rest_submit_path ?? `${sync}/{task_id}`;
  return {
    sync,
    submit,
    status: catalog?.rest_status_path ?? "/v1/tasks/{task_id}",
    result: catalog?.rest_result_path ?? `${submit}/result`,
  };
}
