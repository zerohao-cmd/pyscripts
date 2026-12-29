import type {
  AdminSession, ServiceCallPolicy, ServiceGrant, ServiceCall,
  ConfigForm, ConfigVersion, ConfigDetail, Release, ExpectedBinding, SaveConfig,
  ApiToken,
  Contract,
  CreateServiceInput,
  CreatedApiToken,
  Invocation,
  InvocationLog,
  EndpointInvocationPolicy,
  PublicService,
  Revision,
  RuntimeLabel,
  RuntimeOverview,
  ServiceRuntime,
  RuntimeVersion,
  RuntimeEndpoint,
  LiveCall,
  RuntimeProfileInput,
  CreateRuntimeLabelInput,
  RuntimeProfileVersion,
  Service,
  ServiceDetail,
  UpdateServiceInput,
  WorkerPool,
  WebhookConfig,
} from "./types";

let unauthorizedHandler: (() => void) | undefined;

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string, readonly code?: string, readonly fields?: Record<string, string>) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: {
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
  });
  if (!response.ok) {
    let detail: { code?: string; fields?: Record<string, string>; message?: string } = {};
    let message = `${response.status} ${response.statusText}`;
    try {
      const body = (await response.json()) as { detail?: unknown };
      if (typeof body.detail === "string") message = body.detail;
      else if (body.detail) {
        detail = body.detail as typeof detail;
        message = detail.message ?? JSON.stringify(body.detail);
      }
    } catch {
      // Keep the HTTP status fallback when the response is not JSON.
    }
    if (response.status === 401 && path.startsWith("/admin/")) {
      unauthorizedHandler?.();
    }
    throw new ApiError(response.status, message, detail.code, detail.fields);
  }
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

export const api = {
  setUnauthorizedHandler: (handler?: () => void) => {
    unauthorizedHandler = handler;
  },
  providers: () => request<{ oidc: boolean; name: string }>("/auth/providers"),
  logout: () => request<void>("/auth/logout", { method: "POST" }),
  session: () => request<AdminSession>("/auth/session"),
  catalog: () => request<PublicService[]>("/v1/catalog"),
  apiTokens: () => request<ApiToken[]>("/admin/api-tokens"),
  createApiToken: (name: string) =>
    request<CreatedApiToken>("/admin/api-tokens", {
      method: "POST",
      body: JSON.stringify({ name }),
    }),
  revokeApiToken: (tokenId: string) =>
    request<ApiToken>(`/admin/api-tokens/${tokenId}`, { method: "DELETE" }),
  health: () => request<{ status: string }>("/health/ready"),
  runtimeOverview: (signal: AbortSignal) =>
    request<RuntimeOverview>("/admin/runtime/overview", { signal }),
  serviceRuntime: (id: string, signal: AbortSignal) =>
    request<ServiceRuntime>(`/admin/services/${id}/runtime`, { signal }),
  liveCalls: (id: string, version: RuntimeVersion, endpoint: RuntimeEndpoint,
    offset: number, limit: number, signal: AbortSignal) => {
    const params = new URLSearchParams({
      revision_id: version.revision_id,
      endpoint_id: endpoint.endpoint_id,
      transport: endpoint.transport,
      offset: String(offset),
      limit: String(limit),
    });
    if (version.config_version_id) params.set("config_version_id", version.config_version_id);
    if (version.runtime_profile_version_id) params.set("runtime_profile_version_id", version.runtime_profile_version_id);
    return request<LiveCall[]>(`/admin/services/${id}/runtime/invocations?${params}`, { signal });
  },
  services: () => request<Service[]>("/admin/services"),
  runtimeLabels: () => request<RuntimeLabel[]>("/admin/runtime-labels"),
  workerPools: () => request<WorkerPool[]>("/admin/worker-pools"),
  createRuntimeLabel: (body: CreateRuntimeLabelInput) =>
    request<RuntimeProfileVersion>("/admin/runtime-labels", {
      method: "POST",
      body: JSON.stringify(body),
    }),
  createRuntimeVersion: (labelId: string, body: RuntimeProfileInput) =>
    request<RuntimeProfileVersion>(`/admin/runtime-labels/${labelId}/versions`, {
      method: "POST",
      body: JSON.stringify(body),
    }),
  activateRuntimeVersion: (versionId: string) =>
    request<RuntimeProfileVersion>(
      `/admin/runtime-profile-versions/${versionId}/activate`,
      { method: "POST" },
    ),
  retireRuntimeVersion: (versionId: string) =>
    request<RuntimeProfileVersion>(
      `/admin/runtime-profile-versions/${versionId}/retire`,
      { method: "POST" },
    ),
  createService: (body: CreateServiceInput) =>
    request<Service>("/admin/services", {
      method: "POST",
      body: JSON.stringify(body),
    }),
  service: (serviceId: string) =>
    request<ServiceDetail>(`/admin/services/${serviceId}`),
  updateService: (serviceId: string, body: UpdateServiceInput) =>
    request<ServiceDetail>(`/admin/services/${serviceId}`, {
      method: "PATCH",
      body: JSON.stringify(body),
    }),
  deleteService: (serviceId: string) =>
    request<void>(`/admin/services/${serviceId}`, { method: "DELETE" }),
  updateEndpointInvocationPolicy: (
    serviceId: string,
    endpointId: string,
    retentionCount: number,
  ) => request<EndpointInvocationPolicy>(
    `/admin/services/${serviceId}/endpoints/${encodeURIComponent(endpointId)}/invocation-policy`,
    {
      method: "PATCH",
      body: JSON.stringify({ retention_count: retentionCount }),
    },
  ),
  serviceWebhook: (serviceId: string) =>
    request<WebhookConfig>(`/admin/services/${serviceId}/webhook`),
  rotateServiceWebhook: (serviceId: string) =>
    request<WebhookConfig>(`/admin/services/${serviceId}/webhook/rotate`, {
      method: "POST",
    }),
  disableServiceWebhook: (serviceId: string) =>
    request<WebhookConfig>(`/admin/services/${serviceId}/webhook`, {
      method: "DELETE",
    }),
  serviceCallPolicy: (id: string) =>
    request<ServiceCallPolicy>(`/admin/services/${id}/callers`),
  setServiceCallPolicy: (id: string, version: string, grants: ServiceGrant[]) =>
    request<ServiceCallPolicy>(`/admin/services/${id}/callers`, {
      method: "PUT", body: JSON.stringify({ expected_version: version, grants }),
    }),
  serviceCalls: (id: string) => request<ServiceCall[]>(`/admin/invocations/${id}/calls`),
  config: (id: string, revision?: string) =>
    request<ConfigForm>(`/admin/services/${id}/config${revision ? "?revision_id=" + revision : ""}`),
  configVersions: (id: string, before?: number) =>
    request<ConfigVersion[]>(`/admin/services/${id}/config/versions${before ? "?before=" + before : ""}`),
  configDetail: (id: string, versionId: string) =>
    request<ConfigDetail>(`/admin/services/${id}/config/versions/${versionId}`),
  saveConfig: (id: string, body: SaveConfig) =>
    request(`/admin/services/${id}/config/versions`, { method: "POST", body: JSON.stringify(body) }),
  restoreConfig: (id: string, versionId: string, body: ExpectedBinding) =>
    request(`/admin/services/${id}/config/versions/${versionId}/restore`, { method: "POST", body: JSON.stringify(body) }),
  releases: (id: string, before?: number) =>
    request<Release[]>(`/admin/services/${id}/releases${before ? "?before=" + before : ""}`),
  restoreRelease: (id: string, releaseId: string, body: ExpectedBinding) =>
    request(`/admin/services/${id}/releases/${releaseId}/restore`, { method: "POST", body: JSON.stringify(body) }),
  revisions: (serviceId: string) =>
    request<Revision[]>(`/admin/services/${serviceId}/revisions`),
  createRevision: (serviceId: string) =>
    request<Revision>(`/admin/services/${serviceId}/revisions`, {
      method: "POST",
    }),
  activateRevision: (serviceId: string, revisionId: string) =>
    request<Revision>(
      `/admin/services/${serviceId}/revisions/${revisionId}/activate`,
      { method: "POST" },
    ),
  stopService: (serviceId: string) =>
    request<Service>(`/admin/services/${serviceId}/stop`, { method: "POST" }),
  startService: (serviceId: string) =>
    request<Service>(`/admin/services/${serviceId}/start`, { method: "POST" }),
  searchInvocations: (params: URLSearchParams, signal: AbortSignal) =>
    request<Invocation[]>(`/admin/invocations?${params}`, {signal}),
  invocations: (limit = 100) =>
    request<Invocation[]>(`/admin/invocations?limit=${limit}`),
  serviceInvocations: (serviceId: string, limit = 100) =>
    request<Invocation[]>(
      `/admin/services/${serviceId}/invocations?limit=${limit}`,
    ),
  reconcileTask: (id: string) =>
    request<void>('/admin/tasks/' + id + '/reconcile', { method: "POST" }),
  invocationLogs: (invocationId: string, afterSequence = -1) =>
    request<InvocationLog[]>(
      `/admin/invocations/${invocationId}/logs?after_sequence=${afterSequence}`,
    ),
  contract: (serviceName: string) =>
    request<Contract>(`/v1/services/${serviceName}/grpc-contract`),
};
