export type ServiceStatus = "REGISTERED" | "ACTIVE" | "STOPPED";
export type RevisionStatus =
  | "BUILDING"
  | "READY"
  | "ACTIVE"
  | "DRAINING"
  | "RETIRED"
  | "FAILED";
export type InvocationStatus =
  | "ACCEPTED"
  | "RUNNING"
  | "SUCCEEDED"
  | "FAILED"
  | "CANCELLED"
  | "TIMED_OUT";
export type RuntimeProfileStatus =
  | "VALIDATING"
  | "READY"
  | "ACTIVE"
  | "FAILED"
  | "RETIRING"
  | "RETIRED";

export interface Service {
  active_config_version_id?: string | null;
  active_config_version?: number | null;
  config_pending?: boolean;
  id: string;
  name: string;
  git_url: string;
  git_branch: string | null;
  tracking_mode: "manual" | "poll" | "webhook";
  check_interval_seconds: number | null;
  status: ServiceStatus;
  active_revision_id: string | null;
  webhook_enabled: boolean;
  created_at: string;
  updated_at: string;
}

export interface GrpcEndpoint {
  service: string;
  method: string;
  descriptor_path: string;
  generated?: boolean;
  response_wrapped?: boolean;
}

export interface Endpoint {
  id: string;
  task_type: "io" | "compute";
  entrypoint: string;
  io_type?: ("rest" | "grpc" | "inner" | "service")[];
  response_schema?: Record<string, unknown>;
  grpc?: GrpcEndpoint | null;
  num_cpus?: number | null;
  num_gpus?: number | null;
  $invocation_policy?: Pick<EndpointInvocationPolicy, "retention_count">;
  log_retention_count?: number | Record<string, unknown>;
  time_out?: number | Record<string, unknown>;
  $time_out?: number;
  [parameter: string]: unknown;
}

export interface EndpointInvocationPolicy {
  service_id: string;
  endpoint_id: string;
  retention_count: number;
  updated_at: string;
}

export interface Revision {
  incompatible_sdk_constraint?: string | null;
  config_status: ConfigStatus;
  missing_fields: string[];
  can_activate: boolean;
  id: string;
  service_id: string;
  revision: string;
  artifact_uri: string;
  artifact_digest: string;
  runtime_profile: string;
  status: RevisionStatus;
  endpoints: Endpoint[];
  created_at: string;
  activated_at: string | null;
}

export interface ServiceDetail extends Service {
  invocation_timeout_seconds: number;
  revision_count: number;
  active_revision: Revision | null;
  endpoints: Endpoint[];
}

export interface Invocation {
  async_task?: boolean;
  needs_reconciliation?: boolean;
  reconciled_by?: string | null;
  reconciled_at?: string | null;
  config_version?: number | null;
  config_version_id?: string | null;
  id: string;
  service_id: string;
  service: string;
  revision_id: string;
  revision: string;
  endpoint_id: string;
  transport: "REST" | "GRPC" | null;
  status: InvocationStatus;
  error: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  execution_kind: "IO_ACTOR" | "COMPUTE_TASK" | null;
  runtime_profile: string | null;
  environment_digest: string | null;
  has_logs: boolean;
  log_bytes: number;
  logs_truncated: boolean;
}

export interface InvocationLog {
  sequence: number;
  stream: "STDOUT" | "STDERR";
  content: string;
  emitted_at: string;
  created_at: string;
}

export interface Contract {
  id: string;
  service: string;
  revision: string | null;
  contract_version: string;
  schema_digest: string;
  source_digest: string;
  proto_bundle_digest: string;
  methods: string[];
  proto_bundle_url: string;
}

export interface AdminSession {
  user_id: string;
  email: string | null;
  username: string;
  expires_at: string;
}

export interface ApiToken {
  id: string;
  name: string;
  token_prefix: string;
  active: boolean;
  created_at: string;
  revoked_at: string | null;
}

export interface CreatedApiToken extends ApiToken {
  token: string;
}

export interface PublicEndpoint {
  id: string;
  task_type: "io" | "compute";
  io_type: ("rest" | "grpc")[];
  timeout_seconds: number | null;
  timeout_source: "hook" | "global" | null;
  parameters: Record<string, Record<string, unknown>>;
  response_schema: Record<string, unknown>;
  rest_path: string | null;
  grpc_service: string | null;
  grpc_method: string | null;
  grpc_submit_method?: string | null;
  grpc_result_method?: string | null;
  rest_task_path?: string | null;
  rest_submit_path?: string | null;
  rest_status_path?: string | null;
  rest_result_path?: string | null;
}

export interface PublicService {
  name: string;
  revision: string;
  endpoints: PublicEndpoint[];
  grpc_contract_url: string | null;
  task_proto_bundle_url?: string | null;
  grpc_status_method?: string;
}

export interface RuntimeProfileVersion {
  id: string;
  label_id: string;
  label_name: string;
  version: number;
  profile_ref: string;
  python_version: string;
  worker_pool: string;
  pip_source: "default" | "private" | "custom";
  pip_index_url: string | null;
  requested_dependencies: string[];
  resolved_dependencies: Record<string, string>;
  import_checks: string[];
  environment_digest: string | null;
  status: RuntimeProfileStatus;
  error: string | null;
  validation_result: Record<string, unknown>;
  reference_count: number;
  created_at: string;
  validated_at: string | null;
  retired_at: string | null;
}

export interface RuntimeLabel {
  id: string;
  name: string;
  active_version_id: string | null;
  created_at: string;
  versions: RuntimeProfileVersion[];
}

export interface RuntimeProfileInput {
  python_version: string;
  worker_pool: string;
  dependencies: string[];
  import_checks: string[];
  pip_source: "default" | "private" | "custom";
  pip_index_url: string | null;
}

export interface WebhookConfig {
  enabled: boolean;
  url: string | null;
  configured_at: string | null;
}

export interface WorkerPool {
  name: string;
  label_key: string;
  node_count: number;
  source: "KUBERAY" | "RAY" | "CONFIG";
  mutable: false;
}

export interface CreateRuntimeLabelInput extends RuntimeProfileInput {
  name: string;
}

export interface CreateServiceInput {
  name: string;
  git_url: string;
  git_branch?: string;
  tracking_mode: "manual" | "poll" | "webhook";
  check_interval_seconds?: number;
}

export interface UpdateServiceInput {
  git_url?: string;
  git_branch?: string | null;
  tracking_mode?: "manual" | "poll" | "webhook";
  check_interval_seconds?: number | null;
}

export type ConfigStatus = "NOT_REQUIRED" | "COMPLETE" | "PENDING" | "REMOVAL_PENDING";
export type ConfigValues = Record<string, string | number>;
export interface ConfigField {
  name: string;
  type: "int" | "str";
  change: "ADDED" | "TYPE_CHANGED" | "UNCHANGED";
}
export interface ConfigForm {
  active_revision_id: string | null;
  active_config_version_id: string | null;
  active_config_version: number | null;
  release_id: string | null;
  target_revision_id: string | null;
  revision?: string;
  revision_status?: RevisionStatus;
  service_status: ServiceStatus;
  config_status: ConfigStatus;
  fields: ConfigField[];
  removed_fields: string[];
  removed_classes: string[];
  missing_fields: string[];
  initial_values: ConfigValues;
}
export interface ExpectedBinding {
  expected_active_revision_id: string | null;
  expected_active_config_version_id: string | null;
  expected_release_id: string | null;
  confirm_removal: boolean;
}
export interface SaveConfig extends ExpectedBinding {
  mode: "ACTIVATE_REVISION" | "APPLY";
  target_revision_id: string;
  values: ConfigValues;
}
interface HistoryItem {
  id: string;
  version: number;
  revision_id: string;
  source: string;
  created_by: string;
  created_at: string;
}
export interface ConfigVersion extends HistoryItem {
  active: boolean;
}
export interface ConfigDetail extends ConfigVersion {
  config_class: string | null;
  compatible: boolean;
  values: ConfigValues;
  changed_fields: string[];
}
export interface Release extends HistoryItem {
  removed_classes: string[];
  revision: string;
  runtime_profile: string;
  config_version_id: string | null;
  config_version: number | null;
}

export interface ServiceGrant {
  caller_id: string;
  endpoint_id: string;
}

export interface ServiceCallPolicy {
  version: string;
  active_revision_id: string | null;
  endpoints: string[];
  callers: { id: string; name: string }[];
  grants: ServiceGrant[];
  outgoing: { service: string; endpoint_id: string }[];
}

export interface ServiceCall {
  id: string;
  parent_id: string;
  depth: number;
  service: string;
  endpoint: string;
  status: string;
  code?: string;
  revision?: string;
  runtime_profile?: string;
  config_version_id?: string | null;
  duration_ms: number;
  logs?: Pick<InvocationLog, "stream" | "content">[];
  logs_truncated?: boolean;
}

export interface RuntimeSummary {
  service_id: string;
  service: string;
  incoming: number;
  cross_service: number | null;
  pinned_roots: number | null;
  active_versions: number;
  draining_versions: number;
  longest_seconds: number;
  queued: number;
  running: number;
  longest_queue_seconds: number;
}

export interface RuntimeEndpoint {
  endpoint_id: string;
  transport: "REST" | "GRPC" | "SERVICE" | "LEGACY";
  count: number;
  longest_seconds: number;
  queued: number;
  running: number;
  longest_queue_seconds: number;
  timeout_seconds: number;
}

export interface RuntimeVersion {
  revision_id: string;
  revision: string;
  config_version_id: string | null;
  config_version: number | null;
  runtime_profile_version_id: string | null;
  runtime_profile: string;
  state: "CURRENT" | "DRAINING" | "DRAINED" | "UNKNOWN" | "STOPPED";
  incoming: number;
  cross_service: number | null;
  pinned_roots: number | null;
  longest_seconds: number;
  queued: number;
  running: number;
  longest_queue_seconds: number;
  endpoints: RuntimeEndpoint[];
}

export interface RuntimeSnapshot {
  sampled_at: string;
  router_available: boolean;
}

export interface ServiceRuntime extends RuntimeSnapshot {
  summary: RuntimeSummary;
  versions: RuntimeVersion[];
}

export interface PoolSample {
  sampled_at: string;
  runtime_profile: string;
  worker_pool: string;
  total_actors: number;
  hot_actors: number;
  warm_actors: number;
  draining_actors: number;
  creating_actors: number;
  active_io: number;
  max_io_capacity: number;
  loaded: { service: string; revision: string; replicas: number }[];
}

export interface RuntimeOverview extends RuntimeSnapshot {
  needs_reconciliation: number;
  dispatcher?: {
    healthy: boolean;
    cleanup_healthy: boolean;
    storage_enabled: boolean;
    submission_enabled: boolean;
    last_dispatch_at: string | null;
    last_success: Record<string, string>;
    failures: Record<string, number>;
  };
  services: RuntimeSummary[];
  pools: PoolSample[];
  pool_interval_seconds: number;
}

export interface LiveCall {
  id: string;
  root_id: string;
  started_at: string;
  status: string;
  endpoint_id: string;
  transport: string;
  revision_id: string;
  config_version_id: string | null;
  runtime_profile_version_id: string | null;
}
