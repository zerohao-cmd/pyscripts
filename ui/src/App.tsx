import {
  For,
  Show,
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
  onMount,
  type Component,
  type JSX,
} from "solid-js";

import { ServiceCallsPanel, ServiceCallTrace } from "./ServiceCallsPanel";
import { ServiceConfigPanel } from "./ServiceConfigPanel";
import { needsConfig } from "./serviceConfig";
import { ApiError, api } from "./api";
import { docLink, restPaths } from "./apiRoutes";
import { endpointParameters, endpointTimeout, invocationPolicy } from "./invocationPolicy";
import { InvocationId } from "./InvocationId";
import { ActorPools, RuntimeOverviewBar, ServiceMonitor } from "./RuntimeMonitor";
import { Icon, type IconName } from "./icons";
import { VersionList } from "./VersionList";
import { latestRuntimeVersion, runtimeVersionInput } from "./runtimeProfiles";
import type {
  ApiToken,
  Contract,
  CreateServiceInput,
  Endpoint,
  Invocation,
  InvocationLog,
  Revision,
  RuntimeLabel,
  RuntimeProfileInput,
  RuntimeProfileVersion,
  Service,
  ServiceDetail,
  UpdateServiceInput,
  WebhookConfig,
  WorkerPool,
} from "./types";

type View = "overview" | "services" | "profiles" | "tokens" | "activity";
type Toast = { message: string; tone: "success" | "danger" };

const viewLabels: Record<View, { title: string; kicker: string }> = {
  overview: { title: "运行概览", kicker: "CONTROL PLANE" },
  services: { title: "服务与版本", kicker: "SERVICE REGISTRY" },
  profiles: { title: "运行环境", kicker: "RUNTIME PROFILES" },
  tokens: { title: "API Token", kicker: "CALL AUTHENTICATION" },
  activity: { title: "调用记录", kicker: "INVOCATION LOG" },
};

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return "发生未知错误";
}

function shortId(value: string | null | undefined, length = 10): string {
  if (!value) return "—";
  return value.length > length ? `${value.slice(0, length)}…` : value;
}

function formatDate(value: string | null | undefined): string {
  if (!value) return "—";
  return new Intl.DateTimeFormat("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).format(new Date(value));
}

function duration(invocation: Invocation): string {
  if (!invocation.started_at) return "—";
  const end = invocation.finished_at
    ? new Date(invocation.finished_at).getTime()
    : Date.now();
  const elapsed = Math.max(0, end - new Date(invocation.started_at).getTime());
  if (elapsed < 1000) return `${elapsed} ms`;
  return `${(elapsed / 1000).toFixed(elapsed < 10_000 ? 2 : 1)} s`;
}

function formatLogTime(value: string): string {
  const date = new Date(value);
  return `${date.toLocaleTimeString("zh-CN", { hour12: false })}.${String(date.getMilliseconds()).padStart(3, "0")}`;
}

function logContent(value: string): string {
  return value.replace(/\r?\n$/, "");
}

function grpcMethodName(service: string, method: string): string {
  const serviceName = service.split(".").filter(Boolean).at(-1) ?? service;
  return `${serviceName}/${method}`;
}

const callTypes = {
  rest: "REST",
  grpc: "gRPC",
  inner: "服务内调用",
  service: "跨服务调用",
};

const StatusBadge: Component<{ value: string }> = (props) => {
  const tone = () => {
    if (["ACTIVE", "SUCCEEDED", "READY"].includes(props.value)) return "good";
    if (["FAILED", "TIMED_OUT"].includes(props.value)) return "bad";
    if (["ACCEPTED", "RUNNING", "BUILDING", "DRAINING", "VALIDATING", "RETIRING"].includes(props.value)) return "warn";
    return "neutral";
  };
  return <span class={`status status--${tone()}`}>{props.value}</span>;
};

const EmptyState: Component<{
  icon: IconName;
  title: string;
  detail: string;
  action?: JSX.Element;
}> = (props) => (
  <div class="empty-state">
    <span class="empty-state__icon"><Icon name={props.icon} size={22} /></span>
    <strong>{props.title}</strong>
    <p>{props.detail}</p>
    {props.action}
  </div>
);

const Modal: Component<{
  title: string;
  eyebrow: string;
  onClose: () => void;
  children: JSX.Element;
}> = (props) => {
  const onKey = (event: KeyboardEvent) => {
    if (event.key === "Escape") props.onClose();
  };
  onMount(() => window.addEventListener("keydown", onKey));
  onCleanup(() => window.removeEventListener("keydown", onKey));
  return (
    <div
      class="modal-backdrop"
      onMouseDown={(event) => {
        if (event.currentTarget === event.target) props.onClose();
      }}
    >
      <section class="modal" role="dialog" aria-modal="true" aria-label={props.title}>
        <header class="modal__header">
          <div>
            <span class="eyebrow">{props.eyebrow}</span>
            <h2>{props.title}</h2>
          </div>
          <button class="icon-button" type="button" onClick={props.onClose} aria-label="关闭">
            <Icon name="x" />
          </button>
        </header>
        {props.children}
      </section>
    </div>
  );
};

const CreateServiceModal: Component<{
  onClose: () => void;
  onCreated: (service: Service) => void;
}> = (props) => {
  const [name, setName] = createSignal("");
  const [gitUrl, setGitUrl] = createSignal("");
  const [gitBranch, setGitBranch] = createSignal("");
  const [tracking, setTracking] = createSignal<CreateServiceInput["tracking_mode"]>("manual");
  const [interval, setInterval] = createSignal("60");
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const submit: JSX.EventHandler<HTMLFormElement, SubmitEvent> = async (event) => {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      const body: CreateServiceInput = {
        name: name().trim(),
        git_url: gitUrl().trim(),
        tracking_mode: tracking(),
      };
      if (gitBranch().trim()) body.git_branch = gitBranch().trim();
      if (tracking() === "poll") body.check_interval_seconds = Number(interval());
      props.onCreated(await api.createService(body));
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal eyebrow="NEW SERVICE" title="注册脚本服务" onClose={props.onClose}>
      <form class="form-stack" onSubmit={submit}>
        <label class="field">
          <span>服务名称</span>
          <input autofocus required pattern="[a-z][a-z0-9_-]{1,63}" value={name()} onInput={(event) => setName(event.currentTarget.value)} placeholder="order-service" />
          <small>使用小写字母、数字、下划线或连字符</small>
        </label>
        <label class="field">
          <span>Git 仓库</span>
          <input required type="url" pattern="[Hh][Tt][Tt][Pp][Ss]?://.+" value={gitUrl()} onInput={(event) => setGitUrl(event.currentTarget.value)} placeholder="https://git.example.com/team/orders.git" />
          <small>只支持 HTTP 或 HTTPS Git 仓库地址。</small>
        </label>
        <label class="field">
          <span>跟踪分支</span>
          <input value={gitBranch()} onInput={(event) => setGitBranch(event.currentTarget.value)} placeholder="留空时使用仓库默认分支" />
          <small>例如 main、develop 或 release/v2</small>
        </label>
        <div class="field-grid">
          <label class="field">
            <span>跟踪方式</span>
            <select value={tracking()} onChange={(event) => setTracking(event.currentTarget.value as CreateServiceInput["tracking_mode"])}>
              <option value="manual">手动发布</option>
              <option value="poll">定时检查</option>
              <option value="webhook">Webhook</option>
            </select>
          </label>
          <Show when={tracking() === "poll"}>
            <label class="field">
              <span>检查间隔（秒）</span>
              <input type="number" min="10" value={interval()} onInput={(event) => setInterval(event.currentTarget.value)} />
            </label>
          </Show>
        </div>
        <div class="banner">
          <strong>环境随代码版本管理</strong>
          <a class="text-button" href="/api-docs/hook/project" target="_blank" rel="noopener">查看 Hook 项目结构与发布要求 ↗</a>
          <span>发布时从 pyproject.toml 读取逻辑环境标签，解析活动版本并校验 Python 与第三方依赖。</span>
        </div>
        <Show when={error()}><div class="form-error">{error()}</div></Show>
        <footer class="modal__footer">
          <button class="button button--ghost" type="button" onClick={props.onClose}>取消</button>
          <button class="button button--primary" type="submit" disabled={busy()}>
            <Show when={!busy()} fallback="正在注册…"><Icon name="plus" />注册服务</Show>
          </button>
        </footer>
      </form>
    </Modal>
  );
};

const ServiceSettingsModal: Component<{
  service: Service;
  onClose: () => void;
  onUpdated: (service: ServiceDetail) => void;
}> = (props) => {
  const [gitUrl, setGitUrl] = createSignal(props.service.git_url);
  const [gitBranch, setGitBranch] = createSignal(props.service.git_branch ?? "");
  const [tracking, setTracking] = createSignal<Service["tracking_mode"]>(
    props.service.tracking_mode,
  );
  const [interval, setInterval] = createSignal(
    String(props.service.check_interval_seconds ?? 60),
  );
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [webhook, setWebhook] = createSignal<WebhookConfig | null>(null);
  const [webhookBusy, setWebhookBusy] = createSignal(false);
  const [serviceEndpoints, setServiceEndpoints] = createSignal<Endpoint[]>([]);
  const [retentionCounts, setRetentionCounts] = createSignal<Record<string, number>>({});

  onMount(() => {
    void api.serviceWebhook(props.service.id)
      .then(setWebhook)
      .catch((caught) => setError(errorMessage(caught)));
    void api.service(props.service.id)
      .then((detail) => {
        setServiceEndpoints(detail.endpoints);
        setRetentionCounts(Object.fromEntries(
          detail.endpoints.map((endpoint) => [
            endpoint.id,
            invocationPolicy(endpoint).retention_count,
          ]),
        ));
      })
      .catch((caught) => setError(errorMessage(caught)));
  });

  const rotateWebhook = async () => {
    setWebhookBusy(true);
    setError("");
    try {
      setWebhook(await api.rotateServiceWebhook(props.service.id));
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setWebhookBusy(false);
    }
  };

  const disableWebhook = async () => {
    setWebhookBusy(true);
    setError("");
    try {
      setWebhook(await api.disableServiceWebhook(props.service.id));
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setWebhookBusy(false);
    }
  };

  const copyWebhook = async () => {
    const url = webhook()?.url;
    if (url) await navigator.clipboard.writeText(url);
  };

  const submit: JSX.EventHandler<HTMLFormElement, SubmitEvent> = async (event) => {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      const body: UpdateServiceInput = {
        git_url: gitUrl().trim(),
        git_branch: gitBranch().trim() || null,
        tracking_mode: tracking(),
        check_interval_seconds:
          tracking() === "poll" ? Number(interval()) : null,
      };
      await api.updateService(props.service.id, body);
      await Promise.all(serviceEndpoints().filter((e) =>
        invocationPolicy(e).retention_count !== retentionCounts()[e.id]
      ).map((endpoint) =>
        api.updateEndpointInvocationPolicy(
          props.service.id,
          endpoint.id,
          retentionCounts()[endpoint.id] ?? 100,
        )
      ));
      props.onUpdated(await api.service(props.service.id));
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal eyebrow={props.service.name} title="服务设置" onClose={props.onClose}>
      <form class="form-stack" onSubmit={submit}>
        <label class="field">
          <span>服务名称</span>
          <input value={props.service.name} disabled />
          <small>服务名关联固定调用路径与 Proto 契约，创建后不可修改。</small>
        </label>
        <label class="field">
          <span>Git 仓库</span>
          <input required type="url" pattern="[Hh][Tt][Tt][Pp][Ss]?://.+" value={gitUrl()} onInput={(event) => setGitUrl(event.currentTarget.value)} />
          <small>只支持 HTTP 或 HTTPS Git 仓库地址。</small>
        </label>
        <label class="field">
          <span>跟踪分支</span>
          <input value={gitBranch()} onInput={(event) => setGitBranch(event.currentTarget.value)} placeholder="留空时使用仓库默认分支" />
          <small>修改后从下一次同步开始生效，不会切换当前活动 Revision。</small>
        </label>
        <div class="field-grid">
          <label class="field">
            <span>更新策略</span>
            <select value={tracking()} onChange={(event) => setTracking(event.currentTarget.value as Service["tracking_mode"])}>
              <option value="manual">手动同步</option>
              <option value="poll">定时检查</option>
              <option value="webhook">Webhook</option>
            </select>
          </label>
          <Show when={tracking() === "poll"}>
            <label class="field">
              <span>检查间隔（秒）</span>
              <input required type="number" min="10" value={interval()} onInput={(event) => setInterval(event.currentTarget.value)} />
            </label>
          </Show>
        </div>
        <Show when={serviceEndpoints().length > 0}>
          <div class="webhook-config">
            <strong>调用记录</strong>
            <span>管理端保留调用元数据和错误摘要。日志随结果返回。异步任务默认保留结果 24 小时，状态 7 天。</span>
            <For each={serviceEndpoints().filter(e => e.io_type?.some(t => t === "grpc" || t === "rest") ?? true)}>{(endpoint) =>
              <div class="field-grid">
              <label class="field">
                <span><code>{endpoint.id}</code> · 同步记录保留数</span>
                <input
                  type="number"
                  min="1"
                  max="10000"
                  value={retentionCounts()[endpoint.id] ?? 100}
                  onInput={(event) => setRetentionCounts((current) => ({
                    ...current,
                    [endpoint.id]: Number(event.currentTarget.value),
                  }))}
                />
                <small>每个接口保留 1–10000 条已完成记录</small>
              </label>
              </div>
            }</For>
          </div>
        </Show>
        <div class="banner">
          <strong>设置只影响后续更新</strong>
          <span>修改 Git 地址或跟踪策略不会改变当前活动 Revision；下一次同步成功后才切换代码。</span>
        </div>
        <div class="webhook-config">
          <strong>Git Webhook</strong>
          <span>保存 Webhook 跟踪策略后，将下方地址配置为 Gitea 或 GitLab 仓库的 Push Webhook。</span>
          <Show
            when={webhook()?.url}
            fallback={<span>{webhook()?.enabled ? "令牌已经配置；如地址遗失，请轮换令牌生成新地址。" : "尚未生成 Webhook 地址。"}</span>}
          >
            <input class="mono" readonly value={webhook()!.url!} onFocus={(event) => event.currentTarget.select()} />
          </Show>
          <div class="contract-actions">
            <button class="button button--outline button--small" type="button" disabled={webhookBusy()} onClick={() => void rotateWebhook()}>
              <Icon name="refresh" size={15} />{webhook()?.enabled ? "轮换令牌" : "生成地址"}
            </button>
            <Show when={webhook()?.url}>
              <button class="button button--outline button--small" type="button" onClick={() => void copyWebhook()}><Icon name="copy" size={15} />复制地址</button>
            </Show>
            <Show when={webhook()?.enabled}>
              <button class="button button--danger button--small" type="button" disabled={webhookBusy()} onClick={() => void disableWebhook()}>停用</button>
            </Show>
          </div>
          <small>令牌只在生成时返回；平台数据库仅保存 SHA-256 哈希。</small>
        </div>
        <Show when={error()}><div class="form-error">{error()}</div></Show>
        <footer class="modal__footer">
          <button class="button button--ghost" type="button" onClick={props.onClose}>取消</button>
          <button class="button button--primary" type="submit" disabled={busy()}>
            <Show when={!busy()} fallback="正在保存…"><Icon name="check" />保存设置</Show>
          </button>
        </footer>
      </form>
    </Modal>
  );
};

function pipSourceLabel(source: RuntimeProfileVersion["pip_source"]): string {
  return source === "custom" ? "自定义 PyPI" : source === "private" ? "平台私有源" : "默认 / 官方源";
}

const RuntimeProfileDetailModal: Component<{
  label: RuntimeLabel;
  profile: RuntimeProfileVersion;
  onClose: () => void;
  onCreateVersion: () => void;
  onActivate: () => void;
  onRetire: () => void;
}> = (props) => {
  const installed = createMemo(() => Object.entries(props.profile.resolved_dependencies)
    .sort(([left], [right]) => left.localeCompare(right)));

  return (
    <Modal eyebrow="运行环境详情" title={props.profile.profile_ref} onClose={props.onClose}>
      <div class="runtime-detail">
        <dl class="runtime-detail__meta">
          <div><dt>状态</dt><dd><StatusBadge value={props.profile.status} />{props.profile.id === props.label.active_version_id && <span class="muted"> · 当前活动版本</span>}</dd></div>
          <div><dt>服务引用</dt><dd>{props.profile.reference_count}</dd></div>
          <div><dt>Python</dt><dd class="mono">{props.profile.python_version}</dd></div>
          <div><dt>节点类型</dt><dd class="mono">{props.profile.worker_pool}</dd></div>
          <div><dt>创建时间</dt><dd>{formatDate(props.profile.created_at)}</dd></div>
          <div><dt>校验时间</dt><dd>{formatDate(props.profile.validated_at)}</dd></div>
          <Show when={props.profile.retired_at}><div><dt>停用时间</dt><dd>{formatDate(props.profile.retired_at)}</dd></div></Show>
          <div class="runtime-detail__wide"><dt>PyPI 来源</dt><dd>{pipSourceLabel(props.profile.pip_source)}</dd></div>
          <Show when={props.profile.pip_index_url}><div class="runtime-detail__wide"><dt>包源地址</dt><dd class="mono">{props.profile.pip_index_url}</dd></div></Show>
          <Show when={props.profile.environment_digest}><div class="runtime-detail__wide"><dt>环境摘要</dt><dd class="mono">{props.profile.environment_digest}</dd></div></Show>
        </dl>
        <section class="runtime-detail__section">
          <h3>依赖配置 <span>{props.profile.requested_dependencies.length} 项</span></h3>
          <pre class="runtime-detail__code">{props.profile.requested_dependencies.join("\n") || "无额外依赖，使用基础镜像中的包。"}</pre>
        </section>
        <section class="runtime-detail__section">
          <h3>导入检查</h3>
          <pre class="runtime-detail__code">{props.profile.import_checks.join("\n") || "未配置导入检查。"}</pre>
        </section>
        <section class="runtime-detail__section">
          <h3>已解析依赖 <span>{installed().length} 项</span></h3>
          <Show when={installed().length > 0} fallback={<p class="muted">尚无依赖解析结果。</p>}>
            <div class="runtime-detail__packages">
              <table aria-label="已解析依赖"><thead><tr><th>包名</th><th>版本</th></tr></thead><tbody>
                <For each={installed()}>{([name, version]) => <tr><td class="mono">{name}</td><td class="mono">{version}</td></tr>}</For>
              </tbody></table>
            </div>
          </Show>
        </section>
        <Show when={props.profile.error}>
          <section class="runtime-detail__section"><h3>错误信息</h3><pre class="runtime-detail__code runtime-detail__code--error">{props.profile.error}</pre></section>
        </Show>
        <Show when={Object.keys(props.profile.validation_result).length > 0}>
          <details class="runtime-detail__section"><summary>校验详情</summary><pre class="runtime-detail__code">{JSON.stringify(props.profile.validation_result, null, 2)}</pre></details>
        </Show>
        <footer class="modal__footer">
          <button class="button button--ghost" type="button" onClick={props.onClose}>关闭</button>
          <Show when={props.profile.status === "READY"}>
            <button class="button button--outline" type="button" onClick={props.onActivate}>激活</button>
          </Show>
          <Show when={["READY", "FAILED", "RETIRING"].includes(props.profile.status)
            && props.profile.id !== props.label.active_version_id && props.profile.reference_count === 0}>
            <button class="button button--danger" type="button" disabled={props.profile.status === "RETIRING"}
              onClick={props.onRetire}>停用</button>
          </Show>
          <button class="button button--primary" type="button" onClick={props.onCreateVersion}><Icon name="plus" />基于此版本创建</button>
        </footer>
      </div>
    </Modal>
  );
};

const RuntimeProfileModal: Component<{
  label?: RuntimeLabel | null;
  sourceProfile?: RuntimeProfileVersion | null;
  workerPools: WorkerPool[];
  onClose: () => void;
  onCreated: (profile: RuntimeProfileVersion) => void;
}> = (props) => {
  const [name, setName] = createSignal("");
  const initialProfile = props.sourceProfile ?? latestRuntimeVersion(props.label?.versions ?? []);
  const initialInput = initialProfile ? runtimeVersionInput(initialProfile) : null;
  const [sourceProfileId, setSourceProfileId] = createSignal(initialProfile?.id ?? "");
  const [pythonVersion, setPythonVersion] = createSignal(
    initialInput?.python_version ?? "3.12",
  );
  const [workerPool, setWorkerPool] = createSignal(
    initialInput?.worker_pool ?? props.workerPools[0]?.name ?? "",
  );
  const [dependencies, setDependencies] = createSignal(
    initialInput?.dependencies.join("\n") ?? "",
  );
  const [imports, setImports] = createSignal(
    initialInput?.import_checks.join("\n") ?? "",
  );
  const [pipSource, setPipSource] = createSignal<RuntimeProfileInput["pip_source"]>(
    initialInput?.pip_source ?? "default",
  );
  const [pipIndexUrl, setPipIndexUrl] = createSignal(
    initialInput?.pip_index_url ?? "",
  );
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");

  const selectSourceProfile = (id: string) => {
    const profile = props.label?.versions.find((version) => version.id === id);
    if (!profile) return;
    const input = runtimeVersionInput(profile);
    setSourceProfileId(id);
    setPythonVersion(input.python_version);
    setWorkerPool(input.worker_pool);
    setDependencies(input.dependencies.join("\n"));
    setImports(input.import_checks.join("\n"));
    setPipSource(input.pip_source);
    setPipIndexUrl(input.pip_index_url ?? "");
    setError("");
  };
  const hasWorkerPool = () => props.workerPools.some((pool) => pool.name === workerPool());

  const lines = (value: string) =>
    value.split("\n").map((item) => item.trim()).filter(Boolean);

  const submit: JSX.EventHandler<HTMLFormElement, SubmitEvent> = async (event) => {
    event.preventDefault();
    setBusy(true);
    setError("");
    const body: RuntimeProfileInput = {
      python_version: pythonVersion().trim(),
      worker_pool: workerPool(),
      dependencies: lines(dependencies()),
      import_checks: lines(imports()),
      pip_source: pipSource(),
      pip_index_url: pipSource() === "custom" ? pipIndexUrl().trim() : null,
    };
    try {
      const profile = props.label
        ? await api.createRuntimeVersion(props.label.id, body)
        : await api.createRuntimeLabel({ name: name().trim(), ...body });
      props.onCreated(profile);
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal
      eyebrow={props.label ? props.label.name : "NEW RUNTIME LABEL"}
      title={props.label ? "创建环境版本" : "创建运行环境"}
      onClose={props.onClose}
    >
      <form class="form-stack" onSubmit={submit}>
        <Show when={props.label && props.label.versions.length > 0}>
          <label class="field">
            <span>基于版本</span>
            <select value={sourceProfileId()} onChange={(event) => selectSourceProfile(event.currentTarget.value)} disabled={busy()}>
              <For each={props.label?.versions}>{(version) => <option value={version.id}>{version.profile_ref} · {version.status}{version.id === props.label?.active_version_id ? " · 当前活动版本" : ""}</option>}</For>
            </select>
            <small>已载入所选版本的配置，可在此基础上修改。切换基础版本会重新载入该版本的配置。</small>
          </label>
        </Show>
        <Show when={!props.label}>
          <label class="field">
            <span>标签名称</span>
            <input autofocus required pattern="[a-z][a-z0-9_-]{1,63}" value={name()} onInput={(event) => setName(event.currentTarget.value)} placeholder="data-default" />
            <small>服务引用稳定标签名；每次修改依赖会生成不可变的新版本。</small>
          </label>
        </Show>
        <div class="field-grid">
          <label class="field">
            <span>Python</span>
            <input required pattern="\d+\.\d+" value={pythonVersion()} onInput={(event) => setPythonVersion(event.currentTarget.value)} />
          </label>
          <label class="field">
            <span>Worker 类型</span>
            <select required value={workerPool()} onChange={(event) => setWorkerPool(event.currentTarget.value)}>
              <option value="" disabled>选择 K8s 提供的 Worker</option>
              <Show when={workerPool() && !hasWorkerPool()}><option value={workerPool()} disabled>{workerPool()} · 当前不可用</option></Show>
              <For each={props.workerPools}>{(pool) => (
                <option value={pool.name}>{pool.name} · {pool.node_count} nodes</option>
              )}</For>
            </select>
            <small>{workerPool() && !hasWorkerPool() ? "原版本的 Worker 类型当前不可用，请选择可用类型后创建。" : "由 K8s/KubeRay 定义，只能选择，不能在这里修改。"}</small>
          </label>
        </div>
        <label class="field">
          <span>依赖锁定（每行一个）</span>
          <textarea class="code-editor compact-editor" rows="7" value={dependencies()} onInput={(event) => setDependencies(event.currentTarget.value)} placeholder={"httpx==0.28.1\npydantic==2.11.7"} spellcheck={false} />
          <small>PyPI 依赖必须使用精确版本；URL 依赖必须包含 #sha256。</small>
        </label>
        <label class="field">
          <span>PyPI 来源</span>
          <select value={pipSource()} onChange={(event) => setPipSource(event.currentTarget.value as RuntimeProfileInput["pip_source"])}>
            <option value="default">默认 / 官方源</option>
            <option value="custom">自定义 PyPI server</option>
            <option value="private">平台私有源</option>
          </select>
          <small>平台私有源使用控制面环境变量；自定义地址随环境版本保存。</small>
        </label>
        <Show when={pipSource() === "custom"}>
          <label class="field">
            <span>PyPI server 地址</span>
            <input type="url" required value={pipIndexUrl()} onInput={(event) => setPipIndexUrl(event.currentTarget.value)} placeholder="http://192.168.0.11:8080/simple/" spellcheck={false} />
            <small>填写 Ray Worker 可访问的 HTTP(S) 地址；支持 /simple/ 和 devpi 的 /+simple/，省略索引后缀时补全 /simple/。不要在地址中放用户名或密码。</small>
          </label>
        </Show>
        <label class="field">
          <span>导入校验（每行一个）</span>
          <textarea class="code-editor compact-editor" rows="4" value={imports()} onInput={(event) => setImports(event.currentTarget.value)} placeholder={"httpx\npydantic"} spellcheck={false} />
        </label>
        <Show when={error()}><div class="form-error">{error()}</div></Show>
        <footer class="modal__footer">
          <button class="button button--ghost" type="button" onClick={props.onClose}>取消</button>
          <button class="button button--primary" type="submit" disabled={busy() || !hasWorkerPool()}>
            <Show when={!busy()} fallback="正在创建临时 Ray 环境并校验…"><Icon name="plus" />创建并校验</Show>
          </button>
        </footer>
      </form>
    </Modal>
  );
};

const PublishRevisionModal: Component<{
  service: Service;
  onClose: () => void;
  onPublished: (revision: Revision) => void;
}> = (props) => {
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");

  const submit: JSX.EventHandler<HTMLFormElement, SubmitEvent> = async (event) => {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      props.onPublished(await api.createRevision(props.service.id));
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal eyebrow={props.service.name} title="同步 Git 并发布" onClose={props.onClose}>
      <form class="form-stack" onSubmit={submit}>
        <div class="banner">
          <strong>自动生成不可变版本</strong>
          <span>系统拉取仓库 HEAD，以 commit SHA 作为 revision，打包源码、计算 SHA-256 并上传对象存储。</span>
        </div>
        <div class="banner">
          <strong>上线前校验</strong>
          <span>平台会检查环境和配置。缺少生产值、移除全部配置或服务已停止时，新版本等待手动激活。</span>
        </div>
        <Show when={error()}><div class="form-error">{error()}</div></Show>
        <footer class="modal__footer">
          <button class="button button--ghost" type="button" onClick={props.onClose}>取消</button>
          <button class="button button--primary" type="submit" disabled={busy()}>
            <Show when={!busy()} fallback="正在同步 Git、校验环境并构建…"><Icon name="rocket" />同步并发布</Show>
          </button>
        </footer>
      </form>
    </Modal>
  );
};

const InvocationTable: Component<{
  invocations: Invocation[];
  compact?: boolean;
  onSelect: (invocation: Invocation) => void;
}> = (props) => (
  <Show
    when={props.invocations.length > 0}
    fallback={<EmptyState icon="activity" title="还没有调用记录" detail="服务被调用后，状态和耗时会显示在这里。" />}
  >
    <div class="table-scroll">
      <table class="data-table">
        <thead><tr><th>状态</th><th>服务 / Endpoint</th><th>任务 ID</th><th>Revision</th><th>耗时</th><th>时间</th></tr></thead>
        <tbody>
          <For each={props.compact ? props.invocations.slice(0, 7) : props.invocations}>
            {(item) => (
              <tr class="is-clickable" onClick={() => props.onSelect(item)}>
                <td><StatusBadge value={item.status} /><Show when={item.needs_reconciliation}><span class="cell-sub">待核查</span></Show></td>
                <td>
                  <strong>{item.service}</strong>
                  <span class="cell-sub mono">{item.endpoint_id} · {item.async_task ? "异步" : "同步"} · {item.transport === "GRPC" ? "gRPC" : (item.transport ?? "未知")} · {item.execution_kind ?? "LEGACY"}</span>
                </td>
                <td><InvocationId id={item.id} /></td>
                <td class="mono muted">{shortId(item.revision, 14)}</td>
                <td class="mono">{duration(item)}</td>
                <td class="muted">{formatDate(item.created_at)}<Show when={item.has_logs}><span class="cell-sub log-available">{item.log_bytes} B logs</span></Show></td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </div>
  </Show>
);

const InvocationHistory: Component<{
  services: Service[];
  pending: boolean;
  refreshKey: number;
  onSelect: (item: Invocation) => void;
}> = props => {
  const size = 50;
  const [pending, setPending] = createSignal(props.pending);
  const [service, setService] = createSignal("");
  const [status, setStatus] = createSignal("");
  const [draft, setDraft] = createSignal("");
  const [taskId, setTaskId] = createSignal("");
  const [page, setPage] = createSignal(0);
  const [refresh, setRefresh] = createSignal(0);
  const [rows, setRows] = createSignal<Invocation[]>([]);
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  createEffect(() => {
    refresh();
    void props.refreshKey;
    const params = new URLSearchParams({ limit: String(size + 1), offset: String(page() * size) });
    if (pending()) params.set("needs_reconciliation", "true");
    if (service()) params.set("service_id", service());
    if (status()) params.set("status", status());
    if (taskId()) params.set("task_id", taskId());
    const controller = new AbortController();
    onCleanup(() => controller.abort());
    setBusy(true);
    setError("");
    api.searchInvocations(params, controller.signal)
      .then(items => {
        if (controller.signal.aborted) return;
        if (!items.length && page() > 0) setPage(p => p - 1);
        else setRows(items);
      })
      .catch(err => { if (!controller.signal.aborted) setError(errorMessage(err)); })
      .finally(() => { if (!controller.signal.aborted) setBusy(false); });
  });
  const switchTab = (value: boolean) => {
    setPending(value); setStatus(""); setTaskId(""); setDraft(""); setPage(0);
  };
  return <section class="panel activity-panel">
    <header class="panel__header">
      <div class="contract-actions">
        <button class="text-button" aria-pressed={!pending()} onClick={() => switchTab(false)}>全部调用</button>
        <button class="text-button" aria-pressed={pending()} onClick={() => switchTab(true)}>待核查任务</button>
      </div>
      <button class="button button--outline button--small" onClick={() => setRefresh(n => n + 1)}><Icon name="refresh" size={15} />刷新</button>
    </header>
    <form class="history-filters" onSubmit={event => {
      event.preventDefault(); setPage(0); setTaskId(draft().trim()); setRefresh(n => n + 1);
    }}>
      <label class="field"><span>服务</span><select value={service()} onChange={event => { setPage(0); setService(event.currentTarget.value); }}>
        <option value="">全部服务</option>
        <For each={props.services}>{s => <option value={s.id}>{s.name}</option>}</For>
      </select></label>
      <label class="field"><span>状态</span><select value={status()} onChange={event => { setPage(0); setStatus(event.currentTarget.value); }}>
        <option value="">全部状态</option>
        <option value="ACCEPTED">等待资源</option><option value="RUNNING">执行中</option>
        <option value="SUCCEEDED">成功</option><option value="FAILED">失败</option>
        <option value="TIMED_OUT">超时</option><option value="CANCELLED">已取消</option>
      </select></label>
      <label class="field"><span>任务 ID</span><input type="search" placeholder="输入完整 UUID" value={draft()}
        onInput={event => setDraft(event.currentTarget.value)}
        pattern="[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}" /></label>
      <button class="button button--primary" type="submit">查询</button>
    </form>
    <Show when={!busy()} fallback={<p class="history-message">正在读取调用记录…</p>}>
      <Show when={!error()} fallback={<p role="alert" class="history-message form-error">{error()}</p>}>
        <Show when={rows().length} fallback={<p class="history-message">{pending() ? "当前筛选下没有待核查任务。" : "没有符合条件的调用记录。"}</p>}>
          <InvocationTable invocations={rows().slice(0, size)} onSelect={props.onSelect} />
        </Show>
      </Show>
    </Show>
    <nav class="version-pagination" aria-label="调用记录分页">
      <span>第 {page() + 1} 页</span>
      <button class="text-button" disabled={busy() || page() === 0} onClick={() => setPage(n => n - 1)}>上一页</button>
      <button class="text-button" disabled={busy() || rows().length <= size} onClick={() => setPage(n => n + 1)}>下一页</button>
    </nav>
  </section>;
};

const InvocationLogModal: Component<{
  invocation: Invocation;
  logs: InvocationLog[];
  onReconcile: () => void;
  loading: boolean;
  error: string;
  onClose: () => void;
}> = (props) => (
  <Modal eyebrow={`${props.invocation.service} / ${props.invocation.endpoint_id}`} title="调用详情" onClose={props.onClose}>
    <div class="invocation-log-detail">
      <div class="invocation-log-meta">
        <div><span>状态</span><StatusBadge value={props.invocation.status} /></div>
        <div><span>调用方式</span><strong class="mono">{props.invocation.transport === "GRPC" ? "gRPC" : (props.invocation.transport ?? "未知")}</strong></div>
        <div><span>代码与环境</span><code>{props.invocation.revision} · {props.invocation.runtime_profile}</code></div>
        <div><span>配置 {props.invocation.config_version && "V" + props.invocation.config_version}</span><code>{props.invocation.config_version_id ?? "未使用配置"}</code></div>
        <div><span>任务 ID</span><InvocationId id={props.invocation.id} /></div>
        <div><span>耗时</span><strong class="mono">{duration(props.invocation)}</strong></div>
        <Show when={props.invocation.has_logs}><div><span>历史日志</span><strong class="mono">{props.invocation.log_bytes} B</strong></div></Show>
      </div>
      <Show when={props.invocation.needs_reconciliation}>
        <div class="banner banner--danger">
          <strong>执行结果不明</strong>
          <span>请核查 Ray 执行和下游业务记录。核查后可解除服务删除和环境回收保护。任务状态保持失败，平台不会重跑。</span>
          <button class="button button--outline button--small" onClick={props.onReconcile}>确认已结束</button>
        </div>
      </Show>
      <Show when={props.invocation.reconciled_at}>{at =>
        <p>已由 {props.invocation.reconciled_by} 于 {formatDate(at())} 确认执行结束。</p>
      }</Show>
      <ServiceCallTrace invocation={props.invocation.id} />
      <Show when={props.invocation.error}><div class="form-error">{props.invocation.error}</div></Show>
      <Show when={props.invocation.logs_truncated}><div class="banner banner--danger"><strong>日志已截断</strong><span>本次输出超过服务端单次调用上限，只保存了前 {props.invocation.log_bytes} 字节。</span></div></Show>
      <Show when={!props.loading} fallback={<div class="log-console log-console--empty">正在读取日志…</div>}>
        <Show when={!props.error} fallback={<div class="form-error">{props.error}</div>}>
          <Show when={props.logs.length > 0} fallback={<div class="log-console log-console--empty">{props.invocation.async_task ? "日志与错误详情随结果交付。请在有效期内使用提交时的 API Token 获取结果。" : "日志与错误详情随同步响应返回，管理端不另存副本。"}</div>}>
            <pre class="log-console"><For each={props.logs}>{(log) => <span classList={{ "log-line": true, "log-line--stderr": log.stream === "STDERR" }} data-stream={log.stream}><time>{formatLogTime(log.emitted_at)}</time><span>{logContent(log.content)}</span></span>}</For></pre>
          </Show>
        </Show>
      </Show>
    </div>
  </Modal>
);

const AdminConsole: Component<{
  username: string;
  onLogout: () => Promise<void>;
}> = (props) => {
  const [view, setView] = createSignal<View>("overview");
  const [services, setServices] = createSignal<Service[]>([]);
  const [runtimeLabels, setRuntimeLabels] = createSignal<RuntimeLabel[]>([]);
  const [workerPools, setWorkerPools] = createSignal<WorkerPool[]>([]);
  const [apiTokens, setApiTokens] = createSignal<ApiToken[]>([]);
  const [tokenName, setTokenName] = createSignal("");
  const [createdToken, setCreatedToken] = createSignal("");
  const [tokenBusy, setTokenBusy] = createSignal(false);
  const [selectedId, setSelectedId] = createSignal<string>("");
  const [serviceDetail, setServiceDetail] = createSignal<ServiceDetail | null>(null);
  const [runtimeOpen, setRuntimeOpen] = createSignal(false);
  const [configTarget, setConfigTarget] = createSignal<string | null>(null);
  const [configDirty, setConfigDirty] = createSignal(false);
  const leaveConfig = () => {
    if (configDirty() && !window.confirm("放弃未保存的生产配置修改？")) return false;
    setConfigTarget(null);
    return true;
  };
  const [revisions, setRevisions] = createSignal<Revision[]>([]);
  const [pendingOnly, setPendingOnly] = createSignal(false);
  const [historyRefresh, setHistoryRefresh] = createSignal(0);
  const [invocations, setInvocations] = createSignal<Invocation[]>([]);
  const [serviceInvocations, setServiceInvocations] = createSignal<Invocation[]>([]);
  const [contract, setContract] = createSignal<Contract | null>(null);
  const [healthy, setHealthy] = createSignal(false);
  const [loading, setLoading] = createSignal(true);
  const [refreshing, setRefreshing] = createSignal(false);
  const [invocationsRefreshing, setInvocationsRefreshing] = createSignal(false);
  const [serviceInvocationsRefreshing, setServiceInvocationsRefreshing] = createSignal(false);
  const [pageError, setPageError] = createSignal("");
  const [workerPoolError, setWorkerPoolError] = createSignal("");
  const [showCreateService, setShowCreateService] = createSignal(false);
  const [showPublish, setShowPublish] = createSignal(false);
  const [showServiceSettings, setShowServiceSettings] = createSignal(false);
  const [showRuntimeModal, setShowRuntimeModal] = createSignal(false);
  const [loggingOut, setLoggingOut] = createSignal(false);
  const [runtimeModalLabel, setRuntimeModalLabel] = createSignal<RuntimeLabel | null>(null);
  const [runtimeModalSource, setRuntimeModalSource] = createSignal<RuntimeProfileVersion | null>(null);
  const [selectedRuntimeId, setSelectedRuntimeId] = createSignal("");
  const [toast, setToast] = createSignal<Toast | null>(null);
  const [selectedInvocation, setSelectedInvocation] = createSignal<Invocation | null>(null);
  const [invocationLogs, setInvocationLogs] = createSignal<InvocationLog[]>([]);
  const [invocationLogsLoading, setInvocationLogsLoading] = createSignal(false);
  const [invocationLogsError, setInvocationLogsError] = createSignal("");

  const selectedService = createMemo(() =>
    services().find((service) => service.id === selectedId()),
  );
  const selectedRuntime = createMemo(() => {
    for (const label of runtimeLabels()) {
      const profile = label.versions.find((version) => version.id === selectedRuntimeId());
      if (profile) return { label, profile };
    }
    return undefined;
  });
  const activeCount = createMemo(() =>
    services().filter((service) => service.status === "ACTIVE").length,
  );
  const failureCount = createMemo(() =>
    invocations().filter((item) => ["FAILED", "TIMED_OUT"].includes(item.status)).length,
  );

  let toastTimer: ReturnType<typeof setTimeout> | undefined;
  const notify = (message: string, tone: Toast["tone"] = "success") => {
    setToast({ message, tone });
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => setToast(null), 3600);
  };
  onCleanup(() => toastTimer && clearTimeout(toastTimer));

  const loadDetails = async (service: Service) => {
    const [nextDetail, nextRevisions, nextInvocations] = await Promise.all([
      api.service(service.id),
      api.revisions(service.id),
      api.serviceInvocations(service.id, 50),
    ]);
    if (service.id !== selectedId()) return;
    setServiceDetail(nextDetail);
    setRevisions(nextRevisions);
    setServiceInvocations(nextInvocations);
    if (service.status === "ACTIVE" && nextDetail.endpoints.some(endpoint => endpoint.io_type?.includes("grpc"))) {
      try {
        const nextContract = await api.contract(service.name);
        if (service.id === selectedId()) setContract(nextContract);
      } catch (error) {
        if (error instanceof ApiError && error.status === 404) setContract(null);
        else throw error;
      }
    } else {
      setContract(null);
    }
  };

  const load = async (quiet = false) => {
    if (quiet) setRefreshing(true);
    else setLoading(true);
    setPageError("");
    setWorkerPoolError("");
    void api.workerPools()
      .then(setWorkerPools)
      .catch((error) => {
        setWorkerPools([]);
        setWorkerPoolError(errorMessage(error));
      });
    try {
      const [nextServices, nextInvocations, nextRuntimeLabels, nextApiTokens, health] = await Promise.all([
        api.services(),
        api.invocations(100),
        api.runtimeLabels(),
        api.apiTokens(),
        api.health(),
      ]);
      setServices(nextServices);
      setInvocations(nextInvocations);
      setRuntimeLabels(nextRuntimeLabels);
      setApiTokens(nextApiTokens);
      setHealthy(health.status === "ready");
      const current = nextServices.find((item) => item.id === selectedId());
      const nextSelected = current ?? nextServices[0];
      if (nextSelected) {
        setSelectedId(nextSelected.id);
      } else {
        setSelectedId("");
        setServiceDetail(null);
        setRevisions([]);
        setServiceInvocations([]);
        setContract(null);
      }
    } catch (error) {
      setHealthy(false);
      setPageError(errorMessage(error));
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  };

  createEffect(() => {
    const service = selectedService();
    if (service && !loading()) {
      setServiceDetail(null);
      void loadDetails(service).catch((error) => setPageError(errorMessage(error)));
    }
  });
  onMount(() => void load());

  const selectService = (service: Service, runtime = view() === "services" && runtimeOpen()) => {
    if (!leaveConfig()) return;
    setRuntimeOpen(runtime);
    if (selectedId() !== service.id) {
      setSelectedId(service.id);
      setContract(null);
      setServiceInvocations([]);
      setRevisions([]);
    }
    setView("services");
  };

  const openInvocation = async (invocation: Invocation) => {
    setSelectedInvocation(invocation);
    setInvocationLogs([]);
    setInvocationLogsError("");
    if (!invocation.has_logs) {
      setInvocationLogsLoading(false);
      return;
    }
    setInvocationLogsLoading(true);
    try {
      const logs = await api.invocationLogs(invocation.id);
      if (selectedInvocation()?.id === invocation.id) setInvocationLogs(logs);
    } catch (error) {
      if (selectedInvocation()?.id === invocation.id) setInvocationLogsError(errorMessage(error));
    } finally {
      if (selectedInvocation()?.id === invocation.id) setInvocationLogsLoading(false);
    }
  };

  const reconcileTask = async (invocation: Invocation) => {
    if (!window.confirm("已核实 Ray 任务结束并检查下游影响，可以解除回收保护吗？")) return;
    try {
      await api.reconcileTask(invocation.id);
      setHistoryRefresh(n => n + 1);
      if (selectedInvocation()?.id === invocation.id) setSelectedInvocation(null);
      await Promise.all([refreshInvocations(), refreshServiceInvocations()]);
    } catch (error) {
      setInvocationLogsError(errorMessage(error));
    }
  };

  const refreshInvocations = async () => {
    setInvocationsRefreshing(true);
    try {
      setInvocations(await api.invocations(100));
    } catch (error) {
      notify(errorMessage(error), "danger");
    } finally {
      setInvocationsRefreshing(false);
    }
  };

  const refreshServiceInvocations = async () => {
    const service = selectedService();
    if (!service) return;
    setServiceInvocationsRefreshing(true);
    try {
      setServiceInvocations(await api.serviceInvocations(service.id, 50));
    } catch (error) {
      notify(errorMessage(error), "danger");
    } finally {
      setServiceInvocationsRefreshing(false);
    }
  };

  const activate = async (revision: Revision) => {
    const service = selectedService();
    if (!service || !window.confirm(`激活 revision ${revision.revision}？新请求将立即切换。`)) return;
    try {
      await api.activateRevision(service.id, revision.id);
      notify(`已激活 ${revision.revision}`);
      await load(true);
    } catch (error) {
      if (error instanceof ApiError && error.code?.startsWith("CONFIG_")) setConfigTarget(revision.id);
      notify(errorMessage(error), "danger");
    }
  };

  const stop = async () => {
    const service = selectedService();
    if (!service || !window.confirm(`停止 ${service.name}？新的调用将被拒绝。`)) return;
    try {
      await api.stopService(service.id);
      notify(`${service.name} 已停止`);
      await load(true);
    } catch (error) {
      notify(errorMessage(error), "danger");
    }
  };

  const start = async () => {
    const service = selectedService();
    if (!service || !window.confirm(`启动 ${service.name}？将恢复当前 active revision。`)) return;
    try {
      await api.startService(service.id);
      notify(`${service.name} 已启动`);
      await load(true);
    } catch (error) {
      if (error instanceof ApiError && error.code === "CONFIG_NOT_READY" && !configDirty()) {
        setConfigTarget(service.active_revision_id ?? "");
      }
      notify(errorMessage(error), "danger");
    }
  };

  const removeService = async () => {
    const service = selectedService();
    if (!service) return;
    const confirmation = window.prompt(
      `删除服务会同时删除其 Revision、配置历史、发布记录、契约、调用记录和日志，且无法恢复。\n请输入服务名 ${service.name} 确认删除：`,
    );
    if (confirmation === null) return;
    if (confirmation !== service.name) {
      notify("服务名不匹配，已取消删除", "danger");
      return;
    }
    try {
      await api.deleteService(service.id);
      setSelectedId("");
      setServiceDetail(null);
      setRevisions([]);
      setServiceInvocations([]);
      setContract(null);
      notify(`${service.name} 已删除`);
      await load(true);
    } catch (error) {
      notify(errorMessage(error), "danger");
    }
  };

  const openRuntimeModal = (
    label: RuntimeLabel | null = null,
    sourceProfile: RuntimeProfileVersion | null = null,
  ) => {
    setRuntimeModalLabel(label);
    setRuntimeModalSource(sourceProfile);
    setSelectedRuntimeId("");
    setShowRuntimeModal(true);
  };

  const activateRuntime = async (profile: RuntimeProfileVersion) => {
    if (!window.confirm(`激活 ${profile.profile_ref}？所有自动跟随的服务将先做依赖校验。`)) return;
    try {
      await api.activateRuntimeVersion(profile.id);
      setSelectedRuntimeId("");
      notify(`${profile.profile_ref} 已激活`);
      await load(true);
    } catch (error) {
      notify(errorMessage(error), "danger");
    }
  };

  const retireRuntime = async (profile: RuntimeProfileVersion) => {
    if (!window.confirm(`停用 ${profile.profile_ref}？Actor 会等待现有请求结束后释放。`)) return;
    try {
      await api.retireRuntimeVersion(profile.id);
      setSelectedRuntimeId("");
      notify(`${profile.profile_ref} 正在排空`);
      await load(true);
    } catch (error) {
      notify(errorMessage(error), "danger");
    }
  };

  const createAccessToken = async () => {
    const name = tokenName().trim();
    if (!name) return;
    setTokenBusy(true);
    try {
      const token = await api.createApiToken(name);
      setApiTokens((items) => [token, ...items]);
      setCreatedToken(token.token);
      setTokenName("");
      notify(`${token.name} 已创建，请立即保存 Token`);
    } catch (error) {
      notify(errorMessage(error), "danger");
    } finally {
      setTokenBusy(false);
    }
  };

  const revokeAccessToken = async (token: ApiToken) => {
    if (!window.confirm(`删除 ${token.name}？该 Token 会立即失效，并从列表中移除。`)) return;
    try {
      await api.revokeApiToken(token.id);
      setApiTokens((items) => items.filter((item) => item.id !== token.id));
      notify(`${token.name} 已删除`);
    } catch (error) {
      notify(errorMessage(error), "danger");
    }
  };

  const navItems: { id: View; label: string; icon: IconName }[] = [
    { id: "overview", label: "概览", icon: "grid" },
    { id: "services", label: "服务", icon: "server" },
    { id: "profiles", label: "运行环境", icon: "box" },
    { id: "tokens", label: "API Token", icon: "settings" },
    { id: "activity", label: "调用记录", icon: "activity" },
  ];

  return (
    <div class="app-shell">
      <aside class="sidebar">
        <div class="brand"><span class="brand__mark">PS</span><div><strong>pyscripts</strong><span>runtime console</span></div></div>
        <nav class="side-nav" aria-label="主导航">
          <For each={navItems}>{(item) => (
            <button classList={{ "side-nav__item": true, "is-active": view() === item.id }} onClick={() => { if (item.id !== view() && leaveConfig()) { setRuntimeOpen(false); setPendingOnly(false); setView(item.id); } }}>
              <Icon name={item.icon} /><span>{item.label}</span>
            </button>
          )}</For>
        </nav>
        <div class="sidebar__foot">
          <div class="environment"><span classList={{ "health-dot": true, "is-online": healthy() }} /><div><strong>{healthy() ? "控制面正常" : "连接异常"}</strong><span>HTTP · gRPC</span></div></div>
          <div class="admin-identity">
            <div><strong title={props.username}>{props.username}</strong><span>Authentik 管理员</span></div>
            <button class="text-button" type="button" disabled={loggingOut()} onClick={async () => {
              if (!leaveConfig()) return;
              setLoggingOut(true);
              try { await props.onLogout(); }
              catch { notify("退出失败，请重试。", "danger"); }
              finally { setLoggingOut(false); }
            }}>退出</button>
          </div>
          <a class="text-button" href="/api-docs/hook" target="_blank" rel="noopener">Hook SDK 教程 <Icon name="chevron" size={14} /></a>
          <a class="text-button" href="/api-docs">公开 API 文档 <Icon name="chevron" size={14} /></a>
        </div>
      </aside>

      <main class="workspace">
        <header class="topbar">
          <div><span class="eyebrow">{viewLabels[view()].kicker}</span><h1>{viewLabels[view()].title}</h1></div>
          <div class="topbar__actions">
            <a class="button button--outline" href="/api-docs">API 文档</a>
            <button class="icon-button" classList={{ "is-spinning": refreshing() }} onClick={() => void load(true)} aria-label="刷新数据" title="刷新数据"><Icon name="refresh" /></button>
            <Show when={view() === "profiles"}><button class="button button--primary" onClick={() => openRuntimeModal()}><Icon name="plus" />创建环境</button></Show>
            <Show when={view() !== "profiles" && view() !== "tokens"}><button class="button button--primary" onClick={() => { if (leaveConfig()) setShowCreateService(true); }}><Icon name="plus" />注册服务</button></Show>
          </div>
        </header>

        <Show when={pageError()}><div class="banner banner--danger"><strong>无法加载控制面数据</strong><span>{pageError()}</span><button onClick={() => void load(true)}>重试</button></div></Show>
        <Show when={workerPoolError()}><div class="banner banner--danger"><strong>Worker 类型暂不可用</strong><span>{workerPoolError()}</span><button onClick={() => void load(true)}>重试</button></div></Show>
        <Show when={!loading()} fallback={<div class="loading-grid"><For each={[1, 2, 3, 4]}>{() => <div class="skeleton-card" />}</For></div>}>
          <Show when={view() === "overview"}>
            <section class="metrics-grid" aria-label="平台指标">
              <article class="metric"><span>服务总数</span><strong>{services().length}</strong><small>已注册脚本服务</small></article>
              <article class="metric metric--accent"><span>在线服务</span><strong>{activeCount()}</strong><small>{services().length ? `${Math.round((activeCount() / services().length) * 100)}% active` : "暂无服务"}</small></article>
              <article class="metric"><span>最近调用</span><strong>{invocations().length}</strong><small>当前加载窗口</small></article>
              <article classList={{ metric: true, "metric--danger": failureCount() > 0 }}><span>失败 / 超时</span><strong>{failureCount()}</strong><small>最近 100 条调用</small></article>
            </section>

            <RuntimeOverviewBar onPending={() => { setPendingOnly(true); setView("activity"); }} onSelect={id => {
              const service = services().find(item => item.id === id);
              if (service) selectService(service, true);
              else void load(true);
            }} />
            <section class="overview-grid">
              <article class="panel panel--services">
                <header class="panel__header"><div><span class="eyebrow">SERVICES</span><h2>服务状态</h2></div><button class="text-button" onClick={() => setView("services")}>查看全部 <Icon name="chevron" size={15} /></button></header>
                <Show when={services().length > 0} fallback={<EmptyState icon="server" title="还没有服务" detail="注册第一个 Git 脚本服务开始发布。" action={<button class="button button--primary button--small" onClick={() => { if (leaveConfig()) setShowCreateService(true); }}>注册服务</button>} />}>
                  <div class="service-list">
                    <For each={services().slice(0, 8)}>{(service) => (
                      <button class="service-row" onClick={() => selectService(service)}>
                        <span class="service-row__avatar">{service.name.slice(0, 2).toUpperCase()}</span>
                        <span class="service-row__main"><strong>{service.name}</strong><small><Icon name="git" size={13} />{service.git_url.replace(/^https?:\/\//, "")} · {service.git_branch ?? "默认分支"}</small></span>
                        <StatusBadge value={service.status} />
                        <span class="service-row__revision mono">{shortId(service.active_revision_id)}</span>
                        <Icon name="chevron" size={16} />
                      </button>
                    )}</For>
                  </div>
                </Show>
              </article>

              <article class="panel panel--activity">
                <header class="panel__header"><div><span class="eyebrow">LIVE LOG</span><h2>最近调用</h2></div><div class="contract-actions"><button class="icon-button icon-button--small" classList={{ "is-spinning": invocationsRefreshing() }} onClick={() => void refreshInvocations()} aria-label="刷新调用记录" title="刷新调用记录"><Icon name="refresh" size={15} /></button><button class="text-button" onClick={() => { setPendingOnly(false); setView("activity"); }}>完整记录 <Icon name="chevron" size={15} /></button></div></header>
                <InvocationTable invocations={invocations()} compact onSelect={(item) => void openInvocation(item)} />
              </article>
            </section>
          </Show>

          <Show when={view() === "services"}>
            <section class="services-workbench">
              <aside class="service-rail">
                <div class="service-rail__header"><span>{services().length} SERVICES</span><button class="icon-button icon-button--small" onClick={() => { if (leaveConfig()) setShowCreateService(true); }} aria-label="注册服务"><Icon name="plus" size={16} /></button></div>
                <Show when={services().length > 0} fallback={<EmptyState icon="server" title="服务列表为空" detail="先注册一个服务。" />}>
                  <For each={services()}>{(service) => (
                    <button classList={{ "service-card": true, "is-selected": selectedId() === service.id }} onClick={() => { if (service.id !== selectedId()) selectService(service); }}>
                      <span class="service-card__top"><strong>{service.name}</strong><span classList={{ "health-dot": true, "is-online": service.status === "ACTIVE" }} /></span>
                      <span class="mono">{shortId(service.active_revision_id, 15)}</span>
                      <small>{service.tracking_mode} {service.config_pending && "· 配置待处理"}</small>
                    </button>
                  )}</For>
                </Show>
              </aside>

              <div class="service-detail">
                <Show when={selectedService()} fallback={<EmptyState icon="server" title="选择一个服务" detail="服务详情、版本和契约会显示在这里。" />} keyed>
                  {(service) => (
                    <>
                      <header class="service-hero">
                        <div><div class="service-hero__title"><h2>{service.name}</h2><StatusBadge value={service.status} /></div><p><Icon name="git" size={15} />{service.git_url} · {service.git_branch ?? "默认分支"}</p></div>
                        <div class="service-hero__actions">
                          <Show when={service.status === "ACTIVE"}><button class="button button--danger" onClick={() => void stop()}><Icon name="stop" />停止</button></Show>
                          <Show when={service.status === "STOPPED" && service.active_revision_id}><button class="button button--primary" onClick={() => void start()}><Icon name="start" />启动</button></Show>
                          <button class="button button--outline" onClick={() => setShowServiceSettings(true)}><Icon name="settings" />设置</button>
                          <Show when={service.status !== "ACTIVE"}><button class="button button--danger" onClick={() => { if (leaveConfig()) void removeService(); }}><Icon name="trash" />删除</button></Show>
                          <button class="button button--primary" onClick={() => { if (leaveConfig()) setShowPublish(true); }}><Icon name="rocket" />同步并发布</button>
                        </div>
                      </header>

                      <nav class="config-tabs" aria-label="服务详情">
                        <button aria-pressed={configTarget() === null && !runtimeOpen()}
                          onClick={() => { if (leaveConfig()) setRuntimeOpen(false); }}>概览</button>
                        <button aria-pressed={configTarget() === null && runtimeOpen()}
                          onClick={() => { if (leaveConfig()) setRuntimeOpen(true); }}>运行状态</button>
                        <button aria-pressed={configTarget() !== null} onClick={() => {
                          if (configTarget() === null) setConfigTarget("");
                        }}>配置 {service.active_config_version && "V" + service.active_config_version}
                          <Show when={revisions().some(r => r.status === "READY" && needsConfig(r.config_status))}>
                            <small>有版本待处理</small>
                          </Show>
                        </button>
                      </nav>
                      <Show when={configTarget() === null && runtimeOpen()}>
                        <ServiceMonitor serviceId={service.id} />
                      </Show>
                      <Show when={configTarget() === null && !runtimeOpen()}>
                      <div class="detail-strip">
                        <div><span>跟踪方式</span><strong>{service.tracking_mode}{service.tracking_mode === "poll" && service.check_interval_seconds ? ` · ${service.check_interval_seconds}s` : ""}</strong></div>
                        <div><span>Git 分支</span><strong class="mono">{service.git_branch ?? "默认分支"}</strong></div>
                        <div><span>环境来源</span><strong class="mono">pyproject.toml</strong></div>
                        <div><span>活动 revision</span><strong class="mono">{shortId(service.active_revision_id, 18)}</strong></div>
                        <div><span>创建时间</span><strong>{formatDate(service.created_at)}</strong></div>
                        <div><span>接口调用</span><strong>{serviceInvocations().length}</strong></div>
                      </div>

                      <section class="detail-section">
                        <header class="section-heading"><div><span class="eyebrow">ACTIVE API</span><h3>Endpoint</h3></div><span>{serviceDetail()?.endpoints.length ?? 0} 个接口</span></header>
                        <Show when={(serviceDetail()?.endpoints.length ?? 0) > 0} fallback={<EmptyState icon="activity" title="没有活动 Endpoint" detail="同步并激活包含 endpoint 的 Revision 后显示。" />}>
                          <ul class="endpoint-list">
                            <For each={serviceDetail()?.endpoints ?? []}>{endpoint => (
                              <li>
                                <details>
                                  <summary>
                                    <strong class="mono">{endpoint.id}</strong>
                                    <span class="endpoint-types">
                                      <For each={endpoint.io_type ?? ["rest"] as const}>{type =>
                                        <span class={`endpoint-type endpoint-type--${type}`}>{callTypes[type]}</span>
                                      }</For>
                                    </span>
                                    <Icon name="chevron" size={15} />
                                  </summary>
                                  <div class="endpoint-info">
                                    <div><span>入口</span><code>{endpoint.entrypoint}</code> · {endpoint.task_type.toUpperCase()}</div>
                                    <div><span>参数</span><code>{endpointParameters(endpoint).join(", ") || "无"}</code></div>
                                    <div><span>调用超时</span>{endpointTimeout(endpoint) ?? serviceDetail()?.invocation_timeout_seconds} 秒 · {endpointTimeout(endpoint) == null ? "全局默认" : "@hook 设置"}</div>
                                    <Show when={(endpoint.io_type ?? ["rest"]).includes("rest")}>
                                      <div class="endpoint-routes">
                                        <a href={docLink("/api-docs/rest", service.name, endpoint.id)}>同步调用</a>
                                        <code>POST {restPaths(service.name, endpoint.id).sync}</code>
                                        <a href={docLink("/api-docs/rest/async", service.name, endpoint.id)}>异步注册</a>
                                        <code>PUT {restPaths(service.name, endpoint.id).submit}</code>
                                        <a href={docLink("/api-docs/rest/async", service.name, endpoint.id) + "#status"}>查询状态</a>
                                        <code>GET {restPaths(service.name, endpoint.id).status}</code>
                                        <a href={docLink("/api-docs/rest/async", service.name, endpoint.id) + "#result"}>获取结果</a>
                                        <code>GET {restPaths(service.name, endpoint.id).result}</code>
                                      </div>
                                    </Show>
                                    <Show when={endpoint.io_type?.includes("service")}><code>service("{service.name}")["{endpoint.id}"].remote_call(…)</code></Show>
                                    <Show when={endpoint.grpc} keyed>{grpc =>
                                      <div class="endpoint-routes">
                                        <a href={docLink("/api-docs/grpc", service.name, endpoint.id)}>gRPC 同步</a>
                                        <code title={`${grpc.service}/${grpc.method}`}>{grpcMethodName(grpc.service, grpc.method)}</code>
                                        <Show when={grpc.generated}>
                                          <a href={docLink("/api-docs/grpc/async", service.name, endpoint.id)}>gRPC 异步</a>
                                          <code>Submit{grpc.method} · GetTaskStatus · Get{grpc.method}Result</code>
                                        </Show>
                                      </div>
                                    }</Show>
                                  </div>
                                </details>
                              </li>
                            )}</For>
                          </ul>
                        </Show>
                      </section>

                      <ServiceCallsPanel serviceId={service.id} />
                      <section class="detail-section">
                        <header class="section-heading"><div><span class="eyebrow">REVISIONS</span><h3>发布历史</h3></div><span>{revisions().length} 个版本</span></header>
                        <Show when={revisions().length > 0} fallback={<EmptyState icon="box" title="还没有 revision" detail="同步 Git 后，平台会发现接口和配置字段。" />}>
                          <VersionList class="revision-list" label="发布历史分页" items={revisions()}>
                            {item => (
                              <article class="revision-row">
                                <div class="revision-row__timeline"><span classList={{ "timeline-dot": true, "is-active": item.status === "ACTIVE" }} /></div>
                                <div class="revision-row__identity">
                                  <strong class="mono">{item.revision}</strong><span>{formatDate(item.created_at)}</span>
                                  <Show when={item.incompatible_sdk_constraint}>
                                    <small class="config-warning">重新发布前请调整 pyscripts-hook{item.incompatible_sdk_constraint} 版本约束</small>
                                  </Show>
                                </div>
                                <div class="revision-row__runtime"><span>runtime</span><strong class="mono">{item.runtime_profile}</strong></div>
                                <div class="revision-row__endpoints"><span>{item.endpoints.length}</span> endpoints</div>
                                <StatusBadge value={item.status} />
                                <Show when={item.status === "READY"}>
                                  <Show when={needsConfig(item.config_status)} fallback={
                                    <button class="button button--small button--outline" onClick={() => void activate(item)}>激活</button>
                                  }>
                                    <button class="button button--small button--outline" onClick={() => setConfigTarget(item.id)}>
                                      {item.config_status === "PENDING" ? "去配置 · " + item.missing_fields.length : "确认移除"}
                                    </button>
                                  </Show>
                                </Show>
                              </article>
                            )}
                          </VersionList>
                        </Show>
                      </section>

                      <section class="contract-layout">
                        <article class="contract-card">
                          <header><div><span class="eyebrow">gRPC CONTRACT</span><h3>Proto 契约</h3></div><Icon name="box" /></header>
                          <Show when={contract()} fallback={<EmptyState icon="box" title="没有活动契约" detail="发布带 gRPC endpoint 的 revision 后生成。" />} keyed>
                            {(item) => (
                              <div class="contract-card__body">
                                <div class="package-line"><span class="package-line__icon">PB</span><div><strong>Proto 源码包</strong><span>contract v{item.contract_version}</span></div><StatusBadge value="READY" /></div>
                                <div class="contract-actions contract-download-actions">
                                  <a class="button button--contract-download" href={item.proto_bundle_url}><Icon name="download" size={13} />下载 Proto</a>
                                </div>
                                <dl class="contract-meta"><div><dt>Schema</dt><dd class="mono">{shortId(item.schema_digest.replace("sha256:", ""), 16)}</dd></div><div><dt>Methods</dt><dd>{item.methods.length}</dd></div><div><dt>Proto</dt><dd class="mono">{shortId(item.proto_bundle_digest.replace("sha256:", ""), 16)}</dd></div></dl>
                              </div>
                            )}
                          </Show>
                        </article>

                        <article class="panel service-calls">
                          <header class="panel__header"><div><span class="eyebrow">SERVICE LOG</span><h3>最近调用</h3></div><div class="contract-actions"><span>{serviceInvocations().length}</span><button class="icon-button icon-button--small" classList={{ "is-spinning": serviceInvocationsRefreshing() }} onClick={() => void refreshServiceInvocations()} aria-label="刷新服务调用记录" title="刷新服务调用记录"><Icon name="refresh" size={15} /></button></div></header>
                          <InvocationTable invocations={serviceInvocations()} compact onSelect={(item) => void openInvocation(item)} />
                        </article>
                      </section>
                      </Show>
                    </>
                  )}
                </Show>
                <Show when={configTarget() !== null && selectedService()?.id} keyed>
                  {(_serviceId) => <ServiceConfigPanel service={selectedService()!} revisions={revisions()}
                    target={configTarget() ?? ""} onDirty={setConfigDirty}
                    onSaved={async () => { notify("已更新服务发布记录"); await load(true); }} />}
                </Show>
              </div>
            </section>
          </Show>

          <Show when={view() === "profiles"}>
            <section class="runtime-workspace">
              <header class="panel__header panel__header--large">
                <div><span class="eyebrow">VERSIONED ENVIRONMENTS</span><h2>Python 标签与版本</h2><p>Worker 类型由 K8s 提供；Python 标签通过 Ray Runtime Env 动态安装、校验并复用。</p></div>
                <div class="runtime-summary"><strong>{runtimeLabels().length}</strong><span>python labels</span></div>
              </header>
              <div class="worker-pool-strip">
                <span class="eyebrow">K8S WORKER TYPES · READ ONLY</span>
                <Show when={workerPools().length > 0} fallback={<span class="muted">当前没有可用 Worker 类型</span>}>
                  <For each={workerPools()}>{(pool) => (
                    <span class="worker-pool-chip"><strong class="mono">{pool.name}</strong><small>{pool.node_count} nodes · {pool.source}</small></span>
                  )}</For>
                </Show>
              </div>
              <ActorPools />
              <Show
                when={runtimeLabels().length > 0}
                fallback={<EmptyState icon="box" title="还没有运行环境" detail="创建第一个标签；首个通过校验的版本会自动激活。" action={<button class="button button--primary button--small" onClick={() => openRuntimeModal()}>创建环境</button>} />}
              >
                <div class="runtime-labels">
                  <For each={runtimeLabels()}>{(label) => (
                    <article class="runtime-label-card">
                      <header class="runtime-label-card__header">
                        <div><span class="eyebrow">RUNTIME LABEL</span><h3><button class="runtime-label-title" type="button" disabled={label.versions.length === 0} onClick={() => setSelectedRuntimeId(latestRuntimeVersion(label.versions)?.id ?? "")} title="查看最新版本详情">{label.name}</button></h3></div>
                        <button class="button button--outline button--small" title="基于最新版本修改" onClick={() => openRuntimeModal(label)}><Icon name="plus" size={15} />新版本</button>
                      </header>
                      <div class="runtime-columns" aria-hidden="true">
                        <span>版本</span><span>创建时间</span><span>Python 版本</span>
                        <span>节点类型</span><span>锁定依赖</span><span>服务引用</span>
                      </div>
                      <VersionList class="runtime-version-list" label={`${label.name} 环境版本分页`} items={label.versions}>
                        {profile => (
                          <button type="button" class="runtime-version" aria-current={profile.id === label.active_version_id}
                            onClick={() => setSelectedRuntimeId(profile.id)}
                            title={`查看 ${profile.profile_ref} 详情 · ${profile.status}`}>
                            <strong class="mono" data-label="版本">v{profile.version}</strong>
                            <time data-label="创建时间" datetime={profile.created_at}>{formatDate(profile.created_at)}</time>
                            <span class="mono" data-label="Python 版本">{profile.python_version}</span>
                            <span class="mono" data-label="节点类型">{profile.worker_pool}</span>
                            <span data-label="锁定依赖">{profile.requested_dependencies.length}</span>
                            <span data-label="服务引用">{profile.reference_count}</span>
                          </button>
                        )}
                      </VersionList>
                    </article>
                  )}</For>
                </div>
              </Show>
            </section>
          </Show>

          <Show when={view() === "activity"}>
            <InvocationHistory services={services()} pending={pendingOnly()} refreshKey={historyRefresh()}
              onSelect={item => void openInvocation(item)} />
          </Show>

          <Show when={view() === "tokens"}>
            <section class="token-workspace">
              <article class="panel token-create-panel">
                <header class="panel__header panel__header--large"><div><span class="eyebrow">NEW CREDENTIAL</span><h2>创建调用 Token</h2><p>Token 可调用全部已上线的 REST 与 gRPC 接口，不提供细粒度权限。</p></div></header>
                <div class="token-create-form"><label class="field"><span>名称</span><input value={tokenName()} maxlength={128} placeholder="例如：billing-production" onInput={(event) => setTokenName(event.currentTarget.value)} /></label><button class="button button--primary" disabled={tokenBusy() || !tokenName().trim()} onClick={() => void createAccessToken()}><Icon name="plus" />{tokenBusy() ? "创建中…" : "创建 Token"}</button></div>
                <Show when={createdToken()}><div class="token-secret"><div><strong>请立即复制并安全保存</strong><span>完整 Token 只显示这一次，刷新或关闭后无法恢复。</span></div><code>{createdToken()}</code><div><button class="button button--outline button--small" onClick={() => void navigator.clipboard.writeText(createdToken())}><Icon name="copy" size={14} />复制</button><button class="text-button" onClick={() => setCreatedToken("")}>我已保存</button></div></div></Show>
              </article>
              <article class="panel">
                <header class="panel__header"><div><span class="eyebrow">ACCESS TOKENS</span><h2>调用凭据</h2></div><span class="muted">{apiTokens().length} 个有效</span></header>
                <Show when={apiTokens().length > 0} fallback={<EmptyState icon="settings" title="还没有 API Token" detail="创建 Token 后，调用者才能执行服务接口。" />}>
                  <div class="token-list"><For each={apiTokens()}>{(token) => <article class="token-row"><div class="token-row__identity"><strong>{token.name}</strong><code>{token.token_prefix}••••••••</code></div><div><span>创建时间</span><strong>{formatDate(token.created_at)}</strong></div><div><span>状态</span><StatusBadge value="ACTIVE" /></div><button class="button button--danger button--small" onClick={() => void revokeAccessToken(token)}>删除</button></article>}</For></div>
                </Show>
              </article>
            </section>
          </Show>
        </Show>
      </main>

      <Show when={showCreateService()}><CreateServiceModal onClose={() => setShowCreateService(false)} onCreated={(service) => { setShowCreateService(false); setSelectedId(service.id); setView("services"); notify(`${service.name} 已注册`); void load(true); }} /></Show>
      <Show when={showServiceSettings() && selectedService()} keyed>{(service) => <ServiceSettingsModal service={service} onClose={() => setShowServiceSettings(false)} onUpdated={(updated) => { setShowServiceSettings(false); setServiceDetail(updated); setServices((items) => items.map((item) => item.id === updated.id ? updated : item)); notify(`${updated.name} 设置已保存`); void load(true); }} />}</Show>
      <Show when={showPublish() && selectedService()} keyed>{(service) => <PublishRevisionModal service={service} onClose={() => setShowPublish(false)} onPublished={(revision) => {
        setShowPublish(false);
        if (needsConfig(revision.config_status) && revision.status === "READY" && selectedId() === service.id) {
          setConfigTarget(revision.id);
          notify(revision.config_status === "PENDING" ? "已构建，请补齐生产配置" : "已构建，请确认是否移除配置");
        } else {
          notify(service.status === "STOPPED" ? "服务仍保持停止" : revision.status === "ACTIVE" ? "此版本已上线" : "已构建，尚未激活");
        }
        void load(true);
      }} />}</Show>
      <Show when={selectedRuntime()} keyed>{(selected) =>
        <RuntimeProfileDetailModal label={selected.label} profile={selected.profile}
          onClose={() => setSelectedRuntimeId("")}
          onActivate={() => void activateRuntime(selected.profile)}
          onRetire={() => void retireRuntime(selected.profile)}
          onCreateVersion={() => openRuntimeModal(selected.label, selected.profile)} />
      }</Show>
      <Show when={showRuntimeModal()}><RuntimeProfileModal label={runtimeModalLabel()} sourceProfile={runtimeModalSource()} workerPools={workerPools()} onClose={() => setShowRuntimeModal(false)} onCreated={(profile) => { setShowRuntimeModal(false); notify(profile.status === "FAILED" ? `${profile.profile_ref} 校验失败` : `${profile.profile_ref} 已通过校验`, profile.status === "FAILED" ? "danger" : "success"); void load(true); }} /></Show>
      <Show when={selectedInvocation()} keyed>{(invocation) => <InvocationLogModal invocation={invocation} onReconcile={() => void reconcileTask(invocation)} logs={invocationLogs()} loading={invocationLogsLoading()} error={invocationLogsError()} onClose={() => setSelectedInvocation(null)} />}</Show>
      <Show when={toast()} keyed>{(item) => <div class={`toast toast--${item.tone}`}><Icon name={item.tone === "success" ? "check" : "x"} /><span>{item.message}</span></div>}</Show>
    </div>
  );
};

export default AdminConsole;
