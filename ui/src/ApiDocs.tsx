import { createMemo, createSignal, For, onCleanup, onMount, Show, type Component } from "solid-js";

import { api } from "./api";
import { docLink, docPages, restPaths } from "./apiRoutes";
import { copyText } from "./clipboard";
import { Icon } from "./icons";
import type { PublicService } from "./types";
import {
  demoEndpoint, demoService, requestSample, responseSample, taskSample, taskInfoSample, restCommand,
  schemaRows, typeMappings, type Schema, type Transport,
} from "./apiDocExamples";

const CodeBlock: Component<{ title: string; code: string; language?: string }> = (props) => {
  const [copyState, setCopyState] = createSignal("");
  let codeElement: HTMLElement | undefined;
  let resetTimer: ReturnType<typeof setTimeout> | undefined;
  onCleanup(() => clearTimeout(resetTimer));
  const copy = async () => {
    clearTimeout(resetTimer);
    try {
      await copyText(props.code);
      setCopyState("已复制");
      resetTimer = setTimeout(() => setCopyState(""), 2000);
    } catch {
      if (codeElement) {
        const range = document.createRange();
        range.selectNodeContents(codeElement);
        const selection = window.getSelection();
        selection?.removeAllRanges();
        selection?.addRange(range);
      }
      setCopyState("已选中代码，请手动复制");
    }
  };
  return <div class="api-code">
    <div class="api-code__bar"><span>{props.title}</span><div><small>{props.language}</small><button type="button" aria-label={`复制${props.title}`} onClick={() => void copy()}><Icon name={copyState() === "已复制" ? "check" : "copy"} size={14} /><span aria-live="polite">{copyState() || "复制"}</span></button></div></div>
    <pre tabIndex={0}><code ref={codeElement}>{props.code}</code></pre>
  </div>;
};

const Fields: Component<{ schema: Schema; transport: Transport; root?: string }> = (props) => (
  <div class="api-table-wrap"><table class="api-table api-fields"><caption class="sr-only">接口字段与协议类型</caption><thead><tr><th>字段路径</th><th>{props.transport === "rest" ? "JSON 类型" : "Protobuf 类型"}</th><th>说明</th></tr></thead><tbody>
    <For each={schemaRows(props.schema, props.transport, props.root)} fallback={<tr><td colspan="3">{props.transport === "rest" ? "无参数，发送空对象 {}。" : "无参数，发送空 request message。"}</td></tr>}>{(row) => <tr><td><code style={{ "padding-left": `${Math.min(row.depth, 4) * 12}px` }}>{row.path}</code></td><td><code>{row.type}</code></td><td>{row.detail}</td></tr>}</For>
  </tbody></table></div>
);

const executionFields = [
  ["request_id", "string（UUID）", "string", "与 task_id 共用同一个 UUID。同步调用由平台生成，异步调用由提交者生成。"],
  ["service / revision", "string", "string", "实际执行的服务和版本。"],
  ["status", "string", "PyscriptsExecutionStatus", "REST：SUCCEEDED / FAILED；gRPC：对应枚举值 1 / 2，0 为未指定。"],
  ["error", "string | null", "string", "REST 成功时为 null；gRPC 成功时为空字符串。失败时包含错误摘要。"],
  ["logs[]", "array<object>", "repeated PyscriptsExecutionLog", "每项含 sequence、stream、content、emitted_at（时间字符串）。"],
  ["logs[].stream", "string", "PyscriptsLogStream", "REST：STDOUT / STDERR；gRPC：PYSCRIPTS_LOG_STREAM_STDOUT(1) / STDERR(2)。"],
  ["log_bytes", "integer", "uint64", "捕获的日志字节数。"],
  ["logs_truncated", "boolean", "bool", "日志是否达到上限并被截断。"],
] as const;

const ApiDocs: Component = () => {
  const url = new URL(window.location.href);
  const path = url.pathname.replace(/\/$/, "");
  const isTypes = path === "/api-docs/types";
  const transport: Transport = path.startsWith("/api-docs/grpc") ? "grpc" : "rest";
  const isRest = transport === "rest";
  const isAsync = path.endsWith("/async") || url.hash === "#tasks";
  const activePage = isTypes ? path : "/api-docs/" + transport + (isAsync ? "/async" : "");
  if (isAsync && path !== activePage && !isTypes) {
    window.history.replaceState(null, "", activePage + url.search + url.hash);
  }
  const protocol = isRest ? "REST" : "gRPC";
  const mode = isAsync ? "异步任务" : "同步调用";
  const [services, setServices] = createSignal<PublicService[]>([]);
  const [loading, setLoading] = createSignal(true);
  const [error, setError] = createSignal("");
  const [serviceName, setServiceName] = createSignal(url.searchParams.get("service") ?? "");
  const [endpointId, setEndpointId] = createSignal(url.searchParams.get("endpoint") ?? "");
  const [downloadError, setDownloadError] = createSignal("");
  const [downloading, setDownloading] = createSignal(false);
  const origin = window.location.origin;
  const filtered = createMemo(() => services().map((service) => ({ ...service, endpoints: service.endpoints.filter((endpoint) => endpoint.io_type.includes(transport)) })).filter((service) => service.endpoints.length));
  const service = createMemo(() => filtered().find((item) => item.name === serviceName()) ?? filtered()[0] ?? demoService);
  const endpoint = createMemo(() => service().endpoints.find((item) => item.id === endpointId()) ?? service().endpoints[0] ?? demoEndpoint);
  const requestSchema = createMemo(() => ({ type: "Struct", properties: endpoint().parameters }));
  const responseRoot = createMemo(() => !isRest && endpoint().response_schema.type === "Struct" ? "" : "result");
  const demo = createMemo(() => filtered().length === 0);

  const routes = createMemo(() => restPaths(service().name, endpoint().id, endpoint()));
  const link = (path: string) => demo() ? docLink(path, url.searchParams.get("service") ?? "", url.searchParams.get("endpoint") ?? "")
    : docLink(path, service().name, endpoint().id);
  const selectEndpoint = (name: string, id: string) => {
    setServiceName(name);
    setEndpointId(id);
    setDownloadError("");
    window.history.replaceState(null, "", link(activePage) + window.location.hash);
  };
  const load = async () => {
    setLoading(true); setError("");
    try { setServices(await api.catalog()); }
    catch (reason) { setError(reason instanceof Error ? reason.message : "发生未知错误"); }
    finally { setLoading(false); }
  };
  onMount(async () => {
    document.title = (isTypes ? "数据类型" : protocol + " " + mode) + " · PyScripts API";
    if (!isTypes) await load();
    if (url.hash) document.getElementById(url.hash.slice(1))?.scrollIntoView();
  });

  const downloadProto = async () => {
    setDownloading(true); setDownloadError("");
    try {
      const response = await fetch(`/v1/services/${encodeURIComponent(service().name)}/grpc-contract`);
      if (!response.ok) throw new Error(`契约下载失败（HTTP ${response.status}），请重试。`);
      const contract = await response.json() as { proto_bundle_url: string };
      window.location.assign(contract.proto_bundle_url);
    } catch (reason) { setDownloadError(reason instanceof Error ? reason.message : "下载失败"); }
    finally { setDownloading(false); }
  };

  return <div class="docs-shell">
    <header class="docs-nav"><a class="brand" href="/api-docs/rest"><span class="brand__mark">PS</span><div><strong>pyscripts</strong><span>API reference</span></div></a><a class="button button--outline button--small" href="/">管理员登录</a></header>
    <div class="api-docs-layout">
      <aside class="api-docs-sidebar">
        <span class="eyebrow">开发者文档</span>
        <nav class="api-protocols" aria-label="API 文档">
          <For each={docPages}>{page => <a href={link(page.path)} aria-current={page.path === activePage ? "page" : undefined}>
            {page.title}<span>{page.detail}</span>
          </a>}</For>
        </nav>
        <nav class="api-toc" aria-label="页内导航">
          <Show when={isTypes} fallback={<>
            <a href="#overview">接入与鉴权</a>
            <a href="#endpoints">{isAsync ? "注册任务" : "请求参数"}</a>
            <Show when={!isAsync}><a href="#result">返回结构</a></Show>
            <Show when={isAsync}>
              <a href="#status">查询状态</a><a href="#result">获取结果</a><a href="#tasks">完整调用示例</a>
            </Show>
            <a href="#errors">错误与执行状态</a>
          </>}>
            <a href="#types">完整类型映射</a><a href="#formats">值格式与边界</a>
          </Show>
        </nav>
        <p class="api-sidebar-note">{isTypes ? "查看同一数据类型在不同协议中的表示和编码规则。" : <>文档随活动版本更新。<br />示例值请替换为业务数据。</>}</p>
      </aside>
      <main class="api-docs-content">
        <Show when={isTypes} fallback={<>
        <section id="overview" class="api-section api-intro">
          <span class="eyebrow">API / {protocol}</span>
          <h1>{protocol} {mode}</h1>
          <p class="api-lead">{isAsync
            ? "先保存任务 UUID。注册成功后，使用同一个 API Token 查询进度并获取结果。请求中断后可凭原 ID 恢复查询。"
            : "一次请求直接返回业务结果、执行状态和日志。同步调用由网关生成 ID，重复调用可能再次执行。需要断线恢复时，请使用异步任务。"}</p>
          <div class="api-guide-links">
            <a href={link("/api-docs/" + transport + (isAsync ? "" : "/async"))}>查看 {protocol} {isAsync ? "同步调用" : "异步任务"} →</a>
            <Show when={isRest}><a href="/v1/openapi.json" download="pyscripts-rest.openapi.json">下载 REST OpenAPI</a></Show>
          </div>
          <div class="api-overview-grid"><div><span>鉴权</span><code>{isRest ? "Authorization: Bearer <API_TOKEN>" : "authorization: Bearer <API_TOKEN>"}</code><p>{isRest ? "放在 HTTP 请求头中。" : "放在每次调用的 metadata 中。"}由管理员在控制台创建 API Token；登录 Cookie 不能替代 Token。</p></div><div><span>{isRest ? "HTTP Base URL" : "gRPC 连接地址"}</span><code>{isRest ? origin : "host:port"}</code><p>{isRest ? isAsync ? "PUT 注册，GET 查询和取结果。示例使用已保存的 TASK_ID。" : "使用 POST 发送 JSON 对象。" : "本地默认 50051；K8s 内网通常 30551；TLS 入口通常 443。向管理员确认实际地址。"} 不可信网络使用 {isRest ? "HTTPS" : "TLS"}。</p></div></div>
        </section>

        <section id="endpoints" class="api-section">
          <div class="api-section-title"><span class="api-step">01</span><div><h2>{isAsync ? "注册任务" : "请求与返回结构"}</h2><p>选择已上线接口，查看它的字段和示例。</p></div></div>
          <Show when={error()}><div class="banner banner--danger"><strong>无法加载接口目录</strong><span>{error()}</span><button type="button" onClick={() => void load()}>重试</button></div></Show>
          <Show when={loading()}><p class="api-notice" role="status">正在读取活动接口…</p></Show>
          <Show when={!loading() && demo()}><p class="api-notice">{error() ? "目录暂不可用，下面展示 add 演示接口。" : `当前没有已上线的 ${transport.toUpperCase()} 接口，下面展示 add 演示接口。`}演示地址不可直接调用；发布对应协议的接口后会自动显示真实示例。</p></Show>
          <Show when={!loading() && !demo() && ((serviceName() && serviceName() !== service().name) || (endpointId() && endpointId() !== endpoint().id))}>
            <p class="api-notice">当前协议下未找到链接指定的接口。下方已切换到可用接口，调用前请核对名称。</p>
          </Show>
          <div class="api-selectors">
            <label class="field"><span>服务</span>
              <select aria-label="服务" disabled={demo()} onChange={event => selectEndpoint(event.currentTarget.value, "")}>
                <For each={demo() ? [demoService] : filtered()}>{item =>
                  <option value={item.name} selected={item.name === service().name}>{item.name}</option>
                }</For>
              </select>
            </label>
            <label class="field"><span>接口</span>
              <select aria-label="接口" disabled={demo()} onChange={event => selectEndpoint(service().name, event.currentTarget.value)}>
                <For each={service().endpoints}>{item =>
                  <option value={item.id} selected={item.id === endpoint().id}>{item.id}</option>
                }</For>
              </select>
            </label>
          </div>
          <div class="api-endpoint-line">
            <span class={isRest ? "method method--post" : "method method--grpc"}>{isRest ? isAsync ? "PUT" : "POST" : "RPC"}</span>
            <code>{isRest ? isAsync ? routes().submit : routes().sync
              : isAsync ? endpoint().grpc_submit_method : "/" + endpoint().grpc_service + "/" + endpoint().grpc_method}</code>
          </div>
          <div class="api-timeout">
            <span>调用超时</span>
            <Show when={endpoint().timeout_seconds} fallback={<span>{demo() ? "以已发布接口为准" : "暂未提供"}</span>}>
              {seconds => <><strong>{seconds()} 秒</strong><span>{endpoint().timeout_source === "hook" ? "@hook 设置" : "全局默认"}</span></>}
            </Show>
          </div>
          <p class="api-caption">{demo() ? "演示接口" : `当前版本 ${service().revision}`} · {endpoint().task_type === "io" ? "IO 任务" : "计算任务"}</p>
          <Show when={!isRest && !isAsync}><button class="button button--outline button--small" type="button" disabled={demo() || downloading()} onClick={() => void downloadProto()}><Icon name="download" size={14} />{downloading() ? "正在获取契约…" : "下载当前服务 Proto"}</button><Show when={downloadError()}><p class="form-error" role="alert">{downloadError()}</p></Show></Show>
          <Show when={isAsync}>
            <Show when={isRest} fallback={<>
              <Show when={service().task_proto_bundle_url}><a class="button button--outline button--small" href={service().task_proto_bundle_url!}>下载任务 Proto 包</a></Show>
              <p class="api-copy">使用与同步 RPC 相同的请求类型，在 metadata 中传入唯一的 <code>pyscripts-task-id</code>。重试时使用同一 RPC 和相同的 Protobuf 字节。</p>
            </>}>
              <p class="api-copy">将已保存的 UUID 填到路径中。PUT 和 POST 共用下面的 JSON。若函数声明了 task_id、service 或 params，这些字段仍然是普通业务参数。</p>
            </Show>
          </Show>
          <h3>请求参数</h3><Fields schema={requestSchema()} transport={transport} />
          <p class="api-copy">{isRest ? "字段名对应函数参数，不要额外包裹 params。所有声明字段必填；无参数时发送 {}。" : "函数参数对应 request message 字段。请显式填写业务必需字段；未设置的标量会取 0、false 或空字符串，列表取空列表。"}</p>
          <CodeBlock title={isRest ? "请求 JSON" : "请求 message · ProtoJSON 展示"} language="json" code={JSON.stringify(requestSample(endpoint(), transport), null, 2)} />
          <Show when={!isRest}><p class="api-caption">ProtoJSON 用于展示和 ParseDict 构造 message；网络传输为 Protobuf 二进制。64 位整数在 ProtoJSON 中显示为字符串，Python message 字段仍为 int。字段编号以下载的 Proto 为准。</p></Show>
          <Show when={isRest}>
            <CodeBlock title={isAsync ? "注册请求" : "同步请求"} language="bash" code={restCommand(service(), endpoint(), origin, isAsync ? "submit" : "sync")} />
          </Show>
          <Show when={!isRest && !isAsync}>
            <CodeBlock title="同步 RPC" language="python" code={`# stub 和 request 由当前服务 Proto 生成
response = stub.${endpoint().grpc_method}(
    request, metadata=(("authorization", "Bearer " + token),),
    timeout=${(endpoint().timeout_seconds ?? 55) + 5},
)
print(response.execution)`} />
          </Show>
          <Show when={isAsync}>
            <h3>注册响应 · TaskInfo</h3>
            <p class="api-copy">首次提交等待 Ray 确认接收。{isRest ? "首次返回 201 和指向状态接口的 Location，幂等补交返回 200。" : "首次提交和幂等补交都返回 TaskInfo。"} 注册成功后按 retry_after_ms 轮询。</p>
            <CodeBlock title="注册成功示例" language="json" code={JSON.stringify(taskInfoSample(service(), endpoint(), transport, false), null, 2)} />
          </Show>
        </section>
        <Show when={isAsync}>
          <section id="status" class="api-section">
            <div class="api-section-title"><span class="api-step">02</span><div><h2>查询状态</h2><p>所有服务共用查询入口。查询只读取任务元数据。</p></div></div>
            <div class="api-endpoint-line"><span class="method method--grpc">{isRest ? "GET" : "RPC"}</span>
              <code>{isRest ? routes().status : service().grpc_status_method ?? "/pyscripts.tasks.v1.TaskService/GetTaskStatus"}</code></div>
            <Show when={isRest} fallback={<CodeBlock title="查询任务" language="python" code={'ref = tasks_pb2.TaskRef(task_id=task_id)\ninfo = control.GetTaskStatus(ref, metadata=auth, timeout=10)'} />}>
              <CodeBlock title="查询任务" language="bash" code={restCommand(service(), endpoint(), origin, "status")} />
            </Show>
            <p class="api-copy">ACCEPTED 表示正在等待资源，RUNNING 表示已进入执行阶段。SUCCEEDED、FAILED、TIMED_OUT 和 CANCELLED 都是终态。完成后检查 available_formats，失败时也可能有日志可读。</p>
            <CodeBlock title="完成状态示例 · TaskInfo" language="json" code={JSON.stringify(taskInfoSample(service(), endpoint(), transport, true), null, 2)} />
          </section>
        </Show>
        <section id="result" class="api-section">
          <Show when={isAsync}>
            <div class="api-section-title"><span class="api-step">03</span><div><h2>获取结果</h2><p>按注册时的版本读取，可在过期前重复获取。返回结构与该版本的同步调用一致。</p></div></div>
            <div class="api-endpoint-line"><span class="method method--grpc">{isRest ? "GET" : "RPC"}</span>
              <code>{isRest ? routes().result : endpoint().grpc_result_method}</code></div>
            <Show when={isRest} fallback={<CodeBlock title="读取结果" language="python" code={`response = jobs.${endpoint().grpc_result_method?.split("/").pop()}(ref, metadata=auth, timeout=10)`} />}>
              <p class="api-copy">TaskInfo 中的 status_url 和 result_url 均为相对路径。仅在 available_formats 包含 REST 时读取 result_url。服务名和接口必须匹配原任务。尚未完成时返回 202，可按 Retry-After 稍后重试。</p>
              <CodeBlock title="读取结果" language="bash" code={restCommand(service(), endpoint(), origin, "result")} />
            </Show>
          </Show>
          <h3>返回结构</h3><Fields schema={endpoint().response_schema} transport={transport} root={responseRoot()} />
          <p class="api-copy">{isRest ? "业务返回值始终位于 result；执行状态和日志位于响应顶层。HTTP 200 仍需检查 status。" : endpoint().response_schema.type === "Struct" ? "结构化返回值的字段直接放在 response 顶层；execution 是平台保留的执行信息字段。" : "标量和列表返回值放在 response.result；执行信息放在 response.execution。"}</p>
          <CodeBlock title={isRest ? "成功响应示例" : "成功 response · ProtoJSON 展示"} language="json" code={JSON.stringify(responseSample(service(), endpoint(), transport), null, 2)} />
          <p class="api-caption">仅展示返回结构；示例值不是对当前接口的真实调用结果。{!isRest && " ProtoJSON 工具默认可能省略零值、空值字段。"}</p>
          <p class="api-copy">标准输出和错误输出默认合计上限 64 KiB，超限时 logs_truncated 为 true。{isRest ? "错误详情见 error_detail（兼容旧响应模式时省略）。" : "错误详情附在 execution.logs 的最后一条 STDERR 中。"}错误详情另限 16 KiB。管理端只保留调用元数据和错误摘要。</p>
          <details class="api-details"><summary>{isRest ? "响应执行信息字段" : "execution message 字段"}</summary><div class="api-table-wrap"><table class="api-table"><thead><tr><th>字段</th><th>类型</th><th>含义</th></tr></thead><tbody><For each={executionFields}>{(row) => <tr><td><code>{row[0]}</code></td><td>{row[isRest ? 1 : 2]}</td><td>{row[3]}</td></tr>}</For><Show when={!isRest}><tr><td><code>endpoint</code></td><td>string</td><td>实际执行的接口 ID。</td></tr></Show></tbody></table></div></details>
        </section>

        <Show when={isAsync}>
        <section id="tasks" class="api-section">
          <div class="api-section-title"><span class="api-step">04</span><div><h2>完整调用示例</h2><p>先保存业务单号对应的 UUID。断线后先查询原 ID，未找到时用原协议和原参数补交。</p></div></div>
          <CodeBlock title="注册、轮询并读取结果" language="python" code={taskSample(service(), endpoint(), transport, origin)} />
          <p class="api-copy">网关将参数直接传给 Ray，重启后不会自动重跑。异步任务需要私有 S3。结果默认保留 24 小时，状态和去重记录保留 7 天。请以状态响应的到期时间为准。</p>
          <Show when={isRest}>
            <details class="api-details"><summary>旧版 REST 客户端兼容路径</summary>
              <p class="api-copy">旧版 <code>PUT /v1/tasks/{"{task_id}"}</code> 仍使用 service、endpoint、params 包装。<code>GET /v1/tasks/{"{task_id}"}/result</code> 保留原始结果。新旧注册入口共享去重记录，同一 Token 使用相同 ID、目标和参数只派发一次。</p>
            </details>
          </Show>
        </section>
        </Show>

        <section id="errors" class="api-section">
          <div class="api-section-title"><span class="api-step">{isAsync ? "05" : "02"}</span><div><h2>错误与执行状态</h2><p>先检查协议层错误，再检查业务执行状态。</p></div></div>
          <Show when={isAsync} fallback={<>
          <p class="api-copy">服务端按接口的 <code>@hook(time_out=…)</code> 设置执行超时，未设置时使用全局默认值。超时会返回 <code>{isRest ? "HTTP 504" : "DEADLINE_EXCEEDED"}</code>。客户端的等待时间单独设置，请为网络传输预留时间。</p>
          <Show when={isRest} fallback={<><p class="api-copy">连接、鉴权和调度错误通过 <code>grpc.RpcError</code> 返回。业务函数失败也可能返回正常 response，此时 <code>execution.status = PYSCRIPTS_EXECUTION_STATUS_FAILED</code>（2），查看 <code>execution.error</code> 和 <code>execution.logs</code>。只有状态为 SUCCEEDED（1）时才能使用业务结果。</p><CodeBlock title="捕获 gRPC 协议错误" language="python" code={`# 在客户端调用处捕获协议错误（需已创建 stub、request 并导入 grpc、os）\ntry:\n    response = stub.${endpoint().grpc_method}(\n        request,\n        metadata=(("authorization", "Bearer " + os.environ["PYSCRIPTS_API_TOKEN"]),),\n        timeout=${endpoint().timeout_seconds != null ? `${endpoint().timeout_seconds} + 5,  # 示例中额外预留 5 秒` : "60,  # 示例值，按实际接口调整"}\n    )\nexcept grpc.RpcError as error:\n    print(error.code(), error.details())\n    raise`} /></>}>
            <div class="api-table-wrap"><table class="api-table"><thead><tr><th>HTTP 状态</th><th>含义</th></tr></thead><tbody><For each={[["401", "API Token 缺失、错误或已撤销。"], ["404", "服务未运行、没有活动版本，或 REST 接口不存在。"], ["422", "参数类型、必填字段、范围或编码错误；detail[].loc 标识具体字段。"], ["502", "脚本执行链路发生异常。"], ["503", "运行环境暂时没有可用容量。"], ["504", "服务端执行超时。"], ["200 + FAILED", "业务函数失败或返回值不符合契约；result 为 null，查看错误摘要。"]]}>{(row) => <tr><td><code>{row[0]}</code></td><td>{row[1]}</td></tr>}</For></tbody></table></div>
            <CodeBlock title="参数错误响应示例 · HTTP 422" language="json" code={JSON.stringify({ detail: [{ type: "contract_validation", loc: ["body", "items", 0, "quantity"], msg: "field is required" }] }, null, 2)} />
          </Show>
          </>}>
            <p class="api-copy">等待资源与执行分别计时。执行阶段采用接口设置或全局超时。发生断线或客户端超时后，先用原 ID 查询。遇到 OUTCOME_UNKNOWN 或 RESULT_STORAGE_FAILED 时核对下游结果，停止自动补交。</p>
            <div class="api-table-wrap"><table class="api-table"><thead><tr><th>{isRest ? "HTTP" : "gRPC"}</th><th>处理方式</th></tr></thead><tbody>
              <For each={[
                ["202", "FAILED_PRECONDITION", "RESULT_NOT_READY 表示任务尚未完成，稍后再取结果。"],
                ["401", "UNAUTHENTICATED", "检查 API Token 是否有效。"],
                ["404", "NOT_FOUND", "检查 ID、原 Token、服务及接口。新任务注册时还需确认接口已启用。"],
                ["409", "ALREADY_EXISTS", "TASK_ID_CONFLICT 表示同一 ID 的目标、参数或提交协议发生了变化。"],
                ["410", "FAILED_PRECONDITION", "结果过期或任务已删除，停止重试。"],
                ["422", "INVALID_ARGUMENT", "检查 UUID 和业务参数。校验失败不占用 ID。"],
                ["409", "FAILED_PRECONDITION", "NO_RESULT 或 RESULT_FORMAT_MISMATCH 表示没有可用的对应格式，请检查 available_formats。"],
                ["413 / 429", "RESOURCE_EXHAUSTED", "检查请求大小和并发限额。"],
                ["503", "UNAVAILABLE", "检查 Ray 和存储状态，先查询原 ID。"],
              ]}>{row => <tr><td><code>{row[isRest ? 0 : 1]}</code></td><td>{row[2]}</td></tr>}</For>
            </tbody></table></div>
          </Show>
        </section>
        </>}>
          <section class="api-section api-intro">
            <span class="eyebrow">TYPE REFERENCE / 类型参考</span>
            <h1>完整数据类型映射</h1>
            <p class="api-lead">查看 Hook 数据类型在 gRPC 和 REST JSON 中的表示方式。映射适用于请求参数和返回值，也适用于数组元素及嵌套结构中的字段。</p>
          </section>
          <section id="types" class="api-section">
            <div class="api-section-title"><span class="api-step">01</span><div><h2>Hook → gRPC → JSON</h2><p>包含所有基础类型、整数别名、列表和结构体。gRPC 列展示 Protobuf 字段类型，JSON 列展示 REST 请求与响应的值格式。</p></div></div>
            <div class="api-table-wrap"><table class="api-table api-type-table api-type-reference"><caption class="sr-only">Hook、gRPC Protobuf 和 REST JSON 的完整类型映射</caption><thead><tr><th>Hook 类型</th><th>gRPC / Protobuf</th><th>REST JSON</th><th>规则与范围</th></tr></thead><tbody><For each={typeMappings}>{(row) => <tr><td><code>{row[0]}</code></td><td><code>{row[3]}</code></td><td><code>{row[2]}</code></td><td>{row[4]}</td></tr>}</For></tbody></table></div>
          </section>
          <section id="formats" class="api-section">
            <div class="api-section-title"><span class="api-step">02</span><div><h2>值格式与边界</h2><p>相同业务数据在 REST JSON 和 Protobuf 中采用各自的编码形式。</p></div></div>
            <div class="api-notice"><strong>整数与浮点数</strong><p>REST 的 integer 表示 JSON number 中的整数，不能使用 "123"、1.0 或 true 代替。JavaScript 对超出 ±(2⁵³−1) 的整数不能保证精确表示；完整 64 位整数可使用 Python 客户端。</p><p>gRPC 原生 message 的 64 位整数字段在 Python 中为 int；ProtoJSON 使用十进制字符串表示这些字段。REST 浮点数必须有限，不接受 NaN 或 Infinity。</p></div>
            <div class="api-notice"><strong>日期、时间与二进制</strong><p>Date 使用年月日对象；Datetime 使用 Unix 毫秒整数；DatetimeTz 使用 timestamp 和 offset_minutes。时间精度为毫秒，不足一毫秒的部分向零截断。</p><p>Bytes 和 ArrowTable 在 REST JSON 中使用标准 Base64 字符串，在 gRPC 中使用 bytes。Arrow 表内容为 IPC stream，空表也需要包含有效 Schema。</p></div>
            <div class="api-notice"><strong>列表与结构体</strong><p>list[T] 的元素和 TypedDict 的字段递归遵循以上映射。REST 结构体所有声明字段必填，拒绝额外字段和 null；gRPC 未设置的标量会取默认值。</p><p>目前支持显式 Hook 基础类型、list[T] 和 TypedDict，不支持 Optional、Union、任意 dict、dataclass 或 Pydantic 模型注解。gRPC 的嵌套列表需要通过 message 包装。</p></div>
          <details class="api-details"><summary>二进制与 Arrow 表：Python 编解码示例</summary><CodeBlock title="二进制和 Arrow IPC 转换" language="python" code={`# python -m pip install pyarrow\nimport base64\nimport pyarrow as pa\n\n# 二进制：JSON 使用 Base64；gRPC bytes 字段直接使用 raw\nraw = b"\\x00\\xff"\njson_bytes = base64.b64encode(raw).decode("ascii")\nassert base64.b64decode(json_bytes, validate=True) == raw\n\n# Arrow 表：两种协议都使用 IPC stream\ntable = pa.table({"value": [1, None, 3]})\nsink = pa.BufferOutputStream()\nwith pa.ipc.new_stream(sink, table.schema) as writer:\n    writer.write_table(table)\nipc_bytes = sink.getvalue().to_pybytes()  # gRPC bytes 字段\njson_table = base64.b64encode(ipc_bytes).decode("ascii")  # REST / ProtoJSON\n\nwith pa.ipc.open_stream(pa.BufferReader(base64.b64decode(json_table))) as reader:\n    restored_table = reader.read_all()`} /></details>
          </section>
        </Show>
        <footer class="api-docs-footer">pyscripts API reference <a href={link("/api-docs/" + (isRest ? "grpc" : "rest") + (isAsync ? "/async" : ""))}>查看 {isRest ? "gRPC" : "REST"} {mode} →</a></footer>
      </main>
    </div>
  </div>;
};

export default ApiDocs;
