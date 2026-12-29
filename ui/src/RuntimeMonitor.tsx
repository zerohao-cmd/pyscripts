import {
  createMemo, createSignal, For, Index, onCleanup, onMount, Show, type Component,
} from "solid-js";
import { api } from "./api";
import { Icon } from "./icons";
import { InvocationId } from "./InvocationId";
import type {
  LiveCall, RuntimeEndpoint, RuntimeSnapshot, RuntimeVersion,
} from "./types";

function clock(value: string) {
  return new Date(value).toLocaleTimeString("zh-CN", { hour12: false });
}

function duration(seconds: number) {
  if (seconds < 60) return `${seconds.toFixed(1)} 秒`;
  return `${Math.floor(seconds / 60)} 分 ${Math.floor(seconds % 60)} 秒`;
}

const config = (v: RuntimeVersion) => v.config_version == null
  ? (v.config_version_id ? "未知" : "无配置") : "V" + v.config_version;
const versionName = (v: RuntimeVersion) =>
  [v.revision.slice(0, 12), config(v), v.runtime_profile].join(" · ");
const states = {
  CURRENT: "当前版本", DRAINING: "排空中", DRAINED: "已排空",
  UNKNOWN: "待确认", STOPPED: "已停止",
};
const transports = { REST: "REST", GRPC: "gRPC", SERVICE: "跨服务", LEGACY: "未知" };

// Schedule after completion so even slow reads never overlap. Only mounted,
// visible views issue requests. Keep a failed refresh visibly distinct from zero.
function createMonitor<T extends RuntimeSnapshot>(
  read: (signal: AbortSignal) => Promise<T>, interval = 5000,
) {
  const [data, setData] = createSignal<T>();
  const [error, setError] = createSignal(false);
  const [busy, setBusy] = createSignal(false);
  let timer: number | undefined;
  let active: AbortController | undefined;
  const refresh = async () => {
    if (active || document.hidden) return;
    window.clearTimeout(timer);
    active = new AbortController();
    const { signal } = active;
    setBusy(true);
    try {
      const result = await read(signal);
      if (signal.aborted) return;
      setData(() => result);
      setError(false);
    } catch {
      if (!signal.aborted) setError(true);
    } finally {
      if (!signal.aborted) {
        active = undefined;
        setBusy(false);
        timer = window.setTimeout(refresh, interval);
      }
    }
  };
  const pause = () => {
    window.clearTimeout(timer);
    active?.abort();
    active = undefined;
    setBusy(false);
  };
  const visibility = () => document.hidden ? pause() : void refresh();
  onMount(() => {
    document.addEventListener("visibilitychange", visibility);
    void refresh();
  });
  onCleanup(() => {
    document.removeEventListener("visibilitychange", visibility);
    pause();
  });
  const Header: Component<{ title: string }> = props => <>
    <header class="monitor-heading">
      <h3>{props.title}</h3>
      <div>
        <span>{data() ? clock(data()!.sampled_at) : error() ? "暂无快照" : "正在读取…"} · {interval / 1000} 秒刷新</span>
        <button class="icon-button icon-button--small" disabled={busy()} aria-label="刷新运行状态"
          onClick={() => void refresh()}><Icon name="refresh" size={15} /></button>
      </div>
    </header>
    <Show when={error()} fallback={
      <Show when={data()?.router_available === false}>
        <p role="status" class="monitor-warning">Ray Router 暂不可用。仅统计入口调用，跨服务引用和排空状态可能不完整。</p>
      </Show>
    }>
      <p role="status" class="monitor-warning">刷新失败。{data() && "下方保留上次快照。"}稍后将自动重试。</p>
    </Show>
  </>;
  return { data, Header };
}

export const RuntimeOverviewBar: Component<{ onPending: () => void; onSelect: (id: string) => void }> = props => {
  const monitor = createMonitor(api.runtimeOverview);
  const totals = createMemo(() => {
    const services = monitor.data()?.services ?? [];
    return {
      queued: services.reduce((n, s) => n + s.queued, 0),
      running: services.reduce((n, s) => n + s.running, 0),
      queueTime: Math.max(0, ...services.map(s => s.longest_queue_seconds)),
      runtime: Math.max(0, ...services.map(s => s.longest_seconds)),
      incoming: services.reduce((n, s) => n + s.incoming, 0),
      cross: services.reduce((n, s) => n + (s.cross_service ?? 0), 0),
      draining: services.reduce((n, s) => n + s.draining_versions, 0),
      busy: services.filter(s => s.active_versions > 0),
      visible: services.filter(s => s.active_versions > 0 || s.pinned_roots || s.draining_versions),
    };
  });
  return <section class="panel monitor monitor-overview">
    <monitor.Header title="平台运行状态" />
    <Show when={monitor.data()}>{data => <>
      <dl class="monitor-metrics">
        <div><dt>有在途调用的服务</dt><dd>{totals().busy.length}</dd></div>
        <div><dt>入口调用</dt><dd>{totals().incoming}</dd></div>
        <div><dt>跨服务调用</dt><dd>{data().router_available ? totals().cross : "—"}</dd></div>
        <div><dt>排空中的版本组合</dt><dd>{data().router_available ? totals().draining : "—"}</dd></div>
        <div><dt>等待执行</dt><dd>{totals().queued}</dd></div>
        <div><dt>入口执行中</dt><dd>{totals().running}</dd></div>
        <div><dt>最长等待</dt><dd>{totals().queued ? duration(totals().queueTime) : "—"}</dd></div>
        <div><dt>最长执行</dt><dd>{totals().runtime ? duration(totals().runtime) : "—"}</dd></div>
      </dl>
      <div class="task-health">
        <button class="text-button" classList={{"monitor-warning": data().needs_reconciliation > 0}}
          onClick={props.onPending}>待核查任务 {data().needs_reconciliation} <Icon name="chevron" size={13}/></button>
        <Show when={data().dispatcher}>{d => <>
          <span classList={{"monitor-warning": !d().healthy}}>调度器 {d().healthy ? "正常" : "异常"}</span>
          <Show when={!d().storage_enabled}><span class="monitor-warning">异步结果存储不可用</span></Show>
          <Show when={!d().submission_enabled}><span>已暂停注册</span></Show>
          <span>最近派发 {d().last_dispatch_at ? clock(d().last_dispatch_at!) : "—"}</span>
          <span>在途核查 {d().last_success.recover ? clock(d().last_success.recover) : "—"}</span>
          <span classList={{"monitor-warning": !d().cleanup_healthy}}>数据清理 {d().cleanup_healthy ? (d().last_success.cleanup ? clock(d().last_success.cleanup) : "—") : "异常"}</span>
          <Show when={Object.values(d().failures).some(Boolean)}>
            <span class="monitor-warning">连续失败 · 核查 {d().failures.recover} · 数据库 {d().failures.cleanup} · 对象存储 {d().failures.objects}</span>
          </Show>
        </>}</Show>
      </div>
      <div class="monitor-links">
        <For each={totals().visible}>{s =>
          <button onClick={() => props.onSelect(s.service_id)}>
            <strong>{s.service}</strong> 入口 {s.incoming} · 跨服务 {s.cross_service ?? "—"}
            {s.draining_versions > 0 && <span>排空中 {s.draining_versions}</span>}
            <Icon name="chevron" size={13} />
          </button>
        }</For>
      </div>
    </>}</Show>
  </section>;
};

type Selection = { version: RuntimeVersion; endpoint: RuntimeEndpoint };

const CallDetails: Component<{ serviceId: string; selection: Selection; onClose: () => void }> = props => {
  const [calls, setCalls] = createSignal<LiveCall[]>([]);
  const [busy, setBusy] = createSignal(false);
  const [failed, setFailed] = createSignal(false);
  const [offset, setOffset] = createSignal(0);
  const size = 20;
  const { version, endpoint } = props.selection;
  const controller = new AbortController();
  onCleanup(() => controller.abort());
  const load = async (start: number) => {
    setBusy(true);
    setFailed(false);
    try {
      setCalls(await api.liveCalls(props.serviceId, version, endpoint, start, size + 1, controller.signal));
      setOffset(start);
    } catch {
      setFailed(true);
    } finally {
      setBusy(false);
    }
  };
  onMount(() => void load(0));
  return <section class="monitor-calls">
    <header class="monitor-heading">
      <h4>{endpoint.endpoint_id} · {transports[endpoint.transport]}</h4>
      <div>
        <button class="text-button" disabled={busy()} onClick={() => void load(0)}>重新查询</button>
        <button class="icon-button icon-button--small" onClick={props.onClose} aria-label="关闭在途调用"><Icon name="x" size={14} /></button>
      </div>
    </header>
    <p>{versionName(version)} · 按查询时刻显示</p>
    <Show when={!busy()} fallback={<p>读取中…</p>}>
      <Show when={!failed()} fallback={<p role="alert">在途调用查询失败，请重试。</p>}>
        <For each={calls().slice(0, size)} fallback={<p>当前页没有在途调用，调用可能已经结束。</p>}>{call =>
          <div class="monitor-call">
            <span>调用 ID <InvocationId id={call.id} /></span>
            <time datetime={call.started_at}>{new Date(call.started_at).toLocaleString("zh-CN")} {call.status === "ACCEPTED" ? "登记" : "开始"}</time>
            <Show when={call.root_id !== call.id}><span>入口 ID <InvocationId id={call.root_id} /></span></Show>
          </div>
        }</For>
      </Show>
    </Show>
    <Show when={offset() > 0 || calls().length > size}>
      <nav class="version-pagination" aria-label="在途调用分页">
        <button class="text-button" disabled={busy() || offset() === 0} onClick={() => void load(offset() - size)}>上一页</button>
        <button class="text-button" disabled={busy() || calls().length <= size} onClick={() => void load(offset() + size)}>下一页</button>
      </nav>
    </Show>
  </section>;
};

export const ServiceMonitor: Component<{ serviceId: string }> = props => {
  const monitor = createMonitor(signal => api.serviceRuntime(props.serviceId, signal));
  const [selection, setSelection] = createSignal<Selection>();
  const activity = createMemo(() => monitor.data()?.versions.flatMap(version =>
    version.endpoints.map(endpoint => ({ version, endpoint }))) ?? []);
  return <section class="monitor monitor-service">
    <monitor.Header title="服务运行状态" />
    <Show when={monitor.data()}>{data => <>
      <dl class="monitor-metrics">
        <div><dt>入口调用</dt><dd>{data().summary.incoming}</dd></div>
        <div><dt>跨服务调用</dt><dd>{data().summary.cross_service ?? "—"}</dd></div>
        <div><dt>在途版本组合</dt><dd>{data().summary.active_versions}</dd></div>
        <div><dt>最长执行时间</dt><dd>{data().summary.longest_seconds ? duration(data().summary.longest_seconds) : "—"}</dd></div>
      </dl>
      <p>入口等待 {data().summary.queued} 条，最长等待 {duration(data().summary.longest_queue_seconds)}。正在执行 {data().summary.running} 条。跨服务调用按被调用方统计，同一服务内的调用不重复计算。</p>
      <h4>版本分布</h4>
      <div class="monitor-list">
        <div class="monitor-version monitor-columns"><span>代码版本</span><span>Config</span><span>运行环境</span><span>入口</span><span>跨服务</span><span>引用链</span><span>最长耗时</span><span>状态</span></div>
        <Index each={data().versions} fallback={<p>暂无已发布版本。</p>}>{v =>
          <div class="monitor-version">
            <code data-label="代码版本" title={v().revision}>{v().revision.slice(0, 12)}</code>
            <span data-label="Config" title={v().config_version_id ?? ""}>{config(v())}</span>
            <code data-label="运行环境">{v().runtime_profile}</code>
            <span data-label="入口">{v().incoming}</span>
            <span data-label="跨服务">{v().cross_service ?? "—"}</span>
            <span data-label="引用链">{v().pinned_roots ?? "—"}</span>
            <span data-label="最长耗时">{v().longest_seconds ? duration(v().longest_seconds) : "—"}</span>
            <strong class="monitor-state" data-state={v().state}>{states[v().state]}</strong>
          </div>
        }</Index>
      </div>
      <p>显示当前、上一发布及仍被使用的版本组合。引用链是仍可复用此版本的上游请求数。旧版本的在途调用和引用链均为零时显示已排空。</p>
      <h4>在途 Endpoint</h4>
      <div class="monitor-list">
        <div class="monitor-endpoint monitor-columns"><span>Endpoint / 版本</span><span>调用方式</span><span>最长耗时</span><span>接口超时</span><span>在途</span></div>
        <Index each={activity()} fallback={<p>{data().router_available ? "暂无在途调用。" : "暂无在途入口调用。"}</p>}>{item =>
          <button class="monitor-endpoint" onClick={() => setSelection(item())}>
            <span><code>{item().endpoint.endpoint_id}</code><small>{versionName(item().version)}</small><small>等待 {item().endpoint.queued} · 执行 {item().endpoint.running}</small></span>
            <span>{transports[item().endpoint.transport]}</span>
            <span data-label="最长耗时" classList={{"monitor-warning": item().endpoint.longest_seconds > item().endpoint.timeout_seconds}}>
              {item().endpoint.running ? duration(item().endpoint.longest_seconds) : "—"}
            </span>
            <span data-label="接口超时">{item().endpoint.timeout_seconds} 秒</span>
            <strong>{item().endpoint.count} <Icon name="chevron" size={13} /></strong>
          </button>
        }</Index>
      </div>
      <Show when={activity().some(i => i.endpoint.longest_seconds > i.endpoint.timeout_seconds)}>
        <p class="monitor-warning">有记录超过接口超时，可能仍在清理或未及时更新。请核对调用 ID。</p>
      </Show>
      <Show when={selection()} keyed>{item =>
        <CallDetails serviceId={props.serviceId} selection={item} onClose={() => setSelection(undefined)} />
      }</Show>
    </>}</Show>
  </section>;
};

export const ActorPools: Component = () => {
  const monitor = createMonitor(api.runtimeOverview, 15000);
  return <section class="monitor monitor-pools">
    <monitor.Header title="共享 IO Actor 池" />
    <Show when={monitor.data()}>{data =>
      <Show when={data().router_available}>
        <p>复用每 {data().pool_interval_seconds} 秒的空闲检查。Actor 可加载多个服务的代码，已缓存的代码不计入在途调用。</p>
        <Show when={data().pools.length} fallback={<p>暂无采样。首次使用环境后，等待下一次空闲检查。</p>}>
          <div class="monitor-list">
            <div class="monitor-pool monitor-columns">
              <span>运行环境 / 采样时间</span><span>总数</span><span>HOT</span><span>WARM</span>
              <span>创建中</span><span>排空中</span><span>IO 并发</span><span>使用率</span>
            </div>
            <Index each={data().pools}>{pool => {
              const stale = () => Date.parse(data().sampled_at) - Date.parse(pool().sampled_at) > data().pool_interval_seconds * 2500;
              return <details>
                <summary class="monitor-pool">
                  <span><code>{pool().runtime_profile}</code><small>{clock(pool().sampled_at)} · {pool().worker_pool}
                    {stale() && <b class="monitor-warning"> · 采样过期</b>}</small></span>
                  <span data-label="总数">{pool().total_actors}</span>
                  <span data-label="HOT">{pool().hot_actors}</span>
                  <span data-label="WARM">{pool().warm_actors}</span>
                  <span data-label="创建中">{pool().creating_actors}</span>
                  <span data-label="排空中">{pool().draining_actors}</span>
                  <span data-label="IO 并发">{pool().active_io} / {pool().max_io_capacity}</span>
                  <strong data-label="使用率">{pool().max_io_capacity ? Math.round(pool().active_io * 100 / pool().max_io_capacity) + "%" : "—"} <Icon name="chevron" size={13} /></strong>
                </summary>
                <div class="monitor-loaded">
                  <For each={pool().loaded} fallback="没有已加载的代码。">{code =>
                    <span>{code.service} · {code.revision.slice(0, 12)} · {code.replicas} 个副本</span>
                  }</For>
                </div>
              </details>;
            }}</Index>
          </div>
        </Show>
      </Show>
    }</Show>
  </section>;
};
