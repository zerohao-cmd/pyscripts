import { createMemo, createSignal, For, onMount, Show, type Component } from "solid-js";
import { api, ApiError } from "./api";
import type { ServiceCall, ServiceCallPolicy, ServiceGrant } from "./types";

function grantKey(grant: ServiceGrant) {
  return grant.caller_id + "/" + grant.endpoint_id;
}

export const ServiceCallsPanel: Component<{ serviceId: string }> = (props) => {
  const [policy, setPolicy] = createSignal<ServiceCallPolicy>();
  const [draft, setDraft] = createSignal<ServiceGrant[]>([]);
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [saved, setSaved] = createSignal(false);
  const selected = createMemo(() => new Set(draft().map(grantKey)));
  const dirty = createMemo(() => {
    const initial = policy()?.grants ?? [];
    return initial.length !== selected().size || initial.some(grant => !selected().has(grantKey(grant)));
  });

  function toggle(grant: ServiceGrant, checked: boolean) {
    setSaved(false);
    setDraft(items => checked ? [...items, grant] : items.filter(item => grantKey(item) !== grantKey(grant)));
  }

  async function update(save = false) {
    if (busy()) return;
    setBusy(true);
    setSaved(false);
    setError("");
    try {
      const result = save
        ? await api.setServiceCallPolicy(props.serviceId, policy()!.version, draft())
        : await api.serviceCallPolicy(props.serviceId);
      setPolicy(result);
      setDraft(result.grants);
      setSaved(save);
    } catch (reason) {
      setError(reason instanceof ApiError && reason.status === 409
        ? "活动版本或授权已变化，请重新加载后再编辑。"
        : reason instanceof ApiError && reason.status === 503 && save
          ? "无法确认路由是否已生效，请重新加载授权。"
          : "无法更新跨服务调用授权，请重试。");
    } finally {
      setBusy(false);
    }
  }

  onMount(() => void update());
  return (
    <section class="detail-section call-policy">
      <header class="section-heading">
        <div><span class="eyebrow">SERVICE CALLS</span><h3>跨服务调用</h3></div>
        <button class="text-button" disabled={busy()} onClick={() => void update()}>
          {dirty() ? "放弃更改并重新加载" : "重新加载"}
        </button>
      </header>
      <Show when={error()}><div class="form-error" role="alert">{error()}</div></Show>
      <Show when={policy()} keyed>{data => <>
        <Show when={data.endpoints.length} fallback={<p>当前版本没有通过 <code>IOType.Service</code> 开放接口。</p>}>
          <p>每个接口默认拒绝跨服务调用。勾选允许调用该接口的服务，保存后对新发起的调用生效。</p>
          <div class="endpoint-grid">
            <For each={data.endpoints}>{endpoint => (
              <article class="endpoint-card">
                <strong class="mono">{endpoint}</strong>
                <For each={data.callers} fallback={<small>暂无其他服务</small>}>{caller => {
                  const grant = { caller_id: caller.id, endpoint_id: endpoint };
                  return <label>
                    <input type="checkbox" checked={selected().has(grantKey(grant))} disabled={busy()}
                      onChange={event => toggle(grant, event.currentTarget.checked)} />
                    {caller.name}
                  </label>;
                }}</For>
              </article>
            )}</For>
          </div>
        </Show>
        <footer>
          <p>已获授权的下游接口　<For each={data.outgoing} fallback="无">{item =>
            <code>{item.service}.{item.endpoint_id}　</code>
          }</For></p>
          <Show when={data.endpoints.length}>
            <div>
              <small role="status">{saved() ? "已保存" : dirty() ? "尚未保存" : ""}</small>
              <button class="button button--outline" disabled={busy() || !dirty()} onClick={() => void update(true)}>保存授权</button>
            </div>
          </Show>
        </footer>
      </>}</Show>
    </section>
  );
};

export const ServiceCallTrace: Component<{ invocation: string }> = (props) => {
  const [calls, setCalls] = createSignal<ServiceCall[]>([]);
  const [failed, setFailed] = createSignal(false);
  onMount(() => void api.serviceCalls(props.invocation).then(setCalls).catch(() => setFailed(true)));
  // Keep concurrent siblings beside their own descendants in the trace.
  const ordered = createMemo(() => {
    const children = new Map<string, ServiceCall[]>();
    for (const call of calls()) {
      const siblings = children.get(call.parent_id) ?? [];
      siblings.push(call);
      children.set(call.parent_id, siblings);
    }
    function visit(parent: string): ServiceCall[] {
      return (children.get(parent) ?? []).flatMap(child => [child, ...visit(child.id)]);
    }
    return visit(props.invocation);
  });
  return <>
    <Show when={failed()}><div class="form-error">无法读取跨服务调用明细。</div></Show>
    <Show when={calls().length}>
      <section class="call-trace">
        <h4>跨服务调用 · {calls().length}</h4>
        <For each={ordered()}>{call => (
          <details style={{ "margin-inline-start": (call.depth - 1) * 12 + "px" }}>
            <summary>
              <code>{call.service}.{call.endpoint}</code>　{call.duration_ms} ms　{call.status} <strong>{call.code}</strong>
            </summary>
            <div>调用 ID　{call.id}</div>
            <Show when={call.revision}><div>版本　{call.revision} · {call.runtime_profile}</div></Show>
            <Show when={call.config_version_id}><div>配置版本　{call.config_version_id}</div></Show>
            <Show when={call.logs?.length}><pre><For each={call.logs}>{log =>
              <span classList={{ "log-line--stderr": log.stream === "STDERR" }}>{log.content}</span>
            }</For></pre></Show>
            <Show when={call.logs_truncated}>日志已截断</Show>
          </details>
        )}</For>
      </section>
    </Show>
  </>;
};
