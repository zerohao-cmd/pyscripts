import { createEffect, createMemo, createSignal, For, onCleanup, onMount, Show, type Component } from "solid-js";
import { api, ApiError } from "./api";
import { configGroups, draftValues, removalNotice, validateConfig } from "./serviceConfig";
import type { ConfigDetail, ConfigForm, ConfigVersion, Release, Revision, Service } from "./types";

const changeLabel = { ADDED: "新增", TYPE_CHANGED: "类型变更", UNCHANGED: "沿用" };
const versionLabel = (n: number | null) => n ? "V" + n : "未使用配置";
const sourceLabel: Record<string, string> = {
  RESTORE: "恢复历史", AUTO: "自动适配", MANUAL: "人工保存", ACTIVATE: "代码激活",
  CONFIG_RESTORE: "回滚配置", CONFIG: "修改配置", RUNTIME: "切换环境", MIGRATION: "升级前版本",
};

export const ServiceConfigPanel: Component<{
  service: Service;
  revisions: Revision[];
  target: string;
  onDirty: (dirty: boolean) => void;
  onSaved: () => Promise<void>;
}> = (props) => {
  const id = props.service.id;
  const [form, setForm] = createSignal<ConfigForm>();
  const [draft, setDraft] = createSignal<Record<string, string>>({});
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");
  const [serverErrors, setServerErrors] = createSignal<Record<string, string>>({});
  const [versions, setVersions] = createSignal<ConfigVersion[]>([]);
  const [releases, setReleases] = createSignal<Release[]>([]);
  const [preview, setPreview] = createSignal<ConfigDetail>();
  const [moreVersions, setMoreVersions] = createSignal(false);
  const [moreReleases, setMoreReleases] = createSignal(false);
  const checked = createMemo(() => validateConfig(form() ?? { fields: [], initial_values: {} }, draft()));
  const groups = createMemo(() => configGroups(form()?.fields ?? []));
  const dirty = () => checked().changes.length > 0;
  const canLeave = () => !dirty() || window.confirm("放弃未保存的生产配置修改？");
  const beforeUnload = (event: BeforeUnloadEvent) => {
    if (dirty()) { event.preventDefault(); event.returnValue = ""; }
  };
  createEffect(() => props.onDirty(dirty()));
  let generation = 0;
  let disposed = false;
  onMount(() => window.addEventListener("beforeunload", beforeUnload));
  onCleanup(() => {
    disposed = true;
    generation++;
    props.onDirty(false);
    window.removeEventListener("beforeunload", beforeUnload);
  });

  const fail = (caught: unknown) => {
    if (caught instanceof ApiError && caught.code === "CONFIG_CONFLICT") {
      setError("活动版本已变化。草稿已保留，请核对后重新加载。");
    } else {
      setError(caught instanceof Error ? caught.message : "请求失败，请重新加载。");
    }
    if (caught instanceof ApiError) {
      setServerErrors(caught.fields ?? {});
      const first = Object.keys(caught.fields ?? {})[0];
      if (first) document.getElementById("config-" + first)?.focus();
    }
  };
  const history = async (kind: "config" | "release", more = false) => {
    const current = generation;
    try {
      if (kind === "config") {
        const rows = await api.configVersions(id, more ? versions().at(-1)?.version : undefined);
        if (current !== generation) return;
        setVersions(more ? [...versions(), ...rows] : rows);
        setMoreVersions(rows.length === 30);
      } else {
        const rows = await api.releases(id, more ? releases().at(-1)?.version : undefined);
        if (current !== generation) return;
        setReleases(more ? [...releases(), ...rows] : rows);
        setMoreReleases(rows.length === 30);
      }
    } catch (e) { if (current === generation) fail(e); }
  };
  const load = async (target?: string) => {
    const current = ++generation;
    setError(""); setServerErrors({}); setBusy(true); setPreview(undefined);
    setForm(undefined); setVersions([]); setReleases([]);
    setMoreVersions(false); setMoreReleases(false);
    try {
      const data = await api.config(id, target);
      if (current !== generation) return;
      setDraft(draftValues(data.initial_values));
      setForm(data);
      await Promise.all([history("config"), history("release")]);
    } catch (e) { if (current === generation) fail(e); }
    finally { if (current === generation) setBusy(false); }
  };
  createEffect(() => { void load(props.target); });

  const showVersion = async (version: ConfigVersion) => {
    const current = generation;
    setBusy(true); setPreview(undefined);
    try {
      const data = await api.configDetail(id, version.id);
      if (current === generation) setPreview(data);
    } catch (e) { if (current === generation) fail(e); }
    finally { if (current === generation) setBusy(false); }
  };
  const submit = async (restore?: ConfigVersion | Release) => {
    const f = form();
    if (!f || busy() || (restore && !canLeave())) return;
    const release = restore && "runtime_profile" in restore ? restore : undefined;
    const removed = release ? release.removed_classes : restore ? [] : f.removed_classes;
    const notice = removalNotice(removed, release ? !release.config_version_id : !f.fields.length);
    const activating = f.revision_status === "READY";
    const changes = [...checked().changes, ...f.removed_fields];
    const operation = release
      ? `恢复发布 #${release.version}，切换到 ${release.revision} · ${release.runtime_profile} · ${versionLabel(release.config_version)}。恢复旧环境时将固定该环境版本。`
      : restore ? `将 V${restore.version} 的全部配置复制为新版本，保留当前代码。`
      : `${activating ? "保存并激活" : "保存配置"} ${f.revision}。变更字段为 ${changes.join("、") || "无"}。`;
    const impact = props.service.status === "STOPPED" ? "保存后服务仍停止。" : "仅对新调用生效。";
    if (!window.confirm(`${props.service.name} · 当前${versionLabel(f.active_config_version)}\n${operation}\n${notice ? notice + "\n" : ""}${impact}`)) return;
    const expected = {
      expected_active_revision_id: f.active_revision_id,
      expected_active_config_version_id: f.active_config_version_id,
      expected_release_id: f.release_id,
      confirm_removal: removed.length > 0,
    };
    setBusy(true); setError(""); setServerErrors({});
    try {
      if (release) await api.restoreRelease(id, release.id, expected);
      else if (restore) await api.restoreConfig(id, restore.id, expected);
      else if (f.target_revision_id) await api.saveConfig(id, {
        ...expected, mode: activating ? "ACTIVATE_REVISION" : "APPLY",
        target_revision_id: f.target_revision_id, values: checked().values,
      });
      if (!disposed) await Promise.all([load(), props.onSaved()]);
    } catch (e) { fail(e); }
    finally { setBusy(false); }
  };
  const update = (key: string, value?: string) => {
    const next = { ...draft() };
    if (value === undefined) delete next[key]; else next[key] = value;
    setDraft(next); setServerErrors({});
  };
  const reload = () => { if (canLeave()) void load(form()?.target_revision_id ?? props.target); };

  return <div class="config-panel" aria-busy={busy()}>
    <Show when={error()}><div class="banner banner--danger" role="alert">
      <span>{error()}</span><button disabled={busy()} class="text-button" onClick={reload}>重新加载</button>
    </div></Show>
    <Show when={!form() && busy()}><p>正在加载生产配置…</p></Show>
    <Show when={form()} keyed>{(f) => <>
      <section class="detail-section">
        <header class="section-heading">
          <div><span class="eyebrow">SERVICE CONFIG</span><h3>生产配置</h3></div>
          <span>当前 {props.revisions.find(r => r.id === f.active_revision_id)?.revision ?? "未激活"} · {versionLabel(f.active_config_version)}</span>
        </header>
        <Show when={f.target_revision_id} fallback={<p>同步代码后将自动发现配置字段。</p>}>
          <div class="config-actions">
            <label>目标代码 <select disabled={busy()} value={f.target_revision_id!} onChange={e => {
              if (canLeave()) void load(e.currentTarget.value);
              else e.currentTarget.value = f.target_revision_id!;
            }}>
              <For each={props.revisions.filter(r => r.service_id === id && ["ACTIVE", "READY"].includes(r.status))}>
                {r => <option value={r.id} selected={r.id === f.target_revision_id}>{r.revision} · {r.status}</option>}
              </For>
            </select></label>
            <button disabled={busy()} class="text-button" onClick={reload}>重新加载</button>
          </div>
          <Show when={props.service.status === "STOPPED"}><p class="config-warning">保存后服务仍停止。</p></Show>
          <Show when={f.config_status === "REMOVAL_PENDING"}>
            <p class="config-warning">{removalNotice(f.removed_classes, !f.fields.length)}</p>
          </Show>
          <Show when={f.config_status === "NOT_REQUIRED"}><p>此版本无需配置。</p></Show>
          <Show when={f.fields.length}>
            <p>源码默认值仅用于测试。请勿填写密码、令牌或私钥。</p>
            <Show when={groups().length > 1}>
              <p class="config-summary">{groups().length} 个配置类 · 统一保存为一个版本，回滚时一并恢复。</p>
            </Show>
            <For each={groups()}>{group => {
              const invalid = () => group.fields.filter(({ name }) =>
                checked().errors[name] || Object.hasOwn(serverErrors(), name)).length;
              const modifiedCount = () => group.fields.filter(({ name }) => checked().changes.includes(name)).length;
              return <div classList={{ "config-group": !!group.declaration }}
                role="group" aria-label={group.declaration || "生产配置"}>
                <Show when={group.declaration}>
                  <div class="config-group-title">
                    <strong class="mono">{group.className}</strong>
                    <code>{group.module}</code>
                    <small classList={{ "config-warning": invalid() > 0 }}>
                      {group.fields.length} 项{invalid() ? " · 待处理 " + invalid() : modifiedCount() ? " · 已修改 " + modifiedCount() : ""}
                    </small>
                  </div>
                </Show>
                <For each={group.fields}>{field => {
                  const key = field.name;
                  const raw = () => Object.hasOwn(draft(), key) ? draft()[key] : undefined;
                  const message = () => checked().errors[key] ?? (Object.hasOwn(serverErrors(), key) && serverErrors()[key]);
                  const modified = () => checked().changes.includes(key);
                  return <div class="config-field">
                    <label for={"config-" + key}><strong class="mono">{field.label}</strong> <small>{field.type}</small>
                      <span>{modified() ? "已修改" : changeLabel[field.change]}</span>
                    </label>
                    <div>
                      <Show when={field.type === "str"} fallback={
                        <input id={"config-" + key} autocomplete="off" disabled={busy()} value={raw() ?? ""}
                          onInput={e => update(key, e.currentTarget.value)} />
                      }>
                        <textarea id={"config-" + key} rows={2} autocomplete="off" disabled={busy() || raw() === ""}
                          value={raw() ?? ""} onInput={e => update(key, e.currentTarget.value || undefined)} />
                        <label class="config-empty"><input type="checkbox" disabled={busy()} checked={raw() === ""}
                          onChange={e => update(key, e.currentTarget.checked ? "" : undefined)} />使用空字符串</label>
                      </Show>
                      <Show when={message()}><small class="config-warning">{message()}</small></Show>
                    </div>
                  </div>;
                }}</For>
              </div>;
            }}</For>
          </Show>
          <Show when={f.removed_fields.length}><p class="config-warning">将移除 {f.removed_fields.join("、")}</p></Show>
          <Show when={checked().errors.$ || serverErrors().$}><div class="form-error">{checked().errors.$ || serverErrors().$}</div></Show>
          <Show when={f.config_status !== "NOT_REQUIRED" && ["READY", "ACTIVE"].includes(f.revision_status!)}>
            <div class="config-actions">
              <small>{checked().bytes} / 65536 字节 · {Object.keys(checked().errors).length || "无"} 项待处理</small>
              <button class="button button--outline" disabled={!dirty() || busy()} onClick={() => {
                setDraft(draftValues(f.initial_values)); setServerErrors({});
              }}>放弃修改</button>
              <button class="button button--primary" disabled={busy() || !checked().valid || (!dirty() && f.revision_status === "ACTIVE")}
                onClick={() => void submit()}>{f.config_status === "REMOVAL_PENDING" ? "确认移除并激活" : f.revision_status === "READY" ? "保存并激活该版本" : "保存并生效"}</button>
            </div>
          </Show>
        </Show>
      </section>
      <section class="detail-section">
        <header class="section-heading"><h3>配置历史</h3><span>回滚只改变当前代码的配置</span></header>
        <Show when={preview()} keyed>{v => <div class="config-preview">
          <div class="config-actions"><strong>V{v.version} · {v.compatible ? "配置兼容" : "配置不兼容"}</strong>
            <button class="text-button" onClick={() => setPreview(undefined)}>关闭预览</button>
            <button disabled={!v.compatible || v.active || busy()} class="button button--outline" onClick={() => void submit(v)}>回滚配置</button>
          </div>
          <Show when={v.config_class}><p>历史配置类 <code>{v.config_class}</code></p></Show>
          <Show when={!v.compatible}><p class="config-warning">配置类或字段与当前代码不匹配。如需同时恢复代码和配置，请在发布记录中恢复对应版本。</p></Show>
          <p>差异字段 {v.changed_fields.join("、") || "无"}</p>
          <For each={configGroups(Object.keys(v.values).map(name => ({ name })))}>{group =>
            <div class="config-version-group">
              <Show when={group.declaration}>
                <div class="config-group-title"><strong class="mono">{group.className}</strong><code>{group.module}</code></div>
              </Show>
              <For each={group.fields}>{field =>
                <div class="config-version-value">
                  <code classList={{ "config-warning": v.changed_fields.includes(field.name) }}>{field.label}</code>
                  <code>{JSON.stringify(v.values[field.name])}</code>
                </div>
              }</For>
            </div>
          }</For>
        </div>}</Show>
        <For each={versions()} fallback={<p>尚未保存生产配置。</p>}>{v =>
          <div class="config-history"><strong>V{v.version} {v.active && "· 当前"}</strong>
            <span>{sourceLabel[v.source]} · {v.created_by} · {new Date(v.created_at).toLocaleString()}</span>
            <button class="text-button" disabled={busy()} onClick={() => void showVersion(v)}>查看差异</button></div>}
        </For>
        <Show when={moreVersions()}><button class="text-button" onClick={() => void history("config", true)}>更早的配置</button></Show>
      </section>
      <section class="detail-section">
        <header class="section-heading"><h3>发布记录</h3><span>同时恢复代码、环境和配置</span></header>
        <For each={releases()} fallback={<p>尚未激活代码。</p>}>{r =>
          <div class="config-history"><strong>#{r.version} {r.id === f.release_id && "· 当前"}</strong>
            <span>{r.revision} · {r.runtime_profile} · {versionLabel(r.config_version)}<br/>
              {sourceLabel[r.source]} · {r.created_by} · {new Date(r.created_at).toLocaleString()}</span>
            <button class="text-button" disabled={r.id === f.release_id || busy()} onClick={() => void submit(r)}>恢复发布</button></div>}
        </For>
        <Show when={moreReleases()}><button class="text-button" onClick={() => void history("release", true)}>更早的发布</button></Show>
      </section>
    </>}</Show>
  </div>;
};
