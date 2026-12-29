import { lazy, Show, createSignal, onCleanup, onMount, type Component } from "solid-js";

import AdminConsole from "./App";
import { ApiError, api } from "./api";
import { Icon } from "./icons";
import type { AdminSession } from "./types";

function loginError(): string {
  const code = new URLSearchParams(window.location.search).get("login_error");
  if (!code) return "";
  window.history.replaceState(null, "", window.location.pathname);
  switch (code) {
    case "denied": return "登录未获授权。请确认已在 Authentik 中获得管理员组权限。";
    case "provider": return "暂时无法完成 Authentik 登录，请稍后重试或联系平台管理员。";
    default: return "登录已过期或身份验证失败，请重新登录。";
  }
}

const LoginPage: Component<{ notice: string; error: string; enabled: boolean }> = (props) => (
  <main class="auth-page">
    <section class="auth-card">
      <a class="brand auth-brand" href="/api-docs"><span class="brand__mark">PS</span><div><strong>pyscripts</strong><span>runtime platform</span></div></a>
      <div class="auth-copy">
        <span class="eyebrow">ADMIN CONSOLE</span>
        <h1>管理控制台</h1>
        <p>使用组织账号登录，管理服务、运行环境和调用记录。</p>
      </div>
      <div class="auth-form">
        <Show when={props.notice}><p class="auth-notice" role="status">{props.notice}</p></Show>
        <Show when={props.error}><div class="form-error" role="alert">{props.error}</div></Show>
        <Show when={props.enabled} fallback={<button class="button button--outline" onClick={() => window.location.reload()}>重新检查登录服务</button>}>
          <a class="button button--primary" href="/auth/oidc/login">使用 Authentik 登录 <Icon name="chevron" size={16} /></a>
        </Show>
      </div>
      <a class="auth-public-link" href="/api-docs/hook">Hook SDK 开发教程与示例 <Icon name="chevron" size={15} /></a>
      <a class="auth-public-link" href="/api-docs">无需登录，查看公开 API 文档 <Icon name="chevron" size={15} /></a>
    </section>
  </main>
);

const AdminGate: Component = () => {
  const [session, setSession] = createSignal<AdminSession | null>(null);
  const [checking, setChecking] = createSignal(true);
  const [enabled, setEnabled] = createSignal(false);
  const [notice, setNotice] = createSignal("");
  const [error, setError] = createSignal(loginError());

  const unauthorize = () => {
    setSession(null);
    setNotice("管理会话已失效，请重新登录。");
  };
  // Avoid resetting open forms on a successful check. A different account in
  // another tab must mount a fresh console with no data from the previous user.
  let pending = false;
  const refresh = async () => {
    const active = session();
    if (!active || document.hidden || pending) return;
    pending = true;
    try {
      const current = await api.session();
      if (session() === active && current.user_id !== active.user_id) setSession(current);
    } catch (reason) {
      if (session() !== active) return;
      if (reason instanceof ApiError && reason.status === 401) {
        unauthorize();
      } else if (reason instanceof ApiError && reason.status === 503) {
        setSession(null);
        setEnabled(false);
        setError("暂时无法复查管理权限，请稍后重新检查。");
      }
    } finally {
      pending = false;
    }
  };
  onMount(async () => {
    api.setUnauthorizedHandler(unauthorize);
    const interval = window.setInterval(refresh, 60_000);
    document.addEventListener("visibilitychange", refresh);
    onCleanup(() => {
      window.clearInterval(interval);
      document.removeEventListener("visibilitychange", refresh);
      api.setUnauthorizedHandler();
    });
    try {
      const provider = await api.providers();
      if (!provider.oidc) {
        setError("平台尚未配置 Authentik 登录，请联系部署人员。");
        return;
      }
      setEnabled(true);
      setSession(await api.session());
    } catch (reason) {
      if (!(reason instanceof ApiError && reason.status === 401)) {
        setError("无法读取登录状态，请检查网络或联系部署人员。");
        setEnabled(false);
      }
    } finally {
      setChecking(false);
    }
  });

  const logout = async () => {
    await api.logout();
    setSession(null);
    setError("");
    setNotice("已退出管理控制台。共享设备上请同时退出 Authentik。");
  };

  return (
    <Show when={!checking()} fallback={<div class="app-loading"><span class="brand__mark">PS</span><p>正在验证管理会话…</p></div>}>
      <Show when={session()} fallback={<LoginPage notice={notice()} error={error()} enabled={enabled()} />} keyed>
        {(active) => <AdminConsole username={active.username} onLogout={logout} />}
      </Show>
    </Show>
  );
};

const ApiDocs = lazy(() => import("./ApiDocs"));

const Root: Component = () => window.location.pathname.startsWith("/api-docs") ? <ApiDocs /> : <AdminGate />;

export default Root;
