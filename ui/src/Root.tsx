import { Show, createSignal, onCleanup, onMount, type Component, type JSX } from "solid-js";

import AdminConsole from "./App";
import { ApiError, api } from "./api";
import { Icon } from "./icons";
import type { AdminSession } from "./types";
import ApiDocs from "./ApiDocs";

const LoginPage: Component<{
  notice?: string;
  onLogin: (session: AdminSession) => void;
}> = (props) => {
  const [password, setPassword] = createSignal("");
  const [busy, setBusy] = createSignal(false);
  const [error, setError] = createSignal("");

  const submit: JSX.EventHandler<HTMLFormElement, SubmitEvent> = async (event) => {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      props.onLogin(await api.login(password()));
    } catch (reason) {
      setError(
        reason instanceof ApiError && reason.status === 503
          ? "管理员认证尚未配置，请先设置服务端环境变量。"
          : "密码错误。",
      );
    } finally {
      setBusy(false);
    }
  };

  return (
    <main class="auth-page">
      <section class="auth-card">
        <a class="brand auth-brand" href="/api-docs"><span class="brand__mark">PS</span><div><strong>pyscripts</strong><span>runtime platform</span></div></a>
        <div class="auth-copy"><span class="eyebrow">ADMIN CONSOLE</span><h1>管理员登录</h1><p>管理服务、运行环境、版本和调用记录。</p></div>
        <form class="auth-form" onSubmit={submit}>
          <div class="auth-account"><span>管理员账户</span><strong>admin</strong></div>
          <label class="field"><span>密码</span><input type="password" autocomplete="current-password" value={password()} onInput={(event) => setPassword(event.currentTarget.value)} autofocus /></label>
          <Show when={props.notice}><div class="banner"><strong>{props.notice}</strong></div></Show>
          <Show when={error()}><div class="form-error">{error()}</div></Show>
          <button class="button button--primary" type="submit" disabled={busy()}>{busy() ? "正在验证…" : "进入管理控制台"}</button>
        </form>
        <a class="auth-public-link" href="/api-docs">无需登录，查看公开 API 文档 <Icon name="chevron" size={15} /></a>
      </section>
    </main>
  );
};

const AdminGate: Component = () => {
  const [session, setSession] = createSignal<AdminSession | null>(null);
  const [checking, setChecking] = createSignal(true);
  const [notice, setNotice] = createSignal("");

  const unauthorize = () => setSession(null);
  onMount(() => {
    api.setUnauthorizedHandler(unauthorize);
    void api.session().then(setSession).catch(() => setSession(null)).finally(() => setChecking(false));
  });
  onCleanup(() => api.setUnauthorizedHandler());

  const logout = async () => {
    try {
      await api.logout();
    } finally {
      setSession(null);
    }
  };

  const passwordChanged = () => {
    setNotice("密码已修改，请使用新密码重新登录。");
    setSession(null);
  };

  return <Show when={!checking()} fallback={<div class="app-loading"><span class="brand__mark">PS</span><p>正在验证管理会话…</p></div>}><Show when={session()} fallback={<LoginPage notice={notice()} onLogin={(active) => { setNotice(""); setSession(active); }} />} keyed>{(active) => <AdminConsole username={active.username} onLogout={() => void logout()} onPasswordChanged={passwordChanged} />}</Show></Show>;
};

const Root: Component = () => window.location.pathname.startsWith("/api-docs") ? <ApiDocs /> : <AdminGate />;

export default Root;
