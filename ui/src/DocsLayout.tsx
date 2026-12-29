import "./docs.css";
import { createMemo, createSignal, For, onCleanup, onMount, Show, type Component, type JSX } from "solid-js";
import { articles, version } from "virtual:hook-docs";
import { docPages } from "./apiRoutes";
import { apiEntries, guideEntries, search } from "./docSearch";
import type { PublicService } from "./types";

const groups = [
  { title: "Hook SDK 开发教程", pages: articles.filter(article => article.path.startsWith("/api-docs/hook")) },
  { title: "调用指南", pages: docPages.slice(0, 4) },
  { title: "参考手册", pages: [docPages[4], ...articles.filter(article => article.path.includes("/reference/"))] },
];
const pages = groups.flatMap(group => group.pages.map(({path, title}) => ({path, title})));

export const DocsLayout: Component<{
  active: string;
  toc: { id: string; title: string }[];
  link?: (path: string) => string;
  services?: PublicService[];
  children: JSX.Element;
}> = props => {
  const index = pages.findIndex(page => page.path === props.active);
  const [activeId, setActiveId] = createSignal(props.toc[0]?.id);
  const [query, setQuery] = createSignal("");
  const [menu, setMenu] = createSignal(false);
  const [open, setOpen] = createSignal(false);
  const link = (path: string) => props.link?.(path) ?? path;
  let guides: ReturnType<typeof guideEntries> | undefined;
  const searching = createMemo(() => !!query().trim());
  const apiIndex = createMemo(() => searching() ? apiEntries(props.services ?? [], link) : []);
  const results = createMemo(() => {
    if (!searching()) return [];
    guides ??= guideEntries(articles);
    return search([...guides, ...apiIndex()], query());
  });
  let input!: HTMLInputElement;
  let sidebar!: HTMLElement;
  onMount(() => {
    const current = sidebar.querySelector<HTMLElement>('[aria-current="page"]');
    if (current && current.offsetTop > sidebar.clientHeight - 40) {
      sidebar.scrollTop = current.offsetTop - sidebar.clientHeight / 2;
    }
    const sections = props.toc.map(item => document.getElementById(item.id)).filter(el => el !== null);
    const update = () => {
      const bottom = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 2;
      // Near the end of a short article several links can scroll to the same position.
      const target = bottom && sections.find(el =>
        el.id === window.location.hash.slice(1) && el.getBoundingClientRect().top >= 75);
      const last = sections.filter(el => bottom || el.getBoundingClientRect().top <= 126).pop();
      setActiveId((target || last || sections[0])?.id);
    };
    const keydown = (event: KeyboardEvent) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setOpen(true);
        input.focus();
        input.select();
      }
      if (event.key === "Escape") {
        setOpen(false);
        setMenu(false);
        input.blur();
      }
    };
    update();
    window.addEventListener("scroll", update, { passive: true });
    window.addEventListener("hashchange", update);
    window.addEventListener("resize", update);
    document.addEventListener("keydown", keydown);
    onCleanup(() => {
      window.removeEventListener("scroll", update);
      window.removeEventListener("hashchange", update);
      window.removeEventListener("resize", update);
      document.removeEventListener("keydown", keydown);
    });
  });

  return <div class="docs-shell">
    <header class="docs-nav">
      <a class="brand" href="/api-docs/hook"><span class="brand__mark">PS</span><div><strong>pyscripts</strong><span>开发者文档</span></div></a>
      <button type="button" class="docs-toggle" aria-expanded={menu()} aria-controls="docs-menu" onClick={() => setMenu(!menu())}>目录 {menu() ? "−" : "+"}</button>
      <div class="docs-search" onFocusOut={e => { if (!e.currentTarget.contains(e.relatedTarget as Node)) setOpen(false); }}>
        <input type="search" ref={input} aria-label="搜索文档" placeholder={props.services?.length ? "搜索文档、示例与接口" : "搜索文档与示例"} value={query()}
          onFocus={() => { setOpen(true); setMenu(false); }}
          onInput={e => { setOpen(true); setQuery(e.currentTarget.value); }}
          onKeyDown={e => {
            if (e.key === "Enter" && results().length) {
              setOpen(false);
              window.location.assign(results()[0].href);
            }
          }} />
        <Show when={!query()}><kbd>Ctrl K</kbd></Show>
        <Show when={open() && query().trim()}>
          <div class="docs-hits">
            <p role="status">{results().length ? results().length + " 条结果" : "没有匹配内容，请尝试其他关键词"}</p>
            <For each={results()}>{row => <a href={row.href} onClick={() => setOpen(false)}>
              <strong>{row.title}</strong><span>{row.snippet}</span>
            </a>}</For>
          </div>
        </Show>
      </div>
      <a class="sdk-badge" href={link("/api-docs/reference/compatibility")}>Hook SDK {version}</a>
      <a class="button button--outline button--small" href="/">管理控制台</a>
    </header>

    <div class="api-docs-layout">
      <aside class="api-docs-sidebar" id="docs-menu" ref={sidebar} classList={{"is-open": menu()}}>
        <nav aria-label="开发者文档">
          <For each={groups}>{(group, n) => <details open>
            <summary>{group.title}</summary>
            <For each={group.pages}>{(page, i) =>
              <a href={link(page.path)} aria-current={props.active === page.path ? "page" : undefined}>
                <Show when={n() === 0}><small>{String(i() + 1).padStart(2, "0")}</small></Show>
                {page.title}
              </a>
            }</For>
          </details>}</For>
        </nav>
      </aside>

      <main class="api-docs-content">
        {props.children}
        <footer class="docs-pager">
          <Show when={pages[index - 1]}>{page => <a href={link(page().path)}><span>← 上一篇</span>{page().title}</a>}</Show>
          <Show when={pages[index + 1]}>{page => <a class="docs-next" href={link(page().path)}><span>下一篇 →</span>{page().title}</a>}</Show>
        </footer>
      </main>

      <nav class="api-toc" aria-label="页内导航">
        <strong>本页内容</strong>
        <For each={props.toc}>{item =>
          <a href={"#" + item.id} aria-current={item.id === activeId() ? "location" : undefined}>{item.title}</a>
        }</For>
        <a class="docs-top" href="#top">回到顶部 ↑</a>
      </nav>
    </div>
  </div>;
};
