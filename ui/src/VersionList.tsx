import { createMemo, createSignal, For, Show, type JSX } from "solid-js";
import { versionPage } from "./versionPage";

export function VersionList<T>(props: {
  items: T[];
  label: string;
  class: string;
  children: (item: T) => JSX.Element;
}) {
  const [page, setPage] = createSignal<number | null>(null);
  const view = createMemo(() => versionPage(props.items, page()));

  return <>
    <div class={props.class}><For each={view().visible}>{props.children}</For></div>
    <Show when={view().hasHistory}>
      <nav class="version-pagination" aria-label={props.label}>
        <span aria-live="polite">
          {view().expanded ? `第 ${view().current} / ${view().count} 页` : `最近 ${view().visible.length} 个`} · 共 {props.items.length} 个版本
        </span>
        <Show when={view().expanded && view().count > 1}>
          <button type="button" class="text-button" disabled={view().current === 1}
            onClick={() => setPage(view().current - 1)}>上一页</button>
          <button type="button" class="text-button" disabled={view().current === view().count}
            onClick={() => setPage(view().current + 1)}>下一页</button>
        </Show>
        <button type="button" class="text-button" aria-expanded={view().expanded}
          onClick={() => setPage(view().expanded ? null : 1)}>
          {view().expanded ? "收起" : "查看所有版本"}
        </button>
      </nav>
    </Show>
  </>;
}
