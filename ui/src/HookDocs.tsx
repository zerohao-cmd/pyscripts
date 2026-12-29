import { onMount, type Component } from "solid-js";
import { articles } from "virtual:hook-docs";
import { docLink } from "./apiRoutes";
import { copyText } from "./clipboard";
import { DocsLayout } from "./DocsLayout";

export const HookDocs: Component<{ article: typeof articles[number] }> = props => {
  const { article } = props;
  const url = new URL(window.location.href);
  const link = (path: string) => docLink(path, url.searchParams.get("service") ?? "", url.searchParams.get("endpoint") ?? "");
  onMount(() => {
    document.title = article.title + " · PyScripts 开发者文档";
    if (url.hash) document.getElementById(url.hash.slice(1))?.scrollIntoView();
  });

  const copy = async (event: MouseEvent) => {
    const button = (event.target as Element).closest("button");
    const code = button?.closest(".api-code")?.querySelector("code");
    if (!button || !code) return;
    button.disabled = true;
    try {
      await copyText(code.textContent ?? "");
      button.textContent = "已复制";
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      const selection = window.getSelection();
      selection?.removeAllRanges();
      selection?.addRange(range);
      button.textContent = "已选中，请手动复制";
    }
    setTimeout(() => { button.textContent = "复制"; button.disabled = false; }, 2000);
  };

  return <DocsLayout active={article.path} toc={article.toc} link={link}>
    <article class="guide">
      <div class="eyebrow">{article.path.includes("/reference/") ? "参考手册" : "Hook SDK / 开发教程"}</div>
      <h1>{article.title}</h1>
      {/* Only the local Markdown renderer can supply HTML. Catalog and URL data stay outside. */}
      <div class="guide-body" innerHTML={article.html} onClick={copy} />
    </article>
  </DocsLayout>;
};
