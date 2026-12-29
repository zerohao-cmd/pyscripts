import { docLink, docPages } from "./apiRoutes";
import { typeMappings } from "./apiDocExamples";
import type { PublicService } from "./types";

export type Entry = { title: string; href: string; text: string };

export function guideEntries(articles: { path: string; title: string; html: string }[]) {
  const entries: Entry[] = [];
  const template = document.createElement("template");
  for (const article of articles) {
    template.innerHTML = article.html;
    let row: Entry = { title: article.title, href: article.path, text: "" };
    entries.push(row);
    for (const element of template.content.children) {
      if (element.tagName === "H2") {
        row = {
          title: article.title + " · " + element.textContent,
          href: article.path + "#" + element.id, text: "",
        };
        entries.push(row);
      } else {
        row.text += " " + element.textContent;
      }
    }
  }
  return entries;
}

export function apiEntries(services: PublicService[], link: (path: string) => string): Entry[] {
  const entries: Entry[] = [];
  for (const page of docPages) {
    const href = link(page.path);
    if (page.path.endsWith("types")) {
      for (const row of typeMappings) {
        entries.push({href: href + "#types", title: page.title + " · " + row[0], text: row.join(" ")});
      }
      continue;
    }
    const async = page.path.endsWith("async");
    const protocol = page.path.includes("grpc") ? "grpc" : "rest";
    entries.push({
      title: page.title, href,
      text: page.detail + " API Token 鉴权 请求参数 返回结构 超时 " +
        (async ? "异步任务 注册任务 task_id 查询状态 获取结果" : "同步调用 request_id 执行状态"),
    });
    for (const service of services) {
      for (const endpoint of service.endpoints) {
        if (!endpoint.io_type.includes(protocol)) continue;
        entries.push({
          title: page.title + " · " + service.name + " / " + endpoint.id,
          href: docLink(page.path, service.name, endpoint.id) + "#endpoints",
          text: Object.keys(endpoint.parameters).join(" "),
        });
      }
    }
  }
  return entries;
}

export function search(entries: Entry[], query: string) {
  const words = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  if (!words.length) return [];
  return entries.flatMap(row => {
    const title = row.title.toLowerCase();
    const text = row.text.replace(/\s+/g, " ").trim();
    const lower = text.toLowerCase();
    if (!words.every(word => title.includes(word) || lower.includes(word))) return [];
    const score = words.filter(word => title.includes(word)).length;
    const match = words.find(word => !title.includes(word)) ?? words[0];
    const start = Math.max(0, lower.indexOf(match) - 16);
    return [{ ...row, score, snippet: (start ? "…" : "") + text.slice(start, start + 82) }];
  }).sort((a, b) => b.score - a.score);
}
