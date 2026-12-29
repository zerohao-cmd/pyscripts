import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";

import { zipSync } from "fflate";
import { highlight } from "../src/highlight";
import MarkdownIt from "markdown-it";
import type { Plugin } from "vite";

const root = fileURLToPath(new URL("../../", import.meta.url));
const sdk = resolve(root, "pyscripts_hook/pyproject.toml");
const chapters = [
  "hook", "hook/project", "hook/decorator", "hook/data-types", "hook/execution",
  "hook/config", "hook/remote-call", "hook/service-call", "hook/resources",
  "hook/testing", "hook/examples", "hook/faq", "reference/errors", "reference/compatibility",
];

// Only these files may be embedded in a public page or download.
const projects = ["README.md", "pyproject.toml", "main.py", "tests/test_main.py"];
const examples = {
  "hello-world": projects,
  "rest-grpc": [...projects, "grpc_client.py"],
  "multi-config": projects,
  "internal-call": [...projects, "compute.py"],
  "service-call": ["README.md", ...["math-core", "order-api"].flatMap(
    service => projects.map(file => service + "/" + file),
  )],
  "etl-pipeline": projects,
  "arrow-table": [...projects, "client.py"],
};

export function buildTutorial() {
  const inputs: string[] = [];
  function read(path: string) {
    inputs.push(path);
    return readFileSync(path, "utf8");
  }
  const version = read(sdk).match(/^version\s*=\s*"([^"]+)"/m)?.[1];
  if (!version) throw Error("Missing Hook SDK version");

  const archives = new Map<string, Uint8Array>();
  const sources = new Map<string, string>();
  for (const [name, files] of Object.entries(examples)) {
    const data: Record<string, Uint8Array> = {};
    for (const file of files) {
      const key = name + "/" + file;
      const text = read(resolve(root, "docs/examples", key));
      sources.set(key, text);
      data[file] = new TextEncoder().encode(text);
    }
    archives.set("assets/examples/" + name + ".zip", zipSync(data, { mtime: new Date(2020, 0, 1) }));
  }

  const md = new MarkdownIt({ html: false });
  const escape = md.utils.escapeHtml;
  md.renderer.rules.table_open = () => '<div class="api-table-wrap"><table class="api-table">';
  md.renderer.rules.table_close = () => "</table></div>";
  md.renderer.rules.fence = (tokens, i) => {
    const [language, key] = tokens[i].info.trim().split(/\s+/);
    const code = key ? sources.get(key) : tokens[i].content;
    if (!code || (key && tokens[i].content)) throw Error("Invalid code example " + key);
    if (language === "flow") {
      return '<ol class="guide-flow">' + code.trim().split(" → ").map(
        step => "<li>" + escape(step) + "</li>",
      ).join("") + "</ol>";
    }
    const html = highlight(code.trimEnd(), language);
    const title = escape(key || language);
    return '<div class="api-code"><div class="api-code__bar"><span>' + title +
      '</span><button type="button" aria-label="复制 ' + title +
      '" aria-live="polite">复制</button></div><pre tabindex="0"><code>' + html + "</code></pre></div>";
  };

  const articles = chapters.map(chapter => {
    const path = "/api-docs/" + chapter;
    const source = read(resolve(root, "docs", chapter === "hook" ? "hook/index.md" : chapter + ".md"));
    const [first, ...body] = source.split("\n");
    if (!first.startsWith("# ")) throw Error("Missing title " + chapter);
    // In the repository these are normal Markdown links to runnable files.
    const markdown = body.join("\n").replace(
      /^\[[^\]]+\]\(\.\.\/examples\/([^ ]+) "(python|toml)"\)$/gm,
      "~~~$2 $1\n~~~",
    );
    const tokens = md.parse(markdown, {});
    const toc: { id: string; title: string }[] = [];
    for (const [i, token] of tokens.entries()) {
      if (token.type !== "heading_open" || token.tag !== "h2") continue;
      const title = tokens[i + 1].content;
      const id = "section-" + (toc.length + 1);
      token.attrSet("id", id);
      toc.push({id, title});
    }
    if (!toc.length) throw Error("Missing headings " + chapter);
    return { path, title: first.slice(2), toc, html: md.renderer.render(tokens, md.options, {}) };
  });
  return { version, articles, archives, inputs };
}

export function tutorialPlugin(): Plugin {
  const id = "virtual:hook-docs";
  let docs: ReturnType<typeof buildTutorial>;
  return {
    name: "hook-docs",
    buildStart() {
      docs = buildTutorial();
      for (const path of docs.inputs) this.addWatchFile(path);
      if (this.meta.watchMode) return;
      for (const [fileName, source] of docs.archives) {
        this.emitFile({ type: "asset", fileName, source });
      }
    },
    resolveId(source) {
      if (source === id) return "\0" + id;
    },
    load(source) {
      if (source === "\0" + id) {
        return "export const version=" + JSON.stringify(docs.version) +
          ", articles=" + JSON.stringify(docs.articles);
      }
    },
    configureServer(server) {
      server.middlewares.use((req, res, next) => {
        const zip = docs.archives.get(req.url?.slice(1).split("?")[0] ?? "");
        if (!zip) return next();
        res.setHeader("Content-Type", "application/zip");
        res.end(zip);
      });
    },
    handleHotUpdate({file, server}) {
      if (!docs.inputs.includes(file)) return;
      docs = buildTutorial();
      const module = server.moduleGraph.getModuleById("\0" + id);
      if (module) server.moduleGraph.invalidateModule(module);
      server.ws.send({ type: "full-reload" });
      return [];
    },
  };
}
