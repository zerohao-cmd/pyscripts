import { describe, expect, test } from "bun:test";
import { unzipSync, strFromU8 } from "fflate";
import { readFileSync } from "node:fs";
import { buildTutorial } from "../scripts/tutorial";
import { docPages } from "../src/apiRoutes";
import { apiEntries, search } from "../src/docSearch";
import { demoService } from "../src/apiDocExamples";
import { highlight } from "../src/highlight";

const { articles, archives, version } = buildTutorial();

describe("Hook documentation", () => {
  test("every article, heading, cross-link and download resolves", () => {
    const paths = new Set([...articles, ...docPages].map(page => page.path));
    expect(paths.size).toBe(19);
    expect(articles.filter(article => article.path.startsWith("/api-docs/hook"))).toHaveLength(12);
    expect(version).toMatch(/^\d+\.\d+\.\d+$/);
    const downloads = new Set<string>();
    for (const {html, toc} of articles) {
      expect(toc.length).toBeGreaterThan(1);
      expect(new Set(toc.map(section => section.id)).size).toBe(toc.length);
      for (const section of toc) expect(html).toContain('id="' + section.id + '"');
      for (const [, href] of html.matchAll(/href="([^"]+)"/g)) {
        const url = new URL(href, "https://example.invalid");
        if (url.pathname.endsWith(".zip")) {
          expect(archives.has(url.pathname.slice(1))).toBe(true);
          downloads.add(url.pathname);
          continue;
        }
        expect(paths.has(url.pathname)).toBe(true);
        const target = articles.find(page => page.path === url.pathname);
        if (url.hash && target) {
          expect(target.toc.map(section => section.id)).toContain(url.hash.slice(1));
        }
      }
      expect(html).not.toMatch(/<script|<iframe|192\.168\.|Bearer [\w-]{15,}/i);
      expect(html.match(/<pre /g)?.length).toEqual(html.match(/<button /g)?.length);
    }
    expect(downloads.size).toBe(7);
    const examples = articles.find(article => article.path.endsWith("/examples"))!;
    for (const href of downloads) expect(examples.html).toContain(href);
  });

  test("archives contain only the published example files with runnable project roots", () => {
    expect(archives.size).toBe(7);
    let projects = 0;
    for (const [path, bytes] of archives) {
      const name = path.split("/").pop()!.slice(0, -4);
      const files = unzipSync(bytes);
      for (const [key, content] of Object.entries(files)) {
        expect(key).toMatch(/^(?:(math-core|order-api)\/)?(main\.py|README\.md|pyproject\.toml|tests\/test_main\.py|compute\.py|client\.py|grpc_client\.py)$/);
        const original = new URL("../../docs/examples/" + name + "/" + key, import.meta.url);
        expect(strFromU8(content)).toBe(readFileSync(original, "utf8"));
      }
      for (const prefix of name === "service-call" ? ["math-core/", "order-api/"] : [""]) {
        for (const key of ["README.md", "main.py", "tests/test_main.py", "pyproject.toml"]) {
          expect(files[prefix + key].length).toBeGreaterThan(0);
        }
        projects++;
      }
    }
    expect(projects).toBe(8);
  });

  test("snippets use the actual ZIP source and dynamic code is escaped", () => {
    const demo = unzipSync(archives.get("assets/examples/hello-world.zip")!);
    for (const [file, language] of [["main.py", "python"], ["pyproject.toml", "toml"]]) {
      expect(articles[0].html).toContain(highlight(strFromU8(demo[file]).trimEnd(), language));
    }
    for (const lang of ["toml", "python", "bash", "json"]) {
      expect(highlight('"<img onerror=alert(1)>"', lang)).not.toContain("<img");
    }
  });

  test("local search covers Chinese, code, active service parameters and API modes", () => {
    const rows = [
      ...apiEntries([demoService], path => path),
      {title: "配置", text: "测试 use_test_config", href: "/guide"},
      {title: "其他", text: "配置 示例", href: "/other"},
    ];
    expect(search(rows, "配置")[0].href).toBe("/guide");
    expect(search(rows, "测试 USE_TEST_CONFIG")[0].href).toBe("/guide");
    expect(search(rows, "gRPC 异步 example add x")[0].href)
      .toBe("/api-docs/grpc/async?service=example&endpoint=add#endpoints");
    expect(search(rows, "ArrowTable")[0].href).toBe("/api-docs/types#types");
    expect(search(rows, "    ")).toEqual([]);
    expect(search(rows, "不存在的搜索")).toEqual([]);
  });
});
