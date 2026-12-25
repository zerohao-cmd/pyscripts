import { expect, test } from "bun:test";
import { versionPage } from "../src/versionPage";

const versions = Array.from({ length: 24 }, (_, i) => 24 - i);

test("preview shows only the five latest entries without changing the source list", () => {
  const preview = versionPage(versions, null);
  expect(preview.visible).toEqual([24, 23, 22, 21, 20]);
  expect(preview.hasHistory).toBe(true);
  expect(preview.expanded).toBe(false);
  expect(versions).toHaveLength(24);
});

test("all versions are reachable once across full and partial pages", () => {
  const pages = [1, 2, 3].map(page => versionPage(versions, page));
  expect(pages.map(page => page.visible.length)).toEqual([10, 10, 4]);
  expect(pages.flatMap(page => page.visible)).toEqual(versions);
  expect(versionPage(versions.slice(0, 6), 1).visible).toHaveLength(6);
});

test("short lists need no controls and refreshed lists stay on a valid page", () => {
  expect(versionPage([], null).hasHistory).toBe(false);
  expect(versionPage(versions.slice(0, 5), null).hasHistory).toBe(false);
  const refreshed = versionPage(versions.slice(0, 12), 3);
  expect(refreshed.current).toBe(2);
  expect(refreshed.visible).toEqual([14, 13]);
});
