"use strict";

const assert = require("node:assert/strict");
const { mkdtemp, readFile, rm, writeFile } = require("node:fs/promises");
const { tmpdir } = require("node:os");
const path = require("node:path");
const test = require("node:test");
const rangefindPlugin = require("../index");
const { computeBuildHash, copyRangefindAssets, shouldSkipHtmlFile } = require("../builder");

test("assetsDir slashes are normalized and CSS is injected in headTags", () => {
  const plugin = rangefindPlugin(
    { siteConfig: { baseUrl: "/docs" } },
    { assetsDir: "/_rf/", theme: true }
  );
  const tags = plugin.injectHtmlTags();
  assert.equal(tags.headTags.length, 1);
  assert.equal(tags.headTags[0].tagName, "link");
  assert.equal(tags.headTags[0].attributes.href, "/docs/_rf/rangefind-search.css");
  assert.equal(tags.postBodyTags.length, 1);
  assert.equal(tags.postBodyTags[0].tagName, "script");
  assert.equal(tags.postBodyTags[0].attributes.src, "/docs/_rf/rangefind-search.js");

  const headless = rangefindPlugin({ siteConfig: { baseUrl: "/" } }, { theme: false });
  assert.equal(headless.injectHtmlTags().headTags, undefined);
});

test("shouldSkipHtmlFile skips 404.html, redirect stubs, and data-rangefind-ignore", () => {
  assert.equal(shouldSkipHtmlFile("404.html", "<html></html>"), true);
  assert.equal(shouldSkipHtmlFile("redirect/index.html", '<meta http-equiv="refresh" content="0;url=/x">'), true);
  assert.equal(shouldSkipHtmlFile("ignored/index.html", '<html data-rangefind-ignore></html>'), true);
  assert.equal(shouldSkipHtmlFile("guide/index.html", "<main>Hello</main>"), false);
});

test("copyRangefindAssets copies JS, CSS, rangefind_wasm.wasm, and optional rangefind_core.wasm", async (t) => {
  const dir = await mkdtemp(path.join(tmpdir(), "rf-docus-assets-"));
  const dest = path.join(dir, "out");
  t.after(() => rm(dir, { recursive: true, force: true }));

  await writeFile(path.join(dir, "rangefind-search.js"), "js");
  await writeFile(path.join(dir, "rangefind-search.css"), "css");
  await writeFile(path.join(dir, "rangefind_wasm.wasm"), "wasm");
  await writeFile(path.join(dir, "rangefind_core.wasm"), "core");

  const map = {
    "rangefind/element": path.join(dir, "rangefind-search.js"),
    "rangefind/element.css": path.join(dir, "rangefind-search.css"),
    "rangefind/rangefind_wasm.wasm": path.join(dir, "rangefind_wasm.wasm"),
    "rangefind/rangefind_core.wasm": path.join(dir, "rangefind_core.wasm")
  };
  const copied = await copyRangefindAssets({ destDir: dest, resolveFn: s => map[s] || null });
  assert.deepEqual(copied.sort(), [
    "rangefind-search.css",
    "rangefind-search.js",
    "rangefind_core.wasm",
    "rangefind_wasm.wasm"
  ]);
  assert.equal(await readFile(path.join(dest, "rangefind_wasm.wasm"), "utf8"), "wasm");
});

test("computeBuildHash reacts to HTML changes", async (t) => {
  const dir = await mkdtemp(path.join(tmpdir(), "rf-docus-hash-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(path.join(dir, "index.html"), "<p>one</p>");
  const h1 = await computeBuildHash({ root: dir, baseUrl: "/" });
  await writeFile(path.join(dir, "index.html"), "<p>two</p>");
  const h2 = await computeBuildHash({ root: dir, baseUrl: "/" });
  assert.notEqual(h1, h2);
});
