// Unit tests for rangefind-astro helpers (no Astro CLI or native binary needed).
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { buildElementAttrs, normalizeBaseUrl, toKebab } from "../src/attrs.js";
import {
  computeBuildHash,
  copyRangefindAssets,
  hoistRangefindHeadAssets,
  shouldSkipHtmlFile
} from "../src/builder.js";

test("toKebab and buildElementAttrs normalize props faithfully", () => {
  assert.equal(toKebab("pageSize"), "page-size");
  assert.equal(toKebab("suggestTextClass"), "suggest-text-class");
  const attrs = buildElementAttrs({
    src: "/docs/rangefind/",
    placeholder: "Find",
    pageSize: 5,
    highlight: false,
    router: true,
    suggestCountClass: "text-xs",
    unknownProp: "ignored"
  });
  assert.deepEqual(attrs, {
    src: "/docs/rangefind/",
    placeholder: "Find",
    "page-size": "5",
    highlight: "false",
    router: "",
    "suggest-count-class": "text-xs"
  });
});

test("normalizeBaseUrl derives base from config.base and config.site", () => {
  assert.equal(normalizeBaseUrl("/docs"), "/docs/");
  assert.equal(normalizeBaseUrl(undefined, "https://example.com/blog"), "https://example.com/blog/");
  assert.equal(normalizeBaseUrl(undefined, undefined), "/");
});

test("shouldSkipHtmlFile skips 404, redirect stubs, and data-rangefind-ignore", () => {
  assert.equal(shouldSkipHtmlFile("404.html", "<html></html>"), true);
  assert.equal(shouldSkipHtmlFile("docs/404.html", "<html></html>"), true);
  assert.equal(shouldSkipHtmlFile("old/index.html", '<meta http-equiv="refresh" content="0;url=/new/">'), true);
  assert.equal(shouldSkipHtmlFile("hidden/index.html", '<body data-rangefind-ignore></body>'), true);
  assert.equal(shouldSkipHtmlFile("about/index.html", "<html><body>Hi</body></html>"), false);
});

test("hoistRangefindHeadAssets moves CSS to <head>, dedupes scripts, and ignores comments/<pre>", () => {
  const html = [
    "<!doctype html><html><head><title>Test</title></head><body>",
    '<!-- </head><script type="module" src="/_rangefind/rangefind-search.js"></script> -->',
    "<pre><code>&lt;/head&gt;</code></pre>",
    '<link rel="stylesheet" href="/_rangefind/rangefind-search.css">',
    '<script type="module" src="/_rangefind/rangefind-search.js"></script>',
    '<link rel="stylesheet" href="/_rangefind/rangefind-search.css">',
    '<script type="module" src="/_rangefind/rangefind-search.js"></script>',
    "<rangefind-search></rangefind-search></body></html>"
  ].join("\n");
  const out = hoistRangefindHeadAssets(html, {
    cssHref: "/_rangefind/rangefind-search.css",
    jsHref: "/_rangefind/rangefind-search.js"
  });
  const head = out.slice(0, out.indexOf("</head>"));
  const body = out.slice(out.indexOf("<body>"));
  assert.equal((head.match(/rangefind-search\.css/g) || []).length, 1);
  assert.equal((head.match(/rangefind-search\.js/g) || []).length, 1);
  assert.equal((body.match(/<link[^>]*rangefind-search\.css/g) || []).length, 0);
  // Comment stayed intact.
  assert.ok(body.includes("<!-- </head>"));
});

test("copyRangefindAssets copies JS, CSS, rangefind_wasm.wasm, and optional rangefind_core.wasm", async t => {
  const dir = await mkdtemp(join(tmpdir(), "rf-astro-assets-"));
  const dest = join(dir, "out");
  t.after(() => rm(dir, { recursive: true, force: true }));

  await writeFile(join(dir, "rangefind-search.js"), "js");
  await writeFile(join(dir, "rangefind-search.css"), "css");
  await writeFile(join(dir, "rangefind_wasm.wasm"), "wasm");
  await writeFile(join(dir, "rangefind_core.wasm"), "core");

  const map = {
    "rangefind/element": join(dir, "rangefind-search.js"),
    "rangefind/element.css": join(dir, "rangefind-search.css"),
    "rangefind/rangefind_wasm.wasm": join(dir, "rangefind_wasm.wasm"),
    "rangefind/rangefind_core.wasm": join(dir, "rangefind_core.wasm")
  };
  const copied = await copyRangefindAssets({ destDir: dest, resolveFn: s => map[s] || null });
  assert.deepEqual(copied.sort(), [
    "rangefind-search.css",
    "rangefind-search.js",
    "rangefind_core.wasm",
    "rangefind_wasm.wasm"
  ]);
  assert.equal(await readFile(join(dest, "rangefind_core.wasm"), "utf8"), "core");
});

test("computeBuildHash changes when HTML content changes", async t => {
  const dir = await mkdtemp(join(tmpdir(), "rf-astro-hash-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, "index.html"), "<h1>A</h1>");
  const h1 = await computeBuildHash({ root: dir, baseUrl: "/" });
  const h2 = await computeBuildHash({ root: dir, baseUrl: "/" });
  assert.equal(h1, h2);
  await writeFile(join(dir, "index.html"), "<h1>B</h1>");
  const h3 = await computeBuildHash({ root: dir, baseUrl: "/" });
  assert.notEqual(h1, h3);
});
