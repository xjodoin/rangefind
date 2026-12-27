// Unit tests for the pure markup builder (no Eleventy, no DOM).
import assert from "node:assert/strict";
import test from "node:test";
import {
  renderSearchMarkup,
  toKebab,
  escapeAttr,
  KNOWN_ATTRS
} from "../src/render_markup.js";
import { copyRangefindAssets, hoistRangefindHeadAssets, shouldSkipHtmlFile } from "../src/builder.js";
import { derivePrefixDefaults } from "../index.js";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

test("toKebab normalizes camelCase and snake_case", () => {
  assert.equal(toKebab("pageSize"), "page-size");
  assert.equal(toKebab("min_length"), "min-length");
  assert.equal(toKebab("inputClass"), "input-class");
  assert.equal(toKebab("src"), "src");
});

test("escapeAttr escapes HTML-significant characters", () => {
  assert.equal(escapeAttr('a"b<c>&d'), "a&quot;b&lt;c&gt;&amp;d");
});

test("defaults produce script + element, no theme link", () => {
  const html = renderSearchMarkup({}, { src: "/rangefind/", assetsBase: "/_rangefind" });
  assert.ok(!html.includes("<link"), "no stylesheet without theme");
  assert.match(html, /<script type="module" src="\/_rangefind\/rangefind-search\.js"><\/script>/);
  assert.match(html, /<rangefind-search src="\/rangefind\/"><\/rangefind-search>/);
});

test("theme:true adds the stylesheet link", () => {
  const html = renderSearchMarkup({ theme: true }, { assetsBase: "/assets/rf" });
  assert.match(html, /<link rel="stylesheet" href="\/assets\/rf\/rangefind-search\.css">/);
  assert.match(html, /src="\/assets\/rf\/rangefind-search\.js"/);
});

test("plugin default theme applies when arg omits it", () => {
  const html = renderSearchMarkup({}, { theme: true });
  assert.ok(html.includes("<link rel=\"stylesheet\""), "plugin-level theme default honored");
});

test("per-call src/assetsBase override plugin defaults", () => {
  const html = renderSearchMarkup(
    { src: "/docs/rangefind/", assetsBase: "/static" },
    { src: "/rangefind/", assetsBase: "/_rangefind" }
  );
  assert.match(html, /<rangefind-search src="\/docs\/rangefind\/"/);
  assert.match(html, /src="\/static\/rangefind-search\.js"/);
});

test("assetsBase trailing slash is normalized", () => {
  const html = renderSearchMarkup({}, { assetsBase: "/_rangefind/" });
  assert.match(html, /src="\/_rangefind\/rangefind-search\.js"/);
  assert.ok(!html.includes("_rangefind//"), "no doubled slash");
});

test("config + class attributes are normalized to kebab and escaped", () => {
  const html = renderSearchMarkup(
    { placeholder: 'Find "stuff"', pageSize: 5, inputClass: "w-full border", markClass: "bg-yellow-200" },
    {}
  );
  assert.match(html, /placeholder="Find &quot;stuff&quot;"/);
  assert.match(html, /page-size="5"/);
  assert.match(html, /input-class="w-full border"/);
  assert.match(html, /mark-class="bg-yellow-200"/);
});

test("boolean true renders a bare attribute; false renders name=\"false\"", () => {
  const on = renderSearchMarkup({ router: true, hotkey: true }, {});
  assert.match(on, /<rangefind-search src="[^"]*" router hotkey>/);
  const off = renderSearchMarkup({ highlight: false }, {});
  assert.match(off, /highlight="false"/);
});

test("unknown attribute names are dropped, not invented", () => {
  const warnings = [];
  const orig = console.warn;
  console.warn = (msg) => warnings.push(msg);
  try {
    const html = renderSearchMarkup({ notARealAttr: "x", placeholder: "ok" }, {});
    assert.ok(!html.includes("not-a-real-attr"), "unknown attr not rendered");
    assert.match(html, /placeholder="ok"/);
    assert.equal(warnings.length, 1);
  } finally {
    console.warn = orig;
  }
});

test("KNOWN_ATTRS covers the documented vocabulary", () => {
  for (const name of [
    "src", "page-size", "highlight", "input-class", "mark-class", "empty-text",
    "suggest-text-class", "suggest-count-class"
  ]) {
    assert.ok(KNOWN_ATTRS.has(name), `${name} recognized`);
  }
  assert.equal(escapeAttr("a'b"), "a&#39;b");
});

test("derivePrefixDefaults honors pathPrefix", () => {
  assert.deepEqual(derivePrefixDefaults("/docs/"), {
    baseUrl: "/docs/",
    src: "/docs/rangefind/",
    assetsBase: "/docs/_rangefind"
  });
  assert.deepEqual(derivePrefixDefaults("/"), {
    baseUrl: "/",
    src: "/rangefind/",
    assetsBase: "/_rangefind"
  });
});

test("hoistRangefindHeadAssets moves CSS to <head> and dedupes module scripts", () => {
  const html = [
    "<html><head><title>x</title></head><body>",
    '<link rel="stylesheet" href="/_rangefind/rangefind-search.css">',
    '<script type="module" src="/_rangefind/rangefind-search.js"></script>',
    '<link rel="stylesheet" href="/_rangefind/rangefind-search.css">',
    '<script type="module" src="/_rangefind/rangefind-search.js"></script>',
    "<rangefind-search></rangefind-search></body></html>"
  ].join("\n");
  const out = hoistRangefindHeadAssets(html);
  const head = out.slice(0, out.indexOf("</head>"));
  const body = out.slice(out.indexOf("<body>"));
  assert.equal((head.match(/rangefind-search\.css/g) || []).length, 1);
  assert.equal((head.match(/rangefind-search\.js/g) || []).length, 1);
  assert.ok(!body.includes("rangefind-search.css"));
  assert.ok(!body.includes("<script"));
});

test("shouldSkipHtmlFile and copyRangefindAssets behave correctly", async t => {
  assert.equal(shouldSkipHtmlFile("404.html", ""), true);
  assert.equal(shouldSkipHtmlFile("redir/index.html", '<meta http-equiv="refresh" content="0;url=/">'), true);
  assert.equal(shouldSkipHtmlFile("ok/index.html", "<main>Hi</main>"), false);

  const dir = await mkdtemp(join(tmpdir(), "rf-11ty-assets-"));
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
  assert.equal(await readFile(join(dest, "rangefind_wasm.wasm"), "utf8"), "wasm");
});
