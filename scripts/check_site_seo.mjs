#!/usr/bin/env node

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";

const siteRoot = resolve(process.argv[2] || "site/_site");
const mapFile = resolve(process.argv[3] || "examples/osm-geo/public/index.html");

function read(path) {
  return readFileSync(path, "utf8");
}

function decodeHtml(value) {
  return String(value)
    .replaceAll("&amp;", "&")
    .replaceAll("&quot;", "\"")
    .replaceAll("&#39;", "'")
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">");
}

function title(html) {
  const value = html.match(/<title>([^<]+)<\/title>/iu)?.[1];
  assert.ok(value, "page must have a title");
  return decodeHtml(value.trim());
}

function meta(html, attribute, key) {
  const escaped = key.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
  const first = new RegExp(`<meta\\s+${attribute}="${escaped}"\\s+content="([^"]*)"`, "iu");
  const reverse = new RegExp(`<meta\\s+content="([^"]*)"\\s+${attribute}="${escaped}"`, "iu");
  const value = html.match(first)?.[1] ?? html.match(reverse)?.[1];
  assert.ok(value, `page must have ${attribute}=${key}`);
  return decodeHtml(value);
}

function canonical(html) {
  const value = html.match(/<link\s+rel="canonical"\s+href="([^"]+)"/iu)?.[1];
  assert.ok(value, "page must have a canonical URL");
  return value;
}

function structuredData(html) {
  const blocks = [...html.matchAll(/<script\s+type="application\/ld\+json">([\s\S]*?)<\/script>/giu)];
  assert.ok(blocks.length, "page must have JSON-LD structured data");
  return blocks.map(([, value]) => JSON.parse(value));
}

function assertSingleH1(html, label) {
  const count = (html.match(/<h1(?:\s[^>]*)?>/giu) || []).length;
  assert.equal(count, 1, `${label} must have exactly one h1`);
}

const home = read(resolve(siteRoot, "index.html"));
const landing = read(resolve(siteRoot, "google-maps-api-alternative/index.html"));
const sitemap = read(resolve(siteRoot, "sitemap.xml"));
const robots = read(resolve(siteRoot, "robots.txt"));
const map = read(mapFile);

const landingTitle = title(landing);
assert.match(landingTitle, /Free Google Maps API Alternative/iu);
assert.ok(landingTitle.length >= 35 && landingTitle.length <= 65, "landing title should remain SERP-sized");
const landingDescription = meta(landing, "name", "description");
assert.ok(
  landingDescription.length >= 110 && landingDescription.length <= 170,
  "landing description should remain useful in search snippets"
);
assert.equal(canonical(landing), "https://rangefind.dev/google-maps-api-alternative/");
assert.equal(meta(landing, "property", "og:url"), canonical(landing));
assert.match(meta(landing, "name", "robots"), /index,follow/iu);
assertSingleH1(landing, "Google Maps alternative landing page");
assert.match(landing, /https:\/\/osm\.rangefind\.dev\//u);
assert.match(landing, /best-effort public service/iu);
assert.match(landing, /© OpenStreetMap contributors/u);
assert.match(landing, /href="\/map\/"/u);

const landingGraph = structuredData(landing).flatMap(value => value["@graph"] || [value]);
assert.ok(landingGraph.some(value => value["@type"] === "SoftwareApplication"));
assert.ok(landingGraph.some(value => value["@type"] === "BreadcrumbList"));

assert.match(home, /href="\/google-maps-api-alternative\/"/u);
assert.match(home, /free Google Maps API alternative/iu);
assert.match(sitemap, /<loc>https:\/\/rangefind\.dev\/google-maps-api-alternative\/<\/loc>/u);
assert.match(sitemap, /<loc>https:\/\/rangefind\.dev\/map\/<\/loc>/u);
assert.match(robots, /Sitemap:\s+https:\/\/rangefind\.dev\/sitemap\.xml/iu);

assert.match(title(map), /Google Maps Search Alternative/iu);
assert.equal(canonical(map), "https://rangefind.dev/map/");
assert.equal(meta(map, "property", "og:url"), canonical(map));
assert.match(meta(map, "name", "robots"), /index,follow/iu);
assertSingleH1(map, "map demo");
assert.match(map, /href="https:\/\/rangefind\.dev\/google-maps-api-alternative\/"/u);
const mapStructuredData = structuredData(map).flatMap(value => value["@graph"] || [value]);
assert.ok(mapStructuredData.some(value => value["@type"] === "WebApplication"));

console.log("[seo] landing page, public index copy, map metadata, structured data, robots, and sitemap passed");

// Check production output including the two demos assembled separately by Pages.
const urls = [...sitemap.matchAll(/<loc>([^<]+)<\/loc>/gu)].map(m => new URL(m[1]));
const pages = new Map();
const titles = new Set();
const descriptions = new Set();
const summary = read(resolve(siteRoot, "llms.txt"));
const full = read(resolve(siteRoot, "llms-full.txt"));
assert.doesNotMatch(full, /npx rangefind (?:build|search|suggest|count|info)\b/u);
assert.doesNotMatch(sitemap, /demo-events|<lastmod>/u);
assert.match(landing, /const maps = await createRangefindMapsAdapter\(engine\)/u);
assert.doesNotMatch(landing, /google_maps_adapter\.js|href="autocomplete\.md"/u);
const profile = "https://xavierjodoin.com/";
const creator = profile + "#person";
for (const guide of [full, summary]) {
  assert.ok(guide.includes("[Xavier Jodoin](" + profile + ")"));
  assert.ok(guide.includes("https://rangefind.dev/about/"));
}
assert.ok(urls.some(url => url.pathname === "/about/"));
assert.ok(home.includes(profile + "projects/rangefind/"));
for (const url of urls) {
  const path = url.pathname;
  assert.equal(url.origin, "https://rangefind.dev");
  assert.ok(!pages.has(path), "duplicate sitemap entry " + path);
  const html = path === "/map/" ? map : path === "/basic/" ?
    read("examples/basic/public/index.html") : read(resolve(siteRoot, path.slice(1), "index.html"));
  pages.set(path, html);
  assert.equal(canonical(html), url.href);
  assertSingleH1(html, path);
  const description = meta(html, "name", "description");
  assert.ok(description && !descriptions.has(description), path);
  assert.ok(!titles.has(title(html)), path);
  titles.add(title(html));
  descriptions.add(description);
  if (path !== "/basic/") {
    structuredData(html);
    assert.doesNotMatch(meta(html, "name", "robots"), /noindex/iu);
  }
  if (path === "/" || path.startsWith("/docs/")) {
    const nodes = structuredData(html).flatMap(schema => schema["@graph"]);
    assert.ok(nodes.some(n => n["@id"] === creator && n.url === profile), path);
    const work = nodes.find(n => n["@type"] === (path === "/" ? "SoftwareApplication" : "TechArticle"));
    assert.equal(work.author["@id"], creator, path);
    assert.ok(html.includes('href="' + profile + '" rel="author"'), path);
  }
  if (path.startsWith("/docs/")) {
    const version = html.match(/<strong>(1\.x[^<]*)<\/strong>/u)?.[1];
    assert.ok(version && full.includes(version + " · " + url.href), path);
    assert.ok(summary.includes("(" + url.href + "): " + version), path);
  }
}
for (const [path, html] of pages) {
  for (const [, href] of html.matchAll(/<a\s[^>]*?href="([^"]+)"/gu)) {
    const link = new URL(href, "https://rangefind.dev" + path);
    if (link.origin !== "https://rangefind.dev") continue;
    const target = pages.get(link.pathname);
    assert.ok(target, path + " links to missing page " + href);
    if (link.hash) assert.ok(target.includes('id="' + decodeURIComponent(link.hash.slice(1)) + '"'), path + " missing anchor " + href);
  }
}
for (const path of ["/google-geocoding-api-alternative/", "/google-distance-matrix-api-alternative/"]) {
  assert.ok(pages.has(path) && home.includes(path) && landing.includes(path));
  assert.ok(summary.includes(path) && full.includes(path));
  assert.match(pages.get(path), /data-example="/u);
}
assert.ok(mapStructuredData.every(node => node.about?.["@type"] !== "Dataset" || node.about.description?.length >= 50));
console.log("[seo] checked", pages.size, "canonical pages, internal links and versioned agent guides");

// Execute the exact functions used in the docs with deterministic local inputs.
// The optional bench/site/check-examples.mjs also tests the public data service.
const { pathToFileURL } = await import("node:url");
for (const name of ["geocode", "matrix"]) {
  const file = resolve(siteRoot, "assets", name + ".js");
  const source = read(file);
  const published = source.replace('import("/map/', 'import("https://rangefind.dev/map/');
  assert.ok(full.includes(published));
  const { example } = await import(pathToFileURL(file));
  if (name === "matrix") {
    const seconds = await example({
      openRouteGraphUrl: async url => {
        assert.equal(url, "https://osm.rangefind.dev/routes/car/monaco/");
        return { matrix: async ({ points }) => {
          assert.equal(points.length, 3);
          return { seconds: [[0, 1, 2], [2, 0, 3], [3, 2, 0]] };
        } };
      }
    });
    assert.equal(seconds[1][2], 3);
  } else {
    let closed = 0;
    const location = { latitude: 42, longitude: -73 };
    const maps = {
      geocode: async () => ({ status: "OK", results: [{ location }] }),
      reverseGeocode: async request => {
        assert.deepEqual(request.location, location);
        return { results: [{ formattedAddress: "Test address" }] };
      }
    };
    const client = { createSearch: async () => ({ osm: { maps }, close() { closed++; } }) };
    assert.deepEqual((await example(client)).nearby, ["Test address"]);
    maps.geocode = async () => ({ status: "ZERO_RESULTS", results: [] });
    assert.equal((await example(client)).matches, 0);
    maps.geocode = async () => { throw Error("offline"); };
    await assert.rejects(example(client), /offline/);
    assert.equal(closed, 3);
  }
}

const legacyGuide = read(resolve(siteRoot, "google-maps-api-alternative/autocomplete.md"));
assert.match(legacyGuide, /^# Autocomplete guide/u);
assert.doesNotMatch(legacyGuide, /\]\((?!https?:|#)[^)]+\)/u);

const cliGuide = read(resolve(siteRoot, "docs/cli-mcp/index.html"));
const mcpVersion = JSON.parse(read("packages/rangefind-mcp/package.json")).version;
for (const pin of ["rangefind@0.6.2", `rangefind-mcp@${mcpVersion}`]) {
  assert.ok(cliGuide.includes(`<!--email_off-->${pin}<!--/email_off-->`));
}

const benchmark = JSON.parse(read("bench/site/results.json"));
const comparison = pages.get("/docs/benchmarks/");
assert.equal(benchmark.documents, 10000);
for (const output of [home, comparison, full]) {
  assert.doesNotMatch(output, /Historical benchmarks|Historical 0\.x measurements|7–66 ms|17 title queries|benchmarkTable/u);
}
const targets = benchmark.results.Rangefind.results.map(({ id, q }) => [id, q]);
assert.equal(new Set(targets.map(([id]) => id)).size, 51);
for (const [name, stats] of Object.entries(benchmark.results)) {
  assert.deepEqual(stats.results.map(({ id, q }) => [id, q]), targets);
  assert.equal(stats.top5, stats.results.filter(row => row.hits.includes(row.id)).length);
  assert.equal(stats.top1, stats.results.filter(row => row.hits[0] === row.id).length);
  for (const key of ["bytes", "coldMs", "warmMs"]) {
    const values = stats.results.map(row => row[key]).sort((a, b) => a - b);
    assert.equal(values[25], stats[key]);
    if (key === "coldMs") assert.equal(values[48], stats.p95Ms);
  }
  for (const output of [home, comparison, full]) {
    assert.ok(output.includes(stats.top5 + "/51") && output.includes(stats.coldMs + " ms"), name);
  }
  const version = name === "Rangefind" ? benchmark.releaseCandidateFor ?? benchmark.versions[name] : benchmark.versions[name];
  assert.ok(full.includes(name + " " + version));
  assert.ok(comparison.includes(stats.bytes.toLocaleString("en-US")));
}
