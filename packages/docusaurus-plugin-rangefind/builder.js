"use strict";

// Zero-dependency builder + asset staging helper for docusaurus-plugin-rangefind.
// Prefers native `rangefind-build html`, falls back to a built-in HTML crawler +
// `rangefind-build --input docs.jsonl`, skips 404.html/redirect stubs, skips
// rebuilds on matching content hash, and atomically replaces outputDir so stale
// files never survive across builds.

const { execFileSync, spawnSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const fs = require("node:fs");
const fsp = require("node:fs/promises");
const path = require("node:path");
const { pathToFileURL } = require("node:url");

const HASH_FILE = ".rangefind-build-hash";
const BIN_NAME = process.platform === "win32" ? "rangefind-build.exe" : "rangefind-build";
const PLATFORM_CLI_PKGS = {
  "darwin-arm64": "@xjodoin/rangefind-cli-darwin-arm64",
  "darwin-x64": "@xjodoin/rangefind-cli-darwin-x64",
  "linux-x64": "@xjodoin/rangefind-cli-linux-x64-gnu",
  "linux-arm64": "@xjodoin/rangefind-cli-linux-arm64-gnu",
  "win32-x64": "@xjodoin/rangefind-cli-win32-x64-msvc"
};

function resolvePrebuiltCliBinary(startDir) {
  const pkg = PLATFORM_CLI_PKGS[`${process.platform}-${process.arch}`];
  if (!pkg) return null;
  try {
    const pkgJson = require.resolve(`${pkg}/package.json`, { paths: [path.resolve(startDir), __dirname] });
    const bin = path.join(path.dirname(pkgJson), "bin", BIN_NAME);
    if (fs.existsSync(bin)) return bin;
  } catch {
    // Optional prebuilt platform package is not installed.
  }
  return null;
}

function findRangefindBuild({ builderPath, startDir = process.cwd() } = {}) {
  const candidates = [];
  if (builderPath) candidates.push(builderPath);
  if (process.env.RANGEFIND_BUILD_BIN) candidates.push(process.env.RANGEFIND_BUILD_BIN);
  const prebuilt = resolvePrebuiltCliBinary(startDir);
  if (prebuilt) candidates.push(prebuilt);

  let dir = path.resolve(startDir);
  for (;;) {
    candidates.push(path.join(dir, "rust", "builder", "target", "release", BIN_NAME));
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  candidates.push(BIN_NAME);

  for (const candidate of candidates) {
    if (candidate !== BIN_NAME && !fs.existsSync(candidate)) continue;
    const probe = spawnSync(candidate, ["--help"], { encoding: "utf8" });
    if (probe.error) continue;
    const help = `${probe.stdout || ""}\n${probe.stderr || ""}`;
    return { bin: candidate, supportsHtml: /\bhtml\b/i.test(help) };
  }
  return null;
}

function isRedirectStubHtml(html) {
  return /<meta\b[^>]*http-equiv\s*=\s*["']?refresh["']?[^>]*>/i.test(html);
}

function shouldSkipHtmlFile(relPath, html = "") {
  const norm = relPath.split(path.sep).join("/").toLowerCase();
  if (norm === "404.html" || norm.endsWith("/404.html")) return true;
  if (/<(?:html|body)\b[^>]*\bdata-rangefind-ignore\b/i.test(html)) return true;
  if (isRedirectStubHtml(html)) return true;
  return false;
}

function decodeBasicEntities(text) {
  return text
    .replace(/&nbsp;/gi, " ")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&quot;/gi, '"')
    .replace(/&#39;|&apos;/gi, "'")
    .replace(/&#x([0-9a-f]+);/gi, (_, hex) => String.fromCodePoint(parseInt(hex, 16)))
    .replace(/&#(\d+);/g, (_, dec) => String.fromCodePoint(parseInt(dec, 10)))
    .replace(/&amp;/gi, "&");
}

function stripTags(html) {
  return decodeBasicEntities(
    html
      .replace(/<!--[\s\S]*?-->/g, " ")
      .replace(/<(script|style|noscript|template|svg|math|iframe|canvas)\b[\s\S]*?<\/\1\s*>/gi, " ")
      .replace(/<[^>]+>/g, " ")
  ).replace(/\s+/g, " ").trim();
}

function extractHtmlDoc(html, urlPath) {
  const titleMatch = html.match(/<title\b[^>]*>([\s\S]*?)<\/title\s*>/i)
    || html.match(/<h1\b[^>]*>([\s\S]*?)<\/h1\s*>/i);
  const descMatch = html.match(/<meta\b[^>]*name\s*=\s*["']description["'][^>]*content\s*=\s*["']([^"']*)["'][^>]*>/i)
    || html.match(/<meta\b[^>]*content\s*=\s*["']([^"']*)["'][^>]*name\s*=\s*["']description["'][^>]*>/i);
  const mainMatch = html.match(/<main\b[^>]*>([\s\S]*?)<\/main\s*>/i)
    || html.match(/<article\b[^>]*>([\s\S]*?)<\/article\s*>/i)
    || html.match(/<body\b[^>]*>([\s\S]*?)<\/body\s*>/i);
  const region = (mainMatch ? mainMatch[1] : html)
    .replace(/<(nav|aside)\b[\s\S]*?<\/\1\s*>/gi, " ");
  const body = stripTags(region);
  const title = titleMatch ? stripTags(titleMatch[1]) : urlPath;
  const excerpt = descMatch ? decodeBasicEntities(descMatch[1]).trim() : body.slice(0, 240);
  const langMatch = html.match(/<html\b[^>]*\blang\s*=\s*["']([^"']+)["']/i);
  const doc = { id: urlPath, url: urlPath, title, body, excerpt };
  if (langMatch) doc.lang = langMatch[1].trim().toLowerCase().split(/[-_]/)[0];
  return doc;
}

function toUrlPath(relFile, baseUrl) {
  let route = relFile.split(path.sep).join("/");
  if (route === "index.html") route = "";
  else if (route.endsWith("/index.html")) route = route.slice(0, -"index.html".length);
  const base = String(baseUrl || "/");
  if (/^https?:\/\//i.test(base)) {
    const parsed = new URL(base);
    if (!parsed.pathname.endsWith("/")) parsed.pathname += "/";
    return new URL(route, parsed).href;
  }
  const prefix = base.startsWith("/") ? base : `/${base}`;
  const norm = prefix.endsWith("/") ? prefix : `${prefix}/`;
  return path.posix.join(norm, route) || "/";
}

async function listHtmlFiles(root, excludeAbsSet) {
  const out = [];
  async function walk(dir) {
    const entries = await fsp.readdir(dir, { withFileTypes: true });
    for (const entry of entries) {
      const full = path.resolve(dir, entry.name);
      if (excludeAbsSet.has(full)) continue;
      if (entry.isDirectory()) await walk(full);
      else if (entry.isFile() && entry.name.toLowerCase().endsWith(".html")) out.push(full);
    }
  }
  await walk(path.resolve(root));
  out.sort();
  return out;
}

async function crawlHtmlDir(root, { baseUrl = "/", excludeDirs = [] } = {}) {
  const rootAbs = path.resolve(root);
  const excludeSet = new Set(excludeDirs.map(d => path.resolve(path.isAbsolute(d) ? d : path.join(rootAbs, d))));
  const files = await listHtmlFiles(rootAbs, excludeSet);
  const docs = [];
  for (const file of files) {
    const rel = path.relative(rootAbs, file);
    const html = await fsp.readFile(file, "utf8");
    if (shouldSkipHtmlFile(rel, html)) continue;
    docs.push(extractHtmlDoc(html, toUrlPath(rel, baseUrl)));
  }
  return { files: files.length, docs };
}

async function computeBuildHash({ root, excludeDirs = [], baseUrl = "/", config = null, enrich = null } = {}) {
  const rootAbs = path.resolve(root);
  const excludeSet = new Set(excludeDirs.map(d => path.resolve(path.isAbsolute(d) ? d : path.join(rootAbs, d))));
  const files = await listHtmlFiles(rootAbs, excludeSet);
  const hash = createHash("sha256");
  hash.update(`baseUrl:${baseUrl}\n`);
  hash.update(`config:${JSON.stringify(config ?? null)}\n`);
  if (typeof enrich === "string" && fs.existsSync(enrich)) {
    hash.update(`enrich:${await fsp.readFile(enrich, "utf8")}\n`);
  }
  for (const file of files) {
    hash.update(path.relative(rootAbs, file).split(path.sep).join("/"));
    hash.update("\0");
    hash.update(await fsp.readFile(file));
    hash.update("\0");
  }
  return hash.digest("hex");
}

async function applyEnrich(docs, enrich, baseUrl) {
  if (!enrich) return { docs, configOverride: null };
  if (typeof enrich === "function") {
    const next = await enrich(docs, { baseUrl });
    return { docs: Array.isArray(next) ? next : docs, configOverride: null };
  }
  const mod = await import(pathToFileURL(path.resolve(enrich)).href);
  if (typeof mod.default === "function") {
    const next = await mod.default(docs, { baseUrl });
    return { docs: Array.isArray(next) ? next : docs, configOverride: mod.config ?? null };
  }
  return { docs, configOverride: mod.config ?? null };
}

async function buildIndexFromHtml({
  root,
  output,
  baseUrl = "/",
  config = null,
  enrich = null,
  excludeDirs = [],
  builderPath = null,
  incremental = true,
  startDir = __dirname
} = {}) {
  const rootAbs = path.resolve(root);
  const outAbs = path.resolve(output);
  const canSkip = incremental && typeof enrich !== "function";
  const buildHash = canSkip
    ? await computeBuildHash({ root: rootAbs, excludeDirs: [...excludeDirs, outAbs], baseUrl, config, enrich })
    : null;

  if (canSkip && fs.existsSync(path.join(outAbs, "manifest.min.json")) && fs.existsSync(path.join(outAbs, HASH_FILE))) {
    const previous = (await fsp.readFile(path.join(outAbs, HASH_FILE), "utf8")).trim();
    if (previous === buildHash) {
      return { skipped: true, hash: buildHash, output: outAbs };
    }
  }

  const builder = findRangefindBuild({ builderPath, startDir });
  if (!builder) {
    throw new Error(
      "rangefind-build binary not found. Install rangefind-build on PATH, build rust/builder with " +
      "`cargo build --release --manifest-path rust/builder/Cargo.toml`, or set RANGEFIND_BUILD_BIN."
    );
  }

  await fsp.mkdir(path.dirname(outAbs), { recursive: true });
  const stageParent = await fsp.mkdtemp(path.join(path.dirname(outAbs), ".rangefind-stage-"));
  const stagedOut = path.join(stageParent, "index");
  try {
    let filesCount = 0;
    let docsCount = 0;

    if (builder.supportsHtml && !enrich) {
      const args = ["html", "--input", rootAbs, "--output", stagedOut, "--base-url", baseUrl];
      if (config) {
        const cfgPath = path.join(stageParent, "config.json");
        await fsp.writeFile(cfgPath, JSON.stringify(config));
        args.push("--config", cfgPath);
      }
      execFileSync(builder.bin, args, { stdio: "pipe" });
      const manifest = JSON.parse(await fsp.readFile(path.join(stagedOut, "manifest.min.json"), "utf8"));
      docsCount = Number(manifest.total ?? 0);
      filesCount = docsCount;
    } else {
      const crawled = await crawlHtmlDir(rootAbs, { baseUrl, excludeDirs: [...excludeDirs, outAbs] });
      if (crawled.docs.length === 0) {
        throw new Error(`No indexable HTML documents found under ${rootAbs}`);
      }
      const { docs, configOverride } = await applyEnrich(crawled.docs, enrich, baseUrl);
      const inputJsonl = path.join(stageParent, "docs.jsonl");
      await fsp.writeFile(inputJsonl, docs.map(doc => JSON.stringify(doc)).join("\n"));
      const args = ["--input", inputJsonl, "--output", stagedOut];
      const mergedConfig = config || configOverride ? { ...(configOverride || {}), ...(config || {}) } : null;
      if (mergedConfig) {
        const cfgPath = path.join(stageParent, "config.json");
        await fsp.writeFile(cfgPath, JSON.stringify(mergedConfig));
        args.push("--config", cfgPath);
      }
      execFileSync(builder.bin, args, { stdio: "pipe" });
      filesCount = crawled.files;
      docsCount = docs.length;
    }

    if (buildHash) await fsp.writeFile(path.join(stagedOut, HASH_FILE), buildHash);
    // Clean stale files in outputDir completely before moving staged build in.
    await fsp.rm(outAbs, { recursive: true, force: true });
    await fsp.rename(stagedOut, outAbs);
    return { skipped: false, files: filesCount, docs: docsCount, output: outAbs, hash: buildHash };
  } finally {
    await fsp.rm(stageParent, { recursive: true, force: true });
  }
}

function tryResolve(specifier) {
  try {
    return require.resolve(specifier);
  } catch {
    return null;
  }
}

async function copyRangefindAssets({ destDir, includeCss = true, resolveFn = tryResolve } = {}) {
  const jsSrc = resolveFn("rangefind/element");
  if (!jsSrc) throw new Error('Could not resolve "rangefind/element". Install rangefind >= 1.7.1.');
  const distDir = path.dirname(jsSrc);

  const cssSrc = includeCss ? (resolveFn("rangefind/element.css") || path.join(distDir, "rangefind-search.css")) : null;
  const wasmSrc = resolveFn("rangefind/rangefind_wasm.wasm") || path.join(distDir, "rangefind_wasm.wasm");
  const coreWasmSrc = resolveFn("rangefind/rangefind_core.wasm") || path.join(distDir, "rangefind_core.wasm");

  await fsp.mkdir(destDir, { recursive: true });
  const copied = [];

  await fsp.copyFile(jsSrc, path.join(destDir, "rangefind-search.js"));
  copied.push("rangefind-search.js");

  if (includeCss && cssSrc && fs.existsSync(cssSrc)) {
    await fsp.copyFile(cssSrc, path.join(destDir, "rangefind-search.css"));
    copied.push("rangefind-search.css");
  }
  if (wasmSrc && fs.existsSync(wasmSrc)) {
    await fsp.copyFile(wasmSrc, path.join(destDir, "rangefind_wasm.wasm"));
    copied.push("rangefind_wasm.wasm");
  }
  if (coreWasmSrc && fs.existsSync(coreWasmSrc)) {
    await fsp.copyFile(coreWasmSrc, path.join(destDir, "rangefind_core.wasm"));
    copied.push("rangefind_core.wasm");
  }
  return copied;
}

module.exports = {
  findRangefindBuild,
  isRedirectStubHtml,
  shouldSkipHtmlFile,
  extractHtmlDoc,
  crawlHtmlDir,
  computeBuildHash,
  buildIndexFromHtml,
  copyRangefindAssets
};
