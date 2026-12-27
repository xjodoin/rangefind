// Zero-dependency builder + asset staging + safe HTML head injection helper
// for rangefind-astro. Prefers native `rangefind-build html`, falls back to a
// built-in HTML crawler + `rangefind-build --input docs.jsonl`, and skips
// rebuilding when content hashes match.

import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, mkdir, mkdtemp, readdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, isAbsolute, join, posix, relative, resolve, sep } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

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
    const req = createRequire(join(resolve(startDir), "package.json"));
    const pkgJson = req.resolve(`${pkg}/package.json`);
    const bin = join(dirname(pkgJson), "bin", BIN_NAME);
    if (existsSync(bin)) return bin;
  } catch {
    // Optional prebuilt platform package is not installed.
  }
  return null;
}

export function findRangefindBuild({ builderPath, startDir = process.cwd() } = {}) {
  const candidates = [];
  if (builderPath) candidates.push(builderPath);
  if (process.env.RANGEFIND_BUILD_BIN) candidates.push(process.env.RANGEFIND_BUILD_BIN);
  const prebuilt = resolvePrebuiltCliBinary(startDir);
  if (prebuilt) candidates.push(prebuilt);

  let dir = resolve(startDir);
  for (;;) {
    candidates.push(join(dir, "rust", "builder", "target", "release", BIN_NAME));
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  candidates.push(BIN_NAME);

  for (const candidate of candidates) {
    if (candidate !== BIN_NAME && !existsSync(candidate)) continue;
    const probe = spawnSync(candidate, ["--help"], { encoding: "utf8" });
    if (probe.error) continue;
    const help = `${probe.stdout || ""}\n${probe.stderr || ""}`;
    return { bin: candidate, supportsHtml: /\bhtml\b/i.test(help) };
  }
  return null;
}

export function isRedirectStubHtml(html) {
  return /<meta\b[^>]*http-equiv\s*=\s*["']?refresh["']?[^>]*>/i.test(html);
}

export function shouldSkipHtmlFile(relPath, html = "") {
  const norm = relPath.split(sep).join("/").toLowerCase();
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

export function extractHtmlDoc(html, urlPath) {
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
  let route = relFile.split(sep).join("/");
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
  return posix.join(norm, route) || "/";
}

async function listHtmlFiles(root, excludeAbsSet) {
  const out = [];
  async function walk(dir) {
    const entries = await readdir(dir, { withFileTypes: true });
    for (const entry of entries) {
      const full = resolve(dir, entry.name);
      if (excludeAbsSet.has(full)) continue;
      if (entry.isDirectory()) await walk(full);
      else if (entry.isFile() && entry.name.toLowerCase().endsWith(".html")) out.push(full);
    }
  }
  await walk(resolve(root));
  out.sort();
  return out;
}

export async function crawlHtmlDir(root, { baseUrl = "/", excludeDirs = [] } = {}) {
  const rootAbs = resolve(root);
  const excludeSet = new Set(excludeDirs.map(d => resolve(isAbsolute(d) ? d : join(rootAbs, d))));
  const files = await listHtmlFiles(rootAbs, excludeSet);
  const docs = [];
  for (const file of files) {
    const rel = relative(rootAbs, file);
    const html = await readFile(file, "utf8");
    if (shouldSkipHtmlFile(rel, html)) continue;
    docs.push(extractHtmlDoc(html, toUrlPath(rel, baseUrl)));
  }
  return { files: files.length, docs };
}

export async function computeBuildHash({ root, excludeDirs = [], baseUrl = "/", config = null, enrich = null } = {}) {
  const rootAbs = resolve(root);
  const excludeSet = new Set(excludeDirs.map(d => resolve(isAbsolute(d) ? d : join(rootAbs, d))));
  const files = await listHtmlFiles(rootAbs, excludeSet);
  const hash = createHash("sha256");
  hash.update(`baseUrl:${baseUrl}\n`);
  hash.update(`config:${JSON.stringify(config ?? null)}\n`);
  if (typeof enrich === "string" && existsSync(enrich)) {
    hash.update(`enrich:${await readFile(enrich, "utf8")}\n`);
  }
  for (const file of files) {
    hash.update(relative(rootAbs, file).split(sep).join("/"));
    hash.update("\0");
    hash.update(await readFile(file));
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
  const mod = await import(pathToFileURL(resolve(enrich)).href);
  if (typeof mod.default === "function") {
    const next = await mod.default(docs, { baseUrl });
    return { docs: Array.isArray(next) ? next : docs, configOverride: mod.config ?? null };
  }
  return { docs, configOverride: mod.config ?? null };
}

export async function buildIndexFromHtml({
  root,
  output,
  baseUrl = "/",
  config = null,
  enrich = null,
  excludeDirs = [],
  builderPath = null,
  incremental = true,
  startDir = dirname(fileURLToPath(import.meta.url))
} = {}) {
  const rootAbs = resolve(root);
  const outAbs = resolve(output);
  const canSkip = incremental && typeof enrich !== "function";
  const buildHash = canSkip
    ? await computeBuildHash({ root: rootAbs, excludeDirs: [...excludeDirs, outAbs], baseUrl, config, enrich })
    : null;

  if (canSkip && existsSync(join(outAbs, "manifest.min.json")) && existsSync(join(outAbs, HASH_FILE))) {
    const previous = (await readFile(join(outAbs, HASH_FILE), "utf8")).trim();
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

  await mkdir(dirname(outAbs), { recursive: true });
  const stageParent = await mkdtemp(join(dirname(outAbs), ".rangefind-stage-"));
  const stagedOut = join(stageParent, "index");
  try {
    let filesCount = 0;
    let docsCount = 0;

    if (builder.supportsHtml && !enrich) {
      const args = ["html", "--input", rootAbs, "--output", stagedOut, "--base-url", baseUrl];
      if (config) {
        const cfgPath = join(stageParent, "config.json");
        await writeFile(cfgPath, JSON.stringify(config));
        args.push("--config", cfgPath);
      }
      execFileSync(builder.bin, args, { stdio: "pipe" });
      const manifest = JSON.parse(await readFile(join(stagedOut, "manifest.min.json"), "utf8"));
      docsCount = Number(manifest.total ?? 0);
      filesCount = docsCount;
    } else {
      const crawled = await crawlHtmlDir(rootAbs, { baseUrl, excludeDirs: [...excludeDirs, outAbs] });
      if (crawled.docs.length === 0) {
        throw new Error(`No indexable HTML documents found under ${rootAbs}`);
      }
      const { docs, configOverride } = await applyEnrich(crawled.docs, enrich, baseUrl);
      const inputJsonl = join(stageParent, "docs.jsonl");
      await writeFile(inputJsonl, docs.map(doc => JSON.stringify(doc)).join("\n"));
      const args = ["--input", inputJsonl, "--output", stagedOut];
      const mergedConfig = config || configOverride ? { ...(configOverride || {}), ...(config || {}) } : null;
      if (mergedConfig) {
        const cfgPath = join(stageParent, "config.json");
        await writeFile(cfgPath, JSON.stringify(mergedConfig));
        args.push("--config", cfgPath);
      }
      execFileSync(builder.bin, args, { stdio: "pipe" });
      filesCount = crawled.files;
      docsCount = docs.length;
    }

    if (buildHash) await writeFile(join(stagedOut, HASH_FILE), buildHash);
    // Clean stale output completely before swapping in the staged build.
    await rm(outAbs, { recursive: true, force: true });
    await rename(stagedOut, outAbs);
    return { skipped: false, files: filesCount, docs: docsCount, output: outAbs, hash: buildHash };
  } finally {
    await rm(stageParent, { recursive: true, force: true });
  }
}

function tryResolve(specifier) {
  try {
    return fileURLToPath(import.meta.resolve(specifier));
  } catch {
    return null;
  }
}

export async function copyRangefindAssets({ destDir, includeCss = true, resolveFn = tryResolve } = {}) {
  const jsSrc = resolveFn("rangefind/element");
  if (!jsSrc) throw new Error('Could not resolve "rangefind/element". Install rangefind >= 1.7.1.');
  const distDir = dirname(jsSrc);

  const cssSrc = includeCss ? (resolveFn("rangefind/element.css") || join(distDir, "rangefind-search.css")) : null;
  const wasmSrc = resolveFn("rangefind/rangefind_wasm.wasm") || join(distDir, "rangefind_wasm.wasm");
  const coreWasmSrc = resolveFn("rangefind/rangefind_core.wasm") || join(distDir, "rangefind_core.wasm");

  await mkdir(destDir, { recursive: true });
  const copied = [];

  await copyFile(jsSrc, join(destDir, "rangefind-search.js"));
  copied.push("rangefind-search.js");

  if (includeCss && cssSrc && existsSync(cssSrc)) {
    await copyFile(cssSrc, join(destDir, "rangefind-search.css"));
    copied.push("rangefind-search.css");
  }
  if (wasmSrc && existsSync(wasmSrc)) {
    await copyFile(wasmSrc, join(destDir, "rangefind_wasm.wasm"));
    copied.push("rangefind_wasm.wasm");
  }
  if (coreWasmSrc && existsSync(coreWasmSrc)) {
    await copyFile(coreWasmSrc, join(destDir, "rangefind_core.wasm"));
    copied.push("rangefind_core.wasm");
  }
  return copied;
}

// Find tag positions outside HTML comments, <script>, <style>, <textarea>, and <pre>.
function scanSafeHtml(html, visitor) {
  const len = html.length;
  let i = 0;
  let rawEndTag = null;
  while (i < len) {
    const lt = html.indexOf("<", i);
    if (lt === -1) break;
    if (rawEndTag) {
      const closeRe = new RegExp(`</${rawEndTag}\\s*>`, "ig");
      closeRe.lastIndex = lt;
      const m = closeRe.exec(html);
      if (!m) break;
      i = m.index + m[0].length;
      rawEndTag = null;
      continue;
    }
    if (html.startsWith("<!--", lt)) {
      const end = html.indexOf("-->", lt + 4);
      i = end === -1 ? len : end + 3;
      continue;
    }
    const gt = html.indexOf(">", lt + 1);
    if (gt === -1) break;
    const rawTag = html.slice(lt, gt + 1);
    const openMatch = rawTag.match(/^<(script|style|textarea|pre)(?=[\s/>])/i);
    const action = visitor(lt, gt + 1, rawTag);
    if (action === "stop") return;
    if (openMatch && !/\/>\s*$/.test(rawTag)) {
      rawEndTag = openMatch[1].toLowerCase();
    }
    i = gt + 1;
  }
}

function escapeRegExp(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Deduplicate Rangefind `<link>` and `<script type="module">` tags outside
 * comments/rawtext/`<pre>` and place one copy of each inside `<head>`.
 */
export function hoistRangefindHeadAssets(html, { cssHref, jsHref, forceCss = false, forceJs = false } = {}) {
  const cssSuffix = cssHref ? escapeRegExp(cssHref) : "rangefind-search\\.css";
  const jsSuffix = jsHref ? escapeRegExp(jsHref) : "rangefind-search\\.js";
  const linkRe = new RegExp(`^<link\\b[^>]*rel=["']?stylesheet["']?[^>]*href=["']([^"']*${cssSuffix})["'][^>]*\\/?>`, "i");
  const scriptOpenRe = new RegExp(`^<script\\b[^>]*src=["']([^"']*${jsSuffix})["'][^>]*>`, "i");

  const removals = [];
  let foundCssHref = forceCss ? cssHref : null;
  let foundJsHref = forceJs ? jsHref : null;
  let headClose = -1;
  let bodyClose = -1;

  scanSafeHtml(html, (start, end, tag) => {
    const lower = tag.toLowerCase();
    if (lower.startsWith("</head")) headClose = start;
    if (lower.startsWith("</body")) bodyClose = start;
    const linkMatch = tag.match(linkRe);
    if (linkMatch) {
      foundCssHref ??= linkMatch[1];
      removals.push([start, end]);
      return;
    }
    const scriptMatch = tag.match(scriptOpenRe);
    if (scriptMatch) {
      foundJsHref ??= scriptMatch[1];
      const closeIdx = html.toLowerCase().indexOf("</script>", end);
      const removeEnd = closeIdx === -1 ? end : closeIdx + "</script>".length;
      removals.push([start, removeEnd]);
    }
  });

  if (!foundCssHref && !foundJsHref) return html;

  let cleaned = html;
  for (let idx = removals.length - 1; idx >= 0; idx--) {
    const [start, end] = removals[idx];
    cleaned = cleaned.slice(0, start) + cleaned.slice(end);
    if (headClose >= end) headClose -= end - start;
    if (bodyClose >= end) bodyClose -= end - start;
  }

  const injected = [];
  if (foundCssHref) injected.push(`<link rel="stylesheet" href="${foundCssHref}">`);
  if (foundJsHref) injected.push(`<script type="module" src="${foundJsHref}"></script>`);
  const block = `${injected.join("\n")}\n`;

  if (headClose !== -1) {
    return cleaned.slice(0, headClose) + block + cleaned.slice(headClose);
  }
  if (bodyClose !== -1) {
    return cleaned.slice(0, bodyClose) + block + cleaned.slice(bodyClose);
  }
  return cleaned + "\n" + block;
}

export async function postProcessHtmlAssets(outDir, { cssHref, jsHref, forceCss = false } = {}) {
  const files = await listHtmlFiles(outDir, new Set());
  for (const file of files) {
    const original = await readFile(file, "utf8");
    const updated = hoistRangefindHeadAssets(original, { cssHref, jsHref, forceCss });
    if (updated !== original) await writeFile(file, updated, "utf8");
  }
}

export async function pathExists(p) {
  try {
    await stat(p);
    return true;
  } catch {
    return false;
  }
}
