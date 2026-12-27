#!/usr/bin/env node
// Unified reproducible competitive benchmark suite for Rangefind, Orama, and Pagefind.
//
// Default inputs live in bench/competitive/work/ (never deleted by this script).
// Example:
//   node bench/competitive/run.mjs
//   node bench/competitive/run.mjs --reuse-indexes --limit 50 --mode node
//   node bench/competitive/run.mjs --engines rangefind,orama,pagefind --orama-title-boost 5

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  cpSync,
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { cpus, homedir, tmpdir } from "node:os";
import { dirname, extname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { brotliCompressSync, constants as zlibConstants, gzipSync } from "node:zlib";

const here = dirname(fileURLToPath(import.meta.url));
const repoDir = resolve(here, "../..");

const ALREADY_COMPRESSED_EXTS = new Set([".gz", ".br", ".zst", ".woff2", ".png", ".jpg", ".jpeg", ".webp", ".zip"]);
const CONTENT_TYPES = {
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".wasm": "application/wasm",
  ".json": "application/json; charset=utf-8",
  ".html": "text/html; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
  ".svg": "image/svg+xml",
};

function parseArgs(argv) {
  const opts = {
    corpus: resolve(here, "work/rf-docs.jsonl"),
    queries: resolve(here, "work/queries.json"),
    config: resolve(here, "work/rf.config.json"),
    outJson: resolve(here, "results.json"),
    outMd: resolve(here, "results.md"),
    engines: ["rangefind", "orama", "pagefind"],
    mode: "auto", // auto | browser | node
    rangefindReader: "auto", // auto | wasm | cli
    limit: 0,
    reuseIndexes: false,
    oramaTitleBoost: 5,
    oramaBodyBoost: 1,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = () => {
      const val = argv[++i];
      if (val === undefined) throw new Error(`Missing value for ${arg}`);
      return val;
    };
    if (arg === "--help" || arg === "-h") {
      opts.help = true;
    } else if (arg === "--corpus") {
      opts.corpus = resolve(next());
    } else if (arg === "--queries") {
      opts.queries = resolve(next());
    } else if (arg === "--config") {
      opts.config = resolve(next());
    } else if (arg === "--out-json") {
      opts.outJson = resolve(next());
    } else if (arg === "--out-md") {
      opts.outMd = resolve(next());
    } else if (arg === "--engines") {
      opts.engines = next().split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
    } else if (arg === "--mode") {
      opts.mode = next().toLowerCase();
    } else if (arg === "--rangefind-reader") {
      opts.rangefindReader = next().toLowerCase();
    } else if (arg === "--limit") {
      opts.limit = Number(next());
      if (!Number.isFinite(opts.limit) || opts.limit < 0) throw new Error("Invalid --limit");
    } else if (arg === "--reuse-indexes" || arg === "--skip-build") {
      opts.reuseIndexes = true;
    } else if (arg === "--orama-title-boost") {
      opts.oramaTitleBoost = Number(next());
    } else if (arg === "--orama-body-boost") {
      opts.oramaBodyBoost = Number(next());
    } else if (arg.startsWith("--")) {
      console.warn(`[bench] ignoring unrecognized flag: ${arg}`);
    }
  }
  return opts;
}

function usage() {
  console.log(`Usage: node bench/competitive/run.mjs [options]
  --corpus <path>             JSONL corpus (default: bench/competitive/work/rf-docs.jsonl)
  --queries <path>            JSON queries [{q,target}] (default: bench/competitive/work/queries.json)
  --config <path>             Rangefind builder config (default: bench/competitive/work/rf.config.json)
  --out-json <path>           JSON output (default: bench/competitive/results.json)
  --out-md <path>             Markdown table output (default: bench/competitive/results.md)
  --engines <list>            Comma-separated: rangefind,orama,pagefind
  --mode <auto|browser|node>  Query execution environment (default: auto)
  --rangefind-reader <mode>   auto | wasm | cli (rangefind-rs)
  --limit <n>                 Limit number of queries (0 = all)
  --reuse-indexes             Reuse existing indexes in bench/competitive/work/ when present
  --orama-title-boost <n>     Orama title boost (default: 5)
  --orama-body-boost <n>      Orama body boost (default: 1)`);
}

function contentTypeFor(path) {
  return CONTENT_TYPES[extname(path).toLowerCase()] || "application/octet-stream";
}

function readJsonSafe(path) {
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch {
    return null;
  }
}

function parseRangeHeader(header, totalLength) {
  if (!header) return null;
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (match[1] === "" && match[2] === "")) return { invalid: true };
  let start;
  let end;
  if (match[1] === "") {
    const suffix = Number(match[2]);
    if (!Number.isFinite(suffix) || suffix <= 0) return { invalid: true };
    start = Math.max(0, totalLength - suffix);
    end = totalLength - 1;
  } else {
    start = Number(match[1]);
    end = match[2] === "" ? totalLength - 1 : Number(match[2]);
  }
  if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || start >= totalLength || end < start) {
    return { invalid: true };
  }
  return { start, end: Math.min(end, totalLength - 1) };
}

function compressedSizes(filePath, bytes, cache, isFull) {
  const ext = extname(filePath).toLowerCase();
  if (ALREADY_COMPRESSED_EXTS.has(ext)) {
    return { gzip: bytes.length, brotli: bytes.length };
  }
  if (isFull && cache.has(filePath)) return cache.get(filePath);
  const sizes = {
    gzip: gzipSync(bytes, { level: 6 }).length,
    brotli: brotliCompressSync(bytes, {
      params: { [zlibConstants.BROTLI_PARAM_QUALITY]: 5 },
    }).length,
  };
  if (isFull) cache.set(filePath, sizes);
  return sizes;
}

function measureDirSize(targetPath) {
  let raw = 0;
  let gzip = 0;
  const visit = current => {
    const st = statSync(current);
    if (st.isDirectory()) {
      for (const entry of readdirSync(current)) visit(join(current, entry));
      return;
    }
    if (!st.isFile()) return;
    raw += st.size;
    if (ALREADY_COMPRESSED_EXTS.has(extname(current).toLowerCase())) {
      gzip += st.size;
    } else {
      gzip += gzipSync(readFileSync(current), { level: 6 }).length;
    }
  };
  visit(targetPath);
  return { raw, gzip };
}

function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(sorted.length * p) - 1));
  return +sorted[idx].toFixed(3);
}

function rankingMetrics(rows, k = 10) {
  if (!rows.length) return { recall10: null, mrr10: null, ndcg10: null };
  let hits = 0;
  let mrrSum = 0;
  let ndcgSum = 0;
  for (const row of rows) {
    const top = row.hits.slice(0, k);
    const rank = top.indexOf(String(row.target));
    if (rank !== -1) {
      hits += 1;
      mrrSum += 1 / (rank + 1);
      ndcgSum += 1 / Math.log2(rank + 2);
    }
  }
  return {
    recall10: +(hits / rows.length).toFixed(4),
    mrr10: +(mrrSum / rows.length).toFixed(4),
    ndcg10: +(ndcgSum / rows.length).toFixed(4),
  };
}

function formatBytes(bytes) {
  if (bytes == null) return "—";
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

function formatNum(val, suffix = "") {
  return val == null ? "—" : `${val}${suffix}`;
}

function toMarkdown(report) {
  const lines = [
    `# Competitive Benchmark (${report.corpus}, ${report.docs} docs, ${report.queries} queries)`,
    "",
    `- Measured: ${report.measuredAt}`,
    `- Mode: ${report.mode}`,
    `- CPU: ${report.cpu}`,
    `- Node: ${report.node}${report.browser ? ` · Browser: ${report.browser}` : ""}`,
    `- Orama boost: \`title: ${report.oramaBoost.title}, body: ${report.oramaBoost.body}\``,
    `- Corpus SHA-256: \`${report.corpusSHA256}\``,
    "",
    "| Engine | Mode | Build (ms) | Index raw | Index gzip | Cold p50 | Cold p95 | Warm p50 | Warm p95 | Cold reqs | Cold raw | Cold gzip | Recall@10 | MRR@10 | NDCG@10 |",
    "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
  ];
  for (const [name, row] of Object.entries(report.engines)) {
    const version = report.versions[name] ? ` ${report.versions[name]}` : "";
    lines.push(
      `| ${name}${version} | ${row.queryMode} | ${formatNum(row.buildMs)} | ${formatBytes(row.indexBytes?.raw)} | ${formatBytes(row.indexBytes?.gzip)} | ` +
      `${formatNum(row.coldMsP50, " ms")} | ${formatNum(row.coldMsP95, " ms")} | ${formatNum(row.warmMsP50, " ms")} | ${formatNum(row.warmMsP95, " ms")} | ` +
      `${formatNum(row.coldRequestsP50)} | ${formatBytes(row.coldBytesRawP50)} | ${formatBytes(row.coldBytesGzipP50)} | ` +
      `${formatNum(row.recall10)} | ${formatNum(row.mrr10)} | ${formatNum(row.ndcg10)} |`
    );
  }
  lines.push("");
  return lines.join("\n");
}

function findRangefindBuilder() {
  const bin = process.platform === "win32" ? "rangefind-build.exe" : "rangefind-build";
  const prebuilt = resolve(repoDir, "rust/builder/target/release", bin);
  if (existsSync(prebuilt)) return { type: "bin", path: prebuilt };
  return { type: "cargo", manifest: resolve(repoDir, "rust/builder/Cargo.toml") };
}

function findRangefindCli() {
  const bin = process.platform === "win32" ? "rangefind-rs.exe" : "rangefind-rs";
  for (const candidate of [
    resolve(repoDir, "rust/target/release", bin),
    resolve(repoDir, "rust/rangefind/target/release", bin),
  ]) {
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

function sanitizeRangefindConfig(configPath, corpusPath, outputPath) {
  const raw = readJsonSafe(configPath) || {};
  const { targetPostingsPerDoc: _legacy, ...rest } = raw;
  return { ...rest, input: corpusPath, output: outputPath };
}

function createStaticRangeServer(roots) {
  const sizeCache = new Map();
  let stats = { rawBytes: 0, gzipBytes: 0, brotliBytes: 0, requests: 0 };

  const server = createServer((req, res) => {
    const pathname = new URL(req.url, "http://127.0.0.1").pathname;
    if (pathname === "/") {
      res.setHeader("Content-Type", "text/html; charset=utf-8");
      return res.end("<!doctype html><title>Rangefind Competitive Bench</title>");
    }
    if (pathname === "/__stats") {
      res.setHeader("Content-Type", "application/json; charset=utf-8");
      return res.end(JSON.stringify(stats));
    }
    if (pathname === "/favicon.ico") return res.writeHead(204).end();

    let resolved = null;
    for (const [mount, dir] of roots) {
      if (pathname === mount || pathname.startsWith(mount + "/")) {
        const rel = pathname.slice(mount.length).replace(/^\/+/, "");
        const candidate = resolve(dir, rel);
        if (candidate.startsWith(resolve(dir)) && existsSync(candidate)) {
          resolved = candidate;
          break;
        }
      }
    }
    if (!resolved) return res.writeHead(404).end();

    try {
      const content = readFileSync(resolved);
      res.setHeader("Accept-Ranges", "bytes");
      res.setHeader("Content-Type", contentTypeFor(resolved));

      const range = parseRangeHeader(req.headers.range, content.length);
      if (range?.invalid) {
        res.setHeader("Content-Range", `bytes */${content.length}`);
        return res.writeHead(416).end();
      }
      const isFull = !range;
      const slice = range ? content.subarray(range.start, range.end + 1) : content;
      if (range) {
        res.statusCode = 206;
        res.setHeader("Content-Range", `bytes ${range.start}-${range.end}/${content.length}`);
      }
      res.setHeader("Content-Length", String(slice.length));
      const wire = compressedSizes(resolved, slice, sizeCache, isFull);
      stats.rawBytes += slice.length;
      stats.gzipBytes += wire.gzip;
      stats.brotliBytes += wire.brotli;
      stats.requests += 1;
      res.end(slice);
    } catch {
      res.writeHead(500).end();
    }
  });

  return {
    server,
    resetStats() {
      stats = { rawBytes: 0, gzipBytes: 0, brotliBytes: 0, requests: 0 };
    },
    getStats() {
      return { ...stats };
    },
  };
}

function summarizeEngine(buildMs, indexBytes, rows, queryMode, note) {
  const quality = rankingMetrics(rows, 10);
  const coldMs = rows.map(r => r.coldMs).filter(v => v != null);
  const warmMs = rows.map(r => r.warmMs).filter(v => v != null);
  const coldReqs = rows.map(r => r.requests).filter(v => v != null);
  const rawBytes = rows.map(r => r.rawBytes).filter(v => v != null);
  const gzipBytes = rows.map(r => r.gzipBytes).filter(v => v != null);
  const brotliBytes = rows.map(r => r.brotliBytes).filter(v => v != null);

  return {
    queryMode,
    ...(note ? { note } : {}),
    buildMs: buildMs == null ? null : +buildMs.toFixed(1),
    indexBytes,
    indexMB: +(indexBytes.raw / (1024 * 1024)).toFixed(2),
    indexGzipMB: +(indexBytes.gzip / (1024 * 1024)).toFixed(2),
    coldMsP50: percentile(coldMs, 0.5),
    coldMsP95: percentile(coldMs, 0.95),
    warmMsP50: percentile(warmMs, 0.5),
    warmMsP95: percentile(warmMs, 0.95),
    coldRequestsP50: percentile(coldReqs, 0.5),
    coldRequestsP95: percentile(coldReqs, 0.95),
    coldBytesRawP50: percentile(rawBytes, 0.5),
    coldBytesRawP95: percentile(rawBytes, 0.95),
    coldBytesGzipP50: percentile(gzipBytes, 0.5),
    coldBytesGzipP95: percentile(gzipBytes, 0.95),
    coldBytesBrotliP50: percentile(brotliBytes, 0.5),
    coldBytesBrotliP95: percentile(brotliBytes, 0.95),
    ...quality,
  };
}

function normalizeId(raw, urlToId) {
  if (raw == null) return "";
  const str = String(raw);
  if (urlToId.has(str)) return urlToId.get(str);
  const stripped = str.replace(/^\/+|\/+$/g, "");
  if (urlToId.has("/" + stripped)) return urlToId.get("/" + stripped);
  if (urlToId.has(stripped)) return urlToId.get(stripped);
  return stripped;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) return usage();

  const corpusRaw = readFileSync(opts.corpus, "utf8").trim();
  const docs = corpusRaw.split("\n").map(line => {
    const row = JSON.parse(line);
    return {
      id: String(row.id),
      title: String(row.title || ""),
      url: String(row.url || `/${row.id}`),
      body: String(row.body || ""),
    };
  });
  const urlToId = new Map();
  for (const doc of docs) {
    urlToId.set(doc.id, doc.id);
    urlToId.set(doc.url, doc.id);
    urlToId.set("/" + doc.id, doc.id);
  }

  let queries = JSON.parse(readFileSync(opts.queries, "utf8")).map(item => ({
    q: String(item.q),
    target: String(item.target),
  }));
  if (opts.limit > 0) queries = queries.slice(0, opts.limit);

  const oramaBoost = { title: opts.oramaTitleBoost, body: opts.oramaBodyBoost };
  const workTmp = mkdtempSync(join(tmpdir(), "rf-competitive-"));
  const clientDir = join(workTmp, "client");
  const oramaBrowserDir = join(here, "node_modules/@orama/orama/dist/browser");
  const miniSearchEsDir = join(here, "node_modules/minisearch/dist/es");
  const flexSearchDistDir = join(here, "node_modules/flexsearch/dist");

  const distDir = resolve(repoDir, "dist");
  const hasDistWasm = existsSync(join(distDir, "rangefind_wasm.mjs")) && existsSync(join(distDir, "rangefind_wasm.wasm"));
  const hasCoreWasm = existsSync(join(distDir, "rangefind_core.wasm"));
  let browser = null;
  let serverObj = null;

  try {
    const versions = {
      rangefind: readJsonSafe(join(repoDir, "package.json"))?.version || "unknown",
      orama: readJsonSafe(join(here, "node_modules/@orama/orama/package.json"))?.version || "unknown",
      pagefind: readJsonSafe(join(here, "node_modules/pagefind/package.json"))?.version || "unknown",
      minisearch: readJsonSafe(join(here, "node_modules/minisearch/package.json"))?.version || "unknown",
      flexsearch: readJsonSafe(join(here, "node_modules/flexsearch/package.json"))?.version || "unknown",
    };

    const indexDirs = {};
    const buildTimes = {};
    const indexSizes = {};
    const existingWork = resolve(here, "work");

    // 1. Prepare Rangefind index.
    if (opts.engines.includes("rangefind")) {
      const existingRf = join(existingWork, "rangefind");
      if (opts.reuseIndexes && existsSync(join(existingRf, "manifest.json"))) {
        indexDirs.rangefind = existingRf;
        buildTimes.rangefind = null;
      } else {
        const outDir = join(workTmp, "rangefind");
        const cfgPath = join(workTmp, "rf.config.json");
        writeFileSync(cfgPath, JSON.stringify(sanitizeRangefindConfig(opts.config, opts.corpus, outDir)));
        const builder = findRangefindBuilder();
        const t0 = performance.now();
        if (builder.type === "bin") {
          execFileSync(builder.path, ["--input", opts.corpus, "--output", outDir, "--config", cfgPath], {
            stdio: "inherit",
          });
        } else {
          execFileSync("cargo", [
            "run", "--release", "--locked", "--manifest-path", builder.manifest,
            "--", "--input", opts.corpus, "--output", outDir, "--config", cfgPath,
          ], { stdio: "inherit" });
        }
        buildTimes.rangefind = performance.now() - t0;
        indexDirs.rangefind = outDir;
      }
      indexSizes.rangefind = measureDirSize(indexDirs.rangefind);
    }

    // 2. Prepare Orama index.
    // Note: binary .msp persistence drops live stemmer/tokenizer hooks on
    // restore in some Orama versions, yielding broken recall. Only reuse a
    // compatible serialized JSON snapshot when explicitly present; otherwise
    // build fresh so Orama is benchmarked fairly with its French stemmer.
    let oramaDbJsonPath = null;
    if (opts.engines.includes("orama")) {
      const oramaMod = await import("@orama/orama");
      const existingJson = join(existingWork, "orama-db.json");
      const outJson = join(workTmp, "orama-db.json");
      if (opts.reuseIndexes && existsSync(existingJson)) {
        oramaDbJsonPath = existingJson;
        buildTimes.orama = null;
        indexSizes.orama = measureDirSize(existingJson);
      } else {
        const t0 = performance.now();
        const db = oramaMod.create({
          language: "french",
          schema: { title: "string", body: "string" },
        });
        await oramaMod.insertMultiple(
          db,
          docs.map(d => ({ id: d.id, title: d.title, body: d.body }))
        );
        const serialized = JSON.stringify(await oramaMod.save(db));
        writeFileSync(outJson, serialized);
        buildTimes.orama = performance.now() - t0;
        oramaDbJsonPath = outJson;
        indexSizes.orama = measureDirSize(outJson);
      }
      indexDirs.orama = workTmp;
    }

    // 3. Prepare Pagefind index.
    if (opts.engines.includes("pagefind")) {
      const existingPf = join(existingWork, "pagefind-site");
      if (opts.reuseIndexes && existsSync(join(existingPf, "pagefind/pagefind.js"))) {
        indexDirs.pagefind = existingPf;
        buildTimes.pagefind = null;
      } else {
        const pagefind = await import("pagefind");
        const outSite = join(workTmp, "pagefind-site");
        const outPf = join(outSite, "pagefind");
        const t0 = performance.now();
        const { index } = await pagefind.createIndex();
        for (const doc of docs) {
          const result = await index.addCustomRecord({
            url: "/" + doc.id,
            language: "fr",
            content: `${doc.title} ${doc.body}`,
            meta: { title: doc.title, id: doc.id },
          });
          if (result.errors.length) throw new Error(result.errors.join(" "));
        }
        await index.writeFiles({ outputPath: outPf });
        await pagefind.close();
        buildTimes.pagefind = performance.now() - t0;
        indexDirs.pagefind = outSite;
      }
      indexSizes.pagefind = measureDirSize(join(indexDirs.pagefind, "pagefind"));
    }

    // 4. Prepare MiniSearch index.
    let miniSearchJsonPath = null;
    if (opts.engines.includes("minisearch")) {
      const { default: MiniSearch } = await import(join(miniSearchEsDir, "index.js"));
      const outJson = join(workTmp, "minisearch-db.json");
      const t0 = performance.now();
      const ms = new MiniSearch({
        idField: "id",
        fields: ["title", "body"],
        storeFields: ["id", "title"],
      });
      ms.addAll(docs.map(d => ({ id: d.id, title: d.title, body: d.body })));
      writeFileSync(outJson, JSON.stringify(ms.toJSON()));
      buildTimes.minisearch = performance.now() - t0;
      miniSearchJsonPath = outJson;
      indexSizes.minisearch = measureDirSize(outJson);
    }

    // 5. Prepare FlexSearch index.
    let flexSearchJsonPath = null;
    if (opts.engines.includes("flexsearch")) {
      const { Document } = await import(join(flexSearchDistDir, "flexsearch.bundle.module.min.js"));
      const outJson = join(workTmp, "flexsearch-db.json");
      const t0 = performance.now();
      const fx = new Document({
        document: {
          id: "id",
          index: [
            { field: "title", tokenize: "forward" },
            { field: "body", tokenize: "forward" },
          ],
          store: ["id", "title"],
        },
      });
      for (const d of docs) fx.add({ id: d.id, title: d.title, body: d.body });
      const exported = {};
      await fx.export((key, data) => {
        exported[String(key)] = data;
      });
      writeFileSync(outJson, JSON.stringify(exported));
      buildTimes.flexsearch = performance.now() - t0;
      flexSearchJsonPath = outJson;
      indexSizes.flexsearch = measureDirSize(outJson);
    }

    // Stage browser assets for HTTP Range server.
    if (hasDistWasm) {
      cpSync(join(distDir, "rangefind_wasm.mjs"), join(clientDir, "rangefind_wasm.mjs"), { force: true });
      cpSync(join(distDir, "rangefind_wasm.wasm"), join(clientDir, "rangefind_wasm.wasm"), { force: true });
      if (existsSync(join(distDir, "rangefind_core.wasm"))) {
        cpSync(join(distDir, "rangefind_core.wasm"), join(clientDir, "rangefind_core.wasm"), { force: true });
      }
    }

    const roots = [];
    if (indexDirs.rangefind) roots.push(["/rf", indexDirs.rangefind]);
    if (hasDistWasm) roots.push(["/client", clientDir]);
    if (indexDirs.pagefind) roots.push(["/pf", join(indexDirs.pagefind, "pagefind")]);
    if (oramaDbJsonPath) roots.push(["/orama-data", dirname(oramaDbJsonPath)]);
    if (existsSync(oramaBrowserDir)) roots.push(["/orama", oramaBrowserDir]);
    if (miniSearchJsonPath) roots.push(["/minisearch-data", dirname(miniSearchJsonPath)]);
    if (existsSync(miniSearchEsDir)) roots.push(["/minisearch", miniSearchEsDir]);
    if (flexSearchJsonPath) roots.push(["/flexsearch-data", dirname(flexSearchJsonPath)]);
    if (existsSync(flexSearchDistDir)) roots.push(["/flexsearch", flexSearchDistDir]);

    serverObj = createStaticRangeServer(roots);
    await new Promise(resolveListen => serverObj.server.listen(0, "127.0.0.1", resolveListen));
    const baseUrl = `http://127.0.0.1:${serverObj.server.address().port}`;

    // Launch browser if needed/available.
    const findCachedChromium = () => {
      if (process.env.CHROME_EXECUTABLE_PATH) return process.env.CHROME_EXECUTABLE_PATH;
      const cacheDirs = [
        join(homedir(), "Library/Caches/ms-playwright"),
        join(homedir(), ".cache/ms-playwright"),
      ];
      for (const root of cacheDirs) {
        if (!existsSync(root)) continue;
        const entries = readdirSync(root).sort().reverse();
        for (const name of entries) {
          if (name.startsWith("chromium_headless_shell-")) {
            const sub = join(root, name);
            for (const arch of readdirSync(sub)) {
              const bin = join(sub, arch, "chrome-headless-shell");
              if (existsSync(bin)) return bin;
            }
          }
        }
        for (const name of entries) {
          if (name.startsWith("chromium-")) {
            const sub = join(root, name);
            for (const arch of readdirSync(sub)) {
              const candidates = [
                join(sub, arch, "Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"),
                join(sub, arch, "chrome"),
              ];
              for (const bin of candidates) {
                if (existsSync(bin)) return bin;
              }
            }
          }
        }
      }
      return undefined;
    };

    const wantBrowser = opts.mode === "browser" || opts.mode === "auto";
    if (wantBrowser) {
      try {
        const { chromium } = await import("playwright");
        const explicitExec = process.env.CHROME_EXECUTABLE_PATH;
        try {
          browser = await chromium.launch({
            channel: process.env.CHROME_CHANNEL || undefined,
            executablePath: explicitExec || undefined,
            headless: true,
          });
        } catch (launchErr) {
          const fallbackExec = !explicitExec ? findCachedChromium() : undefined;
          if (!fallbackExec) throw launchErr;
          browser = await chromium.launch({ executablePath: fallbackExec, headless: true });
        }
      } catch (err) {
        if (opts.mode === "browser") throw err;
        console.warn(`[bench] Playwright browser unavailable, falling back to Node mode: ${err.message}`);
      }
    }

    const enginesOut = {};
    const effectiveMode = browser ? "browser" : "node";

    // Run Rangefind.
    if (opts.engines.includes("rangefind")) {
      const cliBin = findRangefindCli();
      const useCli = opts.rangefindReader === "cli" || (!hasDistWasm && opts.rangefindReader === "auto" && cliBin);

      if (useCli) {
        if (!cliBin) throw new Error("rangefind-rs binary not found for --rangefind-reader cli");
        const rows = [];
        for (const { q, target } of queries) {
          const payload = JSON.stringify({ q, size: 10 });
          const t0 = performance.now();
          const stdout = execFileSync(cliBin, ["search", indexDirs.rangefind, payload], { encoding: "utf8" });
          const coldMs = +(performance.now() - t0).toFixed(3);
          const parsed = JSON.parse(stdout);
          const hits = (parsed.results || []).map(r => normalizeId(r.id ?? r.url, urlToId));
          rows.push({ q, target, hits, coldMs, warmMs: null, requests: null, rawBytes: null, gzipBytes: null, brotliBytes: null });
        }
        enginesOut.rangefind = summarizeEngine(buildTimes.rangefind, indexSizes.rangefind, rows, "cli (rangefind-rs)");
      } else if (browser && hasDistWasm) {
        const rows = [];
        for (const { q, target } of queries) {
          const page = await browser.newPage();
          await page.goto(baseUrl);
          serverObj.resetStats();
          const res = await page.evaluate(async ({ q, hasCoreWasm }) => {
            const t0 = performance.now();
            const { createSearch } = await import("/client/rangefind_wasm.mjs");
            const opts = hasCoreWasm ? { baseUrl: "/rf/", wasm: "/client/rangefind_core.wasm" } : { baseUrl: "/rf/" };
            const engine = await createSearch(opts);
            const out = await engine.search({ q, size: 10 });
            const coldMs = +(performance.now() - t0).toFixed(3);
            const wire = await (await fetch("/__stats")).json();
            const t1 = performance.now();
            await engine.search({ q, size: 10 });
            const warmMs = +(performance.now() - t1).toFixed(3);
            return {
              hits: (out.results || []).map(r => String(r.id ?? r.url ?? "")),
              coldMs,
              warmMs,
              wire,
            };
          }, { q, hasCoreWasm });
          await page.close();
          rows.push({
            q, target,
            hits: res.hits.map(id => normalizeId(id, urlToId)),
            coldMs: res.coldMs,
            warmMs: res.warmMs,
            requests: res.wire.requests,
            rawBytes: res.wire.rawBytes,
            gzipBytes: res.wire.gzipBytes,
            brotliBytes: res.wire.brotliBytes,
          });
        }
        enginesOut.rangefind = summarizeEngine(buildTimes.rangefind, indexSizes.rangefind, rows, "browser (http-range)");
      } else if (hasDistWasm) {
        const { createNodeSearch } = await import(join(distDir, "rangefind_wasm.mjs"));
        const rows = [];
        for (const { q, target } of queries) {
          serverObj.resetStats();
          const t0 = performance.now();
          const engine = await createNodeSearch({ baseUrl: `${baseUrl}/rf/` });
          const out = await engine.search({ q, size: 10 });
          const coldMs = +(performance.now() - t0).toFixed(3);
          const wire = serverObj.getStats();
          const t1 = performance.now();
          await engine.search({ q, size: 10 });
          const warmMs = +(performance.now() - t1).toFixed(3);
          engine.close?.();
          rows.push({
            q, target,
            hits: (out.results || []).map(r => normalizeId(r.id ?? r.url, urlToId)),
            coldMs,
            warmMs,
            requests: wire.requests,
            rawBytes: wire.rawBytes,
            gzipBytes: wire.gzipBytes,
            brotliBytes: wire.brotliBytes,
          });
        }
        enginesOut.rangefind = summarizeEngine(buildTimes.rangefind, indexSizes.rangefind, rows, "node (http-range)");
      } else {
        console.warn("[bench] skipping rangefind query phase: neither dist/rangefind_wasm.* nor rangefind-rs found");
      }
    }

    // Run Orama with fair title boost.
    if (opts.engines.includes("orama") && oramaDbJsonPath) {
      if (browser && existsSync(oramaBrowserDir)) {
        const rows = [];
        for (const { q, target } of queries) {
          const page = await browser.newPage();
          await page.goto(baseUrl);
          serverObj.resetStats();
          const res = await page.evaluate(async ({ q, oramaBoost }) => {
            const t0 = performance.now();
            const { create, load, search } = await import("/orama/index.js");
            const db = create({ language: "french", schema: { title: "string", body: "string" } });
            await load(db, await (await fetch("/orama-data/orama-db.json")).json());
            const out = await search(db, { term: q, limit: 10, boost: oramaBoost });
            const coldMs = +(performance.now() - t0).toFixed(3);
            const wire = await (await fetch("/__stats")).json();
            const t1 = performance.now();
            await search(db, { term: q, limit: 10, boost: oramaBoost });
            const warmMs = +(performance.now() - t1).toFixed(3);
            return {
              hits: (out.hits || []).map(h => String(h.id ?? h.document?.id ?? h.document?.url ?? "")),
              coldMs,
              warmMs,
              wire,
            };
          }, { q, oramaBoost });
          await page.close();
          rows.push({
            q, target,
            hits: res.hits.map(id => normalizeId(id, urlToId)),
            coldMs: res.coldMs,
            warmMs: res.warmMs,
            requests: res.wire.requests,
            rawBytes: res.wire.rawBytes,
            gzipBytes: res.wire.gzipBytes,
            brotliBytes: res.wire.brotliBytes,
          });
        }
        enginesOut.orama = summarizeEngine(buildTimes.orama, indexSizes.orama, rows, "browser (full-load)");
      } else {
        const oramaMod = await import("@orama/orama");
        const rows = [];
        for (const { q, target } of queries) {
          serverObj.resetStats();
          const t0 = performance.now();
          const db = oramaMod.create({ language: "french", schema: { title: "string", body: "string" } });
          const data = await (await fetch(`${baseUrl}/orama-data/orama-db.json`)).json();
          await oramaMod.load(db, data);
          const out = await oramaMod.search(db, { term: q, limit: 10, boost: oramaBoost });
          const coldMs = +(performance.now() - t0).toFixed(3);
          const wire = serverObj.getStats();
          const t1 = performance.now();
          await oramaMod.search(db, { term: q, limit: 10, boost: oramaBoost });
          const warmMs = +(performance.now() - t1).toFixed(3);
          rows.push({
            q, target,
            hits: (out.hits || []).map(h => normalizeId(h.id ?? h.document?.id ?? h.document?.url, urlToId)),
            coldMs,
            warmMs,
            requests: wire.requests,
            rawBytes: wire.rawBytes,
            gzipBytes: wire.gzipBytes,
            brotliBytes: wire.brotliBytes,
          });
        }
        enginesOut.orama = summarizeEngine(buildTimes.orama, indexSizes.orama, rows, "node (full-load)");
      }
    }

    // Run Pagefind (browser runtime only).
    if (opts.engines.includes("pagefind") && indexDirs.pagefind) {
      if (browser) {
        const rows = [];
        for (const { q, target } of queries) {
          const page = await browser.newPage();
          await page.goto(baseUrl);
          serverObj.resetStats();
          const res = await page.evaluate(async ({ q }) => {
            const t0 = performance.now();
            const pf = await import("/pf/pagefind.js");
            const out = await pf.search(q);
            const hits = await Promise.all(
              out.results.slice(0, 10).map(async r => {
                const d = await r.data();
                return String(d.meta?.id ?? d.url ?? "");
              })
            );
            const coldMs = +(performance.now() - t0).toFixed(3);
            const wire = await (await fetch("/__stats")).json();
            const t1 = performance.now();
            const out2 = await pf.search(q);
            await Promise.all(out2.results.slice(0, 10).map(r => r.data()));
            const warmMs = +(performance.now() - t1).toFixed(3);
            return { hits, coldMs, warmMs, wire };
          }, { q, hasCoreWasm });
          await page.close();
          rows.push({
            q, target,
            hits: res.hits.map(id => normalizeId(id, urlToId)),
            coldMs: res.coldMs,
            warmMs: res.warmMs,
            requests: res.wire.requests,
            rawBytes: res.wire.rawBytes,
            gzipBytes: res.wire.gzipBytes,
            brotliBytes: res.wire.brotliBytes,
          });
        }
        enginesOut.pagefind = summarizeEngine(buildTimes.pagefind, indexSizes.pagefind, rows, "browser (fragment-wasm)");
      } else {
        enginesOut.pagefind = summarizeEngine(
          buildTimes.pagefind,
          indexSizes.pagefind,
          [],
          "skipped (browser required)",
          "Install Playwright Chromium or run with --mode browser to query Pagefind"
        );
      }
    }

    // Run MiniSearch (full-load JSON, fair title:5 / body:1 boost).
    if (opts.engines.includes("minisearch") && miniSearchJsonPath) {
      if (browser && existsSync(miniSearchEsDir)) {
        const rows = [];
        for (const { q, target } of queries) {
          const page = await browser.newPage();
          await page.goto(baseUrl);
          serverObj.resetStats();
          const res = await page.evaluate(async ({ q, boost }) => {
            const t0 = performance.now();
            const { default: MiniSearch } = await import("/minisearch/index.js");
            const data = await (await fetch("/minisearch-data/minisearch-db.json")).json();
            const ms = MiniSearch.loadJS(data, {
              idField: "id",
              fields: ["title", "body"],
              storeFields: ["id", "title"],
            });
            const out = ms.search(q, { boost, prefix: true, fuzzy: 0 });
            const coldMs = +(performance.now() - t0).toFixed(3);
            const wire = await (await fetch("/__stats")).json();
            const t1 = performance.now();
            ms.search(q, { boost, prefix: true, fuzzy: 0 });
            const warmMs = +(performance.now() - t1).toFixed(3);
            return {
              hits: out.slice(0, 10).map(h => String(h.id)),
              coldMs,
              warmMs,
              wire,
            };
          }, { q, boost: oramaBoost });
          await page.close();
          rows.push({
            q, target,
            hits: res.hits.map(id => normalizeId(id, urlToId)),
            coldMs: res.coldMs,
            warmMs: res.warmMs,
            requests: res.wire.requests,
            rawBytes: res.wire.rawBytes,
            gzipBytes: res.wire.gzipBytes,
            brotliBytes: res.wire.brotliBytes,
          });
        }
        enginesOut.minisearch = summarizeEngine(buildTimes.minisearch, indexSizes.minisearch, rows, "browser (full-load)");
      }
    }

    // Run FlexSearch (full-load JSON, title matches ranked ahead of body matches).
    if (opts.engines.includes("flexsearch") && flexSearchJsonPath) {
      if (browser && existsSync(flexSearchDistDir)) {
        const rows = [];
        for (const { q, target } of queries) {
          const page = await browser.newPage();
          await page.goto(baseUrl);
          serverObj.resetStats();
          const res = await page.evaluate(async ({ q }) => {
            const t0 = performance.now();
            const { Document } = await import("/flexsearch/flexsearch.bundle.module.min.js");
            const data = await (await fetch("/flexsearch-data/flexsearch-db.json")).json();
            const fx = new Document({
              document: {
                id: "id",
                index: [
                  { field: "title", tokenize: "forward" },
                  { field: "body", tokenize: "forward" },
                ],
                store: ["id", "title"],
              },
            });
            for (const [key, val] of Object.entries(data)) await fx.import(key, val);
            const run = () => {
              const out = fx.search(q, { limit: 10, enrich: false });
              const seen = new Set();
              const ids = [];
              const titleRes = out.find(g => g.field === "title")?.result || [];
              const bodyRes = out.find(g => g.field === "body")?.result || [];
              for (const id of [...titleRes, ...bodyRes]) {
                const s = String(id);
                if (!seen.has(s)) { seen.add(s); ids.push(s); if (ids.length >= 10) break; }
              }
              return ids;
            };
            const hits = run();
            const coldMs = +(performance.now() - t0).toFixed(3);
            const wire = await (await fetch("/__stats")).json();
            const t1 = performance.now();
            run();
            const warmMs = +(performance.now() - t1).toFixed(3);
            return { hits, coldMs, warmMs, wire };
          }, { q });
          await page.close();
          rows.push({
            q, target,
            hits: res.hits.map(id => normalizeId(id, urlToId)),
            coldMs: res.coldMs,
            warmMs: res.warmMs,
            requests: res.wire.requests,
            rawBytes: res.wire.rawBytes,
            gzipBytes: res.wire.gzipBytes,
            brotliBytes: res.wire.brotliBytes,
          });
        }
        enginesOut.flexsearch = summarizeEngine(buildTimes.flexsearch, indexSizes.flexsearch, rows, "browser (full-load)");
      }
    }

    const report = {
      measuredAt: new Date().toISOString(),
      corpus: "frwiki",
      corpusSHA256: createHash("sha256").update(corpusRaw).digest("hex"),
      docs: docs.length,
      queries: queries.length,
      mode: effectiveMode,
      oramaBoost,
      versions,
      cpu: cpus()[0]?.model || "unknown",
      node: process.version,
      browser: browser ? browser.version() : null,
      engines: enginesOut,
    };

    const markdown = toMarkdown(report);
    writeFileSync(opts.outJson, JSON.stringify(report, null, 2) + "\n");
    writeFileSync(opts.outMd, markdown);
    console.log(markdown);
  } finally {
    await browser?.close();
    serverObj?.server.close();
    rmSync(workTmp, { recursive: true, force: true });
  }
}

main().catch(err => {
  console.error(err);
  process.exit(1);
});
