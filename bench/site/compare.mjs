// Run from bench/site after building the main package. No production requests.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  cpSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { cpus, tmpdir } from "node:os";
import { dirname, extname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { brotliCompressSync, constants as zlibConstants, gzipSync } from "node:zlib";
import { chromium } from "playwright";
import * as pagefind from "pagefind";
import { create, insertMultiple, save } from "@orama/orama";
import { copyClient } from "../../scripts/build_example.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const repoDir = resolve(here, "../..");

const ORAMA_BOOST = { title: 5, body: 1 };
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

function contentTypeFor(path) {
  return CONTENT_TYPES[extname(path).toLowerCase()] || "application/octet-stream";
}

function buildRangefindIndex(output, docs, config) {
  const tmp = mkdtempSync(join(dirname(output), ".rangefind-"));
  const binaryName = process.platform === "win32" ? "rangefind-build.exe" : "rangefind-build";
  const prebuilt = resolve(repoDir, "rust/builder/target/release", binaryName);
  try {
    const input = join(tmp, "docs.jsonl");
    const configPath = join(tmp, "config.json");
    const staged = join(tmp, "index");
    writeFileSync(input, docs.map(doc => JSON.stringify(doc)).join("\n"));
    writeFileSync(configPath, JSON.stringify(config));
    if (existsSync(prebuilt)) {
      execFileSync(prebuilt, ["--input", input, "--output", staged, "--config", configPath], {
        stdio: "inherit",
      });
    } else {
      execFileSync("cargo", [
        "run", "--release", "--locked", "--manifest-path",
        resolve(repoDir, "rust/builder/Cargo.toml"),
        "--", "--input", input, "--output", staged, "--config", configPath,
      ], { stdio: "inherit" });
    }
    rmSync(output, { recursive: true, force: true });
    renameSync(staged, output);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

function compressedSizes(path, bytes, fullFileCache, isFull) {
  const ext = extname(path).toLowerCase();
  if (ALREADY_COMPRESSED_EXTS.has(ext)) {
    return { gzip: bytes.length, brotli: bytes.length };
  }
  if (isFull && fullFileCache.has(path)) return fullFileCache.get(path);
  const sizes = {
    gzip: gzipSync(bytes, { level: 6 }).length,
    brotli: brotliCompressSync(bytes, {
      params: { [zlibConstants.BROTLI_PARAM_QUALITY]: 5 },
    }).length,
  };
  if (isFull) fullFileCache.set(path, sizes);
  return sizes;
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

const source = process.argv[2];
if (!source) throw Error("Pass a French Wikipedia JSONL file with id, title and body");
const docs = readFileSync(source, "utf8").trim().split("\n", 10000).map(line => {
  const { id, title, body } = JSON.parse(line);
  if (id == null || !title || !body) throw Error("Invalid article");
  return { id: String(id), title, body: Array.from(body).slice(0, 512).join("") };
});
if (docs.length !== 10000 || new Set(docs.map(d => d.id)).size !== docs.length)
  throw Error("Expected 10,000 distinct articles");

const candidates = docs.filter(d => d.title.length >= 8 && d.title.length <= 48 && /\s/u.test(d.title));
let seed = 0x1234;
const sample = new Set();
if (candidates.length < 51) throw Error("Insufficient multiword titles");
while (sample.size < 51) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  sample.add(candidates[Math.floor((seed / 2 ** 32) * candidates.length)]);
}

const version = path => JSON.parse(readFileSync(path, "utf8")).version;
const dir = mkdtempSync(join(tmpdir(), "rf-site-"));
buildRangefindIndex(join(dir, "rf"), docs, { display: ["id", "title"] });
copyClient(dir);

const { index } = await pagefind.createIndex();
for (const doc of docs) {
  const result = await index.addCustomRecord({
    url: "/" + doc.id,
    language: "fr",
    content: doc.title + " " + doc.body,
    meta: { title: doc.title },
  });
  if (result.errors.length) throw Error(result.errors.join(" "));
}
await index.writeFiles({ outputPath: join(dir, "pf") });
await pagefind.close();

const db = create({ language: "french", schema: { title: "string", body: "string" } });
await insertMultiple(db, docs);
writeFileSync(join(dir, "db.json"), JSON.stringify(await save(db)));
cpSync(join(here, "node_modules/@orama/orama/dist/browser"), join(dir, "orama"), {
  recursive: true,
});

const fullFileSizeCache = new Map();
let stats = { rawBytes: 0, gzipBytes: 0, brotliBytes: 0, requests: 0 };

const server = createServer((req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  if (path === "/") {
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    return res.end("<!doctype html><title>Benchmark</title>");
  }
  if (path === "/bytes") {
    res.setHeader("Content-Type", "text/plain; charset=utf-8");
    return res.end(String(stats.rawBytes));
  }
  if (path === "/stats") {
    res.setHeader("Content-Type", "application/json; charset=utf-8");
    return res.end(JSON.stringify(stats));
  }
  if (path === "/favicon.ico") return res.writeHead(204).end();
  try {
    const filePath = resolve(dir, "." + path);
    if (!filePath.startsWith(dir)) return res.writeHead(403).end();
    const content = readFileSync(filePath);
    res.setHeader("Accept-Ranges", "bytes");
    res.setHeader("Content-Type", contentTypeFor(path));

    const range = parseRangeHeader(req.headers.range, content.length);
    if (range?.invalid) {
      res.setHeader("Content-Range", `bytes */${content.length}`);
      return res.writeHead(416).end();
    }

    const isFull = !range;
    const bytes = range ? content.subarray(range.start, range.end + 1) : content;
    if (range) {
      res.statusCode = 206;
      res.setHeader("Content-Range", `bytes ${range.start}-${range.end}/${content.length}`);
    }
    res.setHeader("Content-Length", String(bytes.length));
    const wire = compressedSizes(filePath, bytes, fullFileSizeCache, isFull);
    stats.rawBytes += bytes.length;
    stats.gzipBytes += wire.gzip;
    stats.brotliBytes += wire.brotli;
    stats.requests += 1;
    res.end(bytes);
  } catch {
    res.writeHead(404).end();
  }
});

await new Promise(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
const browser = await chromium.launch({
  channel: process.env.CHROME_CHANNEL || undefined,
});

try {
  const report = {
    measuredAt: new Date().toISOString(),
    documents: docs.length,
    corpusSHA256: createHash("sha256").update(JSON.stringify(docs)).digest("hex"),
    oramaBoost: ORAMA_BOOST,
    versions: {
      Rangefind: version(join(repoDir, "package.json")),
      Pagefind: version(join(here, "node_modules/pagefind/package.json")),
      Orama: version(join(here, "node_modules/@orama/orama/package.json")),
    },
    cpu: cpus()[0].model,
    browser: browser.version(),
    results: {},
  };

  for (const name of ["Rangefind", "Pagefind", "Orama"]) {
    const results = [];
    for (const { title, id } of sample) {
      const page = await browser.newPage();
      await page.goto("http://127.0.0.1:" + server.address().port);
      stats = { rawBytes: 0, gzipBytes: 0, brotliBytes: 0, requests: 0 };
      results.push(
        await page.evaluate(
          async ({ name, title, id, oramaBoost }) => {
            const q = title.replace(/[^\p{L}\p{N} ]/gu, " ").trim();
            const start = performance.now();
            let run;
            if (name === "Rangefind") {
              const { createSearch } = await import("/rangefind_wasm.mjs");
              const engine = await createSearch({ baseUrl: "/rf/" });
              run = async () =>
                (await engine.search({ q, size: 5 })).results.map(r => r.id);
            } else if (name === "Pagefind") {
              const pf = await import("/pf/pagefind.js");
              run = async () =>
                Promise.all(
                  (await pf.search(q)).results
                    .slice(0, 5)
                    .map(async r => (await r.data()).url.replaceAll("/", "")),
                );
            } else {
              const { create, load, search } = await import("/orama/index.js");
              const db = create({
                language: "french",
                schema: { title: "string", body: "string" },
              });
              await load(db, await (await fetch("/db.json")).json());
              run = async () =>
                (await search(db, { term: q, limit: 5, boost: oramaBoost })).hits.map(r => r.id);
            }
            const hits = await run();
            const cold = performance.now() - start;
            // Include worker requests that window performance entries omit.
            const wire = await (await fetch("/stats")).json();
            if (!wire.rawBytes) throw Error("No response bodies recorded");
            const t = performance.now();
            await run();
            return {
              q,
              id,
              hits,
              coldMs: +cold.toFixed(2),
              warmMs: +(performance.now() - t).toFixed(2),
              bytes: wire.rawBytes,
              gzipBytes: wire.gzipBytes,
              brotliBytes: wire.brotliBytes,
              requests: wire.requests,
            };
          },
          { name, title, id, oramaBoost: ORAMA_BOOST },
        ),
      );
      await page.close();
    }

    const percentile = (key, p = 0.5) => {
      const sorted = results.map(r => r[key]).sort((a, b) => a - b);
      return sorted[Math.ceil(sorted.length * p) - 1];
    };
    report.results[name] = {
      top1: results.filter(r => r.hits[0] === r.id).length,
      top5: results.filter(r => r.hits.includes(r.id)).length,
      coldMs: percentile("coldMs"),
      p95Ms: percentile("coldMs", 0.95),
      warmMs: percentile("warmMs"),
      bytes: percentile("bytes"),
      gzipBytes: percentile("gzipBytes"),
      brotliBytes: percentile("brotliBytes"),
      p95GzipBytes: percentile("gzipBytes", 0.95),
      p95BrotliBytes: percentile("brotliBytes", 0.95),
      requests: percentile("requests"),
      results,
    };
    console.log(
      `${name}: cold=${report.results[name].coldMs}ms p95=${report.results[name].p95Ms}ms ` +
      `top1=${report.results[name].top1}/${results.length} top5=${report.results[name].top5}/${results.length} ` +
      `raw=${report.results[name].bytes}B gzip=${report.results[name].gzipBytes}B brotli=${report.results[name].brotliBytes}B reqs=${report.results[name].requests}`
    );
  }
  writeFileSync(join(here, "results.json"), JSON.stringify(report, null, 2) + "\n");
} finally {
  await browser.close();
  server.close();
  rmSync(dir, { recursive: true, force: true });
}
