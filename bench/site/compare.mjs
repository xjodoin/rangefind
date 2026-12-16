// Run from this directory after building the main package. No production requests.
import { createHash } from "node:crypto";
import {
  mkdtempSync,
  rmSync,
  readFileSync,
  writeFileSync,
  cpSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir, cpus } from "node:os";
import { join } from "node:path";
import { chromium } from "playwright";
import * as pagefind from "pagefind";
import { create, insertMultiple, save } from "@orama/orama";
import { buildExample, copyClient } from "../../scripts/build_example.mjs";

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
  sample.add(candidates[Math.floor(seed / 2 ** 32 * candidates.length)]);
}
const version = path => JSON.parse(readFileSync(path, "utf8")).version;
const dir = mkdtempSync(join(tmpdir(), "rf-site-"));
buildExample(join(dir, "rf"), docs, { display: ["id", "title"] });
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
cpSync("node_modules/@orama/orama/dist/browser", join(dir, "orama"), {
  recursive: true,
});
let sent = 0;
const server = createServer((req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  if (path === "/") return res.end("<!doctype html><title>Benchmark</title>");
  if (path === "/bytes") return res.end(String(sent));
  if (path === "/favicon.ico") return res.writeHead(204).end();
  try {
    const content = readFileSync(join(dir, path));
    const range = req.headers.range?.match(/bytes=(\d+)-(\d+)/);
    const bytes = range ? content.subarray(+range[1], +range[2] + 1) : content;
    if (range) {
      res.statusCode = 206;
      res.setHeader(
        "Content-Range",
        "bytes " +
          range[1] +
          "-" +
          (+range[1] + bytes.length - 1) +
          "/" +
          content.length,
      );
    }
    res.setHeader(
      "Content-Type",
      /\.m?js$/.test(path)
        ? "text/javascript"
        : path.endsWith(".wasm")
          ? "application/wasm"
          : "application/octet-stream",
    );
    sent += bytes.length;
    res.end(bytes);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const browser = await chromium.launch({
  channel: process.env.CHROME_CHANNEL || undefined,
});
try {
  const report = {
    measuredAt: new Date().toISOString(),
    documents: docs.length,
    corpusSHA256: createHash("sha256").update(JSON.stringify(docs)).digest("hex"),
    versions: {
      Rangefind: version("../../package.json"),
      Pagefind: version("node_modules/pagefind/package.json"),
      Orama: version("node_modules/@orama/orama/package.json"),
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
      sent = 0;
      results.push(
        await page.evaluate(
          async ({ name, title, id }) => {
            const q = title.replace(/[^\p{L}\p{N} ]/gu, " ").trim();
            const start = performance.now();
            let run;
            if (name === "Rangefind") {
              const { createSearch } = await import("/rangefind_wasm.mjs");
              const engine = await createSearch({ baseUrl: "/rf/" });
              run = async () =>
                (await engine.search({ q, size: 5 })).results.map((r) => r.id);
            } else if (name === "Pagefind") {
              const pf = await import("/pf/pagefind.js");
              run = async () =>
                Promise.all(
                  (await pf.search(q)).results
                    .slice(0, 5)
                    .map(async (r) => (await r.data()).url.replaceAll("/", "")),
                );
            } else {
              const { create, load, search } = await import("/orama/index.js");
              const db = create({
                language: "french",
                schema: { title: "string", body: "string" },
              });
              await load(db, await (await fetch("/db.json")).json());
              run = async () =>
                (await search(db, { term: q, limit: 5 })).hits.map((r) => r.id);
            }
            const hits = await run();
            const cold = performance.now() - start;
            // Include worker requests that window performance entries omit.
            const bytes = Number(await (await fetch("/bytes")).text());
            if (!bytes) throw Error("No response bodies recorded");
            const t = performance.now();
            await run();
            return {
              q,
              id,
              hits,
              coldMs: +cold.toFixed(2),
              warmMs: +(performance.now() - t).toFixed(2),
              bytes,
            };
          },
          { name, title, id },
        ),
      );
      await page.close();
    }
    const percentile = (key, p = 0.5) => results.map(r => r[key]).sort((a, b) => a - b)[Math.ceil(results.length * p) - 1];
    report.results[name] = {
      top1: results.filter(r => r.hits[0] === r.id).length,
      top5: results.filter((r) => r.hits.includes(r.id)).length,
      coldMs: percentile("coldMs"),
      p95Ms: percentile("coldMs", 0.95),
      warmMs: percentile("warmMs"),
      bytes: percentile("bytes"),
      results,
    };
    console.log(name, report.results[name].coldMs, report.results[name].top5);
  }
  writeFileSync("results.json", JSON.stringify(report, null, 2) + "\n");
} finally {
  await browser.close();
  server.close();
  rmSync(dir, { recursive: true, force: true });
}
