// Run from this directory after building the main package. No production requests.
import { execFileSync } from "node:child_process";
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

const revision = "ee36558f7095776dee9d10b3005234331d7c5665";
const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
const docs = git(
  "ls-tree",
  "-r",
  "--name-only",
  revision,
  "--",
  "../../site/src/docs",
)
  .split("\n")
  .filter((file) => file.endsWith(".md"))
  .map((file, i) => {
    const raw = git("show", revision + ":" + file.replace("../../", ""));
    return {
      id: String(i + 1),
      title: raw.match(/^title: (.+)$/m)[1],
      body: raw
        .split(/\n---\n/)
        .slice(1)
        .join(" ")
        .replace(/[^\p{L}\p{N} ]/gu, " "),
    };
  });
if (docs.length !== 17) throw Error("Expected 17 reference pages");
const dir = mkdtempSync(join(tmpdir(), "rf-site-"));
buildExample(join(dir, "rf"), docs, { display: ["id", "title"] });
copyClient(dir);
const { index } = await pagefind.createIndex();
for (const doc of docs) {
  const result = await index.addCustomRecord({
    url: "/" + doc.id,
    language: "en",
    content: doc.title + " " + doc.body,
    meta: { title: doc.title },
  });
  if (result.errors.length) throw Error(result.errors.join(" "));
}
await index.writeFiles({ outputPath: join(dir, "pf") });
await pagefind.close();
const db = create({ schema: { title: "string", body: "string" } });
await insertMultiple(db, docs);
writeFileSync(join(dir, "db.json"), JSON.stringify(await save(db)));
cpSync("node_modules/@orama/orama/dist/browser", join(dir, "orama"), {
  recursive: true,
});
const server = createServer((req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  if (path === "/") return res.end("<!doctype html><title>Benchmark</title>");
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
    revision,
    cpu: cpus()[0].model,
    browser: browser.version(),
    results: {},
  };
  for (const name of ["Rangefind", "Pagefind", "Orama"]) {
    const results = [];
    for (const { title, id } of docs) {
      const page = await browser.newPage();
      await page.goto("http://127.0.0.1:" + server.address().port);
      results.push(
        await page.evaluate(
          async ({ name, title, id }) => {
            const q = title.replace(/[^a-zA-Z0-9 ]/g, " ").trim();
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
                schema: { title: "string", body: "string" },
              });
              await load(db, await (await fetch("/db.json")).json());
              run = async () =>
                (await search(db, { term: q, limit: 5 })).hits.map((r) => r.id);
            }
            const hits = await run();
            const cold = performance.now() - start;
            const bytes = performance
              .getEntriesByType("resource")
              .reduce((n, r) => n + r.encodedBodySize, 0);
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
    const median = (key) => results.map((r) => r[key]).sort((a, b) => a - b)[8];
    report.results[name] = {
      top5: results.filter((r) => r.hits.includes(r.id)).length,
      coldMs: median("coldMs"),
      warmMs: median("warmMs"),
      bytes: median("bytes"),
      results,
    };
  }
  writeFileSync("results.json", JSON.stringify(report, null, 2) + "\n");
} finally {
  await browser.close();
  server.close();
  rmSync(dir, { recursive: true, force: true });
}
