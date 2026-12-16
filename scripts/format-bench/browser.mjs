// Compare fresh browser engines over loopback with identical range handling.
// Usage: node browser.mjs cases.json base-shard candidate-shard [...]
import { createServer } from "node:http";
import { readFileSync, statSync, createReadStream } from "node:fs";
import { resolve, sep } from "node:path";
import { chromium } from "playwright";

const [file, ...dirs] = process.argv.slice(2);
const cases = JSON.parse(readFileSync(file));
const rounds = Number(process.env.ROUNDS || 2);
if (dirs.length < 2 || !cases.length || !Number.isInteger(rounds) || rounds < 1) throw Error("Expected cases and two or more shards");
const roots = dirs.map(dir => resolve(dir) + sep);
const server = createServer((req, res) => {
  const fail = code => res.writeHead(code).end();
  if (req.url === "/") return res.end("<!doctype html>");
  if (req.url === "/baseline.wasm" && process.env.BASELINE_WASM) {
    return res.writeHead(200, { "Content-Type": "application/wasm" }).end(readFileSync(process.env.BASELINE_WASM));
  }
  if (req.url === "/reader.mjs" || req.url === "/baseline.mjs" || req.url === "/rangefind_wasm.wasm") {
    const script = req.url.endsWith(".mjs");
    const source = script ? new URL("../../rust/rangefind/js/rangefind_wasm.mjs", import.meta.url)
      : (process.env.WASM || new URL("../../dist/rangefind_wasm.wasm", import.meta.url));
    return res.writeHead(200, { "Content-Type": script ? "text/javascript" : "application/wasm" }).end(readFileSync(source));
  }
  const match = req.url.match(/^\/(\d+)\/([a-zA-Z0-9_./-]+)$/);
  if (!match || !roots[match[1]]) return fail(404);
  const root = roots[match[1]], path = resolve(root, match[2]);
  if (!path.startsWith(root)) return fail(404);
  const stat = statSync(path, { throwIfNoEntry: false });
  if (!stat?.isFile()) return fail(404);
  const range = req.headers.range?.match(/^bytes=(\d+)-(\d+)$/);
  const start = range ? Number(range[1]) : 0, end = range ? Number(range[2]) : stat.size - 1;
  if (end >= stat.size || end < start) return fail(416);
  if (range) res.setHeader("Content-Range", "bytes " + start + "-" + end + "/" + stat.size);
  res.writeHead(range ? 206 : 200, { "Content-Length": end - start + 1, "Cache-Control": "no-store" });
  createReadStream(path, { start, end }).pipe(res);
});
const browser = await chromium.launch();
try {
  await new Promise(done => server.listen(0, "127.0.0.1", done));
  const page = await browser.newPage();
  await page.goto("http://127.0.0.1:" + server.address().port + "/");
  for (const [i, item] of cases.entries()) {
    const measurements = await page.evaluate(async ({ item, i, arms, rounds, paired }) => {
      const reader = await import("/reader.mjs");
      const previous = paired ? await import("/baseline.mjs") : reader;
      const output = [];
      let expected;
      for (let round = 0; round < rounds; round++) {
        for (let j = 0; j < arms; j++) {
          const arm = (round + i + j) % arms;
          let requests = 0, bytes = 0;
          const baseline = paired && arm === 0;
          const engine = await (baseline ? previous : reader).createSearch({
            ...(baseline ? { wasm: new URL("/baseline.wasm", location.href) } : {}),
            baseUrl: location.origin + "/" + arm + "/",
            fetch: async (...args) => {
              const res = await fetch(...args);
              if (!res.ok) throw Error(res.status + " " + res.url);
              requests++;
              bytes += Number(res.headers.get("content-length"));
              return res;
            }
          });
          try {
            const fn = item.method.split(".").reduce((obj, name) => obj[name], engine);
            const params = item.method === "hydrateRows" ? [item.params.rows, item.params.context] : [item.params];
            for (let pass = 0; pass < 3; pass++) {
              const start = performance.now();
              const result = await fn(...params);
              const us = (performance.now() - start) * 1000;
              delete result.stats;
              const key = JSON.stringify(result);
              expected ??= key;
              if (expected !== key) throw Error("Changed output for " + item.id + " arm " + arm + " pass " + pass);
              output.push({ case: item.id, arm, round, pass, us, requests, bytes, hits: (result.results || result.suggestions || result).length });
            }
          } finally { engine.close(); }
        }
      }
      return output;
    }, { item, i, arms: dirs.length, rounds, paired: Boolean(process.env.BASELINE_WASM) });
    for (const sample of measurements) console.log(JSON.stringify(sample));
  }
} finally {
  await browser.close();
  server.close();
}
