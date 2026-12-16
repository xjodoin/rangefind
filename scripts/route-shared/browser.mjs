// Compare fresh Chromium graphs over loopback, with optional request latency.
import { chromium } from "playwright";
import { createServer } from "node:http";
import { createReadStream, statSync } from "node:fs";
import { resolve, sep } from "node:path";
import { bundle, queries } from "./inputs.mjs";

if (!process.argv[2]) throw new Error("Expected graph directory [request delay ms]");
const root = resolve(process.argv[2]);
const baseline = process.env.BASELINE_BUNDLE ? resolve(process.env.BASELINE_BUNDLE) : bundle;
const delay = Number(process.argv[3] || 0);
const server = createServer((req, res) => {
  if (req.url === "/") return res.end("<html></html>");
  const script = req.url === "/bundle.js" || req.url === "/baseline.js";
  const file = script ? (req.url === "/baseline.js" ? baseline : bundle) : resolve(root, "." + req.url);
  if (!script && !file.startsWith(root + sep)) return res.writeHead(404).end();
  const size = statSync(file, { throwIfNoEntry: false })?.size;
  if (!size) return res.writeHead(404).end();
  const range = req.headers.range?.match(/^bytes=(\d+)-(\d+)$/);
  const start = range ? Number(range[1]) : 0;
  const end = range ? Number(range[2]) : size - 1;
  if (end < start || end >= size) return res.writeHead(416).end();
  if (range) res.setHeader("Content-Range", `bytes ${start}-${end}/${size}`);
  if (script) res.setHeader("Content-Type", "text/javascript");
  res.writeHead(range ? 206 : 200, { "Content-Length": end - start + 1, "Cache-Control": "no-store" });
  const send = () => createReadStream(file, { start, end }).pipe(res);
  if (delay) setTimeout(send, delay);
  else send();
});
const browser = await chromium.launch();
try {
  await new Promise(done => server.listen(0, "127.0.0.1", done));
  const page = await browser.newPage();
  await page.goto("http://127.0.0.1:" + server.address().port + "/");
  for (const query of queries()) {
    const result = await page.evaluate(async ({ path, profile, args, arm }) => {
      const { openRouteGraphUrl } = await import(arm ? "/bundle.js" : "/baseline.js");
      const start = performance.now();
      const graph = await openRouteGraphUrl("/" + path, { profile });
      const ready = performance.now();
      const route = await graph.route(args);
      const cold = performance.now() - ready;
      const { bytes, requests: reads } = graph.io.counters;
      const data = new TextEncoder().encode(JSON.stringify(route.geometry));
      const hash = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", data))).join("-");
      const warm = [];
      let repeat;
      for (let n = 0; n < 3; n++) {
        const now = performance.now();
        repeat = await graph.route(args);
        warm.push(performance.now() - now);
      }
      if (route.seconds !== repeat.seconds || route.distanceMeters !== repeat.distanceMeters ||
          JSON.stringify(route.geometry) !== JSON.stringify(repeat.geometry)) throw new Error("Warm path changed");
      return { init: ready - start, cold, warm: warm.sort((a,b) => a-b)[1], bytes, reads, hash,
        sec: +route.seconds.toFixed(2), dist: +route.distanceMeters.toFixed(2) };
    }, query);
    console.log(JSON.stringify({ ...query, ...result }));
  }
} finally {
  server.close();
  await browser.close();
}
