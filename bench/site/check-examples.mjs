import { chromium } from "playwright";
import fs from "node:fs";
import assert from "node:assert/strict";
// Run from the repository root after the production-style site and demo builds.
// Public OSM data is fetched live. The Analytics loader is replaced for every page.
const b = await chromium.launch({
  channel: process.env.CHROME_CHANNEL || undefined,
});
try {
  const page = await b.newPage({ viewport: { width: 375, height: 812 } });
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", async (route) => {
    const url = new URL(route.request().url());
    if (
      url.hostname === "unpkg.com" &&
      url.pathname.startsWith("/maplibre-gl@4.7.1/")
    )
      return route.continue();
    if (url.hostname === "osm.rangefind.dev" && url.pathname === "/demo-events.html")
      return route.fulfill({ path: "site/_site/demo-events.html" });
    if (url.hostname === "osm.rangefind.dev" && url.pathname !== "/")
      return route.continue();
    if (url.hostname === "www.googletagmanager.com")
      return route.fulfill({
        contentType: "application/javascript",
        body: "/* analytics stub */",
      });
    if (url.hostname === "osm.rangefind.dev")
      return route.fulfill({ path: process.env.OSM_STATUS_HTML });
    if (url.hostname !== "rangefind.dev") return route.abort();
    let file = url.pathname;
    if (file.endsWith("/")) file += "index.html";
    file = file.startsWith("/map/")
      ? "examples/osm-geo/public/" + file.slice(5)
      : file.startsWith("/basic/")
        ? "examples/basic/public/" + file.slice(7)
        : "site/_site" + file;
    if (!fs.existsSync(file)) {
      console.log("missing", file);
      return route.abort();
    }
    let body = fs.readFileSync(file);
    const range = route
      .request()
      .headers()
      .range?.match(/bytes=(\d+)-(\d+)/);
    if (range)
      return route.fulfill({
        status: 206,
        headers: {
          "Content-Range":
            "bytes " + range[1] + "-" + range[2] + "/" + body.length,
        },
        body: body.subarray(+range[1], +range[2] + 1),
      });
    return route.fulfill({
      path: file,
      contentType: file.endsWith(".mjs") ? "text/javascript" : undefined,
    });
  });
  const events = async (f) =>
    f.evaluate(() =>
      window.dataLayer?.map((a) => Array.from(a)).filter((a) => a[0] !== "js"),
    );
  for (const slug of [
    "google-distance-matrix-api-alternative",
    "google-geocoding-api-alternative",
  ]) {
    await page.goto("https://rangefind.dev/" + slug + "/");
    assert(
      await page
        .locator("h1")
        .evaluate((h) => h.getBoundingClientRect().top < innerHeight),
    );
    await page.click("[data-example]");
    await page.waitForSelector("[data-example]:enabled", { timeout: 55000 });
    const text = await page.innerText("#sample-result");
    assert.equal(await page.evaluate(() => document.body.scrollWidth), 375);
    const result = JSON.parse(text);
    if (slug.includes("matrix")) {
      assert.equal(result.length, 3);
      result.forEach((row, i) => {
        assert.equal(row[i], 0);
        assert.equal(row.length, 3);
        assert(row.every(Number.isFinite));
      });
    } else {
      assert.equal(result.status, "OK");
      assert(Number.isFinite(result.location.latitude));
      assert(result.nearby.length > 0);
    }
    assert((await events(page)).some((e) => e[1] === "demo_success"));
  }
  const basicRequests = [];
  page.on("request", request => basicRequests.push(new URL(request.url()).pathname));
  await page.goto("https://rangefind.dev/basic/?q=secret");
  await page.waitForSelector("#out article");
  assert(basicRequests.some(path => path.startsWith("/basic/text-index/browser/")));
  assert(!basicRequests.some(path => path.endsWith(".wasm")));
  await page.fill("#q", "range");
  await page.click("button");
  const f = page.frames().find((f) => f.url().includes("demo-events"));
  assert.equal(new URL(f.url()).origin, "https://osm.rangefind.dev");
  assert(await f.evaluate(() => {
    try {
      return !parent.document;
    } catch (error) {
      return error.name === "SecurityError";
    }
  }));
  await f.waitForFunction(
    () => window.dataLayer?.some((e) => e[1] === "demo_success"),
    null,
    { timeout: 4000, polling: 100 },
  );
  assert(!JSON.stringify(await events(f)).includes("secret"));
  await page.goto("https://rangefind.dev/");
  assert.equal(await page.evaluate(() => document.body.scrollWidth), 375);
  await page.evaluate(() => {
    for (const a of document.links) {
      a.addEventListener("click", (e) => e.preventDefault());
      a.click();
    }
  });
  for (const name of ["demo_open", "github_click", "npm_click"])
    assert((await events(page)).some((e) => e[1] === name));
  if (process.env.TEST_ATLAS) {
    await page.setViewportSize({ width: 1280, height: 900 });
    await page.goto("https://rangefind.dev/map/?test=private", {
      waitUntil: "domcontentloaded",
    });
    await page.waitForFunction(
      () => document.querySelector('[title$="indexed places"]'),
      null,
      { timeout: 30000 },
    );
    await page.fill("#queryInput", "Montréal");
    await page.click("#searchButton");
    const frame = page.frames().find((f) => f.url().includes("demo-events"));
    await frame.waitForFunction(
      () => window.dataLayer?.some((e) => e[1] === "demo_success"),
      null,
      { timeout: 45000, polling: 200 },
    );
    const payload = JSON.stringify(await events(frame));
    assert(!/Montréal|private|latitude|longitude/.test(payload));
    assert(payload.includes('"demo":"map"'));
    console.log("Atlas search and payload check passed");
  }
  if (process.env.OSM_STATUS_HTML) {
    await page.goto("https://osm.rangefind.dev/");
    assert((await events(page)).some((e) => e[0] === "config"));
    const dataset = JSON.parse(
      await page.locator('script[type="application/ld+json"]').textContent(),
    );
    assert(dataset.creator.name && dataset.description.length >= 50);
  }
  assert.deepEqual(errors, []);
  console.log(
    "Live examples, mobile width and isolated Analytics checks passed",
  );
} finally {
  await b.close();
}
