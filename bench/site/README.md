# Search visibility checks

Run from a full checkout with the Rust and Wasm toolchains in the main README.
Browser tests require Chrome or a Playwright
Chromium install. Omit CHROME_CHANNEL for the latter.

From the repository root, build the same inputs as the Pages workflow.

```sh
npm ci
npm run build
npm run build:example
npm run build:osm-demo
GA_MEASUREMENT_ID=G-TEST PATH_PREFIX=/ npm run build --workspace rangefind-site
npm run check:seo
node --test bench/site/check-browser-text.mjs
npm ci --prefix bench/site
CHROME_CHANNEL=chrome TEST_ATLAS=1 OSM_STATUS_HTML=../osm-rangefind-index/public/index.html node bench/site/check-examples.mjs
```

The browser check routes the production domain to local files and intercepts
the Analytics loader. It queries the live public OSM service. Omit OSM_STATUS_HTML
to skip the companion site, or TEST_ATLAS to skip the full map and MapLibre.
The metadata and snippet checks in check:seo work without an OSM connection.

To regenerate the comparison, run the following after building the package.
Supply the original French Wikipedia JSONL extract or a new snapshot with
at least 10,000 distinct records containing id, title and body. The runner
retains 512 Unicode code points of body per record. Check corpusSHA256 in
results.json to identify the normalized input. The site reads the new results
directly when rebuilt. Inspect the per-query results before publishing.

```sh
cd bench/site
CHROME_CHANNEL=chrome npm run bench -- /path/to/frwiki.jsonl
```

## Release verification

When the analytics frame changes, copy the production build of
`site/_site/demo-events.html` to the OSM public bucket at `demo-events.html`
with HTML content type and no-cache before deploying Pages. The separate
origin keeps analytics out of the demo DOM. In Chrome, verify collection
requests for both demos contain only the clean page path and demo category,
without search terms or coordinates. The local loader stub cannot test delivery.

Deploy the Rangefind site before publishing the OSM status page so the new
links resolve. Check the published timestamps and counts against the committed
manifest. Test the dataset on the OSM URL and the application on /map/ in
Google's Rich Results Test. After deployment, validate the resolved Dataset
issue and inspect /docs/multilingual/ and both new guides in Search Console.

In GA4 compare demo_open, demo_success, github_click and npm_click by landing
page. A demo_open is an attempt. demo_success is emitted once per document
after a successful search or example. The isolated demo frames can have
separate attribution, so these counts cannot establish a user-level funnel.
Check DebugView on the deployment before designating demo_success a key event.

At 28 and 56 days compare Web impressions, positions and clicks by query group
(geocoding, matrix, travel time), Google AI feature impressions and clicks,
and engaged ChatGPT sessions separately. Keep raw counts. Repeat a fresh
agent test for installation, both geocoding directions, a three-stop matrix
and MCP setup. Record the page cited, version and whether each example runs.
