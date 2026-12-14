import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { gunzipSync } from "node:zlib";
import {
  OSM_DISPLAY_FIELDS,
  OSM_INTEGRATION_SCHEMA_VERSION,
  createOsmIndexConfig
} from "../src/integrations/osm/schema.js";
import { buildOsmIndex, buildOsmShardedIndex, writeOsmSite } from "../src/integrations/osm/node/builder.js";
import { docPayload } from "../src/scan_doc.js";
import { createNodeSearch } from "../src/runtime.node.js";
import { searchAlongRouteOsm, searchOsmQuery } from "../src/integrations/osm/query.js";

test("OSM integration publishes the canonical Rangefind schema", () => {
  const config = createOsmIndexConfig({
    region: "quebec",
    rqa: true,
    workerCount: 6,
    buildProgressLogMs: 0
  });
  assert.equal(OSM_INTEGRATION_SCHEMA_VERSION, 6);
  assert.equal(config.input, "data/osm-rqa-places.jsonl");
  assert.equal(config.output, "public/rangefind");
  assert.equal(config.scanWorkers, 6);
  assert.equal(config.builderWorkerCount, 6);
  assert.equal(config.codeStorePreloadMaxBytes, 3 * 1024 * 1024 * 1024);
  assert.equal(config.geoCapsuleDocPageCachePages, 4096);
  assert.deepEqual(config.geo, [{ name: "location", latPath: "geo_lat", lonPath: "geo_lon" }]);
  assert.deepEqual(config.display, [...OSM_DISPLAY_FIELDS, { name: "title", path: "name" }]);
  assert.equal(config.omitEmptyDisplayFields, true);
  assert.deepEqual(config.authority.map(field => field.name), ["address", "address_interpolation", "postcode", "street"]);
  assert.deepEqual(config.rankPrior, { field: "prominence", boost: 0.45, overfetch: 4 });
  assert.equal(config.fields.find(field => field.name === "aliases")?.phrase, true);
  assert.equal(config.suggest.find(field => field.path === "aliases")?.weightPath, "population");
  assert.ok(config.geoCapsuleFields.includes("details"));
  assert.ok(config.facets.some(field => field.name === "wheelchair"));
  assert.deepEqual(config.blockFilterFields, [
    "category", "type", "population", "prominence", "location.lat", "location.lon"
  ]);
  assert.ok(config.filterBitmapFacetValues.type.includes("cinema"));
  assert.deepEqual(config.meta.additional_sources, [{
    source: "Référentiel québécois des adresses (RQA)",
    attribution: "Gouvernement du Québec",
    license: "CC-BY-4.0"
  }]);
  assert.equal(config.buildProgressLogMs, 0);
});

test("sparse display omits only empty text and leaves generic defaults alone", () => {
  const display = ["name", "lat", "open", "details", "absent", { name: "unit", path: "address.unit" }];
  const doc = { id: "node/1", name: "Place", lat: 0, open: false, details: { fee: "no" }, address: { unit: "" } };
  const dense = docPayload(doc, { display }, 0);
  assert.equal(dense.absent, "");
  assert.equal(dense.unit, "");
  const sparse = docPayload(doc, { display, omitEmptyDisplayFields: true }, 0);
  assert.deepEqual(sparse, {
    id: doc.id, index: 0, name: doc.name, lat: 0, open: false, details: doc.details, title: doc.id, url: ""
  });
});

test("OSM multi-worker builds resolve same-type localities by population across both document formats", async () => {
  const root = await mkdtemp(join(tmpdir(), "rangefind-osm-population-"));
  try {
    const input = join(root, "places.jsonl");
    const docs = [60, 847].map((population, index) => ({
      id: "node/" + index, name: "Brouch", search_name: "Brouch", category: "place",
      type: "village", lat: 49.7 + index / 10, lon: 6, population
    }));
    await writeFile(input, docs.map(doc => JSON.stringify(doc)).join("\n"));
    const { config } = await buildOsmIndex({ root, input, workerCount: 2, buildProgressLogMs: 0 });
    const engine = await createNodeSearch({ source: join(root, config.output) });
    try {
      const packed = await engine.hydrateRows([[0, 1], [1, 1]], { preferDocPages: false });
      const pages = await engine.hydrateRows([[0, 1], [1, 1]], { preferDocPages: "force" });
      assert.deepEqual(packed, pages);
      assert.equal(packed[0].title, "Brouch");
      assert.equal(Object.hasOwn(packed[0], "unit"), false);
      const result = await searchOsmQuery(engine, { q: "Brouch" });
      assert.equal(result.results[0].id, "node/1");
      assert.equal(result.results[0].population, 847);
    } finally {
      await engine.close();
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("OSM integration publishes arbitrary additional-source attribution", () => {
  const config = createOsmIndexConfig({
    additionalSources: [{
      source: "OpenAddresses",
      attribution: "Adapted from Statistics Canada",
      license: "Statistics Canada Open Licence"
    }]
  });
  assert.deepEqual(config.meta.additional_sources, [{
    source: "OpenAddresses",
    attribution: "Adapted from Statistics Canada",
    license: "Statistics Canada Open Licence"
  }]);
});

test("OSM integration applies national-scale builder tuning without another index format", () => {
  const config = createOsmIndexConfig({ region: "us", workerCount: 2 });
  assert.equal(config.docLayoutStrategy, "doc-id");
  assert.equal(config.postingGzipLevel, 3);
  assert.equal(config.segmentMergeFanIn, 512);
  assert.equal(config.codeStorePreloadMaxBytes, 3 * 1024 * 1024 * 1024);
  assert.equal(config.buildTelemetryPath, "osm-us-build-telemetry.json");
  assert.equal(config.sidecar, undefined);
});

test("Node OSM integration writes config, demo metadata, and both browser bundles", async () => {
  const root = await mkdtemp(join(tmpdir(), "rangefind-osm-integration-"));
  try {
    const runtimeBundlePath = join(root, "runtime.input.js");
    const osmBundlePath = join(root, "osm.input.js");
    await writeFile(runtimeBundlePath, "runtime");
    await writeFile(osmBundlePath, "osm");
    const site = writeOsmSite({
      root,
      region: "quebec",
      rqa: true,
      workerCount: 3,
      runtimeBundlePath,
      osmBundlePath
    });
    const config = JSON.parse(await readFile(site.configPath, "utf8"));
    const demo = JSON.parse(await readFile(join(root, "public", "osm-demo.json"), "utf8"));
    assert.equal(config.input, "data/osm-rqa-places.jsonl");
    assert.equal(config.scanWorkers, 3);
    assert.deepEqual(demo, { region: "quebec", rqa: true, center: [-73.6, 45.55], zoom: 12 });
    assert.equal(await readFile(join(root, "public", "runtime.browser.js"), "utf8"), "runtime");
    assert.equal(await readFile(join(root, "public", "osm.browser.js"), "utf8"), "osm");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("Node OSM integration builds a normal searchable Rangefind index", async () => {
  const root = await mkdtemp(join(tmpdir(), "rangefind-osm-build-"));
  try {
    await mkdir(join(root, "data"), { recursive: true });
    await writeFile(join(root, "data", "osm-places.jsonl"), [{
      id: "node/1",
      name: "Testville",
      search_name: "Testville",
      body: "city place",
      category: "place",
      type: "city",
      lat: 45.5,
      lon: -73.6,
      geo_lat: 45.5,
      geo_lon: -73.6
    }, {
      id: "node/2",
      name: "Testville Cinema",
      search_name: "Testville Cinema",
      aliases: ["Picture House", "Salle obscure"],
      body: "cinema amenity",
      category: "amenity",
      type: "cinema",
      lat: 45.51,
      lon: -73.61,
      geo_lat: 45.51,
      geo_lon: -73.61
    }, {
      id: "way/3",
      name: "Test Road",
      search_name: "Test Road",
      body: "primary highway",
      category: "highway",
      type: "primary",
      street: "Test Road",
      city: "Testville",
      street_authority: "Test Road, Testville",
      prominence: 0.05,
      lat: 45.505,
      lon: -73.605,
      geo_lat: 45.505,
      geo_lon: -73.605
    }, {
      id: "way/4",
      name: "Second Road",
      search_name: "Second Road",
      body: "secondary highway",
      category: "highway",
      type: "secondary",
      street: "Second Road",
      city: "Testville",
      street_authority: "Second Road, Testville",
      prominence: 0.05,
      lat: 45.5051,
      lon: -73.6051,
      geo_lat: 45.5051,
      geo_lon: -73.6051
    }, {
      id: "node/5",
      name: "Tim Hortons",
      search_name: "Tim Hortons",
      body: "fast food amenity coffee",
      category: "amenity",
      type: "fast_food",
      details: { opening_hours: "24/7", wheelchair: "yes", payment_contactless: "yes" },
      lat: 45.502,
      lon: -73.6,
      geo_lat: 45.502,
      geo_lon: -73.6
    }, {
      id: "node/6",
      name: "Tim Hortons",
      search_name: "Tim Hortons",
      body: "fast food amenity coffee",
      category: "amenity",
      type: "fast_food",
      details: { opening_hours: "24/7", wheelchair: "yes", payment_contactless: "yes" },
      lat: 45.56,
      lon: -73.6,
      geo_lat: 45.56,
      geo_lon: -73.6
    }, {
      id: "node/7",
      name: "Tim Hortons",
      search_name: "Tim Hortons",
      body: "fast food amenity coffee",
      category: "amenity",
      type: "fast_food",
      details: { opening_hours: "Mo-Su 00:00-24:00", wheelchair: "yes", payment_contactless: "yes" },
      lat: 45.515,
      lon: -73.578,
      geo_lat: 45.515,
      geo_lon: -73.578
    }].map(doc => JSON.stringify(doc)).join("\n"));
    const built = await buildOsmIndex({
      root,
      region: "luxembourg",
      rqa: false,
      workerCount: 1,
      buildProgressLogMs: 0,
      config: { filterBitmapMaxFacetValues: 1 },
      runtimeBundlePath: join(root, "missing-runtime.js"),
      osmBundlePath: join(root, "missing-osm.js")
    });
    const manifest = JSON.parse(await readFile(join(root, "public", "rangefind", "manifest.json"), "utf8"));
    const filterBitmaps = JSON.parse(gunzipSync(
      await readFile(join(root, "public", "rangefind", "filter-bitmaps", "manifest.json.gz"))
    ));
    assert.equal(manifest.total, 7);
    assert.equal(manifest.features.geo, true);
    assert.equal(manifest.features.geoCapsules, true);
    assert.equal(manifest.features.geoCategoryCells, true);
    assert.equal(manifest.geo.fields.location.category_cells[0].facet, "type");
    // High-cardinality facets skip blanket bitmap generation, but the OSM
    // category vocabulary still materializes its explicitly selected types.
    assert.equal(Object.keys(filterBitmaps.fields.type.values).length, 2);
    const engine = await createNodeSearch({ source: join(root, "public", "rangefind") });
    const nearbyCinema = await engine.search({
      size: 1,
      filters: { facets: { type: ["cinema"] } },
      geo: {
        near: { lat: 45.5, lon: -73.6, radiusMeters: 5000 },
        sort: "distance"
      },
      trace: true
    });
    assert.equal(nearbyCinema.results[0]?.name, "Testville Cinema");
    assert.equal(nearbyCinema.results[0]?.title, "Testville Cinema");
    assert.equal(Object.hasOwn(nearbyCinema.results[0], "unit"), false);
    assert.equal(nearbyCinema.results[0]?.id, "node/2");
    assert.equal(nearbyCinema.stats.docPayloadLane, "geoCapsules");
    assert.equal(nearbyCinema.stats.geoCapsuleHits, 1);
    assert.doesNotMatch(nearbyCinema.stats.geoLane, /CategoryCells$/u);
    assert.equal(nearbyCinema.stats.geoCategoryCellBlocksFetched, 0);
    assert.ok(nearbyCinema.stats.trace.spans.some(span => span.name === "filterBitmaps.fetch"));
    assert.ok(!nearbyCinema.stats.trace.spans.some(span => span.name === "docValues.fetch"));
    assert.equal(
      nearbyCinema.stats.trace.spans.find(span => span.name === "manifest.fetch")?.count,
      2
    );
    const aliasSearch = await engine.search({ q: "picture house", size: 3 });
    assert.equal(aliasSearch.results[0]?.id, "node/2");
    const aliasSuggest = await engine.suggest({ q: "pict", size: 3 });
    assert.equal(aliasSuggest.suggestions[0]?.text, "Picture House");
    const street = await engine.search({ q: "Test Road Testville", size: 5, trace: true });
    assert.equal(street.results[0]?.id, "way/3");
    assert.equal(street.results[0]?.category, "highway");
    assert.ok(!street.stats.trace.spans.some(span => span.name === "postings.fetch"));
    const intersection = await searchOsmQuery(engine, {
      q: "Test Road & Second Road Testville",
      size: 5,
      trace: true
    });
    assert.equal(intersection.results[0]?.type, "intersection");
    assert.equal(intersection.results[0]?.city, "Testville");
    assert.equal(intersection.stats.plannerLane, "osmIntersectionLocality");
    const alongRoute = await searchAlongRouteOsm(engine, {
      route: {
        type: "LineString",
        coordinates: [[-73.62, 45.49], [-73.57, 45.52]]
      },
      query: "wheelchair-accessible Tim Hortons open now with contactless",
      corridorMeters: 1000,
      limit: 20,
      at: "2026-08-03T15:00:00Z",
      timeZone: "UTC",
      trace: true
    });
    assert.deepEqual(alongRoute.results.map(result => result.id), ["node/5", "node/7"]);
    assert.ok(alongRoute.results.every(result => result.openNow === true));
    assert.ok(alongRoute.results.every(result => result.routeDistanceMeters <= 1000));
    assert.ok(alongRoute.results[1].routeProgressMeters > alongRoute.results[0].routeProgressMeters);
    assert.ok(alongRoute.results.every(result => Number.isFinite(result.rejoinPoint?.lat)));
    assert.equal(alongRoute.stats.plannerLane, "osmRouteCorridor");
    assert.equal(alongRoute.stats.geoRouteSorted, true);
    assert.equal(built.config.output, "public/rangefind");
    assert.equal(built.seconds >= 0, true);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("Sharded OSM build embeds the category lexicon and keeps categories local", async () => {
  const root = await mkdtemp(join(tmpdir(), "rangefind-osm-sharded-"));
  try {
    await mkdir(join(root, "data"), { recursive: true });
    const doc = (id, fields) => `${JSON.stringify({ id, ...fields })}\n`;
    // Quebec shard: a cinema POI near Montreal plus its host city.
    await writeFile(join(root, "data", "quebec.jsonl"),
      doc("node/1", {
        name: "Cinéma Beaubien", search_name: "Cinéma Beaubien", body: "cinema amenity",
        category: "amenity", type: "cinema",
        lat: 45.535, lon: -73.58, geo_lat: 45.535, geo_lon: -73.58
      })
      // This cinema has the exact type but no category word in its text.
      + doc("node/4", {
        name: "Le Palace", search_name: "Le Palace",
        category: "amenity", type: "cinema",
        lat: 45.55, lon: -73.58, geo_lat: 45.55, geo_lon: -73.58
      })
      + doc("node/2", {
        name: "Montréal", search_name: "Montréal", body: "city place",
        category: "place", type: "city", population: 1704694,
        lat: 45.5032, lon: -73.5698, geo_lat: 45.5032, geo_lon: -73.5698
      }));
    // Uganda shard: a village literally named Cinema — the old planner's trap.
    await writeFile(join(root, "data", "uganda.jsonl"),
      doc("node/3", {
        name: "Cinema", search_name: "Cinema", body: "village place",
        category: "place", type: "village",
        lat: -0.3408, lon: 31.739, geo_lat: -0.3408, geo_lon: 31.739
      }));
    const output = join(root, "public", "rangefind");
    const built = await buildOsmShardedIndex({
      output,
      workerCount: 1,
      buildProgressLogMs: 0,
      shards: [
        { id: "quebec", input: join(root, "data", "quebec.jsonl") },
        { id: "uganda", input: join(root, "data", "uganda.jsonl") }
      ]
    });
    const lexicon = built.rootManifest.category_lexicon;
    assert.equal(built.rootManifest.features.geoCapsules, true);
    assert.ok(built.rootManifest.shards.every(shard => shard.features?.geoCapsules === true));
    assert.equal(built.rootManifest.features.geoCategoryCells, true);
    assert.equal(
      built.rootManifest.shards.find(shard => shard.id === "quebec")?.features?.geoCategoryCells,
      true
    );
    assert.equal(
      built.rootManifest.shards.find(shard => shard.id === "uganda")?.features?.geoCategoryCells,
      true
    );
    assert.equal(lexicon.facet, "type");
    assert.ok(lexicon.types.includes("cinema"));
    // Place values never gate as categories ("Quebec City" stays a city).
    assert.ok(!lexicon.types.includes("village"));
    assert.ok(!lexicon.types.includes("city"));
    assert.equal(lexicon.aliases.cinema, "cinema");
    assert.equal(lexicon.aliases["movie theater"], "cinema");

    const engine = await createNodeSearch({ source: output });
    // Anchored near Montreal, "cinema" is a nearest-first category search —
    // not a teleport to the same-named village.
    const near = await searchOsmQuery(engine, {
      q: "cinema", size: 5, near: { lat: 45.5, lon: -73.57 }
    });
    assert.equal(near.stats.plannerLane, "osmCategoryNearby");
    assert.deepEqual(near.results.map(hit => hit.name), ["Cinéma Beaubien", "Le Palace"]);
    const city = await searchOsmQuery(engine, { q: "cinema Montreal", size: 5 });
    assert.deepEqual(city.results.map(hit => hit.id), ["node/1", "node/4"]);
    assert.equal(near.stats.osmIntentCategoryFacet, true);
    assert.equal(near.stats.shardsQueried, 1);
    assert.deepEqual(near.stats.osmIntentCoverageShards, ["quebec"]);
    // The French alias resolves through the embedded lexicon too.
    const french = await searchOsmQuery(engine, {
      q: "cinéma près de moi", size: 5, near: { lat: 45.5, lon: -73.57 }
    });
    assert.equal(french.stats.plannerLane, "osmCategoryNearby");
    assert.equal(french.resolvedQuery, "Cinema nearby");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

for (const docPageSize of [16, 32]) {
  test(`OSM page-only map resolves multilingual localities and distinct venues (${docPageSize} rows/page)`, async t => {
    const root = await mkdtemp(join(tmpdir(), "rangefind-map-alias-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const input = join(root, "places.jsonl");
    const venue = { name: "Filmmuseum", category: "amenity", type: "cinema", house_number: "11", city: "München",
      lat: 48.141, lon: 11.581, street: "Test Avenue" };
    const docs = [
      { id: "node/1", name: "München", aliases: ["Munich", "Monaco di Baviera"], category: "place",
        type: "city", population: 1500000, lat: 48.14, lon: 11.58 },
      { ...venue, id: "node/2" },
      { ...venue, id: "way/3", street: "Test Ave.", lat: 48.14101 },
      ...Array.from({ length: 32 }, (_, i) => ({
        id: `node/${i + 4}`, name: `Testpark ${i}`, category: "leisure", type: "park", lat: 48.12, lon: 11.58
      })),
      { ...venue, id: "node/36", lat: 48.16, street: "Other Avenue" }
    ].map(doc => ({ ...doc, geo_lat: doc.lat, geo_lon: doc.lon, search_name: doc.name, body: doc.type }));
    await writeFile(input, docs.map(JSON.stringify).join("\n"));
    const { config } = await buildOsmIndex({ root, input, workerCount: 1, buildProgressLogMs: 0, config: { docPageSize } });
    const source = join(root, config.output);
    const manifest = JSON.parse(await readFile(join(source, "manifest.min.json")));
    assert.equal(manifest.docs.pages.page_size, docPageSize);
    delete manifest.docs.pointers;
    for (const dir of ["packs", "pointers"]) await rm(join(source, "docs", dir), { recursive: true });
    const engine = await createNodeSearch({ source, manifest, textDocPageHydration: false });
    t.after(() => engine.close());
    for (const alias of ["Munich", "Monaco di Baviera"]) {
      const response = await searchOsmQuery(engine, { q: `cinema in ${alias}` });
      assert.equal(response.stats.osmIntentLocality, "München");
      assert.equal(response.stats.osmPlaceDuplicatesCollapsed, 1);
      assert.deepEqual(response.results.map(r => r.id), ["node/2", "node/36"]);
      assert.ok(response.results[0].distanceMeters < response.results[1].distanceMeters);
    }
    const address = await searchOsmQuery(engine, { q: "11 Test Ave Munich" });
    assert.equal(address.stats.plannerLane, "osmStreetLocality");
    assert.equal(address.results[0].id, "node/2");
    const last = await engine.hydrateRows([[35, 0]], { preferDocPages: false });
    assert.equal(last[0].id, "node/36");
  });
}
