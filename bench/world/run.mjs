#!/usr/bin/env node
// Comprehensive live benchmark suite for the full Rangefind world OSM index.
//
// Usage:
//   npm run bench:world
//   node bench/world/run.mjs --base-url https://osm.rangefind.dev/ --warm-runs 2 --shard-sample 15
//   node bench/world/run.mjs --suites text,address,reverse,shards --no-write

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";

import { createSearch } from "../../dist/rangefind_wasm.mjs";
import { openRouteCatalogUrl } from "../../examples/osm-geo/clients/route_federation.js";

const here = dirname(fileURLToPath(import.meta.url));
const ALL_SUITES = ["text", "typo", "address", "suggest", "reverse", "geo", "route", "concurrent", "shards"];
const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);

function printHelp() {
  console.log(`Full-world Rangefind index benchmark

Usage:
  node bench/world/run.mjs [options]

Options:
  --base-url <url>     Index root URL (default: https://osm.rangefind.dev/)
  --suites <csv>       Comma-separated suites (default: all)
                       Available: ${ALL_SUITES.join(",")}
  --warm-runs <n>      Warm repeats per case (default: 2)
  --shard-sample <n>   Total shards to validate in shards suite (default: 20)
  --cold-per-case      Open a fresh engine for every cold case in search suites
  --timeout-ms <ms>    Per-request HTTP timeout (default: 30000)
  --out-json <path>    JSON report output path (default: bench/world/results.json)
  --out-md <path>      Markdown report output path (default: bench/world/results.md)
  --no-write           Skip writing results.json and results.md
  --help, -h           Show this help
`);
}

function parseArgs(argv) {
  const opts = {
    baseUrl: "https://osm.rangefind.dev/",
    suites: [...ALL_SUITES],
    warmRuns: 2,
    shardSample: 20,
    coldPerCase: false,
    timeoutMs: 30000,
    outJson: resolve(here, "results.json"),
    outMd: resolve(here, "results.md"),
    writeFiles: true,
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
    } else if (arg === "--base-url") {
      opts.baseUrl = next();
    } else if (arg === "--suites") {
      opts.suites = next().split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
      for (const s of opts.suites) {
        if (!ALL_SUITES.includes(s)) throw new Error(`Unknown suite "${s}". Valid: ${ALL_SUITES.join(", ")}`);
      }
    } else if (arg === "--warm-runs") {
      opts.warmRuns = Number(next());
      if (!Number.isInteger(opts.warmRuns) || opts.warmRuns < 0) throw new Error("Invalid --warm-runs");
    } else if (arg === "--shard-sample") {
      opts.shardSample = Number(next());
      if (!Number.isInteger(opts.shardSample) || opts.shardSample < 1) throw new Error("Invalid --shard-sample");
    } else if (arg === "--cold-per-case") {
      opts.coldPerCase = true;
    } else if (arg === "--timeout-ms") {
      opts.timeoutMs = Number(next());
      if (!Number.isFinite(opts.timeoutMs) || opts.timeoutMs < 1000) throw new Error("Invalid --timeout-ms");
    } else if (arg === "--out-json") {
      opts.outJson = resolve(next());
    } else if (arg === "--out-md") {
      opts.outMd = resolve(next());
    } else if (arg === "--no-write") {
      opts.writeFiles = false;
    } else {
      throw new Error(`Unknown option: ${arg}`);
    }
  }
  if (!opts.baseUrl.endsWith("/")) opts.baseUrl += "/";
  return opts;
}

function createInstrumentedFetch(timeoutMs) {
  const counters = {
    requests: 0,
    rangeRequests: 0,
    fullRequests: 0,
    bytes: 0,
    errors: 0,
    statusCounts: {},
  };

  function hasRangeHeader(input, init) {
    const h = init?.headers ?? (input instanceof Request ? input.headers : undefined);
    if (!h) return false;
    if (h instanceof Headers) return h.has("range");
    if (Array.isArray(h)) return h.some(([k]) => String(k).toLowerCase() === "range");
    return Object.keys(h).some(k => k.toLowerCase() === "range");
  }

  async function fetchWrapped(input, init) {
    const timeoutSignal = AbortSignal.timeout(timeoutMs);
    const signal = init?.signal
      ? (typeof AbortSignal.any === "function" ? AbortSignal.any([init.signal, timeoutSignal]) : init.signal)
      : timeoutSignal;
    const isRangeHeader = hasRangeHeader(input, init);
    counters.requests += 1;
    try {
      const response = await globalThis.fetch(input, { ...init, signal });
      const statusKey = String(response.status);
      counters.statusCounts[statusKey] = (counters.statusCounts[statusKey] || 0) + 1;
      if (response.status === 206 || isRangeHeader) counters.rangeRequests += 1;
      else counters.fullRequests += 1;
      if (NULL_BODY_STATUSES.has(response.status)) {
        return response;
      }
      const buf = await response.arrayBuffer();
      counters.bytes += buf.byteLength;
      return new Response(buf, {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers,
      });
    } catch (error) {
      counters.errors += 1;
      throw error;
    }
  }

  return {
    fetch: fetchWrapped,
    snapshot() {
      return {
        requests: counters.requests,
        rangeRequests: counters.rangeRequests,
        fullRequests: counters.fullRequests,
        bytes: counters.bytes,
        errors: counters.errors,
      };
    },
    delta(before) {
      return {
        requests: counters.requests - before.requests,
        rangeRequests: counters.rangeRequests - before.rangeRequests,
        fullRequests: counters.fullRequests - before.fullRequests,
        bytes: counters.bytes - before.bytes,
        errors: counters.errors - before.errors,
      };
    },
    totals() {
      return { ...counters, statusCounts: { ...counters.statusCounts } };
    },
  };
}

function statsOf(values) {
  const nums = values.filter(v => typeof v === "number" && Number.isFinite(v)).sort((a, b) => a - b);
  if (!nums.length) return { count: 0, min: 0, mean: 0, p50: 0, p95: 0, p99: 0, max: 0 };
  const pct = p => {
    const idx = Math.min(nums.length - 1, Math.max(0, Math.ceil((p / 100) * nums.length) - 1));
    return nums[idx];
  };
  const sum = nums.reduce((a, b) => a + b, 0);
  return {
    count: nums.length,
    min: round1(nums[0]),
    mean: round1(sum / nums.length),
    p50: round1(pct(50)),
    p95: round1(pct(95)),
    p99: round1(pct(99)),
    max: round1(nums[nums.length - 1]),
  };
}

function round1(n) {
  return Math.round(n * 10) / 10;
}

function round2(n) {
  return Math.round(n * 100) / 100;
}

function formatKb(bytes) {
  return `${round1(bytes / 1024)} KB`;
}

function extractHits(kind, response) {
  if (!response) return [];
  if (kind === "suggest" || kind === "osm.suggest") {
    return response.suggestions || response.results || (Array.isArray(response) ? response : []);
  }
  return response.results || [];
}

function rowText(row) {
  if (!row || typeof row !== "object") return String(row ?? "");
  return [
    row.name,
    row.search_name,
    row.address,
    row.city,
    row.state,
    row.country,
    row.label,
    row.text,
    row.displayName,
    row.formatted_address,
    row.id,
  ]
    .filter(Boolean)
    .join(" ")
    .toLowerCase();
}

function checkHits(caseItem, kind, response) {
  const hits = extractHits(kind, response);
  const minHits = caseItem.minHits ?? 1;
  if (hits.length < minHits) {
    return { ok: false, hitCount: hits.length, reason: `expected >=${minHits} hits, got ${hits.length}` };
  }
  if (kind === "reverse" || kind === "osm.reverseGeocode") {
    if (!hits[0]?.id) {
      return { ok: false, hitCount: hits.length, reason: "first reverseGeocode result missing id" };
    }
    return { ok: true, hitCount: hits.length, topLabel: hits[0].name || hits[0].address || hits[0].id };
  }
  if (Array.isArray(caseItem.expectAny) && caseItem.expectAny.length > 0) {
    const top = hits.slice(0, 5).map(rowText).join(" | ");
    const matched = caseItem.expectAny.some(needle => top.includes(String(needle).toLowerCase()));
    if (!matched) {
      return {
        ok: false,
        hitCount: hits.length,
        topLabel: hits[0]?.name || hits[0]?.label || hits[0]?.id || "",
        reason: `none of [${caseItem.expectAny.join(", ")}] in top 5`,
      };
    }
  }
  if (Array.isArray(caseItem.expectShard) && caseItem.expectShard.length > 0) {
    const top5 = hits.slice(0, 5);
    const matched = top5.some(row => {
      const shard = String(row?.shard || "").toLowerCase();
      return caseItem.expectShard.some(allowed => shard === allowed.toLowerCase() || shard.startsWith(`${allowed.toLowerCase()}/`));
    });
    if (!matched) {
      return {
        ok: false,
        hitCount: hits.length,
        topLabel: hits[0]?.name || hits[0]?.label || hits[0]?.id || "",
        reason: `expected shard in [${caseItem.expectShard.join(", ")}], got [${top5.map(r => r?.shard || "?").join(", ")}]`,
      };
    }
  }
  if (Array.isArray(caseItem.expectTypes) && caseItem.expectTypes.length > 0) {
    const firstType = String(hits[0]?.type || "").toLowerCase();
    if (!caseItem.expectTypes.map(t => t.toLowerCase()).includes(firstType)) {
      return {
        ok: false,
        hitCount: hits.length,
        topLabel: hits[0]?.name || hits[0]?.label || hits[0]?.id || "",
        reason: `expected top type in [${caseItem.expectTypes.join(", ")}], got "${firstType || "none"}"`,
      };
    }
  }
  if (Array.isArray(caseItem.expectNotTypes) && caseItem.expectNotTypes.length > 0) {
    const firstType = String(hits[0]?.type || "").toLowerCase();
    if (caseItem.expectNotTypes.map(t => t.toLowerCase()).includes(firstType)) {
      return {
        ok: false,
        hitCount: hits.length,
        topLabel: hits[0]?.name || hits[0]?.label || hits[0]?.id || "",
        reason: `unexpected top type "${firstType}"`,
      };
    }
  }
  return {
    ok: true,
    hitCount: hits.length,
    topLabel: hits[0]?.name || hits[0]?.label || hits[0]?.text || hits[0]?.id || "",
  };
}

async function invokeEngine(engine, kind, params) {
  switch (kind) {
    case "text":
    case "typo":
    case "address":
    case "osm.search":
      return engine.osm.search(params);
    case "suggest":
    case "osm.suggest":
      return engine.osm.suggest(params);
    case "reverse":
    case "osm.reverseGeocode":
      return engine.osm.reverseGeocode(params);
    case "search":
    case "geo":
      return engine.search(params);
    default:
      throw new Error(`Unsupported query kind: ${kind}`);
  }
}

async function runSearchSuite(suiteName, items, opts, net) {
  console.log(`\n▶ Suite: ${suiteName} (${items.length} cases, warmRuns=${opts.warmRuns}, coldPerCase=${opts.coldPerCase})`);
  const results = [];
  let sharedEngine = null;
  let sharedOpenMs = 0;

  try {
    if (!opts.coldPerCase) {
      const t0 = performance.now();
      sharedEngine = await createSearch({ baseUrl: opts.baseUrl, fetch: net.fetch });
      sharedOpenMs = round1(performance.now() - t0);
    }

    for (const item of items) {
      const kind = item.mode === "search" ? "search" : suiteName;
      let engine = sharedEngine;
      let openedLocally = false;
      let coldOpenMs = 0;
      const caseResult = {
        id: item.id,
        label: item.label,
        ok: false,
        hitCount: 0,
        topLabel: "",
        coldMs: 0,
        coldOpenMs: 0,
        coldRequests: 0,
        coldRangeRequests: 0,
        coldBytes: 0,
        warmMs: [],
        warmMeanMs: 0,
        warmRequests: 0,
        warmBytes: 0,
        error: null,
        reason: null,
      };

      try {
        const beforeOpen = net.snapshot();
        if (opts.coldPerCase) {
          const to = performance.now();
          engine = await createSearch({ baseUrl: opts.baseUrl, fetch: net.fetch });
          coldOpenMs = round1(performance.now() - to);
          openedLocally = true;
        }
        const beforeCold = opts.coldPerCase ? beforeOpen : net.snapshot();
        const tc = performance.now();
        const coldResponse = await invokeEngine(engine, kind, item.params);
        const coldMs = performance.now() - tc;
        const coldDelta = net.delta(beforeCold);

        const check = checkHits(item, kind, coldResponse);
        caseResult.ok = check.ok;
        caseResult.hitCount = check.hitCount;
        caseResult.topLabel = check.topLabel || "";
        caseResult.reason = check.reason || null;
        caseResult.coldMs = round1(coldMs);
        caseResult.coldOpenMs = coldOpenMs;
        caseResult.coldRequests = coldDelta.requests;
        caseResult.coldRangeRequests = coldDelta.rangeRequests;
        caseResult.coldBytes = coldDelta.bytes;

        const beforeWarm = net.snapshot();
        for (let r = 0; r < opts.warmRuns; r++) {
          const tw = performance.now();
          await invokeEngine(engine, kind, item.params);
          caseResult.warmMs.push(round1(performance.now() - tw));
        }
        const warmDelta = net.delta(beforeWarm);
        if (caseResult.warmMs.length > 0) {
          caseResult.warmMeanMs = round1(caseResult.warmMs.reduce((a, b) => a + b, 0) / caseResult.warmMs.length);
          caseResult.warmRequests = warmDelta.requests;
          caseResult.warmBytes = warmDelta.bytes;
        }
      } catch (err) {
        caseResult.ok = false;
        caseResult.error = err?.message || String(err);
      } finally {
        if (openedLocally && engine) engine.close();
      }

      const status = caseResult.ok ? "PASS" : "FAIL";
      const detail = caseResult.error
        ? `ERR: ${caseResult.error}`
        : caseResult.reason
          ? `${caseResult.reason} (top: ${caseResult.topLabel})`
          : `${caseResult.hitCount} hits`;
      console.log(
        `  [${status}] ${item.label.padEnd(34)} cold=${String(caseResult.coldMs).padStart(7)}ms  warm=${String(caseResult.warmMeanMs).padStart(6)}ms  req=${String(caseResult.coldRequests).padStart(2)}  ${formatKb(caseResult.coldBytes).padStart(9)}  ${detail}`
      );
      results.push(caseResult);
    }
  } finally {
    if (sharedEngine) sharedEngine.close();
  }

  const passed = results.filter(r => r.ok).length;
  return {
    suite: suiteName,
    sharedOpenMs,
    total: results.length,
    passed,
    failed: results.length - passed,
    coldLatencyMs: statsOf(results.filter(r => !r.error).map(r => r.coldMs)),
    warmLatencyMs: statsOf(results.flatMap(r => r.warmMs)),
    coldRequests: statsOf(results.map(r => r.coldRequests)),
    warmRequestsTotal: results.reduce((a, r) => a + r.warmRequests, 0),
    coldWireKb: statsOf(results.map(r => r.coldBytes / 1024)),
    cases: results,
  };
}

async function runRouteSuite(items, opts, net) {
  console.log(`\n▶ Suite: route (${items.length} cases, warmRuns=${opts.warmRuns})`);
  const catalogUrl = new URL("routes/catalog.json", opts.baseUrl).href;
  const engines = new Map();
  const inflate = bytes => new Uint8Array(gunzipSync(bytes));
  const results = [];

  for (const item of items) {
    const entry = {
      id: item.id,
      label: item.label,
      profile: item.profile,
      kind: item.kind,
      ok: false,
      coldMs: 0,
      coldRequests: 0,
      coldRangeRequests: 0,
      coldBytes: 0,
      warmRequests: 0,
      warmMs: [],
      warmMeanMs: 0,
      distanceKm: null,
      durationMin: null,
      regions: [],
      error: null,
      reason: null,
    };

    try {
      const before = net.snapshot();
      let router = engines.get(item.profile);
      if (!router) {
        router = await openRouteCatalogUrl(catalogUrl, {
          profile: item.profile,
          fetch: net.fetch,
          inflate,
        });
        engines.set(item.profile, router);
      }

      const tc = performance.now();
      if (item.kind === "matrix") {
        const res = await router.matrix({ points: item.points });
        entry.coldMs = round1(performance.now() - tc);
        const n = item.points.length;
        let finitePairs = 0;
        let totalPairs = 0;
        for (let i = 0; i < n; i++) {
          for (let j = 0; j < n; j++) {
            if (i === j) continue;
            totalPairs += 1;
            if (Number.isFinite(res.seconds?.[i]?.[j])) finitePairs += 1;
          }
        }
        entry.ok = finitePairs === totalPairs;
        if (!entry.ok) entry.reason = `only ${finitePairs}/${totalPairs} off-diagonal pairs finite`;
        entry.regions = res.stats?.regionsTouched || [];
        const delta = net.delta(before);
        entry.coldRequests = delta.requests;
        entry.coldRangeRequests = delta.rangeRequests;
        entry.coldBytes = delta.bytes;

        const beforeWarm = net.snapshot();
        for (let r = 0; r < opts.warmRuns; r++) {
          const tw = performance.now();
          await router.matrix({ points: item.points });
          entry.warmMs.push(round1(performance.now() - tw));
        }
        entry.warmRequests = net.delta(beforeWarm).requests;
      } else {
        const res = await router.route({ from: item.from, to: item.to, geometry: true });
        entry.coldMs = round1(performance.now() - tc);
        const delta = net.delta(before);
        entry.coldRequests = delta.requests;
        entry.coldRangeRequests = delta.rangeRequests;
        entry.coldBytes = delta.bytes;
        const ok = Number.isFinite(res?.seconds) && res.seconds > 0;
        entry.ok = ok;
        if (!ok) entry.reason = `invalid route seconds: ${res?.seconds}`;
        entry.durationMin = Number.isFinite(res?.seconds) ? round2(res.seconds / 60) : null;
        const dist = res?.distanceMeters ?? res?.totalDistanceMeters ?? null;
        entry.distanceKm = Number.isFinite(dist) ? round2(dist / 1000) : null;
        entry.regions = res?.regions || res?.regionPath || res?.stats?.regionsTouched || [];

        const beforeWarm = net.snapshot();
        for (let r = 0; r < opts.warmRuns; r++) {
          const tw = performance.now();
          await router.route({ from: item.from, to: item.to, geometry: true });
          entry.warmMs.push(round1(performance.now() - tw));
        }
        entry.warmRequests = net.delta(beforeWarm).requests;
      }

      if (entry.warmMs.length > 0) {
        entry.warmMeanMs = round1(entry.warmMs.reduce((a, b) => a + b, 0) / entry.warmMs.length);
      }
    } catch (err) {
      entry.ok = false;
      entry.error = err?.message || String(err);
    }

    const status = entry.ok ? "PASS" : "FAIL";
    const meta = entry.error
      ? `ERR: ${entry.error}`
      : entry.reason
        ? entry.reason
        : entry.kind === "matrix"
          ? `regions=[${entry.regions.join(",")}]`
          : `${entry.durationMin ?? "?"}min${entry.distanceKm !== null ? ` / ${entry.distanceKm}km` : ""} regions=[${entry.regions.join(",")}]`;
    console.log(
      `  [${status}] ${entry.label.padEnd(40)} cold=${String(entry.coldMs).padStart(7)}ms  warm=${String(entry.warmMeanMs).padStart(6)}ms  req=${String(entry.coldRequests).padStart(2)}  ${formatKb(entry.coldBytes).padStart(9)}  ${meta}`
    );
    results.push(entry);
  }

  for (const router of engines.values()) router.clearCaches();
  const passed = results.filter(r => r.ok).length;
  return {
    suite: "route",
    total: results.length,
    passed,
    failed: results.length - passed,
    coldLatencyMs: statsOf(results.filter(r => !r.error).map(r => r.coldMs)),
    warmLatencyMs: statsOf(results.flatMap(r => r.warmMs)),
    coldRequests: statsOf(results.map(r => r.coldRequests)),
    warmRequestsTotal: results.reduce((a, r) => a + r.warmRequests, 0),
    coldWireKb: statsOf(results.map(r => r.coldBytes / 1024)),
    cases: results,
  };
}

async function runConcurrentSuite(items, opts, net) {
  console.log(`\n▶ Suite: concurrent (${items.length}-query mixed burst)`);
  const engine = await createSearch({ baseUrl: opts.baseUrl, fetch: net.fetch });
  try {
    // Warm up the engine with globally diverse queries across continents.
    await Promise.all([
      engine.osm.search({ q: "Tokyo", size: 2 }),
      engine.osm.suggest({ q: "par", size: 2 }),
      engine.osm.reverseGeocode({ coordinate: { lat: 40.7580, lon: -73.9855 }, size: 1, radiusMeters: 150, localityRadiusMeters: 5000 }),
    ]);

    const before = net.snapshot();
    const t0 = performance.now();
    const outcomes = await Promise.all(
      items.map(async item => {
        const start = performance.now();
        try {
          const resp = await invokeEngine(engine, item.kind, item.params);
          const hits = extractHits(item.kind, resp);
          return { id: item.id, kind: item.kind, ok: hits.length > 0, hitCount: hits.length, ms: round1(performance.now() - start), error: null };
        } catch (err) {
          return { id: item.id, kind: item.kind, ok: false, hitCount: 0, ms: round1(performance.now() - start), error: err?.message || String(err) };
        }
      })
    );
    const wallMs = performance.now() - t0;
    const delta = net.delta(before);
    const passed = outcomes.filter(o => o.ok).length;
    const qps = round2((items.length / wallMs) * 1000);
    const lat = statsOf(outcomes.filter(o => !o.error).map(o => o.ms));

    console.log(
      `  [${passed === items.length ? "PASS" : "FAIL"}] ${passed}/${items.length} ok  wall=${round1(wallMs)}ms  qps=${qps}  p50=${lat.p50}ms  p95=${lat.p95}ms  p99=${lat.p99}ms  req=${delta.requests}  ${formatKb(delta.bytes)}`
    );
    return {
      suite: "concurrent",
      total: items.length,
      passed,
      failed: items.length - passed,
      wallMs: round1(wallMs),
      qps,
      latencyMs: lat,
      requests: delta.requests,
      rangeRequests: delta.rangeRequests,
      wireBytes: delta.bytes,
      cases: outcomes,
    };
  } finally {
    engine.close();
  }
}

async function runShardsSuite(rootManifest, priorityIds, opts, net) {
  const allShards = Array.isArray(rootManifest?.shards) ? rootManifest.shards : [];
  const byId = new Map(allShards.map(s => [s.id, s]));
  const selected = [];
  const seen = new Set();

  for (const id of priorityIds) {
    if (byId.has(id) && !seen.has(id) && selected.length < opts.shardSample) {
      selected.push(byId.get(id));
      seen.add(id);
    }
  }
  if (selected.length < opts.shardSample && allShards.length > 0) {
    const remaining = opts.shardSample - selected.length;
    const step = allShards.length / remaining;
    for (let i = 0; i < allShards.length && selected.length < opts.shardSample; i = Math.floor(i + step)) {
      const s = allShards[i];
      if (!s || seen.has(s.id)) continue;
      selected.push(s);
      seen.add(s.id);
      if (step <= 1) i += 0; // guard already handled by floor fallback below
    }
    for (const s of allShards) {
      if (selected.length >= opts.shardSample) break;
      if (!seen.has(s.id)) {
        selected.push(s);
        seen.add(s.id);
      }
    }
  }

  console.log(`\n▶ Suite: shards (${selected.length}/${allShards.length} sampled)`);
  const results = [];
  for (const shard of selected) {
    const path = shard.path || `shards/${shard.id}/`;
    const manifestName = shard.manifest || "manifest.min.json";
    const url = new URL(`${path.endsWith("/") ? path : `${path}/`}${manifestName}`, opts.baseUrl).href;
    const row = {
      id: shard.id,
      url,
      ok: false,
      ms: 0,
      bytes: 0,
      total: 0,
      minVersion: null,
      generations: 0,
      geo: false,
      roaringBitmapsV3: false,
      docValueManifestV2: false,
      error: null,
      reason: null,
    };
    try {
      const t0 = performance.now();
      const resp = await net.fetch(url, { cache: "no-store" });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const text = await resp.text();
      row.ms = round1(performance.now() - t0);
      row.bytes = Buffer.byteLength(text);
      const m = JSON.parse(text);
      row.total = Number(m.total || 0);
      row.minVersion = m.min_rangefind_version || null;
      row.generations = Array.isArray(m.generations) ? m.generations.length : 0;
      row.geo = m.features?.geo === true;
      row.roaringBitmapsV3 = m.features?.roaringBitmapsV3 === true;
      row.docValueManifestV2 = m.features?.docValueManifestV2 === true;
      if (row.total <= 0) {
        row.reason = "total <= 0";
      } else if (row.generations > 0 && !row.geo) {
        row.reason = "generational shard missing features.geo=true";
      } else {
        row.ok = true;
      }
    } catch (err) {
      row.error = err?.message || String(err);
    }
    const status = row.ok ? "PASS" : "FAIL";
    const info = row.error || row.reason || `docs=${row.total.toLocaleString()} v=${row.minVersion} gens=${row.generations} geo=${row.geo} rb3=${row.roaringBitmapsV3} dvm2=${row.docValueManifestV2}`;
    console.log(`  [${status}] ${row.id.padEnd(26)} ${String(row.ms).padStart(6)}ms  ${formatKb(row.bytes).padStart(8)}  ${info}`);
    results.push(row);
  }

  const passed = results.filter(r => r.ok).length;
  return {
    suite: "shards",
    total: results.length,
    passed,
    failed: results.length - passed,
    latencyMs: statsOf(results.filter(r => !r.error).map(r => r.ms)),
    cases: results,
  };
}

function renderMarkdown(report) {
  const lines = [];
  const p = report.preflight;
  lines.push("# Full-World Rangefind Benchmark Report");
  lines.push("");
  lines.push(`- **Timestamp:** \`${report.timestamp}\``);
  lines.push(`- **Target:** \`${report.baseUrl}\``);
  lines.push(`- **Index Built At:** \`${p.manifest?.built_at || "unknown"}\``);
  lines.push(`- **Shards / Docs / Road Graphs:** \`${p.manifest?.shards ?? "?"}\` shards · \`${(p.manifest?.total ?? 0).toLocaleString()}\` docs · \`${p.status?.roadIndexes?.total ?? "?"}\` road graphs`);
  lines.push(`- **Min Reader Version:** \`${p.manifest?.min_rangefind_version || "unknown"}\``);
  lines.push(`- **Cold Open (` + "`createSearch`" + `):** \`${p.coldOpenMs} ms\` · \`${p.coldOpenRequests}\` req · \`${formatKb(p.coldOpenBytes)}\``);
  lines.push(`- **Global Coverage:** 6 continents · 10+ scripts (Latin, Japanese, Korean, Chinese, Thai, Arabic, Devanagari, Greek, Cyrillic, Turkish) · 12 postal systems (CA, US, UK, FR, DE, NL, JP, BR, MX, PL, AU, SG) · number-first, street-first, compound-suffix & designator-less addresses`);
  lines.push(`- **Options:** \`warmRuns=${report.options.warmRuns}\`, \`coldPerCase=${report.options.coldPerCase}\`, \`shardSample=${report.options.shardSample}\``);
  lines.push(`- **Total Wire Traffic:** \`${report.totals.requests}\` requests (\`${report.totals.rangeRequests}\` Range) · \`${round2(report.totals.bytes / (1024 * 1024))} MB\``);
  lines.push("");
  lines.push("## Summary");
  lines.push("");
  lines.push("| Suite | Pass | Cold p50 (ms) | Cold p95 (ms) | Warm p50 (ms) | Warm p95 (ms) | Warm req | Cold req (mean) | Cold wire (mean KB) |");
  lines.push("|---|---:|---:|---:|---:|---:|---:|---:|---:|");

  for (const s of report.suites) {
    if (s.suite === "concurrent") {
      lines.push(`| \`concurrent\` | ${s.passed}/${s.total} | ${s.latencyMs.p50} (wall ${s.wallMs}) | ${s.latencyMs.p95} | — | — | — | ${s.requests} total | ${round1(s.wireBytes / 1024)} total (${s.qps} QPS) |`);
    } else if (s.suite === "shards") {
      lines.push(`| \`shards\` | ${s.passed}/${s.total} | ${s.latencyMs.p50} | ${s.latencyMs.p95} | — | — | — | — | — |`);
    } else {
      lines.push(`| \`${s.suite}\` | ${s.passed}/${s.total} | ${s.coldLatencyMs.p50} | ${s.coldLatencyMs.p95} | ${s.warmLatencyMs.p50} | ${s.warmLatencyMs.p95} | ${s.warmRequestsTotal ?? "—"} | ${s.coldRequests.mean} | ${s.coldWireKb.mean} |`);
    }
  }

  const failures = [];
  for (const s of report.suites) {
    for (const c of s.cases || []) {
      if (!c.ok) failures.push({ suite: s.suite, id: c.id, label: c.label || c.id, detail: c.error || c.reason || "failed" });
    }
  }
  if (failures.length > 0) {
    lines.push("");
    lines.push("## Failures");
    lines.push("");
    for (const f of failures) {
      lines.push(`- **\`${f.suite}\` / \`${f.id}\`** (${f.label}): ${f.detail}`);
    }
  }
  lines.push("");
  return lines.join("\n");
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    printHelp();
    return;
  }

  const cases = JSON.parse(readFileSync(resolve(here, "cases.json"), "utf8"));
  const net = createInstrumentedFetch(opts.timeoutMs);

  console.log(`Rangefind Full-World Benchmark -> ${opts.baseUrl}`);
  console.log(`Suites: ${opts.suites.join(", ")}`);

  // Preflight: status.json + manifest.min.json + cold createSearch open
  const statusUrl = new URL("status.json", opts.baseUrl).href;
  const manifestUrl = new URL("manifest.min.json", opts.baseUrl).href;
  const tStatus = performance.now();
  const bStatus = net.snapshot();
  const statusResp = await net.fetch(statusUrl, { cache: "no-store" });
  const status = statusResp.ok ? await statusResp.json() : null;
  const statusMs = round1(performance.now() - tStatus);
  const statusDelta = net.delta(bStatus);

  const tMan = performance.now();
  const bMan = net.snapshot();
  const manResp = await net.fetch(manifestUrl, { cache: "no-store" });
  if (!manResp.ok) throw new Error(`Failed to fetch ${manifestUrl}: HTTP ${manResp.status}`);
  const manifest = await manResp.json();
  const manifestMs = round1(performance.now() - tMan);
  const manifestDelta = net.delta(bMan);

  const tOpen = performance.now();
  const bOpen = net.snapshot();
  const probeEngine = await createSearch({ baseUrl: opts.baseUrl, fetch: net.fetch });
  const coldOpenMs = round1(performance.now() - tOpen);
  const openDelta = net.delta(bOpen);
  probeEngine.close();

  console.log(
    `Preflight: ${Array.isArray(manifest.shards) ? manifest.shards.length : manifest.shards} shards, ${(manifest.total || 0).toLocaleString()} docs, min_v=${manifest.min_rangefind_version}, built_at=${manifest.built_at}`
  );
  console.log(
    `  status.json: ${statusMs}ms (${formatKb(statusDelta.bytes)}) | manifest.min.json: ${manifestMs}ms (${formatKb(manifestDelta.bytes)}) | createSearch(): ${coldOpenMs}ms (${openDelta.requests} req, ${formatKb(openDelta.bytes)})`
  );

  const suites = [];
  for (const suite of opts.suites) {
    if (["text", "typo", "address", "suggest", "reverse", "geo"].includes(suite)) {
      suites.push(await runSearchSuite(suite, cases[suite] || [], opts, net));
    } else if (suite === "route") {
      suites.push(await runRouteSuite(cases.route || [], opts, net));
    } else if (suite === "concurrent") {
      suites.push(await runConcurrentSuite(cases.concurrent || [], opts, net));
    } else if (suite === "shards") {
      suites.push(await runShardsSuite(manifest, cases.priorityShards || [], opts, net));
    }
  }

  const totalCases = suites.reduce((a, s) => a + s.total, 0);
  const totalPassed = suites.reduce((a, s) => a + s.passed, 0);
  const totals = net.totals();

  const report = {
    timestamp: new Date().toISOString(),
    baseUrl: opts.baseUrl,
    options: {
      suites: opts.suites,
      warmRuns: opts.warmRuns,
      shardSample: opts.shardSample,
      coldPerCase: opts.coldPerCase,
      timeoutMs: opts.timeoutMs,
    },
    preflight: {
      statusMs,
      manifestMs,
      coldOpenMs,
      coldOpenRequests: openDelta.requests,
      coldOpenBytes: openDelta.bytes,
      status: status ? { run: status.run, index: status.index, roadIndexes: status.roadIndexes } : null,
      manifest: {
        format: manifest.format,
        built_at: manifest.built_at,
        total: manifest.total,
        shards: Array.isArray(manifest.shards) ? manifest.shards.length : manifest.shards,
        min_rangefind_version: manifest.min_rangefind_version,
        features: manifest.features,
      },
    },
    summary: {
      totalCases,
      totalPassed,
      totalFailed: totalCases - totalPassed,
    },
    totals,
    suites,
  };

  const md = renderMarkdown(report);
  console.log(`\n${md}`);
  console.log(`Overall: ${totalPassed}/${totalCases} passed | ${totals.requests} HTTP req (${totals.rangeRequests} Range) | ${round2(totals.bytes / (1024 * 1024))} MB`);

  if (opts.writeFiles) {
    mkdirSync(dirname(opts.outJson), { recursive: true });
    mkdirSync(dirname(opts.outMd), { recursive: true });
    writeFileSync(opts.outJson, `${JSON.stringify(report, null, 2)}\n`);
    writeFileSync(opts.outMd, md);
    console.log(`Wrote ${opts.outJson} and ${opts.outMd}`);
  }
}

main().catch(err => {
  console.error(err?.stack || err?.message || String(err));
  process.exitCode = 1;
});
