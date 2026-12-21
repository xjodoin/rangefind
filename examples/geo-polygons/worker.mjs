// Minimal Cloudflare Worker / Web-standard fetch() handler serving zero-server
// spatial queries over a static Rangefind `geoPolygons` pack hosted on R2 or CDN.
//
// Uses the Rust/WASM engine directly via `createWasmSearch` — zero JS engine code.
//
// Endpoints:
//   GET /v1/contains?lat=46.45&lon=-74.35&margin=50&layers=territoires,districts
//   GET /v1/intersects?bbox=-74.7,46.2,-74.2,46.6&layers=territoires,chemins&tolerance=0.002
//
// Environment bindings (Cloudflare Worker):
//   env.RANGEFIND_BASE_URL  Base URL of the published polygon index (ending in "/")

import { createWasmSearch } from "rangefind";

const engineCache = new Map();

async function getEngine(baseUrl) {
  const normalized = baseUrl.endsWith("/") ? baseUrl : `${baseUrl}/`;
  let promise = engineCache.get(normalized);
  if (!promise) {
    promise = createWasmSearch({ baseUrl: normalized });
    promise.catch(() => engineCache.delete(normalized));
    engineCache.set(normalized, promise);
  }
  return promise;
}

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "access-control-allow-origin": "*",
      "cache-control": status === 200 ? "public, max-age=300" : "no-store"
    }
  });
}

function parseList(value) {
  if (!value) return undefined;
  const list = value.split(",").map(s => s.trim()).filter(Boolean);
  return list.length ? list : undefined;
}

export default {
  async fetch(request, env) {
    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: {
          "access-control-allow-origin": "*",
          "access-control-allow-methods": "GET, OPTIONS"
        }
      });
    }
    const url = new URL(request.url);
    const baseUrl = env?.RANGEFIND_BASE_URL || "https://cdn.example.com/geo-polygons/";

    try {
      if (url.pathname === "/v1/contains") {
        const lat = Number(url.searchParams.get("lat"));
        const lon = Number(url.searchParams.get("lon"));
        if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
          return jsonResponse({ error: "Missing or invalid lat/lon query parameters." }, 400);
        }
        const marginParam = url.searchParams.get("margin");
        const marginMeters = marginParam != null ? Number(marginParam) : 50;
        const layers = parseList(url.searchParams.get("layers"));
        const kinds = parseList(url.searchParams.get("kinds"));
        const includeGeometry = url.searchParams.get("geometry") === "1" || url.searchParams.get("geometry") === "true";
        const engine = await getEngine(baseUrl);
        const result = await engine.geoContains({ lat, lon, marginMeters, layers, kinds, includeGeometry });
        return jsonResponse(result);
      }

      if (url.pathname === "/v1/intersects") {
        const bboxRaw = url.searchParams.get("bbox");
        const parts = bboxRaw ? bboxRaw.split(",").map(Number) : [];
        if (parts.length !== 4 || parts.some(v => !Number.isFinite(v))) {
          return jsonResponse({ error: "Missing or invalid bbox=west,south,east,north query parameter." }, 400);
        }
        const tolParam = url.searchParams.get("tolerance");
        const toleranceDegrees = tolParam != null ? Number(tolParam) : 0;
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam != null ? Number(limitParam) : undefined;
        const layers = parseList(url.searchParams.get("layers"));
        const kinds = parseList(url.searchParams.get("kinds"));
        const engine = await getEngine(baseUrl);
        const result = await engine.geoIntersects({ bbox: parts, layers, kinds, toleranceDegrees, limit });
        return jsonResponse(result);
      }

      return jsonResponse({
        error: "Not found",
        endpoints: [
          "GET /v1/contains?lat=...&lon=...&margin=50&layers=...",
          "GET /v1/intersects?bbox=w,s,e,n&layers=...&tolerance=0"
        ]
      }, 404);
    } catch (error) {
      return jsonResponse({ error: error?.message || String(error) }, 500);
    }
  }
};
