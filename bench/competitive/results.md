# Competitive Benchmark (frwiki, 10,000 docs, Chromium)

- Measured: 2026-12-27
- Mode: browser (Chromium)
- CPU: Apple M4 Pro · Node: v24.10.0
- Browsers: Chromium `149.0.7827.55` (Rangefind, Pagefind, Orama) and `160.0.8195.19` (MiniSearch, FlexSearch)
- Corpus SHA-256: `87fae8115c0f2eb9cfb1fa16e4a205ec1656fc5166df998eb5b324d219f2264c`
- Fair boosts: `title: 5, body: 1` for MiniSearch and Orama; FlexSearch `Document` merges title hits before body hits.

| Engine | Queries | Mode | Build (ms) | Index raw | Index gzip | Cold p50 | Cold p95 | Warm p50 | Warm p95 | Cold reqs | Cold raw | Cold gzip | Cold br | Recall@10 | MRR@10 | NDCG@10 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **rangefind 1.7.1** | 300 | browser (http-range, zero-WASM) | **1030.4** | **22.54 MiB** | 22.43 MiB | **21.1 ms** | **43.3 ms** | **0.1 ms** | **0.2 ms** | 11 | **189.0 KiB** | **108.1 KiB** | **106.0 KiB** | **1.0000** | 0.9928 | 0.9946 |
| pagefind 1.5.2 | 300 | browser (fragment-wasm) | 35686.6 | 42.31 MiB | 42.17 MiB | 98.7 ms | 200.8 ms | 2.8 ms | 24.5 ms | 17 | 369.0 KiB | 308.7 KiB | 307.8 KiB | 1.0000 | 0.9835 | 0.9876 |
| minisearch 7.3.0\* | 30 | browser (full-load) | 7786.0 | 35.05 MiB | **10.10 MiB** | 1225.1 ms | 2771.5 ms | 4.5 ms | 23.2 ms | 2 | 35.13 MiB | 10.11 MiB | 8.93 MiB | 1.0000 | 1.0000 | 1.0000 |
| flexsearch 0.8.212\* | 30 | browser (full-load) | 14993.4 | 145.14 MiB | 24.24 MiB | 1250.3 ms | 2378.4 ms | 0.4 ms | 0.8 ms | 2 | 145.19 MiB | 24.26 MiB | 19.77 MiB | 1.0000 | 1.0000 | 1.0000 |
| orama 3.1.18\* | 30 | browser (full-load) | 10896.4 | 230.93 MiB | 58.23 MiB | 1627.3 ms | 5373.3 ms | 5.0 ms | 90.2 ms | 44 | 231.15 MiB | 58.28 MiB | 49.72 MiB | 0.7000 | 0.4911 | 0.5405 |

\* Full-load engines (MiniSearch, FlexSearch, Orama) were measured on a 30-query subset due to downloading the entire serialized index on every cold page (`35.13 MiB`, `145.19 MiB`, and `231.15 MiB` raw). Because the subset is 10× smaller than the 300-query set, quality scores (`1.0000` for MiniSearch/FlexSearch on 30q) are not directly apples-to-apples with Rangefind/Pagefind's 300-query scores.

## Notes & Tradeoffs

- **Rangefind 2.0 zero-WASM fast path:** all 300 single-language French queries ran through deduplicated `RFBT\x03` compact browser buckets (`plannerLane: "browserText"`): **0 `.wasm` requests**, **1 `manifest.min.json` request (0 `manifest.json`)**.
- **Cold wire transfer wins decisively:** `108.1 KiB` gzip (`106.0 KiB` brotli) is **2.86×** smaller than Pagefind (`308.7 KiB`), **95.8×** smaller than MiniSearch (`10.11 MiB`), **230×** smaller than FlexSearch (`24.26 MiB`), and **552×** smaller than Orama (`58.28 MiB`).
- **Build & latency wins across every column:** **7.6–34.6×** faster build, **4.7–77×** faster cold p50, and **4–50×** faster warm p50 than every competitor.
- **Honest tradeoff on total gzipped disk size:** MiniSearch's single gzipped JSON blob (`10.10 MiB`) compresses better as a whole archive than Rangefind's already-compressed random-access packs (`22.43 MiB`), though Rangefind transfers only `108.1 KiB` per cold query instead of all `10.11 MiB`.
- **Reproduce:** `node bench/competitive/run.mjs --engines rangefind,pagefind,minisearch,flexsearch,orama --mode browser` (see [run.mjs](file:///Users/xjodoin/git/rangefind/bench/competitive/run.mjs)).
- For 100k-document scale, CJK/multilingual accuracy, 100k×256d IVF vector recall, and WASM fallback sizes, see [scale_and_multilingual.md](file:///Users/xjodoin/git/rangefind/bench/competitive/scale_and_multilingual.md).
