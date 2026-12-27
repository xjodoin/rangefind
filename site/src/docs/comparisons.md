---
compatibility: 1.x
title: Rangefind vs Pagefind, MiniSearch, FlexSearch & Orama
lede: Reproducible 5-engine Chromium benchmark, 100k scale, CJK precision, and IVF vector recall.
description: Compare Rangefind 2.0 against Pagefind, MiniSearch, FlexSearch, and Orama on 10k French Wikipedia articles, 100k scale, CJK accuracy, and vector recall.
order: 14
---

All measurements below were captured on an Apple M4 Pro (`Node v24.10.0`) using [`bench/competitive/run.mjs`](https://github.com/xjodoin/rangefind/blob/main/bench/competitive/run.mjs) with fair boosts (`title: 5, body: 1` for MiniSearch and Orama; title-first merge for FlexSearch). Corpus SHA-256: `87fae8115c0f2eb9cfb1fa16e4a205ec1656fc5166df998eb5b324d219f2264c`.

## 5-engine Chromium benchmark (10,000 `frwiki` docs)

| Engine | Queries | Build (ms) | Index raw | Index gzip | Cold p50 | Cold p95 | Warm p50 | Warm p95 | Cold gzip wire | Recall@10 | MRR@10 | NDCG@10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rangefind 2.0 (`1.7.1`)** | 300 | **1030.4** | **22.54 MiB** | 22.43 MiB | **21.1 ms** | **43.3 ms** | **0.1 ms** | **0.2 ms** | **108.1 KiB** | **1.0000** | 0.9928 | 0.9946 |
| Pagefind 1.5.2 | 300 | 35686.6 | 42.31 MiB | 42.17 MiB | 98.7 ms | 200.8 ms | 2.8 ms | 24.5 ms | 308.7 KiB | 1.0000 | 0.9835 | 0.9876 |
| MiniSearch 7.3.0\* | 30 | 7786.0 | 35.05 MiB | **10.10 MiB** | 1225.1 ms | 2771.5 ms | 4.5 ms | 23.2 ms | 10.11 MiB | 1.0000 | 1.0000 | 1.0000 |
| FlexSearch 0.8.212\* | 30 | 14993.4 | 145.14 MiB | 24.24 MiB | 1250.3 ms | 2378.4 ms | 0.4 ms | 0.8 ms | 24.26 MiB | 1.0000 | 1.0000 | 1.0000 |
| Orama 3.1.18\* | 30 | 10896.4 | 230.93 MiB | 58.23 MiB | 1627.3 ms | 5373.3 ms | 5.0 ms | 90.2 ms | 58.28 MiB | 0.7000 | 0.4911 | 0.5405 |

\* Full-load engines (MiniSearch, FlexSearch, Orama) were measured on a 30-query subset because every cold page downloads the entire serialized index (`35.13 MiB`, `145.19 MiB`, and `231.15 MiB` raw). Quality scores on 30 queries are not directly apples-to-apples with 300-query runs. Rangefind served all 300 queries via deduplicated `RFBT\x03` compact browser buckets with **0 `.wasm` requests** and **1 `manifest.min.json` request**.

## 100k-document scale (`frwiki` × 10)

| Metric | Measured Value |
| --- | ---: |
| Build time | **5.21 s** |
| Total index size on disk | **39.57 MB** (smaller than Pagefind's 10k index of `42.31 MiB`) |
| `docs/` size (`RFPC` v4 + Zstd dict) | **2.32 MB** (**23 B/doc**) |
| Cold latency p50 | **19.82 ms** |
| Cold wire p50 / p95 | **125.07 KB / 201.47 KB** |
| Recall@10 / MRR@10 | **0.9800 / 0.9800** |

## CJK & multilingual accuracy (2,000 docs)

- Build time: **34.6 ms** · Index size on disk: **0.23 MB** (`226,346 B`)
- **12/12 Hit@1, `total=1`, 0 dakuten/Hangul leaks** across Japanese (`はし`/`ばし`/`ぱし`, `箸`/`橋`), Chinese (`静态搜索引擎`/`搜`), Korean (`가나다`/`각도`), German (`Strasse`), French (`cafe montreal`), and English (`run query`).

## 100k × 256d IVF vector recall (`NOISE=0.05`)

| Encoding | Index Size | `nprobe=1` | `nprobe=2` | `nprobe=4` | `nprobe=8` | `nprobe=16` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `int8` (raw) | **26.39 MB** | **0.910** | **0.980** | **0.990** | **0.990** | **0.990** |
| `sq6` (clipped residual, FWHT) | **21.74 MB** | **0.875** | **0.950** | **0.960** | **0.960** | **0.960** |
| `sq4` (clipped residual, FWHT) | **14.52 MB** | **0.775** | **0.825** | **0.830** | **0.830** | **0.830** |

## Honest tradeoffs (when another engine wins)

- **WASM fallback payload:** Queries leaving the zero-WASM fast path (typos, vectors, CJK/multilingual, geo, complex sorts/filters) fetch `rangefind_core.wasm` (**`668.2 KiB` brotli-11 / `876.0 KiB` gzip-9**; full `rangefind_wasm.wasm` is `797.3 KiB` brotli-11).
- **Total gzipped archive size on tiny sites:** MiniSearch's single gzipped JSON blob (`10.10 MiB` at 10k docs; a few KiB on a small blog) is smaller *as a total archive* than Rangefind's already-compressed random-access packs (`22.43 MiB`), though Rangefind transfers **95.8× less** per cold query (`108.1 KiB`).
- **Real-time mutable writes:** Server engines (Meilisearch, Typesense, Tantivy/Quickwit, Qdrant, Elasticsearch) remain the right tool for sub-second live writes or multi-GB clusters.

See the [raw 5-engine JSON](https://github.com/xjodoin/rangefind/blob/main/bench/competitive/results.json), [scale & multilingual report](https://github.com/xjodoin/rangefind/blob/main/bench/competitive/scale_and_multilingual.md), and [site browser benchmarks](/docs/benchmarks/).
