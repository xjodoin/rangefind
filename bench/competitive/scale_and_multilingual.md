# Scale, Multilingual, Vector & WASM Benchmarks (Rangefind 2.0)

- Measured: 2026-12-27 on Apple M4 Pro (macOS, Rust 1.95.0, Node v24.10.0)
- Companion to the 5-engine 10k `frwiki` Chromium benchmark in [results.md](file:///Users/xjodoin/git/rangefind/bench/competitive/results.md).

## 1. 100k-Document Lexical Scale (`frwiki` × 10)

100,000 real French Wikipedia articles expanded 10× with unique IDs, URLs, and titles (`bodyIndexChars: 6000`, `browserText: false`, `RFPC` v4 Zstd-dictionary document pages, `rfsegpost-v7` postings):

| Metric | Measured Value |
| --- | ---: |
| Build time | **5.21 s** |
| Total index size on disk | **39.57 MB** (`37.74 MiB`, smaller than Pagefind's 10k index of `42.31 MiB`) |
| `docs/` size (`RFPC` v4 + Zstd dict) | **2.32 MB** (`2.21 MiB`, **23 B/doc**) |
| Cold latency p50 | **19.82 ms** |
| Cold wire p50 / p95 | **125.07 KB / 201.47 KB** |
| Recall@10 / MRR@10 | **0.9800 / 0.9800** |

## 2. CJK & Multilingual Precision (2,000 docs, 66,003 postings, 6,400 terms)

After fixing the query-time vs index-time CJK bigram/unigram mismatch in `rust/rangefind/src/analysis/mod.rs` (bigrams only for `len >= 2`) and `rust/builder/src/text.rs` (bigrams + extra 1-char unigrams without inflating BM25 doc lengths or phrase shingles):

- Build time: **34.6 ms** · Index size on disk: **0.23 MB** (`226,346 B`)
- Result: **12/12 Hit@1, `total=1`, 0 dakuten/Hangul leaks**

| Case | Query | Expected Top-1 | Total | Leaks | Latency |
| --- | --- | --- | ---: | --- | ---: |
| `ja_hashi` | `はし` | `ja-hashi` | 1 | none | 7.73 ms |
| `ja_bashi` | `ばし` | `ja-bashi` | 1 | none | 8.11 ms |
| `ja_pashi` | `ぱし` | `ja-pashi` | 1 | none | 6.51 ms |
| `ja_chopsticks` | `箸` | `ja-hashi` | 1 | none | 6.00 ms |
| `ja_bridge` | `橋` | `ja-bashi` | 1 | none | 4.92 ms |
| `zh_exact` | `静态搜索引擎` | `zh-search` | 1 | none | 10.21 ms |
| `zh_single_char` | `搜` | `zh-search` | 1 | none | 5.76 ms |
| `ko_ganada` | `가나다` | `ko-ga` | 1 | none | 6.20 ms |
| `ko_gak` | `각도` | `ko-gak` | 1 | none | 4.96 ms |
| `de_strasse` | `Strasse` | `de-strasse` | 1 | none | 5.12 ms |
| `fr_cafe` | `cafe montreal` | `fr-cafe` | 1 | none | 8.07 ms |
| `en_running` | `run query` | `en-running` | 1 | none | 6.51 ms |

Regression coverage also lives in `rust/builder/tests/v2_formats.rs` (`cjk_dakuten_compounds_and_single_char_queries`).

## 3. 100k × 256d Realistic-SNR Vector Search (Unit-Normalized Centroid Ranking)

100,000 × 256-dim vectors (`NOISE=0.05`, 100 true / 346 IVF clusters) with unit-normalized residual centroid ranking (`centroid_norms` in `rust/rangefind/src/vector.rs` and `rust/rangefind/src/engine/vector_lane.rs`):

| Encoding | Index Size | `nprobe=1` Recall (wire / p50) | `nprobe=2` Recall (wire / p50) | `nprobe=4` Recall (wire / p50) | `nprobe=8` | `nprobe=16` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `int8` (raw) | **26.39 MB** | **0.910** | **0.980** | **0.990** | **0.990** | **0.990** |
| `sq6` (clipped residual, FWHT) | **21.74 MB** | **0.875** (`309.6 KB` / `5.52 ms`) | **0.950** (`346.8 KB` / `7.34 ms`) | **0.960** (`454.0 KB` / `11.50 ms`) | **0.960** (`564.0 KB`) | **0.960** (`945.4 KB`) |
| `sq4` (clipped residual, FWHT) | **14.52 MB** | **0.775** (`247.5 KB`) | **0.825** (`271.4 KB`) | **0.830** (`340.4 KB`) | **0.830** (`416.8 KB`) | **0.830** (`668.7 KB`) |

Compared with unnormalized residual centroid sorting, unit-normalized centroid ranking boosted `nprobe=1` recall by **+23 pp** for `sq6` (`0.645 → 0.875`) and **+22 pp** for `sq4` (`0.555 → 0.775`) with zero binary format change.

## 4. Lean WebAssembly Fallback Sizes (`wasm-opt -O1` + strip)

Built with `bash rust/tools/wasm/build.sh --small` (`opt-level=z`, `-Os -DZSTD_STRIP_ERROR_STRINGS=1 -DHUF_FORCE_DECOMPRESS_X1=1`, `wasm-opt -O1 --strip-debug --strip-producers`). On `rangefind_core.wasm`, `-O1` outperformed raw LLVM `opt-level=z` AND `-O2/-Os/-Oz` across all three metrics (whereas `-Oz` shrank raw further to `2.62 MB` at the cost of bloating brotli-11 to `758.8 KB` and gzip-9 to `1,012.0 KB`):

| Artifact | Raw | gzip-9 | brotli-11 |
| --- | ---: | ---: | ---: |
| `dist/rangefind_core.wasm` | **2,760,916 B** (`2.63 MiB`) | **896,999 B** (`876.0 KiB`) | **684,212 B** (`668.2 KiB`) |
| `dist/rangefind_wasm.wasm` | **3,308,290 B** (`3.16 MiB`) | **1,072,392 B** (`1,047.3 KiB`) | **816,401 B** (`797.3 KiB`) |

Note: single-language lexical queries served via `RFBT\x03` compact browser buckets download **0 `.wasm` bytes**.
