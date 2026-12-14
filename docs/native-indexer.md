# Optional Rust indexer

The offline Node builder can use a Rust Node-API addon. It decodes the road
subset of a PBF, keeps referenced nodes, computes strongly connected components
and boundary shortcuts, compresses gzip members, and compares corpus snapshots.
JavaScript still applies road rules, expands turns, writes graph and search
formats and controls publication. Existing readers need no addon.

Build with Node 22 or newer, a Rust toolchain and a C compiler. Use matching
sources and native libraries on the build host. From a checkout run

```sh
npm ci
npm run build:indexer
lib="$PWD/rust/indexer/rangefind_indexer.node"
RANGEFIND_NATIVE_INDEXER="$lib" node --test test/native_indexer.test.js
cargo test --locked --manifest-path rust/indexer/Cargo.toml
```

Leave the environment variable unset for portable builds. An invalid configured
library fails the build. A new private scratch prefix in the `roadCache`
extraction option enables sharing the same two-pass PBF scan between profiles.
Remove scratch after the last profile or on failure. Graph sources and the
published indexes do not reference it. Pass an optional `collectGarbage`
callback in isolated workers to release spent buffers between large phases.

## Compare a regional extract

Use new output directories on the same disk. The benchmark includes initial
cache creation and times extraction and packing in separate workers. It excludes
process startup and the validation readback. Use `COMPARE_IDENTICAL_PACKS=1`
for portable gzip on both sides when investigating encoding differences.

```sh
unset RANGEFIND_NATIVE_INDEXER
node --expose-gc scripts/benchmark_native_indexer.mjs region.osm.pbf reference
RANGEFIND_NATIVE_INDEXER="$lib" node --expose-gc scripts/benchmark_native_indexer.mjs region.osm.pbf candidate
node scripts/compare_native_indexer.mjs reference candidate
```

One paired run on macOS arm64 with Node 24.10.0, summing car, bicycle and
pedestrian profiles. Bytes exclude node ordering, scratch and intermediate
graphs. RSS is the highest individual worker peak in KiB.

| Extract | JS seconds | Native seconds | JS bytes | Native bytes | JS RSS | Native RSS |
|---|---:|---:|---:|---:|---:|---:|
| Monaco | 0.338 | 0.277 | 322170 | 316426 | 92864 | 81904 |
| Liechtenstein | 1.561 | 1.139 | 2814319 | 2762431 | 190976 | 126784 |
| Luxembourg | 15.940 | 10.051 | 30173788 | 29685593 | 613008 | 528208 |
| Rio de Janeiro | 25.385 | 14.574 | 48316883 | 47620954 | 759984 | 535840 |
| Québec | 205.560 | 110.325 | 283039339 | 278815552 | 2293488 | 2838336 |

All 15 graph hashes and eight deterministic route probes per profile matched.
Québec used about 222 MiB of temporary road cache and had higher peak RSS.
Keep memory headroom for larger extracts. These results measure road work only.
A separate Linux snapshot comparison of one million Brazilian records per input
produced identical 509-line deltas. The 5,895-document Monaco search build took
3.77 seconds with either backend in the initial paired test.
