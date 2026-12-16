# Comparing regional formats

Use a single input corpus to build each variant following the indexer's
`native/search/README.md`. Run these commands at the Rangefind project root
with the same absolute `CORPUS` and `OUT` paths. Install Playwright and its
Chromium browser, the Rust wasm32-unknown-unknown target and LLVM with Wasm
support. Set `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown` to
the LLVM clang and llvm-ar executables if the system defaults lack Wasm.

```sh
set -eu
: "${CORPUS:?}" "${OUT:?}"
python3 scripts/format-bench/cases.py "$CORPUS" "$OUT/base" > "$OUT/cases.json"
features=zstd-pages,spatial-pages
cargo build --locked --manifest-path rust/Cargo.toml --features "$features" --release --example compare_formats
cargo build --locked --manifest-path rust/Cargo.toml --features "$features" --profile wasm-release --target wasm32-unknown-unknown --lib
export WASM="$PWD/rust/target/wasm32-unknown-unknown/wasm-release/rangefind.wasm"
set -- "$OUT/cases.json" "$OUT/base" "$OUT/lean" "$OUT/simple"
ROUNDS=9 rust/target/release/examples/compare_formats "$@" > "$OUT/native.jsonl"
ROUNDS=4 node scripts/format-bench/browser.mjs "$@" > "$OUT/web.jsonl"
```

To include spatial ordering, append `"$OUT/spatial"` to the list of paths.
Keep the generated cases private. They may contain names and street addresses
from the input. The replay records case labels and metrics only.

Both harnesses rotate execution order. They compare the full response except
top-level diagnostic stats, including order, against the first response for
each case within the same runtime. A mismatch stops the run. Identical outputs
measure parity with the baseline, not relevance against independent labels.

Each arm uses a fresh engine per case and round. Pass 0 is the first query
after opening. Passes 1 and 2 repeat it. Time in microseconds excludes
opening. Request and byte counters include opening and are cumulative within
that engine. Use pass 0 for cold transfer or subtract successive values for
incremental transfer. The native harness reads local files. Chromium uses a
loopback server with range requests and HTTP caching disabled. Neither
measures a production CDN round trip.

For published regional storage, count both manifests and all public files.
Exclude private `_build/` data and `docs/id-map.jsonl.gz`. Measure global
autocomplete separately since it is shared across regions.

## Source-derived targets and release comparisons

To run the Chromium baseline with a released reader, set `BASELINE_WASM`
to its absolute Wasm path. Arm 0 uses that module with the local JavaScript
host. Other arms use `WASM`. Native format comparisons share one reader.

Generate the private labels once and reuse them across runs. The generator
samples targets directly from the input using a fixed seed. It includes
aliases, letter swaps, civic addresses, accessibility, combined constraints
and reverse geocoding when the corresponding data is available. Pass
`--limit N` to sample only the first N records. Labels contain input names,
locations and IDs. Keep them outside the repository.

```sh
python3 scripts/format-bench/labels.py "$CORPUS" > "$OUT/labels.json"
cargo build --locked --manifest-path rust/Cargo.toml --features "$features" --release --example relevance
for rank in 0 1; do
  RANK=$rank rust/target/release/examples/relevance "$OUT/labels.json" "$OUT/lean" > "$OUT/native-rank-$rank.jsonl"
  RANK=$rank node scripts/format-bench/relevance.mjs "$OUT/labels.json" "$OUT/lean" > "$OUT/wasm-rank-$rank.jsonl"
done
```

For a native control use `BASELINE=1` with the base shard to disable the new
address planner. Compare the ordered ID digest for parity. Rank 0 means the
expected target was absent. Compare rank 1 and ranks 1–5 separately and
count targets that moved down. These probes use known locations and test
retrieval of a source record. They cannot measure human preference or
accuracy for unrestricted global searches.
