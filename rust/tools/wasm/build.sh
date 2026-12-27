#!/usr/bin/env bash
# Build BOTH Rangefind WebAssembly modules for wasm32-unknown-unknown and stage
# them next to the JavaScript glue (rust/rangefind/js/) and in dist/:
#   - rangefind_wasm.wasm: full engine (default features: engine, osm, zstd-pages, spatial-pages)
#   - rangefind_core.wasm: lean website core (--no-default-features --features engine,zstd-pages,spatial-pages)
#
# No wasm-bindgen / wasm-pack needed: both modules export the plain C ABI (src/ffi.rs).
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
crate="$here/../../rangefind"
repo_root="$(cd "$here/../../.." && pwd)"
export PATH="/opt/homebrew/opt/rustup/bin:$HOME/.cargo/bin:$PATH"
cd "$crate"

# The Zstandard decoder needs a clang with the wasm32 backend. Prefer
# Homebrew LLVM on macOS where Apple clang lacks this target.
if [[ "$(uname -s)" == Darwin ]]; then
  for llvm in /opt/homebrew/opt/llvm/bin /usr/local/opt/llvm/bin; do
    if [[ -x "$llvm/clang" && -x "$llvm/llvm-ar" ]]; then
      export CC_wasm32_unknown_unknown="${CC_wasm32_unknown_unknown:-$llvm/clang}"
      export AR_wasm32_unknown_unknown="${AR_wasm32_unknown_unknown:-$llvm/llvm-ar}"
      break
    fi
  done
fi

# Strip host filesystem paths from both Rust and C debug/panic/string tables.
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
rustup_home="${RUSTUP_HOME:-$HOME/.rustup}"
remap_flags=(
  "--remap-path-prefix=$repo_root=/workspace"
  "--remap-path-prefix=$cargo_home=/cargo"
  "--remap-path-prefix=$rustup_home=/rustup"
  "--remap-path-prefix=$HOME=/home/build"
  "--remap-path-prefix=/Users/=/u/"
)

# Preserve rust/.cargo/config.toml target flags (setting RUSTFLAGS replaces them!).
encoded_flags="-C"$'\x1f'"link-arg=--initial-memory=16777216"$'\x1f'"-C"$'\x1f'"target-feature=+simd128"
for flag in "${remap_flags[@]}"; do
  encoded_flags+=$'\x1f'"$flag"
done
export CARGO_ENCODED_RUSTFLAGS="$encoded_flags"

c_remap="-ffile-prefix-map=$repo_root=/workspace -ffile-prefix-map=$HOME=/home/build -ffile-prefix-map=$cargo_home=/cargo -ffile-prefix-map=/Users/=/u/"
export CFLAGS_wasm32_unknown_unknown="${CFLAGS_wasm32_unknown_unknown:+$CFLAGS_wasm32_unknown_unknown }-Os -DZSTD_STRIP_ERROR_STRINGS=1 -DHUF_FORCE_DECOMPRESS_X1=1 $c_remap"

# Default to opt-level="s" for best size/performance balance (lto=true,
# codegen-units=1, panic="abort", strip=true come from [profile.wasm-release]).
export CARGO_PROFILE_WASM_RELEASE_OPT_LEVEL="${CARGO_PROFILE_WASM_RELEASE_OPT_LEVEL:-s}"
export CARGO_PROFILE_WASM_RELEASE_LTO="${CARGO_PROFILE_WASM_RELEASE_LTO:-true}"
export CARGO_PROFILE_WASM_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_WASM_RELEASE_CODEGEN_UNITS:-1}"
export CARGO_PROFILE_WASM_RELEASE_PANIC="${CARGO_PROFILE_WASM_RELEASE_PANIC:-abort}"
export CARGO_PROFILE_WASM_RELEASE_STRIP="${CARGO_PROFILE_WASM_RELEASE_STRIP:-true}"

# Accept optional --small (switches to opt-level="z" for ultra-compact builds)
# and pass remaining cargo flags (e.g. --locked) through unchanged.
args=()
for arg in "$@"; do
  if [ "$arg" = "--small" ]; then
    export CARGO_PROFILE_WASM_RELEASE_OPT_LEVEL=z
  else
    args+=("$arg")
  fi
done
set -- "${args[@]+"${args[@]}"}"

have_wasm_opt=0
if command -v wasm-opt >/dev/null 2>&1; then
  have_wasm_opt=1
else
  echo "note: wasm-opt not found in PATH; skipping binaryen -O1 post-pass" >&2
fi

optimize_and_check() {
  local src="$1"
  local dest="$2"
  local label="$3"

  if [ "$have_wasm_opt" -eq 1 ]; then
    local tmp="${dest}.opt"
    # -O1 + strip shrinks raw (~10%), gzip-9 (~3%), and brotli-11 (~0.6%);
    # higher levels (-O2/-Os/-Oz) reorder code in ways that bloat gzip/brotli.
    wasm-opt -O1 \
      --enable-bulk-memory \
      --enable-nontrapping-float-to-int \
      --enable-sign-ext \
      --enable-simd \
      --enable-multivalue \
      --enable-reference-types \
      --strip-debug \
      --strip-producers \
      "$src" -o "$tmp"
    mv "$tmp" "$dest"
  else
    cp "$src" "$dest"
  fi
  chmod 644 "$dest"

  # Reject any leaked host home path inside the final WebAssembly binary.
  if LC_ALL=C grep -a -q "/Users/" "$dest"; then
    echo "ERROR: $label ($dest) contains leaked /Users/ path string!" >&2
    LC_ALL=C grep -a -o "/Users/[^[:cntrl:]\"']*" "$dest" | sort -u | head -n 10 >&2
    exit 1
  fi

  local raw gz br
  raw=$(wc -c < "$dest" | tr -d ' ')
  gz=$(gzip -9 -c "$dest" | wc -c | tr -d ' ')
  if command -v brotli >/dev/null 2>&1; then
    br=$(brotli -q 11 -c "$dest" | wc -c | tr -d ' ')
  else
    br="n/a"
  fi
  printf "%-22s raw=%-9s gzip-9=%-9s brotli-11=%s\n" "$label" "$raw" "$gz" "$br"
}

target_wasm="$crate/../target/wasm32-unknown-unknown/wasm-release/rangefind.wasm"
dist_dir="$crate/../../dist"
mkdir -p "$dist_dir"

echo "Building full rangefind_wasm.wasm (opt-level=$CARGO_PROFILE_WASM_RELEASE_OPT_LEVEL)..."
cargo build --profile wasm-release --target wasm32-unknown-unknown --lib "$@"
optimize_and_check "$target_wasm" "$crate/js/rangefind_wasm.wasm" "rangefind_wasm.wasm"
install -m 644 "$crate/js/rangefind_wasm.wasm" "$dist_dir/rangefind_wasm.wasm"

echo "Building lean rangefind_core.wasm (opt-level=z, --no-default-features --features engine,zstd-pages,spatial-pages)..."
CARGO_PROFILE_WASM_RELEASE_OPT_LEVEL=z cargo build --profile wasm-release --target wasm32-unknown-unknown --lib --no-default-features --features engine,zstd-pages,spatial-pages "$@"
optimize_and_check "$target_wasm" "$crate/js/rangefind_core.wasm" "rangefind_core.wasm"
install -m 644 "$crate/js/rangefind_core.wasm" "$dist_dir/rangefind_core.wasm"

# Stage the JavaScript bindings without executable permissions.
install -m 644 "$crate/js/rangefind_wasm.mjs" "$dist_dir/rangefind_wasm.mjs"
install -m 644 "$crate/js/osm.mjs" "$dist_dir/osm.mjs"
