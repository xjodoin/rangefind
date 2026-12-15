#!/usr/bin/env bash
# Build the libraries once per ABI for both native clients and Dart FFI.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$PWD"
out="$root/mobile/artifacts"
export CARGO_TARGET_DIR="$root/rust/mobile/target"
if command -v rustup >/dev/null; then
  export PATH="$(dirname "$(rustup which cargo)"):$PATH"
fi
if [[ "$(uname -s)" == Darwin ]]; then
  export DYLD_FALLBACK_LIBRARY_PATH="$(rustc --print sysroot)/lib:${DYLD_FALLBACK_LIBRARY_PATH:-/usr/local/lib:/usr/lib}"
fi
build() {
  cargo build --locked --release --manifest-path rust/mobile/Cargo.toml "$@"
}
android() {
  local ndk="${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:-}}" tools abi target cc key
  if [[ -z "$ndk" ]]; then
    local sdk="${ANDROID_HOME:-${ANDROID_SDK_ROOT:-$HOME/Library/Android/sdk}}"
    ndk="$(ls -d "$sdk"/ndk/* | sort | tail -1)"
  fi
  case "$(uname -s)" in
    Darwin) tools="$ndk/toolchains/llvm/prebuilt/darwin-x86_64/bin" ;;
    Linux) tools="$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin" ;;
    *) echo 'Use Linux or macOS with the Android NDK' >&2; exit 1 ;;
  esac
  for abi in arm64-v8a x86_64 armeabi-v7a; do
    case "$abi" in
      arm64-v8a) target=aarch64-linux-android; cc="$target" ;;
      x86_64) target=x86_64-linux-android; cc="$target" ;;
      armeabi-v7a) target=armv7-linux-androideabi; cc=armv7a-linux-androideabi ;;
    esac
    key="${target//-/_}"
    export "CC_$key=$tools/${cc}24-clang" "AR_$key=$tools/llvm-ar"
    export "CARGO_TARGET_$(echo "$key" | tr '[:lower:]' '[:upper:]')_LINKER=$tools/${cc}24-clang"
    build --target "$target"
    mkdir -p "$out/android/$abi"
    "$tools/llvm-strip" --strip-unneeded -o "$out/android/$abi/librangefind_mobile.so" "$CARGO_TARGET_DIR/$target/release/librangefind_mobile.so"
  done
}
ios() {
  local target tmp
  export IPHONEOS_DEPLOYMENT_TARGET=13.0
  for target in aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-ios; do
    build --target "$target"
  done
  tmp="$(mktemp -d "$CARGO_TARGET_DIR/ios.XXXXXX")"
  mkdir -p "$tmp/device" "$tmp/simulator"
  cp "$CARGO_TARGET_DIR/aarch64-apple-ios/release/librangefind_mobile.a" "$tmp/device/libRangefindNative.a"
  xcrun lipo -create "$CARGO_TARGET_DIR"/{aarch64-apple-ios-sim,x86_64-apple-ios}/release/librangefind_mobile.a -output "$tmp/simulator/libRangefindNative.a"
  xcodebuild -create-xcframework -library "$tmp/device/libRangefindNative.a" -headers "$root/rust/mobile/include" \
    -library "$tmp/simulator/libRangefindNative.a" -headers "$root/rust/mobile/include" -output "$tmp/RangefindNative.xcframework"
  mkdir -p mobile/ios
  if [[ -d mobile/ios/RangefindNative.xcframework ]]; then mv mobile/ios/RangefindNative.xcframework "$tmp/old"; fi
  mv "$tmp/RangefindNative.xcframework" mobile/ios/
  rm -r "$tmp"
}
host() {
  build
  mkdir -p "$out/host"
  case "$(uname -s)" in Darwin) ext=dylib ;; *) ext=so ;; esac
  cp "$CARGO_TARGET_DIR/release/librangefind_mobile.$ext" "$out/host/"
}
case "${1:-all}" in
  android) android ;;
  ios) ios ;;
  host) host ;;
  all) host; ios; android ;;
  *) echo "usage: $0 [all|host|ios|android]" >&2; exit 2 ;;
esac
