# Native Rangefind

The Swift package, Android library, and Flutter plugin share one Rust implementation.
Swift and Dart link the same static XCFramework on iOS. Kotlin and Dart load the
same shared object on Android. The Android binary exports both JNI and C functions.
No WebView, local HTTP server, JavaScript engine, or platform channel is required.

## Use the prebuilt SDK

Download [rangefind-1.7.1-mobile.tar.gz](https://github.com/xjodoin/rangefind/releases/download/v1.7.1/rangefind-1.7.1-mobile.tar.gz)
(or platform-specific `RangefindNative-1.7.1.xcframework.zip` / `rangefind-mobile-android-1.7.1.tar.gz`)
and verify it against SHA256SUMS in the release. Extract with `tar -xzf` to preserve
the iOS framework link. Keep the mobile directory together and use the paths
below relative to the extracted root. The archive includes both platforms.

## Build from source

Run these commands from the Rangefind checkout. Use stable Rust through rustup.
The generated binaries stay in the checkout and are excluded from Git.

```sh
# macOS with Xcode
rustup target add aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-ios
mobile/build.sh ios

# macOS or Linux with an Android NDK installed
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
mobile/build.sh android
```

Set `ANDROID_NDK_HOME` to select an NDK. Otherwise the script looks under the
Android SDK. The Android targets are API 24 or newer. The Swift and Flutter
packages support iOS 15 or newer. The script takes `host` for a local shared
library and `all` for all three builds on a Mac.

## Search index upgrades

On open or a later shard lookup, inspect `code` and `minimumVersion` on Swift
`RangefindClientError`, Kotlin `RangefindException` or Dart `RangefindException`.
For `RANGEFIND_INDEX_INCOMPATIBLE`, prompt users to install an app update
that includes the required Rangefind version or later. Retrying the same
index with the same client cannot resolve the mismatch. The native message
includes both versions. Published 1.3.0 SDKs predate this check.

## iOS

Add the local package at `mobile/ios` in Xcode and select the RangefindKit product.
The package uses `mobile/ios/RangefindNative.xcframework` for devices and simulators.

```swift
import RangefindKit

let client = RangefindClient()
let index = try await client.open(baseURL: "https://osm.rangefind.dev/")
let result = try await client.search("Escaldes-Engordany",
    anchor: RangefindPoint(lat: 42.51, lon: 1.54))
await client.close()
```

## Android

Include the library in the app's Gradle settings. The root build must supply
the Android library and Kotlin Android plugin versions.

```kotlin
include(":rangefind-mobile")
project(":rangefind-mobile").projectDir = file("../rangefind/mobile/android")
```

Add `implementation(project(":rangefind-mobile"))` to the app dependencies.
The module packages `mobile/artifacts/android/{arm64-v8a,armeabi-v7a,x86_64}/librangefind_mobile.so`.
Use a background dispatcher for all blocking calls.

```kotlin
withContext(Dispatchers.IO) {
    dev.rangefind.mobile.Rangefind().use { client ->
        client.open("https://osm.rangefind.dev/")
        client.search("Escaldes-Engordany", JSONObject().put("lat", 42.51).put("lon", 1.54))
    }
}
```

## Flutter

See the [Dart FFI package](flutter/README.md). Use a local path dependency and
keep the repository layout intact. Build the shared artifacts once per platform.
Flutter uses a worker isolate and resolves the C API directly.

## Sessions

Keep a client open across searches to reuse decoded data and HTTP connections.
The default decoded search cache budget is 32 MiB. This controls retained cache
entries between operations, not peak process memory. Pass a local absolute
index directory or an HTTPS base URL to `open`. Remote indexes require byte
ranges and same-origin data files. A missing search host leaves local routing
and device operations available.

The [C header](../rust/mobile/include/rangefind_mobile.h) defines ABI version 2.
All sessions share one Tokio HTTP/2 runtime and split Search / Routing / Mesh
lanes. Prefer `rfm_request_bytes` / `rfm_free_bytes` (length-prefixed UTF-8
JSON without `strlen` or double string copies) and `rfm_cancel` with IDs from
`rfm_next_request_id` for cooperative cancellation. The caller frees each
response once and closes the handle when finished. Avoid logging requests or
replies with private keys, job tickets, proof images, or tracking links.

| Methods | Purpose |
| --- | --- |
| `open`, `search`, `count`, `suggest`, `stats`, `osm.*` | Rust index operations |
| `places.search`, `places.suggest`, `places.reverse` | Compact Wayfind responses with selection shard hints |
| `init`, `useRouteBase`, `regionFiles`, `snap`, `route` | Online or downloaded route graphs |
| `device` | X25519 identity, QR cards, pairing, and sealed job transfer |
| `pulseMesh` | Traffic, incident reports, job acceptance, publication, following, and proof exchange |

For large global indexes, pass a location or region for partial names. Without
a fix, Wayfind uses the active graph's center. For unanchored queries on the
public planet index, the engine checks the map's locality hints before fetching
regional data. Ambiguous unanchored prefixes may return no suggestions.
Traffic contribution defaults to off. Applications drive the mesh clock with
`pulseMesh` action `tick`. Use explicit `mode: "demo"` for offline simulation.
Only the publisher advertises a run to the DHT. A replacement publisher
checks connected peers for signed history before its first update. If no
peer holds that history, the app must reconcile its locally stored outcomes.

## Verify

```sh
cargo test --release --locked --manifest-path rust/mobile/Cargo.toml
cargo clippy --release --locked --manifest-path rust/mobile/Cargo.toml --all-targets -- -D warnings
mobile/build.sh host
```

The default Rust tests are offline. Three opt-in tests exercise the public
Québec road graph, a configured keeper handshake (`RANGEFIND_TEST_KEEPER`),
and two Rust peers through an isolated loopback keeper with relay and DHT
enabled (`RANGEFIND_LOCAL_KEEPER`). Each keeper variable is a libp2p multiaddress
including the peer ID. Run the tests with `-- --include-ignored` only when these
services are available. The peer exchange test requires a loopback address.
