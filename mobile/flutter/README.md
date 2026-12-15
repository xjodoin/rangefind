# Rangefind for Flutter

Android and iOS use the same Rust library as the Kotlin and Swift clients.
Use this package as a local path dependency on the checked-out repository
so Gradle, CocoaPods and Swift Package Manager can reach the shared artifacts.
The plugin contains no JavaScript runtime and needs no platform channel.

Build the libraries for the platforms you ship, from the repository root.
The Android build uses the Android NDK and the iOS build requires Xcode.

```sh
mobile/build.sh android
mobile/build.sh ios
```

Add the local package to the app's pubspec and run `flutter pub get`.

```yaml
dependencies:
  rangefind:
    path: ../rangefind/mobile/flutter
```

Keep the repository layout intact. Android uses the three existing ABI
directories under `mobile/artifacts/android`. The iOS plugin links
`mobile/ios/RangefindNative.xcframework` through a relative symlink and
retains the C entry points for `DynamicLibrary.process()`. Install the
plugin once. Linking another copy of the same static library can create
duplicate symbols.

## Using an index

```dart
import 'package:rangefind/rangefind.dart';

Future<RangefindJson> searchDocs(String indexDirectory) async {
  final index = await Rangefind.open(
    baseUrl: indexDirectory,
    cacheBudgetBytes: 16 * 1024 * 1024,
  );
  try {
    return await index.search({'q': 'static search', 'size': 5});
  } finally {
    await index.close();
  }
}
```

Pass an absolute directory path for an extracted offline index or the
HTTPS URL of a hosted index. The HTTP server must honor byte ranges.
Use `index.info` for metadata including attribution. Other methods include
`count`, `suggest`, `vectorSearch`, `osm.search`, `osm.suggest`,
`osm.reverseGeocode`, `osm.resolveSuggestion` and the generic
`request(method, params)`. Parameters must be JSON-compatible.

Reuse a handle across related requests. Each handle owns a worker isolate
for JSON encoding, blocking native calls and JSON decoding. Requests run
in submission order. Await `close()` to release the handle after earlier
calls complete. A closed engine rejects further requests with `StateError`.
Native errors surface as `RangefindException`.

## Using a route graph

Use a session to route without opening a search index. The same requests
also work with an engine created by `Rangefind.open`. Pass the absolute
directory of a downloaded `rfroutegraph-v1` graph or its HTTPS base URL
to `init`. Check `routing` before calling `route`. An unavailable graph
leaves search usable and reports a reason in `routingError`.

```dart
Future<RangefindJson> exampleRoute(String routeBase) async {
  final engine = await Rangefind.session();
  try {
    final info = await engine.request('init', {
      'routeBase': routeBase,
    }) as RangefindJson;
    if (info['routing'] != true) {
      throw StateError('${info['routingError']}');
    }
    final response = await engine.request('route', {
      'from': {'lat': 45.5019, 'lon': -73.5674},
      'to': {'lat': 45.515, 'lon': -73.555},
      'avoid': {'tolls': true},
      'alternatives': 1,
    }) as RangefindJson;
    return response['primary'] as RangefindJson;
  } finally {
    await engine.close();
  }
}
```

The primary route includes `distanceMeters`, `seconds`, `geometry` as
latitude-longitude pairs, and `steps`. Reuse the session across trips
to cache graph data. Call `snap` with `lat` and `lon` to locate a point
on a road. Use `regionFiles` with `baseUrl` for the list of graph files
to store offline, preserving the relative layout. Use `useRouteBase`
with `routeBase` to switch graphs.

## Testing on the host

Build the host library and the basic search example, then run the plugin
tests. Integration tests skip when the host library or fixture is missing.
Override their paths with `RANGEFIND_MOBILE_LIBRARY` and
`RANGEFIND_TEST_INDEX` if needed.

```sh
mobile/build.sh host
cargo run --release --locked --manifest-path rust/builder/Cargo.toml -- \
  --input examples/basic/docs.jsonl --config examples/basic/rangefind.config.json \
  --output mobile/flutter/build/basic
cd mobile/flutter
flutter pub get
dart analyze
RANGEFIND_TEST_INDEX=build/basic flutter test
```
