// swift-tools-version: 5.9
import PackageDescription

// Pin the FFI entry points at the final app link, even with dead stripping.
// Dart looks them up dynamically and therefore creates no link references.
let roots = [
    "rfm_version",
    "rfm_new",
    "rfm_next_request_id",
    "rfm_request_bytes",
    "rfm_free_bytes",
    "rfm_cancel",
    "rfm_request",
    "rfm_free",
    "rfm_close",
].flatMap { ["-Xlinker", "-u", "-Xlinker", "_\($0)"] }
let package = Package(
    name: "rangefind",
    platforms: [.iOS(.v15)],
    products: [.library(name: "rangefind", targets: ["rangefind"])],
    targets: [
        .binaryTarget(name: "RangefindNative", path: "RangefindNative.xcframework"),
        .target(
            name: "rangefind",
            dependencies: ["RangefindNative"],
            linkerSettings: [
                .linkedFramework("Security"),
                .linkedFramework("SystemConfiguration"),
                .unsafeFlags(["-Xlinker", "-export_dynamic"] + roots)
            ])
    ]
)
