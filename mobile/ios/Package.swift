// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "RangefindKit",
    platforms: [.iOS(.v15)],
    products: [
        .library(name: "RangefindKit", targets: ["RangefindKit"])
    ],
    targets: [
        .binaryTarget(name: "RangefindNative", path: "RangefindNative.xcframework"),
        .target(
            name: "RangefindKit",
            dependencies: ["RangefindNative"],
            linkerSettings: [
                .linkedFramework("Security"),
                .linkedFramework("SystemConfiguration")
            ]
        ),
        .testTarget(name: "RangefindKitTests", dependencies: ["RangefindKit"])
    ]
)
