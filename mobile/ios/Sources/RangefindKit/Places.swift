import Foundation

public struct RangefindIndex: Decodable, Sendable {
    public let total: Int64
    public let attribution: String
    public let license: String
}

public struct RangefindPoint: Codable, Sendable, Equatable {
    public let lat: Double
    public let lon: Double

    public init(lat: Double, lon: Double) {
        self.lat = lat
        self.lon = lon
    }
}

public struct RangefindPlace: Decodable, Sendable, Equatable, Identifiable {
    public let id: String
    public let name: String
    public let address: String
    public let locality: String
    public let category: String
    public let type: String
    public let lat: Double
    public let lon: Double
    public let distanceMeters: Double?

    public var point: RangefindPoint { RangefindPoint(lat: lat, lon: lon) }
}

public struct RangefindSearchResult: Decodable, Sendable {
    public let places: [RangefindPlace]
    public let total: Int64
}

public struct RangefindSuggestion: Decodable, Sendable, Equatable {
    public let text: String
    public let mainText: String
    public let secondaryText: String
    public let kind: String
    public let selectionQuery: String
    public let selectionShards: [String]
}

public struct RangefindPolygonMatch: Decodable, Sendable, Equatable, Identifiable {
    public let id: String
    public let layer: String
    public let kind: String
    public let name: String
    public let state: String
    public let distanceMeters: Double?
    public let bbox: [Double]?
    public let meta: [String: String]?

    private enum CodingKeys: String, CodingKey {
        case id, layer, kind, name, state, distanceMeters, bbox, meta
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        id = try container.decode(String.self, forKey: .id)
        layer = try container.decodeIfPresent(String.self, forKey: .layer) ?? ""
        kind = try container.decodeIfPresent(String.self, forKey: .kind) ?? ""
        name = try container.decodeIfPresent(String.self, forKey: .name) ?? ""
        state = try container.decodeIfPresent(String.self, forKey: .state) ?? ""
        distanceMeters = try container.decodeIfPresent(Double.self, forKey: .distanceMeters)
        bbox = try container.decodeIfPresent([Double].self, forKey: .bbox)
        if let rawMeta = try? container.decodeIfPresent([String: String].self, forKey: .meta) {
            meta = rawMeta
        } else {
            meta = nil
        }
    }
}

public struct RangefindGeoContainsResult: Decodable, Sendable {
    public let matches: [RangefindPolygonMatch]
    public let total: Int
}

public struct RangefindGeoIntersectsResult: Decodable, Sendable {
    public let total: Int
    public let truncated: Bool
}

extension RangefindClient {
    /// Open an index and bound the native cache to 32 MiB by default.
    /// Pass `cacheDir` to persist immutable content-addressed range reads on disk
    /// (mutable manifests are never cached).
    public func open(
        baseURL: String,
        manifest: String? = nil,
        cacheBudgetBytes: Int = 32 * 1024 * 1024,
        cacheDir: String? = nil,
        diskCacheBudgetBytes: Int? = nil
    ) async throws -> RangefindIndex {
        struct Options: Encodable {
            let baseUrl: String
            let manifest: String?
            let cacheBudgetBytes: Int
            let cacheDir: String?
            let diskCacheBudgetBytes: Int?
        }
        return try await request(
            "open",
            params: Options(
                baseUrl: baseURL,
                manifest: manifest,
                cacheBudgetBytes: cacheBudgetBytes,
                cacheDir: cacheDir,
                diskCacheBudgetBytes: diskCacheBudgetBytes
            )
        )
    }

    public func search(
        _ query: String, anchor: RangefindPoint? = nil, size: Int = 20, shards: [String] = []
    ) async throws -> RangefindSearchResult {
        struct Query: Encodable {
            let q: String
            let anchor: RangefindPoint?
            let size: Int
            let shards: [String]
        }
        return try await request("places.search", params: Query(q: query, anchor: anchor, size: size, shards: shards))
    }

    /// The optional cursor position uses UTF-16 offsets, like UITextInput.
    public func suggest(
        _ query: String, anchor: RangefindPoint? = nil, inputOffset: Int? = nil
    ) async throws -> [RangefindSuggestion] {
        struct Query: Encodable {
            let q: String
            let anchor: RangefindPoint?
            let inputOffset: Int
        }
        struct Predictions: Decodable { let suggestions: [RangefindSuggestion] }
        let params = Query(q: query, anchor: anchor, inputOffset: inputOffset ?? query.utf16.count)
        return try await request("places.suggest", params: params, as: Predictions.self).suggestions
    }

    public func reverse(_ point: RangefindPoint) async throws -> RangefindPlace? {
        struct Match: Decodable { let place: RangefindPlace? }
        return try await request("places.reverse", params: point, as: Match.self).place
    }

    /// Query a Rangefind `geoPolygons` index for polygons containing or near a WGS84 point.
    public func geoContains(
        lat: Double,
        lon: Double,
        marginMeters: Double = 50,
        layers: [String] = [],
        kinds: [String] = [],
        includeGeometry: Bool = false
    ) async throws -> RangefindGeoContainsResult {
        struct Query: Encodable {
            let lat: Double
            let lon: Double
            let marginMeters: Double
            let layers: [String]?
            let kinds: [String]?
            let includeGeometry: Bool
        }
        return try await request(
            "geoContains",
            params: Query(
                lat: lat,
                lon: lon,
                marginMeters: marginMeters,
                layers: layers.isEmpty ? nil : layers,
                kinds: kinds.isEmpty ? nil : kinds,
                includeGeometry: includeGeometry
            )
        )
    }

    /// Query a Rangefind `geoPolygons` index for features intersecting a WGS84 bounding box.
    public func geoIntersects(
        bbox: [Double],
        layers: [String] = [],
        kinds: [String] = [],
        toleranceDegrees: Double = 0,
        limit: Int? = nil
    ) async throws -> [String: Any] {
        var args: [String: Any] = [
            "bbox": bbox,
            "toleranceDegrees": toleranceDegrees
        ]
        if !layers.isEmpty { args["layers"] = layers }
        if !kinds.isEmpty { args["kinds"] = kinds }
        if let limit { args["limit"] = limit }
        return try await request("geoIntersects", arguments: args)
    }
}
