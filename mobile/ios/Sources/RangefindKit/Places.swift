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

extension RangefindClient {
    /// Open an index and bound the native cache to 32 MiB by default.
    public func open(baseURL: String, cacheBudgetBytes: Int = 32 * 1024 * 1024) async throws -> RangefindIndex {
        struct Options: Encodable {
            let baseUrl: String
            let cacheBudgetBytes: Int
        }
        return try await request("open", params: Options(baseUrl: baseURL, cacheBudgetBytes: cacheBudgetBytes))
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
}
