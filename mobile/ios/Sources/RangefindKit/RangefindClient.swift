import Foundation
import RangefindNative

public enum RangefindClientError: LocalizedError {
    case unavailable
    case closed
    case invalidRequest
    case invalidResponse
    case native(String)
    case incompatibleIndex(message: String, minimumVersion: String)

    public var minimumVersion: String? {
        if case .incompatibleIndex(_, let version) = self { return version }
        return nil
    }

    public var code: String? {
        minimumVersion == nil ? nil : "RANGEFIND_INDEX_INCOMPATIBLE"
    }

    fileprivate static func failure(_ message: String, _ minimum: String?) -> Self {
        if let minimum { return .incompatibleIndex(message: message, minimumVersion: minimum) }
        return .native(message)
    }

    public var errorDescription: String? {
        switch self {
        case .unavailable: return "Rangefind could not start."
        case .closed: return "The Rangefind client is closed."
        case .invalidRequest: return "Rangefind requires valid JSON arguments."
        case .invalidResponse: return "Rangefind returned an invalid response."
        case .native(let message), .incompatibleIndex(let message, _): return message
        }
    }
}

/// An independent native index and cache. Calls run in submission order on
/// this client's dedicated queue, off the main and Swift cooperative executors.
public final class RangefindClient: Sendable {
    // The only mutable state is accessed exclusively on the serial queue.
    private final class Session: @unchecked Sendable {
        private var handle: UInt64 = 0
        private var isClosed = false

        func request(_ json: Data) throws -> Data {
            guard !isClosed else { throw RangefindClientError.closed }
            if handle == 0 {
                guard rfm_version() == 1 else { throw RangefindClientError.unavailable }
                handle = rfm_new()
            }
            guard handle != 0 else { throw RangefindClientError.unavailable }
            let result = String(decoding: json, as: UTF8.self).withCString {
                rfm_request(handle, $0)
            }
            guard let result else { throw RangefindClientError.invalidResponse }
            defer { rfm_free(result) }
            return Data(bytes: result, count: strlen(result))
        }

        func close() {
            isClosed = true
            if handle != 0 { rfm_close(handle) }
            handle = 0
        }
    }

    private let queue = DispatchQueue(label: "dev.rangefind.client", qos: .default)
    private let session = Session()

    public init() {}

    deinit {
        queue.async { [session] in session.close() }
    }

    /// Release resources after previously submitted work. Safe to call twice.
    public func close() async {
        await withCheckedContinuation { continuation in
            queue.async { [session] in
                session.close()
                continuation.resume()
            }
        }
    }

    /// Typed access to the Rust method protocol, including custom display fields.
    public func request<Params: Encodable & Sendable, Output: Decodable & Sendable>(
        _ method: String, params: Params, as: Output.Type = Output.self
    ) async throws -> Output {
        try await perform { session in
            let json = try JSONEncoder().encode(Request(method: method, params: params))
            return try JSONDecoder().decode(Response<Output>.self, from: session.request(json)).value
        }
    }

    /// For heterogeneous operations such as device enrolment and mesh actions.
    /// Convert to an immutable byte buffer before crossing the queue boundary.
    public func request(_ method: String, arguments: [String: Any]) async throws -> [String: Any] {
        let request = ["method": method, "params": arguments] as [String: Any]
        guard JSONSerialization.isValidJSONObject(request) else { throw RangefindClientError.invalidRequest }
        let json = try JSONSerialization.data(withJSONObject: request)
        let data = try await perform { try $0.request(json) }
        guard let envelope = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            throw RangefindClientError.invalidResponse
        }
        guard envelope["ok"] as? Bool == true else {
            throw RangefindClientError.failure(envelope["error"] as? String ?? "Rangefind request failed.", envelope["minimumVersion"] as? String)
        }
        guard let value = envelope["value"] as? [String: Any] else { throw RangefindClientError.invalidResponse }
        return value
    }

    private func perform<Output: Sendable>(
        _ body: @escaping @Sendable (Session) throws -> Output
    ) async throws -> Output {
        try Task.checkCancellation()
        return try await withCheckedThrowingContinuation { continuation in
            queue.async { [session] in
                continuation.resume(with: Result { try body(session) })
            }
        }
    }

    private struct Request<Params: Encodable>: Encodable {
        let method: String
        let params: Params
    }

    private struct Response<Output: Decodable>: Decodable {
        let value: Output
        private enum Keys: CodingKey { case ok, value, error, minimumVersion }

        init(from decoder: Decoder) throws {
            let fields = try decoder.container(keyedBy: Keys.self)
            guard try fields.decode(Bool.self, forKey: .ok) else {
                throw RangefindClientError.failure(
                    try fields.decode(String.self, forKey: .error),
                    try fields.decodeIfPresent(String.self, forKey: .minimumVersion)
                )
            }
            value = try fields.decode(Output.self, forKey: .value)
        }
    }
}
