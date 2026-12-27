import Foundation
import RangefindNative

public enum RangefindClientError: LocalizedError {
    case unavailable
    case closed
    case cancelled
    case invalidRequest
    case invalidResponse
    case native(String)
    case incompatibleIndex(message: String, minimumVersion: String)

    public var minimumVersion: String? {
        if case .incompatibleIndex(_, let version) = self { return version }
        return nil
    }

    public var code: String? {
        switch self {
        case .incompatibleIndex: return "RANGEFIND_INDEX_INCOMPATIBLE"
        case .cancelled: return "RANGEFIND_CANCELLED"
        default: return nil
        }
    }

    fileprivate static func failure(_ message: String, _ code: String?, _ minimum: String?) -> Self {
        if code == "RANGEFIND_CANCELLED" { return .cancelled }
        if let minimum { return .incompatibleIndex(message: message, minimumVersion: minimum) }
        return .native(message)
    }

    public var errorDescription: String? {
        switch self {
        case .unavailable: return "Rangefind could not start."
        case .closed: return "The Rangefind client is closed."
        case .cancelled: return "The Rangefind request was cancelled."
        case .invalidRequest: return "Rangefind requires valid JSON arguments."
        case .invalidResponse: return "Rangefind returned an invalid response."
        case .native(let message), .incompatibleIndex(let message, _): return message
        }
    }
}

/// Lossless JSON value representation for heterogeneous metadata and untyped responses.
public enum RangefindJSONValue: Codable, Sendable, Equatable {
    case null
    case bool(Bool)
    case number(Double)
    case string(String)
    case array([RangefindJSONValue])
    case object([String: RangefindJSONValue])

    public init(from decoder: Decoder) throws {
        let container = try decoder.singleValueContainer()
        if container.decodeNil() {
            self = .null
        } else if let value = try? container.decode(Bool.self) {
            self = .bool(value)
        } else if let value = try? container.decode(Double.self) {
            self = .number(value)
        } else if let value = try? container.decode(String.self) {
            self = .string(value)
        } else if let value = try? container.decode([RangefindJSONValue].self) {
            self = .array(value)
        } else if let value = try? container.decode([String: RangefindJSONValue].self) {
            self = .object(value)
        } else {
            throw DecodingError.dataCorruptedError(in: container, debugDescription: "Unsupported JSON value")
        }
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.singleValueContainer()
        switch self {
        case .null: try container.encodeNil()
        case .bool(let value): try container.encode(value)
        case .number(let value): try container.encode(value)
        case .string(let value): try container.encode(value)
        case .array(let value): try container.encode(value)
        case .object(let value): try container.encode(value)
        }
    }
}

/// An independent native index and navigation session.
/// Uses ABI v2 length-prefixed byte buffers across split Search / Routing / Mesh
/// lanes, allowing concurrent requests and cooperative `Task` cancellation.
public final class RangefindClient: Sendable {
    private final class Session: @unchecked Sendable {
        private let lock = NSLock()
        private var handle: UInt64 = 0
        private var isClosed = false
        private let encoder = JSONEncoder()
        private let decoder = JSONDecoder()

        func ensureHandle() throws -> UInt64 {
            lock.lock()
            defer { lock.unlock() }
            guard !isClosed else { throw RangefindClientError.closed }
            if handle == 0 {
                guard rfm_version() == 2 else { throw RangefindClientError.unavailable }
                handle = rfm_new()
            }
            guard handle != 0 else { throw RangefindClientError.unavailable }
            return handle
        }

        func encode<T: Encodable>(_ value: T) throws -> Data {
            lock.lock()
            defer { lock.unlock() }
            return try encoder.encode(value)
        }

        func decode<T: Decodable>(_ type: T.Type, from data: Data) throws -> T {
            lock.lock()
            defer { lock.unlock() }
            return try decoder.decode(type, from: data)
        }

        func request(_ json: Data, requestID: UInt64) throws -> Data {
            let activeHandle = try ensureHandle()
            let result = json.withUnsafeBytes { rawBuffer -> RfmBytes in
                let ptr = rawBuffer.bindMemory(to: UInt8.self).baseAddress
                return rfm_request_bytes(activeHandle, ptr, rawBuffer.count, requestID)
            }
            guard let ptr = result.ptr else { throw RangefindClientError.invalidResponse }
            defer { rfm_free_bytes(result) }
            return Data(bytes: ptr, count: result.len)
        }

        func cancel(requestID: UInt64) {
            lock.lock()
            let activeHandle = handle
            let closed = isClosed
            lock.unlock()
            if !closed && activeHandle != 0 && requestID != 0 {
                rfm_cancel(activeHandle, requestID)
            }
        }

        func close() {
            lock.lock()
            isClosed = true
            let activeHandle = handle
            handle = 0
            lock.unlock()
            if activeHandle != 0 { rfm_close(activeHandle) }
        }
    }

    private let queue = DispatchQueue(
        label: "dev.rangefind.client",
        qos: .default,
        attributes: .concurrent
    )
    private let session = Session()

    public init() {}

    deinit {
        session.close()
    }

    /// Release native session resources. Safe to call twice.
    public func close() async {
        session.close()
    }

    /// Typed access to the Rust method protocol, including custom display fields.
    public func request<Params: Encodable & Sendable, Output: Decodable & Sendable>(
        _ method: String, params: Params, as: Output.Type = Output.self
    ) async throws -> Output {
        let payload = try session.encode(Request(method: method, params: params))
        let data = try await execute(payload)
        return try session.decode(Response<Output>.self, from: data).value
    }

    /// Untyped JSON access supporting objects, arrays, scalars, and null (`nil`).
    public func requestValue(_ method: String, arguments: [String: Any] = [:]) async throws -> Any? {
        let request = ["method": method, "params": arguments] as [String: Any]
        guard JSONSerialization.isValidJSONObject(request) else {
            throw RangefindClientError.invalidRequest
        }
        let json = try JSONSerialization.data(withJSONObject: request)
        let data = try await execute(json)
        let parsed = try JSONSerialization.jsonObject(with: data, options: [.fragmentsAllowed])
        guard let envelope = parsed as? [String: Any] else {
            throw RangefindClientError.invalidResponse
        }
        guard envelope["ok"] as? Bool == true else {
            throw RangefindClientError.failure(
                envelope["error"] as? String ?? "Rangefind request failed.",
                envelope["code"] as? String,
                envelope["minimumVersion"] as? String
            )
        }
        let raw = envelope["value"]
        return raw is NSNull ? nil : raw
    }

    /// Convenience wrapper for dictionary responses (device enrolment, mesh actions).
    public func request(_ method: String, arguments: [String: Any]) async throws -> [String: Any] {
        guard let value = try await requestValue(method, arguments: arguments) as? [String: Any] else {
            throw RangefindClientError.invalidResponse
        }
        return value
    }

    private func execute(_ json: Data) async throws -> Data {
        try Task.checkCancellation()
        let requestID = rfm_next_request_id()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                queue.async { [session] in
                    continuation.resume(with: Result {
                        try session.request(json, requestID: requestID)
                    })
                }
            }
        } onCancel: { [session] in
            session.cancel(requestID: requestID)
        }
    }

    private struct Request<Params: Encodable>: Encodable {
        let method: String
        let params: Params
    }

    private struct Response<Output: Decodable>: Decodable {
        let value: Output
        private enum Keys: CodingKey { case ok, value, error, code, minimumVersion }

        init(from decoder: Decoder) throws {
            let fields = try decoder.container(keyedBy: Keys.self)
            guard try fields.decode(Bool.self, forKey: .ok) else {
                throw RangefindClientError.failure(
                    try fields.decode(String.self, forKey: .error),
                    try fields.decodeIfPresent(String.self, forKey: .code),
                    try fields.decodeIfPresent(String.self, forKey: .minimumVersion)
                )
            }
            value = try fields.decode(Output.self, forKey: .value)
        }
    }
}
