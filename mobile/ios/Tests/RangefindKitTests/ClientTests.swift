import XCTest
import RangefindKit

final class ClientTests: XCTestCase {
    func testIndexUpgrade() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }
        try Data(#"{"min_rangefind_version":"99.0.0"}"#.utf8)
            .write(to: dir.appendingPathComponent("manifest.min.json"))
        let engine = RangefindClient()
        do {
            _ = try await engine.open(baseURL: dir.path)
            XCTFail("Expected an upgrade request")
        } catch let error as RangefindClientError {
            XCTAssertEqual(error.code, "RANGEFIND_INDEX_INCOMPATIBLE")
            XCTAssertEqual(error.minimumVersion, "99.0.0")
            XCTAssertTrue(error.localizedDescription.contains("Update Rangefind"))
        }
        await engine.close()
    }

    func testClosedClientCannotBeReopened() async throws {
        let engine = RangefindClient()
        await engine.close()
        await engine.close()
        do {
            _ = try await engine.search("Montréal")
            XCTFail("Expected a closed client error")
        } catch RangefindClientError.closed {
            // A closed handle must never allocate a second engine.
        }
    }

    func testPlaceResponseKeepsCoordinatesAndNullableDistance() throws {
        let data = Data(#"{"total":1,"places":[{"id":"node/1","name":"Café","address":"A","locality":"B","category":"shop","type":"bakery","lat":1,"lon":2,"distanceMeters":null}]}"#.utf8)
        let result = try JSONDecoder().decode(RangefindSearchResult.self, from: data)
        XCTAssertEqual(result.total, 1)
        XCTAssertEqual(result.places.first?.point, RangefindPoint(lat: 1, lon: 2))
        XCTAssertNil(result.places.first?.distanceMeters)
    }

    func testDeviceCardAndSyntheticIdentityRoundTrip() async throws {
        let engine = RangefindClient()
        let key = String(repeating: "AwMD", count: 10) + "AwM"
        let loaded = try await engine.request("device", arguments: [
            "action": "load", "privateKey": key, "name": "école 🚀"
        ])
        XCTAssertEqual(loaded["minted"] as? Bool, false)
        XCTAssertTrue(loaded["privateKey"] is NSNull)
        let card = try await engine.request("device", arguments: ["action": "card"])
        let url = try XCTUnwrap(card["url"] as? String)
        XCTAssertEqual(url, "wayfind://device#UE1WMQFd_t07a9R_b6KO4V2WnVuw6lN3TUiL2vnfHG4BJLPvIgvDqWNvbGUg8J-agA")
        XCTAssertEqual(card["size"] as? Int, (card["rows"] as? [String])?.count)
        let result = try await engine.request("pulseMesh", arguments: ["action": "classify", "link": url])
        XCTAssertEqual(result["kind"] as? String, "device")
        XCTAssertEqual(result["unreadable"] as? Bool, false)
        await engine.close()
    }

    func testPolygonMetaPreservesMixedJSONTypes() throws {
        let data = Data(#"{"id":"p1","layer":"zones","kind":"park","name":"Alpha","state":"inside","meta":{"count":3,"open":true,"label":"ok","nested":{"a":1}}}"#.utf8)
        let match = try JSONDecoder().decode(RangefindPolygonMatch.self, from: data)
        XCTAssertEqual(match.meta?["count"], .number(3))
        XCTAssertEqual(match.meta?["open"], .bool(true))
        XCTAssertEqual(match.meta?["label"], .string("ok"))
    }
}
