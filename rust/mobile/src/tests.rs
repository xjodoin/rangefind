use super::*;
use std::path::Path;
fn call(id: u64, method: &str, params: Value) -> Value {
    let message = json!({"method":method,"params":params}).to_string();
    unsafe {
        let response = rfm_request_bytes(id, message.as_ptr(), message.len(), 0);
        let body = serde_json::from_slice(std::slice::from_raw_parts(response.ptr, response.len))
            .unwrap();
        rfm_free_bytes(response);
        body
    }
}
#[test]
fn ffi_session_lifetime() {
    assert_eq!(rfm_version(), 2);
    let id = rfm_new();
    let req_id = rfm_next_request_id();
    assert!(req_id > 0);
    rfm_cancel(id, req_id);
    let result = call(id, "device", json!({"action":"load","name":"Camion 🛻"}));
    assert_eq!(result["value"]["name"], "Camion 🛻");
    assert!(result["value"]["privateKey"].is_string());
    let second = thread::spawn(move || call(id, "device", json!({"action":"card"})))
        .join()
        .unwrap();
    assert_eq!(second["value"]["publicKey"], result["value"]["publicKey"]);
    assert!(second["value"].get("privateKey").is_none());
    assert_eq!(call(id, "search", json!({}))["ok"], false);
    assert_eq!(
        call(
            id,
            "init",
            json!({"searchInfo":{"total":123},"routeBase":""})
        )["value"]["total"],
        123
    );
    assert_eq!(
        call(id, "pulseMesh", json!({"action":"start"}))["value"]["available"],
        false
    );
    rfm_close(id);
    rfm_close(id);
    assert_eq!(call(id, "device", json!({}))["ok"], false);
}
#[test]
fn ffi_invalid_json_and_bad_inputs() {
    let id = rfm_new();
    for input in [b"{".as_slice(), b"[]", b"x", b"\xff"] {
        let c = CString::new(input).unwrap();
        unsafe {
            let p = rfm_request(id, c.as_ptr());
            let v: Value = serde_json::from_slice(CStr::from_ptr(p).to_bytes()).unwrap();
            assert_eq!(v["ok"], false);
            rfm_free(p);
        }
    }
    unsafe {
        rfm_free(std::ptr::null_mut());
        rfm_free(rfm_request(id, std::ptr::null()));
        let empty = rfm_request_bytes(id, std::ptr::null(), 0, 0);
        let v: Value =
            serde_json::from_slice(std::slice::from_raw_parts(empty.ptr, empty.len)).unwrap();
        assert_eq!(v["ok"], false);
        rfm_free_bytes(empty);
    }
    rfm_close(id);
}

#[test]
fn ffi_cancel_pre_cancelled_token_returns_cancelled_code() {
    let id = rfm_new();
    let req_id = rfm_next_request_id();
    let session = handles().lock().unwrap().get(&id).cloned().unwrap();
    let tok = CancelToken::new();
    tok.cancel();
    session.active.lock().unwrap().insert(req_id, tok.clone());
    let out = dispatch(&session, br#"{"method":"search","params":{}}"#, Some(&tok));
    let err = out.unwrap_err().0;
    assert_eq!(err["ok"], false);
    assert_eq!(err["code"], "RANGEFIND_CANCELLED");
    rfm_close(id);
}
#[test]
fn offline_range_is_confined() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("include");
    let source = io::Source::new(dir.to_str().unwrap()).unwrap();
    assert_eq!(
        source.read("rangefind_mobile.h", Some((1, 6))).unwrap(),
        b"ifndef"
    );
    assert!(source
        .read("rangefind_mobile.h", Some((u64::MAX, 2)))
        .is_err());
    assert!(source.read("../Cargo.toml", None).is_err());
    assert!(source
        .read("https://example.org/manifest.json", None)
        .is_err());
}
#[test]
fn remote_index_cannot_read_local_files_or_other_origins() {
    let source = io::Source::new("https://example.org/index").unwrap();
    assert!(source.read("file:///etc/hosts", None).is_err());
    assert!(source.read("http://127.0.0.1/", None).is_err());
}
#[test]
fn place_model_keeps_shard_and_unicode_offset() {
    let mut args = json!({"q":"a🛻","anchor":{"lat":42,"lon":1}});
    assert_eq!(
        places::prepare("places.suggest", &mut args).unwrap(),
        "osm.suggest"
    );
    assert_eq!(args["inputOffset"], 3);
    assert_eq!(args["near"]["lon"], 1);
    let page = places::present(
        "places.suggest",
        json!({"suggestions":[{"text":"Escaldes-Engordany","selection":{"shards":["andorra"],"query":"les Escaldes"}}]}),
    );
    assert_eq!(page["suggestions"][0]["selectionShards"][0], "andorra");
    assert_eq!(page["suggestions"][0]["selectionQuery"], "les Escaldes");
}

#[test]
#[ignore = "Requires a local WebSocket relay with the PulseMesh DHT protocol"]
fn two_native_peers_find_each_other() {
    let address = std::env::var("RANGEFIND_LOCAL_KEEPER").unwrap();
    assert!(address.starts_with("/ip4/127.0.0.1/"));
    let epoch = "ac".repeat(32);
    let topic = format!(
        "/rangefind/pulsemesh/1/t/{}/{}",
        &epoch[..16],
        hex::encode(rand::random::<[u8; 8]>())
    );
    let first = network::Network::start(&address, &epoch).unwrap();
    let mut second = network::Network::start(&address, &epoch).unwrap();
    first.subscribe(vec![topic.clone()], vec![topic.clone()]);
    second.subscribe(vec![topic.clone()], vec![]);
    for i in 0u32..90 {
        thread::sleep(std::time::Duration::from_millis(500));
        if first.peers() > 1 && second.peers() > 1 {
            first.publish(topic.clone(), i.to_be_bytes().to_vec());
        }
        if let Some(network::Incoming::Gossip(name, data, _)) = second.receive() {
            assert_eq!(name, topic);
            assert_eq!(data.len(), 4);
            return;
        }
    }
    panic!(
        "Native peers failed to exchange messages. Connections {} + {}",
        first.peers(),
        second.peers()
    );
}

#[test]
fn incompatible_index_reports_required_version_over_ffi() {
    let id = rfm_new();
    let response = call(
        id,
        "open",
        json!({
            "baseUrl":std::env::temp_dir(),
            "manifest":{"min_rangefind_version":"99.0.0"}
        }),
    );
    rfm_close(id);
    assert_eq!(response["ok"], false);
    assert_eq!(response["code"], "RANGEFIND_INDEX_INCOMPATIBLE");
    assert_eq!(response["minimumVersion"], "99.0.0");
    assert!(response["error"]
        .as_str()
        .unwrap()
        .contains("Rangefind 99.0.0 or later"));
}

#[test]
fn standalone_polygon_index_works_over_mobile_ffi() {
    use flate2::{write::GzEncoder, Compression};
    use rangefind::geo::polygons::{
        encode_polygon_leaf, encode_polygon_root, PolygonChildKind, PolygonChildSpec,
        PolygonFeature, PolygonGeomCoords, GEO_POLY_DEFAULT_SCALE, GEO_POLY_INDEX_FORMAT,
    };
    use sha2::{Digest, Sha256};
    use std::io::Write;

    let tmp = std::env::temp_dir().join(format!("rf-mobile-poly-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let pack_dir = tmp.join("geo-polygons/packs");
    std::fs::create_dir_all(&pack_dir).unwrap();

    let gz = |raw: &[u8]| -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(raw).unwrap();
        enc.finish().unwrap()
    };

    let bbox = [-7_400_000, 4_600_000, -7_300_000, 4_700_000];
    let feat = PolygonFeature {
        id: "zec:mobile-1".into(),
        layer_id: 0,
        kind_id: 0,
        name: "Zec Mobile".into(),
        meta: json!({ "rights": "Chasse" }),
        bbox,
        polygons: Some(vec![vec![PolygonGeomCoords {
            coords: vec![
                -7_400_000, 4_600_000, -7_300_000, 4_600_000, -7_300_000, 4_700_000, -7_400_000,
                4_700_000,
            ],
            lod: None,
        }]]),
        lines: None,
    };
    let leaf_raw = encode_polygon_leaf(&[feat]).unwrap();
    let leaf_gz = gz(&leaf_raw);
    let leaf_sha = hex::encode(Sha256::digest(&leaf_gz));
    let leaf_file = format!("0000.{}.bin.gz", &leaf_sha[..24]);
    std::fs::write(pack_dir.join(&leaf_file), &leaf_gz).unwrap();

    let root_raw = encode_polygon_root(
        GEO_POLY_DEFAULT_SCALE,
        bbox,
        1,
        32,
        &["territoires".into()],
        &["zec".into()],
        &[leaf_file],
        PolygonChildKind::Leaf,
        &[PolygonChildSpec {
            bbox,
            layer_mask_lo: 1,
            layer_mask_hi: 0,
            feature_count: 1,
            pack_index: 0,
            offset: 0,
            length: leaf_gz.len() as u64,
            logical_length: leaf_raw.len() as u64,
            checksum_algorithm: "sha256".into(),
            checksum_value: leaf_sha,
        }],
    )
    .unwrap();
    let root_gz = gz(&root_raw);
    let root_sha = hex::encode(Sha256::digest(&root_gz));
    let root_file = format!("root.{}.bin.gz", &root_sha[..24]);
    std::fs::write(pack_dir.join(&root_file), &root_gz).unwrap();

    let manifest = json!({
        "version": 1,
        "engine": "rangefind",
        "total": 1,
        "features": { "objectPointers": true, "checksummedObjects": true, "geoPolygons": true },
        "geoPolygons": {
            "format": GEO_POLY_INDEX_FORMAT,
            "version": 1,
            "pack_dir": "geo-polygons/packs",
            "scale": GEO_POLY_DEFAULT_SCALE,
            "root": {
                "pack": root_file,
                "offset": 0,
                "length": root_gz.len(),
                "logicalLength": root_raw.len(),
                "checksum": { "algorithm": "sha256", "value": root_sha }
            }
        }
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    std::fs::write(tmp.join("manifest.json"), &manifest_bytes).unwrap();
    std::fs::write(tmp.join("manifest.min.json"), &manifest_bytes).unwrap();

    let id = rfm_new();
    let opened = call(id, "open", json!({ "baseUrl": tmp.to_str().unwrap() }));
    assert_eq!(opened["ok"], true, "open failed: {opened}");
    assert_eq!(opened["value"]["total"], 1);
    assert_eq!(opened["value"]["summary"]["kind"], "polygons");

    let hit = call(id, "geoContains", json!({ "lat": 46.5, "lon": -73.5 }));
    assert_eq!(hit["ok"], true, "geoContains failed: {hit}");
    assert_eq!(hit["value"]["total"], 1);
    assert_eq!(hit["value"]["matches"][0]["id"], "zec:mobile-1");
    assert_eq!(hit["value"]["matches"][0]["state"], "inside");

    let miss = call(id, "geoContains", json!({ "lat": 45.0, "lon": -73.5 }));
    assert_eq!(miss["ok"], true);
    assert_eq!(miss["value"]["total"], 0);

    rfm_close(id);
    let _ = std::fs::remove_dir_all(&tmp);
}
