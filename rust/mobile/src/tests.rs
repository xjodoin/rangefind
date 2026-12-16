use super::*;
use std::path::Path;
fn call(id: u64, method: &str, params: Value) -> Value {
    let message = CString::new(json!({"method":method,"params":params}).to_string()).unwrap();
    unsafe {
        let response = rfm_request(id, message.as_ptr());
        let body = serde_json::from_slice(CStr::from_ptr(response).to_bytes()).unwrap();
        rfm_free(response);
        body
    }
}
#[test]
fn ffi_session_lifetime() {
    assert_eq!(rfm_version(), 1);
    let id = rfm_new();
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
    }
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
