use std::fs;
use std::path::Path;
use std::rc::Rc;

use rangefind::engine::{Engine, EngineOptions};
use rangefind::transport::FileTransport;
use rangefind_build::{
    build, build_polygons, Config, PolygonBuildConfig, PolygonBuildOptions, PolygonInput,
};
use serde_json::{json, Value};

const CARNET_FIXTURES: &str = "/Users/xjodoin/git/CarnetForet/shared/fixtures/territories";

fn label_for(kind: &str) -> &str {
    match kind {
        "zec" => "Zec",
        "reserve-faunique" => "Réserve faunique",
        "pourvoirie-droits-exclusifs" => "Pourvoirie à droits exclusifs",
        "parc-national-quebec" => "Parc national du Québec",
        "lot-mixte" => "Lot mixte (limite privée et publique indéterminée)",
        other => other,
    }
}

fn format_title(item: &Value) -> String {
    let kind = item["kind"].as_str().unwrap_or("");
    let name = item["name"].as_str().unwrap_or("");
    let state = item["state"].as_str().unwrap_or("");
    let label = label_for(kind);
    let base = if name.is_empty() {
        label.to_string()
    } else {
        format!("{label} · {name}")
    };
    if state == "near" {
        format!("Près de la limite · {base}")
    } else {
        base
    }
}

fn open_engine(dir: &Path) -> Engine {
    let url = format!("file://{}/", dir.canonicalize().unwrap().display());
    Engine::open_blocking(Rc::new(FileTransport::new()), &url, EngineOptions::default())
        .expect("open polygon engine")
}

#[test]
fn carnet_fixture_all_15_lookups_and_5_visible() {
    let fictif = Path::new(CARNET_FIXTURES).join("fictif.json");
    let cases_path = Path::new(CARNET_FIXTURES).join("cases.json");
    assert!(
        fictif.exists() && cases_path.exists(),
        "CarnetForet fixtures missing at {CARNET_FIXTURES}"
    );

    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("poly");
    let opts = PolygonBuildOptions {
        leaf_size: 2,
        branch_size: 2,
        ..Default::default()
    };
    let manifest = build_polygons(
        &[PolygonInput {
            layer: "fictif".into(),
            path: fictif,
        }],
        &out,
        &opts,
    )
    .expect("build fictif polygons");
    assert_eq!(manifest["total"], json!(6));
    assert_eq!(manifest["features"]["geoPolygons"], json!(true));
    assert!(manifest["geoPolygons"]["branch_count"].as_u64().unwrap() >= 1);

    let cases: Value = serde_json::from_str(&fs::read_to_string(&cases_path).unwrap()).unwrap();
    let engine = open_engine(&out);
    assert_eq!(engine.summary()["kind"], json!("polygons"));

    let lookups = cases["lookups"].as_array().unwrap();
    assert_eq!(lookups.len(), 15);
    for case in lookups {
        let name = case["name"].as_str().unwrap();
        let lat = case["latitude"].as_f64().unwrap();
        let lon = case["longitude"].as_f64().unwrap();
        let res = engine
            .call_blocking(
                "geoContains",
                json!({ "lat": lat, "lon": lon, "marginMeters": 50.0 }),
            )
            .expect("geoContains");
        let actual: Vec<Value> = res["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                json!({
                    "id": m["id"],
                    "state": m["state"],
                    "title": format_title(m)
                })
            })
            .collect();
        let expected = case["expected"].as_array().unwrap().clone();
        assert_eq!(actual, expected, "lookup mismatch for: {name}");
        assert_eq!(res["total"].as_u64().unwrap() as usize, expected.len());
    }

    let visible = cases["visible"].as_array().unwrap();
    assert_eq!(visible.len(), 5);
    for case in visible {
        let name = case["name"].as_str().unwrap();
        let b = &case["bounds"];
        let res = engine
            .call_blocking(
                "geoIntersects",
                json!({
                    "bbox": [b["west"], b["south"], b["east"], b["north"]],
                    "toleranceDegrees": 0.0
                }),
            )
            .expect("geoIntersects");
        let actual_ids: Vec<&str> = res["features"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_str().unwrap())
            .collect();
        let expected_ids: Vec<&str> = case["expectedIds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(actual_ids, expected_ids, "visible mismatch for: {name}");
        assert_eq!(res["truncated"], json!(false));
    }

    // Verify trace bucket is `geoPolygons`.
    let stats = engine.call_blocking("stats", json!({})).unwrap();
    assert!(
        stats["transfer"].get("geoPolygons").is_some(),
        "expected geoPolygons trace bucket in {stats}"
    );
}

#[test]
fn layer_bitmask_subtree_pruning_and_corrupt_checksum() {
    let tmp = tempfile::tempdir().unwrap();
    // Create two layers in the exact same bounding box with multiple leaves/branches.
    let make_layer = |prefix: &str, kind: &str, count: usize| -> Value {
        let mut features = Vec::new();
        for i in 0..count {
            let x = -74.0 + (i as f64) * 0.02;
            let y = 46.0 + (i as f64) * 0.02;
            features.push(json!({
                "type": "Feature",
                "id": format!("{prefix}:{i}"),
                "properties": { "kind": kind, "name": format!("{prefix} {i}") },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[x, y], [x + 0.015, y], [x + 0.015, y + 0.015], [x, y + 0.015], [x, y]]]
                }
            }));
        }
        json!({ "type": "FeatureCollection", "features": features })
    };
    let p_a = tmp.path().join("layer_a.geojson");
    let p_b = tmp.path().join("layer_b.geojson");
    fs::write(&p_a, serde_json::to_vec(&make_layer("a", "zec", 20)).unwrap()).unwrap();
    fs::write(&p_b, serde_json::to_vec(&make_layer("b", "lot-mixte", 20)).unwrap()).unwrap();

    // Put layer_b far away so some subtrees only contain layer_a.
    let p_c = tmp.path().join("layer_c.geojson");
    let mut c_feats = Vec::new();
    for i in 0..16 {
        let x = -65.0 + (i as f64) * 0.05;
        let y = 49.0 + (i as f64) * 0.05;
        c_feats.push(json!({
            "type": "Feature",
            "id": format!("c:{i}"),
            "properties": { "kind": "reserve-faunique", "name": format!("c {i}") },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[x, y], [x + 0.03, y], [x + 0.03, y + 0.03], [x, y + 0.03], [x, y]]]
            }
        }));
    }
    fs::write(&p_c, serde_json::to_vec(&json!({ "type": "FeatureCollection", "features": c_feats })).unwrap()).unwrap();

    // Place a giant bbox on layer_b covering layer_c's region so spatial pruning alone won't skip it.
    let p_d = tmp.path().join("layer_d.geojson");
    let d_fc = json!({
        "type": "FeatureCollection",
        "features": [{
            "type": "Feature",
            "id": "d:0",
            "properties": { "kind": "parc-regional", "name": "Wide D" },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-66.0, 48.0], [-63.0, 48.0], [-63.0, 51.0], [-66.0, 51.0], [-66.0, 48.0]]]
            }
        }]
    });
    fs::write(&p_d, serde_json::to_vec(&d_fc).unwrap()).unwrap();

    let out = tmp.path().join("out");
    let opts = PolygonBuildOptions {
        leaf_size: 4,
        branch_size: 2,
        ..Default::default()
    };
    build_polygons(
        &[
            PolygonInput { layer: "a".into(), path: p_a },
            PolygonInput { layer: "b".into(), path: p_b },
            PolygonInput { layer: "c".into(), path: p_c },
            PolygonInput { layer: "d".into(), path: p_d },
        ],
        &out,
        &opts,
    )
    .unwrap();

    let engine = open_engine(&out);
    let pruned = engine
        .call_blocking(
            "geoIntersects",
            json!({ "bbox": [-65.5, 49.0, -64.0, 50.0], "layers": ["d"] }),
        )
        .unwrap();
    let total_layer_pruned = pruned["stats"]["branchesPrunedByLayer"].as_u64().unwrap()
        + pruned["stats"]["leavesPrunedByLayer"].as_u64().unwrap();
    assert!(
        total_layer_pruned > 0,
        "expected layer bitmask pruning > 0, got stats: {}",
        pruned["stats"]
    );
    assert_eq!(pruned["features"][0]["id"], json!("d:0"));

    // Corrupt root pack byte and confirm SHA-256 verification rejects it before gunzip.
    let manifest: Value =
        serde_json::from_str(&fs::read_to_string(out.join("manifest.json")).unwrap()).unwrap();
    let pack_dir = manifest["geoPolygons"]["pack_dir"].as_str().unwrap();
    let root_pack = manifest["geoPolygons"]["root"]["pack"].as_str().unwrap();
    let pack_path = out.join(pack_dir).join(root_pack);
    let mut bytes = fs::read(&pack_path).unwrap();
    bytes[2] ^= 0xff;
    fs::write(&pack_path, bytes).unwrap();

    let corrupt_engine = open_engine(&out);
    let err = corrupt_engine
        .call_blocking("geoContains", json!({ "lat": 49.5, "lon": -64.5 }))
        .expect_err("expected checksum mismatch error");
    assert!(
        err.message().to_lowercase().contains("checksum"),
        "unexpected error: {}",
        err.message()
    );
}

#[test]
fn geojson_multipolygon_line_lod_and_sidecar_index() {
    let tmp = tempfile::tempdir().unwrap();

    // Build a dense polygon with > 64 vertices to trigger precomputed LOD.
    let mut ring = Vec::new();
    for i in 0..128 {
        let angle = (i as f64) * std::f64::consts::TAU / 128.0;
        ring.push(json!([-74.0 + 0.05 * angle.cos(), 46.0 + 0.05 * angle.sin()]));
    }
    ring.push(ring[0].clone());

    let geojson = json!({
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "dense:1",
                "properties": { "kind": "zec", "name": "Dense Circle" },
                "geometry": { "type": "Polygon", "coordinates": [ring] }
            },
            {
                "type": "Feature",
                "id": "trail:1",
                "properties": { "kind": "chemin-forestier-principal", "name": "Trail" },
                "geometry": {
                    "type": "MultiLineString",
                    "coordinates": [
                        [[-74.02, 46.0], [-74.0, 46.0], [-73.98, 46.0]],
                        [[-74.0, 45.98], [-74.0, 46.02]]
                    ]
                }
            }
        ]
    });
    let geo_path = tmp.path().join("sample.geojson");
    fs::write(&geo_path, serde_json::to_vec(&geojson).unwrap()).unwrap();

    // Also build a tiny text index WITH optional geoPolygons sidecar.
    let docs_path = tmp.path().join("docs.jsonl");
    fs::write(
        &docs_path,
        concat!(
            "{\"id\":\"1\",\"url\":\"/1\",\"title\":\"Mont Tremblant\",\"body\":\"Quebec park\"}\n",
            "{\"id\":\"2\",\"url\":\"/2\",\"title\":\"Zec Lavigne\",\"body\":\"Forest access\"}\n"
        ),
    )
    .unwrap();
    let cfg = Config {
        geo_polygons: Some(PolygonBuildConfig {
            inputs: vec![rangefind_build::polygons::PolygonInputConfig {
                layer: "sample".into(),
                path: geo_path,
            }],
            leaf_size: 4,
            branch_size: 4,
            scale: 100_000,
            lod_vertex_threshold: 64,
            lod_tolerance_degrees: 0.002,
        }),
        ..Default::default()
    };
    let out = tmp.path().join("combined");
    let manifest = build(&docs_path, &out, &cfg).expect("build combined text + polygon index");
    assert!(manifest.get("directory").is_some());
    assert!(manifest.get("geoPolygons").is_some());

    let engine = open_engine(&out);
    assert_eq!(engine.summary()["kind"], json!("single"));

    // Text search still works.
    let text_res = engine.call_blocking("search", json!({ "q": "tremblant" })).unwrap();
    assert_eq!(text_res["results"][0]["id"], json!("1"));

    // geoContains skips linear features and finds dense polygon.
    let contains = engine
        .call_blocking("geoContains", json!({ "lat": 46.0, "lon": -74.0 }))
        .unwrap();
    assert_eq!(contains["total"], json!(1));
    assert_eq!(contains["matches"][0]["id"], json!("dense:1"));
    assert_eq!(contains["matches"][0]["state"], json!("inside"));

    // geoIntersects returns both polygon & line; full fidelity vs LOD vertex counts differ.
    let full = engine
        .call_blocking(
            "geoIntersects",
            json!({ "bbox": [-74.1, 45.9, -73.9, 46.1], "toleranceDegrees": 0.0 }),
        )
        .unwrap();
    let lod = engine
        .call_blocking(
            "geoIntersects",
            json!({ "bbox": [-74.1, 45.9, -73.9, 46.1], "toleranceDegrees": 0.002 }),
        )
        .unwrap();
    assert_eq!(full["total"], json!(2));
    assert_eq!(lod["total"], json!(2));
    let full_verts = full["features"][0]["polygons"][0][0].as_array().unwrap().len();
    let lod_verts = lod["features"][0]["polygons"][0][0].as_array().unwrap().len();
    assert_eq!(full_verts, 128);
    assert!(
        lod_verts < full_verts,
        "expected LOD to simplify vertices: full={full_verts} lod={lod_verts}"
    );
}
