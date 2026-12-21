use std::fs;
use std::path::Path;
use std::rc::Rc;

use rangefind::engine::{Engine, EngineOptions};
use rangefind::transport::FileTransport;
use rangefind_build::{
    build, build_polygons, Config, PolygonBuildConfig, PolygonBuildOptions, PolygonInput,
};
use serde_json::{json, Value};

const FICTIF_CARNET_JSON: &str = r#"{"version":1,"purpose":"carnet-territoires","edition":"FICTIF 2000-01","preparedAt":"2000-01-01","source":"Jeu synthétique de parité — aucun territoire réel","license":"Jeu de test du dépôt","attribution":"Carnet de forêt, données fictives","notice":"Données fictives pour les tests.","coordinateScale":100000,"toleranceDegrees":0.0003,"territories":[{"id":"pourvoirie-droits-exclusifs:F-002","kind":"pourvoirie-droits-exclusifs","name":"Pourvoirie fictive du Lac Inventé","rights":"Chasse et pêche","bbox":[-7002000,5008000,-6992000,5018000],"polygons":[[[-7002000,5008000,10000,0,0,10000,-10000,0]]]},{"id":"zec:F-001","kind":"zec","name":"Zec fictive des Épinettes","rights":"Chasse et pêche","bbox":[-7010000,5000000,-7000000,5010000],"polygons":[[[-7010000,5000000,10000,0,0,10000,-10000,0],[-7006000,5004000,2000,0,0,2000,-2000,0]]]},{"id":"parc-national-quebec:parc-fictif-des-deux-iles","kind":"parc-national-quebec","name":"Parc fictif des Deux-Îles","rights":"","bbox":[-6980000,5000000,-6965000,5005000],"polygons":[[[-6980000,5000000,5000,0,0,5000,-5000,0]],[[-6970000,5000000,5000,0,0,5000,-5000,0]]]},{"id":"reserve-faunique:F-004","kind":"reserve-faunique","name":"Réserve fictive du Coude","rights":"Chasse, pêche et piégeage","bbox":[-6950000,5000000,-6940000,5010000],"polygons":[[[-6950000,5000000,10000,0,0,3000,-7000,0,0,7000,-3000,0]]]},{"id":"chemin-forestier-principal:F-006","kind":"chemin-forestier-principal","name":"","rights":"","bbox":[-7012000,4998000,-7002000,5003000],"lines":[[-7012000,5002000,4000,0,6000,1000],[-7008000,5002000,0,-4000]]},{"id":"lot-mixte:F-005","kind":"lot-mixte","name":"","rights":"","bbox":[-6920000,5000000,-6915000,5005000],"polygons":[[[-6920000,5000000,5000,0,0,5000,-5000,0]]]}]}"#;

const FICTIF_CASES_JSON: &str = r#"{
  "lookups": [
    {"name":"Au cœur de la zec","latitude":50.02,"longitude":-70.08,"expected":[{"id":"zec:F-001","state":"inside","title":"Zec · Zec fictive des Épinettes"}]},
    {"name":"Dans le trou de la zec : hors territoire","latitude":50.05,"longitude":-70.05,"expected":[]},
    {"name":"Chevauchement zec et pourvoirie : zec d'abord","latitude":50.09,"longitude":-70.01,"expected":[{"id":"zec:F-001","state":"inside","title":"Zec · Zec fictive des Épinettes"},{"id":"pourvoirie-droits-exclusifs:F-002","state":"inside","title":"Pourvoirie à droits exclusifs · Pourvoirie fictive du Lac Inventé"}]},
    {"name":"À 20 m à l'ouest de la zec, dehors : près de la limite","latitude":50.03,"longitude":-70.1002797,"expected":[{"id":"zec:F-001","state":"near","title":"Près de la limite · Zec · Zec fictive des Épinettes"}]},
    {"name":"À 20 m au nord de la limite sud, dedans : près de la limite","latitude":50.0001797,"longitude":-70.07,"expected":[{"id":"zec:F-001","state":"near","title":"Près de la limite · Zec · Zec fictive des Épinettes"}]},
    {"name":"À 120 m à l'ouest de la zec : rien","latitude":50.03,"longitude":-70.1016781,"expected":[]},
    {"name":"À 20 m du bord du trou, dans le trou : près de la limite","latitude":50.05,"longitude":-70.0597203,"expected":[{"id":"zec:F-001","state":"near","title":"Près de la limite · Zec · Zec fictive des Épinettes"}]},
    {"name":"Entre les deux îles du parc : rien","latitude":50.02,"longitude":-69.725,"expected":[]},
    {"name":"Dans la deuxième île du parc","latitude":50.02,"longitude":-69.68,"expected":[{"id":"parc-national-quebec:parc-fictif-des-deux-iles","state":"inside","title":"Parc national du Québec · Parc fictif des Deux-Îles"}]},
    {"name":"Dans le creux de la réserve en coude : rien","latitude":50.07,"longitude":-69.43,"expected":[]},
    {"name":"Dans la branche nord de la réserve en coude","latitude":50.07,"longitude":-69.485,"expected":[{"id":"reserve-faunique:F-004","state":"inside","title":"Réserve faunique · Réserve fictive du Coude"}]},
    {"name":"Très loin de tout territoire","latitude":46.0,"longitude":-73.0,"expected":[]},
    {"name":"Sur le chemin fictif, dans la zec : la zec seulement","latitude":50.02,"longitude":-70.08,"expected":[{"id":"zec:F-001","state":"inside","title":"Zec · Zec fictive des Épinettes"}]},
    {"name":"Dans le lot mixte sans nom : le libellé seul","latitude":50.02,"longitude":-69.18,"expected":[{"id":"lot-mixte:F-005","state":"inside","title":"Lot mixte (limite privée et publique indéterminée)"}]},
    {"name":"À 20 m à l'est du lot mixte : près de la limite, libellé seul","latitude":50.02,"longitude":-69.1497203,"expected":[{"id":"lot-mixte:F-005","state":"near","title":"Près de la limite · Lot mixte (limite privée et publique indéterminée)"}]}
  ],
  "visible": [
    {"name":"Fenêtre couvrant la zec et la pourvoirie","bounds":{"west":-70.2,"south":49.95,"east":-69.9,"north":50.2},"expectedIds":["zec:F-001","pourvoirie-droits-exclusifs:F-002","chemin-forestier-principal:F-006"]},
    {"name":"Fenêtre sur le lot mixte seulement","bounds":{"west":-69.19,"south":50.01,"east":-69.16,"north":50.02},"expectedIds":["lot-mixte:F-005"]},
    {"name":"Fenêtre touchant seulement le bout sud du chemin","bounds":{"west":-70.09,"south":49.975,"east":-70.07,"north":49.99},"expectedIds":["chemin-forestier-principal:F-006"]},
    {"name":"Fenêtre sur la deuxième île seulement","bounds":{"west":-69.69,"south":50.01,"east":-69.66,"north":50.02},"expectedIds":["parc-national-quebec:parc-fictif-des-deux-iles"]},
    {"name":"Fenêtre sans territoire","bounds":{"west":-73.1,"south":45.9,"east":-72.9,"north":46.1},"expectedIds":[]}
  ]
}"#;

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
    let tmp = tempfile::tempdir().unwrap();
    let fictif = tmp.path().join("fictif.json");
    fs::write(&fictif, FICTIF_CARNET_JSON).unwrap();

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

    let cases: Value = serde_json::from_str(FICTIF_CASES_JSON).unwrap();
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
