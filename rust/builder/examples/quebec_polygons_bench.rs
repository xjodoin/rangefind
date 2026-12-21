use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Instant;

use rangefind::engine::{Engine, EngineOptions};
use rangefind::transport::FileTransport;
use rangefind_build::{build_polygons, PolygonBuildOptions, PolygonInput};
use serde_json::{json, Value};

const DATA_DIR: &str = "/Users/xjodoin/git/CarnetForet/Data/Territoires";
const OUT_DIR: &str = "/tmp/rangefind-qc-bench-rs";

fn pct(samples: &[f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let idx = ((samples.len() - 1) as f64 * p).round() as usize;
    samples[idx]
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                total += dir_size(&p);
            } else if let Ok(m) = p.metadata() {
                total += m.len();
            }
        }
    }
    total
}

fn has_match(res: &Value, expected_id: &str, expected_state: &str) -> bool {
    res["matches"].as_array().is_some_and(|arr| {
        arr.iter()
            .any(|m| m["id"] == expected_id && m["state"] == expected_state)
    })
}

fn main() {
    let datasets = [
        ("territoires", "territoires-trq.json"),
        ("tenure", "tenure-stf.json"),
        ("chemins", "chemins-rqtt.json"),
        ("bathymetrie", "bathymetrie-trefle.json"),
        ("districts", "districts-migrateurs.json"),
    ];

    let mut raw_json_bytes = 0u64;
    let mut inputs = Vec::new();
    for (layer, file) in datasets {
        let p = PathBuf::from(DATA_DIR).join(file);
        let size = fs::metadata(&p)
            .unwrap_or_else(|e| panic!("missing {}: {e}", p.display()))
            .len();
        raw_json_bytes += size;
        inputs.push(PolygonInput {
            layer: layer.into(),
            path: p,
        });
    }

    let out = Path::new(OUT_DIR);
    if out.exists() {
        fs::remove_dir_all(out).expect("clean previous bench output");
    }

    let build_start = Instant::now();
    let manifest = build_polygons(&inputs, out, &PolygonBuildOptions::default())
        .expect("build Quebec polygon index");
    let build_ms = build_start.elapsed().as_secs_f64() * 1000.0;

    let gp = &manifest["geoPolygons"];
    let total_pack_dir_bytes = dir_size(out);
    let binary_raw_bytes = gp["raw_bytes"].as_u64().unwrap();
    let binary_pack_bytes = gp["pack_bytes"].as_u64().unwrap();
    println!("=== Quebec 5-Dataset Polygon Build ===");
    println!("Output:            {OUT_DIR}");
    println!("Features:          {}", gp["feature_count"]);
    println!(
        "Tree:              depth={}, leaves={}, branches={}, packs={}",
        gp["depth"], gp["leaf_count"], gp["branch_count"], gp["packs"]
    );
    println!("Build time:        {build_ms:.2} ms");
    println!(
        "Raw JSON size:     {raw_json_bytes} bytes ({:.2} MB)",
        raw_json_bytes as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Raw binary size:   {binary_raw_bytes} bytes ({:.2} MB)",
        binary_raw_bytes as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Pack (.gz) size:   {binary_pack_bytes} bytes ({:.2} MB, {:.1}% of raw JSON)",
        binary_pack_bytes as f64 / (1024.0 * 1024.0),
        (binary_pack_bytes as f64 / raw_json_bytes as f64) * 100.0
    );
    println!(
        "Total dir size:    {total_pack_dir_bytes} bytes ({:.2} MB)",
        total_pack_dir_bytes as f64 / (1024.0 * 1024.0)
    );

    let url = format!("file://{OUT_DIR}/");

    // 1. Validation lookups (cold engine each? No, validate on cold then measure each).
    println!("\n=== Real Quebec Lookups ===");
    let engine = Engine::open_blocking(Rc::new(FileTransport::new()), &url, EngineOptions::default())
        .expect("open Quebec polygon engine");

    let checks = [
        (
            "St-Michel-des-Saints",
            json!({ "lat": 46.595602, "lon": -73.92 }),
            vec![("district-migrateurs:f", "inside")],
            false,
        ),
        (
            "Mont-Tremblant",
            json!({ "lat": 46.45, "lon": -74.35 }),
            vec![
                ("parc-national-quebec:parc-national-du-mont-tremblant", "inside"),
                ("district-migrateurs:f", "inside"),
            ],
            false,
        ),
        (
            "Gaspe",
            json!({ "lat": 48.8316, "lon": -64.4840 }),
            vec![("district-migrateurs:e", "inside")],
            false,
        ),
        (
            "Anticosti",
            json!({ "lat": 49.82, "lon": -64.35 }),
            vec![("district-migrateurs:b", "inside")],
            false,
        ),
        (
            "Lanaudiere STF",
            json!({ "lat": 46.05, "lon": -73.45 }),
            vec![("propriete-privee-petite:73462730185016", "inside")],
            false,
        ),
        (
            "Montreal (territoires)",
            json!({ "lat": 45.50, "lon": -73.57, "layers": ["territoires"] }),
            vec![],
            true,
        ),
    ];

    for (label, params, expected, expect_empty) in &checks {
        let res = engine
            .call_blocking("geoContains", params.clone())
            .unwrap_or_else(|e| panic!("{label} failed: {e}"));
        let summary: Vec<String> = res["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| format!("{}:{}", m["id"].as_str().unwrap(), m["state"].as_str().unwrap()))
            .collect();
        println!("  {label:<24} -> total={}, matches={summary:?}", res["total"]);
        if *expect_empty {
            assert_eq!(res["total"], json!(0), "expected 0 matches for {label}");
        } else {
            for (id, state) in expected {
                assert!(
                    has_match(&res, id, state),
                    "missing expected match ({id}, {state}) for {label}; got: {res}"
                );
            }
        }
    }

    // 2. Cold & Warm Benchmarks.
    let bench_cases = [
        (
            "geoContains Mont-Tremblant",
            "geoContains",
            json!({ "lat": 46.45, "lon": -74.35 }),
        ),
        (
            "geoContains St-Michel-des-Saints",
            "geoContains",
            json!({ "lat": 46.595602, "lon": -73.92 }),
        ),
        (
            "geoContains Lanaudiere STF",
            "geoContains",
            json!({ "lat": 46.05, "lon": -73.45 }),
        ),
        (
            "geoIntersects Tremblant FULL",
            "geoIntersects",
            json!({ "bbox": [-74.7, 46.2, -74.2, 46.6], "layers": ["territoires", "chemins"], "toleranceDegrees": 0.0 }),
        ),
        (
            "geoIntersects Tremblant LOD",
            "geoIntersects",
            json!({ "bbox": [-74.7, 46.2, -74.2, 46.6], "layers": ["territoires", "chemins"], "toleranceDegrees": 0.002 }),
        ),
        (
            "geoIntersects Quebec-wide LOD",
            "geoIntersects",
            json!({ "bbox": [-75.5, 45.5, -72.5, 47.5], "layers": ["districts", "territoires"], "toleranceDegrees": 0.005 }),
        ),
    ];

    println!("\n=== Cold & Warm Latency Benchmarks (50 warm runs each) ===");
    for (name, method, params) in bench_cases {
        // Cold run (fresh engine + transport).
        let cold_transport = Rc::new(FileTransport::new());
        let cold_engine = Engine::open_blocking(cold_transport.clone(), &url, EngineOptions::default())
            .expect("open cold engine");
        let t0 = Instant::now();
        let cold_res = cold_engine
            .call_blocking(method, params.clone())
            .expect("cold call");
        let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let cold_stats = cold_engine.transfer_stats();
        let reqs = cold_stats["geoPolygons"]["requests"].as_u64().unwrap_or(0);
        let bytes = cold_stats["geoPolygons"]["bytes"].as_u64().unwrap_or(0);
        let count = cold_res["total"].as_u64().unwrap_or(0);

        // Warm runs on same engine.
        let mut samples_us = Vec::with_capacity(50);
        for _ in 0..50 {
            let tw = Instant::now();
            let _ = cold_engine.call_blocking(method, params.clone()).unwrap();
            samples_us.push(tw.elapsed().as_secs_f64() * 1_000_000.0);
        }
        samples_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let p50_us = pct(&samples_us, 0.50);
        let p95_us = pct(&samples_us, 0.95);
        println!(
            "  {name:<32} hits={count:<4} cold={cold_ms:>6.2}ms ({reqs} reads, {bytes:>7} B)  warm p50={p50_us:>8.1}µs ({:>5.2}ms)  p95={p95_us:>8.1}µs ({:>5.2}ms)",
            p50_us / 1000.0,
            p95_us / 1000.0
        );
    }
}
