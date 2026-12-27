//! A miniature three-edge corridor encoded as a real on-disk route graph.
//! The middle road has a toll, a height restriction and an HGV prohibition.
use super::*;
use flate2::{write::GzEncoder, Compression};
use std::{fs, io::Write, path::PathBuf};

fn var(out: &mut Vec<u8>, mut x: u64) {
    while x >= 128 {
        out.push((x as u8) | 128);
        x >>= 7;
    }
    out.push(x as u8);
}
fn ints(out: &mut Vec<u8>, values: &[u64]) {
    for &v in values {
        var(out, v)
    }
}
fn zig(out: &mut Vec<u8>, x: i64) {
    var(out, ((x << 1) ^ (x >> 63)) as u64)
}
fn text(out: &mut Vec<u8>, s: &str) {
    var(out, s.len() as u64);
    out.extend(s.as_bytes())
}
fn zip(raw: &[u8]) -> Vec<u8> {
    let mut z = GzEncoder::new(Vec::new(), Compression::fast());
    z.write_all(raw).unwrap();
    z.finish().unwrap()
}
fn segment(pack: &mut Vec<u8>, raw: &[u8], meta: &mut Vec<u8>) {
    let member = zip(raw);
    ints(
        meta,
        &[0, pack.len() as u64, member.len() as u64, raw.len() as u64],
    );
    meta.extend(Sha256::digest(&member));
    pack.extend(member);
}
struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl Fixture {
    fn new() -> Self {
        Self::build(false)
    }
    fn build(compact: bool) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rf-local-route-{}-{now}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::create_dir(&path).unwrap();
        let mut cell = b"RFRC".to_vec();
        ints(&mut cell, &[if compact { 15 } else { 14 }, 0, 0, 4]);
        zig(&mut cell, 450000000);
        zig(&mut cell, -730000000);
        cell.extend([4, 1]);
        for n in 0..4u32 {
            cell.extend((n * 40_000).to_le_bytes());
        }
        cell.extend([0; 4]);
        var(&mut cell, 3);
        for i in 0..3 {
            let limited = u64::from(i == 1);
            ints(
                &mut cell,
                &[
                    1,
                    2,
                    400,
                    4440,
                    i,
                    0,
                    0,
                    50,
                    0,
                    0,
                    limited,
                    0,
                    limited,
                    0,
                    0,
                    18 * limited,
                    1,
                    4,
                    0,
                    if compact { 0 } else { i * 2 },
                ],
            );
        }
        var(&mut cell, 0);
        let mut geo = b"RFRP".to_vec();
        ints(&mut geo, &[1, 0, 3]);
        for i in 0..3 {
            var(&mut geo, 2);
            zig(&mut geo, if i == 0 { 450000000 } else { 40000 });
            zig(&mut geo, if i == 0 { -730000000 } else { 0 });
            zig(&mut geo, 40000);
            zig(&mut geo, 0);
        }
        let mut pack = vec![];
        let mut root = b"RFRT".to_vec();
        var(&mut root, 11);
        text(&mut root, "rfroutegraph-v1");
        text(&mut root, "source");
        ints(&mut root, &[4, 3, 0]);
        text(&mut root, "car");
        var(&mut root, 1);
        text(&mut root, "primary");
        ints(&mut root, &[0, 0, 1, 310, 0, 0, 0, 1, 250]);
        text(&mut root, "CAD");
        ints(&mut root, &[0, 0, 1]);
        text(&mut root, "base");
        ints(&mut root, &[0, 1, 1000]);
        var(&mut root, 1);
        text(&mut root, "0");
        text(&mut root, "");
        var(&mut root, 1);
        text(&mut root, "roads");
        ints(&mut root, &[1, 0, 4]);
        zig(&mut root, 450000000);
        var(&mut root, 120000);
        zig(&mut root, -730000000);
        ints(&mut root, &[0, 0]);
        if compact {
            cell.extend([0, 0, 0]); // three straight lines
            let mut ptr = Vec::new();
            segment(&mut pack, &cell, &mut ptr);
            root.extend_from_slice(&ptr);
            root.extend_from_slice(&ptr);
        } else {
            segment(&mut pack, &cell, &mut root);
            segment(&mut pack, &geo, &mut root);
        }
        ints(&mut root, &[0, 0]);
        segment(&mut pack, b"RFRO\x03\x01\x00\x00\x00", &mut root);
        text(&mut root, "names.gz");
        fs::write(
            path.join("manifest.json"),
            br#"{"format":"rfroutegraph-v1","root":"root.gz"}"#,
        )
        .unwrap();
        fs::write(path.join("root.gz"), zip(&root)).unwrap();
        fs::write(path.join("names.gz"), zip(br#"["First","Bridge","Last"]"#)).unwrap();
        fs::write(path.join("roads"), pack).unwrap();
        Self(path)
    }
    fn open(&self, engine: &mut Routing) -> Result<Value> {
        engine.call("init", &json!({"routeBase":self.0,"dataset":"  Quebec "}))
    }
}

fn request() -> Value {
    json!({"from":{"lat":45.002,"lon":-73},"to":{"lat":45.010,"lon":-73}})
}

#[test]
fn offline_route_directions_snap_mesh_and_cleanup() -> Result<()> {
    let f = Fixture::new();
    let mut engine = Routing::default();
    let info = f.open(&mut engine)?;
    assert_eq!(info["routing"], true, "{info}");
    assert_eq!(
        engine.epoch(),
        hex::encode(Sha256::digest(b"wayfind-dataset-v1:quebec"))
    );
    let files = engine.call("regionFiles", &json!({"baseUrl":f.0}))?;
    assert_eq!(
        files["files"],
        json!(["manifest.json", "root.gz", "names.gz", "roads"])
    );
    assert!(engine.segment(0, 0).is_none());
    let snap = engine.call("snap", &request()["from"])?;
    assert_eq!(snap["segment"], "0/0/0");
    assert_eq!(snap["ratio"], 0.5);
    assert_eq!(engine.segment(0, 0).unwrap()["lat"], 45.002);
    let (lat, lon) = engine.locate(0, 2, 4095)?;
    assert_eq!((lat, lon), (45.008, -73.));
    let mut args = request();
    let route = engine.call("route", &args)?;
    let p = &route["primary"];
    assert_eq!(p["seconds"], 80.);
    assert_eq!(p["distanceMeters"], 888.);
    assert_eq!(p["steps"][1]["name"], "Bridge");
    assert_eq!(p["steps"][1]["lanes"], json!([4]));
    assert_eq!(p["charges"]["cents"], 250);
    assert_eq!(p["geometry"][0], json!([45.002, -73.]));
    assert_eq!(p["_meshEdges"][1]["segment"], "0/1/0");
    // Simulate a long trip that triggered cache trimming. Local
    // traffic still applies without fetching road segments again.
    engine.current()?.cache.lock().unwrap().decoded_bytes = 17 << 20;
    engine.call("snap", &request()["from"])?;
    assert_eq!(engine.current()?.cache.lock().unwrap().requests, 0);
    assert!(engine.segment(0, 2).is_some());
    args["_live"] = json!({"0/1/0":10});
    let live = engine.call("route", &args)?;
    assert_eq!(live["live"]["applied"], 1);
    assert!(live["primary"]["adjustedSeconds"].as_f64().unwrap() > 80.);
    engine.call("useRouteBase", &json!({}))?;
    assert!(engine.call("snap", &request()["from"]).is_err());
    Ok(())
}

#[test]
fn one_way_and_restrictions_are_hard_limits() -> Result<()> {
    let f = Fixture::new();
    let mut engine = Routing::default();
    f.open(&mut engine)?;
    for restrictions in [
        json!({"avoid":{"tolls":true}}),
        json!({"vehicle":{"weightT":3.5}}),
        json!({"vehicle":{"heightM":3.11}}),
    ] {
        let mut args = request();
        args.as_object_mut()
            .unwrap()
            .extend(restrictions.as_object().unwrap().clone());
        assert!(engine.call("route", &args).is_err());
    }
    let mut args = request();
    args["vehicle"] = json!({"heightM":3.10});
    assert!(engine.call("route", &args).is_ok());
    args["to"]["lat"] = json!(45.003);
    let same = engine.call("route", &args)?;
    assert_eq!(same["primary"]["seconds"], 10.);
    assert_eq!(same["primary"]["distanceMeters"], 111.);
    args["to"]["lat"] = json!(45.001);
    assert!(engine.call("route", &args).is_err());
    Ok(())
}

#[test]
fn truncated_or_corrupt_graph_is_rejected() -> Result<()> {
    let f = Fixture::new();
    let mut engine = Routing::default();
    f.open(&mut engine)?;
    let pack = f.0.join("roads");
    let mut data = fs::read(&pack).unwrap();
    data[0] ^= 1;
    fs::write(pack, data).unwrap();
    let err = engine.call("snap", &request()["from"]).unwrap_err();
    assert!(err.contains("checksum"), "{err}");
    assert!(Root::read(b"RFRT\x0c\xff").is_err());
    Ok(())
}

#[test]
fn departure_windows_and_vehicle_exemptions() -> Result<()> {
    let f = Fixture::new();
    let mut engine = Routing::default();
    f.open(&mut engine)?;
    let graph = Arc::get_mut(engine.graph.as_mut().unwrap()).unwrap();
    graph.cell(0)?;
    {
        // One bridge subject to a weekday peak closure and a slower
        // afternoon speed limit on winter Mondays. Day bits in the
        // bucket start on Sunday, speed signs count from Monday.
        let mut cache = graph.cache.lock().unwrap();
        let cell = Arc::get_mut(&mut cache.cells.get_mut(&0).unwrap().0).unwrap();
        cell.edges[1].ban = 1;
        cell.edges[1].condition = 1;
    }
    graph.root.bans.push([2, 7 * 60, 9 * 60, 1, 12]);
    graph
        .root
        .conditions
        .push((25, [1, 15 * 60, 16 * 60, 11, 3]));
    graph.root.buckets.push(codec::Bucket {
        name: "peak".to_owned(),
        rules: vec![[2, 7, 9]],
        factors: vec![1250],
    });
    let top = &mut graph.root.overlays[0][0];
    top.push(top[0]);
    let mut args = request();
    args["departureTime"] = json!("2026-12-14T07:00");
    assert!(engine.call("route", &args).is_err());
    args["departureTime"] = json!("2026-12-14T09:00");
    args["vehicle"] = json!({"psv":true,"weightT":12});
    for (time, seconds) in [
        ("2026-12-14T15:00", 120.),
        ("2026-12-14T16:00", 80.),
        ("2026-12-15T15:00", 80.),
        ("2026-06-15T15:00", 80.),
    ] {
        args["departAt"] = json!(time);
        let route = engine.call("route", &args)?;
        assert_eq!(route["primary"]["seconds"], seconds, "{time}");
        assert_eq!(route["primary"]["bucket"], "base");
    }
    args["bucket"] = json!("nonexistent");
    assert!(engine.call("route", &args).is_err());
    Ok(())
}

#[test]
#[ignore = "reads the public Québec route graph via HTTP range requests"]
fn montreal_to_quebec_by_highway() -> Result<()> {
    let mut routing = Routing::default();
    let opened = routing.call(
        "init",
        &json!({"routeBase":"https://osm.rangefind.dev/routes/car/quebec/"}),
    )?;
    assert_eq!(opened["routing"], true, "{opened}");
    let args = json!({
        "from":{"lat":45.5019,"lon":-73.5674},
        "to":{"lat":46.8139,"lon":-71.208},
        "vehicle":{"heightM":3.6,"weightT":7},
        "avoid":{"tolls":true}
    });
    let response = routing.call("route", &args)?;
    let primary = &response["primary"];
    assert!((220_000.0..330_000.0).contains(&primary["distanceMeters"].as_f64().unwrap()));
    assert!(primary["steps"].as_array().unwrap().len() > 5);
    assert_ne!(primary["charges"]["toll"], true);
    Ok(())
}

#[test]
fn shared_members_expose_only_matching_streams() -> Result<()> {
    let mut data = b"RFRP".to_vec();
    ints(&mut data, &[2, 9]);
    for mask in 1..=7 {
        // One two-point line per mask. Reset the delta origin for each stream.
        ints(&mut data, &[6, 1, 2, 2 * mask, 0, 2, 0]);
    }
    for (profile, expected) in [
        ("car", vec![1, 3, 5, 7]),
        ("bike", vec![2, 3, 6, 7]),
        ("foot", vec![4, 5, 6, 7]),
    ] {
        let geom = Geometry::read(&data, 9, profile)?;
        for (i, lat) in expected.into_iter().enumerate() {
            let line = geom.oriented((i as u32) * 2 + 1)?;
            assert_eq!((line[0].0[0], line[1].0[0]), (lat + 1, lat));
        }
        assert!(geom.points(8).is_err());
    }
    assert!(Geometry::read(&data, 9, "unknown").is_err());
    assert!(Geometry::read(&data, 10, "bike").is_err());
    data.pop();
    assert!(Geometry::read(&data, 9, "car").is_err());
    Ok(())
}

#[test]
fn multi_profile_directory_requires_explicit_matching_mode() -> Result<()> {
    let f = Fixture::new();
    let manifest = json!({"format":"rfroute-multi-v1","profiles":{
        "car":{"root":"root.gz","profile":"car"},
        "bike":{"root":"root.gz","profile":"bike"}
    }});
    fs::write(f.0.join("manifest.json"), manifest.to_string()).unwrap();
    let mut routing = Routing::default();
    assert_eq!(f.open(&mut routing)?["routing"], false);
    let mut args = json!({"routeBase":f.0,"baseUrl":f.0,"routeProfile":"car","dataset":"Quebec"});
    assert_eq!(routing.call("init", &args)?["routing"], true);
    assert_eq!(routing.epoch(), "source");
    assert_eq!(routing.call("regionFiles", &args)?["profile"], "car");
    assert_eq!(
        routing.call("route", &request())?["primary"]["seconds"],
        80.
    );
    for profile in ["bike", "foot"] {
        args["routeProfile"] = json!(profile);
        assert_eq!(routing.call("useRouteBase", &args)?["routing"], false);
        assert!(routing.call("route", &request()).is_err());
        assert!(routing.call("regionFiles", &args).is_err());
    }
    Ok(())
}

#[test]
fn compact_single_read_survives_geometry_first_lookup_and_trim() -> Result<()> {
    let fixture = Fixture::build(true);
    let mut engine = Routing::default();
    fixture.open(&mut engine)?;
    assert_eq!(engine.locate(0, 2, 4095)?, (45.008, -73.));
    assert_eq!(engine.current()?.cache.lock().unwrap().requests, 1);
    let route = engine.call("route", &request())?;
    assert_eq!(route["primary"]["seconds"], 80.);
    engine.current()?.cache.lock().unwrap().decoded_bytes = 17 << 20;
    assert_eq!(engine.locate(0, 4, 4095)?, (45.012, -73.));
    assert_eq!(engine.current()?.cache.lock().unwrap().requests, 0);
    let mut limited = request();
    limited["avoid"] = json!({"tolls":true});
    assert!(engine.call("route", &limited).is_err());
    Ok(())
}

#[test]
fn predictive_shortcuts_preserve_negative_deltas_and_access() -> Result<()> {
    let data: &[u8] = &[
        82, 70, 82, 79, 4, 1, 0, 2, 0, 1, 3, 2, 2, 20, 7, 3, 1, 9, 0, 1, 0, 3, 1,
    ];
    let mut pred = Vec::new();
    let overlay = Overlay::read(data, false, 2, &mut pred)?;
    let e = overlay.row(0)[0];
    assert_eq!(
        (e.to, e.cost, e.clique, e.limit, e.flags),
        (1, 10, true, 3, 1)
    );
    assert_eq!(overlay.row(0)[1].cost, 5);
    assert_eq!(overlay.row(1)[0].cost, 8);
    assert_eq!(overlay.rev_row(1)[0].from, 0);
    assert!(Overlay::read(&data[..data.len() - 1], false, 2, &mut pred).is_err());
    let slice = Overlay::read(
        &[
            82, 70, 84, 83, 2, 1, 0, 2, 3, 8, 2, 2, 20, 7, 3, 1, 9, 0, 1, 1, 0, 3, 1,
        ],
        true,
        10,
        &mut pred,
    )?;
    assert_eq!(slice.row(9)[0].cost, 8);
    assert_eq!(slice.row(8)[1].to, 8);
    Ok(())
}

#[test]
fn live_blend_supports_faster_confidence_decay_closure_and_cold_prefetch() -> Result<()> {
    let f = Fixture::new();
    let mut engine = Routing::default();
    f.open(&mut engine)?;
    let mut args = request();
    args["_live"] = json!({"0/1/0": {"factor": 0.5, "confidence": 1.0}});
    let fast = engine.call("route", &args)?;
    assert_eq!(fast["primary"]["adjustedSeconds"], 60.);
    assert_eq!(fast["live"]["applied"], 1);
    args["_live"] = json!({"0/1/0": {"factor": 2.0, "confidence": 0.5}});
    let blended = engine.call("route", &args)?;
    assert_eq!(blended["primary"]["adjustedSeconds"], 100.);
    args["_live"] = json!({"0/1/0": {"factor": 99.0, "confidence": 1.0}});
    assert_eq!(engine.call("route", &args)?["primary"]["adjustedSeconds"], 440.);
    args["_live"] = json!({"0/1/0": {"factor": 0.05, "confidence": 1.0}});
    assert_eq!(engine.call("route", &args)?["primary"]["adjustedSeconds"], 50.);
    let old_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
        - 600_000.0;
    args["_live"] = json!({"0/1/0": {"factor": 5.0, "confidence": 1.0, "observedAt": old_ms}});
    let stale = engine.call("route", &args)?;
    let stale_s = stale["primary"]["adjustedSeconds"]
        .as_f64()
        .unwrap_or_else(|| stale["primary"]["seconds"].as_f64().unwrap());
    assert!(stale_s < 80.5, "expected decay back to ~80s, got {stale_s}");
    args["_live"] = json!({"0/1/0": {"closed": true}});
    assert!(engine.call("route", &args).is_err());
    args["_live"] = json!({"0/1/0": {"factor": 1.0, "penaltySeconds": 15}});
    assert_eq!(engine.call("route", &args)?["primary"]["adjustedSeconds"], 95.);
    Ok(())
}
