use super::*;
const EPOCH: &str = "0707070707070707070707070707070707070707070707070707070707070707";
fn snap() -> Value {
    json!({"segment":"144/11/1","meters":123,"geometry":[[45.,-72.],[45.001,-72.]],"freeflowKmh":90.,
        "roadClass":"primary","distMeters":3.0,"ratio":0.5,"bearingDeg":30.,"cellX":6500,"cellY":5200})
}
fn fix() -> Value {
    json!({"action":"location","snap":snap(),"speedMps":18.,"courseDeg":30.,"batteryLevel":0.8,
        "forwarderAvailable":true,"contributeTraffic":true})
}

#[test]
fn reference_wire_format_and_time_bounds() {
    let epoch = [7; 8];
    let speed="504d423101504d4331070707070707070790011780c2d72f04077b5a050505050505050505050505050505050300";
    let event =
        "504d49310707070707070707900117801080c2d72f0301880e050505050505050505050505050505050300";
    for bytes in [speed, event] {
        let mut data = hex::decode(bytes).unwrap();
        for i in 0..data.len() {
            assert!(read(&data[..i], &epoch, 1500000000).is_none())
        }
        let record = read(&data, &epoch, 1500000000).unwrap().pop().unwrap();
        assert_eq!(record.encode(&epoch), data);
        assert_eq!(record.key, (144, 23));
        assert!(read(&data, &[8; 8], 1500000000).is_none());
        assert!(read(&data, &epoch, 1500000046).is_none());
        assert!(read(&data, &epoch, 1499999984).is_none());
        let proof = data.len() - 2;
        data[proof] = 0;
        assert!(read(&data, &epoch, 1500000000).is_none());
    }
    assert_eq!(
        topic(&epoch, (6500, 5200), 5000000),
        "/rangefind/pulsemesh/1/0707070707070707/101/81/5000000/8"
    );
}
#[test]
fn demo_on_route_is_local_and_cleared_when_disabled() {
    let mut t = Traffic::default();
    t.follow(&json!({"_meshEdges":[snap()]}));
    t.call(&json!({"action":"simulate","enabled":true}), EPOCH, true)
        .unwrap();
    let segments = t.call(&json!({"action":"traffic"}), EPOCH, true).unwrap();
    assert_eq!(segments["segments"][0]["reports"], 3);
    assert!(t.live()["144/11/1"].as_f64().unwrap() < 90.);
    assert!(t.drain().is_empty() && t.forwards().is_empty());
    t.call(&json!({"action":"simulate","enabled":false}), EPOCH, true)
        .unwrap();
    assert_eq!(t.live(), json!({}));
}

#[test]
fn consent_fresh_fix_and_rate_required_for_public_incidents() {
    let mut t = Traffic::default();
    let mut report = json!({"action":"report","type":1,"acknowledgedPublic":true});
    assert_eq!(
        t.call(&report, EPOCH, false).unwrap()["lastAction"]["reason"],
        "no-position"
    );
    assert_eq!(
        t.call(&fix(), EPOCH, false).unwrap()["lastReason"],
        "contribution disabled"
    );
    report["acknowledgedPublic"] = json!(false);
    assert_eq!(
        t.call(&report, EPOCH, false).unwrap()["lastAction"]["reason"],
        "disclosure-not-acknowledged"
    );
    assert!(t.drain().is_empty());
    report["acknowledgedPublic"] = json!(true);
    assert_eq!(
        t.call(&report, EPOCH, false).unwrap()["lastAction"]["emitted"],
        true
    );
    assert_eq!(
        t.call(&report, EPOCH, false).unwrap()["lastAction"]["reason"],
        "rate"
    );
    let (topic, data) = t.drain().pop().unwrap();
    assert!(t.topics().contains(&topic) && data.starts_with(b"PMI1"));
    let incidents = t
        .call(&json!({"action":"incidents"}), EPOCH, false)
        .unwrap();
    assert_eq!(incidents["incidents"][0]["tier"], "hint");
    assert_eq!(t.live(), json!({}));
}

fn add(t: &mut Traffic, peer: &str, bin: u8) {
    let road = Road::from(&snap()).unwrap();
    let s = Sample::new(
        road.key,
        now(),
        Detail::Speed {
            speed: bin,
            quality: 7,
            meters: 123,
        },
    );
    t.store(s, road, peer.to_owned(), false);
}
#[test]
fn distinct_peers_required_and_own_speed_is_only_forwarded() {
    let mut t = Traffic::default();
    t.call(&json!({"action":"contribute","enabled":true}), EPOCH, false)
        .unwrap();
    for _ in 0..10 {
        add(&mut t, "a", 5)
    }
    assert_eq!(t.live(), json!({}));
    for name in ["b", "c", "d", "e", "f"] {
        add(&mut t, name, 4)
    }
    assert_eq!(t.live()["144/11/1"], 22.5);
    for (field, value, reason) in [
        ("contributeTraffic", json!(false), "reticent:place:stop"),
        ("batteryLevel", json!(0.1), "battery"),
        (
            "forwarderAvailable",
            json!(false),
            "reticent:forward:no-pool",
        ),
    ] {
        let mut args = fix();
        args[field] = value;
        assert_eq!(t.call(&args, EPOCH, false).unwrap()["lastReason"], reason);
        assert!(t.forwards().is_empty() && t.drain().is_empty());
    }
    assert_eq!(t.call(&fix(), EPOCH, false).unwrap()["emitted"], 1);
    assert!(t.drain().is_empty());
    let wrapped = t.forwards().pop().unwrap();
    let (delay, inner) = unwrap_forward(&wrapped, &[7; 8]).unwrap();
    assert!(delay <= 10000);
    assert_eq!(read(inner, &[7; 8], now()).unwrap().len(), 1);
    t.call(&json!({"action":"tick"}), &"02".repeat(32), false)
        .unwrap();
    assert!(t.topics().is_empty());
    assert_eq!(t.live(), json!({}));
}

#[test]
fn reference_digest_and_snapshot_frames_hide_private_samples() {
    let mut t = Traffic {
        epoch: Some([7; 8]),
        ..Default::default()
    };
    let now = 1500000000;
    let digest = hex::decode("504d473107070707070707076551000000000000000000").unwrap();
    let agree = hex::decode("504d4e310707070707070707").unwrap();
    let cells=hex::decode("504d5131070707070707070708e432d028e532d028e632d028e732d028e832d028e932d028ea32d028eb32d028").unwrap();
    let snapshot=hex::decode("504d5331070707070707070708e432d02801504d4331070707070707070790011780c2d72f04077b5a05050505050505050505050505050505030000e532d0280000e632d0280000e732d0280000e832d0280000e932d0280000ea32d0280000eb32d0280000").unwrap();
    let diff =
        hex::decode("504d44310707070707070707655180c2d72f01241001000505050505050505").unwrap();
    let road = Road::from(&snap()).unwrap();
    let mut s = Sample::new(
        road.key,
        now,
        Detail::Speed {
            speed: 4,
            quality: 7,
            meters: 123,
        },
    );
    s.id = [1; 16];
    t.store(s.clone(), road.clone(), "self".into(), false);
    s.id = [2; 16];
    t.store(s.clone(), road.clone(), "relay".into(), true);
    assert_eq!(t.respond_at(&digest, now).unwrap(), agree);
    s.id = [5; 16];
    t.store(s, road, "remote".into(), false);
    assert_eq!(t.respond_at(&digest, now).unwrap(), diff);
    assert_eq!(t.respond_at(&cells, now).unwrap(), snapshot);
    for n in 0..cells.len() {
        assert!(t.respond_at(&cells[..n], now).is_none());
    }
}

#[test]
fn sync_pads_route_requests_and_only_merges_verified_requested_cells() {
    let mut src = Traffic {
        epoch: Some([7; 8]),
        ..Default::default()
    };
    let mut dest = Traffic {
        epoch: Some([7; 8]),
        ..Default::default()
    };
    let graph = SegmentView::default();
    add(&mut src, "remote", 4);
    dest.follow(&json!({"_meshEdges":[snap()]}));
    let requests = dest.sync_requests();
    assert!(dest.sync_requests().is_empty());
    let cells = requests.iter().find(|v| v.starts_with(b"PMQ1")).unwrap();
    let mut data = &cells[12..];
    assert_eq!(var(&mut data), Some(8));
    let mut wanted = BTreeSet::new();
    while !data.is_empty() {
        wanted.insert((var(&mut data).unwrap(), var(&mut data).unwrap()));
    }
    assert_eq!(wanted.len(), 8);
    assert!(wanted.contains(&(6500, 5200)));
    let reply = src.sync_respond(cells).unwrap();
    let mut invalid = reply.clone();
    invalid[10] ^= 1;
    dest.sync_response("peer", &invalid, &graph);
    dest.sync_response("peer", &reply[..reply.len() - 1], &graph);
    assert_eq!(dest.status()["records"], 0);
    dest.sync_response("peer", &reply, &graph);
    assert_eq!(dest.status()["records"], 1);
    assert_eq!(dest.status()["gossip"]["snapshotsMerged"], 1);
    dest.sync_response("peer", &reply, &graph);
    assert_eq!(dest.status()["gossip"]["snapshotsMerged"], 1);
    let digest = requests.iter().find(|v| v.starts_with(b"PMG1")).unwrap();
    dest.sync_response("peer", &src.sync_respond(digest).unwrap(), &graph);
    assert_eq!(dest.status()["records"], 1);
}
#[test]
fn feedback_is_bounded_and_does_not_depend_on_ui_polling() {
    let mut t = Traffic::default();
    add(&mut t, "a", 2);
    add(&mut t, "b", 2);
    add(&mut t, "c", 7);
    for _ in 0..100 {
        t.feedback(now());
    }
    assert_eq!(t.trust.get("a"), 1025);
    assert_eq!(t.trust.get("c"), 900);
    for _ in 0..100 {
        t.penalize("c", now());
    }
    assert_eq!(t.trust.get("c"), 250);
    t.feedback(now() + 600);
    assert!(t.trust.get("c") > 250);
}
