use super::*;
use ed25519_dalek::Signer;
const EPOCH: &str = "0707070707070707070707070707070707070707070707070707070707070707";

fn client(engine: &mut Threads, action: Value) -> Value {
    engine.call(&action, EPOCH).unwrap()
}

fn pair(fine: bool) -> (Threads, Threads) {
    let mut publisher = Threads::default();
    let mut follower = Threads::default();
    let share = client(
        &mut publisher,
        json!({"action":"shareDrive","travelMode":"bike","fine":fine,
        "stops":[{"lat":45.0,"lon":-73.0}]}),
    );
    client(
        &mut follower,
        json!({"action":"followDrive","link":share["thread"]["url"]}),
    );
    (publisher, follower)
}

fn fix() -> Value {
    json!({"action":"location","lat":44.0,"lon":-73.0,"speedMps":8.0,
    "snap":{"segment":"8/7/1","ratio":0.5}})
}

#[test]
fn aggregate_updates_reject_tampering_and_replay() {
    let (mut p, mut f) = pair(true);
    assert_eq!(client(&mut p, fix())["contributeTraffic"], true);
    let (topic, data) = p.drain().pop().unwrap();
    assert!(f.topics().contains(&topic));
    for i in 0..data.len() {
        assert!(f.receive(&topic, &data[..i]).is_err())
    }
    let mut forged = data.clone();
    forged[50] ^= 1;
    assert!(f.receive(&topic, &forged).is_err());
    assert!(f.receive("wrong-topic", &data).is_err());
    f.receive(&topic, &data).unwrap();
    assert!(f.receive(&topic, &data).is_err());
    assert_eq!(f.followed_position(), Some((8, 15, 2048)));
    let eta = client(
        &mut f,
        json!({"action":"followedEta","_route":{"seconds":60,"profile":"car"}}),
    );
    assert_eq!(eta["eta"]["travelModeMismatch"], true);
    let observed = client(
        &mut f,
        json!({"action":"followed","_position":{"lat":44.0,"lon":-73.0}}),
    );
    assert_eq!(observed["following"]["lat"], 44.);
    let mut fix = fix();
    fix["lat"] = json!(45.0);
    fix["speedMps"] = json!(0.);
    assert_eq!(client(&mut p, fix)["contributeTraffic"], false);
    assert_eq!(client(&mut p, self::fix())["contributeTraffic"], false);
    client(
        &mut p,
        json!({"action":"endDrive","canceled":true,"note":"😃".repeat(50)}),
    );
    for (topic, data) in p.drain() {
        f.receive(&topic, &data).unwrap()
    }
    assert_eq!(f.status()["following"]["state"], 5);
}

#[test]
fn coarse_refuses_proofs_atomically_and_handoff_sends_no_goodbye() {
    let (mut p, mut f) = pair(false);
    client(&mut p, fix());
    for (topic, data) in p.drain() {
        f.receive(&topic, &data).unwrap()
    }
    assert_eq!(f.followed_position(), None);
    let result = client(
        &mut p,
        json!({"action":"markStop","index":1,"outcome":1,"photoBase64":"YmVlcA=="}),
    );
    assert_eq!(result["lastAction"]["reason"], "photo-coarse");
    assert_eq!(result["thread"]["outcomes"], json!([0]));
    client(&mut p, json!({"action":"endDrive","silent":true}));
    assert!(p.drain().is_empty());
}

#[test]
fn signed_catchup_and_encrypted_proof() {
    let (mut p, mut f) = pair(true);
    client(&mut p, fix());
    let mark = client(
        &mut p,
        json!({"action":"markStop","index":1,"outcome":3,"reason":2,"photoBase64":"YmVlcA=="}),
    );
    assert_eq!(mark["lastAction"]["emitted"], true);
    let req = f.requests().pop().unwrap();
    assert!(f.requests().is_empty());
    let reply = p.respond(&req).unwrap();
    for i in 0..reply.len() {
        f.response(&reply[..i]);
    }
    assert_eq!(f.status()["following"]["live"], false);
    f.response(&reply);
    let status = f.status();
    assert_eq!(status["following"]["outcomes"], json!([3]));
    let eta = client(&mut f, json!({"action":"followedEta"}));
    assert_eq!(eta["eta"]["reasonCode"], 2);
    assert!(eta["eta"]["secondsFromNow"].is_null());
    let head = hex::decode(status["following"]["photoChain"].as_str().unwrap()).unwrap();
    let list = p.respond(&[b"PMTL".as_slice(), &head].concat()).unwrap();
    assert_eq!(&list[..6], b"PMTA\x01\x01");
    let hash = &list[6..];
    let blob = p.respond(&[b"PMTF".as_slice(), hash].concat()).unwrap();
    assert_eq!(&blob[..5], b"PMTB\x20");
    assert_eq!(hash, &Sha256::digest(&blob[5..])[..]);
    assert!(!blob.windows(4).any(|s| s == b"beep"));
    assert_eq!(
        head,
        &Sha256::digest([b"pulsemesh/photo-chain/1".as_slice(), &[0; 32], &[1], hash].concat())[..]
    );
}

#[test]
fn delegated_ticket_verifies_and_releases_out_of_order_update() {
    let root = SigningKey::from_bytes(&[8; 32]);
    let day = SigningKey::from_bytes(&[9; 32]);
    let now = now() as u32;
    let plan = b"plan bytes";
    let digest = Sha256::new()
        .chain_update(b"pulsemesh/plan/1")
        .chain_update(plan)
        .finalize();
    let mut cert = b"PMTC\x01".to_vec();
    cert.extend(root.verifying_key().as_bytes());
    cert.extend(day.verifying_key().as_bytes());
    cert.extend(123u32.to_be_bytes());
    cert.extend(20261214u32.to_be_bytes());
    cert.extend(&digest[..8]);
    cert.extend((now - 1).to_be_bytes());
    cert.extend((now + 1000).to_be_bytes());
    cert.extend(root.sign(&cert).to_bytes());
    let mut link = vec![1, 1];
    link.extend_from_slice(&*capability(root.as_bytes()));
    link.extend(root.verifying_key().as_bytes());
    link.extend([7; 8]);
    link.extend((now + 1000).to_be_bytes());
    let ticket = json!({"action":"acceptJob","job":{"ok":true,"mode":2,"notAfter":now+1000,"jobIdHex":"1122","stops":[]},
    "ticket":"sealed","_private":{"seed":B64.encode(day.as_bytes()),"certificate":B64.encode(&cert),"plan":B64.encode(plan),"link":B64.encode(&link)}});
    let mut p = Threads::default();
    let mut f = Threads::default();
    let res = client(&mut p, ticket.clone());
    assert!(res.get("_private").is_none());
    assert!(!res.to_string().contains(&B64.encode(day.as_bytes())));
    client(
        &mut f,
        json!({"action":"followDrive","link":B64.encode(link)}),
    );
    client(&mut p, fix());
    let mut records = p.drain();
    let (topic, update) = records.pop().unwrap();
    assert!(f.receive(&topic, &update).is_err());
    assert_eq!(f.followed_position(), None);
    f.receive(&topic, &records[0].1).unwrap();
    assert_eq!(f.followed_position(), Some((8, 15, 2048)));
    let mut successor = Threads::default();
    client(&mut successor, ticket.clone());
    let req = successor.requests().pop().unwrap();
    successor.response(&p.respond(&req).unwrap());
    assert_eq!(successor.status()["thread"]["seq"], 2);
    let mut corrupt = ticket;
    cert[148] ^= 1;
    corrupt["_private"]["certificate"] = json!(B64.encode(cert));
    assert!(p.call(&corrupt, EPOCH).is_err());
}

#[test]
fn reference_publisher_vector() {
    // Captured using createThreadPublisher, seed 0x13 x 32 and epoch 0x07 x 32.
    let now = 1900000000;
    let raw=hex::decode("010015cc7e48cc7bba4fef204688ee44ec6e9e96f56fea5d54e624dc9e3cb831cb8d66cd608b928b88e50e0efeaa33faf1c43cefe07294b0b87e9fe0aba6a3cf76330707070707070707713fb6e8").unwrap();
    let one=hex::decode("504d54310707070707070707282490cb78762b490101000000000000000000000000000000007abd7c4d584892d3147e4d96964c07a36f0361488d9c0150b92f49a1288ad7ced9ce04c5ddb0e08fef184b487914124e8d0b5ab6768215042430445481233270d0e1f764a79a158ec28eedab0bf0f18b44e8718c04c6772e5505406db6f266820671218f2842a3f4fea648d69c3ade1728b105aba564ddacd4bac4c29044f926ef28a1e3ff7a87cc32a199").unwrap();
    let two=hex::decode("504d54310707070707070707282490cb78762b49010206eace2269c4894183af605c8faafd76a7017392c761d5c4a01ba17724a091c7e3b7d7f14c006cd902716ad8690491878922c8644916cc1cf46202d5e5146d88ecb48105ce903d9160a4c3267537a05a6e4c47c3079d2cdedd966db48b122af005bc55b0d71b5ff2a6440765e002f6a827e0a5bd1367771bd379b2e0b3614c1bd7c4f678ad29a7f2f29ce84645354cdc2737fd1d3ff479a6b12a14f51e178cfdba50fdd101a757b7a23f025a3acdd5cbdcee6880fb27aad5716eca856e7f0e6b1deaf1eedda2e82ec8").unwrap();
    let mut f = Follow {
        link: Link::new(&raw, [7; 32], now).unwrap(),
        cert: None,
        cursor: Cursor::default(),
        body: Body::default(),
        fork: None,
        history: VecDeque::new(),
        pending: VecDeque::new(),
    };
    let p = Packet::read(&mut Reader(&one)).unwrap();
    f.accept(&p, now).unwrap();
    assert_eq!(f.body.position, Some((8, 15, 2048)));
    f.accept(&Packet::read(&mut Reader(&two)).unwrap(), now)
        .unwrap();
    assert_eq!(f.body.last, Some((1, 1, true)));
    assert_eq!(f.body.outcomes, [3]);
    assert_ne!(f.body.chain, [0; 32]);
}
