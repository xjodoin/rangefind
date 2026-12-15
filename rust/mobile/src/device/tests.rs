use super::*;

// Cross-language vectors generated with examples/osm-geo/clients/pulsemesh:
// issuer [5; 32], run seed [6; 32], recipients [4; 32] and [3; 32].
// All credentials here are synthetic. The ticket expires on 2100-01-01.
const EPOCH: &str = "0102030405060708";
const SEALED:&str="UE1FMQERwu3z4LLGE0JY3GdMktyCyG7sxYGFQMKR45aibgFsbQKZQo-LeVBVFC1GVmpYz0x6uE8mneL_31Slhq93YXG2t-o1BdCUNB6MkBsDAStRAMG-l7GL73duYkWLzxkSSQB1PXQ1nu8bXjX1-e9-ySf1sszngSymkUYGtPVgLNDQ8gGHRANOFP64vyyFnkwuungnT7SrUF5qfwGMLjs1vyErXxnSJNIgABP4jEzEHbZ_u8ReinnUNfAhpeFVk7PkjSY77SgRoHmETMQzISY84MkG_MO4IZ7vV_m78gW3BDwmz-QHAbTUPaCQH9xlmMqthdYdNjzX0BCsqC71b_uw0tiTkC944u0PBxzXXSOYZYx-p4-3Nv4aWqUKlz8IzvDSZw9I1doWis5ZtLBusSN64JXU3BYNXvDULEaM_xqOcgO6LnbBpcyyEsl3Vi-WrBZponxfIllknYt6L2CfVqqAKC6kWPgDunk8vQMTEgDvOCsUzxolEU3iQypsTe_GImfZYfabKExo6aZ997FDeLSTWBLt95wPmZ9CcpD9ehOdMyn08wNnNi5NAwZAUNsFDa9fp18nHQ";
const OFFER:&str="UE1KMQECAQECAwQFBgcI9IZXAKKJSwbwtgIGub1YeEfvYLfNpMnge05wsAGMR5NzAOgHA8ECQ0FEBnNhbXBsZW56HN0psLeP0Tr0xVmP7_TvKpcWbjym8uT7_M2AUFvx4BSaK0WPZDvcfMjMDYnY25Pqs9wrY_mM39jESK433S3g4mUL-1zQ_4j7wIQnwS9KuHb_DNa9OyJgSSEv1RJ8CA";
const LINK:&str="AQCtrWX8fA52r7V3buHaAPq7jk5mZgUb5QzB6dUQPoRGZIqHX_8es4RRV3rNWv7kBUVlaN18ieCQhjoFV7x69J8XAQIDBAUGBwj0hlcA";
const ID: &str = "a2894b06f0b60206b9bd587847ef60b7";
const CARD: &str =
    "wayfind://device#UE1WMQFd_t07a9R_b6KO4V2WnVuw6lN3TUiL2vnfHG4BJLPvIgvDqWNvbGUg8J-agA";
fn loaded(byte: u8) -> Device {
    let mut device = Device::default();
    let result = device
        .call(&json!({"action":"load","name":"école 🚀","privateKey":B64.encode([byte;32])}))
        .unwrap();
    assert_eq!(result["minted"], false);
    assert!(result["privateKey"].is_null());
    device
}
#[test]
fn device_identity_round_trip_and_qr() {
    let mut d = loaded(3);
    let card = d.call(&json!({"action":"card"})).unwrap();
    assert_eq!(card["url"], CARD);
    let size = card["size"].as_u64().unwrap() as usize;
    let rows = card["rows"].as_array().unwrap();
    assert_eq!(rows.len(), size);
    assert!(rows
        .iter()
        .all(|row| row.as_str().unwrap().len() == size.div_ceil(4)));
    let r = d.call(&json!({"action":"read","link":CARD})).unwrap();
    assert_eq!(r["device"]["fingerprint"], card["fingerprint"]);
    let renamed = d
        .call(&json!({"action":"name","name":"é".repeat(14)+" 🚀"}))
        .unwrap();
    assert_eq!(renamed["name"], "é".repeat(14));
    let minted = d.call(&json!({"action":"load"})).unwrap();
    assert_eq!(minted["minted"], true);
    let restored = d
        .call(&json!({"action":"load","privateKey":minted["privateKey"]}))
        .unwrap();
    assert_eq!(restored["publicKey"], minted["publicKey"]);
    assert_eq!(restored["privateKey"], Value::Null);
}
#[test]
fn reads_signed_web_ticket_and_offer() {
    let mut d = loaded(3);
    let offer = d
        .ticket(&json!({"action":"describeOffer","link":OFFER}), "")
        .unwrap();
    assert_eq!(offer["offer"]["ok"], true);
    assert_eq!(offer["offer"]["payMinor"], 321);
    let desc = d
        .ticket(
            &json!({"action":"describeJob","link":SEALED,"offers":["",OFFER]}),
            EPOCH,
        )
        .unwrap();
    assert_eq!(desc["offerChecks"][0]["ok"], false);
    assert_eq!(desc["offerChecks"][1]["ok"], true);
    assert_eq!(desc["job"]["jobIdHex"], ID);
    assert_eq!(desc["job"]["stops"][0]["label"], "café");
    assert!(desc.get("_private").is_none());
    let args = json!({"action":"acceptJob","link":SEALED});
    let accepted = d.ticket(&args, EPOCH).unwrap();
    assert_eq!(accepted["ticket"], SEALED);
    assert_eq!(accepted["_private"]["link"], LINK);
    assert_eq!(
        accepted["customerUrl"],
        format!("https://rangefind.dev/t#{LINK}")
    );
    let mismatch = d.ticket(&args, "f000000000000000").unwrap();
    assert_eq!(mismatch["lastAction"]["code"], "ticket-graph-epoch");
    assert!(mismatch.get("_private").is_none());
}
#[test]
fn handover_is_encrypted_and_does_not_change_the_link() {
    let mut d = loaded(3);
    let mut peer = loaded(8);
    let recipient = peer.call(&json!({"action":"card"})).unwrap();
    let handover = d
        .call(&json!({"action":"reseal","ticket":SEALED,"recipients":[recipient["publicKey"]]}))
        .unwrap();
    let args = json!({"action":"acceptJob","link":handover["ticket"]});
    assert_eq!(
        d.ticket(&args, EPOCH).unwrap()["lastAction"]["code"],
        "sealed-for-another-device"
    );
    let accepted = peer.ticket(&args, EPOCH).unwrap();
    assert_eq!(accepted["_private"]["link"], LINK);
    assert_eq!(accepted["ticket"], handover["ticket"]);
}

#[test]
fn rejects_corrupt_and_plaintext_tickets() {
    let mut d = loaded(3);
    let mut raw = d.opened(SEALED).unwrap();
    let mut damaged = decode(SEALED).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    let malformed = d
        .ticket(
            &json!({"action":"describeJob","link":B64.encode(damaged)}),
            EPOCH,
        )
        .unwrap();
    assert_eq!(malformed["code"], UNREADABLE);
    let plain = d
        .ticket(
            &json!({"action":"acceptJob","link":B64.encode(&*raw)}),
            EPOCH,
        )
        .unwrap();
    assert_eq!(plain["lastAction"]["code"], "unsealed");
    *raw.last_mut().unwrap() ^= 1;
    let forged = seal::seal(&raw, &[PublicKey::from(d.key.as_ref().unwrap()).to_bytes()]).unwrap();
    let result = d
        .ticket(
            &json!({"action":"acceptJob","link":B64.encode(forged)}),
            EPOCH,
        )
        .unwrap();
    assert_eq!(result["lastAction"]["emitted"], false);
    assert!(result.get("_private").is_none());
    assert!(seal::seal(&raw, &[[0; 32]]).is_err());
}

#[test]
fn pairing_requires_human_confirmation_and_rejects_tampering() {
    let mut operator = Device::default();
    let mut phone = loaded(3);
    operator.configure(EPOCH, "");
    phone.configure(EPOCH, "");
    let offer = operator
        .call(&json!({"action":"pairOffer","label":"Depot"}))
        .unwrap();
    let scan = phone
        .call(&json!({"action":"pairScan","link":offer["url"]}))
        .unwrap();
    assert_eq!(operator.topics(), phone.topics());
    let (topic, reply) = phone.drain().pop().unwrap();
    let mut bad = reply.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert!(operator.receive(&topic, &bad).is_err());
    operator.receive(&topic, &reply).unwrap();
    operator.receive(&topic, &reply).unwrap();
    let candidates = operator.call(&json!({"action":"pairPoll"})).unwrap();
    assert_eq!(candidates["candidates"].as_array().unwrap().len(), 1);
    assert!(operator.drain().is_empty());
    let key = &candidates["candidates"][0]["publicKeyHex"];
    let result = operator
        .call(&json!({"action":"pairConfirm","publicKeyHex":key}))
        .unwrap();
    assert_eq!(result["enrolled"]["fingerprint"], scan["fingerprint"]);
    let (_, ack) = operator.drain().pop().unwrap();
    phone.receive(&topic, &ack).unwrap();
    let result = phone.call(&json!({"action":"pairAwait"})).unwrap();
    assert_eq!(result["ack"]["label"], "Depot");
    phone.configure("", "");
    assert!(phone.topics().is_empty());
}

#[test]
fn malformed_key_never_rotates_an_existing_identity() {
    let mut d = loaded(3);
    for key in [
        json!(""),
        json!("invalid%"),
        json!(B64.encode([1; 31])),
        json!(false),
    ] {
        assert!(d.call(&json!({"action":"load","privateKey":key})).is_err());
        assert_eq!(d.call(&json!({"action":"card"})).unwrap()["url"], CARD);
    }
}
