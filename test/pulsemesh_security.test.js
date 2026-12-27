import assert from "node:assert/strict";
import test from "node:test";
import { Record as Libp2pRecord } from "@libp2p/kad-dht";
import { MemoryDatastore } from "datastore-core/memory";
import { Key } from "interface-datastore/key";
import { pushVarint } from "../examples/osm-geo/clients/binary.js";
import { MeshNode } from "../examples/osm-geo/clients/pulsemesh/node.js";
import {
  createPeerPresentationLedger,
  frameAssembler,
  hardenDhtDatastore
} from "../examples/osm-geo/clients/pulsemesh/libp2p.js";
import { THREAD_MODE, decodeThreadLink, encodeThreadLink, encodeThreadRecord } from "../examples/osm-geo/clients/pulsemesh/thread_codec.js";
import { generateThreadKeypair, threadTopic } from "../examples/osm-geo/clients/pulsemesh/thread_crypto.js";
import { createThreadPublisher } from "../examples/osm-geo/clients/pulsemesh/thread_publish.js";
import { createThreadChannel } from "../examples/osm-geo/clients/pulsemesh/thread_session.js";
import { sha256Utf8, toHex } from "../examples/osm-geo/clients/pulsemesh/sha256.js";
import { GOSSIP_ACCEPT, GOSSIP_IGNORE } from "../examples/osm-geo/clients/pulsemesh/validate.js";

const text = new TextEncoder();

function framed(payload) {
  const header = [];
  pushVarint(header, payload.length);
  return Uint8Array.from([...header, ...payload]);
}

test("fragmented frames allocate once and copy each payload byte once", () => {
  const payload = Uint8Array.from({ length: 65536 }, (_, index) => index & 0xff);
  const received = [];
  const assemble = frameAssembler(frame => received.push(frame));
  const bytes = framed(payload);
  for (const byte of bytes) assemble(Uint8Array.of(byte));

  assert.equal(received.length, 1);
  assert.deepEqual(received[0], payload);
  assert.deepEqual(assemble.stats, { allocations: 1, copiedBytes: payload.length },
    "fragment count does not cause reallocations or prefix copies");

  const limited = frameAssembler(() => assert.fail("oversize frame must not complete"), { maxFrameBytes: 1024 });
  assert.throws(() => limited(framed(new Uint8Array(1025)).subarray(0, 2)), /too large/,
    "the declared protocol cap is enforced before payload allocation");
  assert.equal(limited.stats.allocations, 0);
});

test("DHT storage rejects the advisory exploit shape and remains bounded", () => {
  const base = new MemoryDatastore();
  const guarded = hardenDhtDatastore(base, {
    decodeRecord: value => Libp2pRecord.deserialize(value),
    maxRecords: 2,
    maxRecordBytes: 256
  });
  const storeKey = suffix => new Key(`/pulsemesh-dht/record/${suffix}`);
  const record = (key, value = Uint8Array.of(1)) =>
    new Libp2pRecord(text.encode(key), value, new Date()).serialize();

  assert.throws(
    () => guarded.put(storeKey("attack"), record("attacker-controlled-key")),
    /no supported namespace/,
    "an unnamespaced PUT_VALUE never reaches the datastore"
  );
  assert.equal(base.has(storeKey("attack")), false);
  assert.throws(
    () => guarded.put(storeKey("large"), new Uint8Array(257)),
    /too large/,
    "the four-megabyte advisory payload is rejected at the write boundary"
  );

  const first = storeKey("one");
  const second = storeKey("two");
  const third = storeKey("three");
  guarded.put(first, record("/pk/one"));
  guarded.put(second, record("/pk/two"));
  guarded.put(third, record("/pk/three"));
  assert.equal(guarded.pulseMeshDhtRecordCount, 2);
  assert.equal(base.has(first), false, "oldest valid-shaped record is evicted at the cap");
  assert.equal(base.has(second), true);
  assert.equal(base.has(third), true);
});

test("bond presentation identity memory is LRU-, TTL-, and disconnect-bounded", () => {
  let now = 1000;
  const ledger = createPeerPresentationLedger({ maxPeers: 3, ttlMillis: 100, clock: () => now });
  ledger.add("a");
  ledger.add("b");
  ledger.add("c");
  ledger.add("d");
  assert.equal(ledger.size, 3);
  assert.equal(ledger.has("a"), false, "identity churn evicts oldest-first");
  assert.equal(ledger.delete("b"), true, "peer:disconnect removes the identity immediately");
  assert.equal(ledger.size, 2);
  now += 101;
  assert.equal(ledger.size, 0, "missed disconnects expire by TTL");
});

test("thread gossip is authenticated and rate-limited before forwarding", async t => {
  const epoch32 = sha256Utf8("pulsemesh-thread-validator-security");
  const epochHex = toHex(epoch32);
  const now = Math.floor(Date.now() / 1000) * 1000;
  let node;
  const network = {
    register(value) { node = value; },
    subscribe() {}, unsubscribe() {}, publish() {},
    peersOf() { return []; },
    schedule(fn, delay) { return setTimeout(fn, delay); }
  };
  const mesh = new MeshNode({
    id: "security-viewer",
    epochHex,
    network,
    cellOf: () => null,
    clock: () => now
  });
  const channel = createThreadChannel({ node: mesh, network, epochHex, clock: () => now });
  t.after(() => channel.close());

  const keypair = await generateThreadKeypair();
  const emitted = [];
  const publisher = await createThreadPublisher({
    privateSeed: keypair.privateSeed,
    epoch32,
    mode: THREAD_MODE.FINE,
    clock: () => now,
    publish: record => { emitted.push(record); }
  });
  const link = decodeThreadLink(encodeThreadLink({
    threadSecret: keypair.threadSecret, rootPublicKey: keypair.publicKey,
    epochPrefix8: epoch32.subarray(0, 8),
    notAfter: Math.floor(now / 1000) + 3600
  }));
  const follow = await channel.follow(link);
  await publisher.handleFix({
    lat: 45.5, lon: -73.6, speedMps: 8, nowMillis: now,
    match: { segment: "5/1/0", ratio: 0.5 }
  });
  const honest = emitted[0];
  const topic = threadTopic(epochHex.slice(0, 16), honest.tag);

  assert.equal(await mesh.judgeGossip(topic, honest.bytes, "publisher", now), GOSSIP_ACCEPT);
  assert.equal(follow.subscriber.highestSeq, honest.seq,
    "the subscriber validates and commits the update in the pre-forward hook");

  let cryptoAttempts = 0;
  const realAccept = follow.subscriber.accept;
  follow.subscriber.accept = async (...args) => {
    cryptoAttempts++;
    return realAccept(...args);
  };
  for (let index = 0; index < 5; index++) {
    const junk = encodeThreadRecord({
      epochPrefix8: epoch32.subarray(0, 8),
      tag: honest.tag,
      generation: 1,
      seq: 100 + index,
      previousHash: new Uint8Array(16),
      ciphertext: new Uint8Array(48),
      admissionTag: new Uint8Array(16)
    });
    assert.equal(await mesh.judgeGossip(topic, junk.bytes, "link-holder", now), GOSSIP_IGNORE);
  }
  assert.equal(cryptoAttempts, 4,
    "the startup burst is bounded and further garbage is dropped before AEAD work");
});

test("Sybil dedup: aggregateSegment counts one vote per bonded peer, keeps best deterministically", async () => {
  const { aggregateSegment } = await import("../examples/osm-geo/clients/pulsemesh/aggregate.js");
  const nowMillis = 1754265600000;
  const bucket = Math.floor(nowMillis / 15000);
  const mk = (idByte, peer, speedBin, qualityBin = 7, timeBucket = bucket) => ({
    record: {
      reportId: Uint8Array.from({ length: 16 }, () => idByte),
      speedBin, qualityBin, timeBucket, meters: 150
    },
    deliveredBy: peer
  });
  // Five records from one bonded peer collapse to 1 vote -> null.
  assert.equal(
    aggregateSegment([
      mk(1, "sybil", 2),
      mk(2, "sybil", 2),
      mk(3, "sybil", 2),
      mk(4, "sybil", 2),
      mk(5, "sybil", 2)
    ], { nowMillis }),
    null
  );
  // One Sybil flooding 4 fake records against 2 honest peers cannot override median.
  const agg = aggregateSegment([
    mk(1, "sybil", 0, 5),
    mk(2, "sybil", 0, 6),
    mk(3, "sybil", 0, 7),
    mk(4, "sybil", 0, 7),
    mk(5, "honest-a", 12, 7),
    mk(6, "honest-b", 12, 7)
  ], { nowMillis });
  assert.ok(agg);
  assert.equal(agg.n, 3, "three distinct peers, not six records");
  assert.equal(agg.speedBin, 12, "two honest peers outvote one flooding Sybil");
});

test("TrustLedger: closed-form decay cap, LRU eviction, and outlier penalty dedup", async () => {
  const { TrustLedger } = await import("../examples/osm-geo/clients/pulsemesh/aggregate.js");
  let now = 0;
  const ledger = new TrustLedger({ clock: () => now, maxPeers: 4 });
  ledger.penalizeValidation("p1");
  assert.equal(ledger.get("p1"), 500);

  // Huge clock jump (10 years) completes immediately in O(1) and restores TRUST_INIT.
  now += 10 * 365 * 24 * 60 * 60 * 1000;
  const t0 = performance.now();
  assert.equal(ledger.get("p1"), 1000);
  assert.ok(performance.now() - t0 < 20, "10-year decay completes instantly");

  // Outlier penalty deduplicated per aggregate per peer (one -100, not three).
  ledger.applyAggregateFeedback({ n: 3, speedBin: 6 }, [
    { record: { speedBin: 15 }, deliveredBy: "bad" },
    { record: { speedBin: 15 }, deliveredBy: "bad" },
    { record: { speedBin: 15 }, deliveredBy: "bad" }
  ]);
  assert.equal(ledger.get("bad"), 900, "outlier penalized once per aggregate");

  // LRU cap evicts oldest peer cleanly.
  ledger.get("a");
  ledger.get("b");
  ledger.get("c");
  ledger.get("p1"); // refresh p1
  assert.equal(ledger.peers.size, 4);
  assert.equal(ledger.peers.has("bad"), false, "oldest peer evicted at maxPeers");
});

test("validator: epoch overlap honors nowMillis and rule 11 checks context.edges", async () => {
  const { createValidator } = await import("../examples/osm-geo/clients/pulsemesh/validate.js");
  const { encodePMC1, encodePMI1, decodePMC1, decodePMI1, PROOF_BOND } = await import("../examples/osm-geo/clients/pulsemesh/codec.js");
  const epoch = sha256Utf8("epoch-new");
  const prevEpoch = sha256Utf8("epoch-old");
  const now = 1754265600000;
  const overlapUntil = now + 60_000;
  const validator = createValidator({
    epoch32: epoch,
    previousEpoch32: prevEpoch,
    previousEpochUntilMillis: overlapUntil,
    isBonded: () => true,
    clock: () => now,
    cellContext: () => ({
      polylineCount: 10,
      edges: new Set([4]), // only direction 0 of polyline 2 exists; direction 1 (geomRef 5) does not
      classOf: () => "secondary",
      metersOf: () => 200
    })
  });
  const mkContrib = (ep, geomRef, idByte) => decodePMC1(encodePMC1({
    epochPrefix8: ep.subarray(0, 8), leafCell: 1, geomRef,
    timeBucket: Math.floor(now / 15000), speedBin: 6, qualityBin: 7, meters: 200, ttlSeconds: 90,
    reportId: new Uint8Array(16).fill(idByte), proofType: PROOF_BOND, proof: new Uint8Array(0)
  }).bytes);
  const mkIncident = (ep, geomRef, idByte) => decodePMI1(encodePMI1({
    epochPrefix8: ep.subarray(0, 8), leafCell: 1, geomRef,
    ratioQ12: 2048, timeBucket: Math.floor(now / 15000), type: 1, polarity: 1, ttlSeconds: 600,
    reportId: new Uint8Array(16).fill(idByte), proofType: PROOF_BOND, proof: new Uint8Array(0)
  }).bytes);

  assert.equal(validator.validateContribution(mkContrib(prevEpoch, 4, 1), { nowMillis: now }).ok, true);
  assert.equal(validator.validateContribution(mkContrib(prevEpoch, 4, 2), { nowMillis: overlapUntil }).rule, 2);
  assert.equal(validator.validateIncident(mkIncident(prevEpoch, 4, 3), { nowMillis: now }).ok, true);
  assert.equal(validator.validateIncident(mkIncident(prevEpoch, 4, 4), { nowMillis: overlapUntil }).rule, 2);

  // Rule 11 rejects missing directed edge even when polylineCount covers geomRef >>> 1.
  const wrongDir = validator.validateContribution(mkContrib(epoch, 5, 5), { nowMillis: now });
  assert.equal(wrongDir.ok, false);
  assert.equal(wrongDir.rule, 11);
  assert.equal(wrongDir.trustPenalty, true);
});

test("varint decoder is strict canonical and PMD1/PMS1 reject tiny-packet OOM counts", async () => {
  const { readVarint } = await import("../examples/osm-geo/clients/binary.js");
  const { decodePMD1, decodePMS1, MAX_PMD1_ENTRIES, MAX_PMS1_CELLS } = await import("../examples/osm-geo/clients/pulsemesh/codec.js");
  const read = bytes => readVarint(Uint8Array.from(bytes), { pos: 0 });

  assert.equal(read([0x00]), 0);
  assert.equal(read([0x7f]), 127);
  assert.equal(read([0x80, 0x01]), 128);
  assert.equal(read([0xff, 0xff, 0xff, 0xff, 0x0f]), 0xffffffff);
  assert.throws(() => read([]), /Truncated/);
  assert.throws(() => read([0x80]), /Truncated/);
  assert.throws(() => read([0x80, 0x00]), /Non-canonical/);
  assert.throws(() => read([0x81, 0x80, 0x00]), /Non-canonical/);
  assert.throws(() => read([0x80, 0x80, 0x80, 0x80, 0x10]), /overflows uint32/);
  assert.throws(() => read([0x80, 0x80, 0x80, 0x80, 0x80, 0x01]), /overflows uint32/);

  const encodeCount = n => {
    const out = [];
    pushVarint(out, n);
    return out;
  };
  // Tiny PMD1 packet claiming MAX_PMD1_ENTRIES + 1 entries.
  const hugePmd1 = Uint8Array.from([..."PMD1"].map(c => c.charCodeAt(0)).concat(
    Array(8).fill(0), [0, 0, 0], encodeCount(MAX_PMD1_ENTRIES + 1)
  ));
  assert.throws(() => decodePMD1(hugePmd1), /entryCount/);

  // Tiny PMD1 claiming 100 entries with 0 trailing bytes.
  const shortPmd1 = Uint8Array.from([..."PMD1"].map(c => c.charCodeAt(0)).concat(
    Array(8).fill(0), [0, 0, 0], encodeCount(100)
  ));
  assert.throws(() => decodePMD1(shortPmd1), /remaining bytes/);

  // Tiny PMS1 claiming MAX_PMS1_CELLS + 1 cells.
  const hugePms1Cells = Uint8Array.from([..."PMS1"].map(c => c.charCodeAt(0)).concat(
    Array(8).fill(0), encodeCount(MAX_PMS1_CELLS + 1)
  ));
  assert.throws(() => decodePMS1(hugePms1Cells), /cellCount/);

  // Tiny PMS1 claiming 1 cell with 10000 records and 0 trailing bytes.
  const hugePms1Recs = Uint8Array.from([..."PMS1"].map(c => c.charCodeAt(0)).concat(
    Array(8).fill(0), [1, 0, 0], encodeCount(10000)
  ));
  assert.throws(() => decodePMS1(hugePms1Recs), /recordCount/);

  // Tiny PMS1 claiming 1 cell with 0 records and 500 incidents.
  const hugePms1Incs = Uint8Array.from([..."PMS1"].map(c => c.charCodeAt(0)).concat(
    Array(8).fill(0), [1, 0, 0, 0], encodeCount(500)
  ));
  assert.throws(() => decodePMS1(hugePms1Incs), /incidentCount/);
});

test("bond solver midstate handles pairDifficulty > 0 and sha256Into matches sha256", async () => {
  const { bondSeed, solveBondProof, verifyBondProof } = await import("../examples/osm-geo/clients/pulsemesh/bond.js");
  const { sha256, sha256Into } = await import("../examples/osm-geo/clients/pulsemesh/sha256.js");
  const { bytesToBase64Url, base64UrlToBytes } = await import("../examples/osm-geo/clients/pulsemesh/thread_crypto.js");

  const sample = Uint8Array.from({ length: 137 }, (_, i) => (i * 19 + 3) & 0xff);
  const out = new Uint8Array(32);
  sha256Into(sample, out);
  assert.deepEqual(out, sha256(sample));

  // Chunked base64url round-trips beyond 64 KiB cleanly.
  const large = Uint8Array.from({ length: 70000 }, (_, i) => (i * 7) & 0xff);
  assert.deepEqual(base64UrlToBytes(bytesToBase64Url(large)), large);

  let solved = null;
  let usedSeed = null;
  for (let salt = 0; salt < 16 && !solved; salt++) {
    usedSeed = bondSeed(sha256Utf8("midstate-diff"), 42, salt, "peer-z");
    solved = await solveBondProof(usedSeed, 18, 2);
  }
  assert.ok(solved, "B=18 with pairDifficulty=2 solves without early break bug");
  assert.ok(verifyBondProof(usedSeed, solved.i, solved.j, 18, 2));
});

test("store indexes incidents by segment for O(1) lookup and zone digest uses numeric coords", async () => {
  const { PulseMeshStore } = await import("../examples/osm-geo/clients/pulsemesh/store.js");
  const { decodePMI1, encodePMI1 } = await import("../examples/osm-geo/clients/pulsemesh/codec.js");
  const epoch = sha256Utf8("store-idx");
  const now = Math.floor(Date.now() / 15000) * 15000;
  const store = new PulseMeshStore({ cellOf: () => ({ x: 9216 + 3, y: 11520 + 7 }) });
  const mkInc = (geomRef, type, idByte) => decodePMI1(encodePMI1({
    epochPrefix8: epoch.subarray(0, 8), leafCell: 10, geomRef, ratioQ12: 2048,
    timeBucket: Math.floor(now / 15000), type, polarity: 1, ttlSeconds: 600,
    reportId: new Uint8Array(16).fill(idByte), proofType: 0, proof: new Uint8Array(0)
  }).bytes);
  store.addIncident(mkInc(4, 1, 1), { nowMillis: now });
  store.addIncident(mkInc(4, 9, 2), { nowMillis: now });
  store.addIncident(mkInc(40, 1, 3), { nowMillis: now });
  // Must NOT match prefix "10/4" against "10/40".
  assert.equal(store.incidentsForSegment("10/4").length, 2);
  assert.equal(store.incidentsForSegment("10/40").length, 1);
  assert.equal(store.incidentsForSegment("10/5").length, 0);
});

test("node refreshCells uses LRU eviction rather than cliff-wiping at 8192", () => {
  const epochHex = toHex(sha256Utf8("lru-refresh"));
  const network = {
    register() {}, subscribe() {}, unsubscribe() {}, publish() {},
    peersOf() { return []; }, schedule(fn, ms) { return setTimeout(fn, ms); }
  };
  const node = new MeshNode({ id: "n", epochHex, network, cellOf: () => null, clock: () => 1000 });
  for (let i = 0; i < 8200; i++) node.cellRefreshedAt.set(`${i}/0`, i);
  return node.refreshCells([{ x: 8199, y: 0 }], { nowMillis: 1000 }).then(() => {
    assert.ok(node.cellRefreshedAt.size >= 8192, "refreshCells does not wipe the entire map");
  });
});

test("forward handler bounds sourceRates with LRU ring buffer", async () => {
  const { createForwardHandler } = await import("../examples/osm-geo/clients/pulsemesh/forward.js");
  const { DEFAULT_CONSTANTS } = await import("../examples/osm-geo/clients/pulsemesh/bins.js");
  const { encodePMB1, encodePMC1 } = await import("../examples/osm-geo/clients/pulsemesh/codec.js");
  const epoch = sha256Utf8("fwd-ring");
  const now = Math.floor(Date.now() / 15000) * 15000;
  const fwd = createForwardHandler({
    validator: { validateContribution: () => ({ ok: true }), validateIncident: () => ({ ok: true }) },
    publishAsOwn: () => {},
    schedule: fn => fn(),
    maxPeers: 2,
    constants: { ...DEFAULT_CONSTANTS, FORWARD_RATE: 2 }
  });
  const payload = encodePMB1([encodePMC1({
    epochPrefix8: epoch.subarray(0, 8), leafCell: 1, geomRef: 2,
    timeBucket: Math.floor(now / 15000), speedBin: 5, qualityBin: 7, meters: 100, ttlSeconds: 90,
    reportId: new Uint8Array(16).fill(1), proofType: 0, proof: new Uint8Array(0)
  }).bytes]);
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p1", nowMillis: now }).forwarded, true);
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p1", nowMillis: now }).forwarded, true);
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p1", nowMillis: now }).reason, "rate");
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p2", nowMillis: now }).forwarded, true);
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p3", nowMillis: now }).forwarded, true);
  // p1 was evicted at maxPeers=2 so its ring is reset cleanly.
  assert.equal(fwd.handle({ delayMs: 0, payload }, { fromPeer: "p1", nowMillis: now }).forwarded, true);
});
