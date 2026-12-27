// PulseMesh identity bonds (protocol §5.4): a per-peer, per-day admission
// proof that moves the anti-Sybil cost off the record path.
//
// The realignment this exists for: every defense in the protocol punishes
// an identity — the trust ledger penalizes peers, rule 7 rate-limits
// peers, incident scoring counts distinct peers — but per-record PoW
// charges records, and peer identities are free. A bond charges the thing
// the defenses punish. Records from bonded peers carry no proof at all
// (proofType 3), so contribution and hazard-report latency drop to zero,
// and a trust-floor forfeits real work instead of a free keypair — at
// the receiver that saw the evidence, spreading only as corroborated
// testimony (§8.4), because the ledger itself is local by design.
//
// The puzzle is a Momentum-style birthday collision, chosen for one
// measured property (benchmarks §14): verification stays at three hashes
// (~1 µs) at any table size. Memory-hardness was refuted at record
// cadence, where the table must be phone-affordable per emission and is
// therefore cache-sized; at one solve per day the table can be 256 MiB+,
// where a 24 GiB GPU fits 96 concurrent solvers instead of 98,000. Known
// honest limit: Momentum admits time-memory tradeoffs (van Oorschot–
// Wiener collision search), so the RAM bound is an upper estimate of the
// attacker's constraint, and the doctrine stands — corroboration and the
// speed anchor defend, proofs only throttle.

import { SHA256_K, sha256, sha256Into } from "./sha256.js";
import { leadingZeroBits, utf8Bytes } from "./codec.js";

const SEED_TAG = utf8Bytes("rangefind-bond-v1");
const PHASE_TAG = utf8Bytes("rangefind-bond-phase-v1");
const EMPTY_SLOT = 0xffffffff;
const MAX_TABLE_SLOTS = 1 << 23; // 32 MiB u32 table, matching rust/mobile/src/network/bond.rs
const PAIR_BUF = new Uint8Array(40);
const PAIR_DIGEST = new Uint8Array(32);

const H0 = 0x6a09e667;
const H1 = 0xbb67ae85;
const H2 = 0x3c6ef372;
const H3 = 0xa54ff53a;
const H4 = 0x510e527f;
const H5 = 0x9b05688c;
const H6 = 0x1f83d9ab;
const H7 = 0x5be0cd19;

// Precomputes the SHA-256 single-block schedule for `seed32 || nonce(u32)`
// (36 bytes = 288 bits) and runs rounds 0..7 once, since w[0..7] and w[16..22]
// are independent of the 4-byte nonce at w[8].
function createSeedMidstate(seed32) {
  const w = new Uint32Array(64);
  for (let i = 0; i < 8; i++) {
    const o = i * 4;
    w[i] = (seed32[o] << 24) | (seed32[o + 1] << 16) | (seed32[o + 2] << 8) | seed32[o + 3];
  }
  w[9] = 0x80000000;
  w[15] = 288;
  for (let i = 16; i < 23; i++) {
    const wa = w[i - 15];
    const wb = w[i - 2];
    const s0 = ((wa >>> 7) | (wa << 25)) ^ ((wa >>> 18) | (wa << 14)) ^ (wa >>> 3);
    const s1 = ((wb >>> 17) | (wb << 15)) ^ ((wb >>> 19) | (wb << 13)) ^ (wb >>> 10);
    w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
  }
  let a = H0, b = H1, c = H2, d = H3, e = H4, f = H5, g = H6, h = H7;
  for (let i = 0; i < 8; i++) {
    const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
    const ch = (e & f) ^ (~e & g);
    const t1 = (h + S1 + ch + SHA256_K[i] + w[i]) | 0;
    const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
    const maj = (a & b) ^ (a & c) ^ (b & c);
    const t2 = (S0 + maj) | 0;
    h = g; g = f; f = e; e = (d + t1) | 0;
    d = c; c = b; b = a; a = (t1 + t2) | 0;
  }
  return { w, ma: a, mb: b, mc: c, md: d, me: e, mf: f, mg: g, mh: h };
}

// Writes the top 48 bits of SHA-256(seed32 || nonce) into `out[0]` (hi 24b)
// and `out[1]` (lo 24b), masked to `birthdayBits`. Zero heap allocations.
const BIRTHDAY_OUT = new Int32Array(2);
function evalBirthday(state, nonce, hiMask, loMask) {
  const w = state.w;
  const K = SHA256_K;
  w[8] = nonce >>> 0;
  for (let i = 23; i < 64; i++) {
    const wa = w[i - 15];
    const wb = w[i - 2];
    const s0 = ((wa >>> 7) | (wa << 25)) ^ ((wa >>> 18) | (wa << 14)) ^ (wa >>> 3);
    const s1 = ((wb >>> 17) | (wb << 15)) ^ ((wb >>> 19) | (wb << 13)) ^ (wb >>> 10);
    w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
  }
  let a = state.ma, b = state.mb, c = state.mc, d = state.md;
  let e = state.me, f = state.mf, g = state.mg, h = state.mh;
  for (let i = 8; i < 64; i++) {
    const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
    const ch = (e & f) ^ (~e & g);
    const t1 = (h + S1 + ch + K[i] + w[i]) | 0;
    const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
    const maj = (a & b) ^ (a & c) ^ (b & c);
    const t2 = (S0 + maj) | 0;
    h = g; g = f; f = e; e = (d + t1) | 0;
    d = c; c = b; b = a; a = (t1 + t2) | 0;
  }
  const d0 = (H0 + a) | 0;
  const d1 = (H1 + b) | 0;
  BIRTHDAY_OUT[0] = ((d0 >>> 8) & 0x00ffffff) & hiMask;
  BIRTHDAY_OUT[1] = (((d0 & 0xff) << 16) | (d1 >>> 16)) & loMask;
}

function writePairDigest(seed32, i, j) {
  PAIR_BUF.set(seed32, 0);
  PAIR_BUF[32] = (i >>> 24) & 0xff;
  PAIR_BUF[33] = (i >>> 16) & 0xff;
  PAIR_BUF[34] = (i >>> 8) & 0xff;
  PAIR_BUF[35] = i & 0xff;
  PAIR_BUF[36] = (j >>> 24) & 0xff;
  PAIR_BUF[37] = (j >>> 16) & 0xff;
  PAIR_BUF[38] = (j >>> 8) & 0xff;
  PAIR_BUF[39] = j & 0xff;
  return sha256Into(PAIR_BUF, PAIR_DIGEST, 40);
}

/**
 * Per-peer phase offset within the bond lifetime. Without it every bond
 * on earth would share `floor(now / BOND_LIFETIME)` and expire at the
 * same UTC instant — a synchronized global re-mint storm once a day.
 * Hashing the peerId spreads rollovers uniformly across the lifetime;
 * the verifier derives the same phase from the connection's peerId, so
 * nothing about it travels on the wire.
 */
export function bondPhaseMillis(peerId, lifetimeSeconds) {
  const peer = utf8Bytes(String(peerId));
  const message = new Uint8Array(PHASE_TAG.length + peer.length);
  message.set(PHASE_TAG, 0);
  message.set(peer, PHASE_TAG.length);
  const h = sha256(message);
  // 48 bits keeps the value inside Number's safe range.
  const value = ((h[0] << 16) | (h[1] << 8) | h[2]) * 0x1000000 + ((h[3] << 16) | (h[4] << 8) | h[5]);
  return value % (lifetimeSeconds * 1000);
}

/** The peer's current validity bucket, offset by its rollover phase. */
export function bondBucketForPeer(peerId, nowMillis, lifetimeSeconds) {
  return Math.floor((nowMillis - bondPhaseMillis(peerId, lifetimeSeconds)) / (lifetimeSeconds * 1000));
}

/**
 * The puzzle seed. Binding: epoch (a bond dies with the graph epoch),
 * bucket (a bond expires), peerId (a bond is useless to any other peer —
 * the verifier reconstructs this from the live connection, never from the
 * wire), and salt (an unlucky instance is retried at salt+1 instead of
 * failing forever; each salt is an independent puzzle of the same
 * expected cost, so grinding salts buys nothing).
 */
export function bondSeed(epoch32, dayBucket, salt, peerId) {
  if (epoch32.length !== 32) throw new Error("bondSeed requires the full 32-byte epoch.");
  const peer = utf8Bytes(String(peerId));
  const message = new Uint8Array(SEED_TAG.length + 32 + 8 + 1 + peer.length);
  let pos = 0;
  message.set(SEED_TAG, pos); pos += SEED_TAG.length;
  message.set(epoch32, pos); pos += 32;
  for (let shift = 56; shift >= 0; shift -= 8) message[pos++] = Math.floor(dayBucket / 2 ** shift) & 0xff;
  message[pos++] = salt & 0xff;
  message.set(peer, pos);
  return sha256(message);
}

// 48 bits of the hash keep the birthday value inside Number's safe range;
// birthdayBits above 48 would silently truncate, so it is the hard cap.
export const MAX_BIRTHDAY_BITS = 48;

/**
 * Three hashes, constant memory: two birthday evaluations and one pair
 * hash. This is the property the whole design leans on — a keeper
 * admitting peers pays ~1 µs per bond regardless of how large a table
 * the miner needed.
 */
export function verifyBondProof(seed32, i, j, birthdayBits, pairDifficulty) {
  if (i === j) return false;
  if (birthdayBits < 1 || birthdayBits > MAX_BIRTHDAY_BITS) return false;
  const hiMask = birthdayBits > 24 ? (1 << (birthdayBits - 24)) - 1 : 0;
  const loMask = birthdayBits >= 24 ? 0xffffff : (1 << birthdayBits) - 1;
  const state = createSeedMidstate(seed32);
  evalBirthday(state, i, hiMask, loMask);
  const iHi = BIRTHDAY_OUT[0];
  const iLo = BIRTHDAY_OUT[1];
  evalBirthday(state, j, hiMask, loMask);
  if (iHi !== BIRTHDAY_OUT[0] || iLo !== BIRTHDAY_OUT[1]) return false;
  if (pairDifficulty <= 0) return true;
  return leadingZeroBits(writePairDigest(seed32, i, j)) >= pairDifficulty;
}

function monotonicNow() {
  return typeof performance === "object" && performance ? performance.now() : Date.now();
}

function defaultYield() {
  if (typeof scheduler === "object" && scheduler && typeof scheduler.yield === "function") {
    return scheduler.yield();
  }
  return new Promise(resolve => setTimeout(resolve, 0));
}

const INITIAL_SLICE = 20000;
const MIN_SLICE = 1000;
const MAX_SLICE = 500000;

/**
 * Mines one bond instance using a direct-indexed 32 MiB slot table matching
 * rust/mobile/src/network/bond.rs (u32::MAX sentinel, capped at 1 << 23
 * slots), precomputed SHA-256 midstate, and reusable scratch buffers.
 *
 * Returns { i, j, hashes, tableBytes } or null when the scan window,
 * budget, or signal ends the search (the caller retries at salt+1).
 */
function solveBondSlice(state, table, slotMask, hiMask, loMask, startNonce, sliceEnd, seed32, pairDifficulty) {
  let hashes = 0;
  for (let nonce = startNonce; nonce < sliceEnd; nonce++) {
    evalBirthday(state, nonce, hiMask, loMask);
    const bHi = BIRTHDAY_OUT[0];
    const bLo = BIRTHDAY_OUT[1];
    hashes++;
    const slot = bLo & slotMask;
    const other = table[slot];
    table[slot] = nonce;
    if (other !== EMPTY_SLOT && other !== nonce) {
      evalBirthday(state, other, hiMask, loMask);
      hashes++;
      if (BIRTHDAY_OUT[0] === bHi && BIRTHDAY_OUT[1] === bLo) {
        if (pairDifficulty <= 0 || leadingZeroBits(writePairDigest(seed32, other, nonce)) >= pairDifficulty) {
          return { i: other, j: nonce, hashes: hashes + (pairDifficulty > 0 ? 1 : 0) };
        }
        hashes++;
      }
    }
  }
  return hashes;
}

export async function solveBondProof(seed32, birthdayBits, pairDifficulty, {
  chunkMillis = 10,
  budgetMillis = null,
  signal = null,
  yieldTo = defaultYield,
  now = monotonicNow,
  sliceIterations = INITIAL_SLICE
} = {}) {
  if (birthdayBits < 1 || birthdayBits > MAX_BIRTHDAY_BITS) {
    throw new Error(`birthdayBits must be in 1..${MAX_BIRTHDAY_BITS}.`);
  }
  const hiMask = birthdayBits > 24 ? (1 << (birthdayBits - 24)) - 1 : 0;
  const loMask = birthdayBits >= 24 ? 0xffffff : (1 << birthdayBits) - 1;
  const scan = Math.ceil(4 * 2 ** (birthdayBits / 2));
  const slotBits = Math.min(23, birthdayBits, Math.max(8, Math.ceil(Math.log2(scan)) + 1));
  const slots = 1 << slotBits;
  const slotMask = slots - 1;
  // Direct-indexed u32 table (32 MiB max, matching Rust's `vec![u32::MAX; 1 << 23]`).
  // On slot collision we replace the occupant unconditionally and always
  // re-derive the displaced nonce's full birthday — no truncated-key break bug.
  const table = new Uint32Array(slots);
  table.fill(EMPTY_SLOT);
  const tableBytes = table.byteLength;
  const state = createSeedMidstate(seed32);
  const started = now();
  let hashes = 0;
  let slice = Math.max(1, sliceIterations);

  for (let nonce = 0; nonce < scan;) {
    if (signal && signal.aborted) return null;
    if (budgetMillis != null && now() - started >= budgetMillis) return null;
    const sliceEnd = Math.min(nonce + slice, scan);
    const sliceStart = now();
    const outcome = solveBondSlice(state, table, slotMask, hiMask, loMask, nonce, sliceEnd, seed32, pairDifficulty);
    if (typeof outcome === "object") {
      return { i: outcome.i, j: outcome.j, hashes: hashes + outcome.hashes, tableBytes };
    }
    hashes += outcome;
    nonce = sliceEnd;
    const elapsed = now() - sliceStart;
    if (elapsed > 0) {
      const scaled = Math.round((slice * chunkMillis) / elapsed);
      slice = Math.max(MIN_SLICE, Math.min(MAX_SLICE, scaled));
    }
    if (nonce < scan) await yieldTo();
  }
  return null;
}

/**
 * Mints a complete bond for `peerId` in the current bucket, retrying
 * fresh salts across collision-free instances. This is the one call a
 * transport needs; everything else here is its plumbing.
 */
export async function mintBond({
  epoch32,
  peerId,
  constants,
  nowMillis = Date.now(),
  maxSalts = 8,
  chunkMillis = 10,
  budgetMillis = null,
  signal = null,
  yieldTo = defaultYield
}) {
  const dayBucket = bondBucketForPeer(peerId, nowMillis, constants.BOND_LIFETIME);
  for (let salt = 0; salt < maxSalts; salt++) {
    if (signal && signal.aborted) return null;
    const seed = bondSeed(epoch32, dayBucket, salt, peerId);
    const solved = await solveBondProof(seed, constants.BOND_BIRTHDAY_BITS, constants.BOND_PAIR_DIFFICULTY, {
      chunkMillis, budgetMillis, signal, yieldTo
    });
    if (solved) {
      return {
        epochPrefix8: epoch32.subarray(0, 8),
        dayBucket,
        birthdayBits: constants.BOND_BIRTHDAY_BITS,
        pairDifficulty: constants.BOND_PAIR_DIFFICULTY,
        salt,
        i: solved.i,
        j: solved.j
      };
    }
  }
  return null;
}

/**
 * Full admission check for a decoded PMA1 against the verifier's own
 * epoch, constants, clock, and — critically — the peerId of the live
 * connection it arrived on. Returns { ok: true, expiresMillis } or
 * { ok: false, reason }.
 */
export function verifyBond(bond, {
  epoch32,
  previousEpoch32 = null,
  peerId,
  constants,
  nowMillis = Date.now()
}) {
  const prefixMatches = epoch => {
    for (let index = 0; index < 8; index++) if (epoch[index] !== bond.epochPrefix8[index]) return false;
    return true;
  };
  const epoch = prefixMatches(epoch32) ? epoch32
    : previousEpoch32 && prefixMatches(previousEpoch32) ? previousEpoch32
    : null;
  if (!epoch) return { ok: false, reason: "bond names an unknown epoch" };
  // A miner may hold weaker constants from a stale bootstrap; the
  // verifier's floor is what admission means here.
  if (bond.birthdayBits < constants.BOND_BIRTHDAY_BITS) return { ok: false, reason: "birthdayBits below floor" };
  if (bond.pairDifficulty < constants.BOND_PAIR_DIFFICULTY) return { ok: false, reason: "pairDifficulty below floor" };
  const lifetimeMillis = constants.BOND_LIFETIME * 1000;
  const bucketStart = bond.dayBucket * lifetimeMillis + bondPhaseMillis(peerId, constants.BOND_LIFETIME);
  const expiresMillis = bucketStart + lifetimeMillis + constants.BOND_OVERLAP * 1000;
  if (nowMillis >= expiresMillis) return { ok: false, reason: "bond expired" };
  if (bucketStart > nowMillis + constants.MAX_FUTURE_SKEW * 1000) return { ok: false, reason: "bond from the future" };
  const seed = bondSeed(epoch, bond.dayBucket, bond.salt, peerId);
  if (!verifyBondProof(seed, bond.i, bond.j, bond.birthdayBits, bond.pairDifficulty)) {
    return { ok: false, reason: "bond proof invalid for this peer" };
  }
  return { ok: true, expiresMillis };
}
