// Dependency-free synchronous SHA-256 over byte arrays.
//
// PulseMesh needs SHA-256 in three places — proof-of-work mining and
// verification (protocol §5.3), topic shard selection (§5.2), and gossip
// message ids (§5.1) — and needs the same bytes in Node, browsers, and
// mobile JS hosts without an async boundary (WebCrypto's subtle.digest is
// async, which would poison the hot validation path). This is the plain
// FIPS 180-4 algorithm on 32-bit integer ops, which V8 and Hermes both JIT
// well; measured throughput is reported by scripts/pulsemesh_bench.mjs.

export const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
]);

const K = SHA256_K;
const TEXT_ENCODER = new TextEncoder();
const HEX_TABLE = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));
const scratchWords = new Uint32Array(64);
let scratchPadded = new Uint8Array(128);

export function sha256Into(input, out, length = input.length) {
  const bytes = input instanceof Uint8Array ? input : Uint8Array.from(input);
  const len = input instanceof Uint8Array ? length : bytes.length;
  // Padded message: data ‖ 0x80 ‖ zeros ‖ 64-bit big-endian bit length.
  const paddedLength = (((len + 8) >> 6) << 6) + 64;
  if (paddedLength > scratchPadded.length) {
    scratchPadded = new Uint8Array(paddedLength);
  }
  const padded = scratchPadded;
  if (len > 0) padded.set(len === bytes.length ? bytes : bytes.subarray(0, len), 0);
  padded[len] = 0x80;
  padded.fill(0, len + 1, paddedLength - 8);
  const bitLength = len * 8;
  const highBits = Math.floor(bitLength / 0x100000000);
  const lowBits = bitLength >>> 0;
  padded[paddedLength - 8] = (highBits >>> 24) & 0xff;
  padded[paddedLength - 7] = (highBits >>> 16) & 0xff;
  padded[paddedLength - 6] = (highBits >>> 8) & 0xff;
  padded[paddedLength - 5] = highBits & 0xff;
  padded[paddedLength - 4] = (lowBits >>> 24) & 0xff;
  padded[paddedLength - 3] = (lowBits >>> 16) & 0xff;
  padded[paddedLength - 2] = (lowBits >>> 8) & 0xff;
  padded[paddedLength - 1] = lowBits & 0xff;

  let h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a;
  let h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19;
  const w = scratchWords;

  for (let block = 0; block < paddedLength; block += 64) {
    for (let i = 0; i < 16; i++) {
      const o = block + i * 4;
      w[i] = (padded[o] << 24) | (padded[o + 1] << 16) | (padded[o + 2] << 8) | padded[o + 3];
    }
    for (let i = 16; i < 64; i++) {
      const a = w[i - 15];
      const b = w[i - 2];
      const s0 = ((a >>> 7) | (a << 25)) ^ ((a >>> 18) | (a << 14)) ^ (a >>> 3);
      const s1 = ((b >>> 17) | (b << 15)) ^ ((b >>> 19) | (b << 13)) ^ (b >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7;
    for (let i = 0; i < 64; i++) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const t1 = (h + S1 + ch + K[i] + w[i]) | 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) | 0;
      h = g; g = f; f = e; e = (d + t1) | 0;
      d = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    h0 = (h0 + a) | 0; h1 = (h1 + b) | 0; h2 = (h2 + c) | 0; h3 = (h3 + d) | 0;
    h4 = (h4 + e) | 0; h5 = (h5 + f) | 0; h6 = (h6 + g) | 0; h7 = (h7 + h) | 0;
  }

  out[0] = (h0 >>> 24) & 0xff; out[1] = (h0 >>> 16) & 0xff; out[2] = (h0 >>> 8) & 0xff; out[3] = h0 & 0xff;
  out[4] = (h1 >>> 24) & 0xff; out[5] = (h1 >>> 16) & 0xff; out[6] = (h1 >>> 8) & 0xff; out[7] = h1 & 0xff;
  out[8] = (h2 >>> 24) & 0xff; out[9] = (h2 >>> 16) & 0xff; out[10] = (h2 >>> 8) & 0xff; out[11] = h2 & 0xff;
  out[12] = (h3 >>> 24) & 0xff; out[13] = (h3 >>> 16) & 0xff; out[14] = (h3 >>> 8) & 0xff; out[15] = h3 & 0xff;
  out[16] = (h4 >>> 24) & 0xff; out[17] = (h4 >>> 16) & 0xff; out[18] = (h4 >>> 8) & 0xff; out[19] = h4 & 0xff;
  out[20] = (h5 >>> 24) & 0xff; out[21] = (h5 >>> 16) & 0xff; out[22] = (h5 >>> 8) & 0xff; out[23] = h5 & 0xff;
  out[24] = (h6 >>> 24) & 0xff; out[25] = (h6 >>> 16) & 0xff; out[26] = (h6 >>> 8) & 0xff; out[27] = h6 & 0xff;
  out[28] = (h7 >>> 24) & 0xff; out[29] = (h7 >>> 16) & 0xff; out[30] = (h7 >>> 8) & 0xff; out[31] = h7 & 0xff;
  return out;
}

export function sha256(input) {
  return sha256Into(input, new Uint8Array(32));
}

export function sha256Hex(input) {
  return toHex(sha256(input));
}

export function sha256Utf8(text) {
  return sha256(TEXT_ENCODER.encode(text));
}

export function toHex(bytes) {
  let out = "";
  for (let i = 0; i < bytes.length; i++) out += HEX_TABLE[bytes[i]];
  return out;
}

export function fromHex(hex) {
  const clean = String(hex || "");
  const out = new Uint8Array(clean.length >> 1);
  for (let i = 0; i < out.length; i++) {
    const o = i * 2;
    out[i] = parseInt(clean.slice(o, o + 2), 16);
  }
  return out;
}
