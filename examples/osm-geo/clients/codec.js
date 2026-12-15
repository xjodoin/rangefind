import { pushVarint, readVarint } from "./binary.js";
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function assertMagic(bytes, magic, message) {
  for (let i = 0; i < magic.length; i++) {
    if (bytes[i] !== magic[i]) throw new Error(message);
  }
}

export function pushUtf8(out, value) {
  const bytes = textEncoder.encode(String(value || ""));
  pushVarint(out, bytes.length);
  for (const byte of bytes) out.push(byte);
}

export function readUtf8(bytes, state) {
  const len = readVarint(bytes, state);
  const start = state.pos;
  state.pos += len;
  return textDecoder.decode(bytes.subarray(start, state.pos));
}
