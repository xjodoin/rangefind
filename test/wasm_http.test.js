import assert from "node:assert/strict";
import test from "node:test";
import { fetchTransport } from "../rust/rangefind/js/rangefind_wasm.mjs";

const url = "https://example.org/a";
const bytes = Uint8Array.from({ length: 16 }, (_, i) => i);
function server(override) {
  const calls = [];
  const read = fetchTransport(async (pack, { headers }) => {
    calls.push([pack, headers.Range]);
    const [, from, to] = /bytes=(\d+)-(\d+)/.exec(headers.Range).map(Number);
    if (override && from === 0 && to === 15) return override();
    return new Response(bytes.slice(from, to + 1), {
      status: 206,
      headers: { "Content-Range": `bytes ${from}-${to}/16` }
    });
  });
  return { calls, read };
}

test("wasm shares spans within one poll and preserves reply order and duplicates", async () => {
  const { read, calls } = server();
  const poll = new Map();
  const [first, second] = await Promise.all([
    read(url, [[11, 5, 0, 16], [0, 5, 0, 16], [0, 5, 0, 16]], poll),
    read(url, [[4, 6, 0, 16]], poll)
  ]);
  assert.deepEqual(first, [bytes.slice(11), bytes.slice(0, 5), bytes.slice(0, 5)]);
  assert.deepEqual(second, [bytes.slice(4, 10)]);
  assert.deepEqual(calls, [[url, "bytes=0-15"]]);
  await read(url + "2", [[0, 5, 0, 16]], poll);
  await read(url, [[0, 5, 0, 16]], new Map());
  await read(url, [[0, 5]]);
  assert.deepEqual(calls.slice(1), [[url + "2", "bytes=0-15"], [url, "bytes=0-15"], [url, "bytes=0-4"]]);
});

for (const status of [413, 416, 206]) {
  test(`wasm retries exact ranges for ${status === 206 ? "truncated data" : status}`, async () => {
    const { read, calls } = server(() => new Response(bytes.slice(0, 5), { status }));
    const result = await read(url, [[0, 8, 0, 16], [8, 8, 0, 16]], new Map());
    assert.deepEqual(result, [bytes.slice(0, 8), bytes.slice(8)]);
    assert.deepEqual(calls.map(x => x[1]), ["bytes=0-15", "bytes=0-7", "bytes=8-15"]);
  });
}

test("wasm does not multiply failures for a shared GET", async () => {
  for (const status of [404, 429, 503]) {
    const { read, calls } = server(() => new Response(null, { status }));
    await assert.rejects(read(url, [[0, 8, 0, 16], [8, 8, 0, 16]], new Map()), /Range request failed/);
    assert.equal(calls.length, 1);
  }
});
