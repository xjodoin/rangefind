import assert from "node:assert/strict";
import test from "node:test";
import { fetchTransport } from "../rust/rangefind/js/rangefind_wasm.mjs";

const url = "https://example.org/a";
const bytes = Uint8Array.from({ length: 16 }, (_, i) => i);

function server(override) {
  const calls = [];
  const read = fetchTransport(async (pack, init = {}) => {
    const range = init.headers?.Range;
    calls.push([pack, range]);
    const [, from, to] = /bytes=(\d+)-(\d+)/.exec(range).map(Number);
    if (override && from === 0 && to === 15) return override(calls.length);
    return new Response(bytes.slice(from, to + 1), {
      status: 206,
      headers: {
        "Content-Range": `bytes ${from}-${to}/16`,
        "Content-Length": String(to - from + 1)
      }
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

test("wasm does not fan out failed shared GETs and retries only transient statuses", async () => {
  {
    const { read, calls } = server(() => new Response(null, { status: 404 }));
    await assert.rejects(read(url, [[0, 8, 0, 16], [8, 8, 0, 16]], new Map()), /Range request failed/);
    assert.equal(calls.length, 1);
  }
  for (const status of [429, 502, 503, 504]) {
    const { read, calls } = server(() => new Response(null, { status, headers: { "Retry-After": "0" } }));
    await assert.rejects(read(url, [[0, 8, 0, 16], [8, 8, 0, 16]], new Map()), /Range request failed/);
    // All retries stay on the shared span — never fanned out into sub-ranges.
    assert.ok(calls.every(c => c[1] === "bytes=0-15"), `unexpected fan-out for ${status}: ${JSON.stringify(calls)}`);
    assert.equal(calls.length, 3);
  }
});

test("transient 503 recovers on retry", async () => {
  const { read, calls } = server(attempt => {
    if (attempt === 1) return new Response(null, { status: 503, headers: { "Retry-After": "0" } });
    return new Response(bytes, { status: 206, headers: { "Content-Range": "bytes 0-15/16", "Content-Length": "16" } });
  });
  const [res] = await read(url, [[0, 16]], new Map());
  assert.deepEqual(res, bytes);
  assert.equal(calls.length, 2);
});

test("non-Range HTTP 200 over salvage cap fails fast without retrying", async () => {
  let calls = 0;
  let cancelled = false;
  const start = performance.now();
  const read = fetchTransport(async () => {
    calls++;
    return {
      status: 200,
      ok: true,
      headers: new Map([["content-length", String(20 * 1024 * 1024)]]),
      body: { cancel: async () => { cancelled = true; } }
    };
  });
  await assert.rejects(read(url, [[0, 100]]), /HTTP 200/);
  assert.equal(calls, 1);
  assert.equal(cancelled, true);
  assert.ok(performance.now() - start < 200, "should not sleep on non-Range 200");
});

test("HTTP 206 validates Content-Range start and Content-Length", async () => {
  const wrongOffset = fetchTransport(async () => new Response(bytes.slice(0, 4), {
    status: 206,
    headers: { "Content-Range": "bytes 4-7/16", "Content-Length": "4" }
  }));
  await assert.rejects(wrongOffset(url, [[0, 4]]), /Range request failed/);

  const badLength = fetchTransport(async () => new Response(bytes.slice(0, 2), {
    status: 206,
    headers: { "Content-Range": "bytes 0-3/16", "Content-Length": "4" }
  }));
  await assert.rejects(badLength(url, [[0, 4]]), /truncated 206/);
});

test("AbortSignal cancels range fetches immediately", async () => {
  const controller = new AbortController();
  let calls = 0;
  const read = fetchTransport(async (_u, init) => {
    calls++;
    assert.equal(init.signal, controller.signal);
    return new Response(null, { status: 503, headers: { "Retry-After": "10" } });
  });
  controller.abort(new DOMException("cancelled", "AbortError"));
  await assert.rejects(read(url, [[0, 8]], undefined, controller.signal), err => err.name === "AbortError");
  assert.equal(calls, 0);
});
