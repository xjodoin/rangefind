import { test } from "node:test";
import assert from "node:assert/strict";
import { pinLink, placeKey, readSaved, sharedPin, toggleSaved } from "../examples/osm-geo/public/places.js";

test("pin links preserve coordinates without sharing current session or private fields", () => {
  const link = pinLink("https://rangefind.dev/map/?keeper=private#route", {
    lat: 45.5, lon: -73.5, name: "Home", address: "123 Example"
  });
  assert.equal(link, "https://rangefind.dev/map/?pin=45.5%2C-73.5");
  assert.deepEqual(sharedPin(link), { lat: 45.5, lon: -73.5, name: "Shared pin" });
  for (const value of ["", "0", "1,2,3", ",2", "1,NaN", "91,0", "0,-181"]) {
    assert.equal(sharedPin("https://rangefind.dev/map/?pin=" + value), null);
  }
});

test("saved places retain pins across rebuilds and never persist route or index state", () => {
  const original = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  let stored = "invalid";
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: {
    getItem: () => stored, setItem: (_, value) => { stored = value; }
  } });
  try {
    assert.deepEqual(readSaved(), []);
    const item = { lat: 0, lon: 1, id: "node/123", name: "Cafe" };
    assert.equal(toggleSaved({ ...item, index: 123, detailsPending: true, route: [1, 2] }), true);
    assert.deepEqual(readSaved(), [item]);
    assert.equal(toggleSaved({ ...item, lat: 0.01, index: 765 }), false);
    assert.deepEqual(readSaved(), []);
    assert.notEqual(placeKey({ lat: 0, lon: 0 }), placeKey({ lat: 0, lon: 1 }));
    assert.throws(() => toggleSaved({ lat: 100, lon: 0 }));
  } finally {
    if (original) Object.defineProperty(globalThis, "localStorage", original);
    else delete globalThis.localStorage;
  }
});
