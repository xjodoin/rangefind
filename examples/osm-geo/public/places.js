// Keep bookmarks local. Persist a pin and display fields only, never an
// index ordinal (which can change on rebuild), routes or search history.
const storageKey = "rangefind.saved.v1";
export const filters = {
  wheelchair: "Wheelchair accessible", toiletsWheelchair: "Accessible toilets",
  contactless: "Contactless payment", internet: "Wi-Fi or internet",
  outdoorSeating: "Outdoor seating", reservation: "Reservations",
  takeaway: "Takeaway", delivery: "Delivery", driveThrough: "Drive-through"
};

function pin(place) {
  if (!Number.isFinite(place?.lat) || Math.abs(place.lat) > 90 ||
      !Number.isFinite(place.lon) || Math.abs(place.lon) > 180) return null;
  const copy = { lat: place.lat, lon: place.lon };
  for (const key of ["id", "name", "title", "type", "category", "address", "city", "country", "postcode"]) {
    if (typeof place[key] === "string") copy[key] = place[key].slice(0, 250);
  }
  if (!copy.name && !copy.title) copy.name = "Dropped pin";
  return copy;
}

export function placeKey(place) {
  return place.id || [place.lat, place.lon].join(",");
}

export function readSaved() {
  try {
    const places = JSON.parse(localStorage.getItem(storageKey) || "[]");
    return Array.isArray(places) ? places.map(pin).filter(Boolean) : [];
  } catch {
    return [];
  }
}

export function toggleSaved(place) {
  const item = pin(place);
  if (!item) throw new Error("Missing coordinates");
  const places = readSaved();
  const others = places.filter(entry => placeKey(entry) !== placeKey(item));
  const add = others.length === places.length;
  if (add) others.unshift(item);
  localStorage.setItem(storageKey, JSON.stringify(others));
  return add;
}

// Only the chosen coordinates leave the device. Drop any session parameters
// and fragments that may be in the current page URL.
export function pinLink(base, place) {
  const url = new URL(base);
  url.search = "";
  url.hash = "";
  url.searchParams.set("pin", [place.lat, place.lon].join(","));
  return url.href;
}

export function sharedPin(url) {
  const coords = new URL(url).searchParams.get("pin")?.split(",");
  if (coords?.length !== 2 || !coords.every(n => n.trim())) return null;
  return pin({ lat: Number(coords[0]), lon: Number(coords[1]), name: "Shared pin" });
}
