import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const cases = JSON.parse(readFileSync(resolve(here, "cases.json")));
const localPairs = [[0,1], [1,0], [0,2], [3,0], [1,4], [2,5], [4,5], [5,1]];
const quebecPairs = [
  [0,1],[1,0],[0,2],[2,3],[4,2],[9,10],[10,9],[3,4],
  [0,6],[5,0],[0,7],[9,11],[7,8],[6,22],[12,23],[17,18],
  [15,14],[14,12],[0,13],[12,9],[9,19],[9,20],[16,0],[0,9]
];
if (process.env.ROUTE_QUEBEC) {
  if (process.env.ROUTE_QUEBEC === "only") {
    for (const key of Object.keys(cases)) delete cases[key];
  }
  Object.assign(cases, JSON.parse(readFileSync(resolve(here, "quebec.json"))));
}
export const bundle = resolve(here, "../../examples/osm-geo/public/route.browser.js");

export function queries() {
  const result = [];
  const point = ([lat, lon]) => ({ lat, lon });
  for (const [region, points] of Object.entries(cases)) {
    const pairs = region === "quebec" ? quebecPairs : localPairs;
    for (const profile of ["car", "bike", "foot"]) {
      for (const [i, [a, b]] of pairs.entries()) {
        const args = { from: point(points[a]), to: point(points[b]), alternatives: 0 };
        for (const arm of [i % 2, 1 - i % 2]) {
          const path = region + "/" + (arm ? "shared" : "all/" + profile) + "/";
          result.push({ region, profile, i, arm, path, args });
        }
      }
    }
  }
  return result;
}
