//! Pure helpers from `query.js`: intent parsing, shard geometry, response
//! shaping, street/civic collapsing and suggestion structuring.

use std::cmp::Ordering;

use serde_json::{json, Value};

use super::deps::{fold, fold_value, lookup_category, lookup_category_fuzzy, within_one_edit, CategoryIntent, CategoryLexicon};
use super::host::{shard_id, Ctx, ExactAuthority, Locality};
use super::js::*;
use crate::util::jsstr::cmp16;

pub const LOCALITY_CONNECTORS: &[&str] = &["a", "around", "dans", "de", "du", "in", "near", "pres"];
pub const POSTCODE_AUTHORITY_WEIGHT: f64 = 5_000_000.0;
pub const LOCALITY_TYPES: &[&str] = &["city", "town", "municipality", "village", "hamlet"];
pub const STREET_DESIGNATORS: &[&str] = &[
    "allee", "avenue", "boulevard", "chemin", "cote", "cour", "impasse", "montee", "parkway", "place", "rang", "route", "rue", "terrasse",
    "court", "drive", "highway", "lane", "road", "street",
    "bd", "boul", "blvd", "ave", "rd", "hwy", "pkwy",
];
pub const DEFAULT_REVERSE_GEOCODE_RADIUS_METERS: f64 = 5000.0;
pub const DEFAULT_REVERSE_LOCALITY_RADIUS_METERS: f64 = 30000.0;
pub const MAX_REVERSE_GEOCODE_RESULTS: f64 = 25.0;
pub const NEARBY_SUFFIXES: &[&str] =
    &["near me", "nearby", "around me", "close by", "close to me", "pres de moi", "autour de moi", "a proximite", "proche", "proches"];
pub const NEARBY_PREFIXES: &[&str] =
    &["nearby", "nearest", "closest", "near me", "around me", "pres de moi", "proche"];
pub const NEARBY_CATEGORY_RADII_METERS: [f64; 2] = [10000.0, 50000.0];
pub const NEAR_TEXT_RADIUS_METERS: f64 = 50000.0;
pub const WEAK_LOCALITY_ANCHOR_METERS: f64 = 100000.0;

pub fn near_text_boost() -> Value {
    json!({ "weight": 2, "pivotMeters": 2000 })
}

pub fn is_locality_type(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::String(text)) if LOCALITY_TYPES.contains(&text.as_str()))
}

pub fn is_street_designator(token: &str) -> bool {
    STREET_DESIGNATORS.contains(&token)
}

/// `{ ...obj }` with the given entries assigned in order.
pub fn with(base: &Value, entries: Vec<(&str, Value)>) -> Value {
    let mut out = spread(base);
    for (key, value) in entries {
        out.insert(key.to_string(), value);
    }
    Value::Object(out)
}

/// `{ ...obj, ...entries }` reusing `base` (no copy of the untouched keys).
pub fn set(base: Value, entries: Vec<(&str, Value)>) -> Value {
    let mut out = match base {
        Value::Object(map) => map,
        _ => Obj::new(),
    };
    for (key, value) in entries {
        out.insert(key.to_string(), value);
    }
    Value::Object(out)
}

/// `{ ...response, stats: { ...(response.stats || {}), ...entries } }`
/// reusing `response`.
pub fn set_stats(response: Value, entries: Vec<(&str, Value)>) -> Value {
    let mut out = match response {
        Value::Object(map) => map,
        _ => Obj::new(),
    };
    let mut stats = match out.get_mut("stats") {
        Some(value) if truthy_value(value) => match std::mem::take(value) {
            Value::Object(map) => map,
            other => spread(&other),
        },
        _ => Obj::new(),
    };
    for (key, value) in entries {
        stats.insert(key.to_string(), value);
    }
    out.insert("stats".into(), Value::Object(stats));
    Value::Object(out)
}

/// `{ ...obj, key: undefined }` (the key disappears from JSON).
pub fn without(base: &Value, keys: &[&str]) -> Value {
    let mut out = spread(base);
    for key in keys {
        out.remove(*key);
    }
    Value::Object(out)
}

/// `{ ...(response.stats || {}) }`.
pub fn stats_of(response: &Value) -> Obj {
    match field(response, "stats") {
        Some(value) if truthy_value(value) => spread(value),
        _ => Obj::new(),
    }
}

pub fn truthy_value(value: &Value) -> bool {
    crate::util::json::truthy(value)
}

/// `{ ...response, stats: { ...(response.stats || {}), ...entries } }`.
pub fn with_stats(response: &Value, entries: Vec<(&str, Value)>) -> Value {
    let mut stats = stats_of(response);
    for (key, value) in entries {
        stats.insert(key.to_string(), value);
    }
    with(response, vec![("stats", Value::Object(stats))])
}

/// `response.results || []`.
pub fn results_of(response: &Value) -> Vec<Value> {
    match field(response, "results") {
        Some(Value::Array(items)) => items.clone(),
        _ => Vec::new(),
    }
}

/// `response.results.length` (0 when missing).
pub fn results_len(response: &Value) -> usize {
    field(response, "results").and_then(Value::as_array).map(Vec::len).unwrap_or(0)
}

pub fn strings(values: &[String]) -> Value {
    Value::Array(values.iter().map(|value| Value::String(value.clone())).collect())
}

pub fn sorted16(mut values: Vec<String>) -> Vec<String> {
    values.sort_by(|a, b| cmp16(a, b));
    values
}

/// `result.name || result.title`.
pub fn name_or_title(result: &Value) -> Option<&Value> {
    let name = field(result, "name");
    if is_truthy(name) {
        name
    } else {
        field(result, "title")
    }
}

// ------------------------------------------------------------ coordinates

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LatLon {
    pub lat: f64,
    pub lon: f64,
}

impl LatLon {
    pub fn to_json(self) -> Value {
        json!({ "lat": num(self.lat), "lon": num(self.lon) })
    }

    pub fn near(self, radius: Option<f64>) -> Value {
        let mut out = Obj::new();
        out.insert("lat".into(), num(self.lat));
        out.insert("lon".into(), num(self.lon));
        if let Some(radius) = radius {
            out.insert("radiusMeters".into(), num(radius));
        }
        Value::Object(out)
    }

    pub fn label(self) -> String {
        format!("{}, {}", to_fixed(self.lat, 6), to_fixed(self.lon, 6))
    }
}

/// `parseCoordinateIntent(value)`.
pub fn parse_coordinate_intent(value: &str) -> Option<LatLon> {
    let (lat, lon) = match_decimal_coordinates(value)?;
    let lat = parse_number_text(&lat);
    let lon = parse_number_text(&lon);
    if !lat.is_finite() || !lon.is_finite() || !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
        return None;
    }
    Some(LatLon { lat, lon })
}

pub fn coordinate_response(coordinate: LatLon, params: &Value, stats: &Obj, lane: &str) -> Value {
    let label = coordinate.label();
    let mut out_stats = stats.clone();
    out_stats.insert("plannerLane".into(), json!(lane));
    out_stats.insert("shardsQueried".into(), num(number_or(stats.get("shardsQueried"), 0.0)));
    json!({
        "total": 1,
        "page": 1,
        "size": num(number_or(field(params, "size"), 10.0)),
        "approximate": false,
        "results": [{
            "id": format!("coordinate:{},{}", number_to_string(coordinate.lat), number_to_string(coordinate.lon)),
            "name": label,
            "title": label,
            "address": label,
            "category": "place",
            "type": "coordinate",
            "lat": num(coordinate.lat),
            "lon": num(coordinate.lon),
            "distanceMeters": 0
        }],
        "resolvedQuery": label,
        "stats": Value::Object(out_stats)
    })
}

pub fn haversine_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    crate::geo::tree::haversine_meters(lat1, lon1, lat2, lon2)
}

/// `nearAnchor(params)`.
pub fn near_anchor(params: &Value) -> Option<LatLon> {
    let near = field(params, "near");
    let lat = number(near.and_then(|near| field(near, "lat")));
    let lon = number(near.and_then(|near| field(near, "lon")));
    (lat.is_finite() && lon.is_finite()).then_some(LatLon { lat, lon })
}

fn box_numbers(viewport: &Value) -> [f64; 4] {
    [
        number(field(viewport, "minLat")),
        number(field(viewport, "maxLat")),
        number(field(viewport, "minLon")),
        number(field(viewport, "maxLon")),
    ]
}

/// `viewportAnchor(box)`.
pub fn viewport_anchor(viewport: Option<&Value>) -> Option<LatLon> {
    let viewport = viewport.filter(|v| truthy_value(v))?;
    let [min_lat, max_lat, min_lon, max_lon] = box_numbers(viewport);
    if ![min_lat, max_lat, min_lon, max_lon].iter().all(|v| v.is_finite()) || min_lat > max_lat {
        return None;
    }
    let mut lon = if min_lon <= max_lon { (min_lon + max_lon) / 2.0 } else { (min_lon + max_lon + 360.0) / 2.0 };
    if lon > 180.0 {
        lon -= 360.0;
    }
    Some(LatLon { lat: (min_lat + max_lat) / 2.0, lon })
}

/// `shard.bbox.map(Number)` when it is a 4-element array of finite numbers.
pub fn bbox_numbers(bbox: Option<&Value>) -> Option<[f64; 4]> {
    let items = bbox?.as_array()?;
    if items.len() != 4 {
        return None;
    }
    let values = [to_n(&items[0]), to_n(&items[1]), to_n(&items[2]), to_n(&items[3])];
    values.iter().all(|v| v.is_finite()).then_some(values)
}

fn to_n(value: &Value) -> f64 {
    crate::util::json::to_number(value)
}

/// `bboxContainsPoint(bbox, lat, lon)`.
pub fn bbox_contains_point(bbox: Option<&Value>, lat: f64, lon: f64) -> bool {
    let Some(bbox) = bbox.and_then(Value::as_array) else { return false };
    if bbox.len() != 4 {
        return false;
    }
    let values = [to_n(&bbox[0]), to_n(&bbox[1]), to_n(&bbox[2]), to_n(&bbox[3])];
    bbox_numbers_contain(values, lat, lon)
}

pub fn bbox_numbers_contain(values: [f64; 4], lat: f64, lon: f64) -> bool {
    let [min_lat, min_lon, max_lat, max_lon] = values;
    if !values.iter().all(|v| v.is_finite()) {
        return false;
    }
    if lat < min_lat || lat > max_lat {
        return false;
    }
    if min_lon <= max_lon {
        lon >= min_lon && lon <= max_lon
    } else {
        lon >= min_lon || lon <= max_lon
    }
}

/// `anchorCoverageShards(engine, anchor)`.
pub fn anchor_coverage_shards(ctx: &Ctx<'_>, anchor: LatLon) -> Vec<String> {
    sorted16(
        ctx.shard_descriptors()
            .into_iter()
            .filter(|shard| bbox_contains_point(shard.get("bbox"), anchor.lat, anchor.lon))
            .map(shard_id)
            .collect(),
    )
}

/// `explicitShardScope(params)`.
pub fn explicit_shard_scope(params: &Value) -> Vec<String> {
    match field(params, "shards") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items.iter().map(|item| js_string(Some(item))).collect(),
        Some(other) => vec![js_string(Some(other))],
    }
}

/// `shardScopeSupportsFeature(engine, shards, feature)`.
pub fn shard_scope_supports_feature(ctx: &Ctx<'_>, shards: &[String], feature: &str) -> bool {
    if ctx.manifest_features().get(feature) == Some(&Value::Bool(true)) {
        return true;
    }
    if shards.is_empty() {
        return false;
    }
    let descriptors = ctx.shard_descriptors();
    let mut selected: Vec<usize> = Vec::new();
    let mut resolved = 0;
    for scope in shards {
        if let Some(position) = descriptors.iter().position(|shard| &shard_id(shard) == scope) {
            if !selected.contains(&position) {
                selected.push(position);
            }
            resolved += 1;
            continue;
        }
        let mut matched = false;
        for (position, shard) in descriptors.iter().enumerate() {
            let groups = shard.get("groups").and_then(Value::as_array);
            if groups.map(|groups| groups.iter().any(|group| &js_string(Some(group)) == scope)).unwrap_or(false) {
                if !selected.contains(&position) {
                    selected.push(position);
                }
                matched = true;
            }
        }
        if matched {
            resolved += 1;
        }
    }
    resolved == shards.len()
        && !selected.is_empty()
        && selected.iter().all(|&position| at(at(descriptors[position], "features"), feature) == &Value::Bool(true))
}

/// `viewportCoverageShards(engine, box)`.
pub fn viewport_coverage_shards(ctx: &Ctx<'_>, viewport: Option<&Value>) -> Vec<String> {
    let Some(viewport) = viewport.filter(|v| truthy_value(v)) else { return Vec::new() };
    let [min_lat, max_lat, min_lon, max_lon] = box_numbers(viewport);
    if ![min_lat, max_lat, min_lon, max_lon].iter().all(|v| v.is_finite()) || min_lat > max_lat {
        return Vec::new();
    }
    let intervals = |left: f64, right: f64| if left <= right { vec![(left, right)] } else { vec![(left, 180.0), (-180.0, right)] };
    let requested = intervals(min_lon, max_lon);
    sorted16(
        ctx.shard_descriptors()
            .into_iter()
            .filter(|shard| {
                let Some([s_min_lat, s_min_lon, s_max_lat, s_max_lon]) = bbox_numbers(shard.get("bbox")) else { return false };
                if s_max_lat < min_lat || s_min_lat > max_lat {
                    return false;
                }
                requested.iter().any(|(left, right)| intervals(s_min_lon, s_max_lon).iter().any(|(sl, sr)| sr >= left && sl <= right))
            })
            .map(shard_id)
            .collect(),
    )
}

/// `anchorRadiusCoverageShards(engine, anchor, radiusMeters)`.
pub fn anchor_radius_coverage_shards(ctx: &Ctx<'_>, anchor: LatLon, radius_meters: f64) -> Vec<String> {
    let angular = |left: f64, right: f64| {
        let distance = (left - right).abs() % 360.0;
        js_min(distance, 360.0 - distance)
    };
    sorted16(
        ctx.shard_descriptors()
            .into_iter()
            .filter(|shard| {
                let Some(bbox) = bbox_numbers(shard.get("bbox")) else { return false };
                let [min_lat, min_lon, max_lat, max_lon] = bbox;
                let lat = js_max(min_lat, js_min(max_lat, anchor.lat));
                let mut lon = anchor.lon;
                if !bbox_contains_point(shard.get("bbox"), lat, anchor.lon) {
                    lon = if angular(anchor.lon, min_lon) <= angular(anchor.lon, max_lon) { min_lon } else { max_lon };
                }
                haversine_meters(anchor.lat, anchor.lon, lat, lon) <= radius_meters
            })
            .map(shard_id)
            .collect(),
    )
}

// ------------------------------------------------------------ intents

/// `parseOsmQueryIntent(value, lexicon)`.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryIntent {
    pub category: CategoryIntent,
    pub locality: String,
    /// `"category-locality"` or `"locality-category"`.
    pub order: &'static str,
    /// `connector` (only set for category-locality).
    pub connector: Option<bool>,
}

impl QueryIntent {
    pub fn has_connector(&self) -> bool {
        self.connector == Some(true)
    }

    pub fn to_json(&self) -> Value {
        let mut out = Obj::new();
        out.insert("category".into(), self.category.to_json());
        out.insert("locality".into(), Value::String(self.locality.clone()));
        out.insert("order".into(), json!(self.order));
        if let Some(connector) = self.connector {
            out.insert("connector".into(), Value::Bool(connector));
        }
        Value::Object(out)
    }
}

/// Longest-match multi-word category intent parser (1–3 tokens at head or
/// tail), with fuzzy fallback when exact lookup fails.
/// Categories that are administrative/ecclesiastical boundaries or generic
/// residential buildings and routinely hijack landmark queries like
/// `"Eiffel Tower Paris"` or `"Sydney Opera House"`.
const NON_INTENT_CATEGORY_TYPES: &[&str] = &["parish", "house"];

fn safe_exact_category(lexicon: &CategoryLexicon, surface: &str) -> Option<CategoryIntent> {
    lookup_category(lexicon, surface).filter(|m| !NON_INTENT_CATEGORY_TYPES.contains(&m.type_.as_str()))
}

fn safe_fuzzy_category(lexicon: &CategoryLexicon, surface: &str) -> Option<CategoryIntent> {
    lookup_category_fuzzy(lexicon, surface).filter(|m| {
        !NON_INTENT_CATEGORY_TYPES.contains(&m.type_.as_str())
            && crate::osm::category_lexicon::OSM_CANONICAL_TYPES.contains(&m.type_.as_str())
    })
}

pub fn parse_osm_query_intent(value: &str, lexicon: &CategoryLexicon) -> Option<QueryIntent> {
    let surface = trim(value);
    let tokens = split_ws(surface);
    if tokens.len() < 2 {
        return None;
    }
    let civic_address = has_house_number(surface);
    let is_street_word = |token: &str| {
        let f = fold(token);
        is_street_designator(&f)
            || matches!(
                f.as_str(),
                "via" | "viale" | "calle" | "rua" | "corso" | "strasse" | "straße" | "straat" | "platz" | "piazza" | "gasse" | "weg"
            )
    };
    let try_head = |allow_fuzzy: bool| -> Option<QueryIntent> {
        let max_len = 3.min(tokens.len() - 1);
        for cat_len in (1..=max_len).rev() {
            let phrase = tokens[..cat_len].join(" ");
            let matched = safe_exact_category(lexicon, &phrase).or_else(|| {
                if allow_fuzzy && cat_len == 1 && !is_street_word(tokens[0]) {
                    safe_fuzzy_category(lexicon, tokens[0])
                } else {
                    None
                }
            });
            if let Some(category) = matched {
                let mut locality_tokens: Vec<&str> = tokens[cat_len..].to_vec();
                let mut connector = false;
                while let Some(first) = locality_tokens.first() {
                    if !LOCALITY_CONNECTORS.contains(&fold(first).as_str()) {
                        break;
                    }
                    locality_tokens.remove(0);
                    connector = true;
                }
                if locality_tokens.is_empty() {
                    continue;
                }
                return Some(QueryIntent {
                    category,
                    locality: locality_tokens.join(" "),
                    order: "category-locality",
                    connector: Some(connector),
                });
            }
        }
        None
    };
    let try_tail = |allow_fuzzy: bool| -> Option<QueryIntent> {
        let max_len = 3.min(tokens.len() - 1);
        for cat_len in (1..=max_len).rev() {
            let split = tokens.len() - cat_len;
            let phrase = tokens[split..].join(" ");
            let matched = safe_exact_category(lexicon, &phrase).or_else(|| {
                if allow_fuzzy
                    && cat_len == 1
                    && !is_street_word(tokens[split])
                    && fold(tokens[split]).chars().count() >= 5
                {
                    safe_fuzzy_category(lexicon, tokens[split])
                } else {
                    None
                }
            });
            if let Some(category) = matched {
                let locality = tokens[..split].join(" ");
                if !locality.is_empty() {
                    return Some(QueryIntent { category, locality, order: "locality-category", connector: None });
                }
            }
        }
        None
    };
    try_head(false)
        .or_else(|| try_tail(false))
        .or_else(|| (!civic_address).then(|| try_head(true).or_else(|| try_tail(true))).flatten())
}

/// Nearby category intent parser: supports suffix (`"cafe near me"`), prefix
/// (`"nearby pharmacy"`, `"nearest cafe"`), and fuzzy fallback (`"restaraunt near me"`).
pub fn parse_nearby_category_intent(value: &str, lexicon: &CategoryLexicon) -> Option<CategoryIntent> {
    let mut normalized = fold(value);
    if normalized.is_empty() {
        return None;
    }
    for suffix in NEARBY_SUFFIXES {
        if normalized == *suffix {
            return None;
        }
        if let Some(stem) = normalized.strip_suffix(suffix).and_then(|s| s.strip_suffix(' ')) {
            normalized = trim(stem).to_string();
            return safe_exact_category(lexicon, &normalized).or_else(|| safe_fuzzy_category(lexicon, &normalized));
        }
    }
    for prefix in NEARBY_PREFIXES {
        if normalized == *prefix {
            return None;
        }
        if let Some(rest) = normalized.strip_prefix(prefix).and_then(|s| s.strip_prefix(' ')) {
            normalized = trim(rest).to_string();
            return safe_exact_category(lexicon, &normalized).or_else(|| safe_fuzzy_category(lexicon, &normalized));
        }
    }
    safe_exact_category(lexicon, &normalized)
}

pub fn within_one_folded_edit(left: Option<&Value>, right: &str) -> bool {
    let left = fold_value(left);
    let right = fold(right);
    !left.is_empty() && !right.is_empty() && within_one_edit(&left, &right)
}

/// `exactAuthorityFromLookup(lookup, surface)`.
pub fn exact_authority_from_lookup(lookup: &Value, surface: &str) -> Option<ExactAuthority> {
    let key = fold(surface);
    let matches: Vec<&Value> = match field(lookup, "matches") {
        Some(Value::Array(items)) => items.iter().filter(|item| fold_value(field(item, "text")) == key).collect(),
        _ => Vec::new(),
    };
    if matches.is_empty() {
        return None;
    }
    let weight = |item: &Value| number_or(field(item, "weight"), 0.0);
    let best_weight = matches.iter().map(|item| weight(item)).fold(f64::NEG_INFINITY, js_max);
    let best: Vec<&Value> = matches.into_iter().filter(|item| weight(item) == best_weight).collect();
    let first = best.first()?;
    let mut unique: Vec<&Value> = Vec::new();
    for item in &best {
        if let Some(Value::Array(shards)) = field(item, "shards") {
            for shard in shards {
                if !unique.iter().any(|seen| same_value_zero(seen, shard)) {
                    unique.push(shard);
                }
            }
        }
    }
    let mut shards: Vec<String> = unique.into_iter().map(|shard| js_string(Some(shard))).collect();
    shards.sort_by(|a, b| cmp16(a, b));
    shards.truncate(8);
    Some(ExactAuthority {
        shards,
        text: field(first, "text").cloned().unwrap_or(Value::Null),
        count: best.iter().map(|item| number_or(field(item, "count"), 0.0)).fold(f64::NEG_INFINITY, js_max),
        weight: best_weight,
    })
}

/// `SameValueZero` for JSON values used as `Set`/`Map` keys (objects never
/// compare equal, as they are distinct identities in JS).
pub fn same_value_zero(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Object(_), _) | (_, Value::Object(_)) | (Value::Array(_), _) | (_, Value::Array(_)) => false,
        _ => left == right,
    }
}

pub fn result_matches_locality(result: &Value, surface: &str) -> bool {
    let expected = fold(surface);
    if expected.is_empty() {
        return false;
    }
    ["city", "district", "suburb", "county", "state"].iter().any(|key| fold_value(field(result, key)) == expected)
}

pub fn compact_fold(value: &str) -> String {
    fold(value).replace(' ', "")
}

pub fn compact_fold_value(value: Option<&Value>) -> String {
    compact_fold(&js_string_or_empty(value))
}

/// `resultNameMatchesSurface(result, surface, allowTypo)`.
pub fn result_name_matches_surface(result: &Value, surface: &str, allow_typo: bool) -> bool {
    let folded = fold(surface);
    let expected: Vec<&str> = split_non_alnum(&folded).into_iter().filter(|token| len16(token) >= 3).collect();
    if expected.is_empty() {
        return false;
    }
    let name = fold_value(name_or_title(result));
    let actual = alnum_tokens(&name);
    expected
        .iter()
        .all(|token| actual.iter().any(|word| word.contains(token) || token.contains(word) || (allow_typo && within_one_edit(word, token))))
}

pub fn is_geo_text_sort_budget_error(error: &crate::error::Error) -> bool {
    error.code() == Some("RANGEFIND_GEO_TEXT_SORT_BUDGET") || error.message().contains("geoTextSortMaxDf")
}

pub fn locality_radius_meters(type_: Option<&Value>) -> f64 {
    match type_.and_then(Value::as_str) {
        Some("postal_code") => 5000.0,
        Some("city") => 30000.0,
        Some("town") | Some("municipality") => 10000.0,
        Some("village") => 7000.0,
        _ => 5000.0,
    }
}

pub fn type_priority(type_: Option<&Value>) -> f64 {
    match type_.and_then(Value::as_str) {
        Some("city") => 5.0,
        Some("town") => 4.0,
        Some("municipality") => 3.0,
        Some("village") => 2.0,
        Some("hamlet") => 1.0,
        _ => 0.0,
    }
}

/// `possibleLocalityQuery(value, lexicon)`.
pub fn possible_locality_query(value: &str, lexicon: &CategoryLexicon) -> bool {
    let normalized = fold(trim(value));
    let tokens: Vec<&str> = normalized.split(' ').filter(|t| !t.is_empty()).collect();
    !tokens.is_empty() && tokens.len() <= 4 && !tokens.iter().any(|t| has_ascii_digit(t)) && lookup_category(lexicon, &normalized).is_none()
}

/// `hasHouseNumber(value)`.
pub fn has_house_number(value: &str) -> bool {
    split_house_number_tokens(trim(value)).into_iter().any(is_house_number_token)
}

pub struct StreetSurface {
    pub text: String,
    pub key: String,
}

/// `streetLocalitySurface(value)`.
pub fn street_locality_surface(value: &str) -> Option<StreetSurface> {
    let without_number = strip_leading_house_number(value);
    let comma = without_number.find(',')?;
    if comma == 0 || comma == without_number.len() - 1 {
        return None;
    }
    let street = trim(&without_number[..comma]);
    let locality = trim(&without_number[comma + 1..]);
    let folded = fold(street);
    if !folded.split(' ').filter(|t| !t.is_empty()).any(is_street_designator) {
        return None;
    }
    let text = format!("{street}, {locality}");
    let key = fold(&text);
    Some(StreetSurface { text, key })
}

// ------------------------------------------------------------ responses

/// `mergeRuntimeTraces(...values)`.
pub fn merge_runtime_traces(values: &[Option<&Value>]) -> Option<Value> {
    let traces: Vec<&Value> = values
        .iter()
        .flatten()
        .copied()
        .filter(|trace| field(trace, "spans").and_then(Value::as_array).map(|spans| !spans.is_empty()).unwrap_or(false))
        .collect();
    match traces.len() {
        0 => return None,
        1 => return Some(traces[0].clone()),
        _ => {}
    }
    struct Span {
        name: Value,
        count: f64,
        total_ms: f64,
        max_ms: f64,
        bytes: f64,
    }
    let mut spans: Vec<Span> = Vec::new();
    for trace in &traces {
        for span in field(trace, "spans").and_then(Value::as_array).into_iter().flatten() {
            let name = field(span, "name").cloned().unwrap_or(Value::Null);
            let position = match spans.iter().position(|current| same_value_zero(&current.name, &name)) {
                Some(position) => position,
                None => {
                    spans.push(Span { name, count: 0.0, total_ms: 0.0, max_ms: 0.0, bytes: 0.0 });
                    spans.len() - 1
                }
            };
            let current = &mut spans[position];
            current.count += number_or(field(span, "count"), 0.0);
            current.total_ms += number_or(field(span, "totalMs"), 0.0);
            current.max_ms = js_max(current.max_ms, number_or(field(span, "maxMs"), 0.0));
            current.bytes += number_or(field(span, "bytes"), 0.0);
        }
    }
    spans.sort_by(|left, right| {
        let delta = right.total_ms - left.total_ms;
        if delta != 0.0 && !delta.is_nan() {
            return if delta < 0.0 { Ordering::Less } else { Ordering::Greater };
        }
        cmp16(&js_string(Some(&left.name)), &js_string(Some(&right.name)))
    });
    let total_ms = traces.iter().map(|trace| number_or(field(trace, "totalMs"), 0.0)).sum::<f64>();
    let total_bytes = spans.iter().map(|span| if span.bytes > 0.0 { span.bytes } else { 0.0 }).sum::<f64>();
    let spans: Vec<Value> = spans
        .into_iter()
        .map(|span| {
            let mut out = Obj::new();
            out.insert("name".into(), span.name);
            out.insert("count".into(), num(span.count));
            out.insert("totalMs".into(), num(span.total_ms));
            out.insert("maxMs".into(), num(span.max_ms));
            if span.bytes > 0.0 {
                out.insert("bytes".into(), num(span.bytes));
            }
            Value::Object(out)
        })
        .collect();
    Some(json!({ "totalMs": num(total_ms), "totalBytes": num(total_bytes), "spans": spans }))
}

pub fn trace_of(response: &Value) -> Option<&Value> {
    field(response, "stats").and_then(|stats| field(stats, "trace"))
}

/// Match only a complete alias retained on the hydrated document.
pub fn exact_alias<'a>(result: &'a Value, key: &str) -> Option<&'a str> {
    if key.is_empty() {
        return None;
    }
    result["aliases"].as_array()?.iter().filter_map(Value::as_str).find(|text| fold(text) == key)
}

/// Keep token order and non-Latin letters when comparing street names.
pub fn street_identity(value: &str) -> String {
    let text = fold(value);
    if text.is_ascii() && !text.is_empty() {
        crate::authority::normalize_address_key(&text)
    } else {
        text
    }
}

fn osm_id(row: &Value, prefix: &str) -> bool {
    row["id"].as_str().and_then(|id| id.strip_prefix(prefix))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
}

// Named businesses need more than a shared address: verify the same name,
// category, type, locality, compatible contact data and node/way pairing.
fn same_site(row: &Value, other: &Value, named_pair: bool, both_civic: bool) -> bool {
    if named_pair {
        if !matches!(row["category"].as_str(), Some("amenity" | "shop" | "tourism" | "office" | "leisure" | "craft"))
            || row["category"] != other["category"]
            || !is_truthy(row.get("type")) || row["type"] != other["type"]
            || fold_value(row.get("name")).is_empty() || fold_value(row.get("name")) != fold_value(other.get("name"))
            || !(osm_id(row, "node/") && osm_id(other, "way/") || osm_id(other, "node/") && osm_id(row, "way/"))
        {
            return false;
        }
        for key in ["phone", "website", "email"] {
            let a = row["details"].get(key);
            let b = other["details"].get(key);
            if is_truthy(a) && is_truthy(b) && a != b {
                return false;
            }
        }
    }
    for key in ["city", "state", "country"] {
        if is_truthy(row.get(key)) && is_truthy(other.get(key)) && fold_value(row.get(key)) != fold_value(other.get(key)) {
            return false;
        }
    }
    let postal = fold_value(row.get("postcode")).replace(' ', "");
    let other_postal = fold_value(other.get("postcode")).replace(' ', "");
    if !postal.is_empty() && !other_postal.is_empty() && postal != other_postal {
        return false;
    }
    let same_postal = !postal.is_empty() && postal == other_postal;
    if named_pair && !same_postal && !(is_truthy(row.get("city")) && is_truthy(other.get("city"))) {
        return false;
    }
    let limit = if named_pair { 10.0 } else if both_civic { 15.0 } else if same_postal { 75.0 } else { 25.0 };
    haversine_meters(number(row.get("lat")), number(row.get("lon")), number(other.get("lat")), number(other.get("lon"))) <= limit
}

pub fn site_key(row: &Value) -> Option<(String, String, String)> {
    if !is_truthy(row.get("house_number")) || !is_truthy(row.get("street"))
        || finite_number(row.get("lat")).is_none() || finite_number(row.get("lon")).is_none() {
        return None;
    }
    let street = street_identity(&js_string(row.get("street")));
    let number = trim(&js_string(row.get("house_number"))).to_lowercase();
    let unit = row.get("unit").filter(|x| !x.is_null()).map(|x| trim(&js_string(Some(x))).to_lowercase()).unwrap_or_default();
    (!street.is_empty() && !number.is_empty()).then_some((number, street, unit))
}

/// `collapseSiteDuplicates(response)`.
pub fn collapse_site_duplicates(mut response: Value) -> Value {
    let Some(rows) = response["results"].as_array().filter(|rows| rows.len() >= 2) else { return response };
    let mut groups = std::collections::HashMap::new();
    let mut dropped = vec![false; rows.len()];
    let mut places = 0;
    for (index, row) in rows.iter().enumerate() {
        let Some(site) = site_key(row) else { continue };
        let level = row["details"].get("level").filter(|x| !x.is_null()).map(|x| js_string(Some(x))).unwrap_or_default();
        let key = (site, level);
        let group: &mut Vec<usize> = groups.entry(key).or_default();
        for &prior in group.iter() {
            if dropped[prior] {
                continue;
            }
            let other = &rows[prior];
            let civic = row["type"] == "civic_address";
            let previous_civic = other["type"] == "civic_address";
            let named_pair = !civic && !previous_civic;
            if !same_site(row, other, named_pair, civic && previous_civic) {
                continue;
            }
            if previous_civic && !civic {
                dropped[prior] = true;
            } else {
                places += usize::from(named_pair);
                dropped[index] = true;
                break;
            }
        }
        if !dropped[index] {
            group.push(index);
        }
    }
    let removed = dropped.iter().filter(|&&x| x).count();
    if removed == 0 {
        return response;
    }
    let total = js_max((rows.len() - removed) as f64, number_or(response.get("total"), rows.len() as f64) - removed as f64);
    let mut remove = dropped.into_iter();
    response["results"].as_array_mut().unwrap().retain(|_| !remove.next().unwrap());
    response["total"] = num(total);
    let mut stats = Vec::new();
    if removed > places {
        stats.push(("osmCivicDuplicatesCollapsed", num((removed - places) as f64)));
    }
    if places > 0 {
        stats.push(("osmPlaceDuplicatesCollapsed", num(places as f64)));
    }
    set_stats(response, stats)
}

/// `exactGeoResponse(response, authority, scope, radiusMeters, lane)`.
pub fn exact_geo_response(response: &Value, authority: Option<&ExactAuthority>, scope: &[String], radius_meters: f64, lane: &str) -> Value {
    let mut entries = vec![("plannerLane", json!(lane))];
    if radius_meters != 0.0 && !radius_meters.is_nan() {
        entries.push(("osmIntentRadiusMeters", num(radius_meters)));
    }
    if !scope.is_empty() {
        entries.push(("osmIntentCoverageShards", strings(scope)));
    }
    if let Some(authority) = authority.filter(|a| !a.shards.is_empty()) {
        entries.push(("osmIntentAuthorityShards", strings(&authority.shards)));
    }
    set_stats(response.clone(), entries)
}

/// `localityExactResponse(locality, params, surface)`.
pub fn locality_exact_response(locality: &Locality, params: &Value, surface: &str) -> Value {
    let mut stats = locality.search_stats.as_ref().map(spread).unwrap_or_default();
    let name = locality.get("name");
    let name_or_surface = if is_truthy(name) { name.cloned().unwrap() } else { Value::String(surface.to_string()) };
    stats.insert("plannerLane".into(), json!("osmLocalityExact"));
    stats.insert("osmIntentLocality".into(), name_or_surface.clone());
    let type_ = locality.get("type");
    stats.insert("osmIntentLocalityType".into(), if is_truthy(type_) { type_.cloned().unwrap() } else { json!("") });
    let mut out = json!({
        "total": 1,
        "page": 1,
        "size": num(number_or(field(params, "size"), 10.0)),
        "approximate": false,
        "results": [Value::Object(locality.doc.clone())],
        "resolvedQuery": name_or_surface,
        "stats": Value::Object(stats)
    });
    if let Some(corrected) = out["stats"].get("correctedQuery").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string) {
        out["correctedQuery"] = Value::String(corrected);
    }
    out
}

// ------------------------------------------------------------ streets

pub struct ParsedStreet {
    pub text: String,
    pub key: String,
    pub core: String,
}

/// `parsedStreetSurface(value)`.
pub fn parsed_street_surface(value: &str) -> Option<ParsedStreet> {
    let tokens = split_ws(trim(value));
    if tokens.len() < 2 || !tokens.iter().any(|token| is_street_designator(&fold(token))) {
        return None;
    }
    let core: Vec<&str> = tokens.iter().copied().filter(|token| !is_street_designator(&fold(token))).collect();
    if core.is_empty() {
        return None;
    }
    let text = tokens.join(" ");
    Some(ParsedStreet { key: fold(&text), text, core: core.join(" ") })
}

/// `parseIntersectionSurface(value)`: `(left, right)`.
pub fn parse_intersection_surface(value: &str) -> Option<(ParsedStreet, String)> {
    let surface = collapse_commas(trim(value));
    let chars: Vec<char> = surface.chars().collect();
    let (start, end) = match_intersection_connector(&chars)?;
    let left = parsed_street_surface(&chars[..start].iter().collect::<String>());
    let right_text: String = chars[end..].iter().collect();
    let right = trim(&right_text).to_string();
    match left {
        Some(left) if !right.is_empty() => Some((left, right)),
        _ => None,
    }
}

// ------------------------------------------------------------ suggestions

// Keep the highest-ranked spelling and its complete selection provenance.
// Deduplicate before truncation so lower-ranked distinct labels can fill the page.
pub fn unique_suggestions(mut items: Vec<Value>, size: f64) -> Vec<Value> {
    let mut seen = std::collections::HashSet::new();
    items.retain(|row| {
        let key = fold_value(row.get("text"));
        key.is_empty() || seen.insert(key)
    });
    slice_to(items, size)
}

/// `collapseStreetSuggestions(response, params)`.
pub fn collapse_street_suggestions(response: &Value, params: &Value) -> Value {
    let size = js_max(1.0, js_min(50.0, number_or(field(params, "size"), 8.0).floor()));
    let suggestions: Vec<Value> = match field(response, "suggestions") {
        Some(Value::Array(items)) => items.clone(),
        _ => Vec::new(),
    };
    if has_house_number(&js_string_or_empty(field(params, "q"))) {
        return with(response, vec![("suggestions", Value::Array(unique_suggestions(suggestions, size)))]);
    }
    struct Group {
        text: String,
        weight: f64,
        count: f64,
        matches: usize,
        shards: Vec<Value>,
    }
    let mut grouped: Vec<Group> = Vec::new();
    let mut group_index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut passthrough: Vec<Value> = Vec::new();
    for item in &suggestions {
        let Some(surface) = street_locality_surface(&js_string_or_empty(field(item, "text"))) else {
            passthrough.push(item.clone());
            continue;
        };
        let position = *group_index.entry(surface.key.clone()).or_insert_with(|| {
            let idx = grouped.len();
            grouped.push(Group { text: surface.text, weight: 0.0, count: 0.0, matches: 0, shards: Vec::new() });
            idx
        });
        let group = &mut grouped[position];
        group.weight += number_or(field(item, "weight"), 0.0);
        group.count += number_or(field(item, "count"), 1.0);
        group.matches += 1;
        if let Some(Value::Array(shards)) = field(item, "shards") {
            for shard in shards {
                if !group.shards.iter().any(|seen| same_value_zero(seen, shard)) {
                    group.shards.push(shard.clone());
                }
            }
        }
    }
    let streets: Vec<Value> = grouped
        .into_iter()
        .filter(|group| group.matches >= 2)
        .map(|group| {
            let mut out = Obj::new();
            out.insert("text".into(), Value::String(group.text));
            out.insert("weight".into(), num(group.weight));
            out.insert("count".into(), num(group.count));
            out.insert("type".into(), json!("street"));
            if !group.shards.is_empty() {
                let mut shards = group.shards;
                shards.sort_by(|a, b| cmp16(&js_string(Some(a)), &js_string(Some(b))));
                out.insert("shards".into(), Value::Array(shards));
            }
            Value::Object(out)
        })
        .collect();
    let collapsed_keys: std::collections::HashSet<String> = streets.iter().map(|item| fold_value(field(item, "text"))).collect();
    let mut remaining = passthrough;
    for item in &suggestions {
        if let Some(surface) = street_locality_surface(&js_string_or_empty(field(item, "text"))) {
            if !collapsed_keys.contains(&surface.key) {
                remaining.push(item.clone());
            }
        }
    }
    let street_count = streets.len();
    let mut merged: Vec<Value> = streets.into_iter().chain(remaining).collect();
    // Rank by weight first so high-weight exact place/city suggestions are not
    // buried behind collapsed streets; break ties in favor of street groups.
    merged.sort_by(|left, right| {
        let delta = number_or(field(right, "weight"), 0.0) - number_or(field(left, "weight"), 0.0);
        if delta != 0.0 && !delta.is_nan() {
            return if delta < 0.0 { Ordering::Less } else { Ordering::Greater };
        }
        let street = |item: &Value| (field(item, "type") == Some(&json!("street"))) as i32;
        street(right)
            .cmp(&street(left))
            .then_with(|| cmp16(&js_string(field(left, "text")), &js_string(field(right, "text"))))
    });
    let out = with(response, vec![("suggestions", Value::Array(unique_suggestions(merged, size)))]);
    with_stats(&out, vec![("osmStreetSuggestionsCollapsed", num(street_count as f64))])
}

/// `array.slice(0, n)` with JS number semantics.
pub fn slice_to(mut items: Vec<Value>, n: f64) -> Vec<Value> {
    let end = if n.is_nan() || n <= 0.0 { 0 } else { n.floor() as usize };
    items.truncate(end);
    items
}

/// A display word of a suggestion: the folded text plus, for every UTF-16
/// unit of it, the `[start, end)` UTF-16 span of the display character it
/// came from (`suggestionWords`).
struct SuggestionWord {
    key: Vec<u16>,
    starts: Vec<usize>,
    ends: Vec<usize>,
}

/// `suggestionWords(value)`: maximal runs of letters and numbers (combining
/// marks stay with the character they follow), folded per character.
fn suggestion_words(value: &str) -> Vec<SuggestionWord> {
    use unicode_properties::{GeneralCategoryGroup, UnicodeGeneralCategory};
    let mut words: Vec<SuggestionWord> = Vec::new();
    let mut open = false;
    let mut last_start = 0usize;
    let mut offset = 0usize;
    for ch in value.chars() {
        let length = ch.len_utf16();
        if is_letter_or_number(ch) {
            if !open {
                words.push(SuggestionWord { key: Vec::new(), starts: Vec::new(), ends: Vec::new() });
                open = true;
            }
            let word = words.last_mut().unwrap();
            last_start = word.starts.len();
            if ch.is_ascii() {
                word.key.push(ch.to_ascii_lowercase() as u16);
                word.starts.push(offset);
                word.ends.push(offset + length);
            } else {
                let mut buf = [0u8; 4];
                let folded_ch = fold(ch.encode_utf8(&mut buf));
                for unit in folded_ch.encode_utf16() {
                    word.key.push(unit);
                    word.starts.push(offset);
                    word.ends.push(offset + length);
                }
            }
        } else if open && ch.general_category_group() == GeneralCategoryGroup::Mark {
            let word = words.last_mut().unwrap();
            for end in &mut word.ends[last_start..] {
                *end = offset + length;
            }
        } else {
            open = false;
        }
        offset += length;
    }
    words
}

/// Final sigma folds differently per character than inside a word.
fn sigma_insensitive(units: &[u16]) -> Vec<u16> {
    units.iter().map(|&unit| if unit == 0x03c2 { 0x03c3 } else { unit }).collect()
}

/// `suggestionMatchRanges(text, input)`: each folded input token, in order,
/// claims the first unclaimed display word whose folded form starts with
/// it; the range covers the display characters that fold to the token.
/// Ranges are `[start, end)` UTF-16 offsets into the display text, sorted.
pub fn suggestion_match_ranges(text: &str, input: &str) -> Vec<Value> {
    let words = suggestion_words(text);
    let keys: Vec<Vec<u16>> = words.iter().map(|word| sigma_insensitive(&word.key)).collect();
    let mut claimed = vec![false; words.len()];
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    let folded_input = fold(input);
    for token in folded_input.split(' ').filter(|token| !token.is_empty()) {
        let needle = sigma_insensitive(&token.encode_utf16().collect::<Vec<u16>>());
        let Some(index) = (0..words.len()).find(|&position| !claimed[position] && keys[position].starts_with(&needle)) else { continue };
        claimed[index] = true;
        ranges.push((words[index].starts[0], words[index].ends[needle.len() - 1]));
    }
    ranges.sort();
    ranges.into_iter().map(|(start, end)| json!({ "start": start, "end": end })).collect()
}

/// `structuredSuggestion(item, input)`.
pub fn structured_suggestion(item: &Value, input: &str) -> Value {
    let text = trim(&js_string_or_empty(field(item, "text"))).to_string();
    let comma = text.find(',').filter(|c| *c > 0);
    let category_locality = field(item, "type") == Some(&json!("category-locality"));
    let main_text = if category_locality {
        let category = field(item, "category");
        let base = if is_truthy(category) { js_string(category) } else { text.clone() };
        base.replace('_', " ")
    } else if let Some(comma) = comma {
        trim(&text[..comma]).to_string()
    } else {
        text.clone()
    };
    let secondary_text = if category_locality {
        js_string_or_empty(field(item, "locality"))
    } else if let Some(comma) = comma {
        trim(&text[comma + 1..]).to_string()
    } else {
        String::new()
    };
    let kind = match field(item, "type") {
        Some(value) if truthy_value(value) => value.clone(),
        _ => json!("place"),
    };
    let shards = field(item, "shards");
    let shards_len = shards.and_then(Value::as_array).map(Vec::len);
    let doc_shard = field(item, "docShard");
    let entity_shard = if is_truthy(doc_shard) {
        doc_shard.cloned()
    } else if shards_len == Some(1) {
        shards.and_then(Value::as_array).map(|items| items[0].clone())
    } else {
        None
    };
    let entity_doc = if kind == json!("place")
        && !nullish(field(item, "doc"))
        && number(field(item, "count")) == 1.0
        && (is_truthy(doc_shard) || nullish(shards) || shards_len == Some(1))
    {
        let mut doc = Obj::new();
        doc.insert("index".into(), field(item, "doc").cloned().unwrap());
        if let Some(shard) = entity_shard.filter(truthy_value) {
            doc.insert("shard".into(), shard);
        }
        if let Some(generation) = item.get("generation").filter(|g| !g.is_null()) {
            doc.insert("generation".into(), generation.clone());
        }
        Some(Value::Object(doc))
    } else {
        None
    };
    let category = field(item, "category");
    let types = if is_truthy(category) {
        json!([category.unwrap()])
    } else if kind == json!("street") {
        json!(["route"])
    } else {
        json!([kind.clone()])
    };
    let mut selection = Obj::new();
    selection.insert("query".into(), Value::String(text.clone()));
    if shards_len.unwrap_or(0) > 0 {
        selection.insert("shards".into(), shards.unwrap().clone());
    }
    if let Some(doc) = entity_doc {
        selection.insert("doc".into(), doc);
    }
    with(
        item,
        vec![
            ("description", Value::String(text.clone())),
            ("mainText", Value::String(main_text)),
            ("secondaryText", Value::String(secondary_text)),
            ("matchedRanges", Value::Array(suggestion_match_ranges(&text, input))),
            ("kind", kind),
            ("types", types),
            ("selection", Value::Object(selection)),
        ],
    )
}

/// `structuredSuggestions(response, input)`.
pub fn structured_suggestions(response: &Value, input: &str) -> Value {
    let suggestions: Vec<Value> = match field(response, "suggestions") {
        Some(Value::Array(items)) => items.iter().map(|item| structured_suggestion(item, input)).collect(),
        _ => Vec::new(),
    };
    with(response, vec![("suggestions", Value::Array(suggestions))])
}

// ------------------------------------------------------------ constraints

/// `availableFacetNames(manifest)` in insertion order.
pub fn available_facet_names(manifest: &Value) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    let mut add = |facets: &Value| {
        if let Some(map) = facets.as_object() {
            for key in map.keys() {
                if !names.contains(key) {
                    names.push(key.clone());
                }
            }
        }
    };
    add(at(manifest, "facets"));
    for shard in at(manifest, "shards").as_array().into_iter().flatten() {
        add(at(shard, "facets"));
    }
    // Older OSM roots omitted the schema to keep shard descriptors small.
    // Each leaf resolves these names against its own dictionaries, ignoring
    // unsupported fields. The final detail check still enforces every constraint.
    if names.is_empty()
        && matches!(manifest["meta"]["generator"].as_str(), Some("osm-rangefind-index" | "osm-rangefind-index-rust"))
        && (manifest["shards"].is_array() || manifest["generations"].is_array())
    {
        names.extend(crate::osm::constraints::OSM_CONSTRAINT_DEFINITIONS.iter().map(|d| d.facet.to_owned()));
    }
    names
}

/// `{ ...params, filters: { ...(params.filters || {}), facets: { ...(params.filters?.facets || {}), [name]: values } } }`.
pub fn with_facet_filter(params: &Value, entries: Vec<(String, Value)>) -> Value {
    let filters = field(params, "filters").filter(|v| truthy_value(v)).cloned().unwrap_or(json!({}));
    let mut facets = match field(&filters, "facets") {
        Some(value) if truthy_value(value) => spread(value),
        _ => Obj::new(),
    };
    for (key, value) in entries {
        facets.insert(key, value);
    }
    let filters = with(&filters, vec![("facets", Value::Object(facets))]);
    with(params, vec![("filters", filters)])
}

pub fn with_type_facet(params: &Value, type_: &str) -> Value {
    with_facet_filter(params, vec![("type".to_string(), json!([type_]))])
}

#[cfg(test)]
mod facet_tests {
    use super::*;
    use crate::osm::constraints::{evaluate_osm_constraints, ConstraintOptions};
    use crate::osm::query::deps::{compile_osm_constraint_filters, parse_osm_constraints};

    #[test]
    fn legacy_osm_roots_filter_before_nearest_candidate_limit() {
        let parsed = parse_osm_constraints("wheelchair-accessible cafe with contactless", None);
        assert_eq!(parsed.query, "cafe");
        for mut manifest in [json!({"shards":[{"id":"x"}]}), json!({"generations":[{"path":""}]})] {
            assert!(available_facet_names(&manifest).is_empty());
            manifest["meta"] = json!({"generator":"osm-rangefind-index"});
            let compile = |m: &Value| compile_osm_constraint_filters(&parsed.constraints, &available_facet_names(m));
            assert_eq!(Value::Object(compile(&manifest)), json!({"wheelchair":["yes","designated"],"payment_contactless":["yes"]}));
            manifest["facets"] = json!({"wheelchair":{}});
            assert_eq!(Value::Object(compile(&manifest)), json!({"wheelchair":["yes","designated"]}));
        }
        for (details, expected) in [
            (json!({"wheelchair":"yes","payment_contactless":"yes"}), true),
            (json!({"wheelchair":"yes","payment_cards":"yes"}), false),
            (json!({"wheelchair":"limited","payment_contactless":"yes"}), false),
        ] {
            let evaluated = evaluate_osm_constraints(&json!({"details":details}), &parsed.constraints, &ConstraintOptions::default()).unwrap();
            assert_eq!(evaluated.matches, expected);
        }
    }

    #[test]
    fn multi_word_prefix_nearby_and_fuzzy_category_intents() {
        let lexicon = crate::osm::category_lexicon::default_category_lexicon();
        let gas = parse_osm_query_intent("gas station montreal", lexicon).unwrap();
        assert_eq!(gas.category.type_, "fuel");
        assert_eq!(gas.locality, "montreal");
        let coffee = parse_osm_query_intent("coffee shop laval", lexicon).unwrap();
        assert_eq!(coffee.category.type_, "cafe");
        assert_eq!(coffee.locality, "laval");
        let nearby = parse_nearby_category_intent("nearby pharmacy", lexicon).unwrap();
        assert_eq!(nearby.type_, "pharmacy");
        let nearest = parse_nearby_category_intent("nearest cafe", lexicon).unwrap();
        assert_eq!(nearest.type_, "cafe");
        let fuzzy = parse_nearby_category_intent("restaraunt near me", lexicon).unwrap();
        assert_eq!(fuzzy.type_, "restaurant");
    }

    #[test]
    fn parse_osm_query_intent_ignores_non_intent_house_and_non_canonical_fuzzy_parish() {
        let lexicon = crate::osm::category_lexicon::build_category_lexicon(&json!({
            "types": ["parish", "house", "restaurant", "cafe"]
        }));
        assert!(parse_osm_query_intent("Eiffel Tower Paris", &lexicon).is_none(), "must not fuzzy-match Paris -> parish");
        assert!(parse_osm_query_intent("Sydney Opera House", &lexicon).is_none(), "must not treat 'house' as POI category");
        let rest = parse_osm_query_intent("Resturant Paris", &lexicon).expect("canonical fuzzy restaurant must still work");
        assert_eq!(rest.category.type_, "restaurant");
        assert_eq!(rest.locality, "Paris");
    }

    #[test]
    fn parse_osm_query_intent_avoids_fuzzy_hijack_on_civic_addresses_and_short_cities() {
        let lexicon = crate::osm::category_lexicon::default_category_lexicon();
        assert!(parse_osm_query_intent("Via del Corso 100 Roma", lexicon).is_none(), "must not fuzzy-match Roma -> ropa");
        assert!(parse_osm_query_intent("100 Via del Corso Roma", lexicon).is_none(), "must not fuzzy-match Roma -> ropa");
        assert!(parse_osm_query_intent("Trevi Fountain Roma", lexicon).is_none(), "must not fuzzy-match 4-letter city Roma");
        let h1 = parse_osm_query_intent("hosptial London", lexicon).expect("leading fuzzy hospital must still work");
        assert_eq!((h1.category.type_.as_str(), h1.locality.as_str()), ("hospital", "London"));
        let h2 = parse_osm_query_intent("London hosptial", lexicon).expect("trailing fuzzy hospital must still work");
        assert_eq!((h2.category.type_.as_str(), h2.locality.as_str()), ("hospital", "London"));
        let r = parse_osm_query_intent("Paris restaraunt", lexicon).expect("trailing fuzzy restaurant must still work");
        assert_eq!((r.category.type_.as_str(), r.locality.as_str()), ("restaurant", "Paris"));
        let p = parse_osm_query_intent("pharmcy Montreal", lexicon).expect("leading fuzzy pharmacy must still work");
        assert_eq!((p.category.type_.as_str(), p.locality.as_str()), ("pharmacy", "Montreal"));
    }
}
