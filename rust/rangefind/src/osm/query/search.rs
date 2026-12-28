//! `reverseGeocodeOsm`, `anchoredExactText`, `searchOsmQueryBase`,
//! `searchOsmQuery`, `searchAlongRouteOsm` and the suggestion entry points.

use std::cell::RefCell;
use std::cmp::Ordering;

use serde_json::{json, Value};

use super::core::*;
use super::deps::{
    compile_osm_constraint_filters, evaluate_and_annotate, fold, fold_value, lookup_category, lookup_category_fuzzy, parse_osm_constraints,
    within_one_edit, CategoryIntent,
};
use super::host::{Ctx, LocalFuture, Locality};
use super::js::*;
use super::locality::*;
use crate::error::{Error, Result};
use crate::osm::constraints::{ConstraintOptions, OsmConstraints};
use crate::rt::join_all;

/// Insert `key` when `value` is defined, remove it otherwise (JS
/// `{ ...obj, key: maybeUndefined }` serialization).
fn set_opt(target: &mut Obj, key: &str, value: Option<Value>) {
    match value {
        Some(value) => {
            target.insert(key.to_string(), value);
        }
        None => {
            target.remove(key);
        }
    }
}

fn geo_box(params: &Value) -> Option<&Value> {
    field(params, "geo").and_then(|geo| field(geo, "box")).filter(|value| truthy_value(value))
}

fn shards_or(params: &Value, scope: &[String]) -> Value {
    match field(params, "shards") {
        None | Some(Value::Null) => strings(scope),
        Some(value) => value.clone(),
    }
}

fn near_geo(anchor: LatLon, radius: f64, sort_distance: bool) -> Value {
    if sort_distance {
        json!({ "near": anchor.near(Some(radius)), "sort": "distance" })
    } else {
        json!({ "near": anchor.near(Some(radius)), "boost": near_text_boost() })
    }
}

fn total_of(response: &Value) -> f64 {
    number(field(response, "total"))
}

/// `(left, right) => Number(left.distanceMeters ?? Infinity) - Number(right.distanceMeters ?? Infinity)`.
fn by_distance(left: &Value, right: &Value) -> Ordering {
    let value = |item: &Value| number_nullish(field(item, "distanceMeters"), f64::INFINITY);
    compare_numbers(value(left), value(right))
}

/// A JS comparator returning `a - b`.
pub fn compare_numbers(a: f64, b: f64) -> Ordering {
    let delta = a - b;
    if delta < 0.0 {
        Ordering::Less
    } else if delta > 0.0 {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

// ------------------------------------------------------------ reverse geocoding

const REVERSE_FIELDS: &[(&str, &str)] = &[
    ("house_number", "street_number"),
    ("street", "route"),
    ("unit", "subpremise"),
    ("suburb", "sublocality"),
    ("city", "locality"),
    ("district", "administrative_area_level_2"),
    ("state", "administrative_area_level_1"),
    ("postcode", "postal_code"),
    ("country", "country"),
];

fn reverse_address_components(result: &Value) -> Value {
    Value::Array(
        REVERSE_FIELDS
            .iter()
            .filter_map(|(key, type_)| {
                let value = trim(&js_string_or_empty(field(result, key))).to_string();
                (!value.is_empty()).then(|| json!({ "longText": value, "shortText": value, "types": [type_] }))
            })
            .collect(),
    )
}

fn first_truthy<'a>(result: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().map(|key| field(result, key)).find(|value| is_truthy(*value)).flatten()
}

fn reverse_address_result(result: &Value) -> Value {
    let address = trim(&js_string_or_empty(first_truthy(result, &["address", "name", "title"]))).to_string();
    let ranged = field(result, "type") == Some(&json!("interpolated_address_range"))
        || field(result, "interpolated") == Some(&Value::Bool(true));
    let centroid = field(result, "address_accuracy") == Some(&json!("centroid"))
        || field(result, "reverseGeocodeAccuracy") == Some(&json!("centroid"))
        || field(result, "locationType") == Some(&json!("GEOMETRIC_CENTER"));
    let precise = is_truthy(field(result, "house_number")) && !ranged && !centroid;
    let mut out = spread(result);
    if !address.is_empty() {
        out.insert("address".into(), Value::String(address.clone()));
        out.insert("formattedAddress".into(), Value::String(address));
    }
    out.insert("addressComponents".into(), reverse_address_components(result));
    let (accuracy, loc_type) = if ranged {
        ("range", "RANGE_INTERPOLATED")
    } else if centroid {
        ("centroid", "GEOMETRIC_CENTER")
    } else if precise {
        ("address-point", "ROOFTOP")
    } else {
        ("address", "GEOMETRIC_CENTER")
    };
    out.insert("reverseGeocodeAccuracy".into(), json!(accuracy));
    out.insert("locationType".into(), json!(loc_type));
    out.insert("types".into(), json!([if ranged || precise { "street_address" } else { "route" }]));
    Value::Object(out)
}

fn reverse_locality_result(result: &Value) -> Value {
    let address = trim(&js_string_or_empty(first_truthy(result, &["name", "title"]))).to_string();
    let locality_type = if is_locality_type(field(result, "type")) { field(result, "type").cloned().unwrap() } else { json!("locality") };
    let mut out = spread(result);
    if !address.is_empty() {
        out.insert("address".into(), Value::String(address.clone()));
        out.insert("formattedAddress".into(), Value::String(address.clone()));
    }
    let city = value_or(field(result, "city"), &address);
    out.insert("addressComponents".into(), reverse_address_components(&with(result, vec![("city", city)])));
    out.insert("reverseGeocodeAccuracy".into(), json!("locality"));
    out.insert("locationType".into(), json!("APPROXIMATE"));
    out.insert("types".into(), json!([locality_type]));
    Value::Object(out)
}

fn string_set(raw: &Value, plural: &str, singular: &str, upper: bool) -> Vec<String> {
    let values = first_truthy(raw, &[plural, singular]);
    let items: Vec<&Value> = match values {
        Some(Value::Array(items)) => items.iter().collect(),
        Some(value) if truthy_value(value) => vec![value],
        _ => Vec::new(),
    };
    let mut out: Vec<String> = Vec::new();
    for item in items {
        let text = js_string(Some(item));
        let text = if upper { text.to_uppercase() } else { text };
        if !out.contains(&text) {
            out.push(text);
        }
    }
    out
}

fn matches_reverse_filters(result: &Value, result_types: &[String], location_types: &[String]) -> bool {
    let types_ok = result_types.is_empty()
        || field(result, "types").and_then(Value::as_array).map(|types| types.iter().any(|t| result_types.contains(&js_string(Some(t))))).unwrap_or(false);
    let location_ok = location_types.is_empty() || field(result, "locationType").map(|t| location_types.contains(&js_string(Some(t)))).unwrap_or(false);
    types_ok && location_ok
}

fn unique_reverse_address_results(results: Vec<Value>) -> Vec<Value> {
    let mut seen: Vec<String> = Vec::new();
    results
        .into_iter()
        .filter(|result| {
            let key = fold_value(field(result, "address"));
            if key.is_empty() || !seen.contains(&key) {
                if !key.is_empty() {
                    seen.push(key);
                }
                return true;
            }
            false
        })
        .collect()
}

/// `reverseGeocodeOsm(engine, rawParams)`.
pub async fn reverse_geocode(ctx: &Ctx<'_>, raw: &Value) -> Result<Value> {
    if !ctx.has("search") {
        return Err(Error::new("reverse geocoding requires a Rangefind search engine"));
    }
    let source = match field(raw, "coordinate") {
        Some(value) if truthy_value(value) => value,
        _ => raw,
    };
    let lat = number(field(source, "lat"));
    let lon = number(field(source, "lon"));
    if !lat.is_finite() || !lon.is_finite() || !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
        return Err(Error::new("reverse geocoding requires latitude in [-90, 90] and longitude in [-180, 180]"));
    }
    let coordinate = LatLon { lat, lon };
    let requested_radius = if nullish(field(raw, "radiusMeters")) { DEFAULT_REVERSE_GEOCODE_RADIUS_METERS } else { number(field(raw, "radiusMeters")) };
    if !requested_radius.is_finite() || requested_radius <= 0.0 {
        return Err(Error::new("reverse geocoding radiusMeters must be a positive number"));
    }
    let requested_size = number_nullish(field(raw, "size"), 10.0);
    let size = if requested_size.is_finite() && requested_size > 0.0 {
        js_min(MAX_REVERSE_GEOCODE_RESULTS, js_max(1.0, requested_size.floor()))
    } else {
        10.0
    };
    let explicit = explicit_shard_scope(raw);
    let coverage = if explicit.is_empty() { anchor_radius_coverage_shards(ctx, coordinate, requested_radius) } else { explicit.clone() };
    let sharded = at(&ctx.manifest, "shards").as_array().map(|shards| !shards.is_empty()).unwrap_or(false);
    let mut base_stats = Obj::new();
    base_stats.insert("plannerLane".into(), json!("osmReverseGeocode"));
    base_stats.insert("osmIntentCoordinate".into(), coordinate.to_json());
    base_stats.insert("osmIntentRadiusMeters".into(), num(requested_radius));
    if !coverage.is_empty() {
        base_stats.insert("osmIntentCoverageShards".into(), strings(&coverage));
    }
    let result_types = string_set(raw, "resultTypes", "resultType", false);
    let location_types = string_set(raw, "locationTypes", "locationType", true);
    if !nullish(field(raw, "localityRadiusMeters")) {
        let value = number(field(raw, "localityRadiusMeters"));
        if !value.is_finite() || value <= 0.0 {
            return Err(Error::new("reverse geocoding localityRadiusMeters must be a positive number"));
        }
    }
    if sharded && coverage.is_empty() {
        let mut stats = base_stats.clone();
        stats.insert("shardsQueried".into(), json!(0));
        return Ok(json!({
            "total": 0, "page": 1, "size": num(size), "approximate": false, "results": [],
            "resolvedQuery": coordinate.label(),
            "stats": Value::Object(stats)
        }));
    }
    let mut engine_options = spread(raw);
    for key in [
        "coordinate", "lat", "lon", "radiusMeters", "reverseGeocode", "resultTypes", "resultType", "locationTypes", "locationType",
        "localityRadiusMeters", "q", "near", "geo", "filters", "shards", "page", "size",
    ] {
        engine_options.remove(key);
    }
    let engine_options = Value::Object(engine_options);
    let filters = field(raw, "filters").filter(|v| truthy_value(v)).cloned().unwrap_or(json!({}));
    let mut request = set(engine_options.clone(), vec![("q", json!(""))]);
    if !coverage.is_empty() {
        request = set(request, vec![("shards", strings(&coverage))]);
    }
    let address_filters = with_facet_filter(&json!({ "filters": filters }), vec![("category".into(), json!(["address"]))]);
    request = with(
        &request,
        vec![
            ("filters", address_filters["filters"].clone()),
            ("geo", json!({ "near": coordinate.near(Some(requested_radius)), "sort": "distance" })),
            ("page", json!(1)),
            ("size", num(size)),
        ],
    );
    let response = ctx.search(request).await?;
    let containing_polygons = if ctx.has("geoContains") {
        ctx.engine
            .call("geoContains", json!({ "lat": lat, "lon": lon, "limit": 5 }))
            .await
            .ok()
            .and_then(|v| v.get("results").and_then(Value::as_array).cloned())
            .filter(|items| !items.is_empty())
    } else {
        None
    };
    let mut results = unique_reverse_address_results(
        results_of(&response).iter().map(reverse_address_result).filter(|result| matches_reverse_filters(result, &result_types, &location_types)).collect(),
    );
    // Fuse with exact building/POI hit when no close address point (< 30m) matched.
    let closest_dist = results.first().and_then(|r| finite_number(field(r, "distanceMeters"))).unwrap_or(f64::INFINITY);
    if closest_dist > 30.0 {
        let mut poi_req = set(engine_options.clone(), vec![("q", json!(""))]);
        if !coverage.is_empty() {
            poi_req = set(poi_req, vec![("shards", strings(&coverage))]);
        }
        let poi_radius = requested_radius.min(50.0);
        poi_req = with(
            &poi_req,
            vec![
                ("filters", json!({ "facets": { "category": ["amenity", "shop", "tourism", "building"] } })),
                ("geo", json!({ "near": coordinate.near(Some(poi_radius)), "sort": "distance" })),
                ("page", json!(1)),
                ("size", num(size.min(5.0))),
            ],
        );
        if let Ok(poi_resp) = ctx.search(poi_req).await {
            let mut fused: Vec<Value> = results;
            for item in results_of(&poi_resp) {
                let d = finite_number(field(&item, "distanceMeters")).unwrap_or(f64::INFINITY);
                if d >= closest_dist {
                    continue;
                }
                let mut enriched = reverse_address_result(&item);
                if !is_truthy(field(&item, "house_number")) {
                    enriched["reverseGeocodeAccuracy"] = json!(if field(&item, "category") == Some(&json!("building")) { "building" } else { "poi" });
                    enriched["locationType"] = json!("GEOMETRIC_CENTER");
                }
                if matches_reverse_filters(&enriched, &result_types, &location_types) {
                    fused.push(enriched);
                }
            }
            fused.sort_by(by_distance);
            results = slice_to(unique_reverse_address_results(fused), size);
        }
    }
    if let Some(ref polygons) = containing_polygons {
        base_stats.insert("osmReverseContaining".into(), Value::Array(polygons.clone()));
    }
    let locality_requested = (result_types.is_empty() || result_types.iter().any(|t| LOCALITY_TYPES.contains(&t.as_str()) || t == "locality"))
        && (location_types.is_empty() || location_types.iter().any(|t| t == "APPROXIMATE"));
    if results.is_empty() && locality_requested {
        let locality_radius = js_max(requested_radius, number_or(field(raw, "localityRadiusMeters"), DEFAULT_REVERSE_LOCALITY_RADIUS_METERS));
        let locality_coverage = if explicit.is_empty() { anchor_radius_coverage_shards(ctx, coordinate, locality_radius) } else { explicit.clone() };
        let candidate_size = js_min(64.0, js_max(32.0, size * 4.0));
        let mut request = set(engine_options.clone(), vec![("q", json!(""))]);
        if !locality_coverage.is_empty() {
            request = set(request, vec![("shards", strings(&locality_coverage))]);
        }
        request = with(
            &request,
            vec![
                ("filters", json!({ "facets": { "category": ["place"] } })),
                ("geo", json!({ "near": coordinate.near(Some(locality_radius)), "sort": "distance" })),
                ("page", json!(1)),
                ("size", num(candidate_size)),
            ],
        );
        let locality_response = ctx.search(request).await?;
        let candidates = unique_reverse_address_results(
            results_of(&locality_response)
                .iter()
                .filter(|result| is_locality_type(field(result, "type")))
                .map(reverse_locality_result)
                .filter(|result| matches_reverse_filters(result, &result_types, &location_types))
                .collect(),
        );
        let total = candidates.len();
        let localities = slice_to(candidates, size);
        let resolved = localities.first().and_then(|first| field(first, "address")).filter(|v| truthy_value(v)).cloned().unwrap_or(json!(coordinate.label()));
        let mut stats = stats_of(&locality_response);
        for (key, value) in &base_stats {
            stats.insert(key.clone(), value.clone());
        }
        stats.insert("plannerLane".into(), json!("osmReverseGeocodeLocality"));
        stats.insert("osmIntentLocalityRadiusMeters".into(), num(locality_radius));
        if !locality_coverage.is_empty() {
            stats.insert("osmIntentCoverageShards".into(), strings(&locality_coverage));
        }
        return Ok(with(
            &locality_response,
            vec![
                ("total", num(total as f64)),
                ("page", json!(1)),
                ("size", num(size)),
                ("results", Value::Array(localities)),
                ("resolvedQuery", resolved),
                ("stats", Value::Object(stats)),
            ],
        ));
    }
    let resolved = results.first().and_then(|first| field(first, "address")).filter(|v| truthy_value(v)).cloned().unwrap_or(json!(coordinate.label()));
    let mut stats = stats_of(&response);
    for (key, value) in &base_stats {
        stats.insert(key.clone(), value.clone());
    }
    Ok(with(
        &response,
        vec![
            ("total", num(results.len() as f64)),
            ("page", json!(1)),
            ("size", num(size)),
            ("results", Value::Array(results)),
            ("resolvedQuery", resolved),
            ("stats", Value::Object(stats)),
        ],
    ))
}

// ------------------------------------------------------------ speculation

/// The JS `speculativeNearest` promise: started early, consumed at most
/// twice. Hosts that can run work in the background start it right away;
/// otherwise it runs on first use (identical result, the index is static).
struct Speculative<'a> {
    future: RefCell<Option<LocalFuture<'a, Result<Value>>>>,
    settled: RefCell<Option<Result<Value>>>,
}

impl<'a> Speculative<'a> {
    fn new(future: LocalFuture<'a, Result<Value>>) -> Self {
        Speculative { future: RefCell::new(Some(future)), settled: RefCell::new(None) }
    }

    async fn settle(&self) -> Result<Value> {
        if let Some(result) = self.settled.borrow().clone() {
            return result;
        }
        let future = self.future.borrow_mut().take();
        let result = match future {
            Some(future) => future.await,
            None => Err(Error::new("speculative search already consumed")),
        };
        *self.settled.borrow_mut() = Some(result.clone());
        result
    }
}

async fn search_nearest_with_budget_fallback(ctx: &Ctx<'_>, params: Value) -> Result<Value> {
    match ctx.search(params.clone()).await {
        Ok(response) => Ok(response),
        Err(error) => {
            let geo = field(&params, "geo");
            let sort_distance = geo.and_then(|geo| field(geo, "sort")) == Some(&json!("distance"));
            let near = geo.and_then(|geo| field(geo, "near"));
            if !sort_distance || !is_truthy(near) || !is_geo_text_sort_budget_error(&error) {
                return Err(error);
            }
            let mut geo = spread(geo.unwrap());
            geo.remove("sort");
            geo.insert("boost".into(), near_text_boost());
            let response = ctx.search(set(params, vec![("geo", Value::Object(geo))])).await?;
            let meters = |item: &Value| finite_number(field(item, "distanceMeters")).unwrap_or(f64::INFINITY);
            let mut results = results_of(&response);
            results.sort_by(|left, right| compare_numbers(meters(left), meters(right)));
            let out = set(response, vec![("results", Value::Array(results))]);
            Ok(set_stats(out, vec![("osmDistanceSortFallback", json!("geo-boost"))]))
        }
    }
}

/// `{ ...params, filters: ..., facets: { type: [intent.type] } }` when safe.
fn with_category(params: Value, safe: bool, category: &CategoryIntent) -> Value {
    if safe {
        with_type_facet(&params, &category.type_)
    } else {
        params
    }
}

fn bears_name(result: &Value, q: &str) -> bool {
    let name = name_or_title(result);
    let key = fold(q);
    fold_value(name) == key || exact_alias(result, &key).is_some() || within_one_folded_edit(name, q)
}

fn with_trace(response: Value, trace: Option<Value>) -> Value {
    match trace {
        Some(trace) => set_stats(response, vec![("trace", trace)]),
        None => {
            // `{ ...resolved, stats: { ...(resolved.stats || {}) } }`
            let stats = stats_of(&response);
            set(response, vec![("stats", Value::Object(stats))])
        }
    }
}

/// `anchoredExactText(engine, q, params, anchor, { allowUngatedFuzzy, intent })`.
async fn anchored_exact_text(
    ctx: &Ctx<'_>,
    q: &str,
    params: &Value,
    anchor: LatLon,
    allow_ungated_fuzzy: bool,
    intent: Option<&QueryIntent>,
) -> Result<Option<Value>> {
    let coverage = anchor_coverage_shards(ctx, anchor);
    let explicit = explicit_shard_scope(params);
    let direct_scope = if explicit.is_empty() { coverage } else { explicit };
    if !direct_scope.is_empty() {
        ctx.prefetch_shards(&direct_scope, false);
    }
    let folded_q = fold(q);
    let compound_name = alnum_tokens(&folded_q).len() >= 2;
    let viewport = geo_box(params).cloned();

    if intent.is_none() && compound_name && !direct_scope.is_empty() {
        let geo = match &viewport {
            Some(viewport) => json!({ "box": viewport, "near": anchor.near(None), "sort": "distance" }),
            None => near_geo(anchor, NEAR_TEXT_RADIUS_METERS, true),
        };
        match ctx.search(with(params, vec![("shards", strings(&direct_scope)), ("geo", geo)])).await {
            Ok(direct) => {
                let all = results_of(&direct);
                let canonical: Vec<Value> = all.iter().filter(|result| bears_name(result, q)).cloned().collect();
                if !canonical.is_empty() {
                    let response = if canonical.len() == all.len() {
                        direct.clone()
                    } else {
                        set(direct, vec![("total", num(canonical.len() as f64)), ("approximate", json!(true)), ("results", Value::Array(canonical))])
                    };
                    let (radius, lane) = if viewport.is_some() { (0.0, "osmViewportExactGeo") } else { (NEAR_TEXT_RADIUS_METERS, "osmNearExactGeo") };
                    let resolved = exact_geo_response(&response, None, &direct_scope, radius, lane);
                    return Ok(Some(set_stats(resolved, vec![("osmIntentLocalNameProof", json!(true))])));
                }
            }
            Err(error) => {
                if !is_geo_text_sort_budget_error(&error) {
                    return Err(error);
                }
            }
        }
    }

    let mut intent_authority: Option<Option<super::host::ExactAuthority>> = None;
    if intent.is_some() && allow_ungated_fuzzy {
        intent_authority = Some(exact_authority_scope(ctx, q).await);
    }

    // Both consumers of the eager nearest search require a confirmed
    // authority. Skip this unfiltered request on a known authority miss.
    let speculative = if !matches!(intent_authority, Some(None)) && intent.is_some() && !direct_scope.is_empty() && viewport.is_none() {
        ctx.prefetch_shards(&direct_scope, true);
        let request = with(params, vec![("shards", shards_or(params, &direct_scope)), ("geo", near_geo(anchor, NEAR_TEXT_RADIUS_METERS, true))]);
        Some(Speculative::new(ctx.start_search(request)))
    } else {
        None
    };

    if let Some(intent) = intent {
        if allow_ungated_fuzzy
            && intent_authority.as_ref().map(Option::is_none).unwrap_or(true)
            && !direct_scope.is_empty()
            && !shard_scope_supports_feature(ctx, &direct_scope, "facetSummaryUint32")
        {
            let requested_size = js_max(1.0, number_or(field(params, "size"), 10.0));
            let request = without(
                &with(
                    params,
                    vec![
                        ("q", Value::String(q.to_string())),
                        ("shards", strings(&direct_scope)),
                        ("size", num(js_min(64.0, js_max(32.0, requested_size * 2.0)))),
                    ],
                ),
                &["geo"],
            );
            let local_text = ctx.search(request).await?;
            let folded_locality = fold(&intent.locality);
            let intent_tokens: Vec<&str> = split_non_alnum(&folded_locality).into_iter().filter(|token| len16(token) >= 3).collect();
            struct Row {
                result: Value,
                rank: usize,
                category_match: bool,
                distance: f64,
            }
            let mut rows: Vec<Row> = Vec::new();
            for (rank, result) in results_of(&local_text).into_iter().enumerate() {
                let lat = number(field(&result, "lat"));
                let lon = number(field(&result, "lon"));
                if !lat.is_finite() || !lon.is_finite() {
                    continue;
                }
                if let Some(viewport) = &viewport {
                    let values = [
                        number(field(viewport, "minLat")),
                        number(field(viewport, "minLon")),
                        number(field(viewport, "maxLat")),
                        number(field(viewport, "maxLon")),
                    ];
                    if !bbox_numbers_contain(values, lat, lon) {
                        continue;
                    }
                }
                let distance = haversine_meters(anchor.lat, anchor.lon, lat, lon);
                if viewport.is_none() && distance > NEAR_TEXT_RADIUS_METERS {
                    continue;
                }
                let name = fold_value(name_or_title(&result));
                let words = alnum_tokens(&name);
                let matches_intent = intent_tokens
                    .iter()
                    .all(|token| words.iter().any(|word| word.contains(token) || token.contains(word) || within_one_edit(word, token)));
                if !matches_intent {
                    continue;
                }
                let category_match = js_string_or_empty(field(&result, "type")) == intent.category.type_;
                rows.push(Row { result: set(result, vec![("distanceMeters", num(distance))]), rank, category_match, distance });
            }
            rows.sort_by(|left, right| {
                (right.category_match as i32)
                    .cmp(&(left.category_match as i32))
                    .then(left.rank.cmp(&right.rank))
                    .then_with(|| compare_numbers(left.distance, right.distance))
            });
            if !rows.is_empty() {
                let total = rows.len();
                let results: Vec<Value> = slice_to(rows.into_iter().map(|row| row.result).collect(), requested_size);
                let approximate = total_of(&local_text) > results_len(&local_text) as f64;
                let out = with(
                    &local_text,
                    vec![("total", num(total as f64)), ("size", num(requested_size)), ("approximate", json!(approximate)), ("results", Value::Array(results))],
                );
                return Ok(Some(with_stats(
                    &out,
                    vec![
                        ("plannerLane", json!(if viewport.is_some() { "osmViewportIntentText" } else { "osmNearIntentText" })),
                        ("osmIntentRadiusMeters", num(if viewport.is_some() { 0.0 } else { NEAR_TEXT_RADIUS_METERS })),
                        ("osmIntentCategoryHint", json!(intent.category.type_)),
                        ("osmIntentCoverageShards", strings(&direct_scope)),
                    ],
                )));
            }
        }
    }

    let authority = match intent_authority {
        Some(authority) => authority,
        None => exact_authority_scope(ctx, q).await,
    };
    if authority.is_none() && !allow_ungated_fuzzy {
        return Ok(None);
    }
    let authority_coverage: Vec<String> = match &authority {
        Some(authority) if !authority.shards.is_empty() => direct_scope.iter().filter(|shard| authority.shards.contains(shard)).cloned().collect(),
        _ => Vec::new(),
    };
    let scope = if authority_coverage.is_empty() { direct_scope.clone() } else { authority_coverage };
    let requested_size = js_max(1.0, number_or(field(params, "size"), 10.0));
    let intent_name_tokens: Vec<String> = match intent {
        Some(intent) if authority.is_none() && allow_ungated_fuzzy && !intent.has_connector() => {
            fold(&intent.locality).split(' ').filter(|token| len16(token) >= 3).map(str::to_string).collect()
        }
        _ => Vec::new(),
    };
    let distinctive = intent_name_tokens.last().cloned();
    let facet_safe = shard_scope_supports_feature(ctx, &scope, "facetSummaryUint32");
    let probe_params = match (&distinctive, intent) {
        (Some(token), Some(intent)) => with_category(with(params, vec![("q", Value::String(token.clone()))]), facet_safe, &intent.category),
        _ => params.clone(),
    };
    if !scope.is_empty() && viewport.is_some() && authority.is_some() {
        let request = with(
            params,
            vec![("shards", shards_or(params, &scope)), ("geo", json!({ "box": viewport.clone().unwrap(), "near": anchor.near(None), "sort": "distance" }))],
        );
        let response = ctx.search(request).await?;
        return Ok(Some(exact_geo_response(&response, authority.as_ref(), &scope, 0.0, "osmViewportExactGeo")));
    }
    let nearest_exact = |lane: &'static str| {
        let request = set(probe_params.clone(), vec![("shards", shards_or(params, &scope)), ("geo", near_geo(anchor, NEAR_TEXT_RADIUS_METERS, true))]);
        let authority = authority.clone();
        let scope = scope.clone();
        async move {
            let response = match ctx.search(request).await {
                Ok(response) => response,
                Err(error) => {
                    if is_geo_text_sort_budget_error(&error) {
                        return Ok(None);
                    }
                    return Err(error);
                }
            };
            if intent.is_none() {
                let all = results_of(&response);
                let bearers: Vec<Value> = all.iter().filter(|result| bears_name(result, q)).cloned().collect();
                if bearers.is_empty() {
                    return Ok(None);
                }
                if bearers.len() != all.len() {
                    let narrowed = set(response, vec![("total", num(bearers.len() as f64)), ("approximate", json!(true)), ("results", Value::Array(bearers))]);
                    return Ok(Some(exact_geo_response(&narrowed, authority.as_ref(), &scope, NEAR_TEXT_RADIUS_METERS, lane)));
                }
            }
            Ok::<_, Error>(Some(exact_geo_response(&response, authority.as_ref(), &scope, NEAR_TEXT_RADIUS_METERS, lane)))
        }
    };
    let authority_count = authority.as_ref().map(|authority| if authority.count != 0.0 && !authority.count.is_nan() { authority.count } else { 0.0 }).unwrap_or(0.0);
    if !scope.is_empty() && authority_count >= js_max(32.0, requested_size * 2.0) {
        if let Some(speculative) = &speculative {
            match speculative.settle().await {
                Ok(response) => {
                    return Ok(Some(exact_geo_response(&response, authority.as_ref(), &direct_scope, NEAR_TEXT_RADIUS_METERS, "osmNearExactGeo")));
                }
                Err(error) => {
                    if !is_geo_text_sort_budget_error(&error) {
                        return Err(error);
                    }
                }
            }
        } else if let Some(nearest) = nearest_exact("osmNearExactGeo").await? {
            return Ok(Some(nearest));
        }
    }
    let scoped_text = !scope.is_empty();
    let request = if scoped_text {
        without(
            &with(
                &probe_params,
                vec![("shards", shards_or(params, &scope)), ("size", num(js_min(100.0, js_max(32.0, requested_size * 3.0))))],
            ),
            &["geo"],
        )
    } else {
        set(probe_params.clone(), vec![("geo", near_geo(anchor, NEAR_TEXT_RADIUS_METERS, false))])
    };
    let response = ctx.search(request).await?;
    let corrected = field(&response, "correctedQuery").filter(|value| truthy_value(value) && within_one_folded_edit(Some(value), q)).cloned();
    if authority.is_none() && corrected.is_none() && allow_ungated_fuzzy {
        let named_fuzzy = results_of(&response).iter().any(|result| {
            let name = fold_value(name_or_title(result));
            if intent_name_tokens.is_empty() {
                within_one_folded_edit(Some(&Value::String(name)), q)
            } else {
                intent_name_tokens.iter().all(|token| name.contains(token.as_str()))
            }
        });
        if !named_fuzzy {
            return Ok(None);
        }
    }
    if scoped_text && total_of(&response) > results_len(&response) as f64 {
        match (&speculative, &authority) {
            (Some(speculative), Some(_)) => match speculative.settle().await {
                Ok(settled) => {
                    return Ok(Some(exact_geo_response(&settled, authority.as_ref(), &direct_scope, NEAR_TEXT_RADIUS_METERS, "osmNearExactGeo")));
                }
                Err(error) => {
                    if !is_geo_text_sort_budget_error(&error) {
                        return Err(error);
                    }
                }
            },
            _ => {
                let lane = if authority.is_some() { "osmNearExactGeo" } else { "osmNearFuzzyGeo" };
                if let Some(nearest) = nearest_exact(lane).await? {
                    return Ok(Some(nearest));
                }
            }
        }
    }
    let folded_query = fold(&match &corrected {
        Some(value) => js_string(Some(value)),
        None => q.to_string(),
    });
    let mut exact: Vec<Value> = Vec::new();
    let mut fuzzy: Vec<Value> = Vec::new();
    let mut other: Vec<Value> = Vec::new();
    for result in results_of(&response) {
        let distance = match (finite_number(field(&result, "lat")), finite_number(field(&result, "lon"))) {
            (Some(lat), Some(lon)) => Some(Value::from(haversine_meters(anchor.lat, anchor.lon, lat, lon))),
            _ => field(&result, "distanceMeters").cloned(),
        };
        let finite_distance = finite_number(distance.as_ref());
        if scoped_text && finite_distance.map(|d| d > NEAR_TEXT_RADIUS_METERS).unwrap_or(true) {
            continue;
        }
        let folded_name = fold_value(name_or_title(&result));
        let ranked = match finite_distance {
            Some(distance) => set(result, vec![("distanceMeters", num(distance))]),
            None => result,
        };
        if folded_name == folded_query {
            exact.push(ranked);
        } else if let Some(alias) = exact_alias(&ranked, &folded_query).map(str::to_owned) {
            exact.push(set(ranked, vec![("matchedAlias", Value::String(alias))]));
        } else if folded_name.contains(folded_query.as_str())
            || folded_query.split(' ').any(|token| len16(token) >= 4 && folded_name.contains(token))
        {
            fuzzy.push(ranked);
        } else {
            other.push(ranked);
        }
    }
    if intent.is_none() && !exact.iter().any(|result| is_locality_type(field(result, "type"))) {
        let lexicon = engine_category_lexicon(ctx).await;
        if possible_locality_query(q, &lexicon) {
            if let Some(locality) = resolve_locality(ctx, q, params, LocalityOptions::final_miss()).await? {
                let resolved = locality_exact_response(&locality, params, q);
                let trace = merge_runtime_traces(&[trace_of(&response), trace_of(&resolved)]);
                return Ok(Some(with_trace(resolved, trace)));
            }
        }
    }
    if (authority.is_none() || intent.is_none()) && exact.is_empty() && fuzzy.is_empty() {
        return Ok(None);
    }
    if intent.is_none() {
        exact.sort_by(|left, right| {
            let locality = |item: &Value| is_locality_type(field(item, "type")) as i32;
            locality(right).cmp(&locality(left))
                .then_with(|| is_truthy(left.get("matchedAlias")).cmp(&is_truthy(right.get("matchedAlias"))))
                .then_with(|| by_distance(left, right))
        });
    } else {
        rank_named_places(&mut exact);
    }
    fuzzy.sort_by(by_distance);
    other.sort_by(by_distance);
    let candidates: Vec<Value> = exact.into_iter().chain(fuzzy).chain(other).collect();
    let candidate_count = candidates.len();
    let local_results = slice_to(candidates, requested_size);
    if local_results.is_empty() {
        return Ok(None);
    }
    let mut out = spread(&response);
    if scoped_text {
        out.insert("total".into(), num(candidate_count as f64));
    }
    out.insert("size".into(), num(requested_size));
    if scoped_text {
        out.insert("approximate".into(), json!(total_of(&response) > results_len(&response) as f64));
    } else {
        let approximate = field(&response, "approximate").cloned();
        set_opt(&mut out, "approximate", approximate);
    }
    out.insert("results".into(), Value::Array(local_results));
    let mut stats = vec![
        ("plannerLane", json!(if authority.is_some() { "osmNearExactText" } else { "osmNearFuzzyText" })),
        ("osmIntentRadiusMeters", num(NEAR_TEXT_RADIUS_METERS)),
    ];
    if let Some(token) = &distinctive {
        stats.push(("osmIntentCategoryFacet", json!(facet_safe)));
        stats.push(("osmIntentNameToken", json!(token)));
    }
    if !scope.is_empty() {
        stats.push(("osmIntentCoverageShards", strings(&scope)));
    }
    if let Some(authority) = authority.as_ref().filter(|a| !a.shards.is_empty()) {
        stats.push(("osmIntentAuthorityShards", strings(&authority.shards)));
    }
    Ok(Some(set_stats(Value::Object(out), stats)))
}

// Prefer a primary match over aliases shared by several related sites.
// A prominent campus should outrank a nearby office with the same alias.
// Keep the original label visible and retain the original title and ID.
fn rank_named_places(exact: &mut [Value]) {
    exact.sort_by(|a, b| match (a.get("matchedAlias"), b.get("matchedAlias")) {
        (Some(_), Some(_)) => compare_numbers(number_or(b.get("prominence"), 0.0), number_or(a.get("prominence"), 0.0))
            .then_with(|| by_distance(a, b)),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        _ => by_distance(a, b),
    });
    if let Some(best) = exact.first_mut() {
        if let (Some(alias), Some(primary)) = (best["matchedAlias"].as_str(), best["name"].as_str()) {
            best["name"] = json!(format!("{alias} ({primary})"));
        }
    }
}

// ------------------------------------------------------------ search cascade

fn locality_coordinate(locality: &Locality, key: &str) -> Option<Value> {
    locality.get(key).cloned()
}

/// `searchOsmQueryBase(engine, rawParams)`.
async fn search_osm_query_base(ctx: &Ctx<'_>, raw: &Value) -> Result<Value> {
    let anchor = if nullish(field(raw, "geo")) { near_anchor(raw) } else { None };
    let params = without(raw, &["near"]);
    let q = trim(&js_string_or_empty(field(&params, "q"))).to_string();
    if let Some(coordinate) = parse_coordinate_intent(&q) {
        if field(raw, "reverseGeocode") == Some(&Value::Bool(false)) {
            return Ok(coordinate_response(coordinate, &params, &Obj::new(), "osmCoordinates"));
        }
        let mut request = spread(&params);
        if let Some(Value::Object(options)) = field(raw, "reverseGeocode") {
            for (key, value) in options {
                request.insert(key.clone(), value.clone());
            }
        }
        request.insert("lat".into(), num(coordinate.lat));
        request.insert("lon".into(), num(coordinate.lon));
        let reversed = reverse_geocode(ctx, &Value::Object(request)).await?;
        if results_len(&reversed) > 0 {
            return Ok(reversed);
        }
        let stats = stats_of(&reversed);
        return Ok(coordinate_response(coordinate, &params, &stats, "osmReverseGeocodeFallback"));
    }
    let lexicon = engine_category_lexicon(ctx).await;
    let nearby = parse_nearby_category_intent(&q, &lexicon);
    let intent = if nearby.is_some() { None } else { parse_osm_query_intent(&q, &lexicon) };
    if nearby.is_none() && allows_exact_locality(intent.as_ref()) && possible_locality_query(&q, &lexicon) {
        if let Some(anchor) = anchor.filter(|_| can_verify_name(ctx, &params) && ctx.has("suggest")) {
            if let Some(found) = super::near_name::search(ctx, &params, &q, anchor).await {
                return Ok(found);
            }
        }
        if let Some(exact) = exact_locality_hit(ctx, &params, false).await {
            return Ok(locality_exact_response(&exact.place, &params, &q));
        }
    }
    let map_anchor = anchor.or_else(|| viewport_anchor(field(&params, "geo").and_then(|geo| field(geo, "box"))));
    let viewport_whole_name = geo_box(&params).is_some() && (split_ws(&q).len() >= 2 || has_non_ascii(&q));
    if let Some(map_anchor) = map_anchor {
        if !q.is_empty() && !intent.as_ref().map(QueryIntent::has_connector).unwrap_or(false) && nearby.is_none() && (anchor.is_some() || viewport_whole_name) {
            let allow = intent.as_ref().map(|intent| intent.order == "locality-category").unwrap_or(false);
            if let Some(found) = anchored_exact_text(ctx, &q, &params, map_anchor, allow, intent.as_ref()).await? {
                return Ok(found);
            }
        }
    }
    let Some(intent) = intent else {
        return search_without_intent(ctx, &q, &params, anchor, map_anchor, nearby, &lexicon).await;
    };
    let exact_intent_candidate = intent.order == "locality-category" || split_ws(&intent.locality).len() < 2;
    if map_anchor.is_none() && !intent.has_connector() && exact_intent_candidate {
        if let Some(found) = resolve_global_named_text(ctx, &q, &params, true).await? {
            return Ok(found);
        }
    }
    if let Some(found) = resolve_named_category_locality(ctx, &intent, &params).await? {
        return Ok(found);
    }
    let anchor_scope = match map_anchor {
        Some(map_anchor) if nullish(field(&params, "shards")) => anchor_coverage_shards(ctx, map_anchor),
        _ => Vec::new(),
    };
    let routed_params = if anchor_scope.is_empty() { params.clone() } else { set(params.clone(), vec![("shards", strings(&anchor_scope))]) };
    let mut locality_probe_stats: Option<Value> = None;
    let mut locality = if !intent.has_connector() {
        let (whole, split) = resolve_ambiguous_category_locality(ctx, &q, &intent.locality, &routed_params).await?;
        if let Some(whole) = whole {
            return Ok(locality_exact_response(&whole, &params, &q));
        }
        split
    } else {
        resolve_locality(ctx, &intent.locality, &routed_params, LocalityOptions::default()).await?
    };
    if locality.is_none() && !q.is_empty() {
        if let Some(map_anchor) = map_anchor {
            let explicit = explicit_shard_scope(&params);
            let local_scope = if explicit.is_empty() { anchor_radius_coverage_shards(ctx, map_anchor, NEAR_TEXT_RADIUS_METERS) } else { explicit };
            let intent_name_tokens: Vec<String> = if !intent.has_connector() {
                fold(&intent.locality).split(' ').filter(|token| len16(token) >= 3).map(str::to_string).collect()
            } else {
                Vec::new()
            };
            let distinctive = intent_name_tokens.last().cloned();
            let facet_safe = shard_scope_supports_feature(ctx, &local_scope, "facetSummaryUint32");
            let mut request = params.clone();
            if !local_scope.is_empty() {
                request = set(request, vec![("shards", strings(&local_scope))]);
            }
            if let Some(token) = &distinctive {
                request = set(request, vec![("q", json!(token))]);
                request = with_category(request, facet_safe, &intent.category);
            }
            let size = number_or(field(&params, "size"), 10.0);
            request = with(
                &request,
                vec![("size", num(js_min(100.0, js_max(32.0, size * 3.0)))), ("geo", near_geo(map_anchor, NEAR_TEXT_RADIUS_METERS, false))],
            );
            let local = ctx.search(request).await?;
            locality_probe_stats = field(&local, "stats").filter(|stats| truthy_value(stats)).cloned();
            let local_results: Vec<Value> = if distinctive.is_some() {
                results_of(&local)
                    .into_iter()
                    .filter(|result| {
                        let name = fold_value(name_or_title(result));
                        intent_name_tokens.iter().all(|token| name.contains(token.as_str()))
                    })
                    .collect()
            } else {
                results_of(&local)
            };
            if !local_results.is_empty() {
                let mut out = spread(&local);
                if distinctive.is_some() {
                    out.insert("total".into(), num(local_results.len() as f64));
                } else {
                    let total = field(&local, "total").cloned();
                    set_opt(&mut out, "total", total);
                }
                out.insert("size".into(), num(size));
                out.insert("results".into(), Value::Array(slice_to(local_results, size)));
                let mut stats = vec![
                    ("plannerLane", json!("osmNearText")),
                    ("osmIntentRadiusMeters", num(NEAR_TEXT_RADIUS_METERS)),
                    ("osmAmbiguousIntentTextFirst", json!(true)),
                ];
                if let Some(token) = &distinctive {
                    stats.push(("osmIntentCategoryFacet", json!(facet_safe)));
                    stats.push(("osmIntentNameToken", json!(token)));
                }
                if !local_scope.is_empty() {
                    stats.push(("osmIntentCoverageShards", strings(&local_scope)));
                }
                return Ok(set_stats(Value::Object(out), stats));
            }
            locality = if !intent.has_connector() {
                let (whole, split) = resolve_ambiguous_category_locality(ctx, &q, &intent.locality, &params).await?;
                if let Some(whole) = whole {
                    return Ok(locality_exact_response(&whole, &params, &q));
                }
                split
            } else {
                resolve_locality(ctx, &intent.locality, &params, LocalityOptions::default()).await?
            };
        }
    }
    let Some(locality) = locality else {
        if map_anchor.is_none() {
            if let Some(found) = resolve_global_named_text(ctx, &q, &params, false).await? {
                if results_len(&found) > 0 {
                    return Ok(found);
                }
            }
        }
        let response = search_nearest_with_budget_fallback(ctx, params.clone()).await?;
        let response = if map_anchor.is_none() { scoped_named_text(&params, response) } else { response };
        let trace = merge_runtime_traces(&[locality_probe_stats.as_ref().and_then(|stats| field(stats, "trace")), trace_of(&response)]);
        let mut entries = Vec::new();
        if let Some(trace) = trace {
            entries.push(("trace", trace));
        }
        if locality_probe_stats.is_some() {
            entries.push(("osmNearFallback", json!(true)));
        }
        return Ok(set_stats(response, entries));
    };

    let weak_distant = match anchor {
        Some(anchor) => {
            let population = number_or(locality.get("population"), 0.0);
            type_priority(locality.get("type")) <= 2.0
                && (population == 0.0 || population.is_nan())
                && haversine_meters(anchor.lat, anchor.lon, number(locality.get("lat")), number(locality.get("lon"))) > WEAK_LOCALITY_ANCHOR_METERS
        }
        None => false,
    };
    let mut weak_probe: Option<Value> = None;
    if weak_distant {
        let anchor = anchor.unwrap();
        let probe = ctx.search(set(params.clone(), vec![("geo", near_geo(anchor, NEAR_TEXT_RADIUS_METERS, false))])).await?;
        if total_of(&probe) > 0.0 && results_len(&probe) > 0 {
            return Ok(with_stats(
                &probe,
                vec![
                    ("plannerLane", json!("osmNearText")),
                    ("osmIntentRadiusMeters", num(NEAR_TEXT_RADIUS_METERS)),
                    ("osmWeakLocalityTextFirst", json!(true)),
                ],
            ));
        }
        weak_probe = Some(probe);
    }
    let shard = {
        let raw = js_string_or_empty(locality.get("shard"));
        raw.split('/').next().unwrap_or("").to_string()
    };
    let explicit = explicit_shard_scope(&params);
    let locality_scope = if !explicit.is_empty() {
        explicit
    } else if !shard.is_empty() {
        vec![shard.clone()]
    } else {
        Vec::new()
    };
    let facet_safe = shard_scope_supports_feature(ctx, &locality_scope, "facetSummaryUint32");
    let mut request = params.clone();
    if nullish(field(&params, "shards")) && !shard.is_empty() {
        request = set(request, vec![("shards", json!([shard]))]);
    }
    request = set(request, vec![("q", json!(if facet_safe { "" } else { intent.category.query.as_str() }))]);
    request = with_category(request, facet_safe, &intent.category);
    let radius = locality_radius_meters(locality.get("type"));
    let mut near = Obj::new();
    set_opt(&mut near, "lat", locality_coordinate(&locality, "lat"));
    set_opt(&mut near, "lon", locality_coordinate(&locality, "lon"));
    near.insert("radiusMeters".into(), num(radius));
    request = set(request, vec![("geo", json!({ "near": Value::Object(near), "sort": if nullish(field(&params, "sort")) { "prominence" } else { "distance" } }))]);
    let response = search_nearest_with_budget_fallback(ctx, request).await?;
    let trace = merge_runtime_traces(&[locality.trace(), weak_probe.as_ref().and_then(trace_of), trace_of(&response)]);
    let locality_name = value_or(locality.get("name"), &intent.locality);
    let mut stats = stats_of(&response);
    if let Some(trace) = trace {
        stats.insert("trace".into(), trace);
    }
    stats.insert("plannerLane".into(), json!("osmCategoryLocality"));
    stats.insert("osmIntentCategory".into(), json!(intent.category.query));
    stats.insert("osmIntentCategoryType".into(), json!(intent.category.type_));
    if facet_safe {
        stats.insert("osmIntentCategoryFacet".into(), json!(true));
    }
    stats.insert("osmIntentLocality".into(), locality_name.clone());
    stats.insert("osmIntentLocalityType".into(), value_or(locality.get("type"), ""));
    stats.insert("osmIntentRadiusMeters".into(), num(radius));
    if !shard.is_empty() {
        stats.insert("osmIntentShard".into(), json!(shard));
    }
    if weak_probe.is_some() {
        stats.insert("osmWeakLocalityTextProbe".into(), json!(true));
    }
    Ok(with(
        &response,
        vec![
            ("resolvedQuery", Value::String(format!("{} {}", intent.category.label, js_string(Some(&locality_name))))),
            ("stats", Value::Object(stats)),
        ],
    ))
}

/// The `if (!intent) { ... }` branch of `searchOsmQueryBase`.
async fn search_without_intent(
    ctx: &Ctx<'_>,
    q: &str,
    params: &Value,
    anchor: Option<LatLon>,
    map_anchor: Option<LatLon>,
    nearby: Option<CategoryIntent>,
    lexicon: &super::deps::CategoryLexicon,
) -> Result<Value> {
    if let (Some(nearby), Some(anchor)) = (&nearby, anchor) {
        let explicit = explicit_shard_scope(params);
        let mut response = Value::Null;
        let mut radius_meters = 0.0;
        let mut facet_safe = false;
        let mut scope: Vec<String> = Vec::new();
        for radius in NEARBY_CATEGORY_RADII_METERS {
            radius_meters = radius;
            scope = if explicit.is_empty() { anchor_radius_coverage_shards(ctx, anchor, radius) } else { explicit.clone() };
            facet_safe = shard_scope_supports_feature(ctx, &scope, "facetSummaryUint32");
            let mut request = params.clone();
            if nullish(field(params, "shards")) && !scope.is_empty() {
                request = set(request, vec![("shards", strings(&scope))]);
            }
            request = set(request, vec![("q", json!(if facet_safe { "" } else { nearby.query.as_str() }))]);
            request = with_category(request, facet_safe, nearby);
            request = set(request, vec![("geo", near_geo(anchor, radius, true))]);
            response = search_nearest_with_budget_fallback(ctx, request).await?;
            if total_of(&response) > 0.0 {
                break;
            }
        }
        let mut stats = vec![
            ("plannerLane", json!("osmCategoryNearby")),
            ("osmIntentCategory", json!(nearby.query)),
            ("osmIntentRadiusMeters", num(radius_meters)),
        ];
        if !scope.is_empty() {
            stats.push(("osmIntentCoverageShards", strings(&scope)));
        }
        if facet_safe {
            stats.push(("osmIntentCategoryFacet", json!(true)));
        }
        let out = set(response, vec![("resolvedQuery", Value::String(format!("{} nearby", nearby.label)))]);
        return Ok(set_stats(out, stats));
    }
    if let Some(nearby) = &nearby {
        let explicit = explicit_shard_scope(params);
        let viewport_scope = if explicit.is_empty() { viewport_coverage_shards(ctx, field(params, "geo").and_then(|geo| field(geo, "box"))) } else { explicit };
        let facet_safe = shard_scope_supports_feature(ctx, &viewport_scope, "facetSummaryUint32");
        let has_geo = is_truthy(field(params, "geo"));
        let mut request = params.clone();
        if nullish(field(params, "shards")) && !viewport_scope.is_empty() {
            request = set(request, vec![("shards", strings(&viewport_scope))]);
        }
        request = set(request, vec![("q", json!(if facet_safe && has_geo { "" } else { nearby.query.as_str() }))]);
        request = with_category(request, facet_safe, nearby);
        let response = search_nearest_with_budget_fallback(ctx, request).await?;
        let mut out = response.clone();
        if has_geo {
            out = set(out, vec![("resolvedQuery", json!(nearby.label))]);
        }
        let mut stats = Vec::new();
        if has_geo {
            stats.push(("plannerLane", json!("osmCategoryGeo")));
            stats.push(("osmIntentCategory", json!(nearby.query)));
            if facet_safe {
                stats.push(("osmIntentCategoryFacet", json!(true)));
            }
        }
        return Ok(set_stats(out, stats));
    }
    if anchor.is_none() && map_anchor.is_none() && nullish(field(params, "shards")) {
        if let Some(postal_resp) = resolve_global_postal_code(ctx, q, params).await? {
            return Ok(postal_resp);
        }
    }
    if let Some(found) = resolve_intersection_locality(ctx, q, params, map_anchor).await? {
        return Ok(found);
    }
    if let Some(found) = resolve_street_locality(ctx, q, params).await? {
        return Ok(found);
    }
    if map_anchor.is_none() {
        if let Some(found) = resolve_global_named_text(ctx, q, params, false).await? {
            return Ok(found);
        }
    }
    let mut local_probe_stats: Option<Value> = None;
    if let Some(anchor) = anchor.filter(|_| !q.is_empty()) {
        let local_scope = if nullish(field(params, "shards")) { anchor_radius_coverage_shards(ctx, anchor, NEAR_TEXT_RADIUS_METERS) } else { Vec::new() };
        let mut request = params.clone();
        if !local_scope.is_empty() {
            request = set(request, vec![("shards", strings(&local_scope))]);
        }
        request = set(request, vec![("geo", near_geo(anchor, NEAR_TEXT_RADIUS_METERS, false))]);
        let local = ctx.search(request).await?;
        if total_of(&local) > 0.0 && results_len(&local) > 0 {
            let bears = results_of(&local).iter().any(|result| bears_name(result, q));
            if !bears && possible_locality_query(q, lexicon) {
                if let Some(locality) = resolve_locality(ctx, q, params, LocalityOptions::final_miss()).await? {
                    let response = locality_exact_response(&locality, params, q);
                    let trace = merge_runtime_traces(&[trace_of(&local), trace_of(&response)]);
                    return Ok(with_trace(response, trace));
                }
            }
            let mut stats = vec![("plannerLane", json!("osmNearText")), ("osmIntentRadiusMeters", num(NEAR_TEXT_RADIUS_METERS))];
            if !local_scope.is_empty() {
                stats.push(("osmIntentCoverageShards", strings(&local_scope)));
            }
            return Ok(set_stats(local, stats));
        }
        local_probe_stats = Some(field(&local, "stats").cloned().unwrap_or(Value::Null));
    }
    if possible_locality_query(q, lexicon) {
        if let Some(locality) = resolve_locality(ctx, q, params, LocalityOptions::default()).await? {
            let response = locality_exact_response(&locality, params, q);
            let trace = merge_runtime_traces(&[local_probe_stats.as_ref().and_then(|stats| field(stats, "trace")), trace_of(&response)]);
            return Ok(with_trace(response, trace));
        }
    }
    if anchor.is_some() && !q.is_empty() {
        let global = ctx.search(params.clone()).await?;
        let trace = merge_runtime_traces(&[local_probe_stats.as_ref().and_then(|stats| field(stats, "trace")), trace_of(&global)]);
        let mut entries = Vec::new();
        if let Some(trace) = trace {
            entries.push(("trace", trace));
        }
        entries.push(("osmNearFallback", json!(true)));
        return Ok(set_stats(global, entries));
    }
    if anchor.is_none() && map_anchor.is_none() && nullish(field(params, "shards")) && !q.is_empty() {
        if let Some(auth) = exact_authority_scope(ctx, q).await.filter(|a| !a.shards.is_empty() && a.shards.len() <= 4) {
            let scoped_req = set(params.clone(), vec![("shards", strings(&auth.shards))]);
            if let Ok(scoped_resp) = search_nearest_with_budget_fallback(ctx, scoped_req).await {
                if total_of(&scoped_resp) > 0.0 && results_len(&scoped_resp) > 0 {
                    return Ok(set_stats(
                        scoped_resp,
                        vec![
                            ("plannerLane", json!("osmGlobalAuthorityText")),
                            ("osmIntentCoverageShards", strings(&auth.shards)),
                        ],
                    ));
                }
            }
        }
    }
    if anchor.is_none()
        && map_anchor.is_none()
        && nullish(field(params, "shards"))
        && !q.is_empty()
        && params["typo"] != false
        && params["exact"] != true
        && !has_ascii_digit(q)
        && ctx.has("authorityFuzzyLookup")
    {
        if let Ok(fuzzy) = ctx.authority_fuzzy_lookup(q).await {
            if let Some(matches) = fuzzy.get("matches").and_then(Value::as_array) {
                let norm_len = fold(q).chars().count();
                let picked = matches.iter().find_map(|item| {
                    let text = item.get("text").and_then(Value::as_str).unwrap_or("").trim();
                    let shards: Vec<String> = item
                        .get("shards")
                        .and_then(Value::as_array)
                        .map(|arr| arr.iter().filter_map(Value::as_str).map(str::to_string).collect())
                        .unwrap_or_default();
                    let w = number_or(item.get("weight"), 0.0);
                    let dist = number_or(item.get("editDistance"), 99.0) as u32;
                    let ok = !text.is_empty()
                        && (1..=4).contains(&shards.len())
                        && w >= 10_000.0
                        && (dist == 1 || (dist == 2 && norm_len >= 7 && w >= 100_000.0));
                    ok.then(|| (text.to_string(), shards, w))
                });
                if let Some((fuzzy_text, fuzzy_shards, fuzzy_weight)) = picked {
                    if fuzzy_weight >= 100_000.0 && ctx.has("hydrateRows") && ctx.has("suggest") {
                        let primary = &fuzzy_shards[0];
                        if let Some(doc) = super::locality::hydrate_locality_from_primary_shard(ctx, &fuzzy_text, primary, &fold(&fuzzy_text), fuzzy_weight).await {
                            if type_priority(doc.get("type")) > 2.0 {
                                let loc = Locality {
                                    doc,
                                    search_stats: Some(json!({
                                        "correctedQuery": fuzzy_text,
                                        "osmAuthorityTypoCorrected": true,
                                        "osmIntentCoverageShards": fuzzy_shards,
                                    })),
                                };
                                return Ok(locality_exact_response(&loc, params, &fuzzy_text));
                            }
                        }
                    }
                    let scoped_req = with(params, vec![("q", Value::String(fuzzy_text.clone())), ("shards", strings(&fuzzy_shards))]);
                    if let Ok(scoped_resp) = search_nearest_with_budget_fallback(ctx, scoped_req).await {
                        if total_of(&scoped_resp) > 0.0 && results_len(&scoped_resp) > 0 {
                            let out = set(scoped_resp, vec![("correctedQuery", Value::String(fuzzy_text))]);
                            return Ok(set_stats(
                                out,
                                vec![
                                    ("plannerLane", json!("osmGlobalAuthorityFuzzyText")),
                                    ("osmIntentCoverageShards", strings(&fuzzy_shards)),
                                    ("osmAuthorityTypoCorrected", json!(true)),
                                ],
                            ));
                        }
                    }
                }
            }
        }
    }
    let response = search_nearest_with_budget_fallback(ctx, params.clone()).await?;
    Ok(if map_anchor.is_none() { scoped_named_text(params, response) } else { response })
}

fn manifest_has_shards(manifest: &Value, ids: &[&str]) -> Vec<String> {
    let Some(shards) = manifest.get("shards").and_then(Value::as_array) else { return Vec::new() };
    ids.iter()
        .filter(|id| shards.iter().any(|s| s.get("id").and_then(Value::as_str) == Some(**id)))
        .map(|id| (*id).to_string())
        .collect()
}

/// Match UK postcode (`SW1A 2AA`, `EC1A 1BB`, `BT1 5GS`) → `(outward, inward)`.
fn match_uk_postal_code(raw: &str) -> Option<(String, String)> {
    let compact: String = raw.trim().chars().filter(|c| !c.is_whitespace()).map(|c| c.to_ascii_uppercase()).collect();
    let len = compact.len();
    if !(5..=7).contains(&len) || !compact.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    let (outward, inward) = compact.split_at(len - 3);
    let ib = inward.as_bytes();
    if !ib[0].is_ascii_digit() || !ib[1].is_ascii_uppercase() || !ib[2].is_ascii_uppercase() {
        return None;
    }
    let ob = outward.as_bytes();
    let ok = match ob.len() {
        2 => ob[0].is_ascii_uppercase() && ob[1].is_ascii_digit(),
        3 => ob[0].is_ascii_uppercase()
            && ((ob[1].is_ascii_uppercase() && ob[2].is_ascii_digit())
                || (ob[1].is_ascii_digit() && (ob[2].is_ascii_digit() || ob[2].is_ascii_uppercase()))),
        4 => ob[0].is_ascii_uppercase()
            && ob[1].is_ascii_uppercase()
            && ob[2].is_ascii_digit()
            && (ob[3].is_ascii_digit() || ob[3].is_ascii_uppercase()),
        _ => false,
    };
    ok.then(|| (outward.to_string(), inward.to_string()))
}

/// Match Netherlands postcode (`1012 JS`, `1012JS`) → `(digits, letters)`.
fn match_nl_postal_code(raw: &str) -> Option<(String, String)> {
    let compact: String = raw.trim().chars().filter(|c| !c.is_whitespace()).map(|c| c.to_ascii_uppercase()).collect();
    if compact.len() != 6 {
        return None;
    }
    let b = compact.as_bytes();
    if b[0..4].iter().all(|c| c.is_ascii_digit()) && b[0] != b'0' && b[4..6].iter().all(|c| c.is_ascii_uppercase()) {
        Some((compact[..4].to_string(), compact[4..].to_string()))
    } else {
        None
    }
}

/// Match hyphenated numeric postcodes (`100-0001` JP, `01310-100` BR, `00-001` PL, `1100-148` PT).
fn match_hyphen_postal_code(raw: &str) -> Option<(&'static str, String, String)> {
    let trimmed = raw.trim().strip_prefix('〒').unwrap_or(raw.trim()).trim();
    let (left, right) = trimmed.split_once('-')?;
    if !left.bytes().all(|b| b.is_ascii_digit()) || !right.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let shard = match (left.len(), right.len()) {
        (3, 4) => "japan",
        (5, 3) => "brazil",
        (2, 3) => "poland",
        (4, 3) => "portugal",
        _ => return None,
    };
    Some((shard, left.to_string(), right.to_string()))
}

/// Unified format-aware postal code resolver for major global postal systems.
async fn resolve_global_postal_code(ctx: &Ctx<'_>, q: &str, params: &Value) -> Result<Option<Value>> {
    let requested_size = js_max(1.0, number_or(field(params, "size"), 10.0));
    let scope_hits = |resp: &Value, expected_compact: &str, prefix_compact: &str| -> (bool, Vec<Value>) {
        let rows = results_of(resp);
        let exact = rows.iter().any(|row| {
            strip_non_alnum(&fold_value(field(row, "postcode"))) == expected_compact
                || strip_non_alnum(&fold_value(field(row, "name"))).contains(expected_compact)
                || strip_non_alnum(&fold_value(field(row, "address"))).contains(expected_compact)
        });
        let prefix_hits = rows
            .into_iter()
            .filter(|row| {
                let pc = strip_non_alnum(&fold_value(field(row, "postcode")));
                !pc.is_empty() && pc.starts_with(prefix_compact)
            })
            .collect();
        (exact, prefix_hits)
    };

    // 1. Canada (FSA + LDU)
    if let Some((fsa, ldu)) = match_canadian_postal_code(q) {
        let expected = format!("{}{}", fold(&fsa), fold(&ldu));
        let fsa_folded = fold(&fsa);
        let province_shards = canadian_postal_province_shards(&fsa, &ctx.manifest);
        let mut exact_req = params.clone();
        if !province_shards.is_empty() {
            exact_req = set(exact_req, vec![("shards", strings(&province_shards))]);
        }
        let response = search_nearest_with_budget_fallback(ctx, exact_req).await?;
        let (exact_match, _) = scope_hits(&response, &expected, &fsa_folded);
        if exact_match {
            return Ok(Some(response));
        }
        let mut fsa_req = with(params, vec![("q", Value::String(fsa.clone()))]);
        if !province_shards.is_empty() {
            fsa_req = set(fsa_req, vec![("shards", strings(&province_shards))]);
        }
        let postal_resp = ctx.search(with_type_facet(&fsa_req, "postal_code")).await?;
        let (_, mut fsa_hits) = scope_hits(&postal_resp, &expected, &fsa_folded);
        let active_resp = if !fsa_hits.is_empty() {
            postal_resp
        } else {
            let raw_resp = ctx.search(fsa_req).await?;
            fsa_hits = scope_hits(&raw_resp, &expected, &fsa_folded).1;
            raw_resp
        };
        if !fsa_hits.is_empty() {
            let out = with(
                &active_resp,
                vec![
                    ("total", num(fsa_hits.len() as f64)),
                    ("size", num(requested_size)),
                    ("results", Value::Array(slice_to(fsa_hits, requested_size))),
                    ("resolvedQuery", Value::String(fsa)),
                ],
            );
            return Ok(Some(set_stats(out, vec![("plannerLane", json!("osmPostalFsaFallback"))])));
        }
        return Ok(Some(response));
    }

    // 2. United Kingdom (`SW1A 2AA`, `EC1A 1BB`, `BT1 5GS`)
    if let Some((outward, inward)) = match_uk_postal_code(q) {
        let preferred: &[&str] = if outward.starts_with("BT") { &["united-kingdom"] } else { &["great-britain", "united-kingdom"] };
        let uk_shards = manifest_has_shards(&ctx.manifest, preferred);
        if !uk_shards.is_empty() {
            let primary = vec![uk_shards[0].clone()];
            let normalized = format!("{outward} {inward}");
            let expected = fold(&format!("{outward}{inward}"));
            let out_folded = fold(&outward);
            let req = with(params, vec![("q", Value::String(normalized)), ("shards", strings(&primary))]);
            let resp = ctx.search(req).await?;
            if scope_hits(&resp, &expected, &out_folded).0 {
                return Ok(Some(set_stats(resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&primary))])));
            }
            let out_req = with(params, vec![("q", Value::String(outward.clone())), ("shards", strings(&primary))]);
            let postal_resp = ctx.search(with_type_facet(&out_req, "postal_code")).await?;
            let (_, mut hits) = scope_hits(&postal_resp, &expected, &out_folded);
            let active = if !hits.is_empty() {
                postal_resp
            } else {
                let raw = ctx.search(out_req).await?;
                hits = scope_hits(&raw, &expected, &out_folded).1;
                raw
            };
            if !hits.is_empty() {
                let out = with(
                    &active,
                    vec![
                        ("total", num(hits.len() as f64)),
                        ("size", num(requested_size)),
                        ("results", Value::Array(slice_to(hits, requested_size))),
                        ("resolvedQuery", Value::String(outward)),
                    ],
                );
                return Ok(Some(set_stats(out, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&primary))])));
            }
            if results_len(&resp) > 0 {
                return Ok(Some(set_stats(resp, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&primary))])));
            }
        }
    }

    // 3. Netherlands (`1012 JS` / `1012JS`)
    if let Some((digits, letters)) = match_nl_postal_code(q) {
        let nl_shards = manifest_has_shards(&ctx.manifest, &["netherlands"]);
        if !nl_shards.is_empty() {
            let compact = format!("{digits}{letters}");
            let spaced = format!("{digits} {letters}");
            let expected = fold(&compact);
            let prefix = fold(&digits);
            let compact_resp = ctx.search(with(params, vec![("q", Value::String(compact)), ("shards", strings(&nl_shards))])).await?;
            if results_len(&compact_resp) > 0 {
                return Ok(Some(set_stats(compact_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&nl_shards))])));
            }
            let spaced_resp = ctx.search(with(params, vec![("q", Value::String(spaced)), ("shards", strings(&nl_shards))])).await?;
            if results_len(&spaced_resp) > 0 {
                return Ok(Some(set_stats(spaced_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&nl_shards))])));
            }
            let prefix_req = with(params, vec![("q", Value::String(digits.clone())), ("shards", strings(&nl_shards))]);
            let prefix_resp = ctx.search(with_type_facet(&prefix_req, "postal_code")).await?;
            let (_, hits) = scope_hits(&prefix_resp, &expected, &prefix);
            if !hits.is_empty() {
                let out = with(
                    &prefix_resp,
                    vec![
                        ("total", num(hits.len() as f64)),
                        ("size", num(requested_size)),
                        ("results", Value::Array(slice_to(hits, requested_size))),
                        ("resolvedQuery", Value::String(digits)),
                    ],
                );
                return Ok(Some(set_stats(out, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&nl_shards))])));
            }
            return Ok(Some(set_stats(compact_resp, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&nl_shards))])));
        }
    }

    // 4. Hyphenated numeric postal codes: JP (`100-0001`), BR (`01310-100`), PL (`00-001`), PT (`1100-148`)
    if let Some((shard_name, left, right)) = match_hyphen_postal_code(q) {
        let shards = manifest_has_shards(&ctx.manifest, &[shard_name]);
        if !shards.is_empty() {
            let hyphen = format!("{left}-{right}");
            let compact = format!("{left}{right}");
            let expected = fold(&compact);
            let prefix = fold(&left);
            let exact_resp = ctx.search(with(params, vec![("q", Value::String(hyphen.clone())), ("shards", strings(&shards))])).await?;
            if results_len(&exact_resp) > 0 {
                return Ok(Some(set_stats(exact_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&shards))])));
            }
            if shard_name == "japan" {
                let compact_resp = ctx.search(with(params, vec![("q", Value::String(compact)), ("shards", strings(&shards))])).await?;
                if results_len(&compact_resp) > 0 {
                    return Ok(Some(set_stats(compact_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&shards))])));
                }
            }
            let prefix_req = with(params, vec![("q", Value::String(left.clone())), ("shards", strings(&shards))]);
            let postal_resp = ctx.search(with_type_facet(&prefix_req, "postal_code")).await?;
            let (_, mut hits) = scope_hits(&postal_resp, &expected, &prefix);
            let active = if !hits.is_empty() {
                postal_resp
            } else {
                let raw = ctx.search(prefix_req).await?;
                hits = scope_hits(&raw, &expected, &prefix).1;
                raw
            };
            if !hits.is_empty() {
                let out = with(
                    &active,
                    vec![
                        ("total", num(hits.len() as f64)),
                        ("size", num(requested_size)),
                        ("results", Value::Array(slice_to(hits, requested_size))),
                        ("resolvedQuery", Value::String(left)),
                    ],
                );
                return Ok(Some(set_stats(out, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&shards))])));
            }
            return Ok(Some(set_stats(exact_resp, vec![("plannerLane", json!("osmPostalPrefixFallback")), ("osmIntentCoverageShards", strings(&shards))])));
        }
    }

    // 5. Pure 5–6 digit numeric postcodes (`06600`, `90210`, `018956`, `110001`, `10117`)
    let trimmed = q.trim();
    if matches!(trimmed.len(), 5 | 6) && trimmed.bytes().all(|b| b.is_ascii_digit()) && ctx.has("authorityLookup") {
        if let Ok(lookup) = authority_lookup_cached(ctx, trimmed).await {
            let mut shards: Vec<String> = Vec::new();
            let comma_suffix = format!(", {trimmed}");
            let space_suffix = format!(" {trimmed}");
            if let Some(matches) = field(&lookup, "matches").and_then(Value::as_array) {
                for item in matches {
                    let text = js_string_or_empty(field(item, "text"));
                    let is_exact_or_suffix = text == trimmed || text.ends_with(&comma_suffix) || text.ends_with(&space_suffix);
                    if !is_exact_or_suffix {
                        continue;
                    }
                    if let Some(list) = field(item, "shards").and_then(Value::as_array) {
                        for s in list.iter().filter_map(Value::as_str) {
                            if !shards.iter().any(|seen| seen == s) {
                                shards.push(s.to_string());
                                if shards.len() >= 6 {
                                    break;
                                }
                            }
                        }
                    }
                    if shards.len() >= 6 {
                        break;
                    }
                }
            }
            if !shards.is_empty() {
                let req = with(params, vec![("q", Value::String(trimmed.to_string())), ("shards", strings(&shards))]);
                let postal_resp = ctx.search(with_type_facet(&req, "postal_code")).await?;
                if results_len(&postal_resp) > 0 {
                    return Ok(Some(set_stats(postal_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&shards))])));
                }
                let raw_resp = ctx.search(req).await?;
                if results_len(&raw_resp) > 0 {
                    return Ok(Some(set_stats(raw_resp, vec![("plannerLane", json!("osmPostalExact")), ("osmIntentCoverageShards", strings(&shards))])));
                }
            }
        }
    }

    Ok(None)
}

/// Map Canada Post's official FSA first-letter allocation to known shard ids
/// present in `manifest["shards"]`.
fn canadian_postal_province_shards(fsa: &str, manifest: &Value) -> Vec<String> {
    let Some(first) = fsa.bytes().next().map(|b| b.to_ascii_uppercase()) else { return Vec::new() };
    let candidates: &[&str] = match first {
        b'A' => &["newfoundland-and-labrador"],
        b'B' => &["nova-scotia"],
        b'C' => &["prince-edward-island"],
        b'E' => &["new-brunswick"],
        b'G' | b'H' | b'J' => &["quebec"],
        b'K' | b'L' | b'M' | b'N' | b'P' => &["ontario"],
        b'R' => &["manitoba"],
        b'S' => &["saskatchewan"],
        b'T' => &["alberta"],
        b'V' => &["british-columbia"],
        b'X' => &["northwest-territories", "nunavut"],
        b'Y' => &["yukon"],
        _ => return Vec::new(),
    };
    let Some(shards) = manifest.get("shards").and_then(Value::as_array) else { return Vec::new() };
    candidates
        .iter()
        .filter(|id| shards.iter().any(|s| s.get("id").and_then(Value::as_str) == Some(**id)))
        .map(|id| (*id).to_string())
        .collect()
}

// ------------------------------------------------------------ constraints

fn with_constraint_filters(params: Value, constraints: &OsmConstraints, ctx: &Ctx<'_>) -> Value {
    if constraints.is_empty() {
        return params;
    }
    let mut facets = compile_osm_constraint_filters(constraints, &available_facet_names(&ctx.manifest));
    // Preserve narrower caller filters. Final detail checks enforce the
    // intersection with the natural-language constraints.
    facets.retain(|name, _| params["filters"]["facets"].get(name).is_none());
    if facets.is_empty() {
        return params;
    }
    with_facet_filter(&params, facets.into_iter().collect())
}

// Contact data, levels and dynamic constraint fields live in optional
// sparse pages. Resolve only candidates requiring them, batched by owner.
pub(super) async fn resolve_site_details(ctx: &Ctx<'_>, response: &mut Value, all: bool) -> Result<()> {
    let Some(rows) = response.get_mut("results").and_then(Value::as_array_mut) else { return Ok(()) };
    if !rows.iter().any(|row| row["detailsPending"] == true) {
        return Ok(());
    }
    let mut counts = std::collections::HashMap::new();
    if !all {
        for site in rows.iter().filter_map(site_key) {
            *counts.entry(site).or_insert(0usize) += 1;
        }
    }
    let mut groups = std::collections::BTreeMap::<String, Vec<usize>>::new();
    for (slot, row) in rows.iter().enumerate() {
        if row["detailsPending"] != true || !(all || site_key(row).is_some_and(|key| counts[&key] > 1)) {
            continue;
        }
        groups.entry(json_key(&[row["shard"].clone(), row["generation"].clone()])).or_default().push(slot);
    }
    for slots in groups.into_values() {
        let first = &rows[slots[0]];
        let context = json!({"shard": first["shard"], "generation": first["generation"], "preview": false});
        let request: Vec<_> = slots.iter().map(|&i| json!([rows[i]["index"], rows[i]["score"].as_f64().unwrap_or(0.0)])).collect();
        let docs = ctx.engine.call("hydrateRows", json!({"rows": request, "context": context})).await?;
        for (i, slot) in slots.into_iter().enumerate() {
            let row = &mut rows[slot];
            let doc = &docs[i];
            if doc.is_null() || row["id"] != doc["id"] || doc["detailsPending"] == true {
                return Err(Error::new("Rangefind place details unavailable."));
            }
            for field in ["geometry", "details"] {
                if !doc[field].is_null() {
                    row[field] = doc[field].clone();
                }
            }
            row.as_object_mut().unwrap().remove("detailsPending");
        }
    }
    Ok(())
}

fn constrained_response(response: &Value, constraints: &OsmConstraints, raw: &Value, requested_size: f64) -> Result<Value> {
    let options = ConstraintOptions::from_params(raw);
    let mut evaluated: Vec<(bool, Value)> = Vec::new();
    for result in results_of(response) {
        evaluated.push(evaluate_and_annotate(&result, constraints, &options)?);
    }
    let candidates = evaluated.len();
    // Apply constraints before selecting between duplicate representations.
    let matches = evaluated.into_iter().filter(|(matches, _)| *matches).map(|(_, result)| result).collect();
    let mut distinct = collapse_site_duplicates(with(response, vec![("results", Value::Array(matches))]));
    let results = slice_to(std::mem::take(distinct["results"].as_array_mut().unwrap()), requested_size);
    let approximate = match field(response, "approximate") {
        Some(value) if truthy_value(value) => value.clone(),
        _ => {
            let size = number_or(field(response, "size"), candidates as f64);
            json!(candidates as f64 >= size)
        }
    };
    let matched = results.len();
    let out = set(
        distinct,
        vec![("total", num(matched as f64)), ("size", num(requested_size)), ("results", Value::Array(results)), ("approximate", approximate)],
    );
    Ok(with_stats(
        &out,
        vec![
            ("osmConstraints", constraints.to_json()),
            ("osmConstraintCandidates", num(candidates as f64)),
            ("osmConstraintMatches", num(matched as f64)),
        ],
    ))
}

/// `rawParams.query ?? rawParams.q ?? ""`.
fn query_param(raw: &Value) -> String {
    let value = match field(raw, "query") {
        Some(value) if !value.is_null() => Some(value),
        _ => match field(raw, "q") {
            Some(value) if !value.is_null() => Some(value),
            _ => None,
        },
    };
    js_string_or_empty(value)
}

/// `Math.max(1, Math.min(100, Math.floor(Number(rawParams.limit ?? rawParams.size ?? fallback))))`.
fn requested_limit(raw: &Value, fallback: f64) -> f64 {
    let value = match field(raw, "limit") {
        Some(value) if !value.is_null() => Some(value),
        _ => field(raw, "size").filter(|value| !value.is_null()),
    };
    js_max(1.0, js_min(100.0, number_nullish(value, fallback).floor()))
}

/// `searchAlongRouteOsm(engine, rawParams)`.
pub async fn search_along_route(ctx: &Ctx<'_>, raw: &Value) -> Result<Value> {
    if !ctx.has("search") {
        return Err(Error::new("route search requires a Rangefind search engine"));
    }
    let route = field(raw, "route").filter(|route| truthy_value(route)).cloned();
    let Some(route) = route else {
        return Err(Error::new("route search requires an encoded polyline or GeoJSON route"));
    };
    let requested_size = requested_limit(raw, 20.0);
    let parsed = parse_osm_constraints(&query_param(raw), field(raw, "constraints"));
    let lexicon = engine_category_lexicon(ctx).await;
    let category = lookup_category(&lexicon, &parsed.query).or_else(|| lookup_category_fuzzy(&lexicon, &parsed.query));
    let dynamic = parsed.constraints.open_now() || !parsed.constraints.is_empty();
    let candidate_size = js_min(100.0, if dynamic { js_max(32.0, requested_size * 4.0) } else { requested_size });
    let corridor = match field(raw, "corridorMeters") {
        None => json!(1500),
        Some(value) => value.clone(),
    };
    let mut engine_options = spread(raw);
    for key in [
        "route", "query", "q", "corridorMeters", "limit", "constraints", "at", "now", "timeZone", "includeUnknownOpenNow",
        "requireCompleteOpeningHours", "routePositionMeters", "routeDirection", "viewport", "polylinePrecision", "size", "geo",
    ] {
        engine_options.remove(key);
    }
    let engine_options = Value::Object(engine_options);
    let mut params = with(
        &engine_options,
        vec![("q", json!(if category.is_some() { "" } else { parsed.query.as_str() })), ("size", num(candidate_size))],
    );
    if let Some(category) = &category {
        params = with_type_facet(&params, &category.type_);
    }
    let mut geo = match field(raw, "geo") {
        Some(value) if truthy_value(value) => spread(value),
        _ => Obj::new(),
    };
    geo.insert("route".into(), route);
    geo.insert("corridorMeters".into(), corridor.clone());
    for key in ["polylinePrecision", "routePositionMeters", "routeDirection", "viewport"] {
        set_opt(&mut geo, key, field(raw, key).cloned());
    }
    geo.insert("sort".into(), json!("route"));
    params = set(params, vec![("geo", Value::Object(geo))]);
    params = with_constraint_filters(params, &parsed.constraints, ctx);
    let mut response = ctx.search(params).await?;
    resolve_site_details(ctx, &mut response, !parsed.constraints.is_empty()).await?;
    let constrained = constrained_response(&response, &parsed.constraints, raw, requested_size)?;
    let resolved = match &category {
        Some(category) if !category.label.is_empty() => category.label.clone(),
        _ => parsed.query.clone(),
    };
    let direction = if field(raw, "routeDirection") == Some(&json!("reverse")) { "reverse" } else { "forward" };
    let out = set(constrained, vec![("resolvedQuery", Value::String(resolved))]);
    Ok(with_stats(
        &out,
        vec![
            ("plannerLane", json!("osmRouteCorridor")),
            ("osmIntentRouteCategory", category.map(|category| json!(category.type_)).filter(|v| truthy_value(v)).unwrap_or(Value::Null)),
            ("osmIntentRouteCorridorMeters", num(crate::util::json::to_number(&corridor))),
            ("osmIntentRouteDirection", json!(direction)),
        ],
    ))
}

fn allows_exact_locality(intent: Option<&QueryIntent>) -> bool {
    intent.is_none_or(|intent| !intent.has_connector() && intent.category.corrected_from.is_some())
}

fn can_verify_name(ctx: &Ctx<'_>, params: &Value) -> bool {
    number_nullish(field(params, "page"), 1.0) == 1.0
        && !["geo", "near", "filters", "facets", "vector", "sort", "highlight"].iter().any(|key| is_truthy(field(params, key)))
        && params["includeResults"] != false && params["authority"] != false && params["rerank"] != false && ctx.has("hydrateRows")
}

struct ExactLocality {
    place: Locality,
    winner: Value,
    local: Option<Value>,
}

// Verify a unique name or a population-weighted locality directly.
// Never fan out for an optional lookup.
async fn exact_locality_hit(ctx: &Ctx<'_>, params: &Value, unique_only: bool) -> Option<ExactLocality> {
    if !can_verify_name(ctx, params) {
        return None;
    }
    let q = params["q"].as_str()?.trim();
    let name = fold(q);
    if name.is_empty() || has_ascii_digit(&name) {
        return None;
    }
    let regions = ctx.manifest["shards"].as_array();
    let mut scope = explicit_shard_scope(params);
    if !nullish(field(params, "shards")) && (scope.len() != 1 || !regions?.iter().any(|r| r["id"] == scope[0])) {
        return None;
    }
    let unique = |items: &Value, full: bool| -> Option<Value> {
        let mut exact = items.as_array()?.iter().filter(|item| {
            item["full"] != false && (!full || is_truthy(field(item, "full"))) && fold_value(field(item, "text")) == name
        });
        let item = exact.next()?;
        exact.next().is_none().then(|| item.clone())
    };
    let mut winner = Value::Null;
    let mut local = None;
    let mut unique_at_root = true;
    let mut population_proof = None;
    if scope.is_empty() {
        let lookup = authority_lookup_cached(ctx, q).await.ok()?;
        if !lookup.is_null() {
            winner = match unique(&lookup["matches"], true) {
                Some(item) => item,
                None if !unique_only => {
                    // Multiple spellings may fold together (Paris, París). Only
                    // accept a sole highest weight backed by live population.
                    let mut matches = lookup["matches"].as_array()?.iter()
                        .filter(|item| item["full"] == true && fold_value(item.get("text")) == name)
                        .collect::<Vec<_>>();
                    matches.sort_by(|a, b| compare_numbers(number(b.get("weight")), number(a.get("weight"))));
                    let [best, next, ..] = matches.as_slice() else { return None };
                    let weight = best["weight"].as_f64()?;
                    if weight <= next["weight"].as_f64()? || best["count"].as_f64()? <= 1.0 || best["doc"].is_null() {
                        return None;
                    }
                    population_proof = Some(weight);
                    (*best).clone()
                }
                None => return None,
            };
            unique_at_root = winner["count"].as_f64() == Some(1.0);
            if unique_only && !unique_at_root {
                return None;
            }
            scope = explicit_shard_scope(&winner);
            if scope.len() > 1 {
                return None;
            }
        } else if let Some(regions) = regions {
            if is_truthy(field(&ctx.manifest, "suggest_routing")) {
                return None;
            }
            // A region name is a routing hint for legacy roots only.
            scope = regions.iter().filter_map(|region| region["id"].as_str()).filter(|id| {
                let key = fold(id);
                key.encode_utf16().count() >= 3 && (name == key || name.starts_with(&format!("{key} ")) || name.ends_with(&format!(" {key}")))
            }).map(str::to_owned).collect();
            if scope.is_empty() && ctx.has("localityShardHint") {
                let hint = ctx.engine.call("localityShardHint", Value::String(name.clone())).await.ok()?;
                let id = hint.as_str()?;
                if !regions.iter().any(|region| region["id"] == id) {
                    return None;
                }
                scope.push(id.to_owned());
            }
            if scope.len() != 1 {
                return None;
            }
        }
    }
    // Recheck unique names against their current shard and generation.
    if winner["doc"].is_null() || (regions.is_some() && winner["count"].as_f64() == Some(1.0)) {
        if !ctx.has("suggest") || (if regions.is_some() { scope.len() != 1 } else { !ctx.manifest["generations"].is_array() }) {
            return None;
        }
        let size = number_or(field(params, "size"), 0.0).floor().clamp(32.0, 50.0);
        let mut request = json!({ "q": q, "size": num(size) });
        if !scope.is_empty() {
            request["shards"] = strings(&scope);
        }
        let page = ctx.suggest(request).await.ok()?;
        winner = unique(&page["suggestions"], false)?;
        local = Some(page);
    }
    let unique = winner["count"].as_f64()? == 1.0;
    if (unique_only && !unique) || winner["doc"].as_u64().is_none() || (!unique && winner["weight"].as_f64()? <= winner["count"].as_f64()?)
        || (regions.is_some() && winner["docShard"].as_str()? != scope.first()?)
    {
        return None;
    }
    let mut item = json!({ "doc": winner["doc"], "docShard": winner["docShard"], "generation": winner["generation"] });
    hydrate_osm_suggestions(ctx, std::slice::from_mut(&mut item)).await;
    let hit = item.get("result")?;
    let kind = hit["type"].as_str()?;
    if population_proof.is_some_and(|weight| hit["population"].as_f64() != Some(weight))
        || hit["category"] != "place" || !LOCALITY_TYPES.contains(&kind)
        || (matches!(kind, "village" | "hamlet") && (!unique_at_root || !unique))
        || (!hit["index"].is_null() && hit["index"] != winner["doc"])
        || (!winner["docShard"].is_null() && !hit["shard"].is_null() && hit["shard"] != winner["docShard"])
        || (!winner["generation"].is_null() && !hit["generation"].is_null() && hit["generation"] != winner["generation"])
        || hit["name"].as_str()?.is_empty() || !hit["lat"].is_number() || !hit["lon"].is_number()
    {
        return None;
    }
    let mut doc = hit.as_object()?.clone();
    if fold_value(field(hit, "name")) != name {
        let verified = match hit["aliases"].as_array() {
            Some(aliases) => aliases.iter().any(|alias| fold_value(Some(alias)) == name),
            None => ctx.manifest["meta"]["source"] == "OpenStreetMap",
        };
        if !unique || !unique_at_root || !verified {
            return None;
        }
        doc.insert("matchedAlias".into(), winner["text"].clone());
    }
    Some(ExactLocality { place: Locality { doc, search_stats: None }, winner, local })
}

// Recover a unique primary name or a full alias retained on the live document.
// The winning ordinal belongs to one shard and, for updates, one generation.
async fn recover_exact_name(ctx: &Ctx<'_>, params: &Value, response: &Value) -> Option<Value> {
    if response["total"].as_f64() != Some(0.0) || response["results"].as_array().is_some_and(|rows| !rows.is_empty())
        || number_nullish(field(params, "page"), 1.0) != 1.0 || !nullish(field(params, "shards"))
        || ["geo", "near", "filters", "facets", "vector", "sort"].iter().any(|key| is_truthy(field(params, key)))
        || params["includeResults"] == false || params["authority"] == false || !ctx.has("hydrateRows")
    {
        return None;
    }
    let q = params["q"].as_str()?;
    let name = fold(q);
    if !name.contains(' ') || has_ascii_digit(&name) {
        return None;
    }
    let unique = |items: &Value, full: bool| -> Option<Value> {
        let mut exact = items.as_array()?.iter().filter(|item| {
            (!full || is_truthy(field(item, "full"))) && fold_value(field(item, "text")) == name
        });
        let item = exact.next()?;
        (exact.next().is_none() && item["count"].as_f64() == Some(1.0)).then(|| item.clone())
    };
    let mut candidate = Value::Null;
    if !ctx.manifest["generations"].is_array() {
        let lookup = authority_lookup_cached(ctx, q).await.ok()?;
        candidate = unique(&lookup["matches"], true)?;
        if candidate["doc"].is_null() && candidate["shards"].as_array()?.len() != 1 {
            return None;
        }
    }
    if candidate["doc"].is_null() {
        if !ctx.has("suggest") {
            return None;
        }
        let mut request = json!({ "q": q, "size": 8 });
        if let Some(shards) = candidate.get("shards") {
            request["shards"] = shards.clone();
        }
        let local = ctx.suggest(request).await.ok()?;
        candidate = unique(&local["suggestions"], false)?;
    }
    if candidate["doc"].is_null() {
        return None;
    }
    let mut item = json!({ "doc": candidate["doc"], "docShard": candidate["docShard"], "generation": candidate["generation"] });
    hydrate_osm_suggestions(ctx, std::slice::from_mut(&mut item)).await;
    let mut hit = item.get("result")?.clone();
    if !is_truthy(hit.get("name"))
        || (!hit["index"].is_null() && hit["index"] != candidate["doc"])
        || (is_truthy(candidate.get("docShard")) && !hit["shard"].is_null() && hit["shard"] != candidate["docShard"])
        || (!candidate["generation"].is_null() && !hit["generation"].is_null() && hit["generation"] != candidate["generation"])
    {
        return None;
    }
    if fold_value(hit.get("name")) != name {
        hit["matchedAlias"] = Value::String(exact_alias(&hit, &name)?.to_owned());
    }
    let mut stats = stats_of(response);
    stats.insert("plannerLane".into(), json!("osmExactNameFallback"));
    for key in ["exact", "topKProven", "totalExact"] {
        stats.insert(key.into(), Value::Bool(false));
    }
    Some(json!({
        "total": 1, "page": 1, "size": params["size"], "approximate": true,
        "results": [hit], "resolvedQuery": hit["name"], "stats": stats
    }))
}

/// `searchOsmQuery(engine, rawParams)`.
pub async fn search_osm_query(ctx: &Ctx<'_>, raw: &Value) -> Result<Value> {
    if is_truthy(field(raw, "route")) {
        return search_along_route(ctx, raw).await;
    }
    let parsed = parse_osm_constraints(&query_param(raw), field(raw, "constraints"));
    let active = !parsed.constraints.is_empty();
    let requested_size = requested_limit(raw, 10.0);
    let place_ranking = raw["placeRanking"] == true;
    if !active {
        let params = with(raw, vec![("q", Value::String(parsed.query.clone())), ("size", num(requested_size))]);
        let mut response = search_osm_query_base(ctx, &params).await?;
        resolve_site_details(ctx, &mut response, place_ranking).await?;
        let mut response = collapse_site_duplicates(response);
        let dedup_removed = super::quality::dedup_normalized_contacts(&mut response);
        if dedup_removed > 0 {
            if let Some(total) = response["total"].as_u64() {
                response["total"] = json!(total.saturating_sub(dedup_removed as u64));
            }
            response["approximate"] = json!(true);
            response = set_stats(response, vec![("crossSourceDuplicates", num(dedup_removed as f64))]);
        }
        return Ok(recover_exact_name(ctx, &params, &response).await.unwrap_or(response));
    }
    // Iterative deepening for openNow / constrained pagination instead of a hard 100-row cap.
    let tiers: &[f64] = &[64.0, 128.0, 256.0, 512.0, 1000.0];
    let min_first = js_max(32.0, requested_size * 4.0);
    let start_idx = tiers.iter().position(|&t| t >= min_first).unwrap_or(tiers.len() - 1);
    let mut last_out = Value::Null;
    let mut steps = 0usize;
    for &candidate_size in &tiers[start_idx..] {
        steps += 1;
        let params = with(raw, vec![("q", Value::String(parsed.query.clone())), ("size", num(candidate_size))]);
        let params = with_constraint_filters(params, &parsed.constraints, ctx);
        let mut response = search_osm_query_base(ctx, &params).await?;
        resolve_site_details(ctx, &mut response, true).await?;
        let raw_len = results_len(&response) as f64;
        let total = total_of(&response);
        let out = constrained_response(&response, &parsed.constraints, raw, requested_size)?;
        let matched = results_len(&out) as f64;
        last_out = out;
        if matched >= requested_size || raw_len < candidate_size || (total > 0.0 && total <= raw_len) {
            break;
        }
    }
    if steps > 1 {
        last_out = set_stats(last_out, vec![("osmConstraintDeepeningSteps", num(steps as f64))]);
    }
    Ok(last_out)
}

// ------------------------------------------------------------ suggestions

/// `resolveOsmSuggestion(engine, suggestion)`.
pub async fn resolve_osm_suggestion(ctx: &Ctx<'_>, suggestion: &Value) -> Result<Value> {
    let selection = match field(suggestion, "selection") {
        Some(value) if truthy_value(value) => value,
        _ => suggestion,
    };
    let doc = field(selection, "doc");
    let index = number(doc.and_then(|doc| field(doc, "index"))).floor();
    if !is_truthy(doc) || !index.is_finite() || index < 0.0 {
        return Err(Error::new("resolveOsmSuggestion requires a suggestion carrying selection.doc"));
    }
    if !ctx.has("hydrateRows") {
        return Err(Error::new("resolveOsmSuggestion requires an engine exposing hydrateRows"));
    }
    let doc = doc.unwrap();
    let shard = field(doc, "shard").filter(|shard| truthy_value(shard)).cloned();
    let mut context = match &shard {
        Some(shard) => json!({ "shard": shard }),
        None => json!({}),
    };
    if !doc["generation"].is_null() {
        context["generation"] = doc["generation"].clone();
    }
    let results = ctx.engine.call("hydrateRows", json!({ "rows": [[num(index), 0]], "context": context })).await?;
    let result = results.get(0).filter(|value| truthy_value(value)).cloned();
    let query = js_string_or_empty(first_truthy_of(&[field(selection, "query"), field(suggestion, "text")]));
    let resolved = if !query.is_empty() {
        Value::String(query)
    } else {
        result.as_ref().and_then(|result| field(result, "name")).filter(|name| !name.is_null()).cloned().unwrap_or(json!(""))
    };
    let mut stats = Obj::new();
    stats.insert("plannerLane".into(), json!("osmSuggestEntity"));
    stats.insert("osmSuggestEntityIndex".into(), num(index));
    if let Some(shard) = shard {
        stats.insert("osmSuggestEntityShard".into(), shard);
    }
    Ok(json!({
        "total": if result.is_some() { 1 } else { 0 },
        "page": 1,
        "size": 1,
        "approximate": false,
        "results": result.map(|result| vec![result]).unwrap_or_default(),
        "resolvedQuery": resolved,
        "stats": Value::Object(stats)
    }))
}

fn first_truthy_of<'a>(values: &[Option<&'a Value>]) -> Option<&'a Value> {
    values.iter().copied().find(|value| is_truthy(*value)).flatten()
}

/// `suggestionHydrationContext(count)` from `runtime.js`.
fn suggestion_hydration_context(count: usize) -> Obj {
    let mut out = Obj::new();
    out.insert("hasTextTerms".into(), json!(false));
    out.insert("preferDocPages".into(), if count > 1 { json!("force") } else { json!(false) });
    out
}

/// `hydrateOsmSuggestions(engine, suggestions)`: sets `result` on each
/// suggestion whose best document hydrated.
pub async fn hydrate_osm_suggestions(ctx: &Ctx<'_>, suggestions: &mut [Value]) {
    if !ctx.has("hydrateRows") {
        return;
    }
    struct Group {
        key: String,
        context: Obj,
        slots: Vec<(Value, Option<Value>)>,
    }
    let group_key = |item: &Value| {
        let nullish_or = |key: &str| field(item, key).cloned().unwrap_or(Value::Null);
        json_key(&[nullish_or("docShard"), nullish_or("generation")])
    };
    let mut groups: Vec<Group> = Vec::new();
    for item in suggestions.iter() {
        if nullish(field(item, "doc")) {
            continue;
        }
        let key = group_key(item);
        let position = match groups.iter().position(|group| group.key == key) {
            Some(position) => position,
            None => {
                let mut context = Obj::new();
                if is_truthy(field(item, "docShard")) {
                    context.insert("shard".into(), field(item, "docShard").cloned().unwrap());
                }
                if !nullish(field(item, "generation")) {
                    context.insert("generation".into(), field(item, "generation").cloned().unwrap());
                }
                groups.push(Group { key, context, slots: Vec::new() });
                groups.len() - 1
            }
        };
        let doc = field(item, "doc").cloned().unwrap();
        if !groups[position].slots.iter().any(|(seen, _)| same_value_zero(seen, &doc)) {
            groups[position].slots.push((doc, None));
        }
    }
    if groups.is_empty() {
        return;
    }
    let outcomes = join_all(groups.iter().map(|group| {
        let mut context = suggestion_hydration_context(group.slots.len());
        for (key, value) in &group.context {
            context.insert(key.clone(), value.clone());
        }
        let rows: Vec<Value> = group.slots.iter().map(|(ordinal, _)| json!([ordinal, 0])).collect();
        ctx.engine.call("hydrateRows", json!({ "rows": rows, "context": Value::Object(context) }))
    }))
    .await;
    for (group, outcome) in groups.iter_mut().zip(outcomes) {
        let Ok(Value::Array(results)) = outcome else { continue };
        for (index, slot) in group.slots.iter_mut().enumerate() {
            if let Some(hit) = results.get(index).filter(|hit| truthy_value(hit)) {
                slot.1 = Some(hit.clone());
            }
        }
    }
    for item in suggestions.iter_mut() {
        if nullish(field(item, "doc")) {
            continue;
        }
        let key = group_key(item);
        let doc = field(item, "doc").cloned().unwrap();
        let hit = groups
            .iter()
            .find(|group| group.key == key)
            .and_then(|group| group.slots.iter().find(|(seen, _)| same_value_zero(seen, &doc)))
            .and_then(|(_, hit)| hit.clone());
        if let (Some(hit), Some(map)) = (hit, item.as_object_mut()) {
            map.insert("result".into(), hit);
        }
    }
}

/// `suggestOsmQuery(engine, rawParams)`.
pub async fn suggest_osm_query(ctx: &Ctx<'_>, raw: &Value) -> Result<Value> {
    let original_q = js_string_or_empty(field(raw, "q"));
    let original_len = len16(&original_q) as f64;
    let parsed_offset = number(field(raw, "inputOffset"));
    let input_offset = if parsed_offset.is_finite() { js_max(0.0, js_min(original_len, parsed_offset.floor())) } else { original_len };
    let input = crate::util::jsstr::prefix16(&original_q, input_offset as usize);
    let mut params = spread(raw);
    params.remove("inputOffset");
    params.remove("near");
    params.insert("q".into(), Value::String(input.clone()));
    let hydrate_requested = params.get("hydrate") == Some(&Value::Bool(true));
    params.remove("hydrate");
    let params = Value::Object(params);
    let requested_size = js_max(1.0, js_min(50.0, number_or(field(&params, "size"), 8.0).floor()));
    let anchor = near_anchor(raw).or_else(|| viewport_anchor(field(raw, "geo").and_then(|geo| field(geo, "box"))));
    let mut coverage = match anchor {
        Some(anchor) if nullish(field(&params, "shards")) => anchor_coverage_shards(ctx, anchor),
        _ => Vec::new(),
    };
    let q = trim(&input).to_string();
    let lexicon = engine_category_lexicon(ctx).await;
    let intent = parse_osm_query_intent(&q, &lexicon);
    if let Some(intent) = intent.as_ref().filter(|intent| !intent.locality.is_empty() && intent.category.corrected_from.is_none()) {
        let mut request = set(params, vec![("q", Value::String(intent.locality.clone()))]);
        if !coverage.is_empty() {
            request = set(request, vec![("shards", strings(&coverage))]);
        }
        request = set(request, vec![("size", num(js_max(32.0, requested_size)))]);
        let locality_response = ctx.suggest(request).await?;
        let suggestions: Vec<Value> = match field(&locality_response, "suggestions") {
            Some(Value::Array(items)) => items
                .iter()
                .filter(|item| {
                    let text = js_string(field(item, "text"));
                    if has_house_number(&text) || is_truthy(field(item, "house_number")) {
                        return false;
                    }
                    if let Some(cat) = field(item, "category").and_then(Value::as_str) {
                        if !cat.is_empty() && cat != "place" {
                            return false;
                        }
                    }
                    if let Some(kind) = field(item, "type").and_then(Value::as_str) {
                        if !kind.is_empty() && kind != "place" && kind != "locality" && !is_locality_type(Some(&Value::String(kind.to_string()))) {
                            return false;
                        }
                    }
                    if let Some(res) = field(item, "result") {
                        if let Some(cat) = field(res, "category").and_then(Value::as_str) {
                            if !cat.is_empty() && cat != "place" {
                                return false;
                            }
                        }
                        if let Some(kind) = field(res, "type").and_then(Value::as_str) {
                            if !kind.is_empty() && !is_locality_type(Some(&Value::String(kind.to_string()))) {
                                return false;
                            }
                        }
                    }
                    true
                })
                .map(|item| {
                    let base = without(item, &["doc", "docs", "docShard", "generation", "result", "results"]);
                    let text = js_string(field(item, "text"));
                    let label = if intent.order == "locality-category" {
                        format!("{text} {}", intent.category.label)
                    } else {
                        format!("{} {text}", intent.category.label)
                    };
                    with(
                        &base,
                        vec![
                            ("text", Value::String(label)),
                            ("type", json!("category-locality")),
                            ("category", json!(intent.category.type_)),
                            ("locality", field(item, "text").cloned().unwrap_or(Value::Null)),
                        ],
                    )
                })
                .collect(),
            _ => Vec::new(),
        };
        let suggestions = unique_suggestions(suggestions, requested_size);
        let mut stats = vec![("plannerLane", json!("osmSuggestCategoryLocality")), ("osmIntentCategory", json!(intent.category.query))];
        if !coverage.is_empty() {
            stats.push(("osmSuggestCoverageShards", strings(&coverage)));
        }
        let out = with(
            &locality_response,
            vec![("q", Value::String(original_q.clone())), ("inputOffset", num(input_offset)), ("suggestions", Value::Array(suggestions))],
        );
        return Ok(structured_suggestions(&set_stats(out, stats), &input));
    }
    // Prefer a verified complete place name to the advisory map center.
    let routed = is_truthy(field(&ctx.manifest, "suggest_routing")) || ctx.has("localityShardHint");
    let exact = if routed && anchor.is_some()
        && nullish(field(&params, "shards")) && input_offset == original_len
        && allows_exact_locality(intent.as_ref()) && possible_locality_query(&q, &lexicon)
    {
        exact_locality_hit(ctx, &params, true).await
    } else {
        None
    };
    let (response, verified) = if let Some(ExactLocality { place, winner, local: Some(page) }) = exact {
        coverage = vec![js_string(field(&winner, "docShard"))];
        (page, Some(set(winner, vec![("result", Value::Object(place.doc))])))
    } else {
        let mut request = params.clone();
        if !coverage.is_empty() {
            request = set(request, vec![("shards", strings(&coverage))]);
        }
        let size = if has_house_number(&input) { requested_size } else { js_max(32.0, requested_size) };
        request = set(request, vec![("size", num(size))]);
        let page = ctx.suggest(request).await?;
        let destination = match anchor {
            Some(anchor) if !coverage.is_empty() && input_offset == original_len && intent.is_none()
                && can_verify_name(ctx, &params) && possible_locality_query(&q, &lexicon) => {
                super::near_name::verified_destination(ctx, &page, &q, &coverage, anchor).await
            }
            _ => None,
        };
        (page, destination)
    };
    let mut collapsed = collapse_street_suggestions(&response, &set(params, vec![("size", num(requested_size))]));
    let has_exact = verified.is_some();
    if let (Some(winner), Some(items)) = (verified, collapsed["suggestions"].as_array_mut()) {
        let key = fold_value(winner.get("text"));
        items.retain(|item| fold_value(item.get("text")) != key);
        items.insert(0, winner);
        items.truncate(requested_size as usize);
    }
    let mut shaped = set(collapsed, vec![("q", Value::String(original_q)), ("inputOffset", num(input_offset))]);
    if !coverage.is_empty() {
        shaped = set_stats(shaped, vec![("osmSuggestCoverageShards", strings(&coverage))]);
    }
    let mut structured = structured_suggestions(&shaped, &input);
    if hydrate_requested {
        if let Some(Value::Array(items)) = structured.get_mut("suggestions") {
            let start = usize::from(has_exact).min(items.len());
            hydrate_osm_suggestions(ctx, &mut items[start..]).await;
        }
    }
    Ok(structured)
}

#[cfg(test)]
mod named_tests {
    use super::*;
    use crate::osm::query::{OsmCaches, OsmEngine};
    use crate::rt::Runtime;
    use std::rc::Rc;

    #[test]
    fn unique_labels_keep_best_selection_and_refill() {
        let page = json!({"suggestions":[
            {"text":"Café Central","weight":12,"doc":3,"docShard":"x"},
            {"text":"cafe central","weight":4,"doc":42,"docShard":"y"},
            {"text":"Café Central Plaza","weight":2,"doc":10,"docShard":"x"}
        ]});
        let rows = collapse_street_suggestions(&page, &json!({"q":"cafe","size":2}));
        assert_eq!(rows["suggestions"][0]["doc"], 3);
        assert_eq!(rows["suggestions"][1]["doc"], 10);
    }

    #[test]
    fn campus_alias_prefers_prominence_then_distance_but_never_outranks_primary() {
        let mut rows = vec![
            json!({"name":"College Office","matchedAlias":"Cedar College","distanceMeters":100,"prominence":0.1}),
            json!({"name":"Collège Cèdre","title":"Collège Cèdre","matchedAlias":"Cedar College","distanceMeters":250,"prominence":0.3}),
        ];
        rank_named_places(&mut rows);
        assert_eq!(rows[0]["title"], "Collège Cèdre");
        assert_eq!(rows[0]["name"], "Cedar College (Collège Cèdre)");
        rows.push(json!({"name":"Cedar College","distanceMeters":300}));
        rank_named_places(&mut rows);
        assert_eq!(rows[0]["name"], "Cedar College");
    }

    #[test]
    fn scoped_landmark_promotes_verified_rows_without_truncating_a_page() {
        let page = json!({"total":200,"results":[
            {"name":"Tower","city":"London"},
            {"name":"Kingston Tower","city":"Kingston"}
        ]});
        for (query, lane) in [("Kingston Tower","osmGlobalExactText"), ("Towerr Kingston","osmNamedTextLocality")] {
            let params = json!({"q":query,"shards":["east"]});
            let result = scoped_named_text(&params, page.clone());
            assert_eq!(result["results"][0]["name"], "Kingston Tower");
            assert_eq!(result["stats"]["plannerLane"], lane);
            assert_eq!(result["total"], 200);
            assert_eq!(results_len(&result), 2);
            assert_eq!(scoped_named_text(&with(&params, vec![("page",json!(2))]), page.clone()), page);
        }
    }

    struct LocalEngine;
    impl OsmEngine for LocalEngine {
        fn manifest(&self) -> Rc<Value> { Rc::new(json!({"features":{"shards":true,"facetSummaryUint32":true},"shards":[{"id":"one"}]})) }
        fn start_search(&self, _: Value) -> Option<crate::rt::Promise<Value>> {
            panic!("unexpected speculative request")
        }
        fn has(&self, method: &str) -> bool { matches!(method, "suggest" | "hydrateRows" | "search") }
        fn caches(&self) -> Rc<OsmCaches> { Rc::new(OsmCaches::new()) }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                if method == "hydrateRows" {
                    assert_eq!(params["context"]["shard"], "one");
                    assert_eq!(params["rows"].as_array().unwrap().len(), 3);
                    return Ok(json!([
                        {"index":7,"shard":"one","name":"Park Rose Hill","type":"hotel","city":"Oakville","lat":42,"lon":1},
                        {"index":8,"shard":"one","name":"Park Rose Hill","type":"park","city":"Oakville","lat":42,"lon":1},
                        {"index":9,"shard":"one","name":"Park Rose Hill","type":"park","city":"Other","lat":42,"lon":1}
                    ]));
                }
                assert_eq!(params["shards"], json!(["one"]));
                Ok(match (method, params["q"].as_str().unwrap()) {
                    ("search", "cedar") => {
                        assert_eq!(params["filters"]["facets"]["type"], json!(["university"]));
                        json!({"total":1, "results":[{"name":"Cedar University","type":"university","lat":42,"lon":1}]})
                    }
                    ("search", "Oakville") => json!({"total":1,"results":[{"name":"Oakville","type":"city","shard":"one","lat":42,"lon":1}]}),
                    ("search", "Rosehill Oakville" | "Rosehill") => json!({"total":0,"results":[]}),
                    ("suggest", "Park Rosehill") => json!({"suggestions":[
                        {"text":"Park Rosehill","docShard":"one","doc":7,"docs":[7,8,9]},
                        {"text":"Park Rosehill","docShard":"two","doc":10}
                    ]}),
                    _ => panic!("unexpected {method} {params}"),
                })
            })
        }
    }

    #[test]
    fn no_unused_nearest_probe_when_authority_missing() {
        Runtime::new().block_on(async move {
            let q = "Cedar University";
            let intent = crate::osm::query::parse_osm_query_intent(q, None).unwrap();
            let params = json!({"q":q,"shards":["one"]});
            let hit = anchored_exact_text(&Ctx::new(&LocalEngine), q, &params, LatLon {lat:42., lon:1.}, true, Some(&intent)).await?.unwrap();
            assert_eq!(hit["results"][0]["name"], q);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn scoped_category_hydrates_only_matching_park_in_matching_city() {
        Runtime::new().block_on(async move {
            let params = json!({"q":"Park Rosehill Oakville","shards":["one"]});
            let intent = crate::osm::query::parse_osm_query_intent(params["q"].as_str().unwrap(), None).unwrap();
            let response = resolve_named_category_locality(&Ctx::new(&LocalEngine), &intent, &params).await?.unwrap();
            assert_eq!(response["stats"]["plannerLane"], "osmNamedCategoryLocality");
            assert_eq!(results_len(&response), 1);
            assert_eq!(response["results"][0]["index"], 8);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn reverse_address_preserves_components_and_downgrades_centroid_and_interpolated() {
        let rooftop = reverse_address_result(&json!({
            "house_number": "100", "street": "Main St", "city": "Montreal", "country": "CA"
        }));
        assert_eq!(rooftop["locationType"], "ROOFTOP");
        assert!(rooftop["addressComponents"].as_array().unwrap().iter().any(|c| c["types"][0] == "street_number"));
        let centroid = reverse_address_result(&json!({
            "house_number": "100", "street": "Main St", "address_accuracy": "centroid"
        }));
        assert_eq!(centroid["locationType"], "GEOMETRIC_CENTER");
        assert_eq!(centroid["reverseGeocodeAccuracy"], "centroid");
        let ranged = reverse_address_result(&json!({
            "house_number": "100", "street": "Main St", "interpolated": true
        }));
        assert_eq!(ranged["locationType"], "RANGE_INTERPOLATED");
        assert_eq!(ranged["reverseGeocodeAccuracy"], "range");
    }

    #[test]
    fn global_postal_and_single_token_authority_stay_scoped() {
        use std::cell::RefCell;

        struct GlobalPostalMock {
            unscoped: RefCell<Vec<String>>,
        }
        impl OsmEngine for GlobalPostalMock {
            fn manifest(&self) -> Rc<Value> {
                Rc::new(json!({
                    "features": { "shards": true },
                    "suggest_routing": { "format": "rfsuggestroute-v2" },
                    "shards": [
                        { "id": "great-britain" },
                        { "id": "united-kingdom" },
                        { "id": "netherlands" },
                        { "id": "japan" },
                        { "id": "brazil" },
                        { "id": "poland" },
                        { "id": "india" },
                        { "id": "taiwan" },
                        { "id": "thailand" }
                    ]
                }))
            }
            fn has(&self, method: &str) -> bool {
                matches!(method, "search" | "authorityLookup")
            }
            fn caches(&self) -> Rc<OsmCaches> {
                Rc::new(OsmCaches::new())
            }
            fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
                Box::pin(async move {
                    match method {
                        "authorityLookup" => {
                            let s = params["surface"].as_str().unwrap_or("");
                            match s {
                                "110001" => Ok(json!({ "matches": [
                                    { "text": "110001", "weight": 241, "count": 22, "shards": ["poland"] },
                                    { "text": "New Delhi, 110001", "weight": 1, "count": 1, "shards": ["india"] }
                                ] })),
                                "台北101" => Ok(json!({ "matches": [{ "text": "台北101", "weight": 3, "count": 6, "shards": ["taiwan"] }] })),
                                "กรุงเทพ" => Ok(json!({ "matches": [{ "text": "กรุงเทพ", "weight": 18, "count": 18, "shards": ["thailand"] }] })),
                                _ => Ok(json!({ "matches": [] })),
                            }
                        }
                        "search" => {
                            let q = params["q"].as_str().unwrap_or("");
                            if params.get("shards").is_none() {
                                self.unscoped.borrow_mut().push(q.to_string());
                            }
                            match (q, params.get("shards")) {
                                ("SW1A 2AA", Some(s)) if s == &json!(["great-britain"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "10 Downing Street", "postcode": "SW1A 2AA", "city": "London" }] }))
                                }
                                ("1012JS", Some(s)) if s == &json!(["netherlands"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "1 Dam", "postcode": "1012JS", "city": "Amsterdam" }] }))
                                }
                                ("100-0001", Some(s)) if s == &json!(["japan"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "Chiyoda", "postcode": "100-0001", "city": "Tokyo" }] }))
                                }
                                ("01310-100", Some(s)) if s == &json!(["brazil"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "Avenida Paulista", "postcode": "01310-100", "city": "São Paulo" }] }))
                                }
                                ("00-001", Some(s)) if s == &json!(["poland"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "Warszawa", "postcode": "00-001", "city": "Warszawa" }] }))
                                }
                                ("110001", Some(s)) if s == &json!(["poland", "india"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "New Delhi 110001", "postcode": "110001", "city": "New Delhi" }] }))
                                }
                                ("台北101", Some(s)) if s == &json!(["taiwan"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "台北101", "city": "臺北市" }] }))
                                }
                                ("กรุงเทพ", Some(s)) if s == &json!(["thailand"]) => {
                                    Ok(json!({ "total": 1, "results": [{ "name": "กรุงเทพมหานคร", "city": "Bangkok" }] }))
                                }
                                _ => Ok(json!({ "total": 0, "results": [] })),
                            }
                        }
                        _ => Ok(Value::Null),
                    }
                })
            }
        }

        let engine = GlobalPostalMock { unscoped: RefCell::new(Vec::new()) };
        let unscoped = Runtime::new()
            .block_on(async move {
                let ctx = Ctx::new(&engine);
                for q in ["SW1A 2AA", "1012 JS", "100-0001", "01310-100", "00-001", "110001", "台北101", "กรุงเทพ"] {
                    let res = search_osm_query(&ctx, &json!({ "q": q, "size": 5 })).await?;
                    assert!(!res["results"].as_array().unwrap().is_empty(), "expected hits for {q}: {res}");
                }
                Ok::<_, Error>(engine.unscoped.into_inner())
            })
            .expect("ok");
        assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
    }

    #[test]
    fn nl_postcode_beats_short_named_text_authority_split() {
        use std::cell::RefCell;
        use std::rc::Rc;
        use crate::osm::query::host::{OsmCaches, OsmEngine};
        use crate::rt::{LocalFuture, Runtime};

        struct NlPostalMock {
            shards_hit: RefCell<Vec<Value>>,
        }

        impl OsmEngine for NlPostalMock {
            fn manifest(&self) -> Rc<Value> {
                Rc::new(json!({
                    "features": { "shards": true },
                    "suggest_routing": { "format": "rfsuggestroute-v2" },
                    "shards": [{ "id": "netherlands" }, { "id": "japan" }]
                }))
            }
            fn has(&self, method: &str) -> bool {
                matches!(method, "search" | "authorityLookup")
            }
            fn caches(&self) -> Rc<OsmCaches> {
                Rc::new(OsmCaches::new())
            }
            fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
                Box::pin(async move {
                    match method {
                        "authorityLookup" => {
                            let s = params["surface"].as_str().unwrap_or("");
                            if s == "JS" {
                                Ok(json!({ "matches": [{ "text": "JS", "weight": 88, "count": 1, "shards": ["japan"] }] }))
                            } else {
                                Ok(json!({ "matches": [] }))
                            }
                        }
                        "search" => {
                            let q = params["q"].as_str().unwrap_or("");
                            if let Some(s) = params.get("shards") {
                                self.shards_hit.borrow_mut().push(s.clone());
                            }
                            if q == "1012JS" && params["shards"] == json!(["netherlands"]) {
                                Ok(json!({ "total": 1, "results": [{ "name": "1 Dam", "postcode": "1012JS", "city": "Amsterdam" }] }))
                            } else if q == "1012" && params["shards"] == json!(["japan"]) {
                                Ok(json!({ "total": 1, "results": [{ "name": "Building 1012", "city": "Tokyo" }] }))
                            } else {
                                Ok(json!({ "total": 0, "results": [] }))
                            }
                        }
                        _ => Ok(Value::Null),
                    }
                })
            }
        }

        let engine = NlPostalMock { shards_hit: RefCell::new(Vec::new()) };
        let (res, shards_hit) = Runtime::new()
            .block_on(async move {
                let res = search_osm_query(&Ctx::new(&engine), &json!({ "q": "1012 JS", "size": 5 })).await?;
                Ok::<_, Error>((res, engine.shards_hit.into_inner()))
            })
            .expect("ok");
        assert_eq!(res["stats"]["plannerLane"], "osmPostalExact", "res={res}");
        assert_eq!(res["results"][0]["city"], "Amsterdam");
        assert!(!shards_hit.iter().any(|s| s == &json!(["japan"])), "must never hit japan for 1012 JS: {shards_hit:?}");
    }

    #[test]
    fn fuzzy_authority_recovers_city_without_place_category_doc_without_fanout() {
        use std::cell::RefCell;
        use std::rc::Rc;
        use crate::osm::query::host::{OsmCaches, OsmEngine};
        use crate::rt::{LocalFuture, Runtime};

        struct BuenosMock {
            unscoped: RefCell<Vec<String>>,
            shards_hit: RefCell<Vec<Value>>,
        }

        impl OsmEngine for BuenosMock {
            fn manifest(&self) -> Rc<Value> {
                Rc::new(json!({
                    "features": { "shards": true },
                    "suggest_routing": { "format": "rfsuggestroute-v2" },
                    "shards": [{ "id": "argentina" }, { "id": "brazil" }, { "id": "mexico" }]
                }))
            }
            fn has(&self, method: &str) -> bool {
                matches!(method, "search" | "authorityLookup" | "authorityFuzzyLookup")
            }
            fn caches(&self) -> Rc<OsmCaches> {
                Rc::new(OsmCaches::new())
            }
            fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
                Box::pin(async move {
                    match method {
                        "authorityLookup" => {
                            let s = params["surface"].as_str().unwrap_or("");
                            if s == "Buenos" {
                                Ok(json!({ "matches": [{ "text": "Buenos", "full": true, "weight": 4, "count": 7, "shards": ["brazil"] }] }))
                            } else {
                                Ok(json!({ "matches": [] }))
                            }
                        }
                        "authorityFuzzyLookup" => {
                            let s = params["surface"].as_str().unwrap_or("");
                            if s == "Buenos Airs" {
                                Ok(json!({ "matches": [{ "text": "Buenos Aires", "full": true, "weight": 3_121_707, "count": 2900, "editDistance": 1, "shards": ["argentina"] }] }))
                            } else {
                                Ok(json!({ "matches": [] }))
                            }
                        }
                        "search" => {
                            let q = params["q"].as_str().unwrap_or("");
                            match params.get("shards") {
                                None => self.unscoped.borrow_mut().push(q.to_string()),
                                Some(s) => self.shards_hit.borrow_mut().push(s.clone()),
                            }
                            if params["filters"]["facets"]["category"] == json!(["place"]) {
                                return Ok(json!({ "total": 0, "results": [] }));
                            }
                            if q == "Buenos Aires" && params["shards"] == json!(["argentina"]) {
                                Ok(json!({ "total": 1, "results": [{ "name": "Punto Seguro", "city": "Buenos Aires", "shard": "argentina" }] }))
                            } else {
                                Ok(json!({ "total": 0, "results": [] }))
                            }
                        }
                        _ => Ok(Value::Null),
                    }
                })
            }
        }

        let engine = BuenosMock { unscoped: RefCell::new(Vec::new()), shards_hit: RefCell::new(Vec::new()) };
        let (res, unscoped, shards_hit) = Runtime::new()
            .block_on(async move {
                let res = search_osm_query(&Ctx::new(&engine), &json!({ "q": "Buenos Airs", "size": 5 })).await?;
                Ok::<_, Error>((res, engine.unscoped.into_inner(), engine.shards_hit.into_inner()))
            })
            .expect("ok");
        assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
        assert!(!shards_hit.iter().any(|s| s == &json!(["brazil"]) || s == &json!(["mexico"])), "unexpected shard hit: {shards_hit:?}");
        assert_eq!(res["results"][0]["city"], "Buenos Aires", "res={res}");
        assert_eq!(res["correctedQuery"], "Buenos Aires", "res={res}");
        assert_eq!(res["stats"]["plannerLane"], "osmGlobalAuthorityFuzzyText", "res={res}");
    }

    #[test]
    fn buenos_airs_hydrates_city_via_primary_shard_suggest_when_available() {
        struct BuenosCityMock {
            calls: RefCell<Vec<String>>,
        }

        impl OsmEngine for BuenosCityMock {
            fn manifest(&self) -> Rc<Value> {
                Rc::new(json!({
                    "features": { "shards": true },
                    "suggest_routing": { "format": "rfsuggestroute-v2" },
                    "shards": [{ "id": "argentina" }, { "id": "brazil" }]
                }))
            }
            fn has(&self, method: &str) -> bool {
                matches!(method, "search" | "authorityLookup" | "authorityFuzzyLookup" | "suggest" | "hydrateRows")
            }
            fn caches(&self) -> Rc<OsmCaches> {
                Rc::new(OsmCaches::new())
            }
            fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
                self.calls.borrow_mut().push(method.to_string());
                Box::pin(async move {
                    match method {
                        "authorityLookup" => Ok(json!({ "matches": [] })),
                        "authorityFuzzyLookup" => Ok(json!({
                            "matches": [{ "text": "Buenos Aires", "full": true, "weight": 3_121_707, "count": 2900, "editDistance": 1, "shards": ["argentina"] }]
                        })),
                        "suggest" => Ok(json!({
                            "suggestions": [{ "text": "Buenos Aires", "doc": 42, "docShard": "argentina", "weight": 3_121_707 }]
                        })),
                        "hydrateRows" => {
                            assert_eq!(params["context"]["shard"], "argentina");
                            Ok(json!([{
                                "index": 42,
                                "name": "Buenos Aires",
                                "title": "Buenos Aires",
                                "type": "city",
                                "category": "place",
                                "population": 3_121_707,
                                "lat": -34.6037,
                                "lon": -58.3816
                            }]))
                        }
                        "search" => panic!("search must NOT run when city hydrates directly: {params}"),
                        _ => Ok(Value::Null),
                    }
                })
            }
        }

        let engine = BuenosCityMock { calls: RefCell::new(Vec::new()) };
        let res = Runtime::new()
            .block_on(async move {
                search_osm_query(&Ctx::new(&engine), &json!({ "q": "Buenos Airs", "size": 10 })).await
            })
            .expect("ok");
        assert_eq!(res["results"][0]["name"], "Buenos Aires", "res={res}");
        assert_eq!(res["results"][0]["type"], "city", "res={res}");
        assert_eq!(res["stats"]["correctedQuery"], "Buenos Aires", "res={res}");
        assert_eq!(res["stats"]["osmAuthorityTypoCorrected"], true, "res={res}");
    }
}
