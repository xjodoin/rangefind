//! Authority caches and the place resolvers of `query.js`:
//! `resolveLocality`, the ambiguous/named category-locality probes, global
//! named text, intersections and street + locality addresses.

use std::sync::Arc;

use serde_json::{json, Value};

use super::core::*;
use super::deps::{default_category_lexicon, fold, fold_value, build_category_lexicon, CategoryLexicon};
use super::host::{Ctx, ExactAuthority, Locality};
use super::js::*;
use crate::error::Result;
use crate::rt::{join2, join_all, try_join_all, Promise};

/// `value || fallback` for a JSON value with a string fallback.
pub fn value_or(value: Option<&Value>, fallback: &str) -> Value {
    match value {
        Some(value) if truthy_value(value) => value.clone(),
        _ => Value::String(fallback.to_string()),
    }
}

/// `String(value || fallback)`.
pub fn string_or(value: Option<&Value>, fallback: &str) -> String {
    js_string(Some(&value_or(value, fallback)))
}

// ------------------------------------------------------------ caches

/// `engineCategoryLexicon(engine)`.
pub async fn engine_category_lexicon(ctx: &Ctx<'_>) -> Arc<CategoryLexicon> {
    let existing = ctx.caches.category_lexicon.borrow().clone();
    if let Some(promise) = existing {
        return promise.await.unwrap_or_else(|_| default_category_lexicon());
    }
    let promise: Promise<Arc<CategoryLexicon>> = Promise::pending();
    *ctx.caches.category_lexicon.borrow_mut() = Some(promise.clone());
    let lexicon = load_category_lexicon(ctx).await;
    promise.resolve(lexicon.clone());
    lexicon
}

async fn load_category_lexicon(ctx: &Ctx<'_>) -> Arc<CategoryLexicon> {
    let embedded = at(&ctx.manifest, "category_lexicon");
    if field(embedded, "types").and_then(Value::as_array).map(|types| !types.is_empty()).unwrap_or(false) {
        return Arc::new(build_category_lexicon(Some(embedded)));
    }
    let sharded = truthy_value(at(at(&ctx.manifest, "features"), "shards"));
    if !sharded && ctx.has("loadFacetValues") {
        if let Ok(values) = ctx.engine.call("loadFacetValues", json!({ "field": "type" })).await {
            if values.as_array().map(|items| !items.is_empty()).unwrap_or(false) {
                return Arc::new(build_category_lexicon(Some(&values)));
            }
        }
    }
    default_category_lexicon()
}

/// `authorityLookupCached(engine, surface)`; `Value::Null` when the engine
/// has no `authorityLookup`.
pub async fn authority_lookup_cached(ctx: &Ctx<'_>, surface: &str) -> Result<Value> {
    if !ctx.has("authorityLookup") {
        return Ok(Value::Null);
    }
    let key = fold(surface);
    let existing = ctx.caches.authority_lookup.get(&key);
    if let Some(promise) = existing {
        return promise.await;
    }
    let promise: Promise<Value> = Promise::pending();
    ctx.caches.authority_lookup.set(key.clone(), promise.clone());
    let result = ctx.authority_lookup(surface).await;
    if result.is_err() {
        ctx.caches.authority_lookup.evict_if_same(&key, &promise);
    }
    promise.settle(result.clone());
    result
}

/// `exactAuthorityScope(engine, surface)`.
pub async fn exact_authority_scope(ctx: &Ctx<'_>, surface: &str) -> Option<ExactAuthority> {
    if !ctx.has("authorityLookup") {
        return None;
    }
    let key = fold(surface);
    let existing = ctx.caches.authority_exact.get(&key);
    if let Some(promise) = existing {
        return promise.await.ok().flatten();
    }
    let promise: Promise<Option<ExactAuthority>> = Promise::pending();
    ctx.caches.authority_exact.set(key.clone(), promise.clone());
    let exact = match authority_lookup_cached(ctx, surface).await {
        Ok(lookup) => exact_authority_from_lookup(&lookup, &key),
        Err(_) => {
            // A failed read is not an answer: evict it so the next query
            // retries instead of losing the shortcut for this surface.
            ctx.caches.authority_exact.evict_if_same(&key, &promise);
            None
        }
    };
    promise.resolve(exact.clone());
    exact
}

// ------------------------------------------------------------ resolveLocality

#[derive(Default, Clone)]
pub struct LocalityOptions {
    pub authority_miss_is_final: bool,
    /// `options.authorityLookup` (falsy values trigger a fresh read).
    pub authority_lookup: Value,
}

impl LocalityOptions {
    pub fn final_miss() -> Self {
        LocalityOptions { authority_miss_is_final: true, authority_lookup: Value::Null }
    }
}

fn shards_param(params: &Value) -> Option<&Value> {
    field(params, "shards").filter(|value| !value.is_null())
}

fn compare_localities(left: &Value, right: &Value) -> std::cmp::Ordering {
    let delta = type_priority(field(right, "type")) - type_priority(field(left, "type"));
    if delta != 0.0 {
        return delta.partial_cmp(&0.0).unwrap();
    }
    let delta = number_or(field(right, "population"), 0.0) - number_or(field(left, "population"), 0.0);
    if delta != 0.0 && !delta.is_nan() {
        return delta.partial_cmp(&0.0).unwrap();
    }
    std::cmp::Ordering::Equal
}

/// `resolveLocality(engine, surface, params, options)`.
fn is_non_neg_int_value(v: &Value) -> bool {
    v.as_u64().is_some()
        || v.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0 && n.fract() == 0.0)
}

fn max_exact_authority_weight(lookup: &Value, surface: &str) -> f64 {
    let key = fold(surface);
    lookup
        .get("matches")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter(|item| fold_value(field(item, "text")) == key)
                .map(|item| number_or(field(item, "weight"), 0.0))
                .fold(0.0_f64, js_max)
        })
        .unwrap_or(0.0)
}

fn pick_hydrated_locality(items: &[Value], target_name: &str, min_weight: f64) -> Option<Obj> {
    let mut matches: Vec<Value> = Vec::new();
    for item in items {
        let Some(mut doc) = item.get("result").and_then(Value::as_object).cloned() else { continue };
        if !truthy_value(doc.get("shard").unwrap_or(&Value::Null)) {
            if let Some(s) = item.get("docShard").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                doc.insert("shard".into(), Value::String(s.to_string()));
            }
        }
        let val = Value::Object(doc);
        if finite_number(field(&val, "lat")).is_none() || finite_number(field(&val, "lon")).is_none() {
            continue;
        }
        if is_locality_type(field(&val, "type")) && fold_value(name_or_title(&val)) == target_name {
            matches.push(val);
        }
    }
    matches.sort_by(|a, b| compare_localities(a, b));
    let Value::Object(doc) = matches.into_iter().next()? else { return None };
    let ok = type_priority(doc.get("type")) > 2.0
        || number_or(doc.get("population"), 0.0) >= 25_000.0
        || min_weight < 25_000.0;
    ok.then_some(doc)
}

pub(crate) async fn hydrate_locality_from_primary_shard(
    ctx: &Ctx<'_>,
    surface: &str,
    primary_shard: &str,
    target_name: &str,
    min_weight: f64,
) -> Option<Obj> {
    if primary_shard.is_empty() || !ctx.has("suggest") || !ctx.has("hydrateRows") {
        return None;
    }
    let sug = ctx.suggest(json!({ "q": surface, "shards": [primary_shard], "size": 6 })).await.ok()?;
    let mut exact_sug: Vec<Value> = sug
        .get("suggestions")
        .and_then(Value::as_array)
        .map(|rows| rows.iter().filter(|row| fold_value(row.get("text")) == target_name).cloned().collect())
        .unwrap_or_default();
    exact_sug.sort_by(|a, b| number_or(b.get("weight"), 0.0).total_cmp(&number_or(a.get("weight"), 0.0)));
    let collect_items = |rows: &[Value], out: &mut Vec<Value>| {
        for row in rows {
            let doc_shard = row.get("docShard").and_then(Value::as_str).filter(|s| !s.is_empty()).unwrap_or(primary_shard);
            let generation = row.get("generation").cloned().unwrap_or(Value::Null);
            let ids = row.get("doc").into_iter().chain(row.get("docs").and_then(Value::as_array).into_iter().flatten());
            for doc_id in ids {
                if !is_non_neg_int_value(doc_id) {
                    continue;
                }
                let dup = out.iter().any(|seen| {
                    same_value_zero(seen.get("doc").unwrap_or(&Value::Null), doc_id)
                        && seen.get("docShard").and_then(Value::as_str) == Some(doc_shard)
                        && seen.get("generation").unwrap_or(&Value::Null) == &generation
                });
                if dup {
                    continue;
                }
                let mut item = json!({ "doc": doc_id, "docShard": doc_shard });
                if !generation.is_null() {
                    item["generation"] = generation.clone();
                }
                out.push(item);
                if out.len() >= 6 {
                    return;
                }
            }
            if out.len() >= 6 {
                return;
            }
        }
    };
    let mut sug_items: Vec<Value> = Vec::new();
    collect_items(&exact_sug, &mut sug_items);
    // High-count major cities (e.g. "Buenos Aires" count=1342) omit `doc` on the
    // exact row, while a same-weight alias row ("Ciudad Autónoma de Buenos Aires",
    // weight=3121707) carries the exact city doc ordinal.
    if sug_items.is_empty() && min_weight >= 100_000.0 {
        let same_weight: Vec<Value> = sug
            .get("suggestions")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter(|row| number_or(row.get("weight"), 0.0) == min_weight)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        collect_items(&same_weight, &mut sug_items);
    }
    if sug_items.is_empty() {
        return None;
    }
    super::search::hydrate_osm_suggestions(ctx, &mut sug_items).await;
    pick_hydrated_locality(&sug_items, target_name, min_weight)
}

pub async fn resolve_locality(ctx: &Ctx<'_>, surface: &str, params: &Value, options: LocalityOptions) -> Result<Option<Locality>> {
    let normalized = fold(surface);
    let shard_scope: Vec<String> = match shards_param(params) {
        None => Vec::new(),
        Some(Value::Array(items)) => sorted16(items.iter().map(|item| js_string(Some(item))).collect()),
        Some(other) => vec![js_string(Some(other))],
    };
    let locality_key = format!("{normalized}\0{}", shard_scope.join("\0"));
    let trace_param = field(params, "trace").filter(|v| truthy_value(v)).cloned();
    let cached = ctx.caches.locality.ready(&locality_key);
    if let Some(cached) = cached {
        let Some(doc) = cached else { return Ok(None) };
        let search_stats = trace_param.as_ref().map(|_| json!({ "trace": { "totalMs": 0, "totalBytes": 0, "spans": [] } }));
        return Ok(Some(Locality { doc, search_stats }));
    }
    let mut authority_lookup = options.authority_lookup.clone();
    if !truthy_value(&authority_lookup) && shard_scope.is_empty() && ctx.has("authorityLookup") {
        if let Ok(lookup) = authority_lookup_cached(ctx, surface).await {
            authority_lookup = lookup;
        }
    }
    let exact_matches_of = |lookup: &Value, key: &str| -> Vec<Value> {
        match field(lookup, "matches") {
            Some(Value::Array(items)) => items.iter().filter(|item| fold_value(field(item, "text")) == key).cloned().collect(),
            _ => Vec::new(),
        }
    };
    let weight = |item: &Value| number_or(field(item, "weight"), 0.0);
    let mut exact_matches = exact_matches_of(&authority_lookup, &normalized);
    let mut postal_authority = exact_matches.iter().any(|item| weight(item) == POSTCODE_AUTHORITY_WEIGHT);
    let canadian = match_canadian_postal_code(surface);
    let mut postal_search_surface = trim(surface).to_string();
    if canadian.is_none() && !postal_authority && shard_scope.is_empty() && has_ascii_digit(&postal_search_surface) && ctx.has("authorityLookup") {
        let tokens: Vec<String> = split_ws(&postal_search_surface).into_iter().map(str::to_string).collect();
        let mut length = tokens.len().saturating_sub(1);
        while length >= 1 {
            let prefix = tokens[..length].join(" ");
            let Ok(prefix_lookup) = authority_lookup_cached(ctx, &prefix).await else { break };
            let prefix_key = fold(&prefix);
            let prefix_matches: Vec<Value> =
                exact_matches_of(&prefix_lookup, &prefix_key).into_iter().filter(|item| weight(item) == POSTCODE_AUTHORITY_WEIGHT).collect();
            if prefix_matches.is_empty() {
                length -= 1;
                continue;
            }
            authority_lookup = prefix_lookup;
            exact_matches = prefix_matches;
            postal_authority = true;
            postal_search_surface = prefix;
            break;
        }
    }
    let postal_intent = canadian.is_some() || postal_authority;
    let expected_postal = strip_non_alnum(&fold(&match &canadian {
        Some((first, second)) => format!("{first} {second}"),
        None => postal_search_surface.clone(),
    }));
    let best_match = |results: &[Value], target_name: &str| -> Option<Value> {
        let mut matches: Vec<&Value> = results
            .iter()
            .filter(|result| {
                if finite_number(field(result, "lat")).is_none() || finite_number(field(result, "lon")).is_none() {
                    return false;
                }
                if postal_intent {
                    let actual = strip_non_alnum(&fold_value(field(result, "postcode")));
                    return field(result, "type") == Some(&json!("postal_code")) && actual == expected_postal;
                }
                is_locality_type(field(result, "type")) && fold_value(name_or_title(result)) == target_name
            })
            .collect();
        if !matches.is_empty() || postal_intent {
            matches.sort_by(|a,b| compare_localities(a,b));
            return matches.first().map(|value| (*value).clone());
        }
        // Only a single immutable index can prove an alias via its own
        // unique live ordinal when the compact payload omits aliases.
        let owner = exact_matches.first().filter(|entry| {
            exact_matches.len() == 1 && is_truthy(entry.get("full")) && entry["count"].as_f64() == Some(1.0)
                && entry["doc"].as_f64().is_some_and(|doc| doc.fract() == 0.0 && doc >= 0.0)
                && !is_truthy(entry.get("docShard")) && entry["generation"].is_null() && !is_truthy(entry["shards"].get(0))
                && !is_truthy(ctx.manifest.get("shards")) && !is_truthy(ctx.manifest.get("generations"))
                && ctx.manifest["meta"]["source"] == "OpenStreetMap"
        });
        let mut matched = None;
        for result in results {
            if !is_locality_type(result.get("type")) || result["category"] != "place" || !is_truthy(result.get("name"))
                || lat_lon_of(result).is_none() {
                continue;
            }
            let alias = if result["aliases"].is_array() {
                exact_alias(result, target_name)
            } else {
                owner.filter(|entry| result["index"].as_f64() == entry["doc"].as_f64()).and_then(|entry| entry["text"].as_str())
            };
            let Some(alias) = alias else {continue};
            if matched.is_some() {
                return None;
            }
            matched = Some(with(result, vec![("matchedAlias", json!(alias))]));
        }
        matched
    };

    let mut authority_shards: Option<Vec<Value>> = None;
    let mut authoritative_miss = false;
    let mut exact_best_weight: f64 = 0.0;
    if shard_scope.is_empty() && truthy_value(&authority_lookup) {
        let mut scoped: Vec<Value> = Vec::new();
        let mut exact_match_without_shard = false;
        let best_weight = if exact_matches.is_empty() { None } else { Some(exact_matches.iter().map(weight).fold(f64::NEG_INFINITY, js_max)) };
        exact_best_weight = best_weight.filter(|w| w.is_finite()).unwrap_or(0.0);
        for item in &exact_matches {
            if Some(weight(item)) != best_weight {
                continue;
            }
            let shards = field(item, "shards").and_then(Value::as_array).filter(|shards| !shards.is_empty());
            let Some(shards) = shards else {
                exact_match_without_shard = true;
                continue;
            };
            for id in shards {
                if !scoped.iter().any(|seen| same_value_zero(seen, id)) {
                    scoped.push(id.clone());
                }
            }
            if scoped.len() >= 4 {
                break;
            }
        }
        if !scoped.is_empty() {
            scoped.truncate(4);
            scoped.sort_by(|a, b| crate::util::jsstr::cmp16(&js_string(Some(a)), &js_string(Some(b))));
            authority_shards = Some(scoped);
        }
        authoritative_miss = !authority_lookup.is_null() && authority_shards.is_none() && !exact_match_without_shard;
    }
    if options.authority_miss_is_final && authoritative_miss {
        return Ok(None);
    }

    let attempt = |scope: Option<Value>, query_surface: &str| {
        let postal_search_surface = postal_search_surface.clone();
        let query_surface = query_surface.to_string();
        let trace_param = trace_param.clone();
        let best_match = &best_match;
        async move {
            let mut request = Obj::new();
            if postal_intent {
                request.insert("q".into(), Value::String(postal_search_surface));
                request.insert("size".into(), json!(8));
            } else {
                request.insert("q".into(), Value::String(query_surface.clone()));
                request.insert("filters".into(), json!({ "facets": { "category": ["place"] } }));
                request.insert("size".into(), json!(32));
            }
            if let Some(trace) = &trace_param {
                request.insert("trace".into(), trace.clone());
            }
            if let Some(scope) = &scope {
                request.insert("shards".into(), scope.clone());
            }
            let response = ctx.search(Value::Object(request)).await?;
            let corrected = field(&response, "correctedQuery").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
            let target_name = corrected.as_deref().map(fold).unwrap_or_else(|| fold(&query_surface));
            let mut resolved = best_match(&results_of(&response), &target_name);
            let mut resolved_stats = match field(&response, "stats") {
                Some(stats) if truthy_value(stats) => stats.clone(),
                _ => json!({}),
            };
            if let Some(corr) = &corrected {
                if resolved_stats.is_object() {
                    resolved_stats["correctedQuery"] = Value::String(corr.clone());
                }
            }
            let complete_page = response["approximate"] == false && response["stats"]["totalExact"] != false
                && !is_truthy(field(&response, "correctedQuery"))
                && response["total"].as_f64() == response["results"].as_array().map(|rows| rows.len() as f64);
            if !postal_intent && !complete_page && number(field(&response, "total")) > 0.0 && type_priority(resolved.as_ref().and_then(|r| field(r, "type"))) <= 2.0 {
                let mut request = Obj::new();
                request.insert("q".into(), Value::String(query_surface));
                request.insert("filters".into(), json!({ "facets": { "category": ["place"] }, "numbers": { "population": { "min": 25000 } } }));
                request.insert("size".into(), json!(8));
                if let Some(trace) = &trace_param {
                    request.insert("trace".into(), trace.clone());
                }
                if let Some(scope) = &scope {
                    request.insert("shards".into(), scope.clone());
                }
                let populous_response = ctx.search(Value::Object(request)).await?;
                if let Some(populous) = best_match(&results_of(&populous_response), &target_name) {
                    resolved = Some(populous);
                    let trace = merge_runtime_traces(&[trace_of(&response), trace_of(&populous_response)]);
                    let mut stats = stats_of(&populous_response);
                    if let Some(trace) = trace {
                        stats.insert("trace".into(), trace);
                    }
                    if let Some(corr) = &corrected {
                        stats.insert("correctedQuery".into(), Value::String(corr.clone()));
                    }
                    resolved_stats = Value::Object(stats);
                }
            }
            Ok::<_, crate::error::Error>((resolved, resolved_stats))
        }
    };
    // When exact authority misses on a non-digit locality query (including
    // stemmed false positives like "Sydny" -> "Sydni Lane"), try the root
    // authority fuzzy lexicon before any multi-shard or unscoped scan.
    if authoritative_miss
        && !postal_intent
        && !options.authority_miss_is_final
        && params.get("typo") != Some(&Value::Bool(false))
        && shard_scope.is_empty()
        && !has_ascii_digit(&normalized)
        && ctx.has("authorityFuzzyLookup")
    {
        if let Ok(fuzzy) = ctx.authority_fuzzy_lookup(surface).await {
            if let Some(matches) = fuzzy.get("matches").and_then(Value::as_array) {
                let norm_len = normalized.chars().count();
                let picked = matches.iter().find_map(|item| {
                    let text = item.get("text").and_then(Value::as_str).unwrap_or("").trim();
                    let shards = item.get("shards").and_then(Value::as_array).filter(|s| !s.is_empty())?;
                    let w = number_or(item.get("weight"), 0.0);
                    let dist = number_or(item.get("editDistance"), 99.0) as u32;
                    let ok = !text.is_empty()
                        && w >= 10_000.0
                        && (dist == 1 || (dist == 2 && norm_len >= 7 && w >= 100_000.0));
                    ok.then(|| (text.to_string(), shards.clone(), w))
                });
                if let Some((fuzzy_text, fuzzy_shards, fuzzy_weight)) = picked {
                    if let Some(primary) = fuzzy_shards.first().and_then(Value::as_str) {
                        if let Some(doc) = hydrate_locality_from_primary_shard(ctx, &fuzzy_text, primary, &fold(&fuzzy_text), fuzzy_weight).await {
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            let search_stats = Some(json!({
                                "correctedQuery": fuzzy_text,
                                "osmAuthorityTypoCorrected": true,
                                "osmLocalityFastPath": "fuzzySuggest",
                            }));
                            return Ok(Some(Locality { doc, search_stats }));
                        }
                    }
                    let mut outcome = attempt(Some(Value::Array(fuzzy_shards)), &fuzzy_text).await?;
                    if let Some(Value::Object(doc)) = outcome.0 {
                        if outcome.1.is_object() {
                            outcome.1["correctedQuery"] = Value::String(fuzzy_text);
                            outcome.1["osmAuthorityTypoCorrected"] = json!(true);
                        }
                        ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                        return Ok(Some(Locality { doc, search_stats: Some(outcome.1) }));
                    }
                }
            }
        }
    }
    if authoritative_miss
        && !postal_intent
        && shard_scope.is_empty()
        && !has_ascii_digit(&normalized)
        && !has_non_ascii(&normalized)
        && is_truthy(field(&ctx.manifest, "suggest_routing"))
    {
        return Ok(None);
    }
    let scope_value = |scope: &[String]| (!scope.is_empty()).then(|| strings(scope));
    // Low-weight exact hijack guard BEFORE scanning the wrong shard (e.g. "Berln"
    // exact-matching an obscure weight-10 village in Mexico instead of Berlin 3.77M).
    if exact_best_weight < 100.0
        && !postal_intent
        && !options.authority_miss_is_final
        && params.get("typo") != Some(&Value::Bool(false))
        && shard_scope.is_empty()
        && !has_ascii_digit(&normalized)
        && ctx.has("authorityFuzzyLookup")
    {
        if let Ok(fuzzy) = ctx.authority_fuzzy_lookup(surface).await {
            if let Some(matches) = fuzzy.get("matches").and_then(Value::as_array) {
                let picked = matches.iter().find_map(|item| {
                    let text = item.get("text").and_then(Value::as_str).unwrap_or("").trim();
                    let shards = item.get("shards").and_then(Value::as_array).filter(|s| !s.is_empty())?;
                    let w = number_or(item.get("weight"), 0.0);
                    let dist = number_or(item.get("editDistance"), 99.0) as u32;
                    (!text.is_empty() && dist == 1 && w >= 100_000.0).then(|| (text.to_string(), shards.clone(), w))
                });
                if let Some((fuzzy_text, fuzzy_shards, fuzzy_weight)) = picked {
                    if let Some(primary) = fuzzy_shards.first().and_then(Value::as_str) {
                        if let Some(doc) = hydrate_locality_from_primary_shard(ctx, &fuzzy_text, primary, &fold(&fuzzy_text), fuzzy_weight).await {
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            let search_stats = Some(json!({
                                "correctedQuery": fuzzy_text,
                                "osmAuthorityTypoCorrected": true,
                                "osmLocalityFastPath": "fuzzySuggest",
                            }));
                            return Ok(Some(Locality { doc, search_stats }));
                        }
                    }
                    if let Ok(mut fuzzy_outcome) = attempt(Some(Value::Array(fuzzy_shards)), &fuzzy_text).await {
                        if let Some(Value::Object(doc)) = fuzzy_outcome.0 {
                            if fuzzy_outcome.1.is_object() {
                                fuzzy_outcome.1["correctedQuery"] = Value::String(fuzzy_text);
                                fuzzy_outcome.1["osmAuthorityTypoCorrected"] = json!(true);
                            }
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            return Ok(Some(Locality { doc, search_stats: Some(fuzzy_outcome.1) }));
                        }
                    }
                }
            }
        }
    }
    // Fast locality direct hydration: avoid scanning thousands of postings/doc-value
    // packs just to locate a single city centroid when root authority or primary-shard
    // suggest already points directly at the city document(s).
    if !postal_intent && ctx.has("hydrateRows") && !exact_matches.is_empty() {
        let accept_fast_locality = |items: &[Value]| -> Option<Obj> {
            let mut hydrated: Vec<Value> = Vec::new();
            for item in items {
                let Some(mut doc) = item.get("result").and_then(Value::as_object).cloned() else { continue };
                if !truthy_value(doc.get("shard").unwrap_or(&Value::Null)) {
                    if let Some(s) = item.get("docShard").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                        doc.insert("shard".into(), Value::String(s.to_string()));
                    }
                }
                hydrated.push(Value::Object(doc));
            }
            let Some(Value::Object(doc)) = best_match(&hydrated, &normalized) else { return None };
            let ok = type_priority(doc.get("type")) > 2.0
                || number_or(doc.get("population"), 0.0) >= 25_000.0
                || exact_best_weight < 25_000.0;
            ok.then_some(doc)
        };
        // Fast path A: root authority entry already carries doc + docShard.
        let mut auth_items: Vec<Value> = Vec::new();
        for item in &exact_matches {
            if exact_best_weight > 0.0 && weight(item) != exact_best_weight {
                continue;
            }
            let Some(doc_id) = item.get("doc").filter(|v| is_non_neg_int_value(v)) else { continue };
            let Some(doc_shard) = item.get("docShard").and_then(Value::as_str).filter(|s| !s.is_empty()) else { continue };
            if !shard_scope.is_empty() && !shard_scope.iter().any(|s| s == doc_shard) {
                continue;
            }
            let generation = item.get("generation").cloned().unwrap_or(Value::Null);
            let dup = auth_items.iter().any(|seen| {
                same_value_zero(seen.get("doc").unwrap_or(&Value::Null), doc_id)
                    && seen.get("docShard").and_then(Value::as_str) == Some(doc_shard)
                    && seen.get("generation").unwrap_or(&Value::Null) == &generation
            });
            if dup {
                continue;
            }
            let mut row = json!({ "doc": doc_id, "docShard": doc_shard });
            if !generation.is_null() {
                row["generation"] = generation;
            }
            auth_items.push(row);
            if auth_items.len() >= 4 {
                break;
            }
        }
        if !auth_items.is_empty() {
            super::search::hydrate_osm_suggestions(ctx, &mut auth_items).await;
            if let Some(doc) = accept_fast_locality(&auth_items) {
                ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                let search_stats = Some(json!({ "osmLocalityFastPath": "authorityDoc" }));
                return Ok(Some(Locality { doc, search_stats }));
            }
        }
        // Fast path B: query suggest on the primary authority shard only (avoiding
        // duplicate base shards like united-kingdom when great-britain resolves it).
        let primary_shard = authority_shards
            .as_ref()
            .and_then(|s| s.first())
            .and_then(Value::as_str)
            .or_else(|| (shard_scope.len() == 1).then(|| shard_scope[0].as_str()));
        if let Some(primary) = primary_shard.filter(|s| !s.is_empty()) {
            if let Some(doc) = hydrate_locality_from_primary_shard(ctx, surface, primary, &normalized, exact_best_weight).await {
                ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                let search_stats = Some(json!({ "osmLocalityFastPath": "primarySuggest" }));
                return Ok(Some(Locality { doc, search_stats }));
            }
        }
    }
    // Non-Latin prefix city recovery BEFORE any unscoped search (e.g. "서울" -> "서울특별시"
    // or "กรุงเทพ" -> "กรุงเทพมหานคร" instead of scanning 310 shards / 345 doc-value packs).
    if exact_best_weight < 100.0
        && has_non_ascii(&normalized)
        && !postal_intent
        && !options.authority_miss_is_final
        && shard_scope.is_empty()
        && ctx.has("suggest")
    {
        if let Ok(sug) = ctx.suggest(json!({ "q": surface, "size": 8 })).await {
            let picked = sug.get("suggestions").and_then(Value::as_array).and_then(|items| {
                items.iter().find_map(|item| {
                    let text = item.get("text").and_then(Value::as_str).unwrap_or("").trim();
                    let shards = item.get("shards").and_then(Value::as_array).filter(|s| !s.is_empty())?;
                    let w = number_or(item.get("weight"), 0.0);
                    (!text.is_empty() && fold(text).starts_with(&normalized) && w >= 100_000.0)
                        .then(|| (item.clone(), text.to_string(), shards.clone(), w))
                })
            });
            if let Some((item, city_text, city_shards, city_weight)) = picked {
                if ctx.has("hydrateRows") {
                    let city_target = fold(&city_text);
                    if let (Some(doc_id), Some(doc_shard)) = (
                        item.get("doc").filter(|v| is_non_neg_int_value(v)),
                        item.get("docShard").and_then(Value::as_str).filter(|s| !s.is_empty()),
                    ) {
                        let mut direct = json!({ "doc": doc_id, "docShard": doc_shard });
                        if let Some(gen) = item.get("generation").filter(|v| !v.is_null()) {
                            direct["generation"] = gen.clone();
                        }
                        let mut items = vec![direct];
                        super::search::hydrate_osm_suggestions(ctx, &mut items).await;
                        if let Some(doc) = pick_hydrated_locality(&items, &city_target, city_weight) {
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            let search_stats = Some(json!({ "osmLocalityFastPath": "prefixSuggestDoc" }));
                            return Ok(Some(Locality { doc, search_stats }));
                        }
                    }
                    if let Some(primary) = city_shards.first().and_then(Value::as_str) {
                        if let Some(doc) = hydrate_locality_from_primary_shard(ctx, &city_text, primary, &city_target, city_weight).await {
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            let search_stats = Some(json!({ "osmLocalityFastPath": "prefixSuggest" }));
                            return Ok(Some(Locality { doc, search_stats }));
                        }
                    }
                }
                if let Ok(city_outcome) = attempt(Some(Value::Array(city_shards)), &city_text).await {
                    if let Some(Value::Object(doc)) = city_outcome.0 {
                        ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                        return Ok(Some(Locality { doc, search_stats: Some(city_outcome.1) }));
                    }
                }
            }
        }
    }
    let first_scope = match &authority_shards {
        Some(shards) => Some(Value::Array(shards.clone())),
        None => scope_value(&shard_scope),
    };
    let mut outcome = attempt(first_scope, surface).await?;
    if outcome.0.is_none()
        && authority_shards.is_some()
        && !options.authority_miss_is_final
        && (exact_best_weight >= 100.0 || !has_non_ascii(&normalized))
    {
        outcome = attempt(scope_value(&shard_scope), surface).await?;
    }
    // Low-weight exact hijack guard (e.g. "Berln" exact-matching an obscure
    // village in Mexico instead of Berlin, Germany pop 3.77M).
    let low_priority_hit = outcome.0.as_ref().is_none_or(|r| {
        type_priority(field(r, "type")) <= 2.0 && number_or(field(r, "population"), 0.0) < 1000.0
    });
    if exact_best_weight < 100.0
        && low_priority_hit
        && !postal_intent
        && !options.authority_miss_is_final
        && params.get("typo") != Some(&Value::Bool(false))
        && shard_scope.is_empty()
        && !has_ascii_digit(&normalized)
        && ctx.has("authorityFuzzyLookup")
    {
        if let Ok(fuzzy) = ctx.authority_fuzzy_lookup(surface).await {
            if let Some(matches) = fuzzy.get("matches").and_then(Value::as_array) {
                let picked = matches.iter().find_map(|item| {
                    let text = item.get("text").and_then(Value::as_str).unwrap_or("").trim();
                    let shards = item.get("shards").and_then(Value::as_array).filter(|s| !s.is_empty())?;
                    let w = number_or(item.get("weight"), 0.0);
                    let dist = number_or(item.get("editDistance"), 99.0) as u32;
                    (!text.is_empty() && dist == 1 && w >= 100_000.0).then(|| (text.to_string(), shards.clone()))
                });
                if let Some((fuzzy_text, fuzzy_shards)) = picked {
                    if let Ok(mut fuzzy_outcome) = attempt(Some(Value::Array(fuzzy_shards)), &fuzzy_text).await {
                        if let Some(Value::Object(doc)) = fuzzy_outcome.0 {
                            if fuzzy_outcome.1.is_object() {
                                fuzzy_outcome.1["correctedQuery"] = Value::String(fuzzy_text);
                                fuzzy_outcome.1["osmAuthorityTypoCorrected"] = json!(true);
                            }
                            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
                            return Ok(Some(Locality { doc, search_stats: Some(fuzzy_outcome.1) }));
                        }
                    }
                }
            }
        }
    }
    let (resolved, resolved_stats) = outcome;
    match resolved {
        Some(Value::Object(doc)) => {
            ctx.caches.locality.set(locality_key, Promise::resolved(Some(doc.clone())));
            Ok(Some(Locality { doc, search_stats: Some(resolved_stats) }))
        }
        _ => {
            ctx.caches.locality.set(locality_key, Promise::resolved(None));
            Ok(None)
        }
    }
}

async fn resolve_pair(
    ctx: &Ctx<'_>,
    whole: &str,
    locality: &str,
    params: &Value,
    whole_options: LocalityOptions,
    locality_options: LocalityOptions,
) -> Result<(Option<Locality>, Option<Locality>)> {
    let (whole_place, split) =
        join2(resolve_locality(ctx, whole, params, whole_options), resolve_locality(ctx, locality, params, locality_options)).await;
    Ok((whole_place?, split?))
}

/// `resolveAmbiguousCategoryLocality(engine, wholeSurface, localitySurface, params)`
/// → `(wholePlace, locality)`.
pub async fn resolve_ambiguous_category_locality(
    ctx: &Ctx<'_>,
    whole: &str,
    locality: &str,
    params: &Value,
) -> Result<(Option<Locality>, Option<Locality>)> {
    if shards_param(params).is_none() && ctx.has("authorityLookup") {
        let (whole_lookup, locality_lookup) = join2(authority_lookup_cached(ctx, whole), authority_lookup_cached(ctx, locality)).await;
        let (whole_lookup, locality_lookup) = match (whole_lookup, locality_lookup) {
            (Ok(a), Ok(b)) => (a, b),
            _ => (Value::Null, Value::Null),
        };
        if whole_lookup.is_null() || locality_lookup.is_null() {
            return resolve_pair(ctx, whole, locality, params, LocalityOptions::final_miss(), LocalityOptions::default()).await;
        }
        let whole_authority = exact_authority_from_lookup(&whole_lookup, whole);
        let whole_weight = max_exact_authority_weight(&whole_lookup, whole);
        let locality_weight = max_exact_authority_weight(&locality_lookup, locality);
        let skip_tiny_whole = locality_weight >= 25_000.0 && whole_weight < 1_000.0;
        if !skip_tiny_whole {
            if let Some(authority) = &whole_authority {
                if authority.shards.is_empty() {
                    return resolve_pair(
                        ctx,
                        whole,
                        locality,
                        params,
                        LocalityOptions { authority_miss_is_final: true, authority_lookup: whole_lookup },
                        LocalityOptions { authority_miss_is_final: false, authority_lookup: locality_lookup },
                    )
                    .await;
                }
                let whole_place =
                    resolve_locality(ctx, whole, params, LocalityOptions { authority_miss_is_final: true, authority_lookup: whole_lookup }).await?;
                if whole_place.is_some() {
                    return Ok((whole_place, None));
                }
            }
        }
        let split = resolve_locality(ctx, locality, params, LocalityOptions { authority_miss_is_final: true, authority_lookup: locality_lookup }).await?;
        return Ok((None, split));
    }
    resolve_pair(ctx, whole, locality, params, LocalityOptions::final_miss(), LocalityOptions::default()).await
}

// ------------------------------------------------------------ named probes

// The name index can retain aliases omitted from the token postings. Only
// hydrate exact suggestions from the requested shard and verify the live
// document. This path must never bypass user filters or a generation boundary.
async fn named_category_aliases(ctx: &Ctx<'_>, params: &Value, scope: &[String], name: &str, kind: &str, city: &str) -> Vec<Value> {
    if scope.len() != 1 || !ctx.has("suggest") || !ctx.has("hydrateRows")
        || ["geo", "filters", "sort", "vector", "facets"].iter().any(|key| is_truthy(params.get(key)))
        || number_nullish(params.get("page"), 1.0) != 1.0
    {
        return Vec::new();
    }
    let Ok(page) = ctx.suggest(json!({"q": name, "shards": scope, "size": 16})).await else { return Vec::new() };
    let key = compact_fold(name);
    let mut items = Vec::new();
    for row in page["suggestions"].as_array().into_iter().flatten() {
        if row["docShard"] != scope[0] || compact_fold_value(row.get("text")) != key {
            continue;
        }
        for doc in row.get("doc").into_iter().chain(row["docs"].as_array().into_iter().flatten()) {
            if items.len() >= 8 || doc.as_u64().is_none() || items.iter().any(|item: &Value| item["doc"] == *doc) {
                continue;
            }
            items.push(json!({"doc": doc, "docShard": scope[0], "generation": row["generation"]}));
        }
    }
    super::search::hydrate_osm_suggestions(ctx, &mut items).await;
    items.into_iter().filter_map(|mut item| {
        let hit = item["result"].take();
        if hit["shard"] != scope[0] || hit["index"] != item["doc"] || hit["generation"] != item["generation"]
            || hit["type"] != kind || !result_matches_locality(&hit, city) || lat_lon_of(&hit).is_none()
        {
            return None;
        }
        let matches = compact_fold_value(name_or_title(&hit)) == key
            || hit["aliases"].as_array().is_some_and(|aliases| aliases.iter().any(|a| compact_fold_value(Some(a)) == key));
        matches.then_some(hit)
    }).collect()
}

/// `resolveNamedCategoryLocality(engine, intent, params)`.
pub async fn resolve_named_category_locality(ctx: &Ctx<'_>, intent: &QueryIntent, params: &Value) -> Result<Option<Value>> {
    if intent.has_connector() || intent.order != "category-locality" {
        return Ok(None);
    }
    let tokens = split_ws(&intent.locality);
    if tokens.len() < 2 {
        return Ok(None);
    }
    struct Candidate {
        locality_surface: String,
        name_surface: String,
        distinctive: Vec<String>,
    }
    let max_locality_tokens = 4.min(tokens.len() - 1);
    let mut candidates: Vec<Candidate> = Vec::new();
    for locality_length in (1..=max_locality_tokens).rev() {
        let split = tokens.len() - locality_length;
        let name_tokens = &tokens[..split];
        let distinctive: Vec<String> = name_tokens.iter().map(|token| fold(token)).filter(|token| len16(token) >= 3).collect();
        if distinctive.is_empty() {
            continue;
        }
        candidates.push(Candidate { locality_surface: tokens[split..].join(" "), name_surface: name_tokens.join(" "), distinctive });
    }
    if candidates.is_empty() {
        return Ok(None);
    }
    let explicit = explicit_shard_scope(params);
    // A scoped shard can have a complete locality index even when the root
    // omits global authority data. First rule out a multi-word city name.
    let scoped = explicit.len() == 1;
    if scoped {
        if resolve_locality(ctx, &intent.locality, params, LocalityOptions::default()).await?.is_some() {
            return Ok(None);
        }
    } else if exact_authority_scope(ctx, &intent.locality).await.is_some_and(|a| !a.shards.is_empty()) {
        return Ok(None);
    }
    let authorities = if scoped { vec![None; candidates.len()] } else {
        join_all(candidates.iter().map(|candidate| exact_authority_scope(ctx, &candidate.locality_surface))).await
    };
    let requested_size = number_or(field(params, "size"), 10.0);
    for (candidate, authority) in candidates.iter().zip(authorities) {
        let (scope, locality_label, locality_type) = if scoped {
            let Some(place) = resolve_locality(ctx, &candidate.locality_surface, params, LocalityOptions::default()).await? else { continue };
            (explicit.clone(), value_or(place.get("name"), &candidate.locality_surface), value_or(place.get("type"), ""))
        } else {
            let Some(authority) = authority.filter(|a| !a.shards.is_empty()) else { continue };
            let scope = if explicit.is_empty() { authority.shards } else { explicit.clone() };
            (scope, value_or(Some(&authority.text), &candidate.locality_surface), json!("authority"))
        };
        let facet_safe = shard_scope_supports_feature(ctx, &scope, "facetSummaryUint32");
        let mut request = without(
            &with(
                params,
                vec![
                    ("q", Value::String(candidate.name_surface.clone())),
                    ("typo", json!(false)),
                    ("shards", strings(&scope)),
                    ("size", num(js_min(100.0, js_max(32.0, requested_size * 2.0)))),
                ],
            ),
            &["geo"],
        );
        if facet_safe {
            request = with_type_facet(&request, &intent.category.type_);
        }
        let response = ctx.search(request).await?;
        let category_type = fold(&intent.category.type_);
        let mut results: Vec<Value> = results_of(&response)
            .into_iter()
            .filter(|result| {
                let name = fold_value(name_or_title(result));
                let compact = compact_fold_value(name_or_title(result));
                let type_or_category = if is_truthy(field(result, "type")) { field(result, "type") } else { field(result, "category") };
                let category_matches = fold_value(type_or_category) == category_type;
                category_matches
                    && candidate.distinctive.iter().all(|token| name.contains(token.as_str()) || compact.contains(&compact_fold(token)))
                    && result_matches_locality(result, &candidate.locality_surface)
            })
            .collect();
        if results.is_empty() {
            if let Some(prefix) = params["q"].as_str().and_then(|q| q.split_whitespace().next()) {
                let surface = format!("{prefix} {}", candidate.name_surface);
                results = named_category_aliases(ctx, params, &scope, &surface, &intent.category.type_, &candidate.locality_surface).await;
            }
        }
        let mut stats = vec![
            ("plannerLane", json!("osmNamedCategoryLocality")),
            ("osmIntentCategory", json!(intent.category.query)),
            ("osmIntentCategoryType", json!(intent.category.type_)),
        ];
        if facet_safe {
            stats.push(("osmIntentCategoryFacet", json!(true)));
        }
        stats.extend([
            ("osmIntentLocality", locality_label.clone()),
            ("osmIntentLocalityType", locality_type),
            ("osmIntentLocalityAuthority", json!(!scoped)),
            ("osmIntentNameTokens", strings(&candidate.distinctive)),
            ("osmIntentCoverageShards", strings(&scope)),
        ]);
        if !results.is_empty() {
            let resolved = with_stats(
                &with(
                    &response,
                    vec![
                        ("total", num(results.len() as f64)),
                        ("size", num(requested_size)),
                        ("results", Value::Array(slice_to(results, requested_size))),
                        (
                            "resolvedQuery",
                            Value::String(format!("{} {} {}", intent.category.label, candidate.name_surface, js_string(Some(&locality_label)))),
                        ),
                    ],
                ),
                stats,
            );
            return Ok(Some(resolved));
        }
    }
    // Never swallow landmark queries whose first word resembles a category
    // ("Burj Khalifa Dubai", "Marina Bay Sands Singapore", "Table Mountain
    // Cape Town") with a 0-result proven_miss.
    Ok(None)
}

// Explicit shards bypass the global authority router. Verify complete names
// and structured locality matches against the scoped text page. Stable
// promotion preserves the remaining hits, total and pagination.
pub fn scoped_named_text(params: &Value, mut response: Value) -> Value {
    let scope = explicit_shard_scope(params);
    let query = params["q"].as_str().unwrap_or_default();
    let tokens = split_ws(query);
    if scope.is_empty() || !(2..=9).contains(&tokens.len()) || has_ascii_digit(query)
        || number_nullish(params.get("page"), 1.0) != 1.0 || params["rerank"] == false
        || ["near", "geo", "sort", "vector", "facets", "filters"].iter().any(|key| is_truthy(params.get(key)))
    {
        return response;
    }
    let Some(rows) = response["results"].as_array_mut().filter(|r| !r.is_empty()) else { return response };
    let key = fold(query);
    let exact = |r: &Value| !is_locality_type(r.get("type")) && fold_value(name_or_title(r)) == key;
    if rows.iter().any(exact) {
        rows.sort_by_cached_key(|row| !exact(row));
        return with_stats(&response, vec![("plannerLane", json!("osmGlobalExactText")), ("osmIntentCoverageShards", strings(&scope))]);
    }
    let allow_typo = params["typo"] != false && params["exact"] != true;
    for n in (1..=4.min(tokens.len() - 1)).rev() {
        let (name, suffix) = tokens.split_at(tokens.len() - n);
        for (city, name) in [(suffix, name), tokens.split_at(n)] {
            let (city, name) = (city.join(" "), name.join(" "));
            let matches = |row: &Value| result_matches_locality(row, &city) && result_name_matches_surface(row, &name, allow_typo);
            if rows.iter().any(matches) {
                rows.sort_by_cached_key(|row| !matches(row));
                return with_stats(&response, vec![
                    ("plannerLane", json!("osmNamedTextLocality")),
                    ("osmIntentCoverageShards", strings(&scope)),
                    ("osmIntentName", json!(name)),
                    ("osmIntentLocality", json!(city)),
                ]);
            }
        }
    }
    response
}

/// `resolveGlobalNamedText(engine, surface, params, { exactOnly })`.
pub async fn resolve_global_named_text(ctx: &Ctx<'_>, surface: &str, params: &Value, exact_only: bool) -> Result<Option<Value>> {
    if shards_param(params).is_some() || !nullish(field(params, "geo")) {
        return Ok(None);
    }
    let tokens = split_ws(trim(surface));
    if tokens.len() < 2 || tokens.len() > 9 {
        return Ok(None);
    }
    // Allow postcode+locality queries like "2000 Sydney" / "75007 Paris",
    // but defer street addresses (3+ tokens with a house number) and
    // all-numeric queries to dedicated lanes.
    if (has_house_number(surface) && tokens.len() >= 3) || tokens.iter().all(|token| has_ascii_digit(token)) {
        return Ok(None);
    }
    let result_matches_name_or_alias = |result: &Value, name_surface: &str| -> bool {
        if result_name_matches_surface(result, name_surface, true) {
            return true;
        }
        if let Some(aliases) = field(result, "aliases").and_then(Value::as_array) {
            let folded = fold(name_surface);
            let expected: Vec<&str> = split_non_alnum(&folded).into_iter().filter(|t| len16(t) >= 3).collect();
            if !expected.is_empty() {
                for alias in aliases {
                    let text = fold_value(Some(alias));
                    let actual = alnum_tokens(&text);
                    if expected.iter().all(|t| actual.iter().any(|w| w.contains(t) || t.contains(w) || super::deps::within_one_edit(w, t))) {
                        return true;
                    }
                }
            }
        }
        let compact_surface = strip_non_alnum(&fold(name_surface));
        !compact_surface.is_empty()
            && compact_surface.bytes().all(|b| b.is_ascii_digit())
            && strip_non_alnum(&fold_value(field(result, "postcode"))) == compact_surface
    };
    let requested_size = js_max(1.0, number_or(field(params, "size"), 10.0));
    let folded_surface = fold(surface);
    if let Some(whole) = exact_authority_scope(ctx, surface).await.filter(|authority| !authority.shards.is_empty()) {
        let request = with(
            params,
            vec![
                ("q", Value::String(surface.to_string())),
                ("typo", json!(false)),
                ("shards", strings(&whole.shards)),
                ("size", num(js_min(64.0, js_max(24.0, requested_size * 2.0)))),
            ],
        );
        let response = ctx.search(request).await?;
        let exact_results: Vec<Value> = results_of(&response)
            .into_iter()
            .filter(|result| fold_value(name_or_title(result)) == folded_surface || exact_alias(result, &folded_surface).is_some())
            .collect();
        if let Some(exact_locality) = exact_results.iter().filter(|result| is_locality_type(field(result, "type"))).min_by(|a,b| compare_localities(a,b)) {
            let locality = Locality { doc: spread(exact_locality), search_stats: None };
            let base = locality_exact_response(&locality, params, surface);
            let mut stats = stats_of(&response);
            stats.insert("plannerLane".into(), json!("osmLocalityExact"));
            stats.insert("osmIntentLocality".into(), value_or(field(exact_locality, "name"), surface));
            stats.insert("osmIntentLocalityType".into(), value_or(field(exact_locality, "type"), ""));
            stats.insert("osmIntentCoverageShards".into(), strings(&whole.shards));
            return Ok(Some(set(base, vec![("stats", Value::Object(stats))])));
        }
        // Megacity priority: when whole-query authority has city-scale weight
        // (e.g. "Ciudad de México", w=9.2M), prefer resolve_locality over a
        // non-locality POI such as a fast_food restaurant bearing the same name.
        if whole.weight >= 10_000.0 {
            if let Some(locality) = resolve_locality(ctx, surface, params, LocalityOptions::final_miss()).await? {
                return Ok(Some(locality_exact_response(&locality, params, surface)));
            }
        }
        let results: Vec<Value> = exact_results.into_iter().filter(|result| !is_locality_type(field(result, "type"))).collect();
        if !results.is_empty() {
            let out = with(
                &response,
                vec![
                    ("total", num(results.len() as f64)),
                    ("size", num(requested_size)),
                    ("results", Value::Array(slice_to(results, requested_size))),
                ],
            );
            return Ok(Some(with_stats(
                &out,
                vec![
                    ("plannerLane", json!("osmGlobalExactText")),
                    ("osmIntentCoverageShards", strings(&whole.shards)),
                    ("osmIntentAuthorityName", value_or(Some(&whole.text), surface)),
                ],
            )));
        }
        // Keep valid hits returned by the proven authority shard instead of
        // discarding them and triggering an unscoped multi-shard scan.
        let fallback_rows: Vec<Value> = results_of(&response).to_vec();
        if !fallback_rows.is_empty() {
            let out = with(
                &response,
                vec![
                    ("total", num(fallback_rows.len() as f64)),
                    ("size", num(requested_size)),
                    ("results", Value::Array(slice_to(fallback_rows, requested_size))),
                ],
            );
            return Ok(Some(with_stats(
                &out,
                vec![
                    ("plannerLane", json!("osmGlobalAuthorityText")),
                    ("osmIntentCoverageShards", strings(&whole.shards)),
                    ("osmIntentAuthorityName", value_or(Some(&whole.text), surface)),
                ],
            )));
        }
    }
    if exact_only {
        return Ok(None);
    }
    let mut candidates: Vec<(String, String, bool)> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    let max_locality_tokens = 4.min(tokens.len() - 1);
    for locality_length in (1..=max_locality_tokens).rev() {
        for trailing in [true, false] {
            let (locality_tokens, name_tokens) = if trailing {
                (&tokens[tokens.len() - locality_length..], &tokens[..tokens.len() - locality_length])
            } else {
                (&tokens[..locality_length], &tokens[locality_length..])
            };
            let locality_surface = locality_tokens.join(" ");
            let name_surface = name_tokens.join(" ");
            let key = format!("{}\0{}", fold(&locality_surface), fold(&name_surface));
            if name_surface.is_empty() || seen.contains(&key) {
                continue;
            }
            seen.push(key);
            candidates.push((locality_surface, name_surface, trailing));
        }
    }
    let authorities = join_all(candidates.iter().map(|(locality, _, _)| exact_authority_scope(ctx, locality))).await;
    // Sort proven locality splits descending by (authority.weight, trailing)
    // so major cities beat obscure homonyms ("Paris" > "Eiffel Tower",
    // "Barcelona" > "Sagrada Familia, Chile", "Cape Town" > "Table Mountain, CA").
    let mut ranked_splits: Vec<(String, String, bool, ExactAuthority)> = candidates
        .into_iter()
        .zip(authorities)
        .filter_map(|((loc, name, trailing), auth)| {
            let auth = auth.filter(|a| !a.shards.is_empty())?;
            Some((loc, name, trailing, auth))
        })
        .collect();
    ranked_splits.sort_by(|a, b| {
        b.3.weight
            .partial_cmp(&a.3.weight)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.2.cmp(&a.2))
    });
    // Guard against city typos whose leading token hits a tiny homonym
    // (e.g. "Buenos Airs" -> "Buenos" in Brazil w=4) before resolve_locality
    // can match "Buenos Aires" (Argentina w=3.1M) via authorityFuzzyLookup.
    if tokens.len() <= 3
        && !has_ascii_digit(surface)
        && params["typo"] != false
        && params["exact"] != true
        && ctx.has("authorityFuzzyLookup")
        && ranked_splits.first().is_some_and(|s| s.3.weight < 500.0)
    {
        if let Ok(fuzzy) = ctx.authority_fuzzy_lookup(surface).await {
            if field(&fuzzy, "matches")
                .and_then(Value::as_array)
                .is_some_and(|items| items.iter().any(|item| number_or(field(item, "weight"), 0.0) >= 100_000.0))
            {
                return Ok(None);
            }
        }
    }
    for (locality_surface, name_surface, _trailing, authority) in ranked_splits {
        let request = with(
            params,
            vec![
                ("q", Value::String(name_surface.clone())),
                ("shards", strings(&authority.shards)),
                ("size", num(js_min(64.0, js_max(24.0, requested_size * 2.0)))),
            ],
        );
        let response = ctx.search(request).await?;
        let locality_label = value_or(Some(&authority.text), &locality_surface);
        let locality_text = js_string(Some(&locality_label));
        let rows = results_of(&response);
        // Tier 1: name/alias AND locality match.
        let mut results: Vec<Value> = rows
            .iter()
            .filter(|result| result_matches_name_or_alias(result, &name_surface) && result_matches_locality(result, &locality_text))
            .cloned()
            .collect();
        let mut active_response = response;
        if results.is_empty() {
            // Tier 2: name/alias match inside the already-proven authority shard
            // (handles exonyms like "Colosseum Rome" -> city "Roma" and natural
            // landmarks without a city tag like "Table Mountain Cape Town").
            let name_only: Vec<Value> = rows
                .iter()
                .filter(|result| result_matches_name_or_alias(result, &name_surface))
                .cloned()
                .collect();
            if !name_only.is_empty() {
                results = name_only;
            }
        }
        if results.is_empty() {
            // Tier 3: locality match inside the proven shard.
            let local_only: Vec<Value> = rows
                .iter()
                .filter(|result| result_matches_locality(result, &locality_text))
                .cloned()
                .collect();
            if !local_only.is_empty() {
                results = local_only;
            } else if authority.shards.len() <= 2 {
                // Tier 4: scoped full-query search on the proven authority shard.
                let scoped_full = ctx
                    .search(with(
                        params,
                        vec![
                            ("q", Value::String(surface.to_string())),
                            ("shards", strings(&authority.shards)),
                            ("size", num(js_min(64.0, js_max(24.0, requested_size * 2.0)))),
                        ],
                    ))
                    .await?;
                let full_rows = results_of(&scoped_full);
                let matched_full: Vec<Value> = full_rows
                    .iter()
                    .filter(|result| result_matches_name_or_alias(result, &name_surface) || result_matches_locality(result, &locality_text))
                    .cloned()
                    .collect();
                if !matched_full.is_empty() {
                    results = matched_full;
                    active_response = scoped_full;
                } else if authority.shards.len() == 1 && authority.weight >= 100_000.0 && !full_rows.is_empty() {
                    results = full_rows;
                    active_response = scoped_full;
                }
            }
        }
        if !results.is_empty() {
            let resolved = with_stats(
                &with(
                    &active_response,
                    vec![
                        ("total", num(results.len() as f64)),
                        ("size", num(requested_size)),
                        ("results", Value::Array(slice_to(results, requested_size))),
                        ("resolvedQuery", Value::String(format!("{name_surface}, {locality_text}"))),
                    ],
                ),
                vec![
                    ("plannerLane", json!("osmNamedTextLocality")),
                    ("osmIntentLocality", locality_label),
                    ("osmIntentLocalityAuthority", json!(true)),
                    ("osmIntentName", Value::String(name_surface)),
                    ("osmIntentCoverageShards", strings(&authority.shards)),
                ],
            );
            return Ok(Some(resolved));
        }
    }
    // Never swallow 2-word city typos ("Buenos Airs") with a 0-result proven_miss.
    Ok(None)
}

// ------------------------------------------------------------ intersections

fn authority_locality(authority: &ExactAuthority, surface: &str) -> Locality {
    let mut doc = Obj::new();
    doc.insert("name".into(), value_or(Some(&authority.text), surface));
    doc.insert("type".into(), json!("authority"));
    doc.insert("shard".into(), Value::String(authority.shards[0].clone()));
    Locality { doc, search_stats: None }
}

fn locality_shard(locality: &Locality) -> String {
    let shard = string_or(locality.get("shard"), "");
    shard.split('/').next().unwrap_or("").to_string()
}

fn lat_lon_of(result: &Value) -> Option<(f64, f64)> {
    Some((finite_number(field(result, "lat"))?, finite_number(field(result, "lon"))?))
}

/// Haversine from a locality whose coordinates may be missing (NaN).
fn distance_from(locality: &Locality, lat: f64, lon: f64) -> f64 {
    haversine_meters(number(locality.get("lat")), number(locality.get("lon")), lat, lon)
}

fn miss_response(params: &Value, stats: Obj) -> Value {
    json!({
        "total": 0,
        "page": 1,
        "size": num(number_or(field(params, "size"), 10.0)),
        "approximate": false,
        "results": [],
        "stats": Value::Object(stats)
    })
}

/// `resolveIntersectionLocality(engine, surface, params, anchor)`.
pub async fn resolve_intersection_locality(ctx: &Ctx<'_>, surface: &str, params: &Value, anchor: Option<LatLon>) -> Result<Option<Value>> {
    let Some((left, right)) = parse_intersection_surface(surface) else { return Ok(None) };
    let right_tokens: Vec<String> = split_ws(&right).into_iter().map(str::to_string).collect();
    let coverage = match anchor {
        Some(anchor) if shards_param(params).is_none() => anchor_coverage_shards(ctx, anchor),
        _ => Vec::new(),
    };
    let routed_params = if coverage.is_empty() { params.clone() } else { with(params, vec![("shards", strings(&coverage))]) };
    let max_locality_tokens = 4i64.min(right_tokens.len() as i64 - 2);
    let mut split_candidates: Vec<(ParsedStreet, String)> = Vec::new();
    for locality_length in 1i64..=max_locality_tokens {
        let split = right_tokens.len() - locality_length as usize;
        let Some(candidate_street) = parsed_street_surface(&right_tokens[..split].join(" ")) else { continue };
        split_candidates.push((candidate_street, right_tokens[split..].join(" ")));
    }
    // Probe all intersection locality split candidates concurrently.
    let probes = try_join_all(split_candidates.iter().map(|(_, locality_surface)| {
        let routed_params = &routed_params;
        async move {
            match exact_authority_scope(ctx, locality_surface).await.filter(|authority| !authority.shards.is_empty()) {
                Some(authority) => Ok(Some(authority_locality(&authority, locality_surface))),
                None => resolve_locality(ctx, locality_surface, routed_params, LocalityOptions::final_miss()).await,
            }
        }
    }))
    .await?;
    let mut found: Option<(Locality, ParsedStreet)> = None;
    for ((candidate_street, _), candidate) in split_candidates.into_iter().zip(probes) {
        if let Some(candidate) = candidate {
            found = Some((candidate, candidate_street));
            break;
        }
    }
    let Some((mut locality, right_street)) = found else {
        let mut stats = Obj::new();
        stats.insert("plannerLane".into(), json!("osmIntersectionMiss"));
        if !coverage.is_empty() {
            stats.insert("osmIntentCoverageShards".into(), strings(&coverage));
        }
        return Ok(Some(miss_response(params, stats)));
    };
    let shard = locality_shard(&locality);
    let locality_name_value = match locality.get("name") {
        Some(name) if truthy_value(name) => name.clone(),
        _ => Value::String(right_tokens.last().cloned().unwrap_or_default()),
    };
    let locality_name = js_string(Some(&locality_name_value));
    let intersection_scope = if shard.is_empty() { coverage.clone() } else { vec![shard.clone()] };
    let size = number_or(field(params, "size"), 10.0);
    let mut request = without(
        &with(
            params,
            vec![
                ("q", Value::String(trim(&format!("{} {} {}", left.core, right_street.core, locality_name)).to_string())),
                ("typo", json!(false)),
                ("size", num(js_max(20.0, size))),
            ],
        ),
        &["geo"],
    );
    if !intersection_scope.is_empty() {
        request = set(request, vec![("shards", strings(&intersection_scope))]);
    }
    let direct = ctx.search(request).await?;
    let street_tokens_match = |name: Option<&Value>, street: &ParsedStreet| {
        let haystack_text = fold_value(name);
        let haystack = alnum_tokens(&haystack_text);
        let needles_text = fold(&street.core);
        let needles = alnum_tokens(&needles_text);
        !needles.is_empty() && needles.iter().all(|token| haystack.contains(token))
    };
    let folded_locality_name = fold(&locality_name);
    let explicit = results_of(&direct).into_iter().find(|result| {
        let Some((lat, lon)) = lat_lon_of(result) else { return false };
        street_tokens_match(name_or_title(result), &left)
            && street_tokens_match(name_or_title(result), &right_street)
            && (fold_value(field(result, "city")) == folded_locality_name
                || distance_from(&locality, lat, lon) <= locality_radius_meters(locality.get("type")))
    });
    if let Some(explicit) = explicit {
        let name = name_or_title(&explicit).cloned().unwrap_or(Value::Null);
        let trace = merge_runtime_traces(&[locality.trace(), trace_of(&direct)]);
        let (lat, lon) = lat_lon_of(&explicit).unwrap();
        let mut entries = vec![
            ("name", name.clone()),
            ("title", name.clone()),
            ("type", value_or(field(&explicit, "type"), "intersection")),
            ("category", value_or(field(&explicit, "category"), "highway")),
        ];
        if let Some(anchor) = anchor {
            entries.push(("distanceMeters", num(haversine_meters(anchor.lat, anchor.lon, lat, lon))));
        }
        let result = set(explicit, entries);
        let mut stats = stats_of(&direct);
        if let Some(trace) = trace {
            stats.insert("trace".into(), trace);
        }
        stats.insert("plannerLane".into(), json!("osmIntersectionDocument"));
        stats.insert("osmIntentLocality".into(), locality_name_value.clone());
        stats.insert("osmIntentStreets".into(), json!([left.text, right_street.text]));
        if !intersection_scope.is_empty() {
            stats.insert("osmIntentCoverageShards".into(), strings(&intersection_scope));
        }
        return Ok(Some(with(
            &direct,
            vec![
                ("total", json!(1)),
                ("size", num(size)),
                ("approximate", json!(false)),
                ("results", json!([result])),
                ("resolvedQuery", Value::String(format!("{}, {}", js_string(Some(&name)), locality_name))),
                ("stats", Value::Object(stats)),
            ],
        )));
    }

    if finite_number(locality.get("lat")).is_none() || finite_number(locality.get("lon")).is_none() {
        if let Some(resolved) = resolve_locality(ctx, &locality_name, &routed_params, LocalityOptions::final_miss()).await? {
            locality = resolved;
        }
    }

    let search_street = |street: &ParsedStreet| {
        let mut scoped = without(&with(params, vec![("size", json!(100)), ("typo", json!(false))]), &["geo"]);
        if !shard.is_empty() {
            scoped = set(scoped, vec![("shards", json!([shard.clone()]))]);
        } else if !coverage.is_empty() {
            scoped = set(scoped, vec![("shards", strings(&coverage))]);
        }
        let core = street.core.clone();
        let locality_name = locality_name.clone();
        async move {
            let local = ctx.search(set(scoped.clone(), vec![("q", Value::String(trim(&format!("{core} {locality_name}")).to_string()))])).await?;
            if number(field(&local, "total")) > 0.0 {
                return Ok(local);
            }
            let primary = ctx.search(set(scoped.clone(), vec![("q", Value::String(core.clone()))])).await?;
            if number(field(&primary, "total")) > 0.0 {
                return Ok(primary);
            }
            let mut terms: Vec<&str> = split_non_alnum(&core).into_iter().filter(|token| code_points(token) >= 3).collect();
            terms.sort_by(|a, b| code_points(b).cmp(&code_points(a)));
            let Some(fallback_term) = terms.first().map(|term| term.to_string()) else { return Ok(primary) };
            if fold(&fallback_term) == fold(&core) {
                return Ok(primary);
            }
            let fallback = ctx.search(set(scoped, vec![("q", Value::String(fallback_term.clone()))])).await?;
            let trace = merge_runtime_traces(&[trace_of(&primary), trace_of(&fallback)]);
            let mut entries = Vec::new();
            if let Some(trace) = trace {
                entries.push(("trace", trace));
            }
            entries.push(("osmIntersectionStreetFallback", Value::String(fallback_term)));
            Ok::<_, crate::error::Error>(set_stats(fallback, entries))
        }
    };
    let (left_response, right_response) = join2(search_street(&left), search_street(&right_street)).await;
    let (left_response, right_response) = (left_response?, right_response?);
    let radius = locality_radius_meters(locality.get("type"));
    let street_points = |response: &Value, street: &ParsedStreet| -> Vec<(f64, f64)> {
        results_of(response)
            .iter()
            .filter_map(|result| {
                let (lat, lon) = lat_lon_of(result)?;
                let near = fold_value(field(result, "city")) == folded_locality_name || distance_from(&locality, lat, lon) <= radius;
                let street_field = fold_value(field(result, "street"));
                let named = fold_value(name_or_title(result)) == street.key || street_field == street.key || street_field.starts_with(&format!("{} ", street.key));
                (near && named).then_some((lat, lon))
            })
            .collect()
    };
    let left_points = street_points(&left_response, &left);
    let right_points = street_points(&right_response, &right_street);
    let mut nearest: Option<((f64, f64), (f64, f64), f64)> = None;
    for l in &left_points {
        for r in &right_points {
            let distance = haversine_meters(l.0, l.1, r.0, r.1);
            if nearest.map(|n| distance < n.2).unwrap_or(true) {
                nearest = Some((*l, *r, distance));
            }
        }
    }
    let trace = merge_runtime_traces(&[locality.trace(), trace_of(&left_response), trace_of(&right_response)]);
    let nearest = match nearest {
        Some(nearest) if !(nearest.2 > 2000.0) => nearest,
        other => {
            let mut stats = Obj::new();
            if let Some(trace) = trace {
                stats.insert("trace".into(), trace);
            }
            stats.insert("plannerLane".into(), json!("osmIntersectionMiss"));
            if let Some(name) = locality.get("name") {
                stats.insert("osmIntentLocality".into(), name.clone());
            }
            stats.insert("osmIntentIntersectionCandidateDistanceMeters".into(), other.map(|n| num(n.2)).unwrap_or(Value::Null));
            if !shard.is_empty() {
                stats.insert("osmIntentCoverageShards".into(), json!([shard]));
            }
            return Ok(Some(miss_response(params, stats)));
        }
    };
    let lat = (nearest.0 .0 + nearest.1 .0) / 2.0;
    let lon = (nearest.0 .1 + nearest.1 .1) / 2.0;
    let name = format!("{} & {}", left.text, right_street.text);
    let city_value = value_or(locality.get("name"), "");
    let city = js_string(Some(&city_value));
    let address = if city.is_empty() { name.clone() } else { format!("{name}, {city}") };
    let mut result = Obj::new();
    result.insert("id".into(), Value::String(format!("intersection:{shard}:{}", fold(&name))));
    result.insert("name".into(), Value::String(name.clone()));
    result.insert("title".into(), Value::String(name.clone()));
    result.insert("address".into(), Value::String(address.clone()));
    result.insert("city".into(), city_value.clone());
    result.insert("category".into(), json!("highway"));
    result.insert("type".into(), json!("intersection"));
    result.insert("shard".into(), Value::String(shard.clone()));
    result.insert("lat".into(), num(lat));
    result.insert("lon".into(), num(lon));
    if let Some(anchor) = anchor {
        result.insert("distanceMeters".into(), num(haversine_meters(anchor.lat, anchor.lon, lat, lon)));
    }
    let mut stats = stats_of(&left_response);
    if let Some(trace) = trace {
        stats.insert("trace".into(), trace);
    }
    stats.insert("plannerLane".into(), json!("osmIntersectionLocality"));
    stats.insert("osmIntentLocality".into(), city_value);
    stats.insert("osmIntentStreets".into(), json!([left.text, right_street.text]));
    stats.insert("osmIntentIntersectionCandidateDistanceMeters".into(), num(nearest.2));
    if !shard.is_empty() {
        stats.insert("osmIntentCoverageShards".into(), json!([shard]));
    }
    Ok(Some(json!({
        "total": 1,
        "page": 1,
        "size": num(size),
        "approximate": nearest.2 > 100.0,
        "results": [Value::Object(result)],
        "resolvedQuery": address,
        "stats": Value::Object(stats)
    })))
}

// ------------------------------------------------------------ streets

// These extra designators apply only to civic addresses. POI and
// intersection intents retain their original vocabulary.
fn civic_type(token: &str) -> bool {
    matches!(token, "av" | "avda" | "avenida" | "calle" | "paseo" | "carrer" | "avinguda" | "rua"
        | "travessa" | "via" | "viale" | "piazza" | "strasse" | "straße" | "straat")
}

fn is_global_street_token(token: &str) -> bool {
    let raw = fold(token);
    if raw.is_empty() {
        return false;
    }
    let t = if raw.contains('ß') { raw.replace('ß', "ss") } else { raw };
    if is_street_designator(&t) || civic_type(&t) {
        return true;
    }
    if matches!(
        t.as_str(),
        "alameda" | "aleja" | "autostrada" | "bulevar" | "calcada" | "calzada" | "camino" | "caminho"
            | "carrera" | "carretera" | "chaussee" | "close" | "corso" | "crescent" | "damm" | "embankment"
            | "esplanade" | "estrada" | "gade" | "gasse" | "gata" | "gatan" | "gate" | "gracht" | "kade"
            | "laan" | "largo" | "mews" | "parade" | "pasaje" | "passeig" | "pfad" | "piazzale" | "plac"
            | "placa" | "platz" | "plein" | "praca" | "promenade" | "quai" | "rambla" | "ring" | "rodovia"
            | "ronda" | "sentier" | "square" | "str" | "strada" | "terrace" | "ufer" | "ulica" | "ulice"
            | "vag" | "vagen" | "veien" | "vej" | "vicolo" | "walk" | "way" | "weg"
    ) {
        return true;
    }
    // Concatenated Germanic/Dutch/Nordic suffixes (e.g. "bahnhofstrasse",
    // "friedrichstrasse", "kalverstraat", "kurfurstendamm", "kungsgatan").
    t.is_ascii()
        && crate::authority::abbreviations::CONCATENATED_STREET_SUFFIXES
            .iter()
            .any(|suffix| t.len() >= suffix.len() + 3 && t.ends_with(suffix))
}

fn street_identity_matches(actual: &str, expected: &str) -> bool {
    if actual == expected {
        return true;
    }
    if let Some(rest) = actual.strip_prefix(expected).and_then(|s| s.strip_prefix(' ')) {
        return matches!(rest, "n" | "s" | "e" | "w" | "ne" | "nw" | "se" | "sw");
    }
    false
}

fn is_qualified_locality_match(item_text: &str, loc_fold: &str) -> bool {
    if item_text == loc_fold {
        return true;
    }
    if item_text == format!("ciudad de {loc_fold}")
        || item_text == format!("city of {loc_fold}")
        || item_text == format!("ville de {loc_fold}")
        || item_text == format!("municipality of {loc_fold}")
        || item_text == format!("gemeente {loc_fold}")
        || item_text == format!("{loc_fold} dc")
        || item_text == format!("{loc_fold}, dc")
        || item_text.starts_with(&format!("{loc_fold} ("))
    {
        return true;
    }
    false
}

fn civic_number(token: &str) -> bool {
    !token.contains('-') && is_house_number_token(token)
}

fn civic_query_tokens(tokens: &[String]) -> Vec<String> {
    let mut parts = tokens.to_vec();
    if parts.len() >= 2 && civic_number(&parts[parts.len() - 1])
        && !has_house_number(&parts[..parts.len() - 1].join(" "))
    {
        parts.rotate_right(1);
    }
    if parts.len() >= 2 && civic_number(&parts[0]) {
        let f = fold(&parts[1]);
        if f == "avda" {
            parts[1] = "Avenida".into();
        } else if f == "str" || f == "str." {
            parts[1] = "Straße".into();
        }
    }
    parts
}

fn corrected_civic<'a>(results: &'a [Value], response: &Value, tokens: &[String], city: &str, located: impl Fn(&&Value) -> bool) -> Option<&'a Value> {
    if response["total"].as_f64() != Some(results.len() as f64) || is_truthy(field(response, "approximate")) {
        return None;
    }
    let expected = street_identity(&tokens[1..].join(" "));
    let editable = |t: &str| t.len() >= 5 && t.bytes().all(|c| c.is_ascii_lowercase())
        && !is_street_designator(t) && !civic_type(t) && !matches!(t, "ouest" | "norte" | "oeste");
    let mut matches = results.iter().filter(|row| {
        if !located(row) || js_string_or_empty(field(row, "house_number")).to_lowercase() != tokens[0].to_lowercase()
            || is_truthy(field(row, "unit")) || !is_truthy(field(row, "street")) || fold_value(field(row, "city")) != city {
            return false;
        }
        let actual = street_identity(&js_string_or_empty(field(row, "street")));
        if expected.split(' ').count() != actual.split(' ').count() { return false; }
        let mut edited = false;
        for (token, word) in expected.split(' ').zip(actual.split(' ')) {
            if token == word { continue; }
            if edited || !editable(token) || !editable(word) || !super::deps::within_one_edit(token, word) { return false; }
            edited = true;
        }
        edited
    });
    let only = matches.next()?;
    matches.next().is_none().then_some(only)
}

/// `resolveStreetLocality(engine, surface, params)`.
pub async fn resolve_street_locality(ctx: &Ctx<'_>, surface: &str, params: &Value) -> Result<Option<Value>> {
    let collapsed = collapse_commas(trim(surface));
    let tokens: Vec<String> = split_ws(&collapsed).into_iter().map(str::to_string).collect();
    if tokens.len() < 3 {
        return Ok(None);
    }
    let civic_surface = has_house_number(surface);
    let designator = |token: &str| {
        if civic_surface {
            is_global_street_token(token)
        } else {
            is_street_designator(&fold(token))
        }
    };
    let has_designator = tokens.iter().any(|token| designator(token));
    if !has_designator && !civic_surface {
        return Ok(None);
    }
    let size = number_or(field(params, "size"), 10.0);
    let max_locality_tokens = 4.min(tokens.len() - 2);
    let mut street_splits = Vec::new();
    // Longest-locality-first so multi-word cities ("New York", "Cape Town",
    // "São Paulo") win before trailing tokens ("York", "Town", "Paulo").
    for locality_length in (1..=max_locality_tokens).rev() {
        let split = tokens.len() - locality_length;
        let street_tokens = civic_query_tokens(&tokens[..split]);
        let street_surface = street_tokens.join(" ");
        let street_key = street_identity(&street_surface);
        let has_street_designator = street_tokens.iter().any(|token| designator(token));
        let civic_lookup = has_house_number(&street_surface);
        if !has_street_designator && !civic_lookup {
            continue;
        }
        let core_tokens: Vec<&String> = street_tokens.iter().filter(|token| !designator(token)).collect();
        if core_tokens.is_empty() {
            continue;
        }
        let locality_surface = tokens[split..].join(" ");
        if is_global_street_token(&tokens[split]) || has_house_number(&locality_surface) {
            continue;
        }
        let distinctive = core_tokens.iter().flat_map(|token| split_non_alnum(token)).filter(|token| !token.is_empty()).last().map(str::to_string);
        let street_lookup_query = if civic_lookup {
            street_surface.clone()
        } else {
            distinctive.unwrap_or_else(|| core_tokens.iter().map(|t| t.as_str()).collect::<Vec<_>>().join(" "))
        };
        street_splits.push((street_tokens, locality_surface, street_surface, street_key, street_lookup_query, has_street_designator, civic_lookup));
    }
    if street_splits.is_empty() {
        return Ok(None);
    }
    // Prefetch cheap root-only authority scopes concurrently; resolve
    // full localities lazily only if a split needs fallback.
    let split_auths = if shards_param(params).is_none() {
        join_all(street_splits.iter().map(|(_, loc, _, _, _, _, _)| exact_authority_scope(ctx, loc))).await
    } else {
        vec![None; street_splits.len()]
    };
    let mut authority_fallback: Option<(Value, String, String, Vec<String>, Value)> = None;
    let mut proven_shard_fallback: Option<(Value, String, String, Vec<String>, Value)> = None;
    for ((street_tokens, locality_surface, street_surface, street_key, street_lookup_query, has_street_designator, civic_lookup), prefetched_auth) in
        street_splits.into_iter().zip(split_auths)
    {
        // Designator-less civic addresses ("Unter den Linden 77 Berlin",
        // "Damrak 1 Amsterdam") require a proven high-weight locality.
        if !has_street_designator {
            let proven_loc = prefetched_auth.as_ref().is_some_and(|a| !a.shards.is_empty() && a.weight >= 1_000.0);
            if !civic_lookup || !proven_loc {
                continue;
            }
        }
        let search_street_q = |query: String, shards: Option<Vec<String>>, typo: bool| {
            let mut request = without(
                &with(
                    params,
                    vec![
                        ("q", Value::String(query)),
                        ("typo", json!(typo)),
                        ("size", num(js_max(30.0, size))),
                    ],
                ),
                &["geo"],
            );
            if let Some(shards) = shards.filter(|shards| !shards.is_empty()) {
                request = set(request, vec![("shards", strings(&shards))]);
            }
            ctx.search(request)
        };
        let search_street = |shards: Option<Vec<String>>, typo: bool| search_street_q(street_lookup_query.clone(), shards, typo);
        let exact_street_result = |result: &Value| {
            street_identity_matches(&street_identity(&js_string_or_empty(name_or_title(result))), &street_key)
                || (!nullish(field(result, "house_number"))
                    && is_truthy(field(result, "street"))
                    && street_identity_matches(&civic_key(result), &street_key))
                || (is_truthy(field(result, "street")) && street_identity_matches(&street_identity(&js_string_or_empty(result.get("street"))), &street_key))
        };
        let street_core_key = if civic_lookup && street_tokens.len() >= 2 && civic_number(&street_tokens[0]) {
            street_identity(&street_tokens[1..].join(" "))
        } else {
            street_key.clone()
        };
        let mut locality: Option<Locality> = None;
        let mut response: Option<Value> = None;
        let mut authority_proven = false;
        let mut authority_search: Option<(Vec<String>, Value)> = None;
        if let Some(authority) = prefetched_auth.filter(|a| !a.shards.is_empty()) {
            let keys: Vec<String> =
                [fold(&locality_surface), fold_value(Some(&authority.text))].into_iter().filter(|key| !key.is_empty()).collect();
            if let Ok(candidate) = search_street(Some(authority.shards.clone()), false).await {
                let results = field(&candidate, "results").and_then(Value::as_array);
                let validated = results
                    .map(|results| results.iter().any(|result| exact_street_result(result) && keys.contains(&fold_value(field(result, "city")))))
                    .unwrap_or(false);
                if validated {
                    locality = Some(authority_locality(&authority, &locality_surface));
                    response = Some(candidate);
                    authority_proven = true;
                } else {
                    if let Some(rows) = results {
                        let exact_rows: Vec<Value> = rows.iter().filter(|r| exact_street_result(r)).cloned().collect();
                        if authority_fallback.is_none() && !exact_rows.is_empty() {
                            let mut narrowed = candidate.clone();
                            narrowed["results"] = Value::Array(exact_rows);
                            authority_fallback = Some((
                                narrowed,
                                street_surface.clone(),
                                locality_surface.clone(),
                                authority.shards.clone(),
                                value_or(Some(&authority.text), &locality_surface),
                            ));
                        } else if proven_shard_fallback.is_none() && civic_lookup && authority.weight >= 10_000.0 && !rows.is_empty() {
                            let matching: Vec<Value> = rows
                                .iter()
                                .filter(|r| {
                                    keys.contains(&fold_value(field(r, "city")))
                                        || street_identity(&js_string_or_empty(field(r, "street"))).contains(&street_core_key)
                                        || street_identity(&js_string_or_empty(name_or_title(r))).contains(&street_core_key)
                                })
                                .cloned()
                                .collect();
                            if !matching.is_empty() {
                                let mut narrowed = candidate.clone();
                                narrowed["results"] = Value::Array(matching);
                                proven_shard_fallback = Some((
                                    narrowed,
                                    street_surface.clone(),
                                    locality_surface.clone(),
                                    authority.shards.clone(),
                                    value_or(Some(&authority.text), &locality_surface),
                                ));
                            }
                        }
                    }
                    authority_search = Some((authority.shards.clone(), candidate));
                }
            }
            // If the highest-weight locality shard missed (e.g. Washington state
            // vs. Washington, DC), also probe up to 2 strictly-qualified secondary
            // shards listed in the already-cached authorityLookup response.
            if !authority_proven && shards_param(params).is_none() {
                if let Ok(lookup) = authority_lookup_cached(ctx, &locality_surface).await {
                    let loc_fold = fold(&locality_surface);
                    let mut extra_shards: Vec<String> = Vec::new();
                    if let Some(matches) = field(&lookup, "matches").and_then(Value::as_array) {
                        for item in matches {
                            let item_text = fold_value(field(item, "text"));
                            if !is_qualified_locality_match(&item_text, &loc_fold) {
                                continue;
                            }
                            if let Some(shards) = field(item, "shards").and_then(Value::as_array) {
                                for s in shards.iter().filter_map(Value::as_str) {
                                    if !authority.shards.iter().any(|seen| seen == s) && !extra_shards.iter().any(|seen| seen == s) {
                                        extra_shards.push(s.to_string());
                                        if extra_shards.len() >= 2 {
                                            break;
                                        }
                                    }
                                }
                            }
                            if extra_shards.len() >= 2 {
                                break;
                            }
                        }
                    }
                    if !extra_shards.is_empty() {
                        if let Ok(candidate) = search_street(Some(extra_shards.clone()), false).await {
                            let results = field(&candidate, "results").and_then(Value::as_array);
                            let validated = results
                                .map(|results| results.iter().any(|result| exact_street_result(result) && keys.contains(&fold_value(field(result, "city")))))
                                .unwrap_or(false);
                            if validated {
                                let mut doc = Obj::new();
                                doc.insert("name".into(), value_or(Some(&authority.text), &locality_surface));
                                doc.insert("type".into(), json!("authority"));
                                doc.insert("shard".into(), Value::String(extra_shards[0].clone()));
                                locality = Some(Locality { doc, search_stats: None });
                                response = Some(candidate);
                                authority_proven = true;
                            } else if authority_fallback.is_none() {
                                if let Some(rows) = results {
                                    let exact_rows: Vec<Value> = rows.iter().filter(|r| exact_street_result(r)).cloned().collect();
                                    if !exact_rows.is_empty() {
                                        let mut narrowed = candidate.clone();
                                        narrowed["results"] = Value::Array(exact_rows);
                                        authority_fallback = Some((
                                            narrowed,
                                            street_surface.clone(),
                                            locality_surface.clone(),
                                            extra_shards,
                                            value_or(Some(&authority.text), &locality_surface),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            // If exact house number was absent in a proven megacity shard (e.g.
            // "Via del Corso 100 Roma", "Calle Mayor 1 Madrid"), run one scoped
            // street-only search on the proven shard rather than exploding into
            // a 310-shard global scan!
            if !authority_proven
                && authority_fallback.is_none()
                && proven_shard_fallback.is_none()
                && civic_lookup
                && authority.weight >= 10_000.0
                && street_tokens.len() >= 2
                && civic_number(&street_tokens[0])
            {
                let street_only = street_tokens[1..].join(" ");
                if !street_only.is_empty() {
                    if let Ok(street_resp) = search_street_q(street_only, Some(authority.shards.clone()), false).await {
                        let rows = results_of(&street_resp);
                        let local_rows: Vec<Value> = rows
                            .iter()
                            .filter(|r| keys.contains(&fold_value(field(r, "city"))))
                            .cloned()
                            .collect();
                        let picked = if !local_rows.is_empty() {
                            local_rows
                        } else {
                            rows.into_iter()
                                .filter(|r| {
                                    street_identity(&js_string_or_empty(field(r, "street"))).contains(&street_core_key)
                                        || street_identity(&js_string_or_empty(name_or_title(r))).contains(&street_core_key)
                                })
                                .collect()
                        };
                        if !picked.is_empty() {
                            let mut narrowed = street_resp;
                            narrowed["results"] = Value::Array(picked);
                            proven_shard_fallback = Some((
                                narrowed,
                                street_surface.clone(),
                                locality_surface.clone(),
                                authority.shards.clone(),
                                value_or(Some(&authority.text), &locality_surface),
                            ));
                        }
                    }
                }
            }
        }
        let locality = match locality {
            Some(locality) => locality,
            None => match resolve_locality(ctx, &locality_surface, params, LocalityOptions::final_miss()).await? {
                Some(locality) => locality,
                None => continue,
            },
        };
        let shard = locality_shard(&locality);
        let reusable = authority_search.filter(|(scope, _)| !shard.is_empty() && scope.iter().any(|s| s == &shard)).map(|(_, response)| response);
        let response = match response.or(reusable) {
            Some(response) => response,
            None => match search_street((!shard.is_empty()).then(|| vec![shard.clone()]), false).await {
                Ok(response) => response,
                Err(_) => return Ok(None),
            },
        };
        let radius = (!authority_proven).then(|| locality_radius_meters(locality.get("type")));
        let authority_keys: Vec<String> =
            [fold(&locality_surface), fold_value(locality.get("name"))].into_iter().filter(|key| !key.is_empty()).collect();
        let near_locality = |result: &Value, lat: f64, lon: f64| {
            if authority_proven {
                authority_keys.contains(&fold_value(field(result, "city")))
            } else {
                distance_from(&locality, lat, lon) <= radius.unwrap()
            }
        };
        let results = results_of(&response);
        let located = |result: &&Value| lat_lon_of(result).map(|(lat, lon)| near_locality(result, lat, lon)).unwrap_or(false);
        let street = results.iter().find(|result| located(result) && street_identity_matches(&street_identity(&js_string_or_empty(name_or_title(result))), &street_key));
        let civic = if street.is_some() {
            None
        } else {
            results.iter().find(|result| {
                located(result) && !nullish(field(result, "house_number")) && is_truthy(field(result, "street")) && street_identity_matches(&civic_key(result), &street_key)
            })
        };
        let street_anchor = if street.is_some() || civic.is_some() {
            None
        } else {
            results.iter().find(|result| located(result) && is_truthy(field(result, "street")) && street_identity_matches(&street_identity(&js_string_or_empty(result.get("street"))), &street_key))
        };
        let city = fold(&locality_surface);
        let may_correct = street.is_none() && civic.is_none() && street_anchor.is_none() && !shard.is_empty()
            && params["typo"] != false && !is_truthy(field(params, "exact"))
            && street_tokens.len() >= 3 && civic_number(&street_tokens[0])
            && surface.matches(',').count() == 1 && surface.split_once(',').is_some_and(|(_, tail)| fold(tail) == city)
            && !city.is_empty() && city == fold_value(locality.get("name"));
        let retried = if may_correct && response["total"].as_f64() == Some(0.0) && results.is_empty() {
            search_street(Some(vec![shard.clone()]), true).await.ok()
        } else { None };
        let retry_rows = retried.as_ref().map(results_of);
        let response = retried.as_ref().unwrap_or(&response);
        let correction = if may_correct {
            corrected_civic(retry_rows.as_deref().unwrap_or(&results), response, &street_tokens, &city, located)
        } else { None };
        let civic = civic.or(correction);
        let locality_label = value_or(locality.get("name"), &locality_surface);
        let locality_type = value_or(locality.get("type"), "");
        let common_stats = |stats: &mut Obj| {
            stats.insert("plannerLane".into(), json!("osmStreetLocality"));
            stats.insert("osmIntentStreet".into(), Value::String(street_surface.clone()));
            stats.insert("osmIntentStreetLookup".into(), Value::String(street_lookup_query.clone()));
            stats.insert("osmIntentLocality".into(), locality_label.clone());
            stats.insert("osmIntentLocalityType".into(), locality_type.clone());
            if let Some(radius) = radius {
                stats.insert("osmIntentRadiusMeters".into(), num(radius));
            }
            if authority_proven {
                stats.insert("osmIntentLocalityAuthority".into(), json!(true));
            }
        };
        if let Some(civic) = civic {
            let civic_city = match field(civic, "city") {
                Some(city) if truthy_value(city) => city.clone(),
                _ => locality_label.clone(),
            };
            let address = format!("{} {}, {}", js_string(field(civic, "house_number")), js_string(field(civic, "street")), js_string(Some(&civic_city)));
            let trace = merge_runtime_traces(&[locality.trace(), trace_of(response)]);
            let mut result = without(&with(civic, vec![("address", Value::String(address.clone())), ("city", civic_city)]), &["distanceMeters"]);
            if let Some(label) = civic_label(civic, &locality_surface) {
                if result["title"].is_null() {
                    result["title"] = civic["name"].clone();
                }
                result["name"] = json!(label);
            }
            let mut stats = stats_of(response);
            if let Some(trace) = trace {
                stats.insert("trace".into(), trace);
            }
            common_stats(&mut stats);
            if correction.is_some() {
                stats.insert("osmIntentStreetCorrected".into(), json!(true));
            }
            stats.insert("osmIntentCivicAddress".into(), json!(true));
            return Ok(Some(json!({
                "total": 1,
                "page": 1,
                "size": num(size),
                "approximate": correction.is_some(),
                "results": [result],
                "resolvedQuery": address,
                "stats": Value::Object(stats)
            })));
        }
        let Some(anchor) = street.or(street_anchor) else { continue };
        let trace = merge_runtime_traces(&[locality.trace(), trace_of(response)]);
        let label = js_string(Some(&locality_label));
        let result = without(
            &with(
                anchor,
                vec![
                    ("name", Value::String(street_surface.clone())),
                    ("address", Value::String(format!("{street_surface}, {label}"))),
                    ("city", locality_label.clone()),
                    ("category", json!("highway")),
                    ("type", json!("street")),
                ],
            ),
            &["distanceMeters"],
        );
        let mut stats = stats_of(response);
        if let Some(trace) = trace {
            stats.insert("trace".into(), trace);
        }
        common_stats(&mut stats);
        return Ok(Some(json!({
            "total": 1,
            "page": 1,
            "size": num(size),
            "approximate": false,
            "results": [result],
            "resolvedQuery": format!("{street_surface}, {label}"),
            "stats": Value::Object(stats)
        })));
    }
    // If no split matched the exact city string, return the exact street hits
    // (or proven-shard civic fallback) rather than falling back to a 310-shard
    // global scan.
    if let Some((response, street_surface, _locality_surface, shards, locality_label)) = authority_fallback.or(proven_shard_fallback) {
        let rows = results_of(&response).to_vec();
        if !rows.is_empty() {
            let mut stats = stats_of(&response);
            stats.insert("plannerLane".into(), json!("osmStreetLocality"));
            stats.insert("osmIntentStreet".into(), Value::String(street_surface));
            stats.insert("osmIntentLocality".into(), locality_label);
            stats.insert("osmIntentCoverageShards".into(), strings(&shards));
            stats.insert("osmStreetAuthorityFallback".into(), json!(true));
            return Ok(Some(json!({
                "total": num(rows.len() as f64),
                "page": 1,
                "size": num(size),
                "approximate": true,
                "results": Value::Array(slice_to(rows, size)),
                "stats": Value::Object(stats)
            })));
        }
    }
    Ok(None)
}

#[cfg(test)]
#[test]
fn global_street_locality_handles_international_formats_directions_and_fallbacks() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    // 1. Compound suffixes & directional suffix tolerance & qualified locality matching.
    assert!(is_global_street_token("Friedrichstraße"));
    assert!(is_global_street_token("Bahnhofstrasse"));
    assert!(is_global_street_token("Kalverstraat"));
    assert!(street_identity_matches("pennsylvania ave se", "pennsylvania ave"));
    assert!(street_identity_matches("1600 pennsylvania ave se", "1600 pennsylvania ave"));
    assert!(!street_identity_matches("pennsylvania ave parkway", "pennsylvania ave"));
    assert!(is_qualified_locality_match("ciudad de washington", "washington"));
    assert!(!is_qualified_locality_match("east london", "london"));
    assert!(!is_qualified_locality_match("new london", "london"));

    // 2. End-to-end mocked global address cases with ZERO unscoped searches.
    struct GlobalStreetMock {
        unscoped: RefCell<Vec<String>>,
        queried_shards: RefCell<Vec<Value>>,
    }

    impl OsmEngine for GlobalStreetMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [
                    { "id": "berlin" },
                    { "id": "italy" },
                    { "id": "washington" },
                    { "id": "district-of-columbia" },
                    { "id": "great-britain" },
                    { "id": "united-kingdom" },
                    { "id": "south-africa" },
                    { "id": "new-york" }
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
                            "Berlin" => Ok(json!({ "matches": [{ "text": "Berlin", "weight": 3_769_962, "count": 457, "shards": ["berlin"] }] })),
                            "Roma" => Ok(json!({ "matches": [{ "text": "Roma", "weight": 2_744_540, "count": 1099, "shards": ["italy"] }] })),
                            "Washington" => Ok(json!({ "matches": [
                                { "text": "Washington", "weight": 7_958_180, "count": 504, "shards": ["washington"] },
                                { "text": "Ciudad de Washington", "weight": 672_228, "count": 1, "shards": ["district-of-columbia"] }
                            ] })),
                            "London" => Ok(json!({ "matches": [
                                { "text": "London", "weight": 8_908_083, "count": 262, "shards": ["great-britain", "united-kingdom"] },
                                { "text": "East London", "weight": 267_007, "count": 6, "shards": ["south-africa"] }
                            ] })),
                            "New York" => Ok(json!({ "matches": [{ "text": "New York", "weight": 8_804_190, "count": 100, "shards": ["new-york"] }] })),
                            _ => Ok(json!({ "matches": [] })),
                        }
                    }
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if params.get("shards").is_none() {
                            self.unscoped.borrow_mut().push(q.to_string());
                        } else {
                            self.queried_shards.borrow_mut().push(params["shards"].clone());
                        }
                        if q == "77 Unter den Linden" && params["shards"] == json!(["berlin"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "77 Unter den Linden", "house_number": "77", "street": "Unter den Linden", "city": "Berlin", "lat": 52.516, "lon": 13.38 }] }))
                        } else if q == "43 Friedrichstraße" && params["shards"] == json!(["berlin"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "43 Friedrichstraße", "house_number": "43", "street": "Friedrichstraße", "city": "Berlin", "lat": 52.507, "lon": 13.39 }] }))
                        } else if q == "100 Via del Corso" && params["shards"] == json!(["italy"]) {
                            Ok(json!({ "total": 0, "results": [] }))
                        } else if q == "Via del Corso" && params["shards"] == json!(["italy"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "Via del Corso", "street": "Via del Corso", "city": "Roma", "lat": 41.901, "lon": 12.48 }] }))
                        } else if q == "1600 Pennsylvania Ave" && params["shards"] == json!(["district-of-columbia"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "1600 Pennsylvania Ave SE Apartments", "house_number": "1600", "street": "Pennsylvania Avenue Southeast", "city": "Washington", "lat": 38.88, "lon": -76.98 }] }))
                        } else if q == "10 Downing Street" && params["shards"] == json!(["great-britain", "united-kingdom"]) {
                            Ok(json!({ "total": 2, "results": [
                                { "name": "Over the Moon Tattoo", "city": "Elsewhere", "lat": 50.0, "lon": -1.0 },
                                { "name": "10 Downing Street", "house_number": "10", "street": "Downing Street", "city": "Westminster", "lat": 51.503, "lon": -0.127 }
                            ] }))
                        } else if q == "350 Fifth Avenue" && params["shards"] == json!(["new-york"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "350 Fifth Avenue", "house_number": "350", "street": "Fifth Avenue", "city": "New York", "lat": 40.748, "lon": -73.985 }] }))
                        } else {
                            Ok(json!({ "total": 0, "results": [] }))
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = GlobalStreetMock { unscoped: RefCell::new(Vec::new()), queried_shards: RefCell::new(Vec::new()) };
    let (r_de1, r_de2, r_it, r_dc, r_uk, r_ny, unscoped, shards) = Runtime::new()
        .block_on(async move {
            let ctx = Ctx::new(&engine);
            let r_de1 = resolve_street_locality(&ctx, "Unter den Linden 77 Berlin", &json!({ "q": "Unter den Linden 77 Berlin", "size": 5 })).await?;
            let r_de2 = resolve_street_locality(&ctx, "Friedrichstraße 43 Berlin", &json!({ "q": "Friedrichstraße 43 Berlin", "size": 5 })).await?;
            let r_it = resolve_street_locality(&ctx, "Via del Corso 100 Roma", &json!({ "q": "Via del Corso 100 Roma", "size": 5 })).await?;
            let r_dc = resolve_street_locality(&ctx, "1600 Pennsylvania Ave Washington", &json!({ "q": "1600 Pennsylvania Ave Washington", "size": 5 })).await?;
            let r_uk = resolve_street_locality(&ctx, "10 Downing Street London", &json!({ "q": "10 Downing Street London", "size": 5 })).await?;
            let r_ny = resolve_street_locality(&ctx, "350 Fifth Avenue New York", &json!({ "q": "350 Fifth Avenue New York", "size": 5 })).await?;
            Ok((r_de1, r_de2, r_it, r_dc, r_uk, r_ny, engine.unscoped.into_inner(), engine.queried_shards.into_inner()))
        })
        .expect("ok");

    assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
    assert!(!shards.iter().any(|s| s == &json!(["south-africa"])), "must never probe South Africa for London: {shards:?}");
    assert_eq!(r_de1.expect("Unter den Linden")["results"][0]["city"], "Berlin");
    assert_eq!(r_de2.expect("Friedrichstraße")["results"][0]["city"], "Berlin");
    assert_eq!(r_it.expect("Via del Corso fallback")["results"][0]["city"], "Roma");
    assert_eq!(r_dc.expect("1600 PA DC")["results"][0]["house_number"], "1600");
    assert_eq!(r_uk.expect("10 Downing")["results"][0]["name"], "10 Downing Street");
    assert_eq!(r_ny.expect("350 Fifth Ave")["results"][0]["city"], "New York");
}

#[cfg(test)]
#[test]
fn global_landmarks_exonyms_megacities_and_multilingual_typos() {
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct GlobalLandmarkMock;

    impl OsmEngine for GlobalLandmarkMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [
                    { "id": "italy" },
                    { "id": "spain" },
                    { "id": "chile" },
                    { "id": "mexico" },
                    { "id": "berlin" },
                    { "id": "south-korea" },
                    { "id": "switzerland" },
                    { "id": "gcc-states" },
                    { "id": "malaysia-singapore-brunei" },
                    { "id": "argentina" }
                ]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "authorityFuzzyLookup" | "suggest")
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
                            "Ciudad de México" => Ok(json!({ "matches": [{ "text": "Ciudad de México", "weight": 9_209_944, "count": 17, "shards": ["mexico"] }] })),
                            "Barcelona" => Ok(json!({ "matches": [{ "text": "Barcelona", "weight": 1_620_343, "count": 100, "shards": ["spain"] }] })),
                            "Sagrada Familia" => Ok(json!({ "matches": [{ "text": "Sagrada Familia", "weight": 100, "count": 1, "shards": ["chile"] }] })),
                            "Rome" => Ok(json!({ "matches": [{ "text": "Rome", "weight": 2_744_540, "count": 50, "shards": ["italy"] }] })),
                            "Dubai" => Ok(json!({ "matches": [{ "text": "Dubai", "weight": 4_248_200, "count": 8, "shards": ["gcc-states"] }] })),
                            "Singapore" => Ok(json!({ "matches": [{ "text": "Singapore", "weight": 5_535_002, "count": 20, "shards": ["malaysia-singapore-brunei"] }] })),
                            "Berln" => Ok(json!({ "matches": [{ "text": "Berln", "weight": 1, "count": 1, "shards": ["mexico"] }] })),
                            "서울" => Ok(json!({ "matches": [{ "text": "서울", "weight": 1, "count": 1, "shards": ["switzerland"] }] })),
                            "Buenos" => Ok(json!({ "matches": [{ "text": "Buenos", "weight": 1, "count": 1, "shards": ["argentina"] }] })),
                            _ => Ok(json!({ "matches": [] })),
                        }
                    }
                    "authorityFuzzyLookup" => {
                        let s = params["surface"].as_str().unwrap_or("");
                        if s == "Berln" {
                            Ok(json!({ "matches": [{ "text": "Berlin", "weight": 3_769_962, "count": 457, "editDistance": 1, "shards": ["berlin"] }] }))
                        } else {
                            Ok(json!({ "matches": [] }))
                        }
                    }
                    "suggest" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if q == "서울" {
                            Ok(json!({ "suggestions": [{ "text": "서울특별시", "weight": 9_635_445, "count": 1, "shards": ["south-korea"] }] }))
                        } else {
                            Ok(json!({ "suggestions": [] }))
                        }
                    }
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        let shards = params.get("shards");
                        match (q, shards) {
                            ("Ciudad de México", Some(s)) if s == &json!(["mexico"]) => {
                                if params["filters"]["facets"]["category"] == json!(["place"]) {
                                    Ok(json!({ "total": 1, "results": [{ "name": "Ciudad de México", "type": "city", "category": "place", "population": 9_209_944, "lat": 19.43, "lon": -99.13 }] }))
                                } else {
                                    Ok(json!({ "total": 1, "results": [{ "name": "Ciudad de México", "type": "fast_food", "category": "amenity", "lat": 19.43, "lon": -99.13 }] }))
                                }
                            }
                            ("Sagrada Familia", Some(s)) if s == &json!(["spain"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Basílica de la Sagrada Família", "type": "attraction", "city": "Barcelona", "lat": 41.403, "lon": 2.174 }] }))
                            }
                            ("Colosseum", Some(s)) if s == &json!(["italy"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Colosseo", "aliases": ["Colosseum"], "type": "attraction", "city": "Roma", "lat": 41.89, "lon": 12.49 }] }))
                            }
                            ("Burj Khalifa", Some(s)) if s == &json!(["gcc-states"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Burj Khalifa", "type": "attraction", "lat": 25.197, "lon": 55.274 }] }))
                            }
                            ("Marina Bay Sands", Some(s)) if s == &json!(["malaysia-singapore-brunei"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Marina Bay Sands", "type": "hotel", "lat": 1.283, "lon": 103.86 }] }))
                            }
                            ("Berln", Some(s)) if s == &json!(["mexico"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Berlín", "type": "village", "category": "place", "population": 50, "lat": 19.0, "lon": -99.0 }] }))
                            }
                            ("Berlin", Some(s)) if s == &json!(["berlin"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Berlin", "type": "city", "category": "place", "population": 3_769_962, "lat": 52.52, "lon": 13.405 }] }))
                            }
                            ("서울", Some(s)) if s == &json!(["switzerland"]) => {
                                Ok(json!({ "total": 0, "results": [] }))
                            }
                            ("서울특별시", Some(s)) if s == &json!(["south-korea"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "서울특별시", "type": "city", "category": "place", "population": 9_635_445, "lat": 37.566, "lon": 126.978 }] }))
                            }
                            _ => Ok(json!({ "total": 0, "results": [] })),
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = GlobalLandmarkMock;
    Runtime::new()
        .block_on(async move {
            let ctx = Ctx::new(&engine);
            let cdmx = resolve_global_named_text(&ctx, "Ciudad de México", &json!({ "q": "Ciudad de México", "size": 5 }), false).await?.expect("cdmx");
            assert_eq!(cdmx["results"][0]["type"], "city");

            let sf = resolve_global_named_text(&ctx, "Sagrada Familia Barcelona", &json!({ "q": "Sagrada Familia Barcelona", "size": 5 }), false).await?.expect("sagrada");
            assert_eq!(sf["results"][0]["city"], "Barcelona");

            let col = resolve_global_named_text(&ctx, "Colosseum Rome", &json!({ "q": "Colosseum Rome", "size": 5 }), false).await?.expect("colosseum");
            assert_eq!(col["results"][0]["city"], "Roma");

            let burj = resolve_global_named_text(&ctx, "Burj Khalifa Dubai", &json!({ "q": "Burj Khalifa Dubai", "size": 5 }), false).await?.expect("burj");
            assert_eq!(burj["results"][0]["name"], "Burj Khalifa");

            let mbs = resolve_global_named_text(&ctx, "Marina Bay Sands Singapore", &json!({ "q": "Marina Bay Sands Singapore", "size": 5 }), false).await?.expect("mbs");
            assert_eq!(mbs["results"][0]["name"], "Marina Bay Sands");

            let ba = resolve_global_named_text(&ctx, "Buenos Airs", &json!({ "q": "Buenos Airs", "size": 5 }), false).await?;
            assert!(ba.is_none(), "2-word city typo must return None, not 0-hit proven_miss");

            let berln = resolve_locality(&ctx, "Berln", &json!({ "q": "Berln", "size": 5 }), LocalityOptions::default()).await?.expect("berln");
            assert_eq!(berln.get("name").and_then(Value::as_str), Some("Berlin"));

            let seoul = resolve_locality(&ctx, "서울", &json!({ "q": "서울", "size": 5 }), LocalityOptions::default()).await?.expect("seoul");
            assert_eq!(seoul.get("name").and_then(Value::as_str), Some("서울특별시"));
            Ok::<_, crate::error::Error>(())
        })
        .expect("ok");
}

/// `fold(`${result.house_number} ${result.street}`)`.
fn civic_key(result: &Value) -> String {
    street_identity(&format!("{} {}", js_string(field(result, "house_number")), js_string(field(result, "street"))))
}

// Prefer the indexed street label when it agrees with both the structured
// address and the requested city. Never invent a display label for a POI
// from an inferred address or a near match in another municipality.
fn civic_label<'a>(row: &'a Value, city: &str) -> Option<&'a str> {
    let label = row["address"].as_str()?.split(',').next()?.trim();
    let key = civic_key(row);
    (!key.is_empty() && street_identity(label) == key && result_matches_locality(row, city)
        && street_identity(&js_string_or_empty(name_or_title(row))) != key).then_some(label)
}

#[cfg(test)]
#[test]
fn civic_display_requires_a_verified_label() {
    let mut row = json!({"name":"University", "city":"Oxford", "house_number":"18", "street":"Main Road"});
    assert_eq!(civic_label(&row, "Oxford"), None);
    row["address"] = json!("18 Main Road, Oxford");
    assert_eq!(civic_label(&row, "Oxford"), Some("18 Main Road"));
    assert_eq!(civic_label(&row, "Cambridge"), None);
    row["address"] = json!("18 Side Road, Oxford");
    assert_eq!(civic_label(&row, "Oxford"), None);
}

#[cfg(test)]
#[test]
fn resolve_street_locality_does_not_fan_out_on_authority_miss() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct StreetMock {
        unscoped_searches: RefCell<Vec<String>>,
    }

    impl OsmEngine for StreetMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "ile-de-france" }, { "id": "aquitaine" }]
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
                        let q = params["surface"].as_str().unwrap_or("");
                        if q == "Paris" {
                            Ok(json!({
                                "matches": [{
                                    "text": "Paris",
                                    "full": true,
                                    "count": 1,
                                    "weight": 2_000_000,
                                    "shards": ["ile-de-france"]
                                }]
                            }))
                        } else {
                            Ok(json!({ "matches": [] }))
                        }
                    }
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if params.get("shards").is_none() {
                            self.unscoped_searches.borrow_mut().push(q.to_string());
                        }
                        if params["shards"] == json!(["ile-de-france"]) {
                            Ok(json!({
                                "total": 1,
                                "results": [{
                                    "name": "5 Avenue Anatole France",
                                    "house_number": "5",
                                    "street": "Avenue Anatole France",
                                    "city": "Paris",
                                    "lat": 48.8584,
                                    "lon": 2.2945
                                }]
                            }))
                        } else {
                            Ok(json!({ "total": 0, "results": [] }))
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = StreetMock { unscoped_searches: RefCell::new(Vec::new()) };
    let (res, unscoped) = Runtime::new()
        .block_on(async move {
            let params = json!({ "q": "5 Avenue Anatole France Paris", "size": 10 });
            let res = resolve_street_locality(&Ctx::new(&engine), "5 Avenue Anatole France Paris", &params).await?;
            Ok((res, engine.unscoped_searches.into_inner()))
        })
        .expect("resolve_street_locality ok");
    let res = res.expect("expected resolved address");
    assert_eq!(res["results"][0]["city"], "Paris");
    assert!(
        unscoped.is_empty(),
        "expected zero unscoped searches, got {:?}",
        unscoped
    );
}

#[cfg(test)]
#[test]
fn resolve_global_named_text_keeps_whole_authority_shard_hits_and_digit_postcodes() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct GlobalMock {
        unscoped: RefCell<Vec<String>>,
    }

    impl OsmEngine for GlobalMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "australia" }, { "id": "ile-de-france" }]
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
                        if s == "Sydney Opera House" {
                            Ok(json!({ "matches": [{ "text": "Sydney Opera House", "full": true, "weight": 4, "count": 6, "shards": ["australia"] }] }))
                        } else if s == "2000 Sydney" {
                            Ok(json!({ "matches": [{ "text": "2000, Sydney", "full": true, "weight": 1, "count": 1, "shards": ["australia"] }] }))
                        } else {
                            Ok(json!({ "matches": [] }))
                        }
                    }
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if params.get("shards").is_none() {
                            self.unscoped.borrow_mut().push(q.to_string());
                        }
                        if q == "Sydney Opera House" && params["shards"] == json!(["australia"]) {
                            Ok(json!({
                                "total": 2,
                                "results": [
                                    { "name": "Concert Hall", "city": "Sydney", "type": "theatre", "lat": -33.8568, "lon": 151.2153 },
                                    { "name": "Drama Theatre", "city": "Sydney", "type": "theatre", "lat": -33.8568, "lon": 151.2153 }
                                ]
                            }))
                        } else if q == "2000 Sydney" && params["shards"] == json!(["australia"]) {
                            Ok(json!({
                                "total": 1,
                                "results": [
                                    { "name": "Sydney NSW 2000", "city": "Sydney", "postcode": "2000", "type": "postal_code", "lat": -33.8688, "lon": 151.2093 }
                                ]
                            }))
                        } else {
                            Ok(json!({ "total": 0, "results": [] }))
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = GlobalMock { unscoped: RefCell::new(Vec::new()) };
    let (r1, r2, unscoped) = Runtime::new()
        .block_on(async move {
            let ctx = Ctx::new(&engine);
            let r1 = resolve_global_named_text(&ctx, "Sydney Opera House", &json!({ "q": "Sydney Opera House", "size": 5 }), false).await?;
            let r2 = resolve_global_named_text(&ctx, "2000 Sydney", &json!({ "q": "2000 Sydney", "size": 5 }), false).await?;
            Ok((r1, r2, engine.unscoped.into_inner()))
        })
        .expect("ok");
    assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
    let r1 = r1.expect("expected Sydney Opera House hit");
    assert!(!r1["results"].as_array().unwrap().is_empty());
    let r2 = r2.expect("expected 2000 Sydney hit");
    assert!(!r2["results"].as_array().unwrap().is_empty());
}

#[cfg(test)]
#[test]
fn resolve_locality_recovers_stemmed_city_typo_via_fuzzy_authority() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct SydnyMock {
        unscoped: RefCell<Vec<String>>,
    }

    impl OsmEngine for SydnyMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "australia" }, { "id": "maine" }]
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
                    "authorityLookup" => Ok(json!({ "matches": [] })),
                    "authorityFuzzyLookup" => {
                        let s = params["surface"].as_str().unwrap_or("");
                        if s == "Sydny" {
                            Ok(json!({ "matches": [{ "text": "Sydney", "full": true, "weight": 4_698_656, "count": 44, "editDistance": 1, "shards": ["australia"] }] }))
                        } else {
                            Ok(json!({ "matches": [] }))
                        }
                    }
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if params.get("shards").is_none() {
                            self.unscoped.borrow_mut().push(q.to_string());
                        }
                        if q == "Sydney" && params["shards"] == json!(["australia"]) {
                            Ok(json!({ "total": 1, "results": [{ "name": "Sydney", "type": "city", "category": "place", "population": 4_698_656, "lat": -33.8688, "lon": 151.2093 }] }))
                        } else {
                            Ok(json!({ "total": 1, "results": [{ "name": "85 Sydni Lane, Bryant Pond, ME", "type": "address", "lat": 44.3, "lon": -70.6 }] }))
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = SydnyMock { unscoped: RefCell::new(Vec::new()) };
    let (loc, unscoped) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "Sydny", &json!({ "q": "Sydny", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.unscoped.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected fuzzy locality recovery for Sydny -> Sydney");
    assert_eq!(loc.get("name").and_then(Value::as_str), Some("Sydney"));
    assert_eq!(loc.search_stats.as_ref().and_then(|s| s["correctedQuery"].as_str()), Some("Sydney"));
    assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
}

#[cfg(test)]
#[test]
fn canadian_postal_code_falls_back_to_fsa_instead_of_ldu_match() {
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct PostalMock;

    impl OsmEngine for PostalMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "quebec" }, { "id": "finland" }]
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
                    "authorityLookup" => Ok(json!({ "matches": [] })),
                    "search" => {
                        let q = params["q"].as_str().unwrap_or("");
                        if q == "H3S 4C4" {
                            Ok(json!({ "total": 1, "results": [{ "name": "4c4 Rakuniitynrinne, Vantaa, 01690", "postcode": "01690", "city": "Vantaa", "lat": 60.2, "lon": 24.9 }] }))
                        } else if q == "H3S" {
                            Ok(json!({ "total": 1, "results": [{ "name": "H3S 2L4, Montréal", "postcode": "H3S 2L4", "city": "Montréal", "lat": 45.5, "lon": -73.6 }] }))
                        } else {
                            Ok(json!({ "total": 0, "results": [] }))
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = PostalMock;
    let res = Runtime::new()
        .block_on(async move {
            super::search::search_osm_query(&Ctx::new(&engine), &json!({ "q": "H3S 4C4", "size": 5 })).await
        })
        .expect("ok");
    assert_eq!(res["results"][0]["city"], "Montréal", "expected Montréal FSA hit, got {res}");
    assert_eq!(res["stats"]["plannerLane"], "osmPostalFsaFallback");
}

#[cfg(test)]
#[test]
fn via_del_corso_100_roma_and_buenos_airs_route_to_correct_shards() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct GlobalFixMock {
        unscoped: RefCell<Vec<String>>,
        shards_hit: RefCell<Vec<Value>>,
    }

    impl OsmEngine for GlobalFixMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [
                    { "id": "italy" },
                    { "id": "argentina" },
                    { "id": "brazil" }
                ]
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
                        match s {
                            "Roma" => Ok(json!({ "matches": [{ "text": "Roma", "weight": 2_744_540, "count": 1099, "shards": ["italy"] }] })),
                            "100 Roma" => Ok(json!({ "matches": [{ "text": "100 Roma", "weight": 4, "count": 4, "shards": ["argentina"] }] })),
                            "Buenos" => Ok(json!({ "matches": [{ "text": "Buenos", "weight": 4, "count": 1, "shards": ["brazil"] }] })),
                            _ => Ok(json!({ "matches": [] })),
                        }
                    }
                    "authorityFuzzyLookup" => {
                        let s = params["surface"].as_str().unwrap_or("");
                        if s == "Buenos Airs" {
                            Ok(json!({ "matches": [{ "text": "Buenos Aires", "full": true, "weight": 3_121_707, "count": 200, "editDistance": 1, "shards": ["argentina"] }] }))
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
                        match (q, params.get("shards")) {
                            ("100 Via del Corso", Some(s)) if s == &json!(["italy"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "100 Via del Corso", "house_number": "100", "street": "Via del Corso", "city": "Roma", "lat": 41.901, "lon": 12.48 }] }))
                            }
                            ("Buenos Aires", Some(s)) if s == &json!(["argentina"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Buenos Aires", "type": "city", "category": "place", "population": 3_121_707, "lat": -34.6037, "lon": -58.3816 }] }))
                            }
                            ("Airs", Some(s)) if s == &json!(["brazil"]) => {
                                Ok(json!({ "total": 1, "results": [{ "name": "Prefeitura Municipal de Buenos Aires", "city": "Buenos Aires", "lat": -7.72, "lon": -35.33 }] }))
                            }
                            _ => Ok(json!({ "total": 0, "results": [] })),
                        }
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = GlobalFixMock { unscoped: RefCell::new(Vec::new()), shards_hit: RefCell::new(Vec::new()) };
    let (roma, ba, unscoped, shards_hit) = Runtime::new()
        .block_on(async move {
            let ctx = Ctx::new(&engine);
            let roma = super::search::search_osm_query(&ctx, &json!({ "q": "Via del Corso 100 Roma", "size": 5 })).await?;
            let ba = super::search::search_osm_query(&ctx, &json!({ "q": "Buenos Airs", "size": 5 })).await?;
            Ok::<_, crate::error::Error>((roma, ba, engine.unscoped.into_inner(), engine.shards_hit.into_inner()))
        })
        .expect("ok");

    assert!(unscoped.is_empty(), "expected zero unscoped searches, got {unscoped:?}");
    assert!(!shards_hit.iter().any(|s| s == &json!(["brazil"])), "must never query brazil for Buenos Airs: {shards_hit:?}");
    assert_eq!(roma["stats"]["plannerLane"], "osmStreetLocality", "roma={roma}");
    assert_eq!(roma["results"][0]["city"], "Roma");
    assert_eq!(ba["results"][0]["name"], "Buenos Aires", "ba={ba}");
}

#[cfg(test)]
#[test]
fn resolve_locality_hydrates_directly_from_authority_doc_without_search() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct AuthDocMock {
        calls: RefCell<Vec<String>>,
    }

    impl OsmEngine for AuthDocMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "quebec" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "hydrateRows" | "suggest")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            self.calls.borrow_mut().push(method.to_string());
            Box::pin(async move {
                match method {
                    "authorityLookup" => Ok(json!({
                        "matches": [{
                            "text": "Montréal",
                            "full": true,
                            "count": 38,
                            "doc": 1324,
                            "docShard": "quebec",
                            "shards": ["quebec"],
                            "weight": 1_762_949
                        }]
                    })),
                    "hydrateRows" => {
                        assert_eq!(params["context"]["shard"], "quebec");
                        assert_eq!(params["rows"][0][0], 1324);
                        Ok(json!([{
                            "index": 1324,
                            "name": "Montréal",
                            "title": "Montréal",
                            "type": "city",
                            "category": "place",
                            "population": 1_762_949,
                            "lat": 45.5032,
                            "lon": -73.5698
                        }]))
                    }
                    "search" => panic!("search must NOT be called when authorityLookup doc hydrates cleanly: {params}"),
                    "suggest" => panic!("suggest must NOT be called when authorityLookup doc hydrates cleanly: {params}"),
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = AuthDocMock { calls: RefCell::new(Vec::new()) };
    let (loc, calls) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "Montréal", &json!({ "q": "Montréal", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.calls.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected hydrated locality for Montréal");
    assert_eq!(loc.get("name").and_then(Value::as_str), Some("Montréal"));
    assert_eq!(loc.get("shard").and_then(Value::as_str), Some("quebec"));
    assert!(!calls.contains(&"search".to_string()), "calls={calls:?}");
    assert!(!calls.contains(&"suggest".to_string()), "calls={calls:?}");
}

#[cfg(test)]
#[test]
fn resolve_locality_hydrates_from_primary_shard_suggest_without_search() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct PrimarySuggestMock {
        calls: RefCell<Vec<(String, Value)>>,
    }

    impl OsmEngine for PrimarySuggestMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "great-britain" }, { "id": "united-kingdom" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "hydrateRows" | "suggest")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            self.calls.borrow_mut().push((method.to_string(), params.clone()));
            Box::pin(async move {
                match method {
                    "authorityLookup" => Ok(json!({
                        "matches": [{
                            "text": "London",
                            "full": true,
                            "count": 262,
                            "shards": ["great-britain", "united-kingdom"],
                            "weight": 8_908_083
                        }]
                    })),
                    "suggest" => {
                        assert_eq!(params["shards"], json!(["great-britain"]), "must query ONLY primary shard");
                        Ok(json!({
                            "suggestions": [
                                { "text": "Londona", "doc": 12, "docShard": "great-britain", "weight": 8_908_083 },
                                { "text": "London", "doc": 12, "docShard": "great-britain", "docs": [12, 118307], "weight": 8_908_083 }
                            ]
                        }))
                    }
                    "hydrateRows" => {
                        assert_eq!(params["context"]["shard"], "great-britain");
                        Ok(json!([
                            {
                                "index": 12,
                                "name": "London",
                                "title": "London",
                                "type": "city",
                                "category": "place",
                                "population": 8_908_083,
                                "lat": 51.5074,
                                "lon": -0.1278
                            },
                            {
                                "index": 118307,
                                "name": "London",
                                "title": "London",
                                "type": "suburb",
                                "category": "place",
                                "population": 5_000,
                                "lat": 51.51,
                                "lon": -0.13
                            }
                        ]))
                    }
                    "search" => panic!("search must NOT be called when primary shard suggest hydrates cleanly: {params}"),
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = PrimarySuggestMock { calls: RefCell::new(Vec::new()) };
    let (loc, calls) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "London", &json!({ "q": "London", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.calls.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected hydrated locality for London");
    assert_eq!(loc.get("name").and_then(Value::as_str), Some("London"));
    assert_eq!(loc.get("shard").and_then(Value::as_str), Some("great-britain"));
    assert!(!calls.iter().any(|(m, _)| m == "search"), "calls={calls:?}");
    let suggest_calls: Vec<_> = calls.iter().filter(|(m, _)| m == "suggest").collect();
    assert_eq!(suggest_calls.len(), 1);
    assert_eq!(suggest_calls[0].1["shards"], json!(["great-britain"]));
}

#[cfg(test)]
#[test]
fn resolve_locality_falls_back_to_search_on_low_priority_or_non_locality_hydrated_doc() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct FallbackMock {
        search_calls: RefCell<usize>,
    }

    impl OsmEngine for FallbackMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "great-britain" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "hydrateRows" | "suggest")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                match method {
                    "authorityLookup" => Ok(json!({
                        "matches": [{
                            "text": "London",
                            "full": true,
                            "doc": 999,
                            "docShard": "great-britain",
                            "shards": ["great-britain"],
                            "weight": 8_908_083
                        }]
                    })),
                    "suggest" => Ok(json!({
                        "suggestions": [{ "text": "London", "doc": 888, "docShard": "great-britain", "weight": 8_908_083 }]
                    })),
                    "hydrateRows" => {
                        let id = params["rows"][0][0].as_u64().unwrap_or(0);
                        if id == 999 {
                            // Non-locality doc (restaurant) must be rejected.
                            Ok(json!([{ "index": 999, "name": "London", "type": "restaurant", "category": "amenity", "lat": 51.5, "lon": -0.1 }]))
                        } else {
                            // Low-priority hamlet with population < 25,000 while exact_best_weight >= 25,000 must fall back to search.
                            Ok(json!([{ "index": 888, "name": "London", "type": "hamlet", "category": "place", "population": 120, "lat": 51.5, "lon": -0.1 }]))
                        }
                    }
                    "search" => {
                        *self.search_calls.borrow_mut() += 1;
                        Ok(json!({
                            "total": 1,
                            "results": [{
                                "index": 12,
                                "name": "London",
                                "type": "city",
                                "category": "place",
                                "population": 8_908_083,
                                "lat": 51.5074,
                                "lon": -0.1278,
                                "shard": "great-britain"
                            }]
                        }))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = FallbackMock { search_calls: RefCell::new(0) };
    let (loc, search_calls) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "London", &json!({ "q": "London", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.search_calls.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected fallback search locality");
    assert_eq!(loc.get("type").and_then(Value::as_str), Some("city"));
    assert_eq!(loc.get("index").and_then(Value::as_i64), Some(12));
    assert!(search_calls >= 1, "expected fallback to search when fast paths return non-locality / low-priority hamlet");
}

#[cfg(test)]
#[test]
fn resolve_locality_non_latin_prefix_hydrates_via_suggest_without_search() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct BangkokMock {
        searches: RefCell<Vec<Value>>,
    }

    impl OsmEngine for BangkokMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "thailand" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "suggest" | "hydrateRows")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                match method {
                    "authorityLookup" => Ok(json!({ "matches": [] })),
                    "suggest" => Ok(json!({
                        "suggestions": [{
                            "text": "กรุงเทพมหานคร",
                            "doc": 77,
                            "docShard": "thailand",
                            "shards": ["thailand"],
                            "weight": 5_692_284
                        }]
                    })),
                    "hydrateRows" => {
                        assert_eq!(params["context"]["shard"], "thailand");
                        assert_eq!(params["rows"][0][0], 77);
                        Ok(json!([{
                            "index": 77,
                            "name": "กรุงเทพมหานคร",
                            "title": "กรุงเทพมหานคร",
                            "type": "city",
                            "category": "place",
                            "population": 5_692_284,
                            "lat": 13.7563,
                            "lon": 100.5018
                        }]))
                    }
                    "search" => {
                        self.searches.borrow_mut().push(params);
                        Ok(json!({ "total": 0, "results": [] }))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = BangkokMock { searches: RefCell::new(Vec::new()) };
    let (loc, searches) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "กรุงเทพ", &json!({ "q": "กรุงเทพ", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.searches.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected Bangkok locality");
    assert_eq!(loc.get("name").and_then(Value::as_str), Some("กรุงเทพมหานคร"));
    assert!(searches.is_empty(), "expected zero search calls for กรุงเทพ prefix hydration, got {searches:?}");
}

#[cfg(test)]
#[test]
fn resolve_locality_low_weight_exact_hijack_prefers_fuzzy_major_city_without_mexico_search() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct BerlnMock {
        searches: RefCell<Vec<Value>>,
    }

    impl OsmEngine for BerlnMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "mexico" }, { "id": "berlin" }, { "id": "brandenburg" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "authorityFuzzyLookup" | "suggest" | "hydrateRows")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                match method {
                    "authorityLookup" => Ok(json!({
                        "matches": [{ "text": "Berln", "full": true, "weight": 10, "count": 1, "shards": ["mexico"] }]
                    })),
                    "authorityFuzzyLookup" => Ok(json!({
                        "matches": [{ "text": "Berlin", "full": true, "weight": 3_769_962, "count": 457, "editDistance": 1, "shards": ["berlin", "brandenburg"] }]
                    })),
                    "suggest" => {
                        assert_eq!(params["shards"], json!(["berlin"]));
                        Ok(json!({
                            "suggestions": [{ "text": "Berlin", "doc": 1125, "docShard": "berlin", "weight": 3_769_962 }]
                        }))
                    }
                    "hydrateRows" => Ok(json!([{
                        "index": 1125,
                        "name": "Berlin",
                        "title": "Berlin",
                        "type": "city",
                        "category": "place",
                        "population": 3_769_962,
                        "lat": 52.52,
                        "lon": 13.405
                    }])),
                    "search" => {
                        self.searches.borrow_mut().push(params);
                        Ok(json!({ "total": 0, "results": [] }))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = BerlnMock { searches: RefCell::new(Vec::new()) };
    let (loc, searches) = Runtime::new()
        .block_on(async move {
            let loc = resolve_locality(&Ctx::new(&engine), "Berln", &json!({ "q": "Berln", "size": 5 }), LocalityOptions::default()).await?;
            Ok((loc, engine.searches.into_inner()))
        })
        .expect("ok");
    let loc = loc.expect("expected Berlin locality");
    assert_eq!(loc.get("name").and_then(Value::as_str), Some("Berlin"));
    assert_eq!(loc.get("shard").and_then(Value::as_str), Some("berlin"));
    assert_eq!(loc.search_stats.as_ref().and_then(|s| s["correctedQuery"].as_str()), Some("Berlin"));
    assert!(searches.is_empty(), "expected zero search calls (no mexico/brandenburg scans), got {searches:?}");
}

#[cfg(test)]
#[test]
fn resolve_ambiguous_category_locality_skips_weight1_whole_match() {
    use std::cell::RefCell;
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct CafeSpMock {
        shards_hit: RefCell<Vec<Value>>,
    }

    impl OsmEngine for CafeSpMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({
                "features": { "shards": true },
                "suggest_routing": { "format": "rfsuggestroute-v2" },
                "shards": [{ "id": "portugal" }, { "id": "brazil" }]
            }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "search" | "authorityLookup" | "suggest" | "hydrateRows")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                match method {
                    "authorityLookup" => {
                        let s = params["surface"].as_str().unwrap_or("");
                        if s == "Café São Paulo" {
                            Ok(json!({ "matches": [{ "text": "Café São Paulo", "full": true, "weight": 1, "count": 1, "shards": ["portugal"] }] }))
                        } else if s == "São Paulo" {
                            Ok(json!({ "matches": [{ "text": "São Paulo", "full": true, "weight": 45_538_936, "count": 194, "shards": ["brazil"] }] }))
                        } else {
                            Ok(json!({ "matches": [] }))
                        }
                    }
                    "suggest" => {
                        self.shards_hit.borrow_mut().push(params["shards"].clone());
                        Ok(json!({ "suggestions": [{ "text": "São Paulo", "doc": 23491, "docShard": "brazil", "weight": 45_538_936 }] }))
                    }
                    "hydrateRows" => Ok(json!([{
                        "index": 23491,
                        "name": "São Paulo",
                        "title": "São Paulo",
                        "type": "city",
                        "category": "place",
                        "population": 11_451_999,
                        "lat": -23.5505,
                        "lon": -46.6333
                    }])),
                    "search" => {
                        self.shards_hit.borrow_mut().push(params["shards"].clone());
                        Ok(json!({ "total": 0, "results": [] }))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = CafeSpMock { shards_hit: RefCell::new(Vec::new()) };
    let ((whole, split), shards_hit) = Runtime::new()
        .block_on(async move {
            let pair = resolve_ambiguous_category_locality(&Ctx::new(&engine), "Café São Paulo", "São Paulo", &json!({ "q": "Café São Paulo", "size": 10 })).await?;
            Ok((pair, engine.shards_hit.into_inner()))
        })
        .expect("ok");
    assert!(whole.is_none());
    assert_eq!(split.as_ref().and_then(|l| l.get("name")).and_then(Value::as_str), Some("São Paulo"));
    assert!(!shards_hit.iter().any(|s| s == &json!(["portugal"])), "portugal must never be probed for Café São Paulo: {shards_hit:?}");
}

#[cfg(test)]
#[test]
fn buenos_aires_same_weight_alias_doc_resolves_city() {
    use std::rc::Rc;
    use super::host::{OsmCaches, OsmEngine};
    use crate::rt::{LocalFuture, Runtime};

    struct SameWeightMock;
    impl OsmEngine for SameWeightMock {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({ "features": { "shards": true }, "shards": [{ "id": "argentina" }] }))
        }
        fn has(&self, method: &str) -> bool {
            matches!(method, "suggest" | "hydrateRows")
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                match method {
                    "suggest" => Ok(json!({
                        "suggestions": [
                            { "text": "Buenos Aires", "count": 1342, "shards": ["argentina"], "weight": 3_121_707 },
                            { "text": "Ciudad Autónoma de Buenos Aires", "count": 1, "doc": 0, "docShard": "argentina", "generation": 1, "shards": ["argentina"], "weight": 3_121_707 }
                        ]
                    })),
                    "hydrateRows" => {
                        assert_eq!(params["context"]["shard"], "argentina");
                        assert_eq!(params["context"]["generation"], 1);
                        Ok(json!([{
                            "index": 0,
                            "name": "Buenos Aires",
                            "title": "Buenos Aires",
                            "type": "city",
                            "category": "place",
                            "population": 3_121_707,
                            "lat": -34.6096,
                            "lon": -58.3888
                        }]))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    let engine = SameWeightMock;
    let doc = Runtime::new()
        .block_on(async move {
            Ok::<_, crate::error::Error>(
                hydrate_locality_from_primary_shard(&Ctx::new(&engine), "Buenos Aires", "argentina", "buenos aires", 3_121_707.0).await,
            )
        })
        .expect("ok")
        .expect("expected Buenos Aires city from same-weight alias doc");
    assert_eq!(doc.get("name").and_then(Value::as_str), Some("Buenos Aires"));
    assert_eq!(doc.get("type").and_then(Value::as_str), Some("city"));
}
