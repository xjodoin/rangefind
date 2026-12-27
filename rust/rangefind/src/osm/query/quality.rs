//! Opt-in first-page discovery. All filters and hard constraints run in
//! the normal OSM pipeline, including on any alternative spelling.
use super::core::{haversine_meters, near_anchor, site_key, LatLon};
use super::deps::{fold, parse_osm_constraints, within_one_edit};
use super::host::Ctx;
use super::search;
use serde_json::{json, Value};
use std::cmp::Reverse;

fn key(text: &str) -> String {
    fold(&crate::util::fold::fold(text))
}

fn distance(row: &Value, near: Option<LatLon>) -> Option<f64> {
    let anchor = near?;
    let d = haversine_meters(
        anchor.lat,
        anchor.lon,
        row["lat"].as_f64()?,
        row["lon"].as_f64()?,
    );
    d.is_finite().then_some(d)
}

fn field<'a>(row: &'a Value, name: &str) -> &'a str {
    row[name].as_str().unwrap_or("")
}

fn exact_name(row: &Value, q: &str) -> u8 {
    let name = key(field(row, "name"));
    if name == q {
        return 4;
    }
    if row["aliases"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .any(|a| key(a) == q)
    {
        return 3;
    }
    if !name.is_empty()
        && q.strip_prefix(&name)
            .and_then(|s| s.strip_prefix(' '))
            .is_some_and(|tail| {
                ["city", "suburb", "district", "state"]
                    .iter()
                    .any(|k| key(field(row, k)) == tail)
            })
    {
        return 2;
    }
    if q.len() >= 6 && !q.chars().any(char::is_numeric) && within_one_edit(&name, q) {
        return 1;
    }
    0
}

// Explicit unit markers only. Do not interpret a hyphenated civic number as a unit.
fn unit(q: &str) -> Option<&str> {
    let (base, suffix) = q.rsplit_once(' ')?;
    let (street, marker) = base.rsplit_once(' ')?;
    (matches!(
        marker,
        "apt"
            | "app"
            | "appt"
            | "apartment"
            | "appartement"
            | "suite"
            | "unit"
            | "unite"
            | "wohnung"
            | "piso"
            | "interno"
    ) && street.chars().any(|ch| ch.is_ascii_digit())
        && !suffix.is_empty())
    .then_some(suffix)
}

fn address_match(row: &Value, q: &str) -> u8 {
    let Some((number, street, suite)) = site_key(row) else {
        return 0;
    };
    let street_key = super::core::street_identity;
    let wanted = unit(q);
    let base = if wanted.is_some() {
        q.rsplitn(3, ' ').nth(2).unwrap_or(q)
    } else {
        q
    };
    let matches = base
        .strip_prefix(&number)
        .and_then(|s| s.strip_prefix(' '))
        .or_else(|| base.strip_suffix(&number).and_then(|s| s.strip_suffix(' ')))
        .is_some_and(|text| street_key(text) == street);
    if !matches {
        return 0;
    }
    match wanted {
        Some(value) if key(&suite) == value => 6,
        Some(_) => 0,
        None if suite.is_empty() => 5,
        None => 2,
    }
}

fn access(row: &Value) -> u8 {
    match row["details"]["wheelchair"].as_str() {
        Some("yes" | "designated") => 3,
        Some("limited") => 2,
        Some("no") => 0,
        _ => 1,
    }
}

/// Normalize phone to canonical digits with optional leading `+` (E.164-like).
fn normalize_phone(raw: &str) -> String {
    let trimmed = raw.trim();
    let has_plus = trimmed.starts_with('+');
    let mut out = String::with_capacity(trimmed.len());
    if has_plus {
        out.push('+');
    }
    for b in trimmed.bytes() {
        if b.is_ascii_digit() {
            out.push(b as char);
        }
    }
    if out.len() <= usize::from(has_plus) { String::new() } else { out }
}

/// Strip scheme, `www.`, query/fragment, and trailing slash for URL dedup.
fn normalize_url(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    let no_scheme = lower.strip_prefix("https://").or_else(|| lower.strip_prefix("http://")).unwrap_or(&lower);
    let no_www = no_scheme.strip_prefix("www.").unwrap_or(no_scheme);
    let cut = no_www.find(['?', '#']).unwrap_or(no_www.len());
    no_www[..cut].trim_end_matches('/').to_string()
}

fn normalize_email(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

// A shared address alone does not identify a POI. Require corroboration
// across sources and decline to merge conflicting contact or access data.
fn duplicate(a: &Value, b: &Value) -> bool {
    let src = |v: &Value| field(v, "source").trim().is_empty();
    if src(a)
        || src(b)
        || field(a, "source").eq_ignore_ascii_case(field(b, "source"))
        || a["type"] != b["type"]
        || field(a, "type").is_empty()
        || !matches!(
            a["category"].as_str(),
            Some("amenity" | "shop" | "tourism" | "office" | "healthcare")
        )
        || a["category"] != b["category"]
        || key(field(a, "name")).is_empty()
        || key(field(a, "name")) != key(field(b, "name"))
        || site_key(a).is_none()
        || site_key(a) != site_key(b)
    {
        return false;
    }
    if ["postcode", "country", "city"]
        .iter()
        .any(|k| !a[k].is_null() && !b[k].is_null() && key(field(a, k)) != key(field(b, k)))
    {
        return false;
    }
    let (x, y) = (&a["details"], &b["details"]);
    if ["level", "wheelchair", "payment_contactless"].iter().any(|k| x[k] != y[k]) {
        return false;
    }
    let (pa, pb) = (normalize_phone(field(x, "phone")), normalize_phone(field(y, "phone")));
    let (ea, eb) = (normalize_email(field(x, "email")), normalize_email(field(y, "email")));
    let (ua, ub) = (normalize_url(field(x, "website")), normalize_url(field(y, "website")));
    if pa != pb || ea != eb || ua != ub {
        return false;
    }
    if pa.is_empty() && ea.is_empty() && ua.is_empty() {
        return false;
    }
    let Some(anchor) = a["lat"]
        .as_f64()
        .zip(a["lon"].as_f64())
        .map(|(lat, lon)| LatLon { lat, lon })
    else {
        return false;
    };
    distance(b, Some(anchor)).is_some_and(|d| d <= 10.)
}

/// O(n) hash-bucketed cross-source dedup using normalized E.164 phone,
/// stripped URL, and lowercase email keys.
pub(super) fn dedup_normalized_contacts(out: &mut Value) -> usize {
    let Some(rows) = out.get_mut("results").and_then(Value::as_array_mut) else {
        return 0;
    };
    if rows.len() < 2 {
        return 0;
    }
    let mut buckets: std::collections::HashMap<(String, String, String, Option<(String, String, String)>), Vec<usize>> =
        std::collections::HashMap::with_capacity(rows.len());
    let mut kept: Vec<Value> = Vec::with_capacity(rows.len());
    let original_len = rows.len();
    for row in rows.drain(..) {
        let bucket_key = (
            key(field(&row, "name")),
            field(&row, "type").to_string(),
            field(&row, "category").to_string(),
            site_key(&row),
        );
        let group = buckets.entry(bucket_key).or_default();
        if group.iter().any(|&idx| duplicate(&row, &kept[idx])) {
            continue;
        }
        group.push(kept.len());
        kept.push(row);
    }
    let removed = original_len - kept.len();
    *rows = kept;
    removed
}

fn rerank(out: &mut Value, query: &str, params: &Value) {
    let Some(rows) = out.get_mut("results").and_then(Value::as_array_mut) else {
        return;
    };
    if rows.len() < 2 || rows.len() > 100 {
        return;
    }
    let q = key(query);
    let near = near_anchor(params);
    let address = q.chars().any(|c| c.is_ascii_digit());
    let prefer = params["preferWheelchairAccess"] == true;
    let before: Vec<_> = rows.iter().map(|r| r["id"].clone()).collect();
    rows.sort_by_cached_key(|row| {
        let name = if q.is_empty() { 0 } else { exact_name(row, &q) };
        // Preserve the locality preference of the exact-name planner.
        // A hamlet can share its local alias with an adjacent street.
        let strength = if name >= 3 && super::core::is_locality_type(row.get("type")) {
            name + 2
        } else if address {
            name.max(address_match(row, &q))
        } else {
            name
        };
        let meters = if strength > 0 {
            distance(row, near).unwrap_or(f64::INFINITY) as u64
        } else {
            0
        };
        let prominence = if strength >= 2 {
            row["prominence"].as_f64().unwrap_or(0.)
        } else {
            0.
        };
        (
            Reverse(strength),
            Reverse(if prefer { access(row) } else { 0 }),
            meters,
            Reverse((prominence * 1000.) as i64),
        )
    });
    let removed = dedup_normalized_contacts(out);
    if removed == 0 && out["results"].as_array().is_some_and(|rows| rows.iter().zip(&before).all(|(r, id)| &r["id"] == id)) {
        return;
    }
    if removed > 0 {
        if let Some(total) = out["total"].as_u64() {
            out["total"] = json!(total.saturating_sub(removed as u64));
        }
        out["approximate"] = json!(true);
        out["stats"]["totalExact"] = json!(false);
        out["stats"]["crossSourceDuplicates"] = json!(removed);
    }
    out["stats"]["placeRanking"] = json!(true);
    out["stats"]["topKProven"] = json!(false);
}

// A conservative alternate spelling for Cyrillic names on an index with
// a Latin display name. Used only after an empty result. An OSM alias or
// primary name must confirm the complete spelling on the returned record.
fn latin_variant(query: &str) -> Option<String> {
    let mut letters = 0;
    let mut out = String::new();
    for c in query.chars().flat_map(char::to_lowercase) {
        if c.is_whitespace() || c == '-' {
            out.push(' ');
            continue;
        }
        letters += 1;
        out.push_str(match c {
            'а' => "a",
            'б' => "b",
            'в' => "v",
            'г' => "g",
            'д' => "d",
            'е' => "e",
            'ё' => "yo",
            'ж' => "zh",
            'з' => "z",
            'и' => "i",
            'й' => "y",
            'к' => "k",
            'л' => "l",
            'м' => "m",
            'н' => "n",
            'о' => "o",
            'п' => "p",
            'р' => "r",
            'с' => "s",
            'т' => "t",
            'у' => "u",
            'ф' => "f",
            'х' => "kh",
            'ц' => "ts",
            'ч' => "ch",
            'ш' => "sh",
            'щ' => "shch",
            'ь' | 'ъ' => "",
            'ы' => "y",
            'э' => "e",
            'ю' => "yu",
            'я' => "ya",
            _ => return None,
        });
    }
    (letters >= 4 && out.len() >= 4).then(|| key(&out))
}

async fn retry_name(ctx: &Ctx<'_>, params: &Value, alt: String) -> Option<Value> {
    let mut request = params.clone();
    request["q"] = json!(alt);
    let mut retry = search::search_osm_query(ctx, &request).await.ok()?;
    if !retry["results"]
        .as_array()?
        .first()
        .is_some_and(|row| exact_name(row, &alt) >= 3)
    {
        return None;
    }
    retry["correctedQuery"] = json!(alt);
    retry["approximate"] = json!(true);
    retry["stats"]["exact"] = json!(false);
    retry["stats"]["topKProven"] = json!(false);
    Some(retry)
}

fn allowed(p: &Value) -> bool {
    (p["page"].is_null() || p["page"].as_f64() == Some(1.))
        && p["exact"] != true
        && p["authority"] != false
        && p["size"] != 0
        && p["includeResults"] != false
        && p["rerank"] != false
        && ["route", "sort", "vector", "highlight"]
            .iter()
            .all(|f| p[f].is_null())
        && p["geo"]["sort"].is_null()
}

// Look up a single unambiguous adjacent transposition through the existing
// prefix dictionary. Never change numbers or relax any facet or location.
async fn correction(ctx: &Ctx<'_>, params: &Value, out: &Value, q: &str) -> Option<Value> {
    if !ctx.has("suggest")
        || super::deps::lookup_category(&super::deps::default_category_lexicon(), q).is_some()
        || params["typo"] == false
        || !params["filters"].is_null()
        || !params["geo"].is_null()
        || !(8..=48).contains(&q.len())
        || !q.bytes().all(|b| b.is_ascii_alphabetic())
        || out["results"]
            .as_array()?
            .iter()
            .any(|row| exact_name(row, q) > 0)
    {
        return None;
    }
    let mut request = json!({"q":&q[..4],"size":12});
    if let Some(shards) = params.get("shards") {
        request["shards"] = shards.clone();
    } else if ctx.manifest["shards"].is_array() {
        let names = super::core::anchor_coverage_shards(ctx, near_anchor(params)?);
        if names.len() != 1 {
            return None;
        }
        request["shards"] = json!(names);
    }
    let candidates = ctx.suggest(request).await.ok()?;
    let mut match_key = None;
    for item in candidates["suggestions"].as_array()? {
        let Some(text) = item["text"].as_str() else {
            continue;
        };
        let alt = key(text);
        if alt == q {
            return None;
        }
        if alt.len() != q.len()
            || !alt.is_ascii()
            || !within_one_edit(&alt, q)
            || alt.bytes().zip(q.bytes()).filter(|(a, b)| a != b).count() != 2
        {
            continue;
        }
        if match_key.as_ref().is_some_and(|existing| existing != &alt) {
            return None;
        }
        match_key = Some(alt);
    }
    retry_name(ctx, params, match_key?).await
}

pub(super) async fn apply(ctx: &Ctx<'_>, params: &Value, mut out: Value) -> Value {
    if !allowed(params) {
        return out;
    }
    let Some(query) = params["q"].as_str() else {
        return out;
    };
    if query.len() > 256 || super::core::parse_coordinate_intent(query).is_some() {
        return out;
    }
    let parsed = parse_osm_constraints(query, params.get("constraints"));
    if parsed.constraints.is_empty()
        && params["constraints"].is_null()
        && params["facets"].is_null()
        && params["filters"].is_null()
        && params["typo"] != false
        && params["geo"].is_null()
    {
        if out["results"].as_array().is_some_and(Vec::is_empty) {
            if let Some(variant) = latin_variant(query) {
                if let Some(corrected) = retry_name(ctx, params, variant).await {
                    return corrected;
                }
            }
        }
        if let Some(corrected) = correction(ctx, params, &out, &key(query)).await {
            return corrected;
        }
    }
    rerank(&mut out, &parsed.query, params);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locality_alias_beats_street_but_primary_wins_within_class() {
        let mut out = json!({"results":[
            {"id":"a","name":"Fléckenhaff","type":"residential"},
            {"id":"b","name":"Flickenhaff","aliases":["Fléckenhaff"],"type":"hamlet"},
            {"id":"c","name":"Fléckenhaff","type":"town"}]});
        rerank(&mut out, "Fleckenhaff", &json!({}));
        assert_eq!(out["results"][0]["id"], "c");
        assert_eq!(out["results"][1]["id"], "b");
        assert_eq!(out["stats"]["topKProven"], false);
    }

    #[test]
    fn address_units_numeric_suffixes_and_international_names() {
        let row = json!({"street":"Boulevard René-Lévesque","house_number":"35","unit":"2A","lat":45.5,"lon":-73.5});
        assert_eq!(
            address_match(&row, &key("35 Boul. Rene-Levesque appartement 2A")),
            6
        );
        assert_eq!(
            address_match(&row, &key("Boul René-Lévesque 35 suite 2B")),
            0
        );
        assert_eq!(
            address_match(&row, &key("Boulevard Rene-Levesque 35 suite 2A")),
            6
        );
        assert_eq!(latin_variant("Берлин").as_deref(), Some("berlin"));
        assert_eq!(latin_variant("Берлин 4"), None);
        assert_eq!(latin_variant("Bерлин"), None);
        assert_eq!(
            exact_name(
                &json!({"name":"München","aliases":["Munich","慕尼黑"]}),
                "慕尼黑"
            ),
            3
        );
        assert_eq!(
            exact_name(
                &json!({"name":"Hotel Nord","city":"Laval"}),
                "hotel nord laval"
            ),
            2
        );
    }

    #[test]
    fn access_preference_does_not_substitute_for_filtering() {
        let mut out = json!({"results":[{"id":"unknown"},{"id":"no","details":{"wheelchair":"no"}},{"id":"limited","details":{"wheelchair":"limited"}},{"id":"yes","details":{"wheelchair":"yes"}}]});
        rerank(
            &mut out,
            "pharmacy",
            &json!({"preferWheelchairAccess":true}),
        );
        assert_eq!(
            out["results"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| field(r, "id"))
                .collect::<Vec<_>>(),
            ["yes", "limited", "unknown", "no"]
        );
        for p in [
            json!({"page":2}),
            json!({"exact":true}),
            json!({"geo":{"sort":"distance"}}),
            json!({"rerank":false}),
            json!({"sort":"price"}),
        ] {
            assert!(!allowed(&p));
        }
    }

    #[test]
    fn dedup_requires_a_shared_contact_and_compatible_access_details() {
        let row = json!({"name":"North","category":"amenity","type":"pharmacy","house_number":"3","street":"Oak St","lat":46.2,"lon":-71.4,"source":"osm","details":{"phone":"123"}});
        let mut other = row.clone();
        other["source"] = json!("directory");
        assert!(duplicate(&row, &other));
        other["details"]["wheelchair"] = json!("limited");
        assert!(!duplicate(&row, &other));
        other["details"] = json!({"phone":"987"});
        assert!(!duplicate(&row, &other));
        other["details"] = row["details"].clone();
        other["unit"] = json!("1");
        assert!(!duplicate(&row, &other));
    }
}
