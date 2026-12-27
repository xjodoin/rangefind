//! Port of `src/integrations/osm/constraints.js`: natural-language
//! modifiers ("wheelchair accessible", "open now", "avec terrasse") parsed
//! out of a query, compiled to facet filters, and verified per result.
//!
//! The JS phrase regexes (`/\b...\b/giu`) are literal word sequences with
//! optional parts; each is expanded here into its alternatives in the
//! order the backtracking matcher tries them, and matched with the same
//! `iu` word-boundary and case-folding rules.

pub(crate) mod js;

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use serde_json::{Map, Value};

use crate::error::Result;
use crate::osm::opening_hours::{evaluate_opening_hours, OpeningHoursEvaluation, OpeningHoursOptions, ZoneResolver};
use js::{is_js_space, js_string_or_empty, js_trim, match_iu, prop};

/// One entry of `OSM_CONSTRAINT_DEFINITIONS`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConstraintDefinition {
    /// The constraint key (`wheelchair`, `toiletsWheelchair`, …).
    pub key: &'static str,
    /// The facet the constraint compiles to.
    pub facet: &'static str,
    /// The `details` field verified per result (`definition.detail`).
    pub detail: Option<&'static str>,
    /// Accepted (lowercase) detail values.
    pub values: &'static [&'static str],
    /// The phrase regexes, each expanded to its literal alternatives in
    /// backtracking order (lowercase; `\b` on both ends).
    pub phrases: &'static [&'static [&'static str]],
}

impl ConstraintDefinition {
    /// `definition.detail || definition.facet`.
    pub fn detail_field(&self) -> &'static str {
        self.detail.unwrap_or(self.facet)
    }
}

/// `OSM_CONSTRAINT_DEFINITIONS` in object order.
/// Ambiguous single words (`free`, `tap`, `patio`, `internet`, `takeaway`)
/// require prepositional/modifier context so POI names like `"Free Range"`,
/// `"Duty Free"`, `"Tap Room"`, and `"Internet Cafe"` are preserved intact.
pub const OSM_CONSTRAINT_DEFINITIONS: &[ConstraintDefinition] = &[
    ConstraintDefinition {
        key: "toiletsWheelchair",
        facet: "toilets_wheelchair",
        detail: Some("toilets_wheelchair"),
        values: &["yes", "designated"],
        phrases: &[
            &[
                "wheelchair-accessible toilets",
                "wheelchair-accessible toilet",
                "wheelchair accessible toilets",
                "wheelchair accessible toilet",
            ],
            &[
                "toilettes accessibles en fauteuil roulant",
                "toilettes accessible en fauteuil roulant",
                "toilette accessibles en fauteuil roulant",
                "toilette accessible en fauteuil roulant",
            ],
        ],
    },
    ConstraintDefinition {
        key: "wheelchair",
        facet: "wheelchair",
        detail: None,
        values: &["yes", "designated"],
        phrases: &[
            &["wheelchair-accessible", "wheelchair accessible"],
            &["accessible to wheelchairs"],
            &["accessible en fauteuil roulant"],
            &["rollstuhlgerecht", "accesible en silla de ruedas", "accessibile in sedia a rotelle", "rolstoeltoegankelijk"],
        ],
    },
    ConstraintDefinition {
        key: "contactless",
        facet: "payment_contactless",
        detail: Some("payment_contactless"),
        values: &["yes"],
        phrases: &[
            &["with contactless payment", "with contactless", "contactless payment", "contactless"],
            &["tap payment", "tap to pay", "pay by tap", "with tap"],
            &["paiement sans contact", "sans contact", "kontaktlos", "sin contacto"],
        ],
    },
    ConstraintDefinition {
        key: "paymentCash",
        facet: "payment_cash",
        detail: Some("payment_cash"),
        values: &["yes"],
        phrases: &[
            &["cash only", "with cash", "accepts cash", "paiement comptant", "bargeld", "efectivo"],
        ],
    },
    ConstraintDefinition {
        key: "paymentCards",
        facet: "payment_cards",
        detail: Some("payment_cards"),
        values: &["yes"],
        phrases: &[
            &["accepts cards", "accepts credit cards", "credit card", "credit cards", "debit card", "card payment", "with card", "carte bancaire", "kartenzahlung", "tarjeta"],
        ],
    },
    ConstraintDefinition {
        key: "access",
        facet: "access",
        detail: Some("access"),
        values: &["yes", "public", "permissive"],
        phrases: &[
            &["public access", "open to public", "open to the public", "acces public", "accès public", "öffentlich"],
        ],
    },
    ConstraintDefinition {
        key: "delivery",
        facet: "delivery",
        detail: Some("delivery"),
        values: &["yes", "only"],
        phrases: &[&["with delivery", "delivery available", "home delivery", "avec livraison", "livraison", "lieferung", "a domicilio", "consegna", "bezorging"]],
    },
    ConstraintDefinition {
        key: "takeaway",
        facet: "takeaway",
        detail: Some("takeaway"),
        values: &["yes", "only"],
        phrases: &[&["with takeaway", "for takeaway", "takeaway available", "takeout", "take-out", "to go", "pour emporter", "à emporter", "zum mitnehmen", "para llevar"]],
    },
    ConstraintDefinition {
        key: "driveThrough",
        facet: "drive_through",
        detail: Some("drive_through"),
        values: &["yes"],
        phrases: &[&["drive-through", "drive through", "drive-thru", "drive thru"], &["service au volant"]],
    },
    ConstraintDefinition {
        key: "outdoorSeating",
        facet: "outdoor_seating",
        detail: Some("outdoor_seating"),
        values: &["yes"],
        phrases: &[&["with outdoor seating", "outdoor seating", "with patio", "on the patio", "with terrace", "avec terrasse", "en terrasse", "mit terrasse", "con terraza"]],
    },
    ConstraintDefinition {
        key: "internet",
        facet: "internet_access",
        detail: Some("internet_access"),
        values: &["yes", "wlan", "terminal", "wired"],
        phrases: &[&["with wi-fi", "with wifi", "with internet", "free wi-fi", "free wifi", "wi-fi", "wifi", "wlan"]],
    },
    ConstraintDefinition {
        key: "reservation",
        facet: "reservation",
        detail: Some("reservation"),
        values: &["yes", "required", "recommended"],
        phrases: &[&[
            "takes reservations",
            "takes reservation",
            "take reservations",
            "take reservation",
            "accepts reservations",
            "accepts reservation",
            "accept reservations",
            "accept reservation",
            "avec réservations",
            "avec réservation",
            "avec reservations",
            "avec reservation",
            "sur réservation",
            "sur reservation",
            "mit reservierung",
            "con reserva",
        ]],
    },
    ConstraintDefinition {
        key: "free",
        facet: "fee",
        detail: Some("fee"),
        values: &["no"],
        phrases: &[&["free admission", "free entry", "free of charge", "no fee", "no charge", "entree gratuite", "entrée gratuite", "kostenlos", "entrada gratis"]],
    },
    ConstraintDefinition {
        key: "vegetarian",
        facet: "diet_vegetarian",
        detail: Some("diet_vegetarian"),
        values: &["yes", "only"],
        phrases: &[&["vegetarian", "végétarien", "vegetarien", "vegetarisch", "vegetariano"]],
    },
    ConstraintDefinition {
        key: "vegan",
        facet: "diet_vegan",
        detail: Some("diet_vegan"),
        values: &["yes", "only"],
        phrases: &[&["vegan", "végan", "végane", "vegane", "vegano"]],
    },
    ConstraintDefinition {
        key: "halal",
        facet: "diet_halal",
        detail: Some("diet_halal"),
        values: &["yes", "only"],
        phrases: &[&["halal"]],
    },
    ConstraintDefinition {
        key: "kosher",
        facet: "diet_kosher",
        detail: Some("diet_kosher"),
        values: &["yes", "only"],
        phrases: &[&["kosher", "casher", "kasher"]],
    },
    ConstraintDefinition {
        key: "glutenFree",
        facet: "diet_gluten_free",
        detail: Some("diet_gluten_free"),
        values: &["yes", "only"],
        phrases: &[&["gluten-free", "gluten free", "sans gluten", "glutenfrei", "sin gluten"]],
    },
];

const OPEN_PHRASES: &[&[&str]] = &[
    &["open now"],
    &["currently open"],
    &["ouverte maintenant", "ouverts maintenant", "ouvertes maintenant", "ouvert maintenant"],
    &["jetzt geöffnet", "jetzt geoffnet", "abierto ahora", "aperto ora", "aberto agora", "nu open", "営業中", "营业中", "مفتوح الآن"],
];

/// `OSM_CONSTRAINT_DEFINITIONS[key]`.
pub fn constraint_definition(key: &str) -> Option<&'static ConstraintDefinition> {
    OSM_CONSTRAINT_DEFINITIONS.iter().find(|definition| definition.key == key)
}

/// The key of the open-now constraint (no definition; verified against
/// `opening_hours`).
pub const OPEN_NOW: &str = "openNow";

fn static_key(key: &str) -> Option<&'static str> {
    if key == OPEN_NOW {
        return Some(OPEN_NOW);
    }
    constraint_definition(key).map(|definition| definition.key)
}

/// A constraints object (`{ wheelchair: true, openNow: true, … }`) with JS
/// object key order: explicit keys first, then phrases in definition order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OsmConstraints {
    entries: Vec<(&'static str, bool)>,
}

impl OsmConstraints {
    pub fn new() -> Self {
        Self::default()
    }

    /// `constraints[key]` (`None` when absent).
    pub fn get(&self, key: &str) -> Option<bool> {
        self.entries.iter().find(|(name, _)| *name == key).map(|(_, value)| *value)
    }

    /// `constraints[key] = value`; unknown keys are ignored (the JS never
    /// creates them).
    pub fn set(&mut self, key: &str, value: bool) {
        let Some(key) = static_key(key) else { return };
        match self.entries.iter_mut().find(|(name, _)| *name == key) {
            Some(slot) => slot.1 = value,
            None => self.entries.push((key, value)),
        }
    }

    /// `Object.keys(constraints).length`.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// `Boolean(constraints.openNow)`.
    pub fn open_now(&self) -> bool {
        self.get(OPEN_NOW) == Some(true)
    }

    /// `Object.entries(constraints)`.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, bool)> + '_ {
        self.entries.iter().copied()
    }

    pub fn to_json(&self) -> Value {
        Value::Object(self.entries.iter().map(|(key, value)| (key.to_string(), Value::Bool(*value))).collect())
    }

    /// Known keys of a JSON constraints object, `Boolean(value)` each, in
    /// object order (unknown keys are skipped by every consumer anyway).
    pub fn from_json(value: &Value) -> Self {
        let mut out = Self::new();
        if let Some(map) = value.as_object() {
            for (key, item) in map {
                out.set(key, crate::util::json::truthy(item));
            }
        }
        out
    }
}

/// `parseOsmConstraints` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedConstraints {
    pub query: String,
    pub constraints: OsmConstraints,
}

impl ParsedConstraints {
    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("query".into(), Value::String(self.query.clone()));
        out.insert("constraints".into(), self.constraints.to_json());
        Value::Object(out)
    }
}

fn normalize_explicit(value: &Value) -> OsmConstraints {
    let mut out = OsmConstraints::new();
    let Some(map) = value.as_object() else { return out };
    for definition in OSM_CONSTRAINT_DEFINITIONS {
        if let Some(item) = map.get(definition.key).filter(|item| !item.is_null()) {
            out.set(definition.key, crate::util::json::truthy(item));
        }
    }
    if let Some(item) = map.get(OPEN_NOW).filter(|item| !item.is_null()) {
        out.set(OPEN_NOW, crate::util::json::truthy(item));
    }
    out
}

// Single-pass token-trie matcher built once over all constraint phrases.
#[derive(Default)]
struct PhraseTrie {
    children: HashMap<String, PhraseTrie>,
    key: Option<&'static str>,
}

fn tokenize_with_spans(text: &str) -> Vec<(usize, usize, String)> {
    let mut tokens = Vec::new();
    let mut start: Option<usize> = None;
    for (idx, c) in text.char_indices() {
        let is_tok = c.is_alphanumeric() || c == '\'' || c == '\u{3099}' || c == '\u{309a}';
        if is_tok {
            if start.is_none() {
                start = Some(idx);
            }
        } else if let Some(s) = start.take() {
            tokens.push((s, idx, text[s..idx].to_lowercase()));
        }
    }
    if let Some(s) = start {
        tokens.push((s, text.len(), text[s..].to_lowercase()));
    }
    tokens
}

fn phrase_trie() -> &'static PhraseTrie {
    static TRIE: OnceLock<PhraseTrie> = OnceLock::new();
    TRIE.get_or_init(|| {
        let mut root = PhraseTrie::default();
        let mut insert = |phrase: &str, key: &'static str| {
            let toks = tokenize_with_spans(phrase);
            if toks.is_empty() {
                return;
            }
            let mut node = &mut root;
            for (_, _, tok) in toks {
                node = node.children.entry(tok).or_default();
            }
            node.key.get_or_insert(key);
        };
        for definition in OSM_CONSTRAINT_DEFINITIONS {
            for group in definition.phrases {
                for phrase in *group {
                    insert(phrase, definition.key);
                }
            }
        }
        for group in OPEN_PHRASES {
            for phrase in *group {
                insert(phrase, OPEN_NOW);
            }
        }
        root
    })
}

/// `text.replace(/\s+/gu, " ")`.
fn collapse_spaces(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_space = false;
    for c in text.chars() {
        if is_js_space(c) {
            if !in_space {
                out.push(' ');
            }
            in_space = true;
        } else {
            out.push(c);
            in_space = false;
        }
    }
    out
}

/// `with|and` at byte `at` (case-insensitive), returning the end.
fn connector_at(text: &str, at: usize) -> Option<usize> {
    match_iu(text, at, "with").or_else(|| match_iu(text, at, "and"))
}

fn space_run(text: &str, at: usize) -> usize {
    text[at..].chars().take_while(|c| is_js_space(*c)).map(char::len_utf8).sum()
}

/// `text.replace(/^\s*(?:with|and)\s+|\s+(?:with|and)\s*$/giu, "")`.
fn strip_edge_connectors(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    let mut at = 0;
    while at <= text.len() {
        let mut hit = None;
        if at == 0 {
            let lead = space_run(text, 0);
            if let Some(end) = connector_at(text, lead) {
                let trail = space_run(text, end);
                if trail > 0 {
                    hit = Some(end + trail);
                }
            }
        }
        if hit.is_none() {
            let lead = space_run(text, at);
            if lead > 0 {
                if let Some(end) = connector_at(text, at + lead) {
                    let trail = space_run(text, end);
                    if end + trail == text.len() {
                        hit = Some(text.len());
                    }
                }
            }
        }
        match hit {
            Some(end) => {
                out.push_str(&text[last..at]);
                last = end;
                if end == at {
                    // Empty matches are impossible here, but never loop.
                    at += 1;
                } else {
                    at = end;
                }
            }
            None => {
                if at == text.len() {
                    break;
                }
                at += text[at..].chars().next().map(char::len_utf8).unwrap_or(1);
            }
        }
    }
    out.push_str(&text[last.min(text.len())..]);
    out
}

/// Single-pass longest-match token trie parser: strips matched constraint
/// phrases from `query` and merges them over explicit flags.
pub fn parse_osm_constraints(query: &str, explicit: &Value) -> ParsedConstraints {
    let mut constraints = normalize_explicit(explicit);
    let tokens = tokenize_with_spans(query);
    if tokens.is_empty() {
        return ParsedConstraints { query: js_trim(query).to_string(), constraints };
    }
    let trie = phrase_trie();
    let mut removals: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        let mut node = trie;
        let mut best: Option<(usize, &'static str)> = None;
        let mut j = i;
        while j < tokens.len() {
            let Some(next) = node.children.get(&tokens[j].2) else {
                break;
            };
            node = next;
            j += 1;
            if let Some(key) = node.key {
                best = Some((j, key));
            }
        }
        if let Some((end_tok, key)) = best {
            constraints.set(key, true);
            removals.push((tokens[i].0, tokens[end_tok - 1].1));
            i = end_tok;
        } else {
            i += 1;
        }
    }
    if removals.is_empty() {
        let collapsed = collapse_spaces(query);
        let stripped = strip_edge_connectors(&collapsed);
        return ParsedConstraints { query: js_trim(&stripped).to_string(), constraints };
    }
    let mut text = String::with_capacity(query.len());
    let mut cursor = 0usize;
    for (s, e) in removals {
        text.push_str(&query[cursor..s]);
        text.push(' ');
        cursor = e;
    }
    text.push_str(&query[cursor..]);
    let collapsed = collapse_spaces(&text);
    let stripped = strip_edge_connectors(&collapsed);
    ParsedConstraints { query: js_trim(&stripped).to_string(), constraints }
}

/// `compileOsmConstraintFilters(constraints, availableFacets)`: facet name →
/// accepted values, for enabled constraints whose facet the index has.
pub fn compile_osm_constraint_filters(constraints: &OsmConstraints, available_facets: &HashSet<String>) -> Map<String, Value> {
    let mut facets = Map::new();
    for (key, enabled) in constraints.iter() {
        let Some(definition) = constraint_definition(key) else { continue };
        if !enabled || !available_facets.contains(definition.facet) {
            continue;
        }
        facets.insert(
            definition.facet.to_string(),
            Value::Array(definition.values.iter().map(|value| Value::String(value.to_string())).collect()),
        );
    }
    facets
}

/// `evaluateOsmConstraints` options.
#[derive(Clone, Default)]
pub struct ConstraintOptions {
    pub at: Value,
    pub time_zone: Value,
    /// Only `true` counts (`=== true`).
    pub include_unknown_open_now: Value,
    /// Passed as `requireComplete` (only `false` disables it).
    pub require_complete_opening_hours: Value,
    /// Pins `Date.now()` for `at: null`.
    pub now_ms: Option<f64>,
    /// Overrides the host default time zone.
    pub default_time_zone: Option<String>,
    pub zone_resolver: Option<ZoneResolver>,
}

impl ConstraintOptions {
    /// `constraintOptions(rawParams)` from `query.js`: `at ?? now`,
    /// `timeZone`, `includeUnknownOpenNow`, `requireCompleteOpeningHours`.
    pub fn from_params(raw: &Value) -> Self {
        let field = |key: &str| raw.get(key).cloned().unwrap_or(Value::Null);
        let at = match raw.get("at") {
            Some(value) if !value.is_null() => value.clone(),
            _ => field("now"),
        };
        ConstraintOptions {
            at,
            time_zone: field("timeZone"),
            include_unknown_open_now: field("includeUnknownOpenNow"),
            require_complete_opening_hours: field("requireCompleteOpeningHours"),
            ..Default::default()
        }
    }
}

/// `evaluateOsmConstraints` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConstraintEvaluation {
    pub matches: bool,
    /// Per-constraint verdicts in constraint order (`openNow` last).
    pub checks: Vec<(&'static str, bool)>,
    pub opening_hours: Option<OpeningHoursEvaluation>,
}

impl ConstraintEvaluation {
    pub fn checks_json(&self) -> Value {
        Value::Object(self.checks.iter().map(|(key, value)| (key.to_string(), Value::Bool(*value))).collect())
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("matches".into(), Value::Bool(self.matches));
        out.insert("checks".into(), self.checks_json());
        if let Some(hours) = &self.opening_hours {
            out.insert("openingHours".into(), hours.to_json());
        }
        Value::Object(out)
    }
}

/// `normalizedDetailValues(value)`.
fn detail_values(value: Option<&Value>) -> HashSet<String> {
    js_string_or_empty(value)
        .to_lowercase()
        .split(';')
        .map(|item| js_trim(item).to_string())
        .filter(|item| !item.is_empty())
        .collect()
}

/// `evaluateOsmConstraints(result, constraints, options)`. Errs only when
/// open-now must be checked and `options.at` is not a valid date.
pub fn evaluate_osm_constraints(
    result: &Value,
    constraints: &OsmConstraints,
    options: &ConstraintOptions,
) -> Result<ConstraintEvaluation> {
    let details = prop(Some(result), "details").filter(|value| crate::util::json::truthy(value));
    let mut checks = Vec::new();
    for (key, enabled) in constraints.iter() {
        if !enabled || key == OPEN_NOW {
            continue;
        }
        let Some(definition) = constraint_definition(key) else { continue };
        let values = detail_values(prop(details, definition.detail_field()));
        let ok = definition.values.iter().any(|value| values.contains(*value));
        match checks.iter_mut().find(|(name, _)| *name == key) {
            Some(slot) => *slot = (key, ok),
            None => checks.push((key, ok)),
        }
    }
    let mut opening_hours = None;
    if constraints.open_now() {
        let lon = prop(Some(result), "lon").and_then(Value::as_f64).filter(|v| v.is_finite());
        let hours = evaluate_opening_hours(
            prop(details, "opening_hours").unwrap_or(&Value::Null),
            &OpeningHoursOptions {
                at: options.at.clone(),
                time_zone: options.time_zone.clone(),
                require_complete: options.require_complete_opening_hours.clone(),
                now_ms: options.now_ms,
                default_time_zone: options.default_time_zone.clone(),
                zone_resolver: options.zone_resolver.clone(),
                lon,
            },
        )?;
        let open = hours.is_open == Some(true)
            || (hours.is_open.is_none() && options.include_unknown_open_now == Value::Bool(true));
        checks.push((OPEN_NOW, open));
        opening_hours = Some(hours);
    }
    Ok(ConstraintEvaluation { matches: checks.iter().all(|(_, ok)| *ok), checks, opening_hours })
}

/// `annotateConstraintResult(result, evaluation)`: `{...result,
/// constraintMatches, [openNow, openingHoursState, openingHoursEvaluation]}`.
pub fn annotate_constraint_result(result: &Value, evaluation: Option<&ConstraintEvaluation>) -> Value {
    let Some(evaluation) = evaluation else { return result.clone() };
    let mut out = Map::new();
    js::spread_into(&mut out, Some(result));
    out.insert("constraintMatches".into(), evaluation.checks_json());
    if let Some(hours) = &evaluation.opening_hours {
        out.insert("openNow".into(), hours.is_open.map(Value::Bool).unwrap_or(Value::Null));
        out.insert("openingHoursState".into(), Value::String(hours.state.into()));
        out.insert("openingHoursEvaluation".into(), hours.to_json());
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn french_booking_queries_use_the_reservation_facet() {
        for query in ["restaurant avec réservation", "restaurant sur reservation", "restaurant avec réservations"] {
            let parsed = parse_osm_constraints(query, &Value::Null);
            assert_eq!(parsed.query, "restaurant");
            assert_eq!(parsed.constraints.to_json(), json!({"reservation":true}));
        }
    }

    #[test]
    fn parses_like_the_js_test() {
        let parsed = parse_osm_constraints("wheelchair-accessible pharmacy open now with contactless", &Value::Null);
        assert_eq!(parsed.query, "pharmacy");
        assert_eq!(parsed.constraints.to_json(), json!({ "wheelchair": true, "contactless": true, "openNow": true }));
        let available: HashSet<String> = ["wheelchair", "payment_contactless"].iter().map(|s| s.to_string()).collect();
        assert_eq!(
            Value::Object(compile_osm_constraint_filters(&parsed.constraints, &available)),
            json!({ "wheelchair": ["yes", "designated"], "payment_contactless": ["yes"] })
        );
        assert_eq!(strip_edge_connectors("with and"), "and");
        assert_eq!(strip_edge_connectors("coffee with"), "coffee");
    }

    #[test]
    fn ambiguous_words_do_not_mangle_place_names() {
        for name in ["Free Range", "Duty Free", "Tap Room", "Internet Cafe"] {
            let parsed = parse_osm_constraints(name, &Value::Null);
            assert_eq!(parsed.query, name, "query mangled for {name}");
            assert!(parsed.constraints.is_empty(), "unexpected constraints for {name}: {}", parsed.constraints.to_json());
        }
    }
}
