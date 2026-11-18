//! Deterministic decomposition of the fields KIP 1.x actually recorded.
//! The original row is also kept in LegacyRecord; defaults below describe an
//! unknown/pending item, never a new observation, lease or learning verdict.
use super::stage::LegacyRow;

/// Published v1 Properties stores attributes/metadata as a/m. Also read the
/// verbose form used by older exports and operator-built recovery fixtures.
pub(super) fn metadata(properties: &Json) -> &Json {
    properties.get("m").unwrap_or(&properties["metadata"])
}
use anda_kip::{Json, KipError, Map};
use serde_json::json;

pub(super) fn attributes(
    row: &LegacyRow,
    symbol: &str,
    env: &crate::schema::SchemaEnvironment,
) -> Result<Json, KipError> {
    let mut attrs = row.doc["attributes"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    attrs
        .entry("legacy")
        .or_insert_with(|| json!({"id":row.legacy_id,"metadata":row.doc["metadata"]}));
    if !symbol.starts_with("kip://profiles/cognitive-memory@") {
        return Ok(Json::Object(attrs));
    }
    let kind = row.doc["type"].as_str().unwrap_or("");
    if ["Event", "Insight", "Commitment", "SleepTask"].contains(&kind) {
        let summary = ["summary", "description", "reason"]
            .iter()
            .find_map(|k| attrs.get(*k).and_then(Json::as_str))
            .unwrap_or_else(|| row.doc["name"].as_str().unwrap_or(""))
            .to_string();
        attrs.insert("summary".into(), json!(summary));
    }
    match kind {
        "Event" => {
            alias(&mut attrs, "start_time", "started_at");
            alias(&mut attrs, "end_time", "ended_at");
            if attrs.get("outcome_status").is_some_and(|v| {
                !["success", "partial", "failure", "aborted", "unknown"]
                    .contains(&v.as_str().unwrap_or(""))
            }) {
                attrs.remove("outcome_status");
            }
        }
        "Commitment" => {
            alias(&mut attrs, "fulfilled_at", "completed_at");
            let status = attrs
                .get("status")
                .and_then(Json::as_str)
                .unwrap_or("pending");
            let status = match status {
                "completed" => "fulfilled",
                "pending" | "fulfilled" | "cancelled" | "expired" | "blocked" => status,
                _ => "blocked",
            };
            attrs.insert("status".into(), json!(status));
        }
        "SleepTask" => {
            let class = match attrs.get("requested_action").and_then(Json::as_str) {
                Some("consolidate_to_semantic") => "consolidate",
                Some("resolve_contradiction") => "review_conflict",
                Some("merge_duplicates" | "reclassify") => "resolve_identity",
                Some("archive") => "review_retention",
                _ => "review_derived",
            };
            let known = attrs
                .get("task_class")
                .and_then(Json::as_str)
                .is_some_and(|value| {
                    [
                        "consolidate",
                        "review_conflict",
                        "review_skill",
                        "resolve_identity",
                        "review_retention",
                        "review_derived",
                        "refresh_self_model",
                        "inspect_quarantine",
                    ]
                    .contains(&value)
                });
            if !known {
                attrs.insert("task_class".into(), json!(class));
            }
            let status = attrs
                .get("status")
                .and_then(Json::as_str)
                .unwrap_or("pending");
            // V1 execution states have no authenticated v2 lease, including
            // terminal states. Keep their original status/result in LegacyRecord;
            // the native task remains blocked until explicitly reviewed.
            let status = if ["pending", "cancelled", "blocked"].contains(&status) {
                status
            } else {
                "blocked"
            };
            attrs.insert("status".into(), json!(status));
        }
        _ => {}
    }
    for name in [
        "started_at",
        "ended_at",
        "created_at",
        "due_at",
        "completed_at",
        "not_before",
        "review_after",
        "first_observed_at",
        "last_observed_at",
    ] {
        if let Some(value) = attrs.get(name).cloned() {
            match timestamp(&value) {
                Some(at) => {
                    attrs.insert(name.into(), json!(at));
                }
                None if value.is_null() => {}
                None => {
                    attrs.remove(name);
                }
            }
        }
    }
    for name in ["priority", "strength", "stability"] {
        if attrs
            .get(name)
            .is_some_and(|v| !v.is_null() && v.as_f64().is_none())
        {
            attrs.remove(name);
        }
    }
    // v1 allowed values the current Profile does not accept (for example a
    // textual preference strength). Keep those in LegacyRecord, not in a
    // native typed field with a fabricated numeric meaning.
    let def = env.concept_type_def(&symbol.parse()?)?;
    for (name, field) in &def.attributes.fields {
        if field.required {
            continue;
        }
        let spec = crate::schema::package::AttributeSpec {
            open: true,
            fields: std::collections::BTreeMap::from([(name.clone(), field.clone())]),
            ..Default::default()
        };
        if !crate::schema::validate_attributes(symbol, &spec, &attrs).is_valid() {
            attrs.remove(name);
        }
    }
    if !def.attributes.open {
        attrs.retain(|name, _| def.attributes.fields.contains_key(name));
    }
    crate::schema::validate_attributes(symbol, &def.attributes, &attrs).into_result()?;
    Ok(Json::Object(attrs))
}

fn alias(attrs: &mut Map<String, Json>, old: &str, new: &str) {
    if !attrs.contains_key(new)
        && let Some(value) = attrs.get(old).cloned()
    {
        attrs.insert(new.into(), value);
    }
}

pub(super) fn timestamp(value: &Json) -> Option<String> {
    // Migration is an explicit conversion of legacy data, not a protocol input
    // path. Preserve valid old offsets/whole seconds while emitting §6.5 form.
    use jiff::{civil::DateTime, fmt::strtime::BrokenDownTime, tz::Offset};

    let text = value.as_str()?;
    let (whole, mut offset) = text.split_at_checked(19)?;
    let bytes = whole.as_bytes();
    if !bytes[..4].iter().all(u8::is_ascii_digit) || !matches!(bytes[10], b'T' | b't' | b' ') {
        return None;
    }
    let mut end = whole.len();
    if let Some(fraction) = offset.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        // Old RFC 3339 timestamps can have arbitrary fractional precision.
        end += 1 + digits.min(3);
        offset = &fraction[digits..];
    }
    let offset = match offset.as_bytes() {
        [b'Z' | b'z'] => Offset::UTC,
        [b'+' | b'-', _, _, b':', _, _] if &offset.as_bytes()[1..3] <= b"23".as_slice() => {
            BrokenDownTime::parse("%:z", offset).ok()?.offset()?
        }
        _ => return None,
    };

    let local: DateTime = text[..end].parse().ok()?;
    let utc = local.checked_sub(offset.duration_since(Offset::UTC)).ok()?;
    (utc.year() >= 0).then(|| crate::time::format(utc))
}

pub(super) fn retention(metadata: &Json) -> Json {
    let mut retention = Map::new();
    if metadata["pinned"] == true {
        retention.insert("retention_class".into(), json!("pinned"));
    } else if let Some(class) = metadata["retention_class"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        retention.insert("retention_class".into(), json!(class));
    }
    if let Some(at) = timestamp(&metadata["expires_at"]) {
        retention.insert("expires_at".into(), json!(at));
    }
    if retention.is_empty() {
        Json::Null
    } else {
        Json::Object(retention)
    }
}

/// The 1.x Concept types whose records were meant to last.
///
/// 1.x `expires_at` was a cleanup *signal* for episodic records (1.x §2.10),
/// never a deadline its engine enforced, and it leaked: a statement-level
/// `WITH METADATA` default shallow-merged onto every element the statement
/// touched, which 1.x's own syntax guide warns "silently stamping an episodic
/// TTL onto matched durable nodes (e.g., a Person)". On these types the stamp
/// is that artifact rather than anyone's decision, and 2.0 enforces what 1.x
/// only signalled: carried over, it archived a Brain's own `$self`, its owner
/// and the Domains its knowledge is filed under. The list is the one 1.x's
/// formation guidance names as never carrying a TTL.
const DURABLE_TYPES: &[&str] = &[
    "$ConceptType",
    "$PropositionType",
    "Domain",
    "Person",
    "Preference",
    "Insight",
];

pub(super) fn durable(type_name: &str) -> bool {
    DURABLE_TYPES.contains(&type_name)
}

/// A record's 1.x metadata as the lifecycle mapping reads it: a durable one
/// without its stamped `expires_at`. Pinning, class, status and validity still
/// apply, and the original stays verbatim in `LegacyRecord`.
pub(super) fn lifecycle(metadata: &Json, durable: bool) -> std::borrow::Cow<'_, Json> {
    match metadata.as_object() {
        Some(members) if durable && members.contains_key("expires_at") => {
            let mut members = members.clone();
            members.remove("expires_at");
            std::borrow::Cow::Owned(Json::Object(members))
        }
        _ => std::borrow::Cow::Borrowed(metadata),
    }
}

pub(super) fn mnemonic(metadata: &Json) -> Option<Json> {
    let mut state = Map::new();
    for field in ["memory_strength", "salience", "utility"] {
        if let Some(value) = metadata[field].as_f64().filter(|v| (0.0..=1.0).contains(v)) {
            state.insert(field.into(), json!(value));
        }
    }
    if state.is_empty() {
        return None;
    }
    if let Some(at) = timestamp(&metadata["last_metabolized_at"]) {
        state.insert("last_metabolized_at".into(), json!(at));
    }
    Some(Json::Object(state))
}

pub(super) fn valid_time(metadata: &Json) -> Json {
    let mut time = Map::new();
    for (old, new) in [("valid_from", "from"), ("valid_until", "until")] {
        if let Some(at) = timestamp(&metadata[old]) {
            time.insert(new.into(), json!(at));
        }
    }
    if let (Some(from), Some(until)) = (time.get("from"), time.get("until"))
        && from.as_str() >= until.as_str()
    {
        return json!({});
    }
    Json::Object(time)
}

/// Unknown lifecycle/time annotations remain auditable, but cannot silently
/// become a current positive belief. Native valid_time keeps valid windows.
pub(super) fn archive(metadata: &Json, now: &str) -> bool {
    let status = metadata["status"].as_str().unwrap_or("");
    metadata["superseded"] == true
        || !["", "active", "reviewed"].contains(&status)
        || timestamp(&metadata["expires_at"]).is_some_and(|at| at.as_str() <= now)
        || ["valid_from", "valid_until", "expires_at"]
            .iter()
            .any(|key| {
                metadata
                    .get(*key)
                    .is_some_and(|v| !v.is_null() && timestamp(v).is_none())
            })
        || {
            let from = timestamp(&metadata["valid_from"]);
            let until = timestamp(&metadata["valid_until"]);
            matches!((from,until), (Some(a),Some(b)) if a>=b)
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_timestamps_convert_to_canonical_utc() {
        for (input, expected) in [
            ("2026-01-01T01:00:00+02:00", "2025-12-31T23:00:00.000Z"),
            (
                "0000-01-01T01:00:00.123456789123+01:00",
                "0000-01-01T00:00:00.123Z",
            ),
            ("9999-12-31T22:59:59.999-01:00", "9999-12-31T23:59:59.999Z"),
        ] {
            assert_eq!(
                timestamp(&Json::from(input)).as_deref(),
                Some(expected),
                "{input}"
            );
        }
        for invalid in [
            "2026-01-01T12:07Z",
            "2026-01-01T12:07:00Z[UTC]",
            "2026-01-01T12:07:00+25:00",
            "0000-01-01T00:00:00+00:01",
            "9999-12-31T23:59:59-00:01",
        ] {
            assert!(timestamp(&Json::from(invalid)).is_none(), "{invalid}");
        }
    }
}
