//! # Projection policy
//!
//! Belief is projected *under a policy*, and the policy identity travels with
//! the answer (Spec §54): "accepted" with no policy attached is not an
//! auditable statement, because the next reader cannot tell what "accepted"
//! required.
//!
//! ## What this policy deliberately does not do
//!
//! **It does not weight by mode.** A mode says how a claim was arrived at, and
//! it does not automatically grant trust (§26). Making `observed` outrank
//! `stated` here would be a trust model smuggled in as a constant — and one no
//! deployment agreed to. Modes gate *eligibility* instead: a hypothetical is
//! excluded from a factual projection because it was never offered as a fact.
//!
//! **It does not count.** Three Assertions by one actor are one voice, not
//! three (§93, §94). Aggregation runs over corroboration groups, and the policy
//! only decides where the boundaries between groups are.

use anda_kip::{AssertionMode, Json, KipError, Map};

/// The baseline policy's identity.
pub const BASELINE_ID: &str = "kip:policy:baseline";
/// The baseline policy's version. Any change to the constants below is a new
/// version, because it changes what a past "accepted" would have meant.
///
/// 3: an unstated confidence is weighed by its stance alone (§13.6 — missing
/// confidence is not 0.5), and world time follows temporal succession and
/// time bounds (§25.4, §25.5).
///
/// 4: `imported` is no longer eligible by default; `include_imported: true`
/// admits it (§49).
pub const BASELINE_VERSION: u64 = 4;
/// The structural projection baseline (§21.10): no weights, no precedence.
pub const STRUCTURAL_ID: &str = "kip:policy:structural";
/// Its version. 2: `imported` needs `include_imported` (§49).
pub const STRUCTURAL_VERSION: u64 = 2;
/// The standard memory policy (§21.13, `profiles/policy-memory-default.json`).
pub const MEMORY_DEFAULT_ID: &str = "kip:memory-default";
/// Its version, as the artifact states it.
pub const MEMORY_DEFAULT_VERSION: u64 = 1;

/// The knobs a projection runs under.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Policy {
    /// The policy's name, reported with every answer.
    pub id: String,
    pub explicit_selection: bool,
    #[serde(default)]
    pub trust_weights: std::collections::BTreeMap<String, f64>,
    #[serde(default = "default_trust_weight")]
    pub default_trust_weight: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contextual_trust_rules: Vec<crate::trust::ContextualTrustRule>,
    #[serde(default)]
    pub trust_version: String,
    pub context_refs: Vec<String>,
    pub purpose: String,
    pub risk: String,
    /// The policy's version.
    pub version: u64,
    /// The modes eligible for this projection.
    pub modes: Vec<AssertionMode>,
    /// The modes the query's own `include_*` options admitted beside them
    /// (§49), reported as `basis.include`. They widen one read and leave the
    /// policy's identity alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include: Vec<AssertionMode>,
    /// The score at or above which one side is sufficient on its own.
    pub accept: f64,
    /// The score at or above which a side is *material* — enough to contest,
    /// not enough to decide.
    pub material: f64,
    /// The weight given to an Assertion whose actor stated no confidence.
    ///
    /// Not zero and not one: silence about confidence is neither a denial nor
    /// a certainty, and treating it as either would put a number in an actor's
    /// mouth (§5).
    pub unstated_confidence: f64,
    /// Whether a functional predicate's competing values oppose one another.
    pub expand_conflicts: bool,
    /// Structural classification (§21.10): every eligible root group counts
    /// once, and no confidence or trust weight enters the arithmetic.
    #[serde(default)]
    pub structural: bool,
    /// The `kip:memory-default` precedence rules resolve slot conflicts
    /// (§21.13): context specificity, first-person testimony, recency.
    #[serde(default)]
    pub precedence: bool,
    /// How much of the Epistemic Ledger the answer carries (§49.1).
    pub explanation: Explanation,
}

/// How much explanation a projection returns (Spec §49.1).
///
/// A caller that asked for `none` and got the full ledger has been handed the
/// Assertion ids, the actors and the exclusion reasons it declined — which
/// §49.2 treats as a disclosure decision rather than a formatting one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Explanation {
    /// The status and scores only.
    None,
    /// The scores, the group counts and the warnings; no Assertion ids.
    Summary,
    /// The whole Epistemic Ledger (§27.4).
    Ledger,
}

impl Explanation {
    fn parse(value: &Json) -> Result<Self, KipError> {
        match value.as_str() {
            Some("none") => Ok(Explanation::None),
            Some("summary") => Ok(Explanation::Summary),
            Some("ledger") => Ok(Explanation::Ledger),
            _ => Err(KipError::constraint_violation(format!(
                "`explanation` is one of \"none\" | \"summary\" | \"ledger\" (§49.1), got {value}"
            ))),
        }
    }
}

impl Default for Policy {
    fn default() -> Self {
        Self::baseline()
    }
}

impl Policy {
    /// The policy a projection uses when the query names none.
    ///
    /// Ordinary factual recall: what somebody observed, said or inferred.
    /// `hypothetical` is entertained without commitment and `predicted` is
    /// about the future, so neither is an answer to "what is the case" (§38,
    /// §39); `imported` is another Brain's claim nobody here has reviewed, so
    /// it becomes local belief only when the read asks for it (§49).
    pub fn baseline() -> Self {
        Self {
            id: BASELINE_ID.to_string(),
            explicit_selection: false,
            trust_weights: Default::default(),
            default_trust_weight: 1.0,
            contextual_trust_rules: Vec::new(),
            trust_version: String::new(),
            context_refs: Vec::new(),
            purpose: String::new(),
            risk: String::new(),
            version: BASELINE_VERSION,
            modes: vec![
                AssertionMode::Observed,
                AssertionMode::Stated,
                AssertionMode::Inferred,
            ],
            include: Vec::new(),
            accept: 0.7,
            material: 0.3,
            unstated_confidence: 1.0,
            expand_conflicts: true,
            structural: false,
            precedence: false,
            explanation: Explanation::Ledger,
        }
    }

    /// The structural projection baseline (§21.10): Assertion lifecycle,
    /// world time, visibility, mode, stance and root independence, and
    /// nothing weighed — every eligible root group counts once, no score is
    /// output, and a slot conflict stands. The floor every other policy here
    /// builds on, runnable by name so a caller can ask for it.
    pub fn structural() -> Self {
        Self {
            id: STRUCTURAL_ID.to_string(),
            version: STRUCTURAL_VERSION,
            structural: true,
            ..Self::baseline()
        }
    }

    /// `kip:memory-default` (§21.13): the structural baseline plus three
    /// ordered precedence rules. Deterministic and unweighted, so two engines
    /// given the same visible state answer the same.
    pub fn memory_default() -> Self {
        Self {
            id: MEMORY_DEFAULT_ID.to_string(),
            version: MEMORY_DEFAULT_VERSION,
            structural: true,
            precedence: true,
            ..Self::baseline()
        }
    }

    /// The forecast policy: predictions instead of observations.
    ///
    /// A separate policy rather than a flag, because "what is the case" and
    /// "what is expected" are different questions and an answer must say which
    /// one it answered.
    pub fn forecast() -> Self {
        Self {
            id: "kip:policy:forecast".to_string(),
            modes: vec![AssertionMode::Predicted, AssertionMode::Inferred],
            ..Self::baseline()
        }
    }

    /// Reads a `WITH EPISTEMIC { ... }` block.
    ///
    /// Overriding a threshold produces a policy that is no longer the baseline,
    /// so the identity changes with it: an answer that reported
    /// `kip:policy:baseline` while running on different numbers would be a
    /// false audit trail.
    pub fn from_settings(settings: &Map<String, Json>) -> Result<Self, KipError> {
        let mut policy = match settings.get("policy") {
            None | Some(Json::Null) => Policy::baseline(),
            Some(Json::String(name)) => match name.as_str() {
                BASELINE_ID | "baseline" => Policy::baseline(),
                "forecast" | "kip:policy:forecast" => Policy::forecast(),
                MEMORY_DEFAULT_ID | "memory-default" => Policy::memory_default(),
                STRUCTURAL_ID | "structural" => Policy::structural(),
                other => {
                    return Err(KipError::new(
                        anda_kip::KipErrorCode::ProjectionPolicyUnavailable,
                        format!(
                            "this Nexus knows the epistemic policies \"baseline\", \
                             \"forecast\", \"structural\" and \"kip:memory-default\"; it has \
                             no {other:?}"
                        ),
                    ));
                }
            },
            Some(other) => {
                return Err(KipError::type_mismatch(format!(
                    "`policy` names a policy, got {other}"
                )));
            }
        };

        policy.explicit_selection = settings.get("policy").is_some_and(Json::is_string);
        let mut overridden = false;
        if let Some(value) = threshold(settings, "accept")? {
            policy.accept = value;
            overridden = true;
        }
        if let Some(value) = threshold(settings, "material")? {
            policy.material = value;
            overridden = true;
        }
        if let Some(modes) = settings.get("modes") {
            policy.modes = parse_modes(modes)?;
            overridden = true;
        }
        // §49's own vocabulary. These name eligibility, not weighting: a
        // hypothetical admitted here is still a hypothetical. The policy keeps
        // its name, and `basis.include` says what the read turned on; `false`
        // is the default, so writing it changes nothing.
        for (option, mode) in INCLUDE_OPTIONS {
            if flag(settings, option)? == Some(true) {
                policy.include.push(*mode);
            }
        }
        if let Some(include) = flag(settings, "include_historical")? {
            // Retracted and superseded Assertions are history, and history is
            // not what this Brain currently holds (§14). Admitting them into a
            // projection would let a withdrawn claim decide a present belief,
            // which is the one thing retraction is for.
            if include {
                return Err(KipError::unsupported_capability(
                    "`include_historical` would let retracted and superseded Assertions decide a \
                     present belief; read the history with FIND ... AS OF, which answers at a \
                     coordinate where those claims still stood",
                ));
            }
        }
        if let Some(level) = settings.get("explanation") {
            policy.explanation = Explanation::parse(level)?;
            overridden = true;
        }
        if let Some(value) = settings.get("context_refs") {
            policy.context_refs =
                serde_json::from_value::<Vec<String>>(value.clone()).map_err(|_| {
                    KipError::type_mismatch("context_refs must be exact reference strings")
                })?;
            if policy.context_refs.iter().any(|s| s.is_empty()) {
                return Err(KipError::type_mismatch(
                    "context_refs must not contain empty references",
                ));
            }
            policy.context_refs.sort();
            policy.context_refs.dedup();
        }
        for (name, target) in [("purpose", &mut policy.purpose), ("risk", &mut policy.risk)] {
            if let Some(value) = settings.get(name) {
                *target = value
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| {
                        KipError::type_mismatch(format!("{name} must be a nonempty string"))
                    })?
                    .to_string();
            }
        }
        // `purpose` and `risk` are the caller's own non-authoritative context
        // (§71): they reach Governance through the request envelope, where a
        // session-bound purpose outranks them, and they must not quietly
        // reconfigure the arithmetic here.
        for name in settings.keys() {
            if !EPISTEMIC_SETTINGS.contains(&name.as_str()) {
                return Err(KipError::schema_field_not_found(format!(
                    "`WITH EPISTEMIC` has no setting named `{name}`; it takes {}",
                    EPISTEMIC_SETTINGS.join(", ")
                )));
            }
        }
        if policy.material > policy.accept {
            return Err(KipError::invalid_syntax(format!(
                "`material` ({}) must not exceed `accept` ({}); a side cannot be decisive at a \
                 lower score than it is merely material",
                policy.material, policy.accept
            )));
        }
        if overridden {
            policy.id = format!("{}+custom", policy.id);
        }
        Ok(policy)
    }

    /// Whether an Assertion's mode is eligible here.
    pub fn admits(&self, mode: Option<AssertionMode>) -> bool {
        match mode {
            // An Assertion with no recorded mode was never told how it was
            // arrived at. Admitting it would let unclassified claims decide
            // beliefs; the exclusion is reported rather than silent.
            None => false,
            Some(mode) => self.modes.contains(&mode) || self.include.contains(&mode),
        }
    }

    /// The `include_*` options this read turned on, without the prefix and
    /// sorted: `basis.include` (§21.12).
    pub fn include_names(&self) -> Vec<String> {
        INCLUDE_OPTIONS
            .iter()
            .filter(|(_, mode)| self.include.contains(mode))
            .map(|(option, _)| option.trim_start_matches("include_").to_string())
            .collect()
    }

    /// The exclusion reason a rejected mode carries (§26.1).
    pub fn mode_exclusion(&self, mode: Option<AssertionMode>) -> &'static str {
        match mode {
            Some(AssertionMode::Hypothetical) => "hypothetical_not_requested",
            Some(AssertionMode::Predicted) => "prediction_not_requested",
            None => "invalid_schema",
            _ => "policy_excluded",
        }
    }

    /// The policy identity reported alongside an answer.
    pub fn identity(&self) -> anda_kip::PolicyIdentity {
        anda_kip::PolicyIdentity::versioned(
            self.id.clone(),
            anda_kip::PolicyVersion::Integer(self.version),
        )
    }
}

/// The `include_*` options that admit an Assertion mode, in name order.
const INCLUDE_OPTIONS: &[(&str, AssertionMode)] = &[
    ("include_hypothetical", AssertionMode::Hypothetical),
    ("include_imported", AssertionMode::Imported),
    ("include_predicted", AssertionMode::Predicted),
];

/// Every member `WITH EPISTEMIC` accepts.
///
/// Checked exhaustively, because the alternative is what this block used to
/// do: parse `explanation: "none"`, return the whole ledger anyway, and report
/// success. A setting that is accepted and ignored is indistinguishable from
/// one that was honored.
const EPISTEMIC_SETTINGS: &[&str] = &[
    "policy",
    "accept",
    "material",
    "modes",
    "include_hypothetical",
    "include_imported",
    "include_predicted",
    "include_historical",
    "explanation",
    "purpose",
    "risk",
    "context_refs",
];

fn flag(settings: &Map<String, Json>, key: &str) -> Result<Option<bool>, KipError> {
    match settings.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Bool(value)) => Ok(Some(*value)),
        Some(other) => Err(KipError::type_mismatch(format!(
            "`{key}` is a boolean, got {other}"
        ))),
    }
}

fn threshold(settings: &Map<String, Json>, key: &str) -> Result<Option<f64>, KipError> {
    match settings.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Number(n)) => {
            let value = n.as_f64().unwrap_or(f64::NAN);
            if !(0.0..=1.0).contains(&value) {
                return Err(KipError::invalid_syntax(format!(
                    "`{key}` is a score boundary in [0, 1], got {value}"
                )));
            }
            Ok(Some(value))
        }
        Some(other) => Err(KipError::type_mismatch(format!(
            "`{key}` must be a number in [0, 1], got {other}"
        ))),
    }
}

fn parse_modes(value: &Json) -> Result<Vec<AssertionMode>, KipError> {
    let Json::Array(items) = value else {
        return Err(KipError::type_mismatch("`modes` must be an array of modes"));
    };
    items
        .iter()
        .map(|item| {
            serde_json::from_value::<AssertionMode>(item.clone())
                .map_err(|_| KipError::type_mismatch(format!("{item} is not an Assertion mode")))
        })
        .collect()
}

fn default_trust_weight() -> f64 {
    1.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings(value: Json) -> Map<String, Json> {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn the_baseline_excludes_what_was_never_offered_as_fact() {
        // Spec §38, §39: a hypothetical is entertained without commitment and
        // a prediction is about the future. Neither answers "what is the case".
        let policy = Policy::baseline();
        assert!(policy.admits(Some(AssertionMode::Observed)));
        assert!(policy.admits(Some(AssertionMode::Stated)));
        assert!(policy.admits(Some(AssertionMode::Inferred)));
        // Spec §49: another Brain's claim is not this one's belief until a
        // read asks for it.
        assert!(!policy.admits(Some(AssertionMode::Imported)));
        assert!(!policy.admits(Some(AssertionMode::Hypothetical)));
        assert!(!policy.admits(Some(AssertionMode::Predicted)));
        assert_eq!(
            policy.mode_exclusion(Some(AssertionMode::Hypothetical)),
            "hypothetical_not_requested"
        );

        // Forecast asks the other question, and says so by being a different
        // policy rather than a flag on this one.
        assert!(Policy::forecast().admits(Some(AssertionMode::Predicted)));
        assert!(!Policy::forecast().admits(Some(AssertionMode::Observed)));
    }

    #[test]
    fn an_unclassified_assertion_does_not_get_to_decide() {
        assert!(!Policy::baseline().admits(None));
    }

    #[test]
    fn overriding_a_threshold_changes_the_policy_identity() {
        // Reporting `kip:policy:baseline` while running on different numbers
        // would be a false audit trail.
        let custom = Policy::from_settings(&settings(json!({"accept": 0.9}))).unwrap();
        assert_eq!(custom.accept, 0.9);
        assert_ne!(custom.id, BASELINE_ID);
        assert!(custom.id.starts_with(BASELINE_ID));

        let plain = Policy::from_settings(&settings(json!({}))).unwrap();
        assert_eq!(plain.id, BASELINE_ID);
    }

    #[test]
    fn an_incoherent_boundary_is_refused() {
        let err =
            Policy::from_settings(&settings(json!({"accept": 0.2, "material": 0.8}))).unwrap_err();
        assert!(err.message.contains("must not exceed"));
    }

    #[test]
    fn an_unknown_policy_is_named_rather_than_silently_defaulted() {
        // Falling back to the baseline would answer a question nobody asked
        // and report a policy the caller did not choose.
        let err = Policy::from_settings(&settings(json!({"policy": "strict"}))).unwrap_err();
        assert_eq!(err.name(), "ProjectionPolicyUnavailable");
    }

    #[test]
    fn silence_about_confidence_is_not_a_number_the_actor_chose() {
        // §13.6: missing confidence is not 0, 0.5 or untrusted. The claim is
        // weighed by its stance alone, and no confidence is invented for it.
        let policy = Policy::baseline();
        assert_eq!(policy.unstated_confidence, 1.0);
        // The standard memory policy weighs nothing at all (§21.10, §21.13).
        let memory = Policy::memory_default();
        assert!(memory.structural && memory.precedence);
        assert_eq!(memory.identity().id, MEMORY_DEFAULT_ID);
        assert_eq!(
            Policy::from_settings(&settings(json!({"policy": "kip:memory-default"})))
                .unwrap()
                .id,
            MEMORY_DEFAULT_ID
        );
    }
}
