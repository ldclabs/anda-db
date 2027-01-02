//! Standard CognitiveMemory lifecycle validation. No model output or mutable
//! tally can confer local standing; the final transaction is checked as a unit.
use super::cognitive::facet;
use super::durable::attribute;
use super::*;
use anda_kip::cognitive::{EvaluationInput, EvaluationPolicy, EvaluationSamples};
use serde_json::json;

const PROFILE: &str = cognitive_memory!("");
fn fail(message: &str) -> KipError {
    KipError::constraint_violation(message)
}
fn refs(value: &Json) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| reference_text(v).map(str::to_string))
        .collect()
}
fn same_json(a: &Json, b: &Json) -> bool {
    anda_kip::canonical_json(a) == anda_kip::canonical_json(b)
}
fn same_refs(a: &Json, b: &Json) -> bool {
    let mut a = refs(a);
    let mut b = refs(b);
    a.sort();
    b.sort();
    a == b
}
fn edge(element: &Element, name: &str) -> Vec<String> {
    element
        .structural()
        .iter()
        .find(|(key, _)| key.ends_with(&format!("/{name}")))
        .map(|(_, v)| refs(v))
        .unwrap_or_default()
}
fn is_type(element: &Element, name: &str) -> bool {
    matches!(element,Element::Concept(row) if row.schema_ref==format!("{PROFILE}{name}"))
}
fn record<'a>(element: &'a Element, name: &str) -> Result<&'a Json, KipError> {
    element
        .facets()
        .get(&format!("{PROFILE}{name}"))
        .ok_or_else(|| fail("required standard record is missing"))
}

/// The standard records a row's Facets carry that learning validation looks
/// rows up by, and the member each is unique by within a Space.
const INDEXED_RECORDS: &[(&str, Option<&str>)] = &[
    ("AttemptRecord", Some("attempt_id")),
    ("OutcomeRecord", Some("observation_key")),
    ("EvaluationRecord", None),
];

/// The `record_keys` column of an Activity or Evidence row: the name of each
/// indexed standard record it carries, and `Name:value` for its unique member.
pub(crate) fn learning_record_keys(facets: &Map<String, Json>) -> Option<Vec<String>> {
    let mut keys = Vec::new();
    for (name, member) in INDEXED_RECORDS {
        let Some(value) = facets.get(&format!("{PROFILE}{name}")) else {
            continue;
        };
        keys.push((*name).to_string());
        if let Some(member) = member {
            keys.push(record_key(
                name,
                value[*member].as_str().unwrap_or_default(),
            ));
        }
    }
    (!keys.is_empty()).then_some(keys)
}

fn record_key(name: &str, value: &str) -> String {
    format!("{name}:{value}")
}

impl Transaction {
    pub(super) fn require_changed_guards(
        &self,
        id: ElementId,
        staged: &Staged,
    ) -> Result<(), KipError> {
        let Some(before) = &staged.before else {
            return Ok(());
        };
        let guards = self.guarded.get(&id);
        if guards.is_some_and(|g| g.contains("version")) {
            return Ok(());
        }
        let diff = planes::diff(before, &staged.row);
        let mut required = vec![];
        if diff.attributes {
            required.push("attributes".to_string());
        }
        if diff.structural {
            required.push("structural".to_string());
        }
        if diff.retention {
            required.push("retention".to_string());
        }
        required.extend(diff.facets.iter().map(|name| format!("facets.{name}")));
        if required
            .iter()
            .any(|name| !guards.is_some_and(|g| g.contains(name)))
        {
            return Err(KipError::version_conflict(
                "every changed lifecycle/cache plane requires an explicit version guard",
            ));
        }
        Ok(())
    }

    fn referenced_record(
        &self,
        reference: &str,
        name: &str,
    ) -> impl Future<Output = Result<(Element, Json), KipError>> + Send {
        Box::pin(async move {
            let row = self.final_element(reference.parse()?).await?;
            if row.state() != state::ACTIVE && !self.staged.get(&row.id()).is_some_and(|s| s.is_new)
            {
                return Err(fail("contract reference is not active"));
            }
            let value = record(&row, name)?.clone();
            Ok((row, value))
        })
    }

    fn require_revision(
        &self,
        reference: &str,
    ) -> impl Future<Output = Result<Element, KipError>> + Send {
        Box::pin(async move {
            let row = self.final_element(reference.parse()?).await?;
            if !is_type(&row, "SkillRevision") {
                return Err(fail("applied behavior must name an exact SkillRevision"));
            }
            Ok(row)
        })
    }

    /// Who wrote an element, or nothing for one that was imported.
    fn origin_principal(&self, row: &Element) -> String {
        // A new row carries no origin until it commits; it will get this one.
        let origin = if self.staged.get(&row.id()).is_some_and(|s| s.is_new) {
            &self.cx.origin
        } else {
            row.envelope().origin
        };
        crate::store::write::author_of(origin)
            .unwrap_or_default()
            .to_string()
    }

    /// Every row of one kind in this Space that carries one of the named
    /// standard records, as this transaction would leave it.
    ///
    /// Read only by the evaluation checks, which reason over a whole trial; an
    /// ordinary attempt or outcome never pays for reading every record.
    fn learning_records(
        &self,
        kind: ElementKind,
        names: &[&str],
    ) -> impl Future<Output = Result<Vec<Element>, KipError>> + Send {
        Box::pin(async move {
            let ids = self
                .store
                .elements(kind)
                .query_all_ids(anda_db::query::Filter::And(vec![
                    Box::new(crate::store::eq_field(
                        "space",
                        anda_db_schema::Fv::Text(self.cx.space.clone()),
                    )),
                    Box::new(anda_db::query::Filter::Field((
                        "record_keys".into(),
                        anda_db::query::RangeQuery::Include(
                            names
                                .iter()
                                .map(|name| anda_db_schema::Fv::Text((*name).to_string()))
                                .collect(),
                        ),
                    ))),
                ]))
                .await
                .map_err(db_error)?;
            let mut rows = BTreeMap::new();
            for id in ids {
                let id = ElementId::new(kind, id);
                rows.insert(id, self.store.get_element(id).await?);
            }
            for (id, staged) in &self.staged {
                if id.kind == kind {
                    rows.insert(*id, staged.row.clone());
                }
            }
            Ok(rows.into_values().collect())
        })
    }

    /// Refuses a record identity another row of the Space already holds.
    ///
    /// Only a value this transaction holds can be newly duplicated, so each is
    /// looked up rather than every record read.
    fn require_unique(
        &self,
        kind: ElementKind,
        name: &str,
        member: &str,
        message: &str,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let mut values = BTreeSet::new();
            for staged in self.staged.values() {
                if staged.row.kind() != kind {
                    continue;
                }
                if let Ok(value) = record(&staged.row, name)
                    && !values.insert(value[member].as_str().unwrap_or_default().to_string())
                {
                    return Err(fail(message));
                }
            }
            for value in values {
                let held = self
                    .store
                    .elements(kind)
                    .query_all_ids(crate::store::eq_fields(&[
                        ("space", anda_db_schema::Fv::Text(self.cx.space.clone())),
                        (
                            "record_keys",
                            anda_db_schema::Fv::Text(record_key(name, &value)),
                        ),
                    ]))
                    .await
                    .map_err(db_error)?;
                if held
                    .into_iter()
                    .any(|seq| !self.staged.contains_key(&ElementId::new(kind, seq)))
                {
                    return Err(fail(message));
                }
            }
            Ok(())
        })
    }

    /// The completed `outcome_observation` Activity that lists `id` among its
    /// outputs, as this transaction would leave it: the stored ones through
    /// the reverse provenance index, the staged ones in their place, in id
    /// order.
    fn outcome_observation(
        &self,
        id: ElementId,
    ) -> impl Future<Output = Result<Option<Element>, KipError>> + Send {
        Box::pin(async move {
            let key = crate::term::Endpoint::Local(id).key();
            let mut candidates: BTreeSet<ElementId> = self
                .store
                .activities_with_output(&self.cx.space, &key)
                .await?
                .into_iter()
                .collect();
            candidates.extend(
                self.staged
                    .keys()
                    .filter(|staged| staged.kind == ElementKind::Activity),
            );
            let target = id.to_string();
            for candidate in candidates {
                let element = match self.staged.get(&candidate) {
                    Some(staged) => staged.row.clone(),
                    None => self.store.get_element(candidate).await?,
                };
                if matches!(&element, Element::Activity(a)
                    if a.activity_class == "outcome_observation"
                        && a.status == "completed"
                        && a.outputs.iter().any(|r| reference_text(r) == Some(target.as_str())))
                {
                    return Ok(Some(element));
                }
            }
            Ok(None)
        })
    }

    pub(crate) fn validate_learning(&self) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            if self.cx.origin.get("import").is_some() {
                return Ok(());
            }
            let pending: Vec<_> = self
                .staged
                .iter()
                .filter(|(_, s)| s.changed && s.op != ChangeOp::Purge)
                .collect();
            if !pending.iter().any(|(_, s)| {
                is_type(&s.row, "Skill")
                    || is_type(&s.row, "SkillRevision")
                    || s.row.facets().keys().any(|k| {
                        k.starts_with(PROFILE)
                            && [
                                "DecisionRecord",
                                "AttemptRecord",
                                "OutcomeRecord",
                                "TrialRecord",
                                "EvaluationRecord",
                                "ProcedureAssessment",
                            ]
                            .iter()
                            .any(|n| k.ends_with(&format!("/{n}")))
                    })
                    || s.before.as_ref().is_some_and(|old| {
                        old.facets().keys().any(|k| {
                            k.starts_with(PROFILE)
                                && [
                                    "DecisionRecord",
                                    "AttemptRecord",
                                    "OutcomeRecord",
                                    "TrialRecord",
                                    "EvaluationRecord",
                                    "ProcedureAssessment",
                                ]
                                .iter()
                                .any(|n| k.ends_with(&format!("/{n}")))
                        })
                    })
            }) {
                return Ok(());
            }
            self.require_unique(
                ElementKind::Activity,
                "AttemptRecord",
                "attempt_id",
                "attempt_id must be Space-unique",
            )
            .await?;
            self.require_unique(
                ElementKind::Evidence,
                "OutcomeRecord",
                "observation_key",
                "observation_key must deduplicate source events",
            )
            .await?;
            // The records this transaction itself writes; a verdict is always new
            // here, so the stored ones never answer these checks.
            let staged_activities: Vec<&Element> = self
                .staged
                .values()
                .map(|staged| &staged.row)
                .filter(|row| row.kind() == ElementKind::Activity)
                .collect();
            let mut universes: Option<(Vec<Element>, Vec<Element>)> = None;
            for (id, staged) in pending {
                let row = &staged.row;
                if let Some(before) = &staged.before {
                    let non_terminal_activity = matches!(
                        before,
                        Element::Activity(a)
                            if !matches!(a.status.as_str(), "completed" | "failed" | "cancelled")
                    );
                    for immutable_facet in [
                        "DecisionRecord",
                        "AttemptRecord",
                        "OutcomeRecord",
                        "TrialRecord",
                        "EvaluationRecord",
                        "ProcedureAssessment",
                    ] {
                        let old_f = facet(before, immutable_facet);
                        let new_f = facet(row, immutable_facet);
                        if match (old_f, new_f) {
                            (None, None) => false,
                            (None, Some(_)) if non_terminal_activity => false,
                            (Some(a), Some(b)) => !same_json(a, b),
                            _ => true,
                        } {
                            return Err(KipError::new(
                                KipErrorCode::ImmutableField,
                                format!("{immutable_facet} is immutable once committed"),
                            ));
                        }
                    }
                }
                if let Ok(assessment) = record(row, "ProcedureAssessment") {
                    if !matches!(row, Element::Activity(_)) {
                        return Err(fail("ProcedureAssessment requires Activity carrier"));
                    }
                    if assessment["purpose"].as_str() != Some("applicability")
                        || assessment["grants_standing"].as_bool() != Some(false)
                    {
                        return Err(fail(
                            "ProcedureAssessment is applicability-only and never grants standing",
                        ));
                    }
                    self.require_revision(assessment["revision_ref"].as_str().unwrap_or(""))
                        .await?;
                    self.store
                        .artifact_value(&self.cx.space, &assessment["criterion"])
                        .await?;
                    let ev_refs = refs(&assessment["evidence_refs"]);
                    if ev_refs.is_empty() {
                        return Err(fail(
                            "ProcedureAssessment requires at least one evidence_ref",
                        ));
                    }
                    for ev_ref in ev_refs {
                        self.final_element(ev_ref.parse()?).await?;
                    }
                }
                if is_type(row, "SkillRevision") {
                    let families = edge(row, "revision_of");
                    if families.len() != 1
                        || !is_type(&self.final_element(families[0].parse()?).await?, "Skill")
                    {
                        return Err(fail("SkillRevision requires one revision_of Skill"));
                    }
                    if staged
                        .before
                        .as_ref()
                        .is_some_and(|old| edge(old, "revision_of") != families)
                    {
                        return Err(KipError::new(
                            KipErrorCode::ImmutableField,
                            "a revision cannot change its family",
                        ));
                    }
                    // Revisions are immutable behavior. Their family may point at a newer revision.
                }
                if is_type(row, "Skill") {
                    let skill = id.to_string();
                    let verdict_outputs = |a: &&&Element| {
                        self.staged.get(&a.id()).is_some_and(|s| s.is_new)
                            && record(a, "EvaluationRecord").is_ok()
                            && matches!(a, Element::Activity(a)
                                if a.outputs.iter().any(|r| reference_text(r) == Some(skill.as_str())))
                    };
                    if staged_activities.iter().any(|a| verdict_outputs(&a)) {
                        self.require_changed_guards(*id, staged)?;
                    }

                    let revisions = edge(row, "current_revision");
                    if revisions.len() != 1 {
                        return Err(fail("Skill requires exactly one current_revision"));
                    }
                    let revision = self.require_revision(&revisions[0]).await?;
                    if edge(&revision, "revision_of") != vec![id.to_string()] {
                        return Err(fail(
                            "current_revision and revision_of must be bidirectional",
                        ));
                    }
                    let status_now = attribute(row, "status");
                    let status = status_now.as_str().unwrap_or("");
                    let changed_revision = staged
                        .before
                        .as_ref()
                        .is_none_or(|before| edge(before, "current_revision") != revisions);
                    let trial_ptr = edge(row, "current_trial");
                    let evaluation_ptr = edge(row, "current_evaluation");
                    if changed_revision {
                        self.require_changed_guards(*id, staged)?;
                        if status != "proposed"
                            || !trial_ptr.is_empty()
                            || !evaluation_ptr.is_empty()
                        {
                            return Err(fail(
                                "selecting new behavior resets standing to proposed and clears current_trial and current_evaluation",
                            ));
                        }
                    } else {
                        let before = staged.before.as_ref().unwrap();
                        let status_before = attribute(before, "status");
                        let lifecycle = status_before != status_now
                            || edge(before, "current_trial") != trial_ptr
                            || edge(before, "current_evaluation") != evaluation_ptr;
                        if lifecycle {
                            self.require_changed_guards(*id, staged)?;
                            let eval = staged_activities
                                .iter()
                                .copied()
                                .find(|a| {
                                    self.staged
                                        .get(&a.id())
                                        .is_some_and(|s| s.changed && s.is_new)
                                        && record(a, "EvaluationRecord").is_ok_and(|e| {
                                            e["from_status"] == *status_before
                                                && e["to_status"] == *status_now
                                                && refs(&e["revision_refs"]).contains(&revisions[0])
                                        })
                                        && matches!(a, Element::Activity(a)
                                            if a.output_keys.iter().any(|k| k.contains(&skill))
                                                || a.outputs
                                                    .iter()
                                                    .any(|r| reference_text(r) == Some(skill.as_str())))
                                })
                                .ok_or_else(|| {
                                    fail(
                                        "lifecycle and its pointers change only with a new validated \
                                         EvaluationRecord in the same transaction",
                                    )
                                })?;
                            let evaluation = record(eval, "EvaluationRecord")?;
                            // The pointers select immutable records; they are never
                            // a second copy that could disagree with them.
                            if !evaluation_ptr.is_empty()
                                && evaluation_ptr != vec![eval.id().to_string()]
                            {
                                return Err(fail(
                                    "current_evaluation must point to the verdict of this transaction",
                                ));
                            }
                            if !trial_ptr.is_empty()
                                && (evaluation["trial_ref"].as_str() != Some(trial_ptr[0].as_str())
                                    || !refs(
                                        &self
                                            .referenced_record(&trial_ptr[0], "TrialRecord")
                                            .await?
                                            .1["revision_refs"],
                                    )
                                    .contains(&revisions[0]))
                            {
                                return Err(fail(
                                    "current_trial must select the evaluation's trial of the current revision",
                                ));
                            }
                        }
                    }
                }
                if let Ok(decision) = record(row, "DecisionRecord") {
                    if let Some(contract) = facet(row, "DependencyBasis")
                        && (!same_json(&contract["policy_basis"], &decision["basis"])
                            || contract["basis_seq"] != decision["basis"]["snapshot_seq"])
                    {
                        return Err(fail(
                            "DecisionRecord and DependencyBasis must describe the same read basis",
                        ));
                    }
                    for name in ["retrieved_refs", "used_refs"] {
                        for reference in refs(&decision[name]) {
                            self.final_element(reference.parse()?).await?;
                        }
                    }
                    let Element::Activity(activity) = row else {
                        return Err(fail("DecisionRecord needs Activity"));
                    };
                    for reference in refs(&decision["applied_revisions"]) {
                        self.require_revision(&reference).await?;
                        if !activity
                            .inputs
                            .iter()
                            .any(|r| reference_text(r) == Some(reference.as_str()))
                        {
                            return Err(fail("applied revisions must occur in decision inputs"));
                        }
                    }
                }
                if let Ok(attempt) = record(row, "AttemptRecord")
                    && staged
                        .before
                        .as_ref()
                        .is_none_or(|old| facet(old, "AttemptRecord").is_none())
                {
                    let (decision_row, decision) = self
                        .referenced_record(
                            attempt["decision_ref"].as_str().unwrap_or(""),
                            "DecisionRecord",
                        )
                        .await?;
                    if !same_refs(
                        &attempt["applied_revisions"],
                        &decision["applied_revisions"],
                    ) || decision["decision"] != "act"
                    {
                        return Err(fail(
                            "attempt must bind the acting decision's exact revision bundle",
                        ));
                    }
                    let started = crate::time::normalize(
                        attempt["started_at"].as_str().unwrap_or(""),
                        "attempt started_at",
                    )?;
                    if started > self.cx.at
                        || (!self
                            .staged
                            .get(&decision_row.id())
                            .is_some_and(|s| s.is_new)
                            && started.as_str() < decision_row.envelope().created_at.as_str())
                    {
                        return Err(fail(
                            "attempt must follow its decision and cannot be future-dated",
                        ));
                    }
                    self.store
                        .artifact_value(&self.cx.space, &attempt["selection_policy"])
                        .await?;
                    if let Some(trial_ref) = attempt["trial_ref"].as_str() {
                        let (trial_row, trial) =
                            self.referenced_record(trial_ref, "TrialRecord").await?;
                        if (*trial_row.envelope().seq >= *decision_row.envelope().seq
                            && !self
                                .staged
                                .get(&decision_row.id())
                                .is_some_and(|s| s.is_new))
                            || self.staged.get(&trial_row.id()).is_some_and(|s| s.is_new)
                        {
                            return Err(fail(
                                "trial must precede the decision; attempts cannot be enrolled retrospectively",
                            ));
                        }
                        if attempt["environment_digest"]
                            != trial["comparability"]["environment_digest"]
                        {
                            return Err(fail("attempt environment is outside its trial"));
                        }
                        if trial["baseline_mode"].as_str() == Some("prospective") {
                            let assignment = attempt
                                .get("assignment")
                                .filter(|v| v.is_object())
                                .ok_or_else(|| {
                                    fail("prospective trial attempt requires assignment")
                                })?;
                            if !same_json(&assignment["enrollment"], &trial["enrollment"]) {
                                return Err(fail(
                                    "prospective attempt assignment must pin the trial enrollment artifact",
                                ));
                            }
                            let assigned_at = crate::time::normalize(
                                assignment["assigned_at"].as_str().unwrap_or(""),
                                "attempt assignment.assigned_at",
                            )?;
                            if assigned_at.as_str() < trial_row.envelope().created_at.as_str()
                                || assigned_at.as_str() > started.as_str()
                            {
                                return Err(fail(
                                    "prospective assignment must follow trial_open and precede execution",
                                ));
                            }
                            let unit_id = assignment["unit_id"]
                                .as_str()
                                .filter(|s| !s.is_empty())
                                .ok_or_else(|| {
                                    fail("prospective assignment requires non-empty unit_id")
                                })?;
                            let arm = assignment["arm"].as_str().unwrap_or("");
                            let trial_revs = refs(&trial["revision_refs"]);
                            let applied_revs = refs(&attempt["applied_revisions"]);
                            match arm {
                                "treatment" => {
                                    if !same_refs(
                                        &attempt["applied_revisions"],
                                        &trial["revision_refs"],
                                    ) {
                                        return Err(fail(
                                            "prospective treatment attempt must apply the trial revision bundle",
                                        ));
                                    }
                                }
                                "control" => {
                                    if applied_revs.iter().any(|r| trial_revs.contains(r)) {
                                        return Err(fail(
                                            "prospective control attempt cannot apply the candidate treatment revision",
                                        ));
                                    }
                                }
                                _ => {
                                    return Err(fail(
                                        "prospective assignment arm must be control or treatment",
                                    ));
                                }
                            }
                            let enrollment = self
                                .store
                                .artifact_value(&self.cx.space, &trial["enrollment"])
                                .await?;
                            if let Some(allocs) =
                                enrollment.get("allocations").and_then(Json::as_object)
                            {
                                match allocs.get(unit_id).and_then(Json::as_str) {
                                    Some(expected_arm) if expected_arm == arm => {}
                                    Some(_) => {
                                        return Err(fail(
                                            "prospective attempt arm differs from predeclared enrollment allocation",
                                        ));
                                    }
                                    None => {
                                        return Err(fail(
                                            "prospective attempt unit_id is not in predeclared enrollment allocations",
                                        ));
                                    }
                                }
                            }
                            let existing_attempts = self
                                .learning_records(ElementKind::Activity, &["AttemptRecord"])
                                .await?;
                            for other in &existing_attempts {
                                if other.id() == *id {
                                    continue;
                                }
                                if let Ok(oa) = record(other, "AttemptRecord")
                                    && oa["trial_ref"].as_str() == Some(trial_ref)
                                    && oa["assignment"]["unit_id"].as_str() == Some(unit_id)
                                {
                                    let other_arm = oa["assignment"]["arm"].as_str().unwrap_or("");
                                    let is_paired = trial["comparability"]["method"].as_str()
                                        == Some("paired")
                                        && enrollment
                                            .get("allocations")
                                            .and_then(Json::as_object)
                                            .is_none();
                                    if other_arm == arm || !is_paired {
                                        return Err(fail(
                                            "duplicate or switched-arm prospective unit enrollment",
                                        ));
                                    }
                                }
                            }
                            let existing_outcomes = self
                                .learning_records(ElementKind::Evidence, &["OutcomeRecord"])
                                .await?;
                            for out_el in &existing_outcomes {
                                let already_committed =
                                    !self.staged.get(&out_el.id()).is_some_and(|s| s.is_new);
                                if let Element::Evidence(ev) = out_el
                                    && let Ok(orec) = record(out_el, "OutcomeRecord")
                                    && (orec["attempt_ref"].as_str()
                                        == Some(id.to_string().as_str())
                                        || orec["observation_key"]
                                            .as_str()
                                            .is_some_and(|k| k == format!("unit:{unit_id}")))
                                    && (already_committed
                                        || ev.observed_at.as_str() <= assigned_at.as_str())
                                {
                                    return Err(fail(
                                        "post-outcome prospective assignment is forbidden",
                                    ));
                                }
                            }
                        } else if !same_refs(&attempt["applied_revisions"], &trial["revision_refs"])
                        {
                            return Err(fail(
                                "trial must precede the decision; attempts cannot be enrolled retrospectively",
                            ));
                        }
                    }
                }
                if let Ok(outcome) = record(row, "OutcomeRecord")
                    && let Some(attempt_ref) = outcome["attempt_ref"].as_str()
                {
                    let (attempt_row, attempt) =
                        self.referenced_record(attempt_ref, "AttemptRecord").await?;
                    if self.staged.get(&attempt_row.id()).is_some_and(|s| s.is_new) {
                        return Err(fail(
                            "attempt must be committed before observing its outcome",
                        ));
                    }
                    let Element::Evidence(evidence) = row else {
                        return Err(fail("OutcomeRecord needs Evidence"));
                    };
                    if evidence.observed_at.as_str() < attempt["started_at"].as_str().unwrap_or("")
                        || attempt["assignment"]["assigned_at"]
                            .as_str()
                            .is_some_and(|at| evidence.observed_at.as_str() < at)
                    {
                        return Err(fail("observation cannot predate its attempt"));
                    }
                    let observation = if evidence.generated_by.is_empty() {
                        self.outcome_observation(*id).await?.ok_or_else(|| {
                            fail("instrument outcome needs outcome_observation provenance")
                        })?
                    } else {
                        self.final_element(evidence.generated_by.parse()?).await?
                    };
                    let Element::Activity(activity) = &observation else {
                        return Err(fail(
                            "instrument outcome needs outcome_observation provenance",
                        ));
                    };
                    if activity.activity_class != "outcome_observation"
                        || activity.status != "completed"
                        || !activity
                            .inputs
                            .iter()
                            .any(|r| reference_text(r) == Some(attempt_ref))
                        || !activity
                            .inputs
                            .iter()
                            .any(|r| reference_text(r) == attempt["decision_ref"].as_str())
                    {
                        return Err(fail(
                            "outcome observation must link its attempt and decision",
                        ));
                    }
                    if !(staged.is_new
                        && self.staged.get(&observation.id()).is_some_and(|s| s.is_new))
                        && activity.created_tx != evidence.created_tx
                    {
                        return Err(fail(
                            "an observation cannot be retrospectively attached to an outcome",
                        ));
                    }
                }
                if let Ok(trial) = record(row, "TrialRecord")
                    && staged
                        .before
                        .as_ref()
                        .is_none_or(|old| facet(old, "TrialRecord").is_none())
                {
                    for reference in refs(&trial["revision_refs"]) {
                        self.require_revision(&reference).await?;
                    }
                    self.validate_trial(trial, row).await?;
                }
                if let Ok(evaluation) = record(row, "EvaluationRecord")
                    && staged
                        .before
                        .as_ref()
                        .is_none_or(|old| facet(old, "EvaluationRecord").is_none())
                {
                    if universes.is_none() {
                        universes = Some((
                            self.learning_records(
                                ElementKind::Activity,
                                &["AttemptRecord", "EvaluationRecord"],
                            )
                            .await?,
                            self.learning_records(ElementKind::Evidence, &["OutcomeRecord"])
                                .await?,
                        ));
                    }
                    let (activities, evidence) = universes.as_ref().expect("loaded above");
                    self.validate_evaluation(evaluation, row, activities, evidence)
                        .await?;
                }
            }
            Ok(())
        })
    }

    fn evaluation_policy(
        &self,
        pin: &Json,
        seq: u64,
    ) -> impl Future<Output = Result<EvaluationPolicy, KipError>> + Send {
        Box::pin(async move {
            let key = format!("evaluation_policy/{}", pin["id"].as_str().unwrap_or(""));
            let row = self
                .store
                .control_at(&self.cx.space, &key, seq)
                .await?
                .ok_or_else(|| fail("protected evaluation policy unavailable"))?;
            if row.value["version"] != pin["version"]
                || crate::schema::contracts::digest(&row.value)?.as_str()
                    != pin["content_digest"].as_str().unwrap_or("")
            {
                return Err(fail("evaluation policy pin does not match protected bytes"));
            }
            serde_json::from_value(row.value).map_err(|e| fail(&e.to_string()))
        })
    }

    fn validate_trial(
        &self,
        trial: &Json,
        row: &Element,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let policy = self
                .evaluation_policy(&trial["evaluation_policy"], u64::MAX)
                .await?;
            if !policy.allowed_rules.contains(
                &trial["rule"]["content_digest"]
                    .as_str()
                    .unwrap_or("")
                    .into(),
            ) || !policy.allowed_parameters.contains(
                &trial["parameters"]["content_digest"]
                    .as_str()
                    .unwrap_or("")
                    .into(),
            ) || trial["comparability"]["observer_control_digest"]
                != policy.observer_control_digest
            {
                return Err(fail(
                    "trial rule, parameters or observer control are not allowed by policy",
                ));
            }
            if trial["quota"].as_u64().unwrap_or(0) < policy.minimum_independent_attempts {
                return Err(fail("trial quota is below policy minimum"));
            }
            if !self
                .store
                .evaluation_rules
                .supports(trial["rule"]["content_digest"].as_str().unwrap_or(""))
            {
                return Err(KipError::unsupported_capability(
                    "the pinned trial rule has no trusted host evaluator",
                ));
            }
            let rule = self
                .store
                .artifact_value(&self.cx.space, &trial["rule"])
                .await?;
            let parameters = self
                .store
                .artifact_value(&self.cx.space, &trial["parameters"])
                .await?;
            let replay = self
                .store
                .artifact_value(&self.cx.space, &trial["replay_artifact"])
                .await?;
            if !same_json(&replay["rule"], &rule)
                || !same_json(&replay["parameters"], &parameters)
                || !same_json(&replay["basis"], &trial["basis"])
            {
                return Err(fail(
                    "trial replay must retain exact rule, parameters and basis",
                ));
            }
            for reference in refs(&trial["baseline_attempt_refs"]) {
                let (attempt, _) = self.referenced_record(&reference, "AttemptRecord").await?;
                if self.staged.get(&attempt.id()).is_some_and(|s| s.is_new)
                    || *attempt.envelope().seq >= *row.envelope().seq
                        && !self.staged.get(&row.id()).is_some_and(|s| s.is_new)
                {
                    return Err(fail("baseline attempts must precede trial assignment"));
                }
            }
            for reference in refs(&trial["baseline_outcome_refs"]) {
                self.referenced_record(&reference, "OutcomeRecord").await?;
            }
            let mut material = refs(&trial["revision_refs"]);
            material.extend(refs(&trial["baseline_attempt_refs"]));
            material.extend(refs(&trial["baseline_outcome_refs"]));
            self.store
                .require_artifact_material(&self.cx.space, &trial["replay_artifact"], &material)
                .await?;
            let mut baseline_attempts = Map::new();
            let mut baseline_outcomes = Map::new();
            for reference in refs(&trial["baseline_attempt_refs"]) {
                let (row, record) = self.referenced_record(&reference, "AttemptRecord").await?;
                baseline_attempts.insert(
                    reference,
                    json!({"record":record,"principal_id":self.origin_principal(&row)}),
                );
            }
            for reference in refs(&trial["baseline_outcome_refs"]) {
                let (row, record) = self.referenced_record(&reference, "OutcomeRecord").await?;
                if let Element::Evidence(e) = &row {
                    baseline_outcomes.insert(
                        reference,
                        json!({
                            "record": record,
                            "status": e.status,
                            "corrected_by": e.corrected_by,
                            "principal_id": self.origin_principal(&row),
                            "observed_at": e.observed_at,
                        }),
                    );
                }
            }
            if trial["baseline_mode"].as_str() == Some("prospective") {
                if !refs(&trial["baseline_attempt_refs"]).is_empty()
                    || !refs(&trial["baseline_outcome_refs"]).is_empty()
                {
                    return Err(fail(
                        "prospective trial cannot freeze pre-existing baseline refs",
                    ));
                }
                let enrollment = self
                    .store
                    .artifact_value(&self.cx.space, &trial["enrollment"])
                    .await?;
                if let Some(rep_enr) = replay.get("enrollment")
                    && !same_json(rep_enr, &enrollment)
                {
                    return Err(fail(
                        "prospective trial replay must retain exact enrollment artifact",
                    ));
                }
            }
            if !same_json(
                &replay["baseline_attempts"],
                &Json::Object(baseline_attempts),
            ) || !same_json(
                &replay["baseline_outcomes"],
                &Json::Object(baseline_outcomes),
            ) {
                return Err(fail(
                    "trial replay must retain exact predeclared baseline inputs",
                ));
            }
            Ok(())
        })
    }

    fn validate_evaluation(
        &self,
        evaluation: &Json,
        row: &Element,
        activities: &[Element],
        evidence: &[Element],
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            if crate::time::normalize(
                evaluation["cutoff"].as_str().unwrap_or(""),
                "evaluation cutoff",
            )?
            .as_str()
                > self.evaluation_time.as_deref().unwrap_or(&self.cx.at)
            {
                return Err(fail("evaluation cutoff cannot be in the future"));
            }
            let from = evaluation["from_status"].as_str().unwrap_or("");
            let to = evaluation["to_status"].as_str().unwrap_or("");
            let promotion = from == "trialed" && to == "adopted";
            for reference in refs(&evaluation["revision_refs"]) {
                let revision = self.require_revision(&reference).await?;
                for family_ref in edge(&revision, "revision_of") {
                    let id = family_ref.parse()?;
                    let final_family = self.final_element(id).await?;
                    let before = self
                        .staged
                        .get(&id)
                        .and_then(|s| s.before.clone())
                        .unwrap_or_else(|| final_family.clone());
                    if *attribute(&before, "status") != from
                        || *attribute(&final_family, "status") != to
                        || edge(&final_family, "current_revision") != vec![reference.clone()]
                    {
                        return Err(fail(
                            "verdict must describe the actual selected revision and lifecycle transition",
                        ));
                    }
                    let names_family = matches!(row, Element::Activity(a)
                        if a.outputs.iter().any(|r| reference_text(r) == Some(family_ref.as_str())));
                    if !names_family {
                        return Err(fail("verdict must name its affected Skill in outputs"));
                    }
                }
            }
            self.store
                .require_artifact_material(
                    &self.cx.space,
                    &evaluation["replay_artifact"],
                    &refs(&evaluation["revision_refs"]),
                )
                .await?;

            let replay = self
                .store
                .artifact_value(&self.cx.space, &evaluation["replay_artifact"])
                .await?;
            let Some(trial_ref) = evaluation["trial_ref"].as_str() else {
                if to != "revoked"
                    || !refs(&evaluation["attempt_refs"]).is_empty()
                    || !refs(&evaluation["outcome_refs"]).is_empty()
                    || !matches!(
                        evaluation["comparison"]["status"].as_str(),
                        Some("safety_failure" | "withdrawal")
                    )
                {
                    return Err(fail(
                        "a verdict without a trial can only withdraw or urgently demote",
                    ));
                }
                if replay["comparison"] != evaluation["comparison"] {
                    return Err(fail("withdrawal replay must retain its reason"));
                }
                return Ok(());
            };
            let (trial_row, trial) = self.referenced_record(trial_ref, "TrialRecord").await?;
            if !same_refs(&evaluation["revision_refs"], &trial["revision_refs"])
                || evaluation["rule_digest"] != trial["rule"]["content_digest"]
                || evaluation["parameters_digest"] != trial["parameters"]["content_digest"]
            {
                return Err(fail(
                    "evaluation must bind its trial revision bundle and artifacts",
                ));
            }
            if to == "revoked"
                && matches!(
                    evaluation["comparison"]["status"].as_str(),
                    Some("safety_failure" | "withdrawal")
                )
                && refs(&evaluation["attempt_refs"]).is_empty()
                && refs(&evaluation["outcome_refs"]).is_empty()
            {
                if replay["comparison"] != evaluation["comparison"] {
                    return Err(fail("withdrawal replay must retain its reason"));
                }
                return Ok(());
            }
            let policy = self
                .evaluation_policy(
                    &trial["evaluation_policy"],
                    if self.staged.get(&trial_row.id()).is_some_and(|s| s.is_new) {
                        self.cx.seq - 1
                    } else {
                        *trial_row.envelope().seq
                    },
                )
                .await?;
            // Retained policy supports replay; current policy must still allow use.
            let current = self
                .store
                .control_at(
                    &self.cx.space,
                    &format!("evaluation_policy/{}", policy.id),
                    u64::MAX,
                )
                .await?
                .ok_or_else(|| fail("current evaluation policy unavailable"))?;
            let current: EvaluationPolicy =
                serde_json::from_value(current.value).map_err(|e| fail(&e.to_string()))?;
            if !current
                .allowed_rules
                .contains(&evaluation["rule_digest"].as_str().unwrap_or("").into())
                || !current.allowed_parameters.contains(
                    &evaluation["parameters_digest"]
                        .as_str()
                        .unwrap_or("")
                        .into(),
                )
                || current.observer_control_digest != policy.observer_control_digest
            {
                return Err(fail("current policy no longer allows this evaluation"));
            }
            if trial["quota"].as_u64().unwrap_or(0) < current.minimum_independent_attempts {
                return Err(fail("trial is below the current policy minimum"));
            }
            let is_prospective = trial["baseline_mode"].as_str() == Some("prospective");
            let prospective_enrollment = if is_prospective {
                let enrollment = self
                    .store
                    .artifact_value(&self.cx.space, &trial["enrollment"])
                    .await?;
                let cohort_pin = evaluation
                    .get("cohort_artifact")
                    .filter(|v| v.is_object())
                    .ok_or_else(|| fail("prospective evaluation requires cohort_artifact"))?;
                let cohort = self
                    .store
                    .artifact_value(&self.cx.space, cohort_pin)
                    .await?;
                if cohort.get("trial_ref").and_then(Json::as_str) != Some(trial_ref)
                    || cohort.get("cutoff").and_then(Json::as_str) != evaluation["cutoff"].as_str()
                    || !cohort
                        .get("enrollment")
                        .is_some_and(|e| same_json(e, &trial["enrollment"]))
                {
                    return Err(fail(
                        "prospective cohort_artifact does not match trial, cutoff or enrollment",
                    ));
                }
                let Some(cohort_attempts) = cohort.get("attempts").and_then(Json::as_array) else {
                    return Err(fail(
                        "prospective cohort_artifact requires an attempts array",
                    ));
                };
                {
                    let enrolled_by_cutoff: BTreeSet<String> = activities
                        .iter()
                        .filter(|a| {
                            record(a, "AttemptRecord").is_ok_and(|ar| {
                                ar["trial_ref"].as_str() == Some(trial_ref)
                                    && ar["started_at"].as_str().unwrap_or("")
                                        <= evaluation["cutoff"].as_str().unwrap_or("")
                            })
                        })
                        .map(|a| a.id().to_string())
                        .collect();
                    let mut frozen_refs = BTreeSet::new();
                    for item in cohort_attempts {
                        let Some(aref) = item["attempt_ref"].as_str() else {
                            return Err(fail("cohort_artifact attempt entry missing attempt_ref"));
                        };
                        if !frozen_refs.insert(aref.to_string()) {
                            return Err(fail("cohort_artifact duplicates enrolled attempt"));
                        }
                        let (_, actual) = self.referenced_record(aref, "AttemptRecord").await?;
                        if item["arm"] != actual["assignment"]["arm"]
                            || item["unit_id"] != actual["assignment"]["unit_id"]
                        {
                            return Err(fail(
                                "cohort_artifact switched arm or unit_id of enrolled attempt",
                            ));
                        }
                    }
                    if frozen_refs != enrolled_by_cutoff {
                        return Err(fail(
                            "cohort_artifact omitted enrolled units or included out-of-cohort attempts",
                        ));
                    }
                }
                if let Some(allocs) = enrollment.get("allocations").and_then(Json::as_object)
                    && promotion
                {
                    let enrolled_units: BTreeSet<String> = activities
                        .iter()
                        .filter_map(|a| {
                            let ar = record(a, "AttemptRecord").ok()?;
                            (ar["trial_ref"].as_str() == Some(trial_ref)
                                && ar["started_at"].as_str().unwrap_or("")
                                    <= evaluation["cutoff"].as_str().unwrap_or(""))
                            .then(|| {
                                ar["assignment"]["unit_id"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string()
                            })
                        })
                        .filter(|u| !u.is_empty())
                        .collect();
                    if allocs.keys().any(|u| !enrolled_units.contains(u)) {
                        return Err(fail(
                            "prospective promotion cannot omit predeclared enrolled units",
                        ));
                    }
                }
                Some(enrollment)
            } else {
                None
            };
            let selected = refs(&evaluation["attempt_refs"]);
            let outcomes = refs(&evaluation["outcome_refs"]);
            if selected.iter().collect::<BTreeSet<_>>().len() != selected.len() {
                return Err(fail("attempts cannot be counted twice"));
            }
            let mut all_attempts = selected.clone();
            all_attempts.extend(refs(&trial["baseline_attempt_refs"]));
            let mut all_outcomes = outcomes.clone();
            all_outcomes.extend(refs(&trial["baseline_outcome_refs"]));
            let mut material = all_attempts.clone();
            material.extend(all_outcomes.clone());
            material.extend(refs(&trial["revision_refs"]));
            material.push(trial_ref.into());
            self.store
                .require_artifact_material(
                    &self.cx.space,
                    &evaluation["replay_artifact"],
                    &material,
                )
                .await?;
            if all_attempts.iter().collect::<BTreeSet<_>>().len() != all_attempts.len() {
                return Err(fail("treatment and baseline attempts must be distinct"));
            }
            let mut samples = EvaluationSamples::default();
            let mut units = BTreeSet::new();
            let mut replay_attempts = Map::new();
            let mut replay_outcomes = Map::new();
            let missing = refs(&evaluation["missing_attempt_refs"]);
            let mut treatment_selected_count = 0usize;
            for reference in &all_attempts {
                let (attempt_row, attempt) =
                    self.referenced_record(reference, "AttemptRecord").await?;
                let treatment = if is_prospective {
                    if attempt["trial_ref"] != trial_ref {
                        return Err(fail("prospective attempt belongs to another trial"));
                    }
                    let assignment = attempt
                        .get("assignment")
                        .filter(|v| v.is_object())
                        .ok_or_else(|| fail("prospective attempt missing assignment"))?;
                    if !same_json(&assignment["enrollment"], &trial["enrollment"]) {
                        return Err(fail("prospective attempt enrollment mismatch"));
                    }
                    let arm = assignment["arm"].as_str().unwrap_or("");
                    let unit_id = assignment["unit_id"].as_str().unwrap_or("");
                    if let Some(allocs) = prospective_enrollment
                        .as_ref()
                        .and_then(|e| e.get("allocations"))
                        .and_then(Json::as_object)
                        && allocs.get(unit_id).and_then(Json::as_str) != Some(arm)
                    {
                        return Err(fail("prospective attempt arm differs from enrollment"));
                    }
                    match arm {
                        "treatment" => {
                            if !same_refs(&attempt["applied_revisions"], &trial["revision_refs"]) {
                                return Err(fail(
                                    "prospective treatment attempt must apply trial revision bundle",
                                ));
                            }
                            treatment_selected_count += 1;
                            true
                        }
                        "control" => {
                            let trial_revs = refs(&trial["revision_refs"]);
                            if refs(&attempt["applied_revisions"])
                                .iter()
                                .any(|r| trial_revs.contains(r))
                            {
                                return Err(fail(
                                    "prospective control attempt cannot apply treatment revision",
                                ));
                            }
                            false
                        }
                        _ => return Err(fail("invalid prospective assignment arm")),
                    }
                } else {
                    let is_treat = selected.contains(reference);
                    if is_treat {
                        if attempt["trial_ref"] != trial_ref
                            || !same_refs(&attempt["applied_revisions"], &trial["revision_refs"])
                        {
                            return Err(fail(
                                "treatment belongs to another trial or revision bundle",
                            ));
                        }
                        treatment_selected_count += 1;
                    }
                    is_treat
                };
                if attempt["environment_digest"] != trial["comparability"]["environment_digest"]
                    || attempt["preconditions_satisfied"] != "yes"
                    || attempt["started_at"].as_str().unwrap_or("")
                        > evaluation["cutoff"].as_str().unwrap_or("")
                {
                    return Err(fail(
                        "attempt is outside evaluation comparability or cutoff",
                    ));
                }
                let unit_name = trial["comparability"]["sampling_unit"]
                    .as_str()
                    .unwrap_or("");
                let unit = if is_prospective {
                    attempt["assignment"]["unit_id"].as_str().unwrap_or("")
                } else if unit_name == "attempt" {
                    attempt["attempt_id"].as_str().unwrap_or("")
                } else {
                    attempt["context"][unit_name].as_str().unwrap_or("")
                };
                if unit.is_empty() || !units.insert((treatment, unit.to_string())) {
                    return Err(fail(
                        "evaluation needs independent predeclared sampling units",
                    ));
                }
                let mut measured = None;
                for outcome_ref in &all_outcomes {
                    let (outcome_row, outcome) =
                        self.referenced_record(outcome_ref, "OutcomeRecord").await?;
                    if outcome["attempt_ref"] != *reference {
                        continue;
                    }
                    let Element::Evidence(e) = &outcome_row else {
                        return Err(fail("invalid outcome"));
                    };
                    if e.status == "corrected"
                        || !e.corrected_by.is_empty()
                        || e.observed_at.as_str() > evaluation["cutoff"].as_str().unwrap_or("")
                        || outcome["terminal"] != true
                        || outcome["metric"] != trial["comparability"]["metric"]
                        || outcome["window"] != trial["observation_window"]
                    {
                        return Err(fail(
                            "selected outcome is corrected, intermediate, outside cutoff, metric or window",
                        ));
                    }
                    let principal = self.origin_principal(&outcome_row);
                    if principal.is_empty()
                        || ((!policy.allow_same_principal_observer
                            || !current.allow_same_principal_observer)
                            && principal == self.origin_principal(&attempt_row))
                        || !policy.observers.iter().any(|o| {
                            o.principal_id == principal
                                && Some(o.configuration_digest.as_str())
                                    == outcome["observer_config_digest"].as_str()
                        })
                    {
                        return Err(fail(
                            "outcome instrument lacks protected observer-control eligibility",
                        ));
                    }
                    if measured.is_some() {
                        return Err(fail(
                            "multiple terminal aggregates require an adjudication rule; they are not independent successes",
                        ));
                    }
                    measured = Some(match outcome["outcome_status"].as_str() {
                        Some("success") => 1.0,
                        Some("partial") => outcome["magnitude"].as_f64().unwrap_or(0.0),
                        _ => 0.0,
                    });
                    replay_outcomes.insert(
                        outcome_ref.clone(),
                        json!({
                            "record": outcome,
                            "status": e.status,
                            "corrected_by": e.corrected_by,
                            "principal_id": principal,
                            "observed_at": e.observed_at,
                        }),
                    );
                }
                if (treatment || is_prospective)
                    && measured.is_none()
                    && !missing.contains(reference)
                {
                    return Err(fail("missing attempts must be accounted for explicitly"));
                }
                if measured.is_some() && missing.contains(reference) {
                    return Err(fail("observed attempt cannot also be marked missing"));
                }
                let stratum = attempt["context"]["stratum"]
                    .as_str()
                    .unwrap_or("all")
                    .to_string();
                if trial["comparability"]["strata_weights"]
                    .get(&stratum)
                    .is_none()
                {
                    return Err(fail("attempt stratum was not predeclared"));
                }
                let into = if treatment {
                    &mut samples.treatment
                } else {
                    &mut samples.baseline
                };
                into.entry(stratum)
                    .or_default()
                    .push(measured.unwrap_or(0.0));
                replay_attempts.insert(
                    reference.clone(),
                    json!({"record":attempt,"principal_id":self.origin_principal(&attempt_row)}),
                );
            }
            if replay_outcomes.len() != all_outcomes.len() {
                return Err(fail("evaluation includes unlinked outcomes"));
            }
            // Every eligible enrolled attempt at cutoff appears in the selected or
            // explicitly excluded set. A successful subset cannot be cherry-picked.
            for attempt in activities {
                if let Ok(a) = record(attempt, "AttemptRecord") {
                    if a["trial_ref"] == trial_ref
                        && a["started_at"].as_str().unwrap_or("")
                            <= evaluation["cutoff"].as_str().unwrap_or("")
                        && !selected.contains(&attempt.id().to_string())
                        && a["preconditions_satisfied"] == "yes"
                    {
                        return Err(fail(
                            "eligible assigned attempts cannot be excluded by an author-written reason",
                        ));
                    }
                    if a["trial_ref"] == trial_ref
                        && a["started_at"].as_str().unwrap_or("")
                            <= evaluation["cutoff"].as_str().unwrap_or("")
                        && !selected.contains(&attempt.id().to_string())
                        && !evaluation["excluded_samples"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|e| {
                                e["ref"] == attempt.id().to_string()
                                    && e["reason"].as_str().is_some_and(|s| !s.is_empty())
                            })
                    {
                        return Err(fail("trial attempt omitted without exclusion accounting"));
                    }
                }
            }
            for e in evidence {
                if let Ok(outcome) = record(e, "OutcomeRecord") {
                    if outcome["terminal"] == true
                        && selected.iter().any(|r| outcome["attempt_ref"] == *r)
                        && outcome["metric"] == trial["comparability"]["metric"]
                        && outcome["window"] == trial["observation_window"]
                        && !outcomes.contains(&e.id().to_string())
                        && matches!(e, Element::Evidence(row)
                            if row.status != "corrected"
                                && row.corrected_by.is_empty()
                                && row.observed_at.as_str() <= evaluation["cutoff"].as_str().unwrap_or(""))
                    {
                        return Err(fail(
                            "conflicting terminal observations need a supported adjudication rule",
                        ));
                    }

                    if outcome["terminal"] == true
                        && selected.iter().any(|r| outcome["attempt_ref"] == *r)
                        && outcome["metric"] == trial["comparability"]["metric"]
                        && outcome["window"] == trial["observation_window"]
                        && !outcomes.contains(&e.id().to_string())
                        && !evaluation["excluded_samples"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|x| x["ref"] == e.id().to_string())
                    {
                        return Err(fail(
                            "terminal observation omitted without adjudication accounting",
                        ));
                    }
                }
            }
            let rule = self
                .store
                .artifact_value(&self.cx.space, &trial["rule"])
                .await?;
            let parameters = self
                .store
                .artifact_value(&self.cx.space, &trial["parameters"])
                .await?;
            if !same_json(&replay["rule"], &rule)
                || !same_json(&replay["parameters"], &parameters)
                || !same_json(&replay["trial_record"], &trial)
                || !same_json(&replay["attempts"], &Json::Object(replay_attempts.clone()))
                || !same_json(&replay["outcomes"], &Json::Object(replay_outcomes.clone()))
            {
                return Err(fail(
                    "evaluation replay must retain exact rule, parameters, trial and material inputs",
                ));
            }
            let quota = trial["quota"]
                .as_u64()
                .unwrap_or(2)
                .max(policy.minimum_independent_attempts)
                .max(current.minimum_independent_attempts);
            let comparison = self.store.evaluation_rules.evaluate(&EvaluationInput {
                rule,
                parameters,
                trial: trial.clone(),
                attempts: Json::Object(replay_attempts),
                outcomes: Json::Object(replay_outcomes),
                samples,
                minimum_independent_attempts: quota,
            })?;
            if treatment_selected_count < (quota as usize) && comparison["status"] != "insufficient"
            {
                return Err(fail(
                    "evaluation rule must report insufficient below the independent-attempt quota",
                ));
            }
            if !same_json(&comparison, &evaluation["comparison"]) {
                return Err(fail(
                    "evaluation comparison disagrees with deterministic replay",
                ));
            }
            if promotion
                && (comparison["status"] != "improved"
                    || !comparison["effect"].as_f64().is_some_and(|effect| {
                        effect
                            >= trial["comparability"]["minimum_effect"]
                                .as_f64()
                                .unwrap_or(0.0)
                    }))
            {
                return Err(fail("adoption requires comparable independent improvement"));
            }
            if from == "adopted"
                && to == "adopted"
                && comparison["status"] == "insufficient"
                && (!policy.retain_adoption_on_insufficient
                    || !current.retain_adoption_on_insufficient)
            {
                return Err(fail(
                    "policy does not retain adoption on insufficient monitoring",
                ));
            }
            if from == "revoked"
                && to == "trialed"
                && !self.staged.get(&trial_row.id()).is_some_and(|s| s.is_new)
            {
                let last_revocation = activities
                    .iter()
                    .filter(|a| a.envelope().origin.get("import").is_none())
                    .filter(|a| {
                        record(a, "EvaluationRecord").is_ok_and(|r| {
                            r["to_status"] == "revoked"
                                && same_refs(&r["revision_refs"], &evaluation["revision_refs"])
                        })
                    })
                    .map(|a| *a.envelope().seq)
                    .max()
                    .unwrap_or(0);
                if *trial_row.envelope().seq <= last_revocation {
                    return Err(fail("re-entry requires a trial opened after revocation"));
                }
            }
            let _ = row;
            Ok(())
        })
    }
}
