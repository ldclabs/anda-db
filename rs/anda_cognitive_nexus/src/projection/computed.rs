//! Read-time computed Profile views (Spec §18.2, Profile §6.2 & §7):
//! - `GradingState` on `Skill` Concepts, derived from `current_evaluation` and
//!   `current_revision` over immutable `EvaluationRecord` / `AttemptRecord` /
//!   `OutcomeRecord` elements and verified replay bytes.
//! - Lineage structural fields (`derived_from`, `compiled_from`, `compiled_by`,
//!   `consolidated_to`), derived from completed `Activity` provenance.
//!
//! Neither is ever persisted or exported in a Capsule.

use crate::{
    id::ElementId,
    kql::Context,
    profiles::COGNITIVE_MEMORY_ID,
    schema::{Intent, SymbolKind, lineage_of},
    store::{Element, rows::state},
    term::Endpoint,
};
use anda_kip::{ElementKind, Json, KipError, Map};
use std::{collections::BTreeSet, future::Future, sync::Arc};

const COMPUTED_LINEAGE_NAMES: &[&str] = &[
    "derived_from",
    "compiled_from",
    "compiled_by",
    "consolidated_to",
];

const DERIVED_FROM_SOURCES: &[&str] = &[
    "Event",
    "Experience",
    "ExperienceStep",
    "Insight",
    "Commitment",
    "Watch",
    "Skill",
    "SleepTask",
    "SelfModel",
    "WorkingState",
    "SkillRevision",
];

const COMPILATION_CLASSES: &[&str] = &["skill_compilation", "procedural_consolidation"];

const CONSOLIDATION_CLASSES: &[&str] = &[
    "semantic_consolidation",
    "procedural_consolidation",
    "skill_compilation",
    "experience_formation",
    "reflection",
    "working_state_refresh",
    "self_model_refresh",
];

/// Whether `field` names one of the four computed Profile lineage fields.
pub(crate) fn is_computed_lineage_field(field: &str) -> bool {
    if COMPUTED_LINEAGE_NAMES.contains(&field) {
        return true;
    }
    if !field.starts_with(COGNITIVE_MEMORY_ID) {
        return false;
    }
    let lineage = lineage_of(field);
    COMPUTED_LINEAGE_NAMES
        .iter()
        .any(|name| lineage == format!("{COGNITIVE_MEMORY_ID}/{name}"))
}

fn is_grading_state_key(key: &str) -> bool {
    key.starts_with(COGNITIVE_MEMORY_ID)
        && key.ends_with("/GradingState")
        && lineage_of(key) == format!("{COGNITIVE_MEMORY_ID}/GradingState")
}

/// Removes any computed `GradingState` or lineage structural members from an
/// exported view so Capsules carry only authoritative persisted records (§18.2).
pub(crate) fn strip(view: &mut Json) {
    let mut drop_facets = false;
    if let Some(facets) = view.get_mut("facets").and_then(Json::as_object_mut) {
        facets.retain(|key, _| !is_grading_state_key(key));
        drop_facets = facets.is_empty();
    }
    if drop_facets && let Some(obj) = view.as_object_mut() {
        obj.remove("facets");
    }
    let mut drop_structural = false;
    if let Some(structural) = view.get_mut("structural").and_then(Json::as_object_mut) {
        structural.retain(|key, _| !is_computed_lineage_field(key));
        drop_structural = structural.is_empty();
    }
    if drop_structural && let Some(obj) = view.as_object_mut() {
        obj.remove("structural");
    }
}

fn ref_text(value: &Json) -> Option<&str> {
    value.as_str().or_else(|| value.get("id")?.as_str())
}

fn ref_list(value: &Json) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| ref_text(v).map(str::to_string))
        .collect()
}

fn structural_edge(structural: &Map<String, Json>, local_name: &str) -> Vec<String> {
    structural
        .iter()
        .find(|(key, _)| {
            key.starts_with(COGNITIVE_MEMORY_ID)
                && lineage_of(key) == format!("{COGNITIVE_MEMORY_ID}/{local_name}")
        })
        .map(|(_, val)| ref_list(val))
        .unwrap_or_default()
}

fn profile_facet<'a>(element: &'a Element, local_name: &str) -> Option<&'a Json> {
    element
        .facets()
        .iter()
        .find(|(key, _)| {
            key.starts_with(COGNITIVE_MEMORY_ID)
                && lineage_of(key) == format!("{COGNITIVE_MEMORY_ID}/{local_name}")
        })
        .map(|(_, val)| val)
}

fn profile_concept_type(schema_ref: &str) -> Option<&str> {
    if !schema_ref.starts_with(COGNITIVE_MEMORY_ID) {
        return None;
    }
    let local = schema_ref.rsplit('/').next()?;
    (lineage_of(schema_ref) == format!("{COGNITIVE_MEMORY_ID}/{local}")).then_some(local)
}

/// Read-only computed Profile attachments for a single Concept view.
pub(crate) struct ComputedProfileViews {
    pub grading: Option<(String, Json)>,
    pub structural: Vec<(String, Vec<Json>)>,
}

impl Context<'_> {
    /// Computes read-only `GradingState` and lineage structural fields for an
    /// admitted Profile Concept view.
    pub(crate) fn compute_profile_views(
        &mut self,
        element: &Element,
    ) -> impl Future<Output = Result<Option<ComputedProfileViews>, KipError>> + Send {
        let element = element.clone();
        Box::pin(async move {
            let Element::Concept(concept) = &element else {
                return Ok(None);
            };
            let id = element.id();
            let Some(type_local) = profile_concept_type(&concept.schema_ref) else {
                return Ok(None);
            };

            let grading = if type_local == "Skill" {
                self.compute_grading_state(&concept.structural).await?
            } else {
                None
            };

            let mut computed_structural: Vec<(String, Vec<Json>)> = Vec::new();
            if DERIVED_FROM_SOURCES.contains(&type_local) {
                let (derived, compiled_from, compiled_by) = self
                    .compute_producing_lineage(id, matches!(type_local, "Skill" | "SkillRevision"))
                    .await?;
                if !derived.is_empty()
                    && let Some(sym) =
                        self.resolve_profile_symbol(SymbolKind::StructuralField, "derived_from")
                {
                    computed_structural.push((sym, derived));
                }
                if !compiled_from.is_empty()
                    && let Some(sym) =
                        self.resolve_profile_symbol(SymbolKind::StructuralField, "compiled_from")
                {
                    computed_structural.push((sym, compiled_from));
                }
                if !compiled_by.is_empty()
                    && let Some(sym) =
                        self.resolve_profile_symbol(SymbolKind::StructuralField, "compiled_by")
                {
                    computed_structural.push((sym, compiled_by));
                }
            }

            if matches!(type_local, "Event" | "Experience") {
                let consolidated = self.compute_consolidated_to(id).await?;
                if !consolidated.is_empty()
                    && let Some(sym) =
                        self.resolve_profile_symbol(SymbolKind::StructuralField, "consolidated_to")
                {
                    computed_structural.push((sym, consolidated));
                }
            }

            if grading.is_none() && computed_structural.is_empty() {
                return Ok(None);
            }

            let grading_entry = grading.and_then(|val| {
                self.resolve_profile_symbol(SymbolKind::Facet, "GradingState")
                    .map(|sym| (sym, val))
            });

            if grading_entry.is_none() && computed_structural.is_empty() {
                return Ok(None);
            }

            Ok(Some(ComputedProfileViews {
                grading: grading_entry,
                structural: computed_structural,
            }))
        })
    }

    fn resolve_profile_symbol(&self, kind: SymbolKind, local: &str) -> Option<String> {
        let pkg = self.env.package_ref(COGNITIVE_MEMORY_ID, Intent::Read)?;
        let qualified = format!("{pkg}/{local}");
        self.env
            .resolve_symbol(kind, &qualified, Intent::Read)
            .ok()
            .map(|sym| sym.to_string())
    }

    async fn raw_element_at_coordinate(&self, id: ElementId) -> Result<Option<Element>, KipError> {
        let row = match self.as_of {
            Some(seq) => self.store.element_at(&self.space, id, seq).await?,
            None => self.store.find_element(id).await?,
        };
        Ok(row.filter(|el| el.space() == self.space && el.state() != state::PURGED))
    }

    /// Loads an element at this read's coordinate, reusing `self.loaded` /
    /// `self.visibility` when already populated (e.g. historical `AS OF` scans).
    /// Returns `(element, can_read_schema_ref, fully_readable)`.
    async fn visible_at_coordinate(
        &self,
        id: ElementId,
    ) -> Result<Option<(Arc<Element>, bool, bool)>, KipError> {
        if let Some(cached) = self.cached_loaded(id) {
            let Some(el) =
                cached.filter(|el| el.space() == self.space && el.state() != state::PURGED)
            else {
                return Ok(None);
            };
            let Some(v) = self.cached_visibility(id) else {
                return Ok(None);
            };
            let full = v.content && v.constraints.fields.is_empty();
            let schema_readable =
                full || (v.content && v.constraints.fields.iter().any(|f| f == "schema_ref"));
            return Ok(Some((Arc::clone(el), schema_readable, full)));
        }
        let Some(el) = self.raw_element_at_coordinate(id).await? else {
            return Ok(None);
        };
        let Some(v) = self.authority.may_read(&el, self.auth) else {
            return Ok(None);
        };
        let full = v.content && v.constraints.fields.is_empty();
        let schema_readable =
            full || (v.content && v.constraints.fields.iter().any(|f| f == "schema_ref"));
        Ok(Some((Arc::new(el), schema_readable, full)))
    }

    async fn readable_at_coordinate(
        &self,
        id: ElementId,
    ) -> Result<Option<Arc<Element>>, KipError> {
        Ok(self
            .visible_at_coordinate(id)
            .await?
            .filter(|(_, _, full)| *full)
            .map(|(el, _, _)| el))
    }

    async fn compute_grading_state(
        &mut self,
        structural: &Map<String, Json>,
    ) -> Result<Option<Json>, KipError> {
        let revs = structural_edge(structural, "current_revision");
        let evals = structural_edge(structural, "current_evaluation");
        if revs.len() != 1 || evals.len() != 1 {
            return Ok(None);
        }
        let rev_id = &revs[0];
        let Ok(eval_eid) = evals[0].parse::<ElementId>() else {
            return Ok(None);
        };
        let Some(eval_el) = self.readable_at_coordinate(eval_eid).await? else {
            return Ok(None);
        };
        if eval_el.state() != state::ACTIVE || !eval_el.envelope().origin["import"].is_null() {
            return Ok(None);
        }
        let Element::Activity(eval_act) = eval_el.as_ref() else {
            return Ok(None);
        };
        if eval_act.activity_class != "lifecycle_verdict" || eval_act.status != "completed" {
            return Ok(None);
        }
        let Some(evaluation) = profile_facet(&eval_el, "EvaluationRecord").cloned() else {
            return Ok(None);
        };
        if !ref_list(&evaluation["revision_refs"]).contains(rev_id) {
            return Ok(None);
        }
        if self
            .store
            .artifact_value(&self.space, &evaluation["replay_artifact"])
            .await
            .is_err()
        {
            return Ok(None);
        }

        let mut sampling_unit = String::from("attempt");
        let mut is_prospective = false;
        if let Some(trial_ref) = evaluation["trial_ref"].as_str() {
            let Ok(trial_eid) = trial_ref.parse::<ElementId>() else {
                return Ok(None);
            };
            let Some(trial_el) = self.readable_at_coordinate(trial_eid).await? else {
                return Ok(None);
            };
            if trial_el.state() != state::ACTIVE {
                return Ok(None);
            }
            let Some(trial) = profile_facet(&trial_el, "TrialRecord") else {
                return Ok(None);
            };
            is_prospective = trial["baseline_mode"].as_str() == Some("prospective");
            if let Some(su) = trial["comparability"]["sampling_unit"].as_str()
                && !su.is_empty()
            {
                sampling_unit = su.to_string();
            }
        }

        let outcome_refs = ref_list(&evaluation["outcome_refs"]);
        let mut loaded_outcomes: Vec<Json> = Vec::with_capacity(outcome_refs.len());
        for oref in &outcome_refs {
            let Ok(oeid) = oref.parse::<ElementId>() else {
                return Ok(None);
            };
            let Some(oel) = self.readable_at_coordinate(oeid).await? else {
                return Ok(None);
            };
            if !oel.envelope().origin["import"].is_null() {
                return Ok(None);
            }
            if let Some(orec) = profile_facet(&oel, "OutcomeRecord") {
                loaded_outcomes.push(orec.clone());
            }
        }

        let mut seen_units = BTreeSet::new();
        let mut graded_count: u64 = 0;
        let mut success_count: u64 = 0;
        let mut failure_count: u64 = 0;

        for aref in ref_list(&evaluation["attempt_refs"]) {
            let Ok(aeid) = aref.parse::<ElementId>() else {
                return Ok(None);
            };
            let Some(ael) = self.readable_at_coordinate(aeid).await? else {
                return Ok(None);
            };
            let Some(attempt) = profile_facet(&ael, "AttemptRecord") else {
                return Ok(None);
            };
            if is_prospective && attempt["assignment"]["arm"].as_str() == Some("control") {
                continue;
            }
            if !ref_list(&attempt["applied_revisions"]).contains(rev_id) {
                continue;
            }
            let unit = if let Some(u) = attempt["assignment"]["unit_id"]
                .as_str()
                .filter(|s| !s.is_empty())
            {
                u.to_string()
            } else if sampling_unit == "attempt" {
                attempt["attempt_id"].as_str().unwrap_or(&aref).to_string()
            } else {
                attempt["context"][&sampling_unit]
                    .as_str()
                    .unwrap_or(&aref)
                    .to_string()
            };
            if !seen_units.insert(unit) {
                continue;
            }
            graded_count += 1;
            let statuses: BTreeSet<&str> = loaded_outcomes
                .iter()
                .filter(|o| {
                    o["attempt_ref"].as_str() == Some(aref.as_str()) && o["terminal"] == true
                })
                .filter_map(|o| o["outcome_status"].as_str())
                .collect();
            if statuses.len() == 1 {
                match *statuses.iter().next().unwrap() {
                    "success" => success_count += 1,
                    "failure" => failure_count += 1,
                    _ => {}
                }
            }
        }

        let last_verdict_at = evaluation["cutoff"]
            .as_str()
            .map(|s| Json::String(s.to_string()))
            .unwrap_or(Json::Null);

        Ok(Some(serde_json::json!({
            "revision_ref": rev_id,
            "evaluation_ref": eval_eid.to_string(),
            "success_count": success_count,
            "failure_count": failure_count,
            "graded_count": graded_count,
            "last_verdict_at": last_verdict_at,
        })))
    }

    async fn candidate_activities_for_output(
        &mut self,
        target: ElementId,
    ) -> Result<Vec<ElementId>, KipError> {
        if self.as_of.is_some() {
            let mut ids = self.candidates(ElementKind::Activity, None).await?;
            ids.sort();
            return Ok(ids);
        }
        let key = Endpoint::Local(target).key();
        let mut ids = self.store.activities_with_output(&self.space, &key).await?;
        self.charge(ids.len())?;
        ids.sort();
        Ok(ids)
    }

    async fn candidate_activities_for_input(
        &mut self,
        source: ElementId,
    ) -> Result<Vec<ElementId>, KipError> {
        if self.as_of.is_some() {
            let mut ids = self.candidates(ElementKind::Activity, None).await?;
            ids.sort();
            return Ok(ids);
        }
        let key = Endpoint::Local(source).key();
        let mut ids = self.store.activities_with_input(&self.space, &key).await?;
        self.charge(ids.len())?;
        ids.sort();
        Ok(ids)
    }

    async fn compute_producing_lineage(
        &mut self,
        target: ElementId,
        include_compilation: bool,
    ) -> Result<(Vec<Json>, Vec<Json>, Vec<Json>), KipError> {
        let target_str = target.to_string();
        let act_ids = self.candidate_activities_for_output(target).await?;
        let mut derived_seen = BTreeSet::new();
        let mut derived = Vec::new();
        let mut compiled_from_seen = BTreeSet::new();
        let mut compiled_from = Vec::new();
        let mut latest_compiler: Option<(u64, ElementId)> = None;

        for act_id in act_ids {
            let Some(act_el) = self.readable_at_coordinate(act_id).await? else {
                continue;
            };
            if act_el.state() != state::ACTIVE {
                continue;
            }
            let Element::Activity(act) = act_el.as_ref() else {
                continue;
            };
            if act.status != "completed"
                || !act
                    .outputs
                    .iter()
                    .any(|o| ref_text(o) == Some(target_str.as_str()))
            {
                continue;
            }
            let is_compiler =
                include_compilation && COMPILATION_CLASSES.contains(&act.activity_class.as_str());
            if is_compiler {
                let candidate = (*act_el.envelope().seq, act_id);
                if latest_compiler.is_none_or(|prev| candidate >= prev) {
                    latest_compiler = Some(candidate);
                }
            }
            for input_val in &act.inputs {
                let Some(inp_str) = ref_text(input_val) else {
                    continue;
                };
                let Ok(inp_id) = inp_str.parse::<ElementId>() else {
                    continue;
                };
                let Some((inp_el, schema_readable, _)) = self.visible_at_coordinate(inp_id).await?
                else {
                    continue;
                };
                if derived_seen.insert(inp_id) {
                    derived.push(serde_json::json!({ "id": inp_id.to_string() }));
                }
                if is_compiler
                    && schema_readable
                    && let Element::Concept(inp_c) = inp_el.as_ref()
                    && profile_concept_type(&inp_c.schema_ref) == Some("Experience")
                    && compiled_from_seen.insert(inp_id)
                {
                    compiled_from.push(serde_json::json!({ "id": inp_id.to_string() }));
                }
            }
        }

        let compiled_by = match latest_compiler {
            Some((_, act_id)) => vec![serde_json::json!({ "id": act_id.to_string() })],
            None => Vec::new(),
        };
        Ok((derived, compiled_from, compiled_by))
    }

    async fn compute_consolidated_to(&mut self, source: ElementId) -> Result<Vec<Json>, KipError> {
        let source_str = source.to_string();
        let act_ids = self.candidate_activities_for_input(source).await?;
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for act_id in act_ids {
            let Some(act_el) = self.readable_at_coordinate(act_id).await? else {
                continue;
            };
            if act_el.state() != state::ACTIVE {
                continue;
            }
            let Element::Activity(act) = act_el.as_ref() else {
                continue;
            };
            if act.status != "completed"
                || !CONSOLIDATION_CLASSES.contains(&act.activity_class.as_str())
                || !act
                    .inputs
                    .iter()
                    .any(|i| ref_text(i) == Some(source_str.as_str()))
            {
                continue;
            }
            for out_val in &act.outputs {
                let Some(out_str) = ref_text(out_val) else {
                    continue;
                };
                let Ok(out_id) = out_str.parse::<ElementId>() else {
                    continue;
                };
                if out_id.kind != ElementKind::Concept {
                    continue;
                }
                if self.visible_at_coordinate(out_id).await?.is_some() && seen.insert(out_id) {
                    out.push(serde_json::json!({ "id": out_id.to_string() }));
                }
            }
        }
        Ok(out)
    }
}
