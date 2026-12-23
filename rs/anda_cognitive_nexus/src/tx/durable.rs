use super::cognitive::facet;
use super::*;

impl Transaction {
    /// The provenance edges touching one element, each `(source, dependent)`:
    /// the ones it owns and the ones other elements own towards it, stored or
    /// staged here.
    fn erasure_edges_of(
        &self,
        id: ElementId,
    ) -> impl Future<Output = Result<BTreeSet<(String, String)>, KipError>> + Send {
        Box::pin(async move {
            let mut rows = self.store.referring_elements(&self.cx.space, id).await?;
            rows.extend(self.store.find_element(id).await?);
            let mut edges = BTreeSet::new();
            for row in rows.iter().chain(self.staged.values().map(|s| &s.row)) {
                collect_erasure_edges(row, &mut edges);
            }
            let id = id.to_string();
            edges.retain(|(source, dependent)| *source == id || *dependent == id);
            Ok(edges)
        })
    }

    /// The edges earlier purges kept, as source to dependents.
    fn recorded_erasure_edges(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<String, Vec<String>>, KipError>> + Send {
        Box::pin(async move {
            let mut edges: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for row in self
                .store
                .control_records_of_kind(&self.cx.space, "erasure")
                .await?
            {
                for edge in row.value["edges"].as_array().into_iter().flatten() {
                    if let (Some(source), Some(dependent)) = (edge[0].as_str(), edge[1].as_str()) {
                        edges
                            .entry(source.to_string())
                            .or_default()
                            .push(dependent.to_string());
                    }
                }
            }
            Ok(edges)
        })
    }

    /// Keep only non-content edges crossing a purged node. Otherwise deleting a
    /// producing Activity could hide a still-retained summary from later erasure.
    pub(crate) fn capture_erasure_edges(
        &mut self,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let roots = self.erased();
            if roots.is_empty() {
                return Ok(());
            }
            let mut edges = BTreeSet::new();
            for root in roots {
                edges.extend(self.erasure_edges_of(root).await?);
            }
            let key = format!("erasure_edges/{}", self.cx.tx_id);
            self.control_effects.push(ControlRecordRow {
                _id: 0,
                record_id: key.clone(),
                space: self.cx.space.clone(),
                key,
                seq: self.cx.seq,
                version: 1,
                kind: "erasure".into(),
                value: serde_json::json!({"edges":edges}),
                origin: self.cx.origin.clone(),
            });
            Ok(())
        })
    }

    /// The elements this transaction erases, whole or by payload.
    fn erased(&self) -> BTreeSet<ElementId> {
        self.purges
            .keys()
            .chain(self.payload_purges.keys())
            .copied()
            .collect()
    }

    pub(crate) fn artifact_erasure_replacements(
        &self,
    ) -> impl Future<Output = Result<Vec<ControlRecordRow>, KipError>> + Send {
        Box::pin(async move {
            let erased: BTreeSet<String> = self.erased().iter().map(ElementId::to_string).collect();
            if erased.is_empty() {
                return Ok(vec![]);
            }
            let mut replacements = vec![];
            for mut row in self
                .store
                .control_records_of_kind(&self.cx.space, "artifact")
                .await?
            {
                if row.value["state"] == "available"
                    && row.value["source_refs"].as_array().is_some_and(|refs| {
                        refs.iter()
                            .any(|r| r.as_str().is_some_and(|r| erased.contains(r)))
                    })
                {
                    row.value.as_object_mut().unwrap().remove("content");
                    row.value["state"] = serde_json::json!("erased");
                    replacements.push(row);
                }
            }
            Ok(replacements)
        })
    }

    pub(crate) fn validate_erasure(&self) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            for staged in self.staged.values().filter(|s| s.changed) {
                if let Some(plan) = facet(&staged.row, "ErasurePlan") {
                    self.validate_erasure_plan(plan).await?;
                }
            }
            Ok(())
        })
    }

    pub(crate) fn validate_erasure_plan(
        &self,
        plan: &Json,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            crate::schema::contracts::validate_value(
                &serde_json::json!({"$ref":"urn:kip:2.0:schema:cognitive-records#/$defs/ErasurePlan"}),
                plan,
            )?;
            if plan["status"] == "completed" && plan["scope"] == "semantic_forgetting" {
                let mut pending: Vec<String> = plan["source_event_refs"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Json::as_str)
                    .map(str::to_string)
                    .collect();
                if pending.is_empty() {
                    return Err(KipError::constraint_violation(
                        "semantic erasure completion requires explicit source roots",
                    ));
                }
                let recorded = self.recorded_erasure_edges().await?;
                let mut seen = BTreeSet::new();
                while let Some(id) = pending.pop() {
                    if !seen.insert(id.clone()) {
                        continue;
                    }
                    let element: ElementId = id.parse()?;
                    if self.final_element(element).await?.state() != state::PURGED {
                        return Err(KipError::constraint_violation(
                            "semantic erasure cannot complete while an owned dependent remains",
                        ));
                    }
                    pending.extend(recorded.get(&id).into_iter().flatten().cloned());
                    pending.extend(
                        self.erasure_edges_of(element)
                            .await?
                            .into_iter()
                            .filter(|(source, _)| *source == id)
                            .map(|(_, dependent)| dependent),
                    );
                }
            }
            let mut replacements: Option<Vec<ControlRecordRow>> = None;
            for target in plan["targets"].as_array().into_iter().flatten() {
                if target["state"] != "erased" {
                    continue;
                }
                let reference = target["ref"].as_str().unwrap_or("");
                let erased = match target["surface"].as_str() {
                    Some("element" | "summary" | "index" | "cache") => {
                        self.final_element(reference.parse()?).await?.state() == state::PURGED
                    }
                    Some("payload") => {
                        let element = self.final_element(reference.parse()?).await?;
                        matches!(&element, Element::Evidence(row)
                            if row.payload_mode == PAYLOAD_PURGED || row.state == state::PURGED)
                    }
                    Some("replay" | "blob") => {
                        let key = format!("artifact/{reference}");
                        if self
                            .store
                            .control_at(&self.cx.space, &key, u64::MAX)
                            .await?
                            .is_some_and(|row| row.value["state"] == "erased")
                        {
                            true
                        } else {
                            if replacements.is_none() {
                                replacements = Some(self.artifact_erasure_replacements().await?);
                            }
                            replacements
                                .as_ref()
                                .is_some_and(|rows| rows.iter().any(|r| r.key == key))
                        }
                    }
                    Some("exposure") => self.store.exposure_count(reference).await? == 0,
                    // Backend backups need their own verified deletion receipt;
                    // a model-authored plan is not such a receipt.
                    _ => false,
                };
                if !erased {
                    return Err(KipError::constraint_violation(
                        "ErasurePlan cannot complete while a target is retained, held or lacks verified erasure coverage",
                    ));
                }
            }
            Ok(())
        })
    }

    pub(crate) fn validate_durable(&mut self) -> Result<(), KipError> {
        // §57.8: a repair record is written only by the protected repair, so
        // an author-created Activity of that class, or one carrying its Facet,
        // cannot pass for one. A Capsule import carries another Brain's repair
        // history; it invalidates nothing here, so it is not refused.
        let importing = self.cx.origin.get("import").is_some();
        for (id, staged) in &self.staged {
            if !importing
                && staged.changed
                && let Element::Activity(row) = &staged.row
                && (row.activity_class == crate::repair::REPAIR_CLASS
                    || row
                        .facets
                        .keys()
                        .any(|name| name.ends_with(&format!("/{}", crate::repair::REPAIR_FACET))))
                && !self.authorized_recording_repairs.contains(id)
            {
                return Err(KipError::not_authorized(
                    "recording_repair records are written only by the protected recording repair (§57.8)",
                ));
            }
        }
        for (id, staged) in &self.staged {
            if staged.is_new
                && let Element::Activity(row) = &staged.row
                && row.client_key.starts_with("watch_fire:")
                && !self.authorized_watch_fires.contains(id)
            {
                return Err(KipError::not_authorized(
                    "watch_fire client keys are reserved for protected Watch advancement",
                ));
            }
        }
        for staged in self.staged.values_mut() {
            let Element::Concept(row) = &mut staged.row else {
                continue;
            };
            if row.schema_ref == cognitive_memory!("SleepTask")
                && let Some(lease) = row.facets.get_mut(cognitive_memory!("LeaseState"))
            {
                lease["expires_at"] = Json::String(crate::time::normalize(
                    lease["expires_at"].as_str().unwrap_or(""),
                    "lease expires_at",
                )?);
            }
        }
        for (id, s) in &self.staged {
            if !s.changed || s.op == ChangeOp::Purge {
                continue;
            }
            let Element::Concept(row) = &s.row else {
                continue;
            };
            if row.schema_ref == cognitive_memory!("SleepTask") {
                self.require_changed_guards(*id, s)?;
                let before_lease = s.before.as_ref().and_then(|r| facet(r, "LeaseState"));
                let after_lease = facet(&s.row, "LeaseState");
                anda_kip::cognitive::validate_lease_transition(
                    s.before
                        .as_ref()
                        .and_then(|before| attribute(before, "status").as_str())
                        .unwrap_or("pending"),
                    row.attributes
                        .get("status")
                        .and_then(Json::as_str)
                        .unwrap_or(""),
                    before_lease,
                    after_lease,
                    &self.auth.principal_id,
                    &self.cx.at,
                )?;
            }
            if row.schema_ref == cognitive_memory!("Watch") {
                self.require_changed_guards(*id, s)?;
                let old = s.before.as_ref().and_then(|r| facet(r, "WatchState"));
                let new = facet(&s.row, "WatchState");
                let before_status = s
                    .before
                    .as_ref()
                    .and_then(|before| attribute(before, "status").as_str());
                let after_status = row
                    .attributes
                    .get("status")
                    .and_then(Json::as_str)
                    .unwrap_or("");
                if s.before.is_none() && (after_status != "disarmed" || new.is_some()) {
                    return Err(KipError::constraint_violation(
                        "a new Watch must be disarmed without WatchState",
                    ));
                }
                if before_status.is_some_and(|old| old != after_status)
                    && !self.authorized_watch_updates.contains(id)
                {
                    return Err(KipError::not_authorized(
                        "Watch status is updated by the protected arm/advance binding",
                    ));
                }
                if new.is_none()
                    && (old.is_some()
                        || row.attributes.get("status") == Some(&Json::String("armed".into())))
                {
                    return Err(KipError::constraint_violation(
                        "armed Watch requires a persisted WatchState",
                    ));
                }
                if let Some(new) = new {
                    if !self.authorized_watch_updates.contains(id)
                        && let Some(before) = &s.before
                        && ["watch_class", "due_at"].iter().any(|field| {
                            attribute(before, field)
                                != row.attributes.get(*field).unwrap_or(&Json::Null)
                        })
                    {
                        return Err(KipError::not_authorized(
                            "changing an armed Watch deadline/class requires a protected new generation",
                        ));
                    }
                    if new["condition_digest"].as_str()
                        != Some(
                            crate::schema::contracts::digest(
                                row.attributes.get("condition").unwrap_or(&Json::Null),
                            )?
                            .as_str(),
                        )
                    {
                        return Err(KipError::constraint_violation(
                            "Watch condition digest mismatch",
                        ));
                    }
                    if old != Some(new) && !self.authorized_watch_updates.contains(id) {
                        return Err(KipError::not_authorized(
                            "WatchState is updated by the protected arm/advance binding",
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// The provenance edges one element owns. An erasure plan names the elements
/// it covers without depending on them.
fn collect_erasure_edges(row: &Element, edges: &mut BTreeSet<(String, String)>) {
    if facet(row, "ErasurePlan").is_some() {
        return;
    }
    let id = row.id().to_string();
    if let Element::Activity(activity) = row {
        // A `DependencyBasis` pin is always one of the inputs.
        for input in activity.inputs.iter().filter_map(element_reference) {
            edges.insert((input.to_string(), id.clone()));
        }
        for output in activity.outputs.iter().filter_map(element_reference) {
            edges.insert((id.clone(), output.to_string()));
        }
    } else {
        for source in row.references() {
            edges.insert((source.to_string(), id.clone()));
        }
    }
}

/// One attribute of a Concept as its view carries it; null for anything else.
pub(super) fn attribute<'a>(element: &'a Element, name: &str) -> &'a Json {
    const NULL: &Json = &Json::Null;
    match element {
        Element::Concept(row) => row.attributes.get(name).unwrap_or(NULL),
        _ => NULL,
    }
}
