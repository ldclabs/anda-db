//! Read-time dependency validity. Stored cognition is never rewritten by this check.
use super::Policy;
use crate::{
    governance::{Permission, ResourceContext},
    id::ElementId,
    kql::Context,
    store::{Element, rows::state},
};
use anda_kip::{Command, ElementKind, Json, KipError};

#[derive(Default)]
struct Validity {
    // 0=current, 1=needs_review, 2=unverifiable. Reasons reveal no hidden refs/counts.
    state: u8,
    reasons: Vec<String>,
    next: Option<String>,
}
impl Validity {
    fn issue(state: u8, reason: &str) -> Self {
        Self {
            state,
            reasons: vec![reason.into()],
            next: None,
        }
    }
    fn absorb(&mut self, other: Self) {
        self.state = self.state.max(other.state);
        self.reasons.extend(other.reasons);
        self.next = self.next.iter().chain(other.next.iter()).min().cloned();
    }
}

impl Context<'_> {
    pub(crate) async fn dependency_validity(
        &mut self,
        element: &Element,
        policy: &Policy,
        at: &str,
    ) -> Result<Json, KipError> {
        if policy.trust_version == "unavailable" {
            return Ok(serde_json::json!({
                "status": "unverifiable",
                "action_eligible": false,
                "reasons": ["historical projection control state unavailable"],
                "basis": self.projection_basis(policy,at,None),
            }));
        }
        let cache_key = crate::schema::contracts::digest(&serde_json::json!([
            element.id().to_string(),
            element.version(),
            self.pinned_seq,
            policy,
            at,
        ]))?;
        if let Some(value) = self.dependency_cache.get(&cache_key) {
            return Ok(value.clone());
        }
        let mut result = self
            .check_dependencies(element, policy, at, &mut Vec::new())
            .await?;
        result.reasons.sort();
        result.reasons.dedup();
        let value = serde_json::json!({
            "status": (["current", "needs_review", "unverifiable"][result.state as usize]),
            "action_eligible": result.state == 0,
            "reasons": result.reasons,
            "basis": self.projection_basis(policy, at, result.next),
        });
        self.dependency_cache.insert(cache_key, value.clone());
        Ok(value)
    }

    async fn check_dependencies(
        &mut self,
        element: &Element,
        policy: &Policy,
        at: &str,
        path: &mut Vec<ElementId>,
    ) -> Result<Validity, KipError> {
        let id = element.id();
        if path.contains(&id) || path.len() >= 64 {
            return Ok(Validity::issue(2, "dependency cycle or traversal limit"));
        }
        let Some(visibility) = self
            .authority
            .may_read(element, self.auth)
            .filter(|v| v.content)
        else {
            return Ok(Validity::issue(2, "dependency source unavailable"));
        };
        // A masked source cannot establish that the actor may inspect all of a
        // pin's prerequisites. Do not turn masked fields into a positive check.
        if !visibility.constraints.fields.is_empty() {
            return Ok(Validity::issue(2, "dependency source is field-restricted"));
        }
        if element.state() != state::ACTIVE && element.state() != state::MERGED {
            return Ok(Validity::issue(1, "dependency lifecycle changed"));
        }
        if crate::repair::is_invalidated(element) {
            return Ok(Validity::issue(1, "dependency extraction repaired"));
        }
        let mut result = Validity::default();
        match element {
            Element::Evidence(row) if row.status == "corrected" => {
                return Ok(Validity::issue(1, "dependency evidence corrected"));
            }
            Element::Assertion(row) => {
                // Its own written interval, with a missing `from` read as
                // {latest: asserted_at} (§25.2); `expired` is computed (§14.3).
                let timed = super::world::Timed::new(row, id, String::new());
                if !matches!(row.status.as_str(), "active" | "expired")
                    || timed.place(at) == super::world::Placement::Outside
                {
                    return Ok(Validity::issue(1, "dependency no longer eligible"));
                }
                result.next = timed.boundaries_after(at).min().map(str::to_string);
            }
            _ => {}
        }
        if self
            .store
            .control_at(
                &self.space,
                &format!("identity_review/{id}"),
                self.pinned_seq,
            )
            .await?
            .is_some()
        {
            return Ok(Validity::issue(
                1,
                "identity interpretation requires review",
            ));
        }
        if !crate::schema::contracts::is_derived(element) {
            return Ok(result);
        }
        let mut producer = None;
        let ids = self
            .candidates(
                ElementKind::Activity,
                Some(crate::store::eq_fields(&[
                    ("space", anda_db_schema::Fv::Text(self.space.clone())),
                    (
                        "output_keys",
                        anda_db_schema::Fv::Text(crate::term::Endpoint::Local(id).key()),
                    ),
                ])),
            )
            .await?;
        self.charge(ids.len())?;
        for aid in ids {
            let Some(loaded) = self.load_unattached(aid).await? else {
                continue;
            };
            let Element::Activity(row) = loaded.as_ref() else {
                continue;
            };
            if !self
                .authority
                .may_read(&loaded, self.auth)
                .is_some_and(|v| v.content)
            {
                continue;
            }
            if row.activity_class != "dependency_validation"
                && row.created_tx != *element.envelope().created_tx
                && row.updated_tx != *element.envelope().updated_tx
            {
                continue; // A retrospective audit is not the producing computation.
            }
            if row.status != "completed" || row.state != state::ACTIVE {
                continue;
            }
            if row.origin["_kip_runtime"]["output_versions"][id.to_string()].as_u64()
                != Some(element.version())
            {
                continue;
            }
            if !row
                .outputs
                .iter()
                .any(|r| crate::term::reference_text(r) == Some(id.to_string().as_str()))
            {
                continue;
            }
            if let Some((_, basis)) = row
                .facets
                .iter()
                .find(|(name, _)| name.ends_with("/DependencyBasis"))
                && producer.as_ref().is_none_or(|(seq, _)| row.seq > *seq)
            {
                producer = Some((row.seq, basis.clone()));
            }
        }
        let Some((_, contract)) = producer else {
            return Ok(Validity::issue(
                2,
                "exact producing DependencyBasis unavailable",
            ));
        };
        if crate::schema::contracts::validate_value(
            &serde_json::json!({
                "$ref": "urn:kip:2.0:schema:cognitive-records#/$defs/DependencyBasis",
            }),
            &contract,
        )
        .is_err()
        {
            return Ok(Validity::issue(2, "dependency contract is invalid"));
        }
        let basis = serde_json::to_value(self.projection_basis(policy, at, None)).unwrap();
        for coordinate in [
            "schema_environment_version",
            "identity_version",
            "policy",
            "trust_version",
            "purpose",
            "risk",
        ] {
            if contract["policy_basis"][coordinate] != basis[coordinate] {
                result.absorb(Validity::issue(1, "dependency computation policy changed"));
            }
        }
        if let Some(contexts) = contract["policy_basis"]["context_refs"].as_array()
            && !contexts.iter().all(|c| {
                basis["context_refs"]
                    .as_array()
                    .is_some_and(|refs| refs.contains(c))
            })
        {
            result.absorb(Validity::issue(1, "dependency context mismatch"));
        }
        // What the derivation admitted, this read has to admit too: otherwise a
        // conclusion over imports or hypotheses reads as one without them
        // (§21.12).
        if let Some(admitted) = contract["policy_basis"]["include"].as_array()
            && !admitted.iter().all(|option| {
                basis["include"]
                    .as_array()
                    .is_some_and(|options| options.contains(option))
            })
        {
            result.absorb(Validity::issue(
                1,
                "dependency admits claims this read leaves out",
            ));
        }
        if let Some(boundary) = contract["policy_basis"]["next_invalid_at"].as_str() {
            match crate::time::normalize(boundary, "next_invalid_at") {
                Ok(normalized) if at >= normalized.as_str() => {
                    result.absorb(Validity::issue(1, "dependency temporal boundary passed"));
                }
                Ok(normalized) => {
                    result.next = result
                        .next
                        .iter()
                        .chain(std::iter::once(&normalized))
                        .min()
                        .cloned();
                }
                Err(_) => {
                    result.absorb(Validity::issue(2, "dependency temporal boundary invalid"));
                }
            }
        }
        let has_non_context_group =
            crate::schema::contracts::pin_groups(&contract).any(|(group, mut pins)| {
                group["role"].as_str() != Some("context") && pins.next().is_some()
            });
        let queries = contract["queries"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if !has_non_context_group && queries.is_empty() {
            return Ok(Validity::issue(
                2,
                "dependency contract has no verifiable premises",
            ));
        }
        path.push(id);
        for (group, pins) in crate::schema::contracts::pin_groups(&contract) {
            let mut members = Vec::new();
            for pin in pins {
                let source = pin["id"]
                    .as_str()
                    .and_then(|id| id.parse::<ElementId>().ok());
                let Some(source) = source else {
                    members.push(Validity::issue(2, "dependency source unavailable"));
                    continue;
                };
                let Some(row) = self.load_unattached(source).await? else {
                    members.push(Validity::issue(2, "dependency source unavailable"));
                    continue;
                };
                if !self
                    .authority
                    .may_read(&row, self.auth)
                    .is_some_and(|v| v.content)
                {
                    members.push(Validity::issue(2, "dependency source unavailable"));
                    continue;
                }
                if !crate::schema::contracts::pin_holds(pin, &row) {
                    members.push(Validity::issue(1, "dependency source version changed"));
                } else {
                    members.push(Box::pin(self.check_dependencies(&row, policy, at, path)).await?);
                }
            }
            match group["role"].as_str() {
                Some("context") => {
                    if members.iter().any(|m| m.state != 0) {
                        result.reasons.push("context dependency changed".into());
                    }
                }
                Some("any_of") if members.iter().any(|m| m.state == 0) => {
                    for member in members.into_iter().filter(|m| m.state == 0) {
                        result.absorb(member);
                    }
                }
                _ => {
                    for member in members {
                        result.absorb(member);
                    }
                }
            }
        }
        for qpin in queries {
            result.absorb(Box::pin(self.check_query_dependency(qpin, &basis, policy, at)).await?);
        }
        path.pop();
        Ok(result)
    }

    async fn check_query_dependency(
        &mut self,
        qpin: &Json,
        basis: &Json,
        policy: &Policy,
        at: &str,
    ) -> Result<Validity, KipError> {
        if qpin["authorization_view"] != basis["authorization_view"] {
            return Ok(Validity::issue(
                2,
                "query dependency authorization view mismatch",
            ));
        }
        let (Some(selector_ref), Some(selector_digest), Some(expected_digest), Some(expectation)) = (
            qpin["selector"]["artifact_ref"].as_str(),
            qpin["selector"]["content_digest"].as_str(),
            qpin["result_digest"].as_str(),
            qpin["expectation"].as_str(),
        ) else {
            return Ok(Validity::issue(2, "query dependency contract incomplete"));
        };
        let Some(artifact) = self
            .store
            .control_at(
                &self.space,
                &format!("artifact/{selector_ref}"),
                self.pinned_seq,
            )
            .await?
        else {
            return Ok(Validity::issue(2, "query dependency selector unavailable"));
        };
        if artifact.value["state"] != "available"
            || artifact.value["content_digest"].as_str() != Some(selector_digest)
        {
            return Ok(Validity::issue(2, "query dependency selector unavailable"));
        }
        let content = &artifact.value["content"];
        if crate::schema::contracts::digest(content)?.as_str() != selector_digest {
            return Ok(Validity::issue(
                2,
                "query dependency selector digest mismatch",
            ));
        }
        let Some(sources) = artifact.value["source_refs"].as_array() else {
            return Ok(Validity::issue(2, "query dependency selector unavailable"));
        };
        if sources.is_empty() {
            if !self
                .authority
                .authorize(
                    Permission::ReadGovernanceHistory,
                    &ResourceContext::default(),
                    self.auth,
                )
                .is_permitted()
            {
                return Ok(Validity::issue(2, "query dependency selector unavailable"));
            }
        } else {
            for source_ref in sources {
                let Some(source_id) = source_ref
                    .as_str()
                    .and_then(|s| s.parse::<ElementId>().ok())
                else {
                    return Ok(Validity::issue(2, "query dependency selector unavailable"));
                };
                let Some(row) = self.load_unattached(source_id).await? else {
                    return Ok(Validity::issue(2, "query dependency selector unavailable"));
                };
                if !self
                    .authority
                    .may_read(&row, self.auth)
                    .is_some_and(|v| v.content && v.constraints.fields.is_empty())
                {
                    return Ok(Validity::issue(2, "query dependency selector unavailable"));
                }
            }
        }
        let (command_str, parameters) = match content {
            Json::String(cmd) => (cmd.as_str(), None),
            Json::Object(map) => {
                let Some(cmd) = map.get("command").and_then(Json::as_str) else {
                    return Ok(Validity::issue(2, "query dependency selector invalid"));
                };
                let params = match map.get("parameters") {
                    None | Some(Json::Null) => None,
                    Some(Json::Object(params)) => Some(params),
                    Some(_) => {
                        return Ok(Validity::issue(2, "query dependency selector invalid"));
                    }
                };
                (cmd, params)
            }
            _ => return Ok(Validity::issue(2, "query dependency selector invalid")),
        };
        let Ok(Command::Kql(query)) = anda_kip::parse_kip(command_str) else {
            return Ok(Validity::issue(2, "query dependency selector invalid"));
        };
        let projected = match self.evaluate_selector(&query, parameters, policy, at).await {
            Ok(projected) => projected,
            Err(_) => return Ok(Validity::issue(2, "query dependency evaluation failed")),
        };
        if projected.next_cursor.is_some() {
            return Ok(Validity::issue(2, "query dependency evaluation truncated"));
        }
        let now_digest = crate::schema::contracts::digest(&Json::Array(projected.rows.clone()))?;
        let expectation_holds = match expectation {
            "empty" => projected.rows.is_empty(),
            "accepted" => !projected.rows.is_empty() && projected.rows.iter().all(row_is_accepted),
            "snapshot" | "complete" => true,
            _ => false,
        };
        if now_digest != expected_digest || !expectation_holds {
            return Ok(Validity::issue(1, "selection dependency changed"));
        }
        Ok(Validity::default())
    }
}

fn row_is_accepted(row: &Json) -> bool {
    if row.as_str() == Some("accepted") {
        return true;
    }
    if row.get("status").and_then(Json::as_str) == Some("accepted") {
        return true;
    }
    if let Some(cells) = row.as_array()
        && !cells.is_empty()
    {
        let has_accepted = cells.iter().any(|c| {
            c.as_str() == Some("accepted")
                || c.get("status").and_then(Json::as_str) == Some("accepted")
        });
        let has_non_accepted_status = cells.iter().any(|c| {
            matches!(
                c.as_str(),
                Some("rejected" | "contested" | "uncertain" | "insufficient")
            ) || matches!(
                c.get("status").and_then(Json::as_str),
                Some("rejected" | "contested" | "uncertain" | "insufficient")
            )
        });
        return has_accepted && !has_non_accepted_status;
    }
    false
}
