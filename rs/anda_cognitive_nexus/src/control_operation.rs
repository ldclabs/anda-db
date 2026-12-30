//! # Structured CONTROL operations (Spec §73.2)
//!
//! The wire form of host operations that stay outside model-authored KML:
//! recording repair, the exposure log, draft promotion and quarantine. Each
//! runs the same path as the [`Session`] method it names, under the envelope
//! rules every other operation has — authorization before anything is said,
//! replay by idempotency key, state preconditions, one commit with a Receipt.
//!
//! `erasure_plan` is not served. This engine validates an ErasurePlan and
//! refuses to complete one whose copies it cannot verify, but it executes
//! none, and the value it advertises for `control_operations` says so.

use anda_kip::{
    ControlOperation, DraftSymbolKind, ElementKind, ElementReference, Json, KipError,
    OperationResult, Response, ResponseContext, ResultContext,
};
use std::sync::Arc;

use crate::exposure::ExposureQuery;
use crate::governance::{Decision, EffectiveAuthority, Permission, ResourceContext};
use crate::id::ElementId;
use crate::nexus::{Call, Session};
use crate::schema::{Intent, SymbolKind};
use crate::store::rows::{TransactionRow, state};
use crate::store::space::JournalEntry;
use crate::store::{Element, Store};

/// The actions this engine serves, as `control_operations` advertises them.
pub(crate) const ACTIONS: &str =
    r#"{"actions": ["repair_recording", "read_exposures", "promote_draft", "set_quarantine"]}"#;

impl Session {
    /// Runs one CONTROL operation as the request's own caller.
    pub(crate) fn run_control(
        &self,
        call: &Call<'_>,
        control: &ControlOperation,
    ) -> impl Future<Output = Response> + Send {
        Box::pin(async move {
            if call.request.is_dry_run() {
                return Response::from(KipError::unsupported_capability(format!(
                    "this engine previews no CONTROL operation; {} runs or it does not",
                    control.action()
                )));
            }
            // The host methods run as the session, and this request may have
            // narrowed what the session is.
            let mut session = self.clone();
            session.auth = Arc::new(call.auth.clone());
            let answered = match control {
                ControlOperation::ReadExposures {
                    after_seq,
                    limit,
                    cursor,
                } => {
                    let query = ExposureQuery {
                        element_id: None,
                        after_seq: *after_seq,
                        cursor: cursor.clone(),
                        limit: *limit,
                    };
                    session.control_read(call, query).await
                }
                ControlOperation::ErasurePlan { .. } => Err(KipError::unsupported_capability(
                    "this engine validates ErasurePlans and executes none; control_operations \
                     lists the actions it serves",
                )),
                _ => session.control_write(call, control).await,
            };
            answered.unwrap_or_else(Response::from)
        })
    }

    async fn control_read(
        &self,
        call: &Call<'_>,
        query: ExposureQuery,
    ) -> Result<Response, KipError> {
        let _guard = self.nexus.read_guard(call.space).await?;
        let authority = self.authority(call.space, &self.auth).await?;
        self.check_preconditions(call.space, call.request).await?;
        let mut page = self.exposure_page(&authority, call.space, query).await?;
        let row = self.nexus.store.get_space(call.space).await?;
        let result = serde_json::json!({
            "entries": page["records"].take(),
            "next_cursor": page["next_cursor"].take(),
            "cursor": page["cursor"].take(),
        });
        Ok(Response {
            context: Some(ResponseContext {
                space_id: Some(call.space.to_string()),
                schema_environment_version: Some(row.schema_environment_version),
                compatibility_profile_used: None,
                extensions: None,
            }),
            results: vec![OperationResult {
                context: Some(ResultContext {
                    space_id: Some(call.space.to_string()),
                    snapshot_seq: Some(row.seq),
                    schema_environment_version: Some(row.schema_environment_version),
                    ..Default::default()
                }),
                ..OperationResult::ok(result)
            }],
            ..Default::default()
        })
    }

    async fn control_write(
        &self,
        call: &Call<'_>,
        control: &ControlOperation,
    ) -> Result<Response, KipError> {
        let store = &self.nexus.store;
        let _guard = self.nexus.lock.write().await;
        store.reopen_if_poisoned().await?;
        let authority = self.authority(call.space, &self.auth).await?;
        // Authorized before a replay is looked up: a caller who could not run
        // the operation cannot learn what it did.
        let target = self
            .authorize_control(&authority, call.space, control)
            .await?;

        let key = crate::kml::idempotency_key(call.request, call.operation);
        let digest = crate::tx::digest_of(&serde_json::json!({"control": control}));
        if let Some(row) =
            crate::kml::find_transaction_for_key(store, call.space, &self.auth, &key).await?
        {
            crate::kml::same_request(&row, &key, &digest)?;
            return Ok(crate::kml::replay(&answered(row)));
        }
        self.check_preconditions(call.space, call.request).await?;

        let entry = JournalEntry {
            transaction_class: "governance".into(),
            idempotency_key: crate::kml::scoped_idempotency_key(&self.auth, &key),
            request_digest: digest,
            origin: serde_json::to_value(crate::tx::receipt_origin(&self.auth))
                .unwrap_or(Json::Null),
            ..Default::default()
        };
        let row = match (control, target) {
            (
                ControlOperation::SetQuarantine {
                    quarantined,
                    reason,
                    ..
                },
                Some(element),
            ) => {
                let id = element.id();
                let entry = JournalEntry {
                    result: serde_json::json!({
                        "target_ref": {"id": id.to_string()},
                        "quarantined": quarantined,
                    }),
                    ..entry
                };
                let held = element.state() == state::QUARANTINED;
                match (*quarantined, held) {
                    (true, true) | (false, false) => no_effect(store, call.space, entry).await?,
                    (true, false) => {
                        crate::governance::element::quarantine(
                            store,
                            call.space,
                            id,
                            reason.as_deref().unwrap_or_default(),
                            &authority,
                            &self.auth,
                            entry,
                        )
                        .await?
                    }
                    (false, true) => {
                        crate::governance::element::release(
                            store, call.space, id, &authority, &self.auth, entry,
                        )
                        .await?
                    }
                }
            }
            (ControlOperation::PromoteDraft { kind, from, to }, _) => {
                self.gated_under(&authority, Permission::ManageSchema, async || {
                    store
                        .promote_draft_symbol(call.space, symbol_kind(*kind), from, to, entry)
                        .await
                })
                .await?
            }
            (ControlOperation::RepairRecording { repair }, _) => {
                let repaired = self
                    .repair_under(&authority, call.space, repair, entry.clone())
                    .await?;
                let committed = repaired.receipt.and_then(|receipt| receipt.tx_id);
                match committed {
                    Some(tx_id) => store.find_transaction(&tx_id).await?.ok_or_else(|| {
                        KipError::internal_error(format!("{tx_id} committed without a journal row"))
                    })?,
                    // The same repair was already on record (§57.8).
                    None => {
                        let entry = JournalEntry {
                            result: repaired.result,
                            ..entry
                        };
                        no_effect(store, call.space, entry).await?
                    }
                }
            }
            (other, _) => {
                return Err(KipError::unsupported_capability(format!(
                    "this engine does not serve the CONTROL action {}",
                    other.action()
                )));
            }
        };
        Ok(crate::kml::journal_response(&answered(row)))
    }

    /// Whether the caller may run this operation at all, and the element it
    /// targets when it targets one.
    ///
    /// An outstanding approval does not refuse here: the operation itself asks
    /// for it, and a replay of finished work needs none.
    async fn authorize_control(
        &self,
        authority: &EffectiveAuthority,
        space: &str,
        control: &ControlOperation,
    ) -> Result<Option<Element>, KipError> {
        let allow = |permission: Permission, resource: &ResourceContext| {
            let decision = authority.authorize(permission, resource, &self.auth);
            if decision.decision == Decision::RequireApproval {
                return Ok(());
            }
            decision.into_result().map(|_| ())
        };
        match control {
            ControlOperation::SetQuarantine { target_ref, .. } => {
                let element = self.control_target(authority, space, target_ref).await?;
                allow(
                    Permission::Quarantine,
                    &ResourceContext::of_element(&element),
                )?;
                Ok(Some(element))
            }
            ControlOperation::PromoteDraft { .. } => {
                allow(Permission::ManageSchema, &ResourceContext::default())?;
                Ok(None)
            }
            ControlOperation::RepairRecording { repair } => {
                for reference in &repair.invalidated_refs {
                    let target = ElementReference::by_id(reference.as_str());
                    let element = self.control_target(authority, space, &target).await?;
                    allow(
                        Permission::RepairRecording,
                        &ResourceContext::of_element(&element),
                    )?;
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// The element a CONTROL payload names, existence-neutrally: one the
    /// caller may not discover answers as one that is not there.
    async fn control_target(
        &self,
        authority: &EffectiveAuthority,
        space: &str,
        reference: &ElementReference,
    ) -> Result<Element, KipError> {
        let store = &self.nexus.store;
        let unavailable =
            || KipError::not_found_or_not_visible("the control target is unavailable");
        let id = match (&reference.id, &reference.r#type, &reference.key) {
            (Some(id), _, _) => id.parse::<ElementId>().map_err(|_| unavailable())?,
            (None, Some(type_name), Some(key)) => {
                let env = store.shared_schema_environment(space).await?;
                let symbol =
                    env.resolve_symbol(SymbolKind::ConceptType, type_name, Intent::Read)?;
                let row = store
                    .find_concept_by_key(space, &env, Some(&symbol.to_string()), key)
                    .await?
                    .ok_or_else(unavailable)?;
                ElementId::new(ElementKind::Concept, row._id)
            }
            _ => return Err(unavailable()),
        };
        let element = store.get_element(id).await.map_err(|_| unavailable())?;
        if element.space() != space
            || element.state() == state::PURGED
            || authority.may_read(&element, &self.auth).is_none()
        {
            return Err(unavailable());
        }
        Ok(element)
    }
}

/// The row an operation is answered from, the first time and on every resend.
///
/// Its result also carries the control-plane changes the change stream reports
/// (§36.1); the operation's own answer is the shape §73.2 fixes.
fn answered(mut row: TransactionRow) -> TransactionRow {
    if let Some(result) = row.result.as_object_mut() {
        result.remove("control_changes");
    }
    row
}

/// Records an operation that found its work already done (§32.8): journalled
/// only when a resend under its key must find it again.
async fn no_effect(
    store: &Store,
    space: &str,
    entry: JournalEntry,
) -> Result<TransactionRow, KipError> {
    let row = store.get_space(space).await?;
    let mut cx = crate::store::write::WriteContext::tentative(&row, entry.origin.clone())?;
    cx.tx_id = crate::tx::no_effect_tx_id(&cx, &entry.idempotency_key);
    let journal = JournalEntry {
        status: "no_effect".into(),
        schema_environment_version: row.schema_environment_version,
        ..entry
    };
    if journal.idempotency_key.is_empty() {
        return Ok(crate::store::space::journal_row(&cx, journal).0);
    }
    store
        .commit_plan(crate::store::control::CommitPlan {
            cx,
            journal,
            writes: vec![],
            controls: vec![],
            control_replacements: vec![],
            space: None,
            purge_versions: vec![],
            scrub_versions: vec![],
            audits: vec![],
            approvals: vec![],
        })
        .await
}

fn symbol_kind(kind: DraftSymbolKind) -> SymbolKind {
    match kind {
        DraftSymbolKind::ConceptType => SymbolKind::ConceptType,
        DraftSymbolKind::PredicateType => SymbolKind::PredicateType,
    }
}
