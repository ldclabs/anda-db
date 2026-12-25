//! # Structured CONTROL operations (Spec §73.2)
//!
//! Administrative and audit actions that deliberately stay outside
//! model-authored KML. They have no textual form, so no text a model writes can
//! become one: a host sends the structured payload as an operation's `control`,
//! under the envelope, authentication, idempotency and Receipt rules every
//! other operation shares.
//!
//! ```rust
//! use anda_kip::{ControlOperation, ElementReference, Operation};
//!
//! let operation = Operation::control(ControlOperation::SetQuarantine {
//!     target_ref: ElementReference::by_id("C:7"),
//!     quarantined: true,
//!     reason: Some("under review".into()),
//! });
//! assert!(operation.parse().unwrap().is_mutation());
//! ```

use serde::{Deserialize, Serialize};

use crate::ast::Json;
use crate::cognitive::RecordingRepair;
use crate::error::KipError;
use crate::request::ElementReference;

/// The most exposure entries one `read_exposures` page returns.
pub const MAX_CONTROL_EXPOSURES: usize = 1024;

/// The longest `reason` a `set_quarantine` records.
const MAX_REASON: usize = 4096;

/// The longest symbol reference a `promote_draft` names.
const MAX_SYMBOL: usize = 1024;

/// One structured CONTROL operation
/// (`kip-request.schema.json#/$defs/ControlOperation`).
///
/// A runtime MAY serve only some actions: the value it advertises for
/// `control_operations` lists them, and any other action is refused with
/// `UnsupportedCapability`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlOperation {
    /// Invalidates a wrong extraction (§57.8, `repair_recording`).
    RepairRecording {
        /// The repair, with the versions it was decided against.
        repair: RecordingRepair,
    },
    /// Reads the exposure log in bounded pages (§66.8, `read_audit`).
    ReadExposures {
        /// Keep entries whose `snapshot_seq` is greater. A page is resumed with
        /// `cursor`, never with this: many entries share one `snapshot_seq`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_seq: Option<u64>,
        /// The page size, `1..=1024`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        /// The position an earlier page answered with.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    /// Maps a draft symbol onto an installed one (§20.16, `manage_schema`).
    PromoteDraft {
        /// What kind of symbol is promoted.
        kind: DraftSymbolKind,
        /// The draft symbol, by local name or exact reference.
        from: String,
        /// The installed symbol it becomes.
        to: String,
    },
    /// Holds an element out of ordinary use, or releases it (§31.6,
    /// `quarantine`).
    SetQuarantine {
        /// The element, by `{id}` or `{type, key}`.
        target_ref: ElementReference,
        /// Whether the element is held.
        quarantined: bool,
        /// Why.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Executes or resumes a governed ErasurePlan (§60.7, `purge`).
    ErasurePlan {
        /// The plan (`kip-cognitive-records.schema.json#/$defs/ErasurePlan`).
        plan: Json,
    },
}

/// The kinds of symbol `DEFINE` drafts, and `promote_draft` therefore promotes.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
pub enum DraftSymbolKind {
    /// A Concept Type.
    ConceptType,
    /// A Predicate.
    PredicateType,
}

impl ControlOperation {
    /// The action's wire name.
    pub const fn action(&self) -> &'static str {
        match self {
            ControlOperation::RepairRecording { .. } => "repair_recording",
            ControlOperation::ReadExposures { .. } => "read_exposures",
            ControlOperation::PromoteDraft { .. } => "promote_draft",
            ControlOperation::SetQuarantine { .. } => "set_quarantine",
            ControlOperation::ErasurePlan { .. } => "erasure_plan",
        }
    }

    /// Whether the action changes durable state: every one but
    /// `read_exposures`.
    pub const fn is_mutation(&self) -> bool {
        !matches!(self, ControlOperation::ReadExposures { .. })
    }

    /// Checks what the schema fixes and the types do not.
    pub fn validate(&self) -> Result<(), KipError> {
        fn bounded(value: &str, what: &str, max: usize) -> Result<(), KipError> {
            if value.is_empty() || value.chars().count() > max {
                return Err(KipError::invalid_request_envelope(format!(
                    "control.{what} is 1..={max} characters"
                )));
            }
            Ok(())
        }
        match self {
            ControlOperation::RepairRecording { repair } => repair
                .expected_versions
                .values()
                .all(|version| *version <= crate::MAX_SAFE_INTEGER)
                .then_some(())
                .ok_or_else(|| {
                    KipError::invalid_request_envelope(
                        "control.repair.expected_versions exceed the portable integer range",
                    )
                }),
            ControlOperation::ReadExposures {
                after_seq,
                limit,
                cursor,
            } => {
                if after_seq.is_some_and(|seq| seq > crate::MAX_SAFE_INTEGER) {
                    return Err(KipError::invalid_request_envelope(
                        "control.after_seq exceeds the portable integer range",
                    ));
                }
                if limit.is_some_and(|limit| !(1..=MAX_CONTROL_EXPOSURES).contains(&limit)) {
                    return Err(KipError::invalid_request_envelope(format!(
                        "control.limit is 1..={MAX_CONTROL_EXPOSURES}"
                    )));
                }
                match cursor {
                    Some(cursor) => bounded(cursor, "cursor", crate::request::limits::OPAQUE_TOKEN),
                    None => Ok(()),
                }
            }
            ControlOperation::PromoteDraft { from, to, .. } => {
                bounded(from, "from", MAX_SYMBOL)?;
                bounded(to, "to", MAX_SYMBOL)
            }
            ControlOperation::SetQuarantine {
                target_ref, reason, ..
            } => {
                target_ref.validate("control.target_ref")?;
                match reason {
                    Some(reason) => bounded(reason, "reason", MAX_REASON),
                    None => Ok(()),
                }
            }
            ControlOperation::ErasurePlan { plan } => {
                if !plan.is_object() {
                    return Err(KipError::invalid_request_envelope(
                        "control.plan is an ErasurePlan object",
                    ));
                }
                crate::validate_json(plan)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, CommandType, KipErrorCode, Operation, Request};
    use serde_json::json;

    fn decode(control: Json) -> Result<Operation, serde_json::Error> {
        serde_json::from_value(json!({"language": "CONTROL", "control": control}))
    }

    #[test]
    fn every_action_decodes_and_round_trips() {
        for (control, mutates) in [
            (
                json!({"action": "repair_recording", "repair": {
                    "source_ref": "E:1", "source_digest": "sha256:0", "source_locator": "/0",
                    "invalidated_refs": ["A:1"], "replacement_refs": [],
                    "reason": "extraction_error", "expected_versions": {"A:1": 1}
                }}),
                true,
            ),
            (
                json!({"action": "read_exposures", "after_seq": 0, "limit": 10}),
                false,
            ),
            (
                json!({"action": "promote_draft", "kind": "ConceptType",
                       "from": "Workplace", "to": "Scope"}),
                true,
            ),
            (
                json!({"action": "set_quarantine", "quarantined": true,
                       "target_ref": {"type": "Person", "key": "alice"}}),
                true,
            ),
            (json!({"action": "erasure_plan", "plan": {}}), true),
        ] {
            let operation = decode(control.clone()).unwrap();
            let command = operation.parse().unwrap();
            assert_eq!(CommandType::from(&command), CommandType::Control);
            assert_eq!(command.is_mutation(), mutates, "{control}");
            assert!(!command.opens_write_transaction());
            let Command::Control(parsed) = &command else {
                panic!("expected CONTROL");
            };
            assert_eq!(parsed.action(), control["action"]);
            assert_eq!(serde_json::to_value(parsed).unwrap(), control);
        }
    }

    #[test]
    fn a_malformed_payload_is_refused() {
        // Unknown actions and members never decode.
        for control in [
            json!({"action": "drop_everything"}),
            json!({"action": "read_exposures", "offset": 1}),
            json!({"action": "promote_draft", "kind": "Facet", "from": "a", "to": "b"}),
        ] {
            assert!(decode(control.clone()).is_err(), "{control}");
        }
        for control in [
            json!({"action": "read_exposures", "limit": 0}),
            json!({"action": "read_exposures", "limit": 1025}),
            json!({"action": "promote_draft", "kind": "ConceptType", "from": "", "to": "b"}),
            json!({"action": "set_quarantine", "quarantined": true, "target_ref": {"type": "Person"}}),
            json!({"action": "set_quarantine", "quarantined": true, "target_ref": {"id": "C:1"}, "reason": ""}),
            json!({"action": "erasure_plan", "plan": "all"}),
        ] {
            let err = decode(control.clone()).unwrap().parse().unwrap_err();
            assert_eq!(err.code, KipErrorCode::InvalidRequestEnvelope, "{control}");
        }
    }

    #[test]
    fn control_is_a_payload_of_its_own() {
        let control = ControlOperation::ReadExposures {
            after_seq: None,
            limit: None,
            cursor: None,
        };
        // Beside text, under another label, or smuggled in as an AST.
        let both = Operation {
            control: Some(control.clone()),
            ..Operation::new("DESCRIBE PROTOCOL")
        };
        assert_eq!(
            both.parse().unwrap_err().code,
            KipErrorCode::InvalidRequestEnvelope
        );
        let mislabelled = Operation {
            language: Some(CommandType::Meta),
            ..Operation::control(control.clone())
        };
        assert_eq!(
            mislabelled.parse().unwrap_err().code,
            KipErrorCode::LanguageMismatch
        );
        let as_ast = Operation {
            ast: Some(Command::Control(control.clone())),
            ..Default::default()
        };
        assert_eq!(
            as_ast.parse().unwrap_err().code,
            KipErrorCode::InvalidRequestEnvelope
        );
        assert!(
            serde_json::from_value::<Operation>(
                json!({"ast": {"Control": {"action": "read_exposures"}}})
            )
            .is_err()
        );
    }

    #[test]
    fn a_control_operation_mints_no_ingested_evidence() {
        let request: Request = serde_json::from_value(json!({
            "kip": "2.0",
            "operations": [{"control": {"action": "set_quarantine", "quarantined": false,
                                        "target_ref": {"id": "C:1"}}}],
            "ingest": {"evidence": [{"key": "msg", "evidence_class": "user_statement",
                                     "payload": "hi"}]}
        }))
        .unwrap();
        assert_eq!(
            request.validate().unwrap_err().code,
            KipErrorCode::InvalidRequestEnvelope
        );
    }
}
