//! # `anda_db_schema`
//!
//! Type system and schema definitions for [Anda DB](https://github.com/ldclabs/anda-db),
//! the embedded knowledge & memory database for AI Agents.
//!
//! This crate provides the building blocks used across all Anda DB sub-crates:
//!
//! - [`FieldType`] (alias [`Ft`]): a closed enum of every type a field may declare,
//!   including primitive, composite (`Array`, `Map`) and `Option` variants.
//! - [`FieldValue`] (alias [`Fv`]): the runtime representation of an actual value.
//!   It round-trips with [`Cbor`](cbor2::Value) and is serde-compatible for both
//!   human-readable (JSON) and binary (CBOR) formats. An *untyped* round trip
//!   preserves the data but normalizes some variants (`F32` → `F64`,
//!   non-negative `I64` → `U64`, `Vector` → `Array(U64)`, `Json` → `Map` or a
//!   primitive); providing the field's [`FieldType`] (via [`FieldType::extract`])
//!   restores the declared variant, and [`FieldType::validate`] accepts the
//!   normalized read-back shapes.
//! - [`FieldEntry`] (alias [`Fe`]): metadata for a single field — name, type,
//!   description, uniqueness flag and a stable numeric `idx` used as the on-disk
//!   key (instead of the field name) to keep records compact.
//! - [`Schema`] / [`SchemaBuilder`]: an ordered, versioned collection of
//!   `FieldEntry` values. Schemas are versioned and support forward-compatible
//!   migration via [`Schema::upgrade_with`].
//! - [`Document`] / [`DocumentOwned`]: schema-bound and standalone document
//!   representations.
//! - [`Resource`]: a predefined struct describing an external resource
//!   (file, blob, URI…) referenced from a document.
//!
//! ## Derive macros
//!
//! Two macros are re-exported from `anda_db_derive`:
//!
//! - [`AndaDBSchema`] — generates a `schema()` constructor from a Rust struct.
//! - [`FieldTyped`] — generates a `field_type()` constructor returning the
//!   nested `FieldType::Map` describing the struct's layout.
//!
//! See the crate-level guide in `docs/anda_db_schema.md` (at the repository
//! root) for a full tour, including the on-disk format.
//!
//! ## Storage format
//!
//! All values are normalized to CBOR for persistence. The CBOR encoding is
//! deterministic and small; floating point values disallow `NaN` so that
//! [`FieldValue`] keeps a meaningful `PartialEq`.

// The derive macros in `anda_db_derive` emit paths rooted at
// `anda_db_schema::...`. This alias makes those paths resolve when the macros
// are used inside this crate itself (e.g. by [`Resource`]).
extern crate self as anda_db_schema;

mod doc_serde;
mod document;
mod error;
mod field;
mod resource;
mod schema;
mod value_serde;

// Public only because proc-macro expansions run in downstream crates.
#[doc(hidden)]
#[path = "type_construction.rs"]
pub mod __private;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

pub use anda_db_derive::{AndaDBSchema, FieldTyped};

pub use document::*;
pub use error::*;
pub use field::*;
pub use resource::*;
pub use schema::*;

/// Validate a field name against Anda DB's naming rules.
///
/// A valid field name must:
/// - be non-empty,
/// - be at most 64 bytes long, and
/// - contain only ASCII lowercase letters (`a`–`z`), digits (`0`–`9`)
///   and underscores (`_`).
///
/// The `_id` field used as the document primary key is also a valid name.
///
/// # Arguments
/// * `s` - The field name to validate
///
/// # Returns
/// * `Ok(())` if `s` is a legal field name.
/// * `Err(SchemaError::FieldName)` describing the first violation otherwise.
pub fn validate_field_name(s: &str) -> Result<(), SchemaError> {
    if s.is_empty() {
        return Err(SchemaError::FieldName("empty string".to_string()));
    }

    if s.len() > 64 {
        return Err(SchemaError::FieldName(format!(
            "string length {} exceeds the limit 64",
            s.len()
        )));
    }

    // Only ASCII characters are allowed, so byte-level checking is sufficient and faster
    for &b in s.as_bytes() {
        if !matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' ) {
            return Err(SchemaError::FieldName(format!(
                "Invalid character {:?} in {s:?}",
                char::from(b)
            )));
        }
    }
    Ok(())
}
