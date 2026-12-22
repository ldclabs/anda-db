//! # Parsers for KQL, KML and META
//!
//! The parser goes straight to the executable AST: the grammar's open-ended
//! positions are closed as they are recognized, and the schema-independent
//! rules — `ASSERT` desugaring, identity selectors, immutable payload, handle
//! resolution — are enforced here rather than left for an engine to discover.
//!
//! Three surfaces, one entry point:
//!
//! - [`parse_kql`] — reads;
//! - [`parse_kml`] — mutations, which are always transactions;
//! - [`parse_meta`] — introspection, grounding, history and export;
//! - [`parse_kip`] — any of the three, classified by what the text actually is.

use crate::ast::{BoundValue, Command, Json, KmlStatement, KqlQuery, MetaCommand};
use crate::error::KipError;

mod common;
mod kml;
mod kql;
mod lexer;
mod meta;
mod validation;

use lexer::{Parsed, eat, fail, map, stopped, trivia};

/// Maximum accepted length (in bytes) of a single KIP command string.
///
/// Inputs longer than this are rejected by every `parse_*` entry point before
/// any parsing work happens, bounding parser memory and CPU for server-facing
/// deployments.
pub const MAX_KIP_INPUT_LEN: usize = 256 * 1024;

/// Maximum accepted `(`/`{`/`[` nesting depth of a single KIP command string.
///
/// Inputs nested deeper than this are rejected before any parsing work happens,
/// protecting the recursive-descent parser from stack exhaustion.
pub const MAX_KIP_NESTING_DEPTH: usize = 64;

/// Maximum accepted number of operations in a single batch request.
///
/// A request body is bounded by the transport, but the *count* of operations it
/// decodes into is not: a small body yields tens of thousands of items and the
/// result vector pre-allocates from that count.
pub const MAX_KIP_BATCH_COMMANDS: usize = 256;

/// Parses any KIP command, classifying it by what the text actually is.
///
/// A caller-supplied language label cannot downgrade a write into read-only
/// semantics (Spec §73.1), which is why classification happens here and not
/// from the envelope.
///
/// # Examples
///
/// ```rust
/// use anda_kip::{parse_kip, Command};
///
/// let read = parse_kip(r#"FIND(?drug.name) WHERE { ?drug {type: "Drug"} }"#).unwrap();
/// assert!(matches!(read, Command::Kql(_)));
///
/// let write = parse_kip(
///     r#"ASSERT (:alice, "prefers", :dark_mode) { by: :alice, mode: "stated" }"#,
/// )
/// .unwrap();
/// assert!(write.is_mutation());
///
/// let meta = parse_kip("DESCRIBE PRIMER").unwrap();
/// assert!(matches!(meta, Command::Meta(_)));
/// ```
pub fn parse_kip(input: &str) -> Result<Command, KipError> {
    let command = parse_with(input, command)?;
    validate_shape(&command)?;
    Ok(command)
}

/// The opening keywords decide the surface: no command of one can be read as a
/// command of another.
fn command(input: &str) -> Parsed<'_, Command> {
    if let Some(rest) = eat(input, &["FIND"]) {
        return map(kql::query(rest), Command::Kql);
    }
    if let Some(parsed) = kml::statement(input) {
        return map(parsed, Command::Kml);
    }
    if let Some(parsed) = meta::command(input) {
        return map(parsed, Command::Meta);
    }
    fail(
        input,
        "a KIP command: FIND (KQL); MUTATE, CREATE, UPSERT, ENSURE, ASSERT, UPDATE, TRANSITION, \
         SET RETENTION, PURGE, MERGE or DEFINE (KML); or DESCRIBE, LIST, SEARCH, VERIFY, \
         VALIDATE, PREVIEW, HISTORY, CHANGES or EXPORT CAPSULE (META)",
    )
}

/// Re-runs every schema-independent rule the grammar enforces while parsing.
///
/// [`parse_kip`] and friends already ran these, so calling this on their output
/// changes nothing. It exists for a [`Command`] that did **not** come from this
/// parser: an operation may carry a pre-parsed `ast` instead of `command` text
/// (Spec §73), and such a tree has had none of the guards applied — immutable
/// Assertion/Evidence/Proposition payload, engine-owned `_system` state, the
/// frozen `PURGE` confirmation, `UPSERT` identity selectors, handle uniqueness
/// and resolution, and `BELIEF` kept out of mutation and export selections.
///
/// # Examples
///
/// The gate is not a public function: a transported tree reaches it through
/// [`Operation::parse`](crate::Operation::parse), which is where every
/// operation — text or tree — is admitted.
///
/// ```rust
/// use anda_kip::{Command, Operation};
///
/// // A tree that names the same handle twice never parsed from text.
/// let injected: Command = serde_json::from_str(
///     r#"{"Kml":{"explicit_transaction":true,"clauses":[
///          {"CreateConcept":{"handle":"c","type":null,"client_key":null,"name":null,
///           "set_fields":null,"set_attributes":null,"set_facets":[],"set_structural":null}},
///          {"CreateConcept":{"handle":"c","type":null,"client_key":null,"name":null,
///           "set_fields":null,"set_attributes":null,"set_facets":[],"set_structural":null}}]}}"#,
/// )
/// .unwrap();
/// let mut operation = Operation::new("");
/// operation.command = None;
/// operation.ast = Some(injected);
/// assert!(operation.parse().is_err());
/// ```
///
/// The numbers in a transported tree are checked separately, by
/// [`validate_ast_numbers`]: an operation checks them once in
/// [`Operation::validate`](crate::Operation::validate), and this gate then
/// judges only the shape.
pub(crate) fn validate_shape(command: &Command) -> Result<(), KipError> {
    match command {
        Command::Kql(query) => validate_query(query),
        Command::Kml(statement) => validate_statement(statement),
        Command::Meta(meta) => validate_meta_command(meta),
    }
}

/// Holds a transported tree's numbers to the portable profile (§9.3) and
/// enforces the JSON nesting depth ceiling (128) via a zero-allocation `serde`
/// walk, avoiding constructing an intermediate `serde_json::Value` DOM tree.
pub(crate) fn validate_ast_numbers(command: &Command) -> Result<(), KipError> {
    use serde::Serialize;
    command
        .serialize(AstNumberCheck { depth: 0 })
        .map_err(|err| err.0)
}

#[derive(Debug)]
struct AstCheckError(KipError);

impl std::fmt::Display for AstCheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for AstCheckError {}

impl serde::ser::Error for AstCheckError {
    fn custom<T: std::fmt::Display>(msg: T) -> Self {
        Self(KipError::invalid_request_envelope(msg.to_string()))
    }
}

#[derive(Clone, Copy)]
struct AstNumberCheck {
    depth: usize,
}

impl AstNumberCheck {
    #[inline]
    fn check_depth(depth: usize) -> Result<(), AstCheckError> {
        if depth > 128 {
            return Err(AstCheckError(KipError::resource_exhausted(
                "JSON nesting exceeds 128",
            )));
        }
        Ok(())
    }

    #[inline]
    fn bad_number() -> AstCheckError {
        AstCheckError(KipError::invalid_request_envelope(
            "KIP numbers must be finite binary64 with safe integral values",
        ))
    }

    #[inline]
    fn check_f64(value: f64) -> Result<(), AstCheckError> {
        if value.is_finite()
            && (value.fract() != 0.0 || value.abs() <= crate::MAX_SAFE_INTEGER as f64)
        {
            Ok(())
        } else {
            Err(Self::bad_number())
        }
    }
}

impl serde::Serializer for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fn serialize_bool(self, _: bool) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_i8(self, _: i8) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_i16(self, _: i16) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_i32(self, _: i32) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_i64(self, v: i64) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        if v.unsigned_abs() > crate::MAX_SAFE_INTEGER {
            Err(Self::bad_number())
        } else {
            Ok(())
        }
    }
    fn serialize_i128(self, v: i128) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        if v.unsigned_abs() > crate::MAX_SAFE_INTEGER as u128 {
            Err(Self::bad_number())
        } else {
            Ok(())
        }
    }
    fn serialize_u8(self, _: u8) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_u16(self, _: u16) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_u32(self, _: u32) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_u64(self, v: u64) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        if v > crate::MAX_SAFE_INTEGER {
            Err(Self::bad_number())
        } else {
            Ok(())
        }
    }
    fn serialize_u128(self, v: u128) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        if v > crate::MAX_SAFE_INTEGER as u128 {
            Err(Self::bad_number())
        } else {
            Ok(())
        }
    }
    fn serialize_f32(self, v: f32) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        Self::check_f64(f64::from(v))
    }
    fn serialize_f64(self, v: f64) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        Self::check_f64(v)
    }
    fn serialize_char(self, _: char) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_str(self, _: &str) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_none(self) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_some<T: ?Sized + serde::Serialize>(self, value: &T) -> Result<(), Self::Error> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)
    }
    fn serialize_newtype_struct<T: ?Sized + serde::Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + serde::Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        Self::check_depth(self.depth)?;
        value.serialize(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Ok(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_tuple(self, _: usize) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Ok(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Ok(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Self::check_depth(self.depth + 1)?;
        Ok(Self {
            depth: self.depth + 2,
        })
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Ok(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Ok(Self {
            depth: self.depth + 1,
        })
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Self::Error> {
        Self::check_depth(self.depth)?;
        Self::check_depth(self.depth + 1)?;
        Ok(Self {
            depth: self.depth + 2,
        })
    }
}

impl serde::ser::SerializeSeq for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_element<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeTuple for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_element<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeTupleStruct for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeTupleVariant for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeMap for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_key<T: ?Sized + serde::Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        key.serialize(*self)
    }
    fn serialize_value<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeStruct for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl serde::ser::SerializeStructVariant for AstNumberCheck {
    type Ok = ();
    type Error = AstCheckError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        value.serialize(*self)
    }
    fn end(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// Every schema-independent rule a KQL query must satisfy.
///
/// `FIND()` never parses, but a hand-built or transported AST can carry an
/// empty projection list — and a query with no column to name is not a
/// narrower query, it is a query with no answer shape at all.
fn validate_query(query: &KqlQuery) -> Result<(), KipError> {
    validation::query(query)?;
    crate::semantics::check_kql(query)
}

/// Every schema-independent rule a KML plan must satisfy.
fn validate_statement(statement: &KmlStatement) -> Result<(), KipError> {
    kml::validate_plan(statement)?;
    crate::semantics::check_kml(statement)
}

/// Every schema-independent rule a META command must satisfy.
fn validate_meta_command(meta: &MetaCommand) -> Result<(), KipError> {
    validation::meta(meta)?;
    crate::semantics::check_meta(meta)
}

/// Parses a KQL query.
///
/// # Examples
///
/// ```rust
/// use anda_kip::parse_kql;
///
/// let query = parse_kql(
///     r#"FIND(?drug.name) WHERE { ?drug {type: "Drug"} } LIMIT 10"#,
/// )
/// .unwrap();
/// assert_eq!(query.where_clauses.len(), 1);
/// ```
pub fn parse_kql(input: &str) -> Result<KqlQuery, KipError> {
    let query = parse_with(input, |i| match eat(i, &["FIND"]) {
        Some(rest) => kql::query(rest),
        None => fail(i, "a KQL query: FIND( ... ) WHERE { ... }"),
    })?;
    validate_query(&query)?;
    Ok(query)
}

/// Parses a KML statement.
///
/// A statement written on its own is still a one-clause transaction; the
/// `MUTATE { ... }` spelling only records that the source made that explicit.
///
/// # Examples
///
/// ```rust
/// use anda_kip::parse_kml;
///
/// let statement = parse_kml(
///     r#"MUTATE {
///         CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
///         ASSERT (?alice, "prefers", :dark_mode) { by: ?alice, mode: "stated" }
///     }"#,
/// )
/// .unwrap();
/// assert!(statement.explicit_transaction);
/// // ASSERT desugars into ENSURE PROPOSITION + CREATE ASSERTION.
/// assert_eq!(statement.clauses.len(), 3);
/// ```
pub fn parse_kml(input: &str) -> Result<KmlStatement, KipError> {
    let statement = parse_with(input, |i| {
        kml::statement(i).unwrap_or_else(|| {
            fail(
                i,
                "a KML statement: MUTATE { ... }, or one of CREATE, UPSERT, ENSURE, ASSERT, \
                 UPDATE, TRANSITION, SET RETENTION, PURGE, MERGE and DEFINE",
            )
        })
    })?;
    validate_statement(&statement)?;
    Ok(statement)
}

/// Parses a META command.
///
/// # Examples
///
/// ```rust
/// use anda_kip::parse_meta;
///
/// let command = parse_meta("DESCRIBE PRIMER MODE \"compact\"").unwrap();
/// ```
pub fn parse_meta(input: &str) -> Result<MetaCommand, KipError> {
    let command = parse_with(input, |i| {
        meta::command(i).unwrap_or_else(|| {
            fail(
                i,
                "a META command: DESCRIBE, LIST, SEARCH, VERIFY, VALIDATE, PREVIEW, HISTORY, \
                 CHANGES or EXPORT CAPSULE",
            )
        })
    })?;
    validate_meta_command(&command)?;
    Ok(command)
}

/// Parses a standalone JSON value.
///
/// KIP's JSON dialect allows identifier keys, line comments and a trailing
/// comma, which is what makes model-written option blocks parse.
///
/// # Examples
///
/// ```rust
/// use anda_kip::parse_json;
///
/// let value = parse_json(r#"{ name: "Aspirin", dosage: 500 }"#).unwrap();
/// assert_eq!(value["dosage"], 500);
/// ```
pub fn parse_json(input: &str) -> Result<Json, KipError> {
    parse_with(input, |i| match common::bound_value(i)? {
        (rest, BoundValue::Value(value)) => Ok((rest, value)),
        _ => fail(i, "a JSON value, with no :parameter or ?handle in it"),
    })
    .map(Json::from)
}

/// Runs one surface parser over a whole input, under the parser budget.
///
/// Every entry point shares this: the budget is checked before any parsing
/// work happens, the parser must consume the whole input, and an error says
/// where it is.
fn parse_with<'a, T>(
    input: &'a str,
    parser: impl FnOnce(&'a str) -> Parsed<'a, T>,
) -> Result<T, KipError> {
    validate_parser_budget(input)?;
    parser(trivia(input))
        .and_then(|(rest, value)| match trivia(rest) {
            "" => Ok(value),
            rest => Err(stopped(
                rest,
                "the end of the command (its clauses have a fixed order)",
            )),
        })
        .map_err(|err| err.into_kip_error(input))
}

/// Rejects inputs that are too long or too deeply nested to parse safely.
fn validate_parser_budget(input: &str) -> Result<(), KipError> {
    if input.len() > MAX_KIP_INPUT_LEN {
        return Err(KipError::resource_exhausted(format!(
            "KIP input length {} exceeds maximum {MAX_KIP_INPUT_LEN}",
            input.len()
        )));
    }

    // All tracked delimiters are ASCII (< 0x80), which never appear inside
    // multi-byte UTF-8 sequences, so scanning raw bytes with a fixed stack
    // array avoids UTF-8 decoding and heap allocation on every parse.
    let mut stack = [0u8; MAX_KIP_NESTING_DEPTH];
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut in_line_comment = false;
    let mut prev_slash = false;

    for &b in input.as_bytes() {
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            continue;
        }

        if in_string {
            prev_slash = false;
            if b == b'\n' {
                in_string = false;
                escaped = false;
                continue;
            }
            if escaped {
                escaped = false;
                continue;
            }
            match b {
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }

        if b == b'/' {
            if prev_slash {
                in_line_comment = true;
                prev_slash = false;
            } else {
                prev_slash = true;
            }
            continue;
        }
        prev_slash = false;

        match b {
            b'"' => in_string = true,
            b'(' | b'[' | b'{' => {
                if depth >= MAX_KIP_NESTING_DEPTH {
                    return Err(KipError::resource_exhausted(format!(
                        "KIP input nesting exceeds maximum {MAX_KIP_NESTING_DEPTH}"
                    )));
                }
                stack[depth] = b;
                depth += 1;
            }
            b')' => {
                if depth > 0 && stack[depth - 1] == b'(' {
                    depth -= 1;
                }
            }
            b']' if depth > 0 && stack[depth - 1] == b'[' => {
                depth -= 1;
            }
            b'}' if depth > 0 && stack[depth - 1] == b'{' => {
                depth -= 1;
            }
            _ => {}
        }
    }

    Ok(())
}

/// Converts a string to its JSON-quoted representation.
///
/// # Examples
///
/// ```rust
/// use anda_kip::quote_str;
///
/// assert_eq!(quote_str("hello"), "\"hello\"");
/// assert_eq!(quote_str("say \"hi\""), "\"say \\\"hi\\\"\"");
/// ```
pub fn quote_str(s: &str) -> String {
    Json::String(s.to_string()).to_string()
}

/// Unquotes a JSON string, returning the inner value.
///
/// # Examples
///
/// ```rust
/// use anda_kip::unquote_str;
///
/// assert_eq!(unquote_str("\"hello\""), Some("hello".to_string()));
/// assert_eq!(unquote_str("invalid"), None);
/// ```
pub fn unquote_str(s: &str) -> Option<String> {
    match lexer::quoted_string(s) {
        Ok(("", value)) => Some(value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::CommandType;

    #[test]
    fn classifies_each_surface_by_what_the_text_is() {
        let cases = [
            (r#"FIND(?x) WHERE { ?x {type: "T"} }"#, CommandType::Kql),
            (
                r#"ASSERT (:a, "p", :b) { by: :me, mode: "stated" }"#,
                CommandType::Kml,
            ),
            (
                r#"MUTATE { TRANSITION :old TO "archived" }"#,
                CommandType::Kml,
            ),
            (r#"DESCRIBE PRIMER"#, CommandType::Meta),
            (r#"SEARCH CONCEPT "aspirin""#, CommandType::Meta),
            (
                r#"EXPORT CAPSULE :out WHERE { ?c {type: "T"} }"#,
                CommandType::Meta,
            ),
        ];
        for (input, expected) in cases {
            let command = parse_kip(input).unwrap_or_else(|e| panic!("{input}: {e}"));
            assert_eq!(CommandType::from(&command), expected, "for {input}");
        }
    }

    #[test]
    fn a_write_is_a_write_whatever_it_is_labelled() {
        // Spec §73.1: the runtime classifies actual semantics.
        assert!(
            parse_kip(r#"TRANSITION :x TO "tombstoned""#)
                .unwrap()
                .is_mutation()
        );
        assert!(!parse_kip(r#"DESCRIBE SNAPSHOT"#).unwrap().is_mutation());
    }

    #[test]
    fn the_whole_input_must_be_one_command() {
        assert!(parse_kip(r#"DESCRIBE PRIMER DESCRIBE PROTOCOL"#).is_err());
        assert!(parse_kip(r#"FIND(?x) WHERE { ?x {a: 1} } trailing"#).is_err());
        assert!(parse_kip("").is_err());
    }

    #[test]
    fn plan_validation_runs_through_the_shared_entry_point() {
        let err = parse_kip(
            r#"MUTATE {
                CREATE CONCEPT ?c { TYPE "A" }
                CREATE CONCEPT ?c { TYPE "B" }
            }"#,
        )
        .expect_err("duplicate handle");
        assert_eq!(err.code, crate::error::KipErrorCode::DuplicateLocalHandle);
    }

    /// A narrower entry point answers the same way the classifying one does.
    ///
    /// The three surface parsers and `parse_kip` share one gate per surface,
    /// so a narrow entry point is `parse_kip` restricted rather than a laxer
    /// parser. The gate's *unreachable-from-text* half — the empty `FIND`
    /// projection and the unbounded `EXPORT` — is asserted through
    /// `validate_shape` in
    /// `the_ast_channel_is_held_to_the_same_rules_as_the_text_channel`,
    /// because no command text can reach either rule: the grammar refuses
    /// both first.
    #[test]
    fn a_narrow_entry_point_answers_like_the_classifying_one() {
        // (text, does the classifying parser accept it?)
        let kql = [
            (r#"FIND(?x) WHERE { ?x {a: 1} } LIMIT 1"#, true),
            // A Core registry value, checked on the read surface.
            (
                r#"FIND(?x) WHERE { ?x {a: 1} } LIMIT 1 WITH EPISTEMIC {explanation: "loud"}"#,
                false,
            ),
        ];
        for (text, accepted) in kql {
            assert_eq!(parse_kip(text).is_ok(), accepted, "parse_kip: {text}");
            assert_eq!(parse_kql(text).is_ok(), accepted, "parse_kql: {text}");
        }

        let kml = [
            (r#"PURGE :x CONFIRM "PURGE""#, true),
            // A `PURGE` without its frozen confirmation is a plan rule.
            (r#"PURGE :x"#, false),
        ];
        for (text, accepted) in kml {
            assert_eq!(parse_kip(text).is_ok(), accepted, "parse_kip: {text}");
            assert_eq!(parse_kml(text).is_ok(), accepted, "parse_kml: {text}");
        }

        let meta = [
            (r#"DESCRIBE PRIMER MODE "compact""#, true),
            (r#"DESCRIBE PRIMER MODE "loud""#, false),
        ];
        for (text, accepted) in meta {
            assert_eq!(parse_kip(text).is_ok(), accepted, "parse_kip: {text}");
            assert_eq!(parse_meta(text).is_ok(), accepted, "parse_meta: {text}");
        }
    }

    #[test]
    fn the_ast_channel_is_held_to_the_same_rules_as_the_text_channel() {
        // §73: an operation may carry a pre-parsed `ast` instead of `command`
        // text, and such a tree has had none of the parser's guards applied.
        // Anything the text form rejects must be rejected here too, or the
        // `ast` form becomes the way to hand an engine what the text form
        // exists to refuse.

        // `FIND()` never parses; an empty projection list must not validate.
        assert!(parse_kip(r#"FIND() WHERE { ?x {a: 1} }"#).is_err());
        let empty_projection: Command = serde_json::from_str(
            r#"{"Kql":{"find_clause":{"expressions":[]},"where_clauses":[],"as_of":null,
                "for_time":null,"epistemic":null,"order_by":null,"limit":null,"cursor":null}}"#,
        )
        .unwrap();
        assert!(validate_shape(&empty_projection).is_err());

        // And so must a Core registry violation, on every surface.
        let bad_search: Command = serde_json::from_str(
            r#"{"Meta":{"Search":{"target":"Concept","term":{"Literal":{"String":"x"}},
                "with_type":null,"with_predicate":null,"mode":{"Literal":{"String":"fuzzy"}},
                "threshold":null,"as_of_seq":null,"limit":null,"cursor":null}}}"#,
        )
        .unwrap();
        assert_eq!(
            validate_shape(&bad_search).unwrap_err().code,
            crate::error::KipErrorCode::ConstraintViolation
        );

        // An `EXPORT` with no selection is the other rule the grammar refuses
        // before the gate can — `where_block` is `cut` — so the transported
        // tree is the only way to reach it, and an unbounded EXPORT is not a
        // Capsule but a copy of the Space.
        let unbounded_export: Command = serde_json::from_str(
            r#"{"Meta":{"ExportCapsule":{"target":{"Id":"CAP-1"},"where_clauses":[],
                "options":null,"as_of":null}}}"#,
        )
        .unwrap();
        let err = validate_shape(&unbounded_export).expect_err("unbounded export");
        assert!(err.message.contains("selection pattern"), "{}", err.message);
    }

    #[test]
    fn over_budget_input_is_rejected_before_parsing() {
        let deep = format!(
            "FIND(?x) WHERE {}{}",
            "[".repeat(MAX_KIP_NESTING_DEPTH + 1),
            "]".repeat(MAX_KIP_NESTING_DEPTH + 1)
        );
        let err = parse_kip(&deep).expect_err("too deep");
        assert_eq!(err.code, crate::error::KipErrorCode::ResourceExhausted);

        let long = "/".repeat(MAX_KIP_INPUT_LEN + 1);
        let err = parse_kip(&long).expect_err("too long");
        assert_eq!(err.code, crate::error::KipErrorCode::ResourceExhausted);
    }

    #[test]
    fn brackets_inside_strings_and_comments_do_not_count_against_the_budget() {
        let deep = "(".repeat(MAX_KIP_NESTING_DEPTH + 8);
        let inside_string = format!(r#"DESCRIBE TYPE "{deep}""#);
        assert!(validate_parser_budget(&inside_string).is_ok());

        let inside_comment = format!("// {deep}\nDESCRIBE PROTOCOL");
        assert!(validate_parser_budget(&inside_comment).is_ok());

        // A quote inside a comment must not latch string mode for the rest of
        // the input, which would let the real brackets go uncounted.
        let latched = format!("// \"\n{deep}");
        assert!(validate_parser_budget(&latched).is_err());

        // Neither may an unterminated one. The lexer closes a string at the
        // newline, so everything after it is code — including, here, a nesting
        // depth that on its own is refused.
        let unterminated = format!("DESCRIBE TYPE \"oops\n{deep}");
        assert!(validate_parser_budget(&unterminated).is_err());

        // And an escaped newline is not a continuation either: `character()`
        // has no `\\n` escape, so the string is over at the newline just the
        // same.
        let escaped_newline = format!("DESCRIBE TYPE \"oops\\\n{deep}");
        assert!(validate_parser_budget(&escaped_newline).is_err());
    }

    /// An error names what the grammar expected at the token to fix, and
    /// nothing else: whoever reads it is usually a model about to retry.
    #[test]
    fn an_error_names_what_was_expected_where_the_text_went_wrong() {
        for (source, column, expected, found) in [
            // A filter's mistake is reported inside the filter.
            (
                "FIND(?x) WHERE { ?x {a: 1} FILTER(NOPE(?x)) }",
                35,
                "a registered filter function",
                "NOPE",
            ),
            (
                "FIND(?x) WHERE { ?x {a: 1} FILTER((?x.a > 1 && NOPE(?x))) }",
                48,
                "a registered filter function",
                "NOPE",
            ),
            (
                "FIND(?x) WHERE { ?x {a: 1} FILTER((?x.a + 2) > 1) }",
                41,
                "a comparison",
                "+ 2",
            ),
            // A missing keyword is named.
            ("FIND(?x) { ?x {a: 1} }", 10, "WHERE", "{ ?x"),
            ("PREVIEW IMPORT CAPSULE :c :s", 27, "INTO", ":s"),
            // So is an unknown target, a clause out of order, a missing end.
            ("DESCRIBE NOTHING", 10, "PRIMER", "NOTHING"),
            (
                "FIND(?x) WHERE { ?x {a: 1} } LIMIT 5 ORDER BY ?x",
                38,
                "the end of the command",
                "ORDER BY",
            ),
            (
                "FIND(?x) WHERE { ?x {a: 1}",
                27,
                "`}`",
                "the end of the input",
            ),
            ("FIND(?x) WHERE { ?x {a: 01} }", 25, "a JSON number", "01}"),
            (
                "CREATE CONCEPT ?c { SET ATTRIBUTES { a: 1 b: 2 } }",
                43,
                "`,` or `}`",
                "b: 2",
            ),
            ("hello", 1, "a KIP command", "hello"),
        ] {
            let message = parse_kip(source).expect_err(source).message;
            assert!(
                message.contains(&format!("line 1, column {column}: expected")),
                "{message}"
            );
            assert!(message.contains(expected), "{message}");
            assert!(message.contains(found), "{message}");
            assert!(!message.contains('\n'), "one error, one line: {message}");
        }
    }

    /// The nesting budget has to hold on the smallest stack a host runs: a
    /// Tokio worker's 2 MiB, in an unoptimized build.
    #[test]
    fn the_nesting_budget_fits_a_worker_stack() {
        let nest = |open: &str, core: &str, close: &str, levels: usize| {
            format!("{}{core}{}", open.repeat(levels), close.repeat(levels))
        };
        let pattern = "?x {a: 1}";
        let max = MAX_KIP_NESTING_DEPTH;
        let mut commands = Vec::new();
        for keyword in ["NOT", "OPTIONAL", "UNION"] {
            let body = nest(&format!("{keyword} {{ "), pattern, " }", max - 2);
            commands.push(format!("FIND(?x) WHERE {{ {body} }}"));
        }
        for (open, core, close, wrappers) in [
            ("{a: ", "1", "}", 1),
            ("{a: [", "1", "]}", 1),
            ("(:s, \"p\", ", ":o", ")", 24),
        ] {
            let brackets = open.matches(['{', '[', '(']).count();
            let value = nest(open, core, close, (max - wrappers - 1) / brackets);
            commands.push(format!("FIND(?x) WHERE {{ ?x {{v: {value}}} }}"));
        }
        for (open, close) in [("[", "]"), ("{a: ", "}")] {
            let value = nest(open, ":p", close, max - 2);
            commands.push(format!(
                "CREATE CONCEPT ?c {{ SET ATTRIBUTES {{ v: {value} }} }}"
            ));
        }
        let filter = nest("(", "?x.a == 1", ")", max - 2);
        commands.push(format!("FIND(?x) WHERE {{ FILTER({filter}) ?x {{a: 1}} }}"));
        let operand = nest("(", "?x.a", ")", max - 2);
        commands.push(format!(
            "FIND(?x) WHERE {{ FILTER({operand} == 1) ?x {{a: 1}} }}"
        ));
        let sum = nest("ADD(1, ", "?x.a", ")", max - 1);
        commands.push(format!(
            "UPDATE ?x SET ATTRIBUTES {{ v: {sum} }} WHERE {{ {pattern} }}"
        ));

        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                for command in commands {
                    let parsed = parse_kip(&command).unwrap_or_else(|e| panic!("{command}: {e}"));
                    // What an engine does with the tree nests as deep.
                    assert_eq!(parsed.clone(), parsed);
                    serde_json::to_string(&parsed).unwrap();
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn a_comma_separates_two_items() {
        for (source, accepted) in [
            ("[]", true),
            ("[1,]", true),
            ("{a: 1,}", true),
            ("[,]", false),
            ("{,}", false),
            ("[1,,2]", false),
        ] {
            assert_eq!(parse_json(source).is_ok(), accepted, "{source}");
        }
    }

    #[test]
    fn errors_point_at_a_line_and_column() {
        let err = parse_kip("FIND(?x)\nWHERE {\n  ?x CONCEPT\n}").expect_err("incomplete pattern");
        assert!(
            err.message.contains("line 3") || err.message.contains("line 4"),
            "unhelpful error: {}",
            err.message
        );
    }

    #[test]
    fn json_keeps_its_model_friendly_dialect() {
        let value = parse_json("{ a: 1, // why\n b: [2,], }").unwrap();
        assert_eq!(value["a"], 1);
        assert_eq!(value["b"][0], 2);
    }

    #[test]
    fn quoting_round_trips() {
        for raw in ["hello", "say \"hi\"", "line\nbreak", "unicode ✓"] {
            assert_eq!(unquote_str(&quote_str(raw)).as_deref(), Some(raw));
        }
        assert_eq!(unquote_str("invalid"), None);
    }

    #[test]
    fn parses_model_written_json() {
        let input = r#"
        {
            description: "Defines a class or category of Concept Nodes. It acts as a template for creating new concept instances. Every concept node in the graph must have a 'type' that points to a concept of this type.",
            display_hint: "📦",
            "instance_schema": { // line comments
                "description": {
                    type: "string",
                    is_required: true,
                    description: "A human-readable explanation of what this concept type represents."
                },
                "display_hint": {
                    type: "string",
                    is_required: false,
                    description: "A suggested icon or visual cue for user interfaces (e.g., an emoji or icon name)."
                },
                "instance_schema": {
                    type: "object",
                    is_required: false,
                    description: "A recommended schema defining the common and core attributes for instances of this concept type. It serves as a 'best practice' guideline for knowledge creation, not a rigid constraint. Keys are attribute names, values are objects defining 'type', 'is_required', and 'description'. Instances SHOULD include required attributes but MAY also include any other attribute not defined in this schema, allowing for knowledge to emerge and evolve freely."
                },
                "key_instances": {
                    type: "array",
                    item_type: "string",
                    is_required: false,
                    description: "A list of names of the most important or representative instances of this type, to help LLMs ground their queries.",
                },
            },
            key_instances: [ "$ConceptType", "$PropositionType", "Domain", ],
        }
        "#;

        let value = parse_json(input).unwrap();
        assert_eq!(value["display_hint"], "📦");
        assert_eq!(value["key_instances"][2], "Domain");
        assert_eq!(
            value["instance_schema"]["key_instances"]["item_type"],
            "string"
        );
    }

    #[test]
    fn duplicate_object_keys_are_rejected() {
        // Duplicate keys are almost always an LLM generation error; failing
        // loudly beats silently keeping the last value.
        assert!(parse_json(r#"{ a: 1, a: 2 }"#).is_err());
        assert!(parse_json(r#"{ "a": 1, a: 2 }"#).is_err());
        // Nested objects are checked as well.
        assert!(parse_json(r#"{ a: { b: 1, b: 2 } }"#).is_err());
        // Same key at different nesting levels is fine.
        assert!(parse_json(r#"{ a: { a: 1 }, b: { a: 2 } }"#).is_ok());
    }

    #[test]
    fn a_duplicate_key_is_reported_where_it_repeats() {
        // At the first *duplicated* occurrence, in its own spelling, whatever
        // object holds it — not at the start of the object.
        for (source, duplicate) in [
            (r#"{ a: 1, a: 2 }"#, "a: 2 }"),
            (r#"{ "a": 1, a: 2 }"#, "a: 2 }"),
            (r#"{ a: { b: 1, b: 2 } }"#, "b: 2 } }"),
            (r#"{ k: 1, k: 2, k: 3 }"#, "k: 2, k: 3 }"),
        ] {
            let message = parse_json(source).unwrap_err().message;
            assert!(message.contains("keys are unique"), "{message}");
            assert!(
                message.contains(&format!("found {duplicate:?}")),
                "{message}"
            );
        }
    }

    #[test]
    fn a_unicode_escape_takes_four_hex_digits() {
        // `u16::from_str_radix` accepts a leading `+`, so `\u+041` used to
        // decode to "A"; JSON requires exactly four hex DIGITS.
        assert_eq!(unquote_str(r#""\u+041""#), None);
        assert_eq!(unquote_str(r#""\u-041""#), None);
        assert_eq!(unquote_str(r#""\u 041""#), None);
        // Valid escapes (including surrogate pairs) still decode.
        assert_eq!(unquote_str(r#""A""#), Some("A".to_string()));
        assert_eq!(unquote_str(r#""😀""#), Some("😀".to_string()));
    }

    #[test]
    fn a_truncated_escape_reports_a_location() {
        let err = parse_json(r#""\u12""#).unwrap_err();
        assert!(err.message.contains("line 1, column 2"), "{err}");
        assert!(err.message.contains("four hex digits"), "{err}");
    }

    #[test]
    fn an_out_of_range_integer_literal_is_rejected() {
        // serde_json (without `arbitrary_precision`) degrades an out-of-range
        // integer to f64, storing 1.8446744073709552e19 — a DIFFERENT number —
        // and re-serializing it in exponent form, so EXPORT no longer
        // round-trips the literal.
        assert!(parse_json("18446744073709551617").is_err());
        assert!(parse_json("-9223372036854775809").is_err());

        // In a statement the error is anchored at the offending literal.
        let err = parse_kml(
            r#"CREATE CONCEPT ?c { TYPE "T" SET ATTRIBUTES { n: 18446744073709551617 } }"#,
        )
        .unwrap_err();
        assert!(
            err.message.contains("line 1, column 50"),
            "error should point at the literal: {}",
            err.message
        );

        // All spellings use the safe binary64 integral range (§9.3).
        for source in [
            "18446744073709551615",
            "-9223372036854775808",
            "1.8446744073709552e19",
            "1e400",
            "9007199254740992.0",
            "1e-400",
        ] {
            assert!(parse_json(source).is_err(), "{source}");
        }
        assert_eq!(
            parse_json("9007199254740991").unwrap(),
            Json::from(9_007_199_254_740_991u64)
        );
        // `-0` has no fraction or exponent, so it is the integer 0.
        assert_eq!(parse_json("-0").unwrap(), Json::from(0));
    }

    #[test]
    fn json_literals_are_case_sensitive() {
        // "The KIP protocol is case-sensitive" (§2.8.2).
        assert!(parse_json("TRUE").is_err());
        assert!(parse_json("FaLsE").is_err());
        assert!(parse_json("NULL").is_err());
        assert_eq!(parse_json("true").unwrap(), Json::Bool(true));
        assert_eq!(parse_json("false").unwrap(), Json::Bool(false));
        assert_eq!(parse_json("null").unwrap(), Json::Null);
    }
}
