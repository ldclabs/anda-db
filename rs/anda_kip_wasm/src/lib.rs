//! WebAssembly bindings for the `anda_kip` parser.
//!
//! These exist to be the **oracle** in a differential test. The JavaScript KIP
//! engine (`@ldclabs/kip-do`) parses with `@ldclabs/kip-lang`, a native
//! TypeScript implementation; nothing structural forces the two grammars to
//! agree on what a command means, so `ts/kip-do/test/parser-oracle.test.ts`
//! compares them field for field over a corpus harvested from the conformance
//! fixtures and this crate's own tests. `anda_kip` is pure computation with no
//! I/O, so it compiles to `wasm32-unknown-unknown` unchanged and can serve as
//! the reference answer.
//!
//! Nothing ships this module: it is a test dependency of the JavaScript
//! package, not part of its published tarball.
//!
//! The boundary is deliberately narrow — one string in, one JSON string out.
//! Passing the AST as JSON rather than through `serde-wasm-bindgen` keeps the
//! ABI stable across wasm-bindgen versions and makes the payload trivially
//! inspectable when the two parsers disagree.

use anda_kip::{Command, CommandType, ErrorObject, KipError, KipErrorCode, parse_kip};
use serde::Serialize;
use wasm_bindgen::prelude::*;

/// Semantic version of this grammar, reported so a differential run can say
/// which revision it compared against.
const PARSER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Serialize)]
struct OkEnvelope<'a> {
    ok: &'a Command,
}

#[derive(Serialize)]
struct ErrEnvelope {
    error: ErrorObject,
}

#[derive(Serialize)]
#[serde(untagged)]
enum ParseEnvelope {
    Ok { ok: Command },
    Err { error: ErrorObject },
}

#[derive(Serialize)]
struct ErrorCatalogEntry {
    code: &'static str,
    name: &'static str,
    category: &'static str,
    retry: &'static str,
    hint: &'static str,
}

/// Renders a `KipError` as the same JSON envelope the engine puts on the wire
/// (§86.1), so a parse failure and an execution failure are indistinguishable
/// to the client.
fn error_json(err: &KipError) -> String {
    serde_json::to_string(&ErrEnvelope {
        error: ErrorObject::from(err.clone()),
    })
    .unwrap_or_else(|_| r#"{"error":{"code":"KIP_1001","name":"INVALID_SYNTAX","message":"failed to serialize error","hint":""}}"#.to_string())
}

/// Parses a KIP command (KQL, KML or META) into its AST.
///
/// Returns a JSON string of either `{"ok": <Command>}` or
/// `{"error": {code, name, message, hint}}`.
#[wasm_bindgen]
pub fn parse(input: &str) -> String {
    match parse_kip(input) {
        Ok(command) => match serde_json::to_string(&OkEnvelope { ok: &command }) {
            Ok(json) => json,
            Err(err) => error_json(&KipError::invalid_syntax(format!(
                "failed to serialize the parsed AST: {err}"
            ))),
        },
        Err(err) => error_json(&err),
    }
}

/// Parses a batch of commands in one call.
#[wasm_bindgen]
pub fn parse_batch(inputs_json: &str) -> String {
    let inputs: Vec<String> = match serde_json::from_str(inputs_json) {
        Ok(inputs) => inputs,
        Err(err) => {
            let envelope = error_json(&KipError::invalid_syntax(format!(
                "expected a JSON array of command strings: {err}"
            )));
            return format!("[{envelope}]");
        }
    };

    let results: Vec<ParseEnvelope> = inputs
        .iter()
        .map(|input| match parse_kip(input) {
            Ok(command) => ParseEnvelope::Ok { ok: command },
            Err(err) => ParseEnvelope::Err {
                error: ErrorObject::from(err),
            },
        })
        .collect();

    serde_json::to_string(&results).unwrap_or_else(|err| {
        let envelope = error_json(&KipError::invalid_syntax(format!(
            "failed to serialize batch ASTs: {err}"
        )));
        format!("[{envelope}]")
    })
}

/// Returns the grammar version this module was built from.
#[wasm_bindgen]
pub fn parser_version() -> String {
    PARSER_VERSION.to_string()
}

/// Dumps the complete KIP error taxonomy as JSON.
#[wasm_bindgen]
pub fn error_catalog() -> String {
    let entries: Vec<ErrorCatalogEntry> = KipErrorCode::ALL
        .iter()
        .map(|code| ErrorCatalogEntry {
            code: code.name(),
            name: code.name(),
            category: code.category().as_str(),
            retry: code.retry_class().as_str(),
            hint: code.hint(),
        })
        .collect();
    serde_json::to_string(&entries).unwrap_or_else(|_| "[]".to_string())
}

/// Returns the parsed command's family, or a JSON error envelope on failure.
#[wasm_bindgen]
pub fn parse_to_command_type(input: &str) -> String {
    match parse_kip(input) {
        Ok(command) => CommandType::from(&command).to_string(),
        Err(err) => error_json(&err),
    }
}
