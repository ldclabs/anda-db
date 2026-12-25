//! The executable AST a request carries (Spec §73.2) against its schema.
//!
//! `schemas/kip-exec-ast.schema.json` is what a host builder writes to and
//! [`Command`]'s serde form is what this crate reads, so the two have to be the
//! same language: every statement the parser accepts encodes to an AST the
//! schema admits and decodes back unchanged, and a member the schema does not
//! define is refused rather than dropped.

#[path = "support/json_schema.rs"]
mod json_schema;

use anda_kip::{Command, KIP_SYNTAX, Operation, memory::EXEC_AST_SCHEMA, parse_kip};
use json_schema::Schema;
use serde_json::{Value, json};
use std::path::Path;

/// Every command the syntax card and KIP's engine suite spell.
fn statements() -> Vec<String> {
    fn collect(value: &Value, out: &mut Vec<String>) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    match value {
                        Value::String(text) if key == "command" => out.push(text.clone()),
                        _ => collect(value, out),
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    match item {
                        // A setup step may be the bare command.
                        Value::String(text) => out.push(text.clone()),
                        _ => collect(item, out),
                    }
                }
            }
            _ => {}
        }
    }
    let mut out: Vec<String> = KIP_SYNTAX
        .split("```kip\n")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
        .map(str::to_string)
        .collect();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/kip-conformance-2.0");
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let source = std::fs::read_to_string(&path).unwrap();
                collect(&serde_json::from_str(&source).unwrap(), &mut out);
            }
        }
    }
    out
}

#[test]
fn every_statement_lowers_to_an_ast_the_schema_admits() {
    let schema = Schema::new(EXEC_AST_SCHEMA);
    let mut checked = 0;
    for source in statements() {
        let Ok(command) = parse_kip(&source) else {
            continue;
        };
        let wire = serde_json::to_value(&command).unwrap();
        schema.assert_valid(&source, &wire);
        let decoded: Command =
            serde_json::from_value(wire).unwrap_or_else(|err| panic!("{source}\n{err}"));
        assert_eq!(decoded, command, "{source}");
        let operation = Operation {
            ast: Some(decoded),
            ..Default::default()
        };
        assert_eq!(
            operation
                .parse()
                .unwrap_or_else(|err| panic!("{source}\n{err}")),
            command
        );
        checked += 1;
    }
    assert!(checked > 100, "only {checked} statements were checked");
}

/// A member nobody reads is a constraint the builder believes in and the
/// engine never applied, so it is an error on both sides.
#[test]
fn an_ast_member_nobody_defines_is_refused_not_dropped() {
    let schema = Schema::new(EXEC_AST_SCHEMA);
    let command =
        parse_kip(r#"FIND(?p.name) WHERE { ?p CONCEPT {type: "Person"} } LIMIT 5"#).unwrap();
    let wire = serde_json::to_value(&command).unwrap();
    schema.assert_valid("the parsed query", &wire);

    let mut misspelled = wire.clone();
    misspelled["Kql"]["limits"] = misspelled["Kql"]["limit"].take();
    misspelled["Kql"]["limit"] = Value::Null;
    assert!(!schema.validate(&misspelled).is_empty());
    assert!(serde_json::from_value::<Command>(misspelled).is_err());

    let mut nested = wire;
    nested["Kql"]["where_clauses"][0]["Concept"]["state"] = json!("archived");
    assert!(!schema.validate(&nested).is_empty());
    assert!(serde_json::from_value::<Command>(nested).is_err());
}

/// CONTROL has no executable AST: its structured form is the payload itself.
#[test]
fn control_is_no_ast() {
    for ast in [
        json!({"Control": {"action": "read_exposures"}}),
        json!({"action": "read_exposures"}),
    ] {
        assert!(serde_json::from_value::<Command>(ast).is_err());
    }
}
