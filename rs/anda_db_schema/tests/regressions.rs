//! Boundary regressions: exercise persisted data and the public API together.
use anda_db_schema::{
    Cbor, Document, DocumentOwned, Fe, FieldKey, FieldValueBudget, Ft, Fv, Json,
    MAX_CONVERSION_DEPTH, Schema, bf16,
};
use std::{collections::BTreeMap, sync::Arc};

fn schema(ft: Ft, version: u64) -> Schema {
    let mut builder = Schema::builder();
    builder.with_version(version);
    builder
        .add_field(Fe::new("payload".into(), ft).unwrap())
        .unwrap();
    builder.build().unwrap()
}

fn map(fields: &[(&str, Ft)]) -> Ft {
    Ft::Map(
        fields
            .iter()
            .map(|(key, ft)| ((*key).into(), ft.clone()))
            .collect(),
    )
}

#[test]
fn finite_f32_json_roundtrip_preserves_bits() {
    let s = Arc::new(schema(Ft::F32, 0));
    let mut state = 0x12345678u32;
    for bits in [0, 0x80000000, 1, 0x470e2fd0, 0xfcbe64a0]
        .into_iter()
        .chain((0..200_000).map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state
        }))
    {
        let f = f32::from_bits(bits);
        if !f.is_finite() {
            continue;
        }
        let wire = serde_json::to_string(&Fv::F32(f)).unwrap();
        let value: Fv = serde_json::from_str(&wire).unwrap();
        let raw = DocumentOwned {
            fields: BTreeMap::from([(0, Fv::U64(1)), (1, value)]),
        };
        let doc = Document::try_from_doc(s.clone(), raw)
            .unwrap_or_else(|err| panic!("{bits:08x}: {wire}: {err}"));
        let value = doc.get_field("payload").unwrap();
        assert_eq!(value, &Fv::F32(f), "{wire}");
        assert_eq!(f32::try_from(value).unwrap().to_bits(), bits, "{wire}");
    }
}

#[test]
fn nested_key_cannot_be_reused_after_multiple_upgrades() {
    let first = schema(map(&[("keep", Ft::Bool), ("x", Ft::Text)]), 1);
    let stored = Document::try_from(
        Arc::new(first.clone()),
        &serde_json::json!({"_id":1,"payload":{"keep":true,"x":"old"}}),
    )
    .unwrap();
    let mut second = schema(map(&[("keep", Ft::Bool)]), 2);
    second.upgrade_with(&first).unwrap();
    let second: Schema = serde_json::from_value(serde_json::to_value(second).unwrap()).unwrap();
    assert!(Document::try_from_doc(Arc::new(second.clone()), stored.clone().into()).is_ok());
    for ft in [Ft::Text, Ft::U64] {
        let mut third = schema(
            map(&[("keep", Ft::Bool), ("x", Ft::Option(Box::new(ft)))]),
            3,
        );
        let before = serde_json::to_value(&third).unwrap();
        assert!(third.upgrade_with(&second).is_err());
        assert_eq!(serde_json::to_value(third).unwrap(), before);
    }
}

#[test]
fn legacy_schema_cannot_allocate_from_unknown_history() {
    let mut wire = serde_json::to_value(schema(Ft::Text, 1)).unwrap();
    wire.as_object_mut().unwrap().remove("next_idx");
    let old: Schema = serde_json::from_value(wire).unwrap();
    let mut b = Schema::builder();
    b.with_version(2);
    b.add_field(Fe::new("payload".into(), Ft::Text).unwrap())
        .unwrap();
    b.add_field(Fe::new("new_field".into(), Ft::Option(Box::new(Ft::Text))).unwrap())
        .unwrap();
    let mut new = b.build().unwrap();
    assert!(new.upgrade_with(&old).is_err());
}

#[test]
fn open_map_cannot_be_narrowed_without_rewriting_values() {
    let old = schema(map(&[]), 1);
    let mut new = schema(map(&[("x", Ft::Option(Box::new(Ft::U64)))]), 2);
    assert!(new.upgrade_with(&old).is_err());
    // Opening a fixed map would expose older keys that had been pruned by
    // the immediately preceding schema, bypassing their tombstones.
    let fixed = schema(map(&[("keep", Ft::Bool)]), 1);
    let mut opened = schema(map(&[]), 2);
    assert!(opened.upgrade_with(&fixed).is_err());
}

#[test]
fn builder_revalidates_deserialized_entries() {
    for (name, ft) in [
        ("Invalid Name!", serde_json::json!("Text")),
        ("valid", serde_json::json!({"Option":{"Option":"Text"}})),
    ] {
        let entry: Fe =
            serde_json::from_value(serde_json::json!({"n":name,"d":"","t":ft,"u":false,"i":0}))
                .unwrap();
        let mut builder = Schema::builder();
        assert!(builder.add_field(entry).is_err());
        assert_eq!(builder.build().unwrap().len(), 1);
    }
}

#[test]
fn json_fields_reject_non_json_shapes_on_read() {
    for value in [
        Fv::Bytes(vec![1]),
        Fv::Map(BTreeMap::from([(FieldKey::I64(1), Fv::U64(2))])),
        Fv::Array(vec![Fv::Bytes(vec![1])]),
    ] {
        assert!(Ft::Json.validate(&value).is_err());
        let owned = DocumentOwned {
            fields: BTreeMap::from([(0, Fv::U64(1)), (1, value)]),
        };
        assert!(Document::try_from_doc(Arc::new(schema(Ft::Json, 0)), owned).is_err());
    }
}

#[test]
fn required_nested_json_distinguishes_missing_from_null() {
    let ft = map(&[("value", Ft::Json)]);
    assert!(ft.extract(Cbor::Map(vec![])).is_err());
    assert!(ft.validate(&Fv::Map(BTreeMap::new())).is_err());
    let value = ft
        .extract(Cbor::Map(vec![(Cbor::Text("value".into()), Cbor::Null)]))
        .unwrap();
    ft.validate(&value).unwrap();
    assert_eq!(
        value.deserialized::<Json>().unwrap(),
        serde_json::json!({"value":null})
    );
}

#[test]
fn required_json_null_is_consistent_across_document_boundaries() {
    let s = Arc::new(schema(Ft::Json, 0));
    let mut doc = Document::try_from(
        s.clone(),
        &serde_json::json!({
            "_id": 1, "payload": null
        }),
    )
    .unwrap();
    doc.set_field("payload", Fv::Null).unwrap();
    assert_eq!(doc.get_field("payload"), Some(&Fv::Json(Json::Null)));
    doc.set_field_as("payload", &Json::Null).unwrap();
    assert_eq!(doc.get_field("payload"), Some(&Fv::Json(Json::Null)));
    s.validate(doc.fields()).unwrap();

    let raw = DocumentOwned {
        fields: BTreeMap::from([(0, Fv::U64(1)), (1, Fv::Null)]),
    };
    s.validate(&raw.fields).unwrap();
    doc.set_doc(raw.clone()).unwrap();
    let restored = Document::try_from_doc(s.clone(), raw).unwrap();
    assert_eq!(restored.get_field("payload"), Some(&Fv::Json(Json::Null)));
    let json: Json = restored.try_into().unwrap();
    assert_eq!(json, serde_json::json!({"_id": 1, "payload": null}));

    for wire in [false, true] {
        let raw: DocumentOwned = if wire {
            let mut bytes = Vec::new();
            cbor2::to_writer(&doc, &mut bytes).unwrap();
            cbor2::from_reader(bytes.as_slice()).unwrap()
        } else {
            serde_json::from_str(&serde_json::to_string(&doc).unwrap()).unwrap()
        };
        s.validate(&raw.fields).unwrap();
        let restored = Document::try_from_doc(s.clone(), raw).unwrap();
        assert_eq!(restored.get_field("payload"), Some(&Fv::Json(Json::Null)));
    }
    assert!(Document::try_from(s.clone(), &serde_json::json!({"_id": 1})).is_err());
    assert!(s.validate(&BTreeMap::from([(0, Fv::U64(1))])).is_err());
    assert!(
        Fe::new("required".into(), Ft::Text)
            .unwrap()
            .coerce(Fv::Null)
            .is_err()
    );
    assert_eq!(
        Fe::new("optional".into(), Ft::Option(Box::new(Ft::Json)))
            .unwrap()
            .coerce(Fv::Null)
            .unwrap(),
        Fv::Null
    );
}

#[test]
fn byte_array_coercion_preserves_compatibility_and_atomic_updates() {
    let s = Arc::new(schema(Ft::Bytes, 0));
    let entry = s.get_field("payload").unwrap();
    for input in [
        Fv::Array(vec![]),
        Fv::Array(vec![Fv::U64(0), Fv::I64(255)]),
        Fv::Array(vec![Fv::U64(1), Fv::Json(serde_json::json!(2))]),
        Fv::Json(serde_json::json!([0, 255])),
    ] {
        let expected = entry
            .extract(Cbor::serialized(&input).unwrap(), true)
            .unwrap();
        assert_eq!(entry.coerce(input).unwrap(), expected);
    }
    let bytes = vec![7; 4096];
    let pointer = bytes.as_ptr();
    let mut doc = Document::new(s);
    doc.set_id(1)
        .set_field("payload", Fv::Bytes(bytes))
        .unwrap();
    let Some(Fv::Bytes(bytes)) = doc.get_field("payload") else {
        panic!("bytes")
    };
    assert_eq!(bytes.as_ptr(), pointer);
    for invalid in [Fv::I64(-1), Fv::U64(256), Fv::F64(1.0), Fv::Null] {
        assert!(
            doc.set_field("payload", Fv::Array(vec![Fv::U64(0), invalid]))
                .is_err()
        );
        assert_eq!(doc.get_field("payload"), Some(&Fv::Bytes(vec![7; 4096])));
    }
}

#[test]
fn complexity_budget_counts_mixed_containers_and_json_wrappers() {
    // Eight nodes, maximum depth five; the Json wrapper is a separate node.
    let mixed = Fv::Array(vec![
        Fv::Map(BTreeMap::from([(
            "x".into(),
            Fv::Json(serde_json::json!({"a": [true, null]})),
        )])),
        Fv::U64(7),
    ]);
    let exact = FieldValueBudget {
        max_nodes: 8,
        max_depth: 5,
        max_array_len: 2,
        max_map_entries: 1,
    };
    mixed.validate_complexity_with(exact).unwrap();
    assert!(
        mixed
            .validate_complexity_with(FieldValueBudget {
                max_nodes: 7,
                ..exact
            })
            .is_err()
    );
    assert!(
        mixed
            .validate_complexity_with(FieldValueBudget {
                max_depth: 4,
                ..exact
            })
            .is_err()
    );
    for scalar in [Json::Null, serde_json::json!(42), serde_json::json!("text")] {
        let value = Fv::Json(scalar);
        let budget = FieldValueBudget {
            max_nodes: 2,
            max_depth: 1,
            ..exact
        };
        value.validate_complexity_with(budget).unwrap();
        assert!(
            value
                .validate_complexity_with(FieldValueBudget {
                    max_nodes: 1,
                    ..budget
                })
                .is_err()
        );
        assert!(
            value
                .validate_complexity_with(FieldValueBudget {
                    max_depth: 0,
                    ..budget
                })
                .is_err()
        );
    }
    for value in [
        Fv::Array(vec![Fv::Null; 2]),
        Fv::Map(BTreeMap::from([
            ("a".into(), Fv::Null),
            ("b".into(), Fv::Null),
        ])),
        Fv::Json(serde_json::json!([null, null])),
        Fv::Json(serde_json::json!({"a": null, "b": null})),
    ] {
        assert!(
            value
                .validate_complexity_with(FieldValueBudget {
                    max_array_len: 1,
                    max_map_entries: 1,
                    ..Default::default()
                })
                .is_err()
        );
    }
    for value in [
        Fv::Null,
        Fv::Array(vec![]),
        Fv::Map(BTreeMap::new()),
        Fv::Json(Json::Null),
    ] {
        assert!(
            value
                .validate_complexity_with(FieldValueBudget {
                    max_nodes: 0,
                    ..Default::default()
                })
                .is_err()
        );
    }
}

#[test]
fn typed_updates_enforce_write_limits_while_old_wide_values_stay_readable() {
    let s = Arc::new(schema(Ft::Array(vec![Ft::U64]), 0));
    let wide = vec![7u64; FieldValueBudget::default().max_array_len + 1];
    let raw = DocumentOwned {
        fields: BTreeMap::from([(0, Fv::U64(1)), (1, Fv::from(wide.clone()))]),
    };
    let mut doc = Document::try_from_doc(s.clone(), raw).unwrap();
    assert!(doc.set_field_as("payload", &wide).is_err());
    assert_eq!(doc.get_field_as::<Vec<u64>>("payload").unwrap(), wide);
    assert!(Document::try_from(s, &serde_json::json!({"_id": 1, "payload": wide})).is_err());
    doc.set_field_as("payload", &vec![1u64, 2]).unwrap();
    assert_eq!(doc.get_field_as::<Vec<u64>>("payload").unwrap(), vec![1, 2]);
}

#[test]
fn json_floats_never_silently_become_null() {
    for value in [Fv::F32(f32::INFINITY), Fv::F64(f64::NEG_INFINITY)] {
        assert!(serde_json::to_string(&value).is_err());
        let mut wire = Vec::new();
        cbor2::to_writer(&value, &mut wire).unwrap();
        let decoded: Fv = cbor2::from_reader(wire.as_slice()).unwrap();
        assert!(matches!(decoded, Fv::F64(f) if f.is_infinite()));
    }
}

#[test]
fn duplicate_document_indexes_and_type_keys_are_rejected() {
    assert!(serde_json::from_str::<DocumentOwned>(r#"{"f":{"0":1,"0":2}}"#).is_err());
    assert!(serde_json::from_str::<Ft>(r#"{"Map":{"x":"U64","x":"Text"}}"#).is_err());
    let raw = Cbor::Map(vec![(
        Cbor::Text("f".into()),
        Cbor::Map(vec![(0.into(), 1.into()), (0.into(), 2.into())]),
    )]);
    let mut bytes = Vec::new();
    cbor2::to_writer(&raw, &mut bytes).unwrap();
    assert!(cbor2::from_reader::<DocumentOwned, _>(bytes.as_slice()).is_err());
}

#[test]
fn json_extraction_shares_the_container_depth_bound() {
    let mut value = Cbor::Null;
    for _ in 0..MAX_CONVERSION_DEPTH {
        value = Cbor::Array(vec![value]);
    }
    assert!(Ft::Json.extract(value.clone()).is_ok());
    assert!(Ft::Json.extract(Cbor::Array(vec![value])).is_err());
}

#[test]
fn recovered_history_covers_raw_indexes_and_nested_keys() {
    let mut wire = serde_json::to_value(schema(map(&[("keep", Ft::Bool)]), 1)).unwrap();
    wire.as_object_mut().unwrap().remove("next_idx");
    wire.as_object_mut().unwrap().remove("history");
    let old: Schema = serde_json::from_value(wire).unwrap();
    let raw = DocumentOwned {
        fields: BTreeMap::from([
            (0, Fv::U64(1)),
            (
                1,
                Fv::Map(BTreeMap::from([
                    ("keep".into(), Fv::Bool(true)),
                    ("retired".into(), Fv::Text("old".into())),
                ])),
            ),
            (9, Fv::Text("retired top field".into())),
        ]),
    };
    let mut recovery = old.history_recovery();
    recovery.observe(&raw).unwrap();
    let recovered = recovery.finish();
    assert_eq!(recovered.allocated_idx_end(), 10);
    let mut bad = schema(
        map(&[
            ("keep", Ft::Bool),
            ("retired", Ft::Option(Box::new(Ft::Text))),
        ]),
        2,
    );
    assert!(bad.upgrade_with(&recovered).is_err());
    let mut good = schema(
        map(&[
            ("keep", Ft::Bool),
            ("fresh", Ft::Option(Box::new(Ft::Text))),
        ]),
        2,
    );
    good.upgrade_with(&recovered).unwrap();
    Document::try_from_doc(Arc::new(good), raw).unwrap();
}

#[test]
fn history_recovery_does_not_expand_a_trusted_allocation_watermark() {
    let mut wire = serde_json::to_value(schema(Ft::Text, 1)).unwrap();
    wire.as_object_mut().unwrap().remove("history");
    let old: Schema = serde_json::from_value(wire).unwrap();
    assert!(old.has_allocation_watermark());
    assert!(!old.has_upgrade_history());

    // Index 2 can be a write from an interrupted upgrade. The durable
    // watermark says it is the next allocatable index, so recovery of the
    // independently missing nested-key history must not move that boundary.
    let raw = DocumentOwned {
        fields: BTreeMap::from([
            (0, Fv::U64(1)),
            (1, Fv::Text("old".into())),
            (2, Fv::Text("written before metadata checkpoint".into())),
        ]),
    };
    let mut recovery = old.history_recovery();
    recovery.observe(&raw).unwrap();
    let recovered = recovery.finish();
    assert_eq!(recovered.allocated_idx_end(), 2);

    let mut builder = Schema::builder();
    builder.with_version(2);
    builder
        .add_field(Fe::new("payload".into(), Ft::Text).unwrap())
        .unwrap();
    builder
        .add_field(Fe::new("fresh".into(), Ft::Option(Box::new(Ft::Text))).unwrap())
        .unwrap();
    let mut upgraded = builder.build().unwrap();
    upgraded.upgrade_with(&recovered).unwrap();
    assert_eq!(upgraded.get_field("fresh").unwrap().idx(), 2);

    let loaded = Document::try_from_doc(Arc::new(upgraded), raw).unwrap();
    assert_eq!(
        loaded.get_field("fresh"),
        Some(&Fv::Text("written before metadata checkpoint".into()))
    );
}

#[test]
fn nested_history_is_preserved_through_arrays_and_wildcard_maps() {
    let nested = |with_key: bool| {
        let mut fields = vec![("keep", Ft::Bool)];
        if with_key {
            fields.push(("retired", Ft::Option(Box::new(Ft::Text))));
        }
        map(&fields)
    };
    let wrap = |ft| {
        Ft::Array(vec![Ft::Option(Box::new(Ft::Map(BTreeMap::from([(
            "*".into(),
            ft,
        )]))))])
    };
    let first = schema(wrap(nested(true)), 1);
    let mut second = schema(wrap(nested(false)), 2);
    second.upgrade_with(&first).unwrap();
    let mut bytes = Vec::new();
    cbor2::to_writer(&second, &mut bytes).unwrap();
    let second: Schema = cbor2::from_reader(bytes.as_slice()).unwrap();
    let mut third = schema(wrap(nested(true)), 3);
    assert!(third.upgrade_with(&second).is_err());
}

#[test]
fn field_updates_are_atomic_and_move_canonical_buffers() {
    let s = Arc::new(schema(Ft::Vector, 0));
    let mut doc = Document::new(s);
    doc.set_id(1);
    let vector = vec![anda_db_schema::bf16::from_f32(1.0); 1536];
    let pointer = vector.as_ptr();
    doc.set_field("payload", Fv::Vector(vector)).unwrap();
    let Some(Fv::Vector(value)) = doc.get_field("payload") else {
        panic!("vector")
    };
    assert_eq!(
        value.as_ptr(),
        pointer,
        "canonical vector allocation must be retained"
    );
    assert!(
        doc.set_field("payload", Fv::Array(vec![Fv::U64(65536)]))
            .is_err()
    );
    assert_eq!(
        doc.get_field_as::<Vec<anda_db_schema::bf16>>("payload")
            .unwrap()
            .len(),
        1536
    );
    let before = serde_json::to_value(&doc).unwrap();
    assert!(
        doc.set_doc(DocumentOwned {
            fields: BTreeMap::from([(0, Fv::U64(1)), (1, Fv::Text("invalid".into()))])
        })
        .is_err()
    );
    assert_eq!(serde_json::to_value(doc).unwrap(), before);
}

#[test]
fn vector_fast_path_falls_back_to_established_cbor_coercion() {
    let entry = Fe::new("vector".into(), Ft::Vector).unwrap();
    assert_eq!(
        entry
            .coerce(Fv::Array(vec![Fv::Json(serde_json::json!(1))]))
            .unwrap(),
        Fv::Vector(vec![anda_db_schema::bf16::from_bits(1)])
    );
    assert!(
        entry
            .coerce(Fv::Array(vec![Fv::Json(serde_json::json!("invalid"))]))
            .is_err()
    );
}

#[test]
fn json_conversion_rejects_cbor_tags_instead_of_discarding_them() {
    let tagged = Cbor::Tag(0, Box::new(Cbor::Text("2026-09-06".into())));
    assert!(Ft::Json.extract(tagged.clone()).is_err());
    assert!(Fv::json_from(tagged).is_err());
    assert_eq!(
        Ft::Json.extract(Cbor::Text("2026-09-06".into())).unwrap(),
        Fv::Json(Json::String("2026-09-06".into()))
    );
}

#[test]
fn mistyped_large_values_produce_bounded_errors() {
    let text = Fe::new("title".into(), Ft::Text).unwrap();
    let err = text
        .coerce(Fv::Bytes(vec![7; 65_536]))
        .unwrap_err()
        .to_string();
    assert!(err.len() < 512, "{} bytes: {err}", err.len());
    assert!(err.ends_with('…'), "{err}");
    assert_eq!(err.matches("Invalid field value").count(), 1, "{err}");

    let flag = Fe::new("flag".into(), Ft::Bool).unwrap();
    let err = flag
        .coerce(Fv::Vector(vec![anda_db_schema::bf16::from_f32(0.5); 1536]))
        .unwrap_err()
        .to_string();
    assert!(err.len() < 512, "{} bytes: {err}", err.len());

    let err = Document::try_from(Arc::new(schema(Ft::Text, 0)), &vec![0u64; 65_536])
        .unwrap_err()
        .to_string();
    assert!(err.len() < 512, "{} bytes: {err}", err.len());

    // Small values keep their full detail.
    let err = text.coerce(Fv::U64(5)).unwrap_err().to_string();
    assert_eq!(
        err,
        "Invalid field value: field title is invalid, error: expected Text, got 5"
    );
}

#[test]
fn oversized_keys_and_names_produce_bounded_errors() {
    let long = "k".repeat(1 << 20);
    let open = Arc::new(schema(map(&[("a", Ft::U64)]), 0));
    let entry = open.get_field("payload").unwrap();
    let mut doc = Document::new(open.clone());
    let bytes_key = Fv::Map(BTreeMap::from([(
        FieldKey::Bytes(vec![7; 1 << 20]),
        Fv::U64(1),
    )]));
    let wide = Ft::Map(BTreeMap::from([("*".into(), Ft::U64)]));
    for err in [
        Document::try_from(
            open.clone(),
            &BTreeMap::from([("payload", BTreeMap::from([(long.as_str(), 1)]))]),
        )
        .unwrap_err()
        .to_string(),
        entry.coerce(bytes_key.clone()).unwrap_err().to_string(),
        entry.validate(&bytes_key).unwrap_err().to_string(),
        wide.validate(&bytes_key).unwrap_err().to_string(),
        Ft::Json.validate(&bytes_key).unwrap_err().to_string(),
        doc.set_field(&long, Fv::Null).unwrap_err().to_string(),
        doc.get_field_or_err(&long).unwrap_err().to_string(),
        doc.get_field_as::<u64>(&long).unwrap_err().to_string(),
        serde_json::from_value::<Fv>(serde_json::json!(format!("b64:!{long}")))
            .unwrap_err()
            .to_string(),
    ] {
        assert!(err.len() < 512, "{} bytes: {err:.200}", err.len());
    }
}

#[test]
fn cbor_tags_and_simple_values_are_never_stored_as_marker_maps() {
    use cbor2::tag::{AllowAny, RequireExact};
    use serde::Serialize;

    fn json_doc<T: Serialize>(payload: &T) -> Result<Document, anda_db_schema::SchemaError> {
        #[derive(Serialize)]
        struct Row<'a, T> {
            _id: u64,
            payload: &'a T,
        }
        Document::try_from(Arc::new(schema(Ft::Json, 0)), &Row { _id: 1, payload })
    }

    // JSON cannot represent a tag, so storing one is an error ...
    let tagged = Cbor::Tag(1, Box::new(Cbor::Integer(1_700_000_000u64.into())));
    assert!(json_doc(&tagged).is_err());
    assert!(json_doc(&vec![tagged.clone()]).is_err());
    assert!(json_doc(&RequireExact::<u8, 1>(5)).is_err());
    assert!(json_doc(&cbor2::Simple::try_from(99).unwrap()).is_err());
    // ... while an absent tag is transparent.
    let doc = json_doc(&AllowAny(None, 5u8)).unwrap();
    assert_eq!(
        doc.get_field("payload"),
        Some(&Fv::Json(serde_json::json!(5)))
    );
    // Untyped values keep the tag's content, like `FieldValue::try_from`.
    assert_eq!(
        Fv::serialized(&tagged, None).unwrap(),
        Fv::U64(1_700_000_000)
    );
    // An open map must not turn the marker into a key.
    let open = Ft::Map(BTreeMap::new());
    assert!(Fv::serialized(&tagged, Some(&open)).is_err());
}

#[test]
fn json_integers_read_into_float_fields() {
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Score {
        score: f64,
        weights: Vec<f32>,
    }
    let value = Fv::Json(serde_json::json!({ "score": 1, "weights": [1, 0.5, -2] }));
    assert_eq!(
        value.deserialized::<Score>().unwrap(),
        Score {
            score: 1.0,
            weights: vec![1.0, 0.5, -2.0],
        }
    );
    // Text and other JSON shapes are still a type mismatch.
    assert!(
        Fv::Json(serde_json::json!("1"))
            .deserialized::<f64>()
            .is_err()
    );
    // A typed integer field keeps its CBOR major type.
    assert!(Fv::U64(1).deserialized::<f64>().is_err());
}

/// Reading vectors by their declared type must not change what a stored
/// document means, nor how a damaged one is reported.
#[test]
fn from_stored_agrees_with_schema_less_decoding() {
    let mut builder = Schema::builder();
    for (name, ft) in [
        ("embedding", Ft::Vector),
        ("optional", Ft::Option(Box::new(Ft::Vector))),
        ("note", Ft::Option(Box::new(Ft::Text))),
    ] {
        builder
            .add_field(Fe::new(name.into(), ft).unwrap())
            .unwrap();
    }
    let schema = Arc::new(builder.build().unwrap());
    let idx = |name: &str| Cbor::from(schema.get_field(name).unwrap().idx() as u64);
    let read = |doc: Result<DocumentOwned, cbor2::de::Error>| match doc {
        Ok(doc) => format!("{:?}", Document::try_from_doc(schema.clone(), doc)),
        Err(err) => format!("undecodable: {err:?}"),
    };
    let check = |bytes: &[u8]| {
        let expected = read(cbor2::from_slice(bytes));
        assert_eq!(read(DocumentOwned::from_stored(&schema, bytes)), expected);
        expected
    };
    let bits = |values: &[u64]| Cbor::Array(values.iter().map(|v| Cbor::from(*v)).collect());

    let good = bits(&[0, 0x3f80, 0x7fc0, 0xffff]);
    let packed = Cbor::Bytes(vec![0, 0, 0x80, 0x3f, 0xc0, 0x7f, 0xff, 0xff]);
    for (embedding, optional) in [
        (&packed, None),
        (&good, Some(Cbor::Null)),
        (&packed, Some(good.clone())),
        (&good, Some(packed.clone())),
    ] {
        let mut fields = vec![
            (idx("_id"), 1.into()),
            (idx("embedding"), embedding.clone()),
            (idx("note"), "text".into()),
        ];
        fields.extend(optional.map(|value| (idx("optional"), value)));
        let doc = Cbor::Map(vec![
            ("unknown".into(), bits(&[1])),
            ("f".into(), Cbor::Map(fields)),
        ]);
        let bytes = cbor2::to_vec(&doc).unwrap();
        let expected = check(&bytes);
        assert!(expected.starts_with("Ok("), "{expected}");
        let doc = DocumentOwned::from_stored(&schema, &bytes).unwrap();
        let embedding = &doc.fields[&schema.get_field("embedding").unwrap().idx()];
        let Fv::Vector(embedding) = embedding else {
            panic!("expected a Vector, got {embedding:?}");
        };
        let bits: Vec<u16> = embedding.iter().map(|v| v.to_bits()).collect();
        assert_eq!(bits, [0, 0x3f80, 0x7fc0, 0xffff]);
        for len in 0..bytes.len() {
            check(&bytes[..len]);
        }
    }

    for bad in [
        Cbor::Null,
        bits(&[1, 0x1_0000]),
        Cbor::Array(vec![1.into(), (-1).into()]),
        Cbor::Array(vec![1.into(), 1.5.into()]),
        Cbor::Array(vec![1.into(), Cbor::Null]),
        Cbor::Array(vec![Cbor::Tag(1, Box::new(1.into()))]),
        Cbor::Array(vec![good.clone()]),
        Cbor::Bytes(vec![1, 2, 3]),
        "text".into(),
        Cbor::Map(vec![(1.into(), 1.into())]),
        Cbor::Tag(1, Box::new(good.clone())),
    ] {
        for name in ["embedding", "optional"] {
            let mut fields = vec![(idx("_id"), 1.into()), (idx(name), bad.clone())];
            if name == "optional" {
                fields.push((idx("embedding"), good.clone()));
            }
            let doc = Cbor::Map(vec![("f".into(), Cbor::Map(fields))]);
            let result = check(&cbor2::to_vec(&doc).unwrap());
            let null = matches!(bad, Cbor::Null) && name == "optional";
            assert_eq!(result.starts_with("Ok("), null, "{name} {bad:?}: {result}");
        }
    }

    let twice = Cbor::Map(vec![
        (idx("embedding"), good.clone()),
        (idx("embedding"), good),
    ]);
    let fields: (Cbor, Cbor) = ("f".into(), Cbor::Map(vec![]));
    for doc in [
        Cbor::Map(vec![("f".into(), twice)]),
        Cbor::Map(vec![fields.clone(), fields]),
        Cbor::Map(vec![]),
        Cbor::Null,
    ] {
        assert!(check(&cbor2::to_vec(&doc).unwrap()).starts_with("undecodable"));
    }
}

/// The on-disk form of a vector: changing it needs a reader for this one.
#[test]
fn stored_vectors_are_little_endian_byte_strings() {
    let vector = |values: &[f32]| Fv::Vector(values.iter().map(|v| bf16::from_f32(*v)).collect());
    let mut builder = Schema::builder();
    for (name, ft) in [
        ("embedding", Ft::Vector),
        ("optional", Ft::Option(Box::new(Ft::Vector))),
        ("nested", map(&[("v", Ft::Vector)])),
    ] {
        builder
            .add_field(Fe::new(name.into(), ft).unwrap())
            .unwrap();
    }
    let schema = Arc::new(builder.build().unwrap());
    let mut doc = Document::new(schema.clone());
    let nested = Fv::Map([("v".into(), vector(&[1.0]))].into());
    doc.set_field("_id", 7u64.into()).unwrap();
    doc.set_field("embedding", vector(&[1.0, -2.0])).unwrap();
    doc.set_field("optional", vector(&[])).unwrap();
    doc.set_field("nested", nested).unwrap();

    let bytes = cbor2::to_vec(&doc).unwrap();
    let idx = |name: &str| Cbor::from(schema.get_field(name).unwrap().idx() as u64);
    let nested = Cbor::Map(vec![("v".into(), Cbor::Array(vec![0x3f80.into()]))]);
    let expected = Cbor::Map(vec![(
        "f".into(),
        Cbor::Map(vec![
            (idx("_id"), 7.into()),
            (idx("embedding"), Cbor::Bytes(vec![0x80, 0x3f, 0x00, 0xc0])),
            (idx("optional"), Cbor::Bytes(vec![])),
            (idx("nested"), nested),
        ]),
    )]);
    assert_eq!(cbor2::from_slice::<Cbor>(&bytes).unwrap(), expected);
    let owned = DocumentOwned::from(doc.clone());
    assert_eq!(cbor2::to_vec(&owned).unwrap(), bytes);

    // Both with and without the schema, as mutation intents are read.
    for stored in [
        DocumentOwned::from_stored(&schema, &bytes).unwrap(),
        cbor2::from_slice(&bytes).unwrap(),
        serde_json::from_str(&serde_json::to_string(&doc).unwrap()).unwrap(),
    ] {
        let read = Document::try_from_doc(schema.clone(), stored).unwrap();
        assert_eq!(read.fields(), doc.fields());
    }

    // The packed form belongs to storage; it is not an input for a field.
    assert!(
        doc.set_field("embedding", Fv::Bytes(vec![0x80, 0x3f]))
            .is_err()
    );

    // Only top-level document fields use the packed form.
    let mut invalid = owned;
    let nested = schema.get_field("nested").unwrap().idx();
    invalid.fields.insert(
        nested,
        Fv::Map([("v".into(), Fv::Bytes(vec![0x80, 0x3f]))].into()),
    );
    assert!(Document::try_from_doc(schema, invalid).is_err());
}
