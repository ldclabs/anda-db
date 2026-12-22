//! Direct `serde` serialization and deserialization for [`Document`] and
//! [`FieldValue`], bypassing intermediate [`cbor2::Value`] trees and CBOR byte
//! round-trips while preserving CBOR (`is_human_readable() == false`) semantics.

use half::bf16;
use serde::{
    Serialize,
    de::{self, DeserializeOwned, IntoDeserializer},
    ser,
};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
};

use crate::{
    Cbor, FieldEntry, FieldKey, FieldType, FieldValue, IndexedFieldValues, Json,
    MAX_CONVERSION_DEPTH, Schema, SchemaError, as_wildcard_map, error::Brief,
};

const CBOR2_FALLBACK_SENTINEL: &str = "\0__anda_cbor2_fallback__";

#[inline]
fn is_cbor2_marker(name: &str) -> bool {
    name.as_bytes().starts_with(b"@@")
}

#[inline]
fn check_cbor2_marker(name: &str) -> Result<(), SerError> {
    if is_cbor2_marker(name) {
        Err(SerError::cbor_fallback())
    } else {
        Ok(())
    }
}

fn check_depth(depth: usize) -> Result<(), SerError> {
    if depth > MAX_CONVERSION_DEPTH {
        return Err(SerError(SchemaError::FieldValue(format!(
            "value exceeds maximum nesting depth {MAX_CONVERSION_DEPTH}"
        ))));
    }
    Ok(())
}

fn exact_f32_from_integer(v: i128) -> Option<f32> {
    let f = v as f32;
    (f as i128 == v).then_some(f)
}

fn wrap_field_err(field: &FieldEntry, err: SchemaError) -> SchemaError {
    match err {
        SchemaError::Serialization(_) => err,
        other => SchemaError::FieldValue(format!(
            "field {:?} is invalid, error: {}",
            field.name(),
            other.detail()
        )),
    }
}

fn wrap_key_err(name: &str, err: SchemaError) -> SchemaError {
    match err {
        SchemaError::Serialization(_) => err,
        other => SchemaError::FieldValue(format!(
            "field {name:?} is invalid, error: {}",
            other.detail()
        )),
    }
}

// ---------------------------------------------------------------------------
// Direct serialization: T: Serialize -> Document / FieldValue
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SerError(SchemaError);

impl SerError {
    #[inline]
    fn cbor_fallback() -> Self {
        Self(SchemaError::Serialization(
            CBOR2_FALLBACK_SENTINEL.to_string(),
        ))
    }

    #[inline]
    fn is_cbor_fallback(&self) -> bool {
        matches!(&self.0, SchemaError::Serialization(msg) if msg == CBOR2_FALLBACK_SENTINEL)
    }
}

impl fmt::Display for SerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for SerError {}

impl ser::Error for SerError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(SchemaError::Serialization(format!(
            "failed to serialize document: {msg}"
        )))
    }
}

impl From<SchemaError> for SerError {
    fn from(err: SchemaError) -> Self {
        Self(err)
    }
}

fn serialize_document_via_cbor<T: Serialize>(
    schema: &Schema,
    doc: &T,
) -> Result<IndexedFieldValues, SchemaError> {
    let doc = Cbor::serialized(doc).map_err(|err| {
        SchemaError::Serialization(format!("failed to serialize document: {err:?}"))
    })?;
    let doc = doc.into_map().map_err(|err| {
        SchemaError::Validation(format!(
            "invalid document, expected CBOR map value, got {}",
            Brief(&err)
        ))
    })?;

    let mut fields = IndexedFieldValues::new();
    for (k, v) in doc {
        let k = k.into_text().map_err(|err| {
            SchemaError::Validation(format!(
                "invalid document field key, expected CBOR text value, got {}",
                Brief(&err)
            ))
        })?;
        let field = schema.get_field_or_err(&k)?;
        let value = field.extract(v, false)?;
        value.validate_complexity().map_err(|err| {
            SchemaError::FieldValue(format!("field {k:?} is invalid, error: {}", err.detail()))
        })?;
        if fields.insert(field.idx(), value).is_some() {
            return Err(SchemaError::Validation(format!(
                "duplicate field {k:?} in document"
            )));
        }
    }
    Ok(fields)
}

pub(crate) fn serialize_document<T: Serialize>(
    schema: &Schema,
    doc: &T,
) -> Result<IndexedFieldValues, SchemaError> {
    let fields = match doc.serialize(DocSerializer { schema }) {
        Ok(fields) => fields,
        Err(err) if err.is_cbor_fallback() => serialize_document_via_cbor(schema, doc)?,
        Err(err) => return Err(err.0),
    };
    for field in schema.iter() {
        if field.required() && !fields.contains_key(&field.idx()) {
            return Err(SchemaError::Validation(format!(
                "field {:?} is required",
                field.name()
            )));
        }
    }
    Ok(fields)
}

pub(crate) fn serialize_field_value<T: ?Sized + Serialize>(
    value: &T,
    ft: Option<&FieldType>,
) -> Result<FieldValue, SchemaError> {
    let res = match ft {
        Some(ft) => value.serialize(TypedSerializer { ft, depth: 0 }),
        None => value.serialize(UntypedSerializer { depth: 0 }),
    };
    match res {
        Ok(fv) => Ok(fv),
        Err(err) if err.is_cbor_fallback() => {
            let rt = Cbor::serialized(value)
                .map_err(|v| SchemaError::FieldValue(format!("failed to serialize: {v:?}")))?;
            match ft {
                Some(ft) => ft.extract(rt),
                None => FieldValue::try_from(rt),
            }
        }
        Err(err) => Err(match err.0 {
            SchemaError::Serialization(msg) => SchemaError::FieldValue(msg),
            other => other,
        }),
    }
}

struct DocSerializer<'a> {
    schema: &'a Schema,
}

impl<'a> DocSerializer<'a> {
    fn not_a_map(kind: &str) -> SerError {
        SerError(SchemaError::Validation(format!(
            "invalid document, expected CBOR map value, got {kind}"
        )))
    }
}

impl<'a> ser::Serializer for DocSerializer<'a> {
    type Ok = IndexedFieldValues;
    type Error = SerError;
    type SerializeSeq = ser::Impossible<IndexedFieldValues, SerError>;
    type SerializeTuple = ser::Impossible<IndexedFieldValues, SerError>;
    type SerializeTupleStruct = ser::Impossible<IndexedFieldValues, SerError>;
    type SerializeTupleVariant = ser::Impossible<IndexedFieldValues, SerError>;
    type SerializeMap = DocMapSerializer<'a>;
    type SerializeStruct = DocMapSerializer<'a>;
    type SerializeStructVariant = ser::Impossible<IndexedFieldValues, SerError>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, _: bool) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("bool"))
    }
    fn serialize_i8(self, _: i8) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_i16(self, _: i16) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_i32(self, _: i32) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_i64(self, _: i64) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_i128(self, _: i128) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_u8(self, _: u8) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_u16(self, _: u16) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_u32(self, _: u32) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_u64(self, _: u64) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_u128(self, _: u128) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("integer"))
    }
    fn serialize_f32(self, _: f32) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("float"))
    }
    fn serialize_f64(self, _: f64) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("float"))
    }
    fn serialize_char(self, _: char) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("text"))
    }
    fn serialize_str(self, _: &str) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("text"))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("bytes"))
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("null"))
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("null"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("null"))
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        Err(Self::not_a_map("text"))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        check_cbor2_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        check_cbor2_marker(name)?;
        let mut map = DocMapSerializer::new(self.schema);
        map.insert_named(variant, value)?;
        Ok(map.fields)
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Err(Self::not_a_map("array"))
    }
    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Self::Error> {
        Err(Self::not_a_map("array"))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        Err(Self::not_a_map("array"))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Err(Self::not_a_map("variant"))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Ok(DocMapSerializer::new(self.schema))
    }
    fn serialize_struct(
        self,
        name: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        check_cbor2_marker(name)?;
        Ok(DocMapSerializer::new(self.schema))
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        check_cbor2_marker(name)?;
        Err(Self::not_a_map("variant"))
    }
}

struct DocMapSerializer<'a> {
    schema: &'a Schema,
    fields: IndexedFieldValues,
    pending_field: Option<&'a FieldEntry>,
}

impl<'a> DocMapSerializer<'a> {
    fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            fields: IndexedFieldValues::new(),
            pending_field: None,
        }
    }

    fn insert_field<T: ?Sized + Serialize>(
        &mut self,
        field: &'a FieldEntry,
        value: &T,
    ) -> Result<(), SerError> {
        let fv = match value.serialize(TypedSerializer {
            ft: field.r#type(),
            depth: 0,
        }) {
            Ok(fv) => fv,
            Err(err) if err.is_cbor_fallback() => {
                let raw = Cbor::serialized(value).map_err(|e| {
                    SerError(SchemaError::Serialization(format!(
                        "failed to serialize document: {e:?}"
                    )))
                })?;
                field.extract(raw, false).map_err(SerError)?
            }
            Err(e) => return Err(SerError(wrap_field_err(field, e.0))),
        };
        fv.validate_complexity()
            .map_err(|e| SerError(wrap_key_err(field.name(), e)))?;
        if self.fields.insert(field.idx(), fv).is_some() {
            return Err(SerError(SchemaError::Validation(format!(
                "duplicate field {:?} in document",
                field.name()
            ))));
        }
        Ok(())
    }

    fn insert_named<T: ?Sized + Serialize>(
        &mut self,
        key: &str,
        value: &T,
    ) -> Result<(), SerError> {
        let field = self.schema.get_field_or_err(key)?;
        self.insert_field(field, value)
    }
}

impl<'a> ser::SerializeMap for DocMapSerializer<'a> {
    type Ok = IndexedFieldValues;
    type Error = SerError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        let field = key.serialize(DocKeyLookup {
            schema: self.schema,
        })?;
        self.pending_field = Some(field);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let field = self.pending_field.take().ok_or_else(|| {
            SerError(SchemaError::Serialization(
                "serialize_value called before serialize_key".into(),
            ))
        })?;
        self.insert_field(field, value)
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(self.fields)
    }
}

impl<'a> ser::SerializeStruct for DocMapSerializer<'a> {
    type Ok = IndexedFieldValues;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.insert_named(key, value)
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(self.fields)
    }
}

struct DocKeyLookup<'a> {
    schema: &'a Schema,
}

impl<'a> DocKeyLookup<'a> {
    fn bad_key(kind: &str) -> SerError {
        SerError(SchemaError::Validation(format!(
            "invalid document field key, expected CBOR text value, got {kind}"
        )))
    }
}

impl<'a> ser::Serializer for DocKeyLookup<'a> {
    type Ok = &'a FieldEntry;
    type Error = SerError;
    type SerializeSeq = ser::Impossible<Self::Ok, SerError>;
    type SerializeTuple = ser::Impossible<Self::Ok, SerError>;
    type SerializeTupleStruct = ser::Impossible<Self::Ok, SerError>;
    type SerializeTupleVariant = ser::Impossible<Self::Ok, SerError>;
    type SerializeMap = ser::Impossible<Self::Ok, SerError>;
    type SerializeStruct = ser::Impossible<Self::Ok, SerError>;
    type SerializeStructVariant = ser::Impossible<Self::Ok, SerError>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        self.schema.get_field_or_err(v).map_err(SerError)
    }
    fn serialize_char(self, v: char) -> Result<Self::Ok, Self::Error> {
        let mut buf = [0u8; 4];
        self.serialize_str(v.encode_utf8(&mut buf))
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        self.serialize_str(variant)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        check_cbor2_marker(name)?;
        value.serialize(self)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        value.serialize(self)
    }
    fn serialize_bool(self, _: bool) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("bool"))
    }
    fn serialize_i8(self, _: i8) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_i16(self, _: i16) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_i32(self, _: i32) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_i64(self, _: i64) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_i128(self, _: i128) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_u8(self, _: u8) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_u16(self, _: u16) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_u32(self, _: u32) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_u64(self, _: u64) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_u128(self, _: u128) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("integer"))
    }
    fn serialize_f32(self, _: f32) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("float"))
    }
    fn serialize_f64(self, _: f64) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("float"))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("bytes"))
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("null"))
    }
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("null"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("null"))
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<Self::Ok, Self::Error> {
        Err(Self::bad_key("map"))
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Err(Self::bad_key("array"))
    }
    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Self::Error> {
        Err(Self::bad_key("array"))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        Err(Self::bad_key("array"))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Err(Self::bad_key("map"))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Err(Self::bad_key("map"))
    }
    fn serialize_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        Err(Self::bad_key("map"))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Err(Self::bad_key("map"))
    }
}

struct TypedSerializer<'a> {
    ft: &'a FieldType,
    depth: usize,
}

impl<'a> TypedSerializer<'a> {
    fn unwrap_option(&self) -> (&'a FieldType, bool) {
        let mut ft = self.ft;
        let mut optional = false;
        while let FieldType::Option(inner) = ft {
            ft = inner;
            optional = true;
        }
        (ft, optional)
    }

    fn expected(ft: &FieldType, got: &str) -> SerError {
        let label = match ft {
            FieldType::Bool => "Bool",
            FieldType::I64 => "I64",
            FieldType::U64 => "U64",
            FieldType::F64 => "F64",
            FieldType::F32 => "F32",
            FieldType::Bytes => "Bytes",
            FieldType::Text => "Text",
            FieldType::Json => "Json",
            FieldType::Vector => "Vector",
            FieldType::Array(_) => "Array",
            FieldType::Map(_) => "Map",
            FieldType::Option(_) => "Option",
        };
        SerError(SchemaError::FieldValue(format!(
            "expected {label}, got {got}"
        )))
    }

    fn int_i128(self, v: i128) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::I64 => i64::try_from(v)
                .map(FieldValue::I64)
                .map_err(|_| SerError(SchemaError::FieldValue(format!("expected I64, got {v}")))),
            FieldType::U64 => u64::try_from(v)
                .map(FieldValue::U64)
                .map_err(|_| SerError(SchemaError::FieldValue(format!("expected U64, got {v}")))),
            FieldType::F64 => Ok(FieldValue::F64(v as f64)),
            FieldType::F32 => exact_f32_from_integer(v)
                .map(FieldValue::F32)
                .ok_or_else(|| {
                    SerError(SchemaError::FieldValue(format!(
                        "expected F32, got integer {v} that no f32 holds exactly"
                    )))
                }),
            FieldType::Json => {
                if let Ok(u) = u64::try_from(v) {
                    Ok(FieldValue::Json(Json::Number(u.into())))
                } else if let Ok(i) = i64::try_from(v) {
                    Ok(FieldValue::Json(Json::Number(i.into())))
                } else {
                    Err(SerError(SchemaError::FieldValue(
                        "integer outside JSON's supported 64-bit range".into(),
                    )))
                }
            }
            _ => Err(Self::expected(ft, "integer")),
        }
    }

    fn float_f64(self, v: f64) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::F64 if !v.is_nan() => Ok(FieldValue::F64(v)),
            FieldType::F32 if !v.is_nan() => {
                let f = v as f32;
                if f.is_infinite() && v.is_finite() {
                    return Err(SerError(SchemaError::FieldValue(format!(
                        "expected F32, got out-of-range F64 {v:?}"
                    ))));
                }
                Ok(FieldValue::F32(f))
            }
            FieldType::Json => Ok(FieldValue::Json(
                serde_json::Number::from_f64(v).map_or(Json::Null, Json::Number),
            )),
            _ => Err(Self::expected(ft, "float")),
        }
    }

    fn null_value(self) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        let (ft, optional) = self.unwrap_option();
        if optional {
            Ok(FieldValue::Null)
        } else if matches!(ft, FieldType::Json) {
            Ok(FieldValue::Json(Json::Null))
        } else {
            Err(Self::expected(ft, "null"))
        }
    }
}

enum TypedSeq<'a> {
    Bytes(Vec<u8>),
    Vector(Vec<bf16>),
    Json {
        items: Vec<Json>,
        depth: usize,
    },
    Array {
        types: &'a [FieldType],
        items: Vec<FieldValue>,
        depth: usize,
    },
}

impl<'a> TypedSeq<'a> {
    fn new(ft: &'a FieldType, depth: usize, len: Option<usize>) -> Result<Self, SerError> {
        check_depth(depth)?;
        let cap = len.unwrap_or(0);
        match ft {
            FieldType::Bytes => Ok(Self::Bytes(Vec::with_capacity(cap))),
            FieldType::Vector => Ok(Self::Vector(Vec::with_capacity(cap))),
            FieldType::Json => Ok(Self::Json {
                items: Vec::with_capacity(cap),
                depth: depth + 1,
            }),
            FieldType::Array(types) => Ok(Self::Array {
                types,
                items: Vec::with_capacity(cap),
                depth: depth + 1,
            }),
            _ => Err(TypedSerializer::expected(ft, "array")),
        }
    }

    fn push<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        match self {
            Self::Bytes(bytes) => {
                bytes.push(value.serialize(U8Serializer)?);
                Ok(())
            }
            Self::Vector(vec) => {
                vec.push(bf16::from_bits(value.serialize(U16Serializer)?));
                Ok(())
            }
            Self::Json { items, depth } => {
                items.push(value.serialize(JsonSerializer { depth: *depth })?);
                Ok(())
            }
            Self::Array {
                types,
                items,
                depth,
            } => {
                let fv = match types.len() {
                    0 => value.serialize(UntypedSerializer { depth: *depth })?,
                    1 => value.serialize(TypedSerializer {
                        ft: &types[0],
                        depth: *depth,
                    })?,
                    expected => {
                        let idx = items.len();
                        if idx >= expected {
                            return Err(SerError(SchemaError::FieldValue(format!(
                                "invalid array length, expected {expected}, got > {expected}"
                            ))));
                        }
                        value.serialize(TypedSerializer {
                            ft: &types[idx],
                            depth: *depth,
                        })?
                    }
                };
                items.push(fv);
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<FieldValue, SerError> {
        match self {
            Self::Bytes(bytes) => Ok(FieldValue::Bytes(bytes)),
            Self::Vector(vec) => Ok(FieldValue::Vector(vec)),
            Self::Json { items, .. } => Ok(FieldValue::Json(Json::Array(items))),
            Self::Array { types, items, .. } => {
                if types.len() > 1 && items.len() != types.len() {
                    return Err(SerError(SchemaError::FieldValue(format!(
                        "invalid array length, expected {}, got {}",
                        types.len(),
                        items.len()
                    ))));
                }
                Ok(FieldValue::Array(items))
            }
        }
    }
}

impl ser::SerializeSeq for TypedSeq<'_> {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.push(value)
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.finish()
    }
}

impl ser::SerializeTuple for TypedSeq<'_> {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.push(value)
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.finish()
    }
}

impl ser::SerializeTupleStruct for TypedSeq<'_> {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.push(value)
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.finish()
    }
}

enum TypedMap<'a> {
    Json {
        map: serde_json::Map<String, Json>,
        pending_key: Option<String>,
        depth: usize,
    },
    Map {
        types: &'a BTreeMap<FieldKey, FieldType>,
        wildcard: Option<(&'a FieldKey, &'a FieldType)>,
        values: BTreeMap<FieldKey, FieldValue>,
        pending_key: Option<FieldKey>,
        depth: usize,
    },
}

impl<'a> TypedMap<'a> {
    fn new(ft: &'a FieldType, depth: usize, len: Option<usize>) -> Result<Self, SerError> {
        check_depth(depth)?;
        match ft {
            FieldType::Json => Ok(Self::Json {
                map: serde_json::Map::with_capacity(len.unwrap_or(0)),
                pending_key: None,
                depth: depth + 1,
            }),
            FieldType::Map(types) => Ok(Self::Map {
                types,
                wildcard: as_wildcard_map(types),
                values: BTreeMap::new(),
                pending_key: None,
                depth: depth + 1,
            }),
            _ => Err(TypedSerializer::expected(ft, "map")),
        }
    }

    fn insert_map_entry<T: ?Sized + Serialize>(
        types: &'a BTreeMap<FieldKey, FieldType>,
        wildcard: Option<(&'a FieldKey, &'a FieldType)>,
        values: &mut BTreeMap<FieldKey, FieldValue>,
        depth: usize,
        key: FieldKey,
        value: &T,
    ) -> Result<(), SerError> {
        let fv = if types.is_empty() {
            value.serialize(UntypedSerializer { depth })?
        } else if let Some((sentinel, ft)) = wildcard {
            if key.field_type() != sentinel.field_type() {
                return Err(SerError(SchemaError::FieldValue(format!(
                    "invalid map key {}, expected a {:?} key",
                    Brief(&key),
                    sentinel.field_type()
                ))));
            }
            value.serialize(TypedSerializer { ft, depth })?
        } else if let Some(ft) = types.get(&key) {
            value.serialize(TypedSerializer { ft, depth })?
        } else {
            return Err(SerError(SchemaError::FieldValue(format!(
                "invalid map key {}",
                Brief(&key)
            ))));
        };
        match values.entry(key) {
            Entry::Vacant(e) => {
                e.insert(fv);
                Ok(())
            }
            Entry::Occupied(e) => Err(SerError(SchemaError::FieldValue(format!(
                "duplicate map key {}",
                Brief(e.key())
            )))),
        }
    }

    fn insert_named<T: ?Sized + Serialize>(
        &mut self,
        key: &str,
        value: &T,
    ) -> Result<(), SerError> {
        match self {
            Self::Json { map, depth, .. } => {
                let v = value.serialize(JsonSerializer { depth: *depth })?;
                match map.entry(key.to_string()) {
                    serde_json::map::Entry::Vacant(e) => {
                        e.insert(v);
                        Ok(())
                    }
                    serde_json::map::Entry::Occupied(_) => Err(SerError(SchemaError::FieldValue(
                        "duplicate JSON map key".into(),
                    ))),
                }
            }
            Self::Map {
                types,
                wildcard,
                values,
                depth,
                ..
            } => Self::insert_map_entry(
                types,
                *wildcard,
                values,
                *depth,
                FieldKey::Text(key.to_string()),
                value,
            ),
        }
    }

    fn finish(self) -> Result<FieldValue, SerError> {
        match self {
            Self::Json { map, .. } => Ok(FieldValue::Json(Json::Object(map))),
            Self::Map {
                types,
                wildcard,
                values,
                ..
            } => {
                if !types.is_empty() && wildcard.is_none() {
                    for (k, ft) in types {
                        if !values.contains_key(k) && !ft.allows_null() {
                            return Err(SerError(SchemaError::FieldValue(format!(
                                "required map key {k:?} is missing"
                            ))));
                        }
                    }
                }
                Ok(FieldValue::Map(values))
            }
        }
    }
}

impl ser::SerializeMap for TypedMap<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        match self {
            Self::Json { pending_key, .. } => {
                *pending_key = Some(key.serialize(JsonKeySerializer)?);
                Ok(())
            }
            Self::Map { pending_key, .. } => {
                *pending_key = Some(key.serialize(FieldKeySerializer)?);
                Ok(())
            }
        }
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        match self {
            Self::Json {
                map,
                pending_key,
                depth,
            } => {
                let key = pending_key.take().ok_or_else(|| {
                    SerError(SchemaError::Serialization(
                        "serialize_value called before serialize_key".into(),
                    ))
                })?;
                let v = value.serialize(JsonSerializer { depth: *depth })?;
                match map.entry(key) {
                    serde_json::map::Entry::Vacant(e) => {
                        e.insert(v);
                        Ok(())
                    }
                    serde_json::map::Entry::Occupied(_) => Err(SerError(SchemaError::FieldValue(
                        "duplicate JSON map key".into(),
                    ))),
                }
            }
            Self::Map {
                types,
                wildcard,
                values,
                pending_key,
                depth,
            } => {
                let key = pending_key.take().ok_or_else(|| {
                    SerError(SchemaError::Serialization(
                        "serialize_value called before serialize_key".into(),
                    ))
                })?;
                Self::insert_map_entry(types, *wildcard, values, *depth, key, value)
            }
        }
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.finish()
    }
}

impl ser::SerializeStruct for TypedMap<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.insert_named(key, value)
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.finish()
    }
}

struct TypedTupleVariant<'a> {
    map: TypedMap<'a>,
    variant: &'static str,
    inner: VariantSeq<'a>,
}

enum VariantSeq<'a> {
    Typed(TypedSeq<'a>),
    Untyped {
        items: Vec<FieldValue>,
        depth: usize,
    },
    Json {
        items: Vec<Json>,
        depth: usize,
    },
}

impl ser::SerializeTupleVariant for TypedTupleVariant<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        match &mut self.inner {
            VariantSeq::Typed(seq) => seq.push(value),
            VariantSeq::Untyped { items, depth } => {
                items.push(value.serialize(UntypedSerializer { depth: *depth })?);
                Ok(())
            }
            VariantSeq::Json { items, depth } => {
                items.push(value.serialize(JsonSerializer { depth: *depth })?);
                Ok(())
            }
        }
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        match (&mut self.map, self.inner) {
            (TypedMap::Json { map, .. }, VariantSeq::Json { items, .. }) => {
                map.insert(self.variant.to_string(), Json::Array(items));
            }
            (TypedMap::Map { values, .. }, VariantSeq::Typed(seq)) => {
                values.insert(FieldKey::Text(self.variant.to_string()), seq.finish()?);
            }
            (TypedMap::Map { values, .. }, VariantSeq::Untyped { items, .. }) => {
                values.insert(
                    FieldKey::Text(self.variant.to_string()),
                    FieldValue::Array(items),
                );
            }
            _ => unreachable!(),
        }
        self.map.finish()
    }
}

struct TypedStructVariant<'a> {
    map: TypedMap<'a>,
    variant: &'static str,
    inner: VariantMap<'a>,
}

enum VariantMap<'a> {
    Typed(Box<TypedMap<'a>>),
    Untyped {
        values: BTreeMap<FieldKey, FieldValue>,
        depth: usize,
    },
    Json {
        map: serde_json::Map<String, Json>,
        depth: usize,
    },
}

impl ser::SerializeStructVariant for TypedStructVariant<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        match &mut self.inner {
            VariantMap::Typed(inner) => inner.insert_named(key, value),
            VariantMap::Untyped { values, depth } => {
                let fv = value.serialize(UntypedSerializer { depth: *depth })?;
                match values.entry(FieldKey::Text(key.to_string())) {
                    Entry::Vacant(e) => {
                        e.insert(fv);
                        Ok(())
                    }
                    Entry::Occupied(e) => Err(SerError(SchemaError::FieldValue(format!(
                        "duplicate map key {}",
                        Brief(e.key())
                    )))),
                }
            }
            VariantMap::Json { map, depth } => {
                let v = value.serialize(JsonSerializer { depth: *depth })?;
                match map.entry(key.to_string()) {
                    serde_json::map::Entry::Vacant(e) => {
                        e.insert(v);
                        Ok(())
                    }
                    serde_json::map::Entry::Occupied(_) => Err(SerError(SchemaError::FieldValue(
                        "duplicate JSON map key".into(),
                    ))),
                }
            }
        }
    }

    fn end(mut self) -> Result<Self::Ok, Self::Error> {
        match (&mut self.map, self.inner) {
            (TypedMap::Json { map, .. }, VariantMap::Json { map: inner, .. }) => {
                map.insert(self.variant.to_string(), Json::Object(inner));
            }
            (TypedMap::Map { values, .. }, VariantMap::Typed(inner)) => {
                values.insert(FieldKey::Text(self.variant.to_string()), inner.finish()?);
            }
            (TypedMap::Map { values, .. }, VariantMap::Untyped { values: inner, .. }) => {
                values.insert(
                    FieldKey::Text(self.variant.to_string()),
                    FieldValue::Map(inner),
                );
            }
            _ => unreachable!(),
        }
        self.map.finish()
    }
}

fn resolve_variant_field_type<'a>(
    types: &'a BTreeMap<FieldKey, FieldType>,
    variant: &str,
) -> Result<Option<&'a FieldType>, SerError> {
    if types.is_empty() {
        return Ok(None);
    }
    let key = FieldKey::Text(variant.to_string());
    if let Some((sentinel, ft)) = as_wildcard_map(types) {
        if sentinel.field_type() != FieldType::Text {
            return Err(SerError(SchemaError::FieldValue(format!(
                "invalid map key {}, expected a {:?} key",
                Brief(&key),
                sentinel.field_type()
            ))));
        }
        return Ok(Some(ft));
    }
    types.get(&key).map(Some).ok_or_else(|| {
        SerError(SchemaError::FieldValue(format!(
            "invalid map key {}",
            Brief(&key)
        )))
    })
}

impl<'a> ser::Serializer for TypedSerializer<'a> {
    type Ok = FieldValue;
    type Error = SerError;
    type SerializeSeq = TypedSeq<'a>;
    type SerializeTuple = TypedSeq<'a>;
    type SerializeTupleStruct = TypedSeq<'a>;
    type SerializeTupleVariant = TypedTupleVariant<'a>;
    type SerializeMap = TypedMap<'a>;
    type SerializeStruct = TypedMap<'a>;
    type SerializeStructVariant = TypedStructVariant<'a>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, v: bool) -> Result<Self::Ok, Self::Error> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::Bool => Ok(FieldValue::Bool(v)),
            FieldType::Json => Ok(FieldValue::Json(Json::Bool(v))),
            _ => Err(Self::expected(ft, "bool")),
        }
    }
    fn serialize_i8(self, v: i8) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_i16(self, v: i16) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_i32(self, v: i32) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_i64(self, v: i64) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_i128(self, v: i128) -> Result<Self::Ok, Self::Error> {
        // CBOR supports -2^64..=2^64-1 only.
        if v < -(1i128 << 64) || v > i128::from(u64::MAX) {
            return Err(SerError(SchemaError::Serialization(format!(
                "failed to serialize document: integer {v} outside CBOR range"
            ))));
        }
        self.int_i128(v)
    }
    fn serialize_u8(self, v: u8) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_u16(self, v: u16) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_u32(self, v: u32) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_u64(self, v: u64) -> Result<Self::Ok, Self::Error> {
        self.int_i128(v.into())
    }
    fn serialize_u128(self, v: u128) -> Result<Self::Ok, Self::Error> {
        if let Ok(u) = u64::try_from(v) {
            self.int_i128(u.into())
        } else {
            Err(SerError(SchemaError::Serialization(format!(
                "failed to serialize document: integer {v} outside CBOR range"
            ))))
        }
    }
    fn serialize_f32(self, v: f32) -> Result<Self::Ok, Self::Error> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::F32 if !v.is_nan() => Ok(FieldValue::F32(v)),
            FieldType::F64 if !v.is_nan() => Ok(FieldValue::F64(f64::from(v))),
            FieldType::Json => Ok(FieldValue::Json(
                serde_json::Number::from_f64(f64::from(v)).map_or(Json::Null, Json::Number),
            )),
            _ => Err(Self::expected(ft, "float")),
        }
    }
    fn serialize_f64(self, v: f64) -> Result<Self::Ok, Self::Error> {
        self.float_f64(v)
    }
    fn serialize_char(self, v: char) -> Result<Self::Ok, Self::Error> {
        let mut buf = [0u8; 4];
        self.serialize_str(v.encode_utf8(&mut buf))
    }
    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::Text => Ok(FieldValue::Text(v.to_string())),
            FieldType::Json => Ok(FieldValue::Json(Json::String(v.to_string()))),
            _ => Err(Self::expected(ft, "text")),
        }
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        check_depth(self.depth)?;
        let (ft, _) = self.unwrap_option();
        match ft {
            FieldType::Bytes => Ok(FieldValue::Bytes(v.to_vec())),
            FieldType::Json => Err(SerError(SchemaError::FieldValue(
                "JSON does not support byte strings".into(),
            ))),
            _ => Err(Self::expected(ft, "bytes")),
        }
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        self.null_value()
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        self.null_value()
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, Self::Error> {
        self.null_value()
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        self.serialize_str(variant)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        check_cbor2_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        check_cbor2_marker(name)?;
        let (ft, _) = self.unwrap_option();
        let mut map = TypedMap::new(ft, self.depth, Some(1))?;
        map.insert_named(variant, value)?;
        map.finish()
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        let (ft, _) = self.unwrap_option();
        TypedSeq::new(ft, self.depth, len)
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        let (ft, _) = self.unwrap_option();
        TypedSeq::new(ft, self.depth, Some(len))
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        check_cbor2_marker(name)?;
        let (ft, _) = self.unwrap_option();
        TypedSeq::new(ft, self.depth, Some(len))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        check_cbor2_marker(name)?;
        let (ft, _) = self.unwrap_option();
        let map = TypedMap::new(ft, self.depth, Some(1))?;
        let inner = match ft {
            FieldType::Json => {
                check_depth(self.depth + 1)?;
                VariantSeq::Json {
                    items: Vec::with_capacity(len),
                    depth: self.depth + 2,
                }
            }
            FieldType::Map(types) => match resolve_variant_field_type(types, variant)? {
                Some(inner_ft) => {
                    let (mut unwrapped, _) = (inner_ft, false);
                    while let FieldType::Option(next) = unwrapped {
                        unwrapped = next;
                    }
                    VariantSeq::Typed(TypedSeq::new(unwrapped, self.depth + 1, Some(len))?)
                }
                None => {
                    check_depth(self.depth + 1)?;
                    VariantSeq::Untyped {
                        items: Vec::with_capacity(len),
                        depth: self.depth + 2,
                    }
                }
            },
            _ => unreachable!(),
        };
        Ok(TypedTupleVariant {
            map,
            variant,
            inner,
        })
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        let (ft, _) = self.unwrap_option();
        TypedMap::new(ft, self.depth, len)
    }
    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        check_cbor2_marker(name)?;
        let (ft, _) = self.unwrap_option();
        TypedMap::new(ft, self.depth, Some(len))
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        check_cbor2_marker(name)?;
        let (ft, _) = self.unwrap_option();
        let map = TypedMap::new(ft, self.depth, Some(1))?;
        let inner = match ft {
            FieldType::Json => {
                check_depth(self.depth + 1)?;
                VariantMap::Json {
                    map: serde_json::Map::with_capacity(len),
                    depth: self.depth + 2,
                }
            }
            FieldType::Map(types) => match resolve_variant_field_type(types, variant)? {
                Some(inner_ft) => {
                    let mut unwrapped = inner_ft;
                    while let FieldType::Option(next) = unwrapped {
                        unwrapped = next;
                    }
                    VariantMap::Typed(Box::new(TypedMap::new(
                        unwrapped,
                        self.depth + 1,
                        Some(len),
                    )?))
                }
                None => {
                    check_depth(self.depth + 1)?;
                    VariantMap::Untyped {
                        values: BTreeMap::new(),
                        depth: self.depth + 2,
                    }
                }
            },
            _ => unreachable!(),
        };
        Ok(TypedStructVariant {
            map,
            variant,
            inner,
        })
    }
}

// --- Scalar helpers for direct Vec<u8> and Vec<bf16> serialization ---

macro_rules! impl_small_uint_serializer {
    ($name:ident, $out:ty, $err_fmt:expr) => {
        struct $name;
        impl $name {
            fn from_i128(v: i128) -> Result<$out, SerError> {
                <$out>::try_from(v)
                    .map_err(|_| SerError(SchemaError::FieldValue(format!($err_fmt, v))))
            }
            fn bad(kind: &str) -> SerError {
                SerError(SchemaError::FieldValue(format!($err_fmt, kind)))
            }
        }
        impl ser::Serializer for $name {
            type Ok = $out;
            type Error = SerError;
            type SerializeSeq = ser::Impossible<$out, SerError>;
            type SerializeTuple = ser::Impossible<$out, SerError>;
            type SerializeTupleStruct = ser::Impossible<$out, SerError>;
            type SerializeTupleVariant = ser::Impossible<$out, SerError>;
            type SerializeMap = ser::Impossible<$out, SerError>;
            type SerializeStruct = ser::Impossible<$out, SerError>;
            type SerializeStructVariant = ser::Impossible<$out, SerError>;

            fn is_human_readable(&self) -> bool {
                false
            }
            fn serialize_i8(self, v: i8) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_i16(self, v: i16) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_i32(self, v: i32) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_i64(self, v: i64) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_i128(self, v: i128) -> Result<$out, SerError> {
                Self::from_i128(v)
            }
            fn serialize_u8(self, v: u8) -> Result<$out, SerError> {
                Ok(v as $out)
            }
            fn serialize_u16(self, v: u16) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_u32(self, v: u32) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_u64(self, v: u64) -> Result<$out, SerError> {
                Self::from_i128(v.into())
            }
            fn serialize_u128(self, v: u128) -> Result<$out, SerError> {
                <$out>::try_from(v)
                    .map_err(|_| SerError(SchemaError::FieldValue(format!($err_fmt, v))))
            }
            fn serialize_newtype_struct<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                v: &T,
            ) -> Result<$out, SerError> {
                v.serialize(self)
            }
            fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Result<$out, SerError> {
                v.serialize(self)
            }
            fn serialize_bool(self, _: bool) -> Result<$out, SerError> {
                Err(Self::bad("bool"))
            }
            fn serialize_f32(self, _: f32) -> Result<$out, SerError> {
                Err(Self::bad("float"))
            }
            fn serialize_f64(self, _: f64) -> Result<$out, SerError> {
                Err(Self::bad("float"))
            }
            fn serialize_char(self, _: char) -> Result<$out, SerError> {
                Err(Self::bad("text"))
            }
            fn serialize_str(self, _: &str) -> Result<$out, SerError> {
                Err(Self::bad("text"))
            }
            fn serialize_bytes(self, _: &[u8]) -> Result<$out, SerError> {
                Err(Self::bad("bytes"))
            }
            fn serialize_none(self) -> Result<$out, SerError> {
                Err(Self::bad("null"))
            }
            fn serialize_unit(self) -> Result<$out, SerError> {
                Err(Self::bad("null"))
            }
            fn serialize_unit_struct(self, _: &'static str) -> Result<$out, SerError> {
                Err(Self::bad("null"))
            }
            fn serialize_unit_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
            ) -> Result<$out, SerError> {
                Err(Self::bad("text"))
            }
            fn serialize_newtype_variant<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: &T,
            ) -> Result<$out, SerError> {
                Err(Self::bad("map"))
            }
            fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, SerError> {
                Err(Self::bad("array"))
            }
            fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, SerError> {
                Err(Self::bad("array"))
            }
            fn serialize_tuple_struct(
                self,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeTupleStruct, SerError> {
                Err(Self::bad("array"))
            }
            fn serialize_tuple_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeTupleVariant, SerError> {
                Err(Self::bad("map"))
            }
            fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, SerError> {
                Err(Self::bad("map"))
            }
            fn serialize_struct(
                self,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeStruct, SerError> {
                Err(Self::bad("map"))
            }
            fn serialize_struct_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeStructVariant, SerError> {
                Err(Self::bad("map"))
            }
        }
    };
}

impl_small_uint_serializer!(
    U8Serializer,
    u8,
    "expected Bytes, got array element {} outside u8 range"
);
impl_small_uint_serializer!(U16Serializer, u16, "expected u16, got {}");

// --- FieldKey serializer ---

struct FieldKeySerializer;

impl FieldKeySerializer {
    fn bad(kind: &str) -> SerError {
        SerError(SchemaError::FieldValue(format!(
            "invalid map key: expected Text, I64, Bytes or an array of 0..=255 as map key, got {kind}"
        )))
    }
    fn int(v: i128) -> Result<FieldKey, SerError> {
        i64::try_from(v).map(FieldKey::I64).map_err(|_| {
            SerError(SchemaError::FieldValue(format!(
                "invalid map key: expected I64 map key, got {v}"
            )))
        })
    }
}

struct BytesKeySeq(Vec<u8>);

impl ser::SerializeSeq for BytesKeySeq {
    type Ok = FieldKey;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.push(value.serialize(U8Serializer)?);
        Ok(())
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(FieldKey::Bytes(self.0))
    }
}

impl ser::SerializeTuple for BytesKeySeq {
    type Ok = FieldKey;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.push(value.serialize(U8Serializer)?);
        Ok(())
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(FieldKey::Bytes(self.0))
    }
}

impl ser::SerializeTupleStruct for BytesKeySeq {
    type Ok = FieldKey;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.push(value.serialize(U8Serializer)?);
        Ok(())
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(FieldKey::Bytes(self.0))
    }
}

impl ser::Serializer for FieldKeySerializer {
    type Ok = FieldKey;
    type Error = SerError;
    type SerializeSeq = BytesKeySeq;
    type SerializeTuple = BytesKeySeq;
    type SerializeTupleStruct = BytesKeySeq;
    type SerializeTupleVariant = ser::Impossible<FieldKey, SerError>;
    type SerializeMap = ser::Impossible<FieldKey, SerError>;
    type SerializeStruct = ser::Impossible<FieldKey, SerError>;
    type SerializeStructVariant = ser::Impossible<FieldKey, SerError>;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_str(self, v: &str) -> Result<FieldKey, SerError> {
        Ok(FieldKey::Text(v.to_string()))
    }
    fn serialize_char(self, v: char) -> Result<FieldKey, SerError> {
        Ok(FieldKey::Text(v.to_string()))
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<FieldKey, SerError> {
        Ok(FieldKey::Bytes(v.to_vec()))
    }
    fn serialize_i8(self, v: i8) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_i16(self, v: i16) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_i32(self, v: i32) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_i64(self, v: i64) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v))
    }
    fn serialize_i128(self, v: i128) -> Result<FieldKey, SerError> {
        Self::int(v)
    }
    fn serialize_u8(self, v: u8) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_u16(self, v: u16) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_u32(self, v: u32) -> Result<FieldKey, SerError> {
        Ok(FieldKey::I64(v.into()))
    }
    fn serialize_u64(self, v: u64) -> Result<FieldKey, SerError> {
        Self::int(v.into())
    }
    fn serialize_u128(self, v: u128) -> Result<FieldKey, SerError> {
        i64::try_from(v).map(FieldKey::I64).map_err(|_| {
            SerError(SchemaError::FieldValue(format!(
                "invalid map key: expected I64 map key, got {v}"
            )))
        })
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<FieldKey, SerError> {
        Ok(FieldKey::Text(variant.to_string()))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<FieldKey, SerError> {
        value.serialize(self)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<FieldKey, SerError> {
        value.serialize(self)
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, SerError> {
        Ok(BytesKeySeq(Vec::with_capacity(len.unwrap_or(0))))
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, SerError> {
        Ok(BytesKeySeq(Vec::with_capacity(len)))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, SerError> {
        Ok(BytesKeySeq(Vec::with_capacity(len)))
    }
    fn serialize_bool(self, _: bool) -> Result<FieldKey, SerError> {
        Err(Self::bad("bool"))
    }
    fn serialize_f32(self, _: f32) -> Result<FieldKey, SerError> {
        Err(Self::bad("float"))
    }
    fn serialize_f64(self, _: f64) -> Result<FieldKey, SerError> {
        Err(Self::bad("float"))
    }
    fn serialize_none(self) -> Result<FieldKey, SerError> {
        Err(Self::bad("null"))
    }
    fn serialize_unit(self) -> Result<FieldKey, SerError> {
        Err(Self::bad("null"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<FieldKey, SerError> {
        Err(Self::bad("null"))
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<FieldKey, SerError> {
        Err(Self::bad("map"))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, SerError> {
        Err(Self::bad("map"))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, SerError> {
        Err(Self::bad("map"))
    }
    fn serialize_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, SerError> {
        Err(Self::bad("map"))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, SerError> {
        Err(Self::bad("map"))
    }
}

// --- Json serializer (strict: text keys, no duplicate keys, depth limit) ---

struct JsonKeySerializer;

impl JsonKeySerializer {
    fn bad() -> SerError {
        SerError(SchemaError::FieldValue(
            "JSON requires text map keys".into(),
        ))
    }
}

impl ser::Serializer for JsonKeySerializer {
    type Ok = String;
    type Error = SerError;
    type SerializeSeq = ser::Impossible<String, SerError>;
    type SerializeTuple = ser::Impossible<String, SerError>;
    type SerializeTupleStruct = ser::Impossible<String, SerError>;
    type SerializeTupleVariant = ser::Impossible<String, SerError>;
    type SerializeMap = ser::Impossible<String, SerError>;
    type SerializeStruct = ser::Impossible<String, SerError>;
    type SerializeStructVariant = ser::Impossible<String, SerError>;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_str(self, v: &str) -> Result<String, SerError> {
        Ok(v.to_string())
    }
    fn serialize_char(self, v: char) -> Result<String, SerError> {
        Ok(v.to_string())
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<String, SerError> {
        Ok(variant.to_string())
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<String, SerError> {
        value.serialize(self)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<String, SerError> {
        value.serialize(self)
    }
    fn serialize_bool(self, _: bool) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_i8(self, _: i8) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_i16(self, _: i16) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_i32(self, _: i32) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_i64(self, _: i64) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_i128(self, _: i128) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_u8(self, _: u8) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_u16(self, _: u16) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_u32(self, _: u32) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_u64(self, _: u64) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_u128(self, _: u128) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_f32(self, _: f32) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_f64(self, _: f64) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_none(self) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_unit(self) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<String, SerError> {
        Err(Self::bad())
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, SerError> {
        Err(Self::bad())
    }
    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, SerError> {
        Err(Self::bad())
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, SerError> {
        Err(Self::bad())
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, SerError> {
        Err(Self::bad())
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, SerError> {
        Err(Self::bad())
    }
    fn serialize_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, SerError> {
        Err(Self::bad())
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, SerError> {
        Err(Self::bad())
    }
}

struct JsonSerializer {
    depth: usize,
}

struct JsonSeq {
    items: Vec<Json>,
    depth: usize,
    variant: Option<&'static str>,
}

impl ser::SerializeSeq for JsonSeq {
    type Ok = Json;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        self.items
            .push(value.serialize(JsonSerializer { depth: self.depth })?);
        Ok(())
    }
    fn end(self) -> Result<Json, SerError> {
        Ok(Json::Array(self.items))
    }
}
impl ser::SerializeTuple for JsonSeq {
    type Ok = Json;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Json, SerError> {
        ser::SerializeSeq::end(self)
    }
}
impl ser::SerializeTupleStruct for JsonSeq {
    type Ok = Json;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Json, SerError> {
        ser::SerializeSeq::end(self)
    }
}
impl ser::SerializeTupleVariant for JsonSeq {
    type Ok = Json;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Json, SerError> {
        let mut obj = serde_json::Map::with_capacity(1);
        obj.insert(
            self.variant.expect("variant").to_string(),
            Json::Array(self.items),
        );
        Ok(Json::Object(obj))
    }
}

struct JsonMap {
    map: serde_json::Map<String, Json>,
    pending_key: Option<String>,
    depth: usize,
    variant: Option<&'static str>,
}

impl JsonMap {
    fn insert(&mut self, key: String, value: Json) -> Result<(), SerError> {
        match self.map.entry(key) {
            serde_json::map::Entry::Vacant(e) => {
                e.insert(value);
                Ok(())
            }
            serde_json::map::Entry::Occupied(_) => Err(SerError(SchemaError::FieldValue(
                "duplicate JSON map key".into(),
            ))),
        }
    }
}

impl ser::SerializeMap for JsonMap {
    type Ok = Json;
    type Error = SerError;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), SerError> {
        self.pending_key = Some(key.serialize(JsonKeySerializer)?);
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        let key = self.pending_key.take().ok_or_else(|| {
            SerError(SchemaError::Serialization(
                "serialize_value called before serialize_key".into(),
            ))
        })?;
        let v = value.serialize(JsonSerializer { depth: self.depth })?;
        self.insert(key, v)
    }
    fn end(self) -> Result<Json, SerError> {
        Ok(Json::Object(self.map))
    }
}
impl ser::SerializeStruct for JsonMap {
    type Ok = Json;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerError> {
        let v = value.serialize(JsonSerializer { depth: self.depth })?;
        self.insert(key.to_string(), v)
    }
    fn end(self) -> Result<Json, SerError> {
        Ok(Json::Object(self.map))
    }
}
impl ser::SerializeStructVariant for JsonMap {
    type Ok = Json;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerError> {
        ser::SerializeStruct::serialize_field(self, key, value)
    }
    fn end(self) -> Result<Json, SerError> {
        let mut obj = serde_json::Map::with_capacity(1);
        obj.insert(
            self.variant.expect("variant").to_string(),
            Json::Object(self.map),
        );
        Ok(Json::Object(obj))
    }
}

impl ser::Serializer for JsonSerializer {
    type Ok = Json;
    type Error = SerError;
    type SerializeSeq = JsonSeq;
    type SerializeTuple = JsonSeq;
    type SerializeTupleStruct = JsonSeq;
    type SerializeTupleVariant = JsonSeq;
    type SerializeMap = JsonMap;
    type SerializeStruct = JsonMap;
    type SerializeStructVariant = JsonMap;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_bool(self, v: bool) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Bool(v))
    }
    fn serialize_i8(self, v: i8) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_i16(self, v: i16) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_i32(self, v: i32) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_i64(self, v: i64) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_i128(self, v: i128) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        if let Ok(u) = u64::try_from(v) {
            Ok(Json::Number(u.into()))
        } else if let Ok(i) = i64::try_from(v) {
            Ok(Json::Number(i.into()))
        } else {
            Err(SerError(SchemaError::FieldValue(
                "integer outside JSON's supported 64-bit range".into(),
            )))
        }
    }
    fn serialize_u8(self, v: u8) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_u16(self, v: u16) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_u32(self, v: u32) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_u64(self, v: u64) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Number(v.into()))
    }
    fn serialize_u128(self, v: u128) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        if let Ok(u) = u64::try_from(v) {
            Ok(Json::Number(u.into()))
        } else {
            Err(SerError(SchemaError::FieldValue(
                "integer outside JSON's supported 64-bit range".into(),
            )))
        }
    }
    fn serialize_f32(self, v: f32) -> Result<Json, SerError> {
        self.serialize_f64(f64::from(v))
    }
    fn serialize_f64(self, v: f64) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(serde_json::Number::from_f64(v).map_or(Json::Null, Json::Number))
    }
    fn serialize_char(self, v: char) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::String(v.to_string()))
    }
    fn serialize_str(self, v: &str) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::String(v.to_string()))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Err(SerError(SchemaError::FieldValue(
            "JSON does not support byte strings".into(),
        )))
    }
    fn serialize_none(self) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Null)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Json, SerError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Null)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::Null)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Json, SerError> {
        check_depth(self.depth)?;
        Ok(Json::String(variant.to_string()))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Json, SerError> {
        check_cbor2_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Json, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        let mut map = serde_json::Map::with_capacity(1);
        map.insert(
            variant.to_string(),
            value.serialize(JsonSerializer {
                depth: self.depth + 1,
            })?,
        );
        Ok(Json::Object(map))
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<JsonSeq, SerError> {
        check_depth(self.depth)?;
        Ok(JsonSeq {
            items: Vec::with_capacity(len.unwrap_or(0)),
            depth: self.depth + 1,
            variant: None,
        })
    }
    fn serialize_tuple(self, len: usize) -> Result<JsonSeq, SerError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<JsonSeq, SerError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<JsonSeq, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        check_depth(self.depth + 1)?;
        Ok(JsonSeq {
            items: Vec::with_capacity(len),
            depth: self.depth + 2,
            variant: Some(variant),
        })
    }
    fn serialize_map(self, len: Option<usize>) -> Result<JsonMap, SerError> {
        check_depth(self.depth)?;
        Ok(JsonMap {
            map: serde_json::Map::with_capacity(len.unwrap_or(0)),
            pending_key: None,
            depth: self.depth + 1,
            variant: None,
        })
    }
    fn serialize_struct(self, name: &'static str, len: usize) -> Result<JsonMap, SerError> {
        check_cbor2_marker(name)?;
        self.serialize_map(Some(len))
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<JsonMap, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        check_depth(self.depth + 1)?;
        Ok(JsonMap {
            map: serde_json::Map::with_capacity(len),
            pending_key: None,
            depth: self.depth + 2,
            variant: Some(variant),
        })
    }
}

// --- Untyped FieldValue serializer (matches FieldValue::try_from(Cbor)) ---

struct UntypedSerializer {
    depth: usize,
}

struct UntypedSeq {
    items: Vec<FieldValue>,
    depth: usize,
    variant: Option<&'static str>,
}

impl ser::SerializeSeq for UntypedSeq {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        self.items
            .push(value.serialize(UntypedSerializer { depth: self.depth })?);
        Ok(())
    }
    fn end(self) -> Result<FieldValue, SerError> {
        Ok(FieldValue::Array(self.items))
    }
}
impl ser::SerializeTuple for UntypedSeq {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        ser::SerializeSeq::end(self)
    }
}
impl ser::SerializeTupleStruct for UntypedSeq {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        ser::SerializeSeq::end(self)
    }
}
impl ser::SerializeTupleVariant for UntypedSeq {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        let mut map = BTreeMap::new();
        map.insert(
            FieldKey::Text(self.variant.expect("variant").to_string()),
            FieldValue::Array(self.items),
        );
        Ok(FieldValue::Map(map))
    }
}

struct UntypedMap {
    values: BTreeMap<FieldKey, FieldValue>,
    pending_key: Option<FieldKey>,
    depth: usize,
    variant: Option<&'static str>,
}

impl UntypedMap {
    fn insert(&mut self, key: FieldKey, value: FieldValue) -> Result<(), SerError> {
        match self.values.entry(key) {
            Entry::Vacant(e) => {
                e.insert(value);
                Ok(())
            }
            Entry::Occupied(e) => Err(SerError(SchemaError::FieldValue(format!(
                "duplicate map key {}",
                Brief(e.key())
            )))),
        }
    }
}

impl ser::SerializeMap for UntypedMap {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), SerError> {
        self.pending_key = Some(key.serialize(FieldKeySerializer)?);
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        let key = self.pending_key.take().ok_or_else(|| {
            SerError(SchemaError::Serialization(
                "serialize_value called before serialize_key".into(),
            ))
        })?;
        let v = value.serialize(UntypedSerializer { depth: self.depth })?;
        self.insert(key, v)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        Ok(FieldValue::Map(self.values))
    }
}
impl ser::SerializeStruct for UntypedMap {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerError> {
        let v = value.serialize(UntypedSerializer { depth: self.depth })?;
        self.insert(FieldKey::Text(key.to_string()), v)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        Ok(FieldValue::Map(self.values))
    }
}
impl ser::SerializeStructVariant for UntypedMap {
    type Ok = FieldValue;
    type Error = SerError;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerError> {
        ser::SerializeStruct::serialize_field(self, key, value)
    }
    fn end(self) -> Result<FieldValue, SerError> {
        let mut map = BTreeMap::new();
        map.insert(
            FieldKey::Text(self.variant.expect("variant").to_string()),
            FieldValue::Map(self.values),
        );
        Ok(FieldValue::Map(map))
    }
}

impl ser::Serializer for UntypedSerializer {
    type Ok = FieldValue;
    type Error = SerError;
    type SerializeSeq = UntypedSeq;
    type SerializeTuple = UntypedSeq;
    type SerializeTupleStruct = UntypedSeq;
    type SerializeTupleVariant = UntypedSeq;
    type SerializeMap = UntypedMap;
    type SerializeStruct = UntypedMap;
    type SerializeStructVariant = UntypedMap;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_bool(self, v: bool) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Bool(v))
    }
    fn serialize_i8(self, v: i8) -> Result<FieldValue, SerError> {
        self.serialize_i64(v.into())
    }
    fn serialize_i16(self, v: i16) -> Result<FieldValue, SerError> {
        self.serialize_i64(v.into())
    }
    fn serialize_i32(self, v: i32) -> Result<FieldValue, SerError> {
        self.serialize_i64(v.into())
    }
    fn serialize_i64(self, v: i64) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        // Match generic CBOR normalization: non-negative integers become U64.
        if v >= 0 {
            Ok(FieldValue::U64(v as u64))
        } else {
            Ok(FieldValue::I64(v))
        }
    }
    fn serialize_i128(self, v: i128) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        if let Ok(u) = u64::try_from(v) {
            Ok(FieldValue::U64(u))
        } else if let Ok(i) = i64::try_from(v) {
            Ok(FieldValue::I64(i))
        } else {
            Err(SerError(SchemaError::FieldValue(format!(
                "expected I64 or U64, got {v}"
            ))))
        }
    }
    fn serialize_u8(self, v: u8) -> Result<FieldValue, SerError> {
        self.serialize_u64(v.into())
    }
    fn serialize_u16(self, v: u16) -> Result<FieldValue, SerError> {
        self.serialize_u64(v.into())
    }
    fn serialize_u32(self, v: u32) -> Result<FieldValue, SerError> {
        self.serialize_u64(v.into())
    }
    fn serialize_u64(self, v: u64) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::U64(v))
    }
    fn serialize_u128(self, v: u128) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        u64::try_from(v).map(FieldValue::U64).map_err(|_| {
            SerError(SchemaError::FieldValue(format!(
                "expected I64 or U64, got {v}"
            )))
        })
    }
    fn serialize_f32(self, v: f32) -> Result<FieldValue, SerError> {
        self.serialize_f64(f64::from(v))
    }
    fn serialize_f64(self, v: f64) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        if v.is_nan() {
            return Err(SerError(SchemaError::FieldValue(
                "expected non-NaN F64".into(),
            )));
        }
        Ok(FieldValue::F64(v))
    }
    fn serialize_char(self, v: char) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Text(v.to_string()))
    }
    fn serialize_str(self, v: &str) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Text(v.to_string()))
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Bytes(v.to_vec()))
    }
    fn serialize_none(self) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Null)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<FieldValue, SerError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Null)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Null)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<FieldValue, SerError> {
        check_depth(self.depth)?;
        Ok(FieldValue::Text(variant.to_string()))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<FieldValue, SerError> {
        check_cbor2_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<FieldValue, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        let mut map = BTreeMap::new();
        map.insert(
            FieldKey::Text(variant.to_string()),
            value.serialize(UntypedSerializer {
                depth: self.depth + 1,
            })?,
        );
        Ok(FieldValue::Map(map))
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<UntypedSeq, SerError> {
        check_depth(self.depth)?;
        Ok(UntypedSeq {
            items: Vec::with_capacity(len.unwrap_or(0)),
            depth: self.depth + 1,
            variant: None,
        })
    }
    fn serialize_tuple(self, len: usize) -> Result<UntypedSeq, SerError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<UntypedSeq, SerError> {
        check_cbor2_marker(name)?;
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<UntypedSeq, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        check_depth(self.depth + 1)?;
        Ok(UntypedSeq {
            items: Vec::with_capacity(len),
            depth: self.depth + 2,
            variant: Some(variant),
        })
    }
    fn serialize_map(self, _: Option<usize>) -> Result<UntypedMap, SerError> {
        check_depth(self.depth)?;
        Ok(UntypedMap {
            values: BTreeMap::new(),
            pending_key: None,
            depth: self.depth + 1,
            variant: None,
        })
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> Result<UntypedMap, SerError> {
        check_cbor2_marker(name)?;
        self.serialize_map(None)
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<UntypedMap, SerError> {
        check_cbor2_marker(name)?;
        check_depth(self.depth)?;
        check_depth(self.depth + 1)?;
        Ok(UntypedMap {
            values: BTreeMap::new(),
            pending_key: None,
            depth: self.depth + 2,
            variant: Some(variant),
        })
    }
}

// ---------------------------------------------------------------------------
// Direct deserialization: owned Document / FieldValue -> T: DeserializeOwned
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct DeError(String);

impl fmt::Display for DeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DeError {}

impl de::Error for DeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

pub(crate) fn deserialize_document<T: DeserializeOwned>(
    schema: &Schema,
    mut fields: IndexedFieldValues,
) -> Result<T, SchemaError> {
    for field in schema.iter() {
        if field.required() && !fields.contains_key(&field.idx()) {
            return Err(SchemaError::Validation(format!(
                "field {:?} is required",
                field.name()
            )));
        }
    }
    let mut entries = Vec::with_capacity(fields.len());
    for field in schema.iter() {
        if let Some(value) = fields.remove(&field.idx()) {
            entries.push((field.name(), value));
        }
    }
    T::deserialize(DocDeserializer { entries })
        .map_err(|err| SchemaError::Serialization(format!("Failed to deserialize: {err}")))
}

pub(crate) fn deserialize_field_value<T: DeserializeOwned>(
    value: FieldValue,
) -> Result<T, SchemaError> {
    T::deserialize(FieldValueDeserializer(value))
        .map_err(|err| SchemaError::FieldValue(format!("Failed to deserialize: {err}")))
}

struct DocDeserializer<'a> {
    entries: Vec<(&'a str, FieldValue)>,
}

struct DocMapAccess<'a> {
    iter: std::vec::IntoIter<(&'a str, FieldValue)>,
    pending: Option<FieldValue>,
}

impl<'de> de::MapAccess<'de> for DocMapAccess<'_> {
    type Error = DeError;

    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.iter.next() {
            Some((name, value)) => {
                self.pending = Some(value);
                seed.deserialize(name.into_deserializer()).map(Some)
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let value = self
            .pending
            .take()
            .ok_or_else(|| de::Error::custom("next_value_seed called before next_key_seed"))?;
        seed.deserialize(FieldValueDeserializer(value))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.iter.len())
    }
}

impl<'de> de::Deserializer<'de> for DocDeserializer<'_> {
    type Error = DeError;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_map(DocMapAccess {
            iter: self.entries.into_iter(),
            pending: None,
        })
    }

    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if is_cbor2_marker(name) {
            let buf = encode_entries_cbor(&self.entries)?;
            return de::Deserializer::deserialize_newtype_struct(
                &mut cbor2::de::Deserializer::from_reader(&buf[..]),
                name,
                visitor,
            )
            .map_err(de::Error::custom);
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if is_cbor2_marker(name) {
            let buf = encode_entries_cbor(&self.entries)?;
            return de::Deserializer::deserialize_struct(
                &mut cbor2::de::Deserializer::from_reader(&buf[..]),
                name,
                fields,
                visitor,
            )
            .map_err(de::Error::custom);
        }
        self.deserialize_any(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map enum
        identifier ignored_any
    }
}

fn encode_entries_cbor(entries: &[(&str, FieldValue)]) -> Result<Vec<u8>, DeError> {
    struct NamedEntries<'a>(&'a [(&'a str, FieldValue)]);
    impl Serialize for NamedEntries<'_> {
        fn serialize<S: ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut map = serializer.serialize_map(Some(self.0.len()))?;
            for (k, v) in self.0 {
                map.serialize_entry(k, v)?;
            }
            map.end()
        }
    }
    let mut buf = Vec::with_capacity(128);
    cbor2::to_vec_into(&NamedEntries(entries), &mut buf).map_err(de::Error::custom)?;
    Ok(buf)
}

fn encode_value_cbor<T: Serialize>(value: &T) -> Result<Vec<u8>, DeError> {
    let mut buf = Vec::with_capacity(128);
    cbor2::to_vec_into(value, &mut buf).map_err(de::Error::custom)?;
    Ok(buf)
}

// As in the CBOR decoder, a fixed-size visitor must consume the whole sequence.
fn visit_sequence<'de, V, A>(visitor: V, mut access: A) -> Result<V::Value, DeError>
where
    V: de::Visitor<'de>,
    A: de::SeqAccess<'de, Error = DeError>,
{
    let value = visitor.visit_seq(&mut access)?;
    if access.size_hint() != Some(0) {
        return Err(de::Error::custom("unconsumed sequence elements"));
    }
    Ok(value)
}

// Serde visitors can accept extra representations (e.g. UTF-8 bytes for
// String). A typed read must still match the corresponding CBOR major type.
macro_rules! read_typed {
    ($expected:literal, $accepts:expr, $($method:ident),+) => {
        $(fn $method<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            if ($accepts)(&self.0) {
                self.deserialize_any(visitor)
            } else {
                Err(de::Error::custom(concat!("expected ", $expected)))
            }
        })+
    };
}

struct FieldValueDeserializer(FieldValue);

impl<'de> de::Deserializer<'de> for FieldValueDeserializer {
    type Error = DeError;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            FieldValue::Bool(v) => visitor.visit_bool(v),
            FieldValue::I64(v) if v >= 0 => visitor.visit_u64(v as u64),
            FieldValue::I64(v) => visitor.visit_i64(v),
            FieldValue::U64(v) => visitor.visit_u64(v),
            FieldValue::F64(v) => {
                if v.is_nan() {
                    return Err(de::Error::custom("cannot serialize NaN F64"));
                }
                visitor.visit_f64(v)
            }
            FieldValue::F32(v) => {
                if v.is_nan() {
                    return Err(de::Error::custom("cannot serialize NaN F32"));
                }
                visitor.visit_f64(f64::from(v))
            }
            // Prefer `visit_bytes` over `visit_byte_buf` on untyped reads so
            // visitors like `candid::IDLValue` / `ic_principal::Principal` that
            // reserve `visit_byte_buf` for Candid's tagged wire framing stay valid.
            FieldValue::Bytes(v) => visitor.visit_bytes(&v),
            FieldValue::Text(v) => visitor.visit_string(v),
            FieldValue::Json(v) => JsonDeserializer(v).deserialize_any(visitor),
            FieldValue::Vector(v) => visit_sequence(visitor, VectorSeqAccess(v.into_iter())),
            FieldValue::Array(v) => visit_sequence(visitor, ArraySeqAccess(v.into_iter())),
            FieldValue::Map(v) => visitor.visit_map(FieldMapAccess {
                iter: v.into_iter(),
                pending: None,
            }),
            FieldValue::Null => visitor.visit_unit(),
        }
    }

    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            FieldValue::Null | FieldValue::Json(Json::Null) => visitor.visit_none(),
            other => visitor.visit_some(FieldValueDeserializer(other)),
        }
    }

    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if is_cbor2_marker(name) {
            let buf = encode_value_cbor(&self.0)?;
            return de::Deserializer::deserialize_newtype_struct(
                &mut cbor2::de::Deserializer::from_reader(&buf[..]),
                name,
                visitor,
            )
            .map_err(de::Error::custom);
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if is_cbor2_marker(name) {
            let buf = encode_value_cbor(&self.0)?;
            return de::Deserializer::deserialize_struct(
                &mut cbor2::de::Deserializer::from_reader(&buf[..]),
                name,
                fields,
                visitor,
            )
            .map_err(de::Error::custom);
        }
        self.deserialize_map(visitor)
    }

    fn deserialize_seq<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            // Bridge byte strings into serde sequences (`Vec<u8>` / `[u8; N]`),
            // matching `cbor2`'s streaming decoder.
            FieldValue::Bytes(v) => visit_sequence(visitor, BytesSeqAccess(v.into_iter())),
            other => FieldValueDeserializer(other).deserialize_any(visitor),
        }
    }

    fn deserialize_tuple<V: de::Visitor<'de>>(
        self,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if is_cbor2_marker(name) {
            let buf = encode_value_cbor(&self.0)?;
            return de::Deserializer::deserialize_enum(
                &mut cbor2::de::Deserializer::from_reader(&buf[..]),
                name,
                variants,
                visitor,
            )
            .map_err(de::Error::custom);
        }
        match self.0 {
            FieldValue::Text(s) => visitor.visit_enum(s.into_deserializer()),
            FieldValue::Map(map) => {
                let mut iter = map.into_iter();
                let Some((key, value)) = iter.next() else {
                    return Err(de::Error::custom("expected enum map with one entry"));
                };
                if iter.next().is_some() {
                    return Err(de::Error::custom("expected enum map with one entry"));
                }
                visitor.visit_enum(FieldEnumAccess { key, value })
            }
            FieldValue::Json(j) => JsonDeserializer(j).deserialize_enum("", &[], visitor),
            other => FieldValueDeserializer(other).deserialize_any(visitor),
        }
    }

    fn deserialize_str<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            FieldValue::Text(v) | FieldValue::Json(Json::String(v)) => visitor.visit_str(&v),
            _ => Err(de::Error::custom("expected text")),
        }
    }
    read_typed!(
        "text",
        |v: &FieldValue| matches!(v, FieldValue::Text(_) | FieldValue::Json(Json::String(_))),
        deserialize_string
    );
    read_typed!(
        "float",
        |v: &FieldValue| matches!(
            v,
            // JSON has a single number type: `1.0` may arrive as `1`.
            FieldValue::F32(_) | FieldValue::F64(_) | FieldValue::Json(Json::Number(_))
        ),
        deserialize_f32,
        deserialize_f64
    );
    fn deserialize_bytes<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            // Mirror `cbor2::de::Deserializer::deserialize_bytes`: `ic_principal::Principal`
            // and `candid` numeric/reference types reserve `visit_byte_buf` strictly for
            // Candid's tagged framing and expect `visit_bytes` from CBOR.
            FieldValue::Bytes(v) => visitor.visit_bytes(&v),
            FieldValue::Array(_) | FieldValue::Vector(_) | FieldValue::Json(Json::Array(_)) => {
                self.deserialize_any(visitor)
            }
            _ => Err(de::Error::custom("expected bytes or array")),
        }
    }
    fn deserialize_byte_buf<V: de::Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.0 {
            FieldValue::Bytes(v) => visitor.visit_byte_buf(v),
            FieldValue::Array(_) | FieldValue::Vector(_) | FieldValue::Json(Json::Array(_)) => {
                self.deserialize_any(visitor)
            }
            _ => Err(de::Error::custom("expected bytes or array")),
        }
    }
    read_typed!(
        "map",
        |v: &FieldValue| matches!(v, FieldValue::Map(_) | FieldValue::Json(Json::Object(_))),
        deserialize_map
    );

    fn deserialize_identifier<V: de::Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if matches!(self.0, FieldValue::U64(_) | FieldValue::I64(_)) {
            // cbor2 treats integer keys in an ordinary named struct as unknown
            // fields. Serde's derived visitor would interpret them as positions.
            let bytes = encode_value_cbor(&self.0)?;
            return de::Deserializer::deserialize_identifier(
                &mut cbor2::de::Deserializer::from_reader(&bytes[..]),
                visitor,
            )
            .map_err(de::Error::custom);
        }
        self.deserialize_any(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 char unit unit_struct ignored_any
    }
}

struct U8De(u8);
impl<'de> de::Deserializer<'de> for U8De {
    type Error = DeError;
    fn is_human_readable(&self) -> bool {
        false
    }
    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_u8(self.0)
    }
    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }
    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
        enum identifier ignored_any
    }
}

struct BytesSeqAccess(std::vec::IntoIter<u8>);
impl<'de> de::SeqAccess<'de> for BytesSeqAccess {
    type Error = DeError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.0.next() {
            Some(b) => seed.deserialize(U8De(b)).map(Some),
            None => Ok(None),
        }
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

struct VectorSeqAccess(std::vec::IntoIter<bf16>);
impl<'de> de::SeqAccess<'de> for VectorSeqAccess {
    type Error = DeError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.0.next() {
            Some(value) => {
                let bits = FieldValue::U64(value.to_bits().into());
                seed.deserialize(FieldValueDeserializer(bits)).map(Some)
            }
            None => Ok(None),
        }
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

struct ArraySeqAccess(std::vec::IntoIter<FieldValue>);
impl<'de> de::SeqAccess<'de> for ArraySeqAccess {
    type Error = DeError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.0.next() {
            Some(v) => seed.deserialize(FieldValueDeserializer(v)).map(Some),
            None => Ok(None),
        }
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

struct FieldMapAccess {
    iter: std::collections::btree_map::IntoIter<FieldKey, FieldValue>,
    pending: Option<FieldValue>,
}

impl<'de> de::MapAccess<'de> for FieldMapAccess {
    type Error = DeError;
    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.iter.next() {
            Some((k, v)) => {
                self.pending = Some(v);
                seed.deserialize(FieldValueDeserializer(k.into())).map(Some)
            }
            None => Ok(None),
        }
    }
    fn next_value_seed<V: de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let v = self
            .pending
            .take()
            .ok_or_else(|| de::Error::custom("next_value_seed called before next_key_seed"))?;
        seed.deserialize(FieldValueDeserializer(v))
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.iter.len())
    }
}

struct FieldEnumAccess {
    key: FieldKey,
    value: FieldValue,
}
impl<'de> de::EnumAccess<'de> for FieldEnumAccess {
    type Error = DeError;
    type Variant = FieldVariantAccess;
    fn variant_seed<V: de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let variant = seed.deserialize(FieldValueDeserializer(self.key.into()))?;
        Ok((variant, FieldVariantAccess(self.value)))
    }
}

struct FieldVariantAccess(FieldValue);
impl<'de> de::VariantAccess<'de> for FieldVariantAccess {
    type Error = DeError;
    fn unit_variant(self) -> Result<(), Self::Error> {
        match self.0 {
            FieldValue::Null => Ok(()),
            _ => Err(de::Error::custom("expected unit variant")),
        }
    }
    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        seed.deserialize(FieldValueDeserializer(self.0))
    }
    fn tuple_variant<V: de::Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        de::Deserializer::deserialize_tuple(FieldValueDeserializer(self.0), len, visitor)
    }
    fn struct_variant<V: de::Visitor<'de>>(
        self,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        de::Deserializer::deserialize_map(FieldValueDeserializer(self.0), visitor)
    }
}

// --- Non-human-readable Json deserializer (preserves CBOR byte semantics) ---

struct JsonDeserializer(Json);
impl<'de> de::Deserializer<'de> for JsonDeserializer {
    type Error = DeError;
    fn is_human_readable(&self) -> bool {
        false
    }
    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            Json::Null => visitor.visit_unit(),
            Json::Bool(b) => visitor.visit_bool(b),
            Json::Number(n) => {
                if let Some(u) = n.as_u64() {
                    visitor.visit_u64(u)
                } else if let Some(i) = n.as_i64() {
                    visitor.visit_i64(i)
                } else if let Some(f) = n.as_f64() {
                    visitor.visit_f64(f)
                } else {
                    Err(de::Error::custom("unsupported JSON number"))
                }
            }
            Json::String(s) => visitor.visit_string(s),
            Json::Array(arr) => visit_sequence(visitor, JsonSeqAccess(arr.into_iter())),
            Json::Object(obj) => visitor.visit_map(JsonMapAccess {
                iter: obj.into_iter(),
                pending: None,
            }),
        }
    }
    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            Json::Null => visitor.visit_none(),
            other => visitor.visit_some(JsonDeserializer(other)),
        }
    }
    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }
    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.0 {
            Json::String(s) => visitor.visit_enum(s.into_deserializer()),
            Json::Object(obj) => {
                let mut iter = obj.into_iter();
                let Some((key, value)) = iter.next() else {
                    return Err(de::Error::custom("expected enum map with one entry"));
                };
                if iter.next().is_some() {
                    return Err(de::Error::custom("expected enum map with one entry"));
                }
                visitor.visit_enum(JsonEnumAccess { key, value })
            }
            other => JsonDeserializer(other).deserialize_any(visitor),
        }
    }
    fn deserialize_str<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            Json::String(s) => visitor.visit_str(&s),
            _ => Err(de::Error::custom("expected text")),
        }
    }
    read_typed!("text", Json::is_string, deserialize_string);
    read_typed!("float", Json::is_number, deserialize_f32, deserialize_f64);
    read_typed!(
        "array",
        Json::is_array,
        deserialize_bytes,
        deserialize_byte_buf
    );
    read_typed!("map", Json::is_object, deserialize_map);

    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_map(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 char unit unit_struct seq tuple tuple_struct
        identifier ignored_any
    }
}

struct JsonSeqAccess(std::vec::IntoIter<Json>);
impl<'de> de::SeqAccess<'de> for JsonSeqAccess {
    type Error = DeError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.0.next() {
            Some(v) => seed.deserialize(JsonDeserializer(v)).map(Some),
            None => Ok(None),
        }
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

struct JsonMapAccess {
    iter: serde_json::map::IntoIter,
    pending: Option<Json>,
}
impl<'de> de::MapAccess<'de> for JsonMapAccess {
    type Error = DeError;
    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.iter.next() {
            Some((k, v)) => {
                self.pending = Some(v);
                seed.deserialize(FieldValueDeserializer(FieldValue::Text(k)))
                    .map(Some)
            }
            None => Ok(None),
        }
    }
    fn next_value_seed<V: de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let v = self
            .pending
            .take()
            .ok_or_else(|| de::Error::custom("next_value_seed called before next_key_seed"))?;
        seed.deserialize(JsonDeserializer(v))
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.iter.len())
    }
}

struct JsonEnumAccess {
    key: String,
    value: Json,
}
impl<'de> de::EnumAccess<'de> for JsonEnumAccess {
    type Error = DeError;
    type Variant = JsonVariantAccess;
    fn variant_seed<V: de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let variant = seed.deserialize(self.key.into_deserializer())?;
        Ok((variant, JsonVariantAccess(self.value)))
    }
}

struct JsonVariantAccess(Json);
impl<'de> de::VariantAccess<'de> for JsonVariantAccess {
    type Error = DeError;
    fn unit_variant(self) -> Result<(), Self::Error> {
        match self.0 {
            Json::Null => Ok(()),
            _ => Err(de::Error::custom("expected unit variant")),
        }
    }
    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        seed.deserialize(JsonDeserializer(self.0))
    }
    fn tuple_variant<V: de::Visitor<'de>>(
        self,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        de::Deserializer::deserialize_seq(JsonDeserializer(self.0), visitor)
    }
    fn struct_variant<V: de::Visitor<'de>>(
        self,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        de::Deserializer::deserialize_map(JsonDeserializer(self.0), visitor)
    }
}
