//! Direct `serde` conversion of [`Document`](crate::Document) and
//! [`FieldValue`], without the [`cbor2::Value`] tree or CBOR bytes in between.
//!
//! The result must be what the CBOR route produces, so both directions report
//! `is_human_readable() == false` and reject what CBOR rejects. Values that
//! speak cbor2's private protocol (tags, simple values, raw items) still take
//! that route; see [`is_cbor2_marker`]. `tests/serde_equivalence.rs` compares
//! the two.

use half::bf16;
use serde::{
    Serialize,
    de::{
        self, DeserializeOwned, IntoDeserializer,
        value::{MapAccessDeserializer, MapDeserializer},
    },
    ser,
};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
};

use crate::{
    Cbor, FieldEntry, FieldKey, FieldType, FieldValue, IndexedFieldValues, Json, Schema,
    SchemaError, as_wildcard_map,
    error::Brief,
    field::{check_conversion_depth, check_required_keys, exact_f32_from_integer, map_value_type},
};

/// cbor2 passes tags, simple values and raw items through serde under reserved
/// type names. Only cbor2 can interpret them.
#[inline(always)]
fn is_cbor2_marker(name: &str) -> bool {
    name.as_bytes().starts_with(b"@@")
}

fn check_required_fields(schema: &Schema, fields: &IndexedFieldValues) -> Result<(), SchemaError> {
    match schema
        .iter()
        .find(|field| field.required() && !fields.contains_key(&field.idx()))
    {
        Some(field) => Err(SchemaError::Validation(format!(
            "field {:?} is required",
            field.name()
        ))),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Serialization: T: Serialize -> Document / FieldValue
// ---------------------------------------------------------------------------

type SerResult<T = FieldValue> = Result<T, SerError>;

#[derive(Debug)]
enum SerError {
    /// The value uses a cbor2 marker; convert it through `Cbor` instead.
    UseCbor,
    Schema(SchemaError),
}

impl SerError {
    fn value(msg: impl Into<String>) -> Self {
        Self::Schema(SchemaError::FieldValue(msg.into()))
    }

    fn expected(ft: &FieldType, got: &str) -> Self {
        // The variant name says enough; a struct's type would fill the message.
        let ft = Brief(ft).to_string();
        let name = ft.split('(').next().unwrap_or(&ft);
        Self::value(format!("expected {name}, got {got}"))
    }

    // Runs for every element of a vector, on a constant name.
    #[inline(always)]
    fn check_marker(name: &str) -> SerResult<()> {
        if is_cbor2_marker(name) {
            return Err(Self::UseCbor);
        }
        Ok(())
    }
}

impl fmt::Display for SerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UseCbor => f.write_str("the value requires a CBOR conversion"),
            Self::Schema(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for SerError {}

impl ser::Error for SerError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Schema(SchemaError::Serialization(format!(
            "failed to serialize document: {msg}"
        )))
    }
}

impl From<SchemaError> for SerError {
    fn from(err: SchemaError) -> Self {
        Self::Schema(err)
    }
}

fn to_cbor<T: ?Sized + Serialize>(value: &T) -> Result<Cbor, SchemaError> {
    Cbor::serialized(value)
        .map_err(|err| SchemaError::Serialization(format!("failed to serialize document: {err:?}")))
}

pub(crate) fn serialize_document<T: Serialize>(
    schema: &Schema,
    doc: &T,
) -> Result<IndexedFieldValues, SchemaError> {
    let fields = match doc.serialize(DocSerializer { schema }) {
        Ok(fields) => fields,
        Err(SerError::UseCbor) => document_from_cbor(schema, to_cbor(doc)?)?,
        Err(SerError::Schema(err)) => return Err(err),
    };
    check_required_fields(schema, &fields)?;
    Ok(fields)
}

fn document_from_cbor(schema: &Schema, doc: Cbor) -> Result<IndexedFieldValues, SchemaError> {
    let entries = doc.into_map().map_err(|err| {
        SchemaError::Validation(format!(
            "invalid document, expected CBOR map value, got {}",
            Brief(&err)
        ))
    })?;
    let mut doc = DocWriter::new(schema);
    for (key, value) in entries {
        let key = key.into_text().map_err(|err| invalid_document_key(&err))?;
        let field = schema.get_field_or_err(&key)?;
        doc.insert(field, field.extract(value, false)?)?;
    }
    Ok(doc.fields)
}

fn invalid_document_key(key: &dyn fmt::Debug) -> SchemaError {
    SchemaError::Validation(format!(
        "invalid document field key, expected CBOR text value, got {}",
        Brief(key)
    ))
}

pub(crate) fn serialize_field_value<T: ?Sized + Serialize>(
    value: &T,
    ft: Option<&FieldType>,
) -> Result<FieldValue, SchemaError> {
    let result = match value.serialize(ValueSerializer { ft, depth: 0 }) {
        Ok(value) => return Ok(value),
        Err(SerError::UseCbor) => to_cbor(value).and_then(|value| match ft {
            Some(ft) => ft.extract(value),
            None => FieldValue::try_from(value),
        }),
        Err(SerError::Schema(err)) => Err(err),
    };
    result.map_err(|err| match err {
        SchemaError::Serialization(msg) => SchemaError::FieldValue(msg),
        other => other,
    })
}

/// Implements groups of `Serializer` methods that reject their input through
/// `Self::reject`, including the associated types of compound values.
macro_rules! reject {
    ($($group:ident)*) => { $(reject!(@$group);)* };
    (@bool) => { reject!(@scalar "bool": serialize_bool(bool)); };
    (@integer) => {
        reject!(@scalar "integer":
            serialize_i8(i8) serialize_i16(i16) serialize_i32(i32) serialize_i64(i64)
            serialize_i128(i128) serialize_u8(u8) serialize_u16(u16) serialize_u32(u32)
            serialize_u64(u64) serialize_u128(u128));
    };
    (@float) => { reject!(@scalar "float": serialize_f32(f32) serialize_f64(f64)); };
    (@bytes) => { reject!(@scalar "bytes": serialize_bytes(&[u8])); };
    (@text) => {
        reject!(@scalar "text": serialize_char(char) serialize_str(&str));
        fn serialize_unit_variant(
            self, _: &'static str, _: u32, _: &'static str,
        ) -> Result<Self::Ok, SerError> {
            Err(Self::reject("text"))
        }
    };
    (@null) => {
        fn serialize_none(self) -> Result<Self::Ok, SerError> {
            Err(Self::reject("null"))
        }
        fn serialize_unit(self) -> Result<Self::Ok, SerError> {
            Err(Self::reject("null"))
        }
        fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, SerError> {
            Err(Self::reject("null"))
        }
    };
    (@array) => {
        type SerializeSeq = ser::Impossible<Self::Ok, SerError>;
        type SerializeTuple = ser::Impossible<Self::Ok, SerError>;
        type SerializeTupleStruct = ser::Impossible<Self::Ok, SerError>;
        fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, SerError> {
            Err(Self::reject("array"))
        }
        fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, SerError> {
            Err(Self::reject("array"))
        }
        fn serialize_tuple_struct(
            self, name: &'static str, _: usize,
        ) -> Result<Self::SerializeTupleStruct, SerError> {
            SerError::check_marker(name)?;
            Err(Self::reject("array"))
        }
    };
    (@variant) => {
        type SerializeTupleVariant = ser::Impossible<Self::Ok, SerError>;
        type SerializeStructVariant = ser::Impossible<Self::Ok, SerError>;
        fn serialize_tuple_variant(
            self, name: &'static str, _: u32, _: &'static str, _: usize,
        ) -> Result<Self::SerializeTupleVariant, SerError> {
            SerError::check_marker(name)?;
            Err(Self::reject("variant"))
        }
        fn serialize_struct_variant(
            self, name: &'static str, _: u32, _: &'static str, _: usize,
        ) -> Result<Self::SerializeStructVariant, SerError> {
            SerError::check_marker(name)?;
            Err(Self::reject("variant"))
        }
    };
    (@scalar $kind:literal: $($method:ident($ty:ty))+) => {
        $(fn $method(self, _: $ty) -> Result<Self::Ok, SerError> {
            Err(Self::reject($kind))
        })+
    };
}

/// Writes a whole document: a map or struct whose keys are field names.
struct DocSerializer<'a> {
    schema: &'a Schema,
}

impl DocSerializer<'_> {
    fn reject(kind: &str) -> SerError {
        SerError::Schema(SchemaError::Validation(format!(
            "invalid document, expected CBOR map value, got {kind}"
        )))
    }
}

impl<'a> ser::Serializer for DocSerializer<'a> {
    type Ok = IndexedFieldValues;
    type Error = SerError;
    type SerializeMap = DocWriter<'a>;
    type SerializeStruct = DocWriter<'a>;

    reject! { bool integer float text bytes null array variant }

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> SerResult<Self::Ok> {
        value.serialize(self)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> SerResult<Self::Ok> {
        SerError::check_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> SerResult<Self::Ok> {
        SerError::check_marker(name)?;
        let mut doc = DocWriter::new(self.schema);
        doc.write(variant, value)?;
        Ok(doc.fields)
    }
    fn serialize_map(self, _: Option<usize>) -> SerResult<DocWriter<'a>> {
        Ok(DocWriter::new(self.schema))
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> SerResult<DocWriter<'a>> {
        SerError::check_marker(name)?;
        Ok(DocWriter::new(self.schema))
    }
}

struct DocWriter<'a> {
    schema: &'a Schema,
    fields: IndexedFieldValues,
    /// The name passed to `serialize_key`, until its value arrives.
    pending: Option<String>,
}

impl<'a> DocWriter<'a> {
    fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            fields: IndexedFieldValues::new(),
            pending: None,
        }
    }

    fn write<T: ?Sized + Serialize>(&mut self, name: &str, value: &T) -> SerResult<()> {
        let field = self.schema.get_field_or_err(name)?;
        let ft = Some(field.r#type());
        let value = match value.serialize(ValueSerializer { ft, depth: 0 }) {
            Ok(value) => value,
            Err(SerError::UseCbor) => field.extract(to_cbor(value)?, false)?,
            Err(SerError::Schema(err)) => return Err(invalid_field(field, err).into()),
        };
        Ok(self.insert(field, value)?)
    }

    fn insert(&mut self, field: &FieldEntry, value: FieldValue) -> Result<(), SchemaError> {
        value
            .validate_complexity()
            .map_err(|err| invalid_field(field, err))?;
        if self.fields.insert(field.idx(), value).is_some() {
            return Err(SchemaError::Validation(format!(
                "duplicate field {:?} in document",
                field.name()
            )));
        }
        Ok(())
    }
}

fn invalid_field(field: &FieldEntry, err: SchemaError) -> SchemaError {
    match err {
        SchemaError::Serialization(_) => err,
        other => SchemaError::FieldValue(format!(
            "field {:?} is invalid, error: {}",
            field.name(),
            other.detail()
        )),
    }
}

impl ser::SerializeMap for DocWriter<'_> {
    type Ok = IndexedFieldValues;
    type Error = SerError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> SerResult<()> {
        match key.serialize(ValueSerializer { ft: None, depth: 0 })? {
            FieldValue::Text(name) => self.pending = Some(name),
            other => return Err(invalid_document_key(&other).into()),
        }
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> SerResult<()> {
        let name = self.pending.take().ok_or_else(value_before_key)?;
        self.write(&name, value)
    }
    fn end(self) -> SerResult<Self::Ok> {
        Ok(self.fields)
    }
}

impl ser::SerializeStruct for DocWriter<'_> {
    type Ok = IndexedFieldValues;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> SerResult<()> {
        self.write(key, value)
    }
    fn end(self) -> SerResult<Self::Ok> {
        Ok(self.fields)
    }
}

fn value_before_key() -> SerError {
    ser::Error::custom("serialize_value called before serialize_key")
}

type ValueSerializer<'a> = Serializer<'a, false>;
type KeySerializer<'a> = Serializer<'a, true>;

/// Writes one value as its declared type, or a map key.
#[derive(Clone, Copy)]
struct Serializer<'a, const MAP_KEY: bool> {
    /// `None` infers the type, as `FieldValue::try_from(Cbor)` does.
    ft: Option<&'a FieldType>,
    depth: usize,
}

static JSON: FieldType = FieldType::Json;
static OPEN_MAP: BTreeMap<FieldKey, FieldType> = BTreeMap::new();

impl<'a, const MAP_KEY: bool> Serializer<'a, MAP_KEY> {
    /// The declared type without its `Option` wrappers, once the depth is
    /// known to be within bounds.
    fn target(self) -> SerResult<Option<&'a FieldType>> {
        check_conversion_depth(self.depth)?;
        let mut target = self.ft;
        while let Some(FieldType::Option(inner)) = target {
            target = Some(inner);
        }
        Ok(target)
    }

    fn integer(self, v: i128) -> SerResult {
        let value = match self.target()? {
            // Generic CBOR normalization: non-negative integers become U64.
            None => match u64::try_from(v) {
                Ok(v) => Some(FieldValue::U64(v)),
                Err(_) => i64::try_from(v).ok().map(FieldValue::I64),
            },
            Some(FieldType::I64) => i64::try_from(v).ok().map(FieldValue::I64),
            Some(FieldType::U64) => u64::try_from(v).ok().map(FieldValue::U64),
            Some(FieldType::F64) => Some(FieldValue::F64(v as f64)),
            Some(FieldType::F32) => exact_f32_from_integer(v).map(FieldValue::F32),
            Some(FieldType::Json) => {
                serde_json::Number::from_i128(v).map(|v| FieldValue::Json(Json::Number(v)))
            }
            Some(ft) => return Err(SerError::expected(ft, "integer")),
        };
        value.ok_or_else(|| {
            let ft = self.ft.unwrap_or(&FieldType::I64);
            SerError::value(format!("integer {v} does not fit {}", Brief(ft)))
        })
    }

    fn null(self) -> SerResult {
        check_conversion_depth(self.depth)?;
        match self.ft {
            None | Some(FieldType::Option(_)) => Ok(FieldValue::Null),
            Some(FieldType::Json) => Ok(FieldValue::Json(Json::Null)),
            Some(ft) => Err(SerError::expected(ft, "null")),
        }
    }

    fn array(self, len: usize) -> SerResult<ArrayWriter<'a>> {
        // `len` comes from an in-process `Serialize` impl, never from input.
        let items = match self.target()? {
            // Byte strings are the only sequence-shaped keys. Collect the
            // bytes directly instead of building a FieldValue per byte.
            None if MAP_KEY => Items::Bytes(Vec::with_capacity(len)),
            None => Items::Values(&[], Vec::with_capacity(len)),
            Some(FieldType::Array(types)) => Items::Values(types, Vec::with_capacity(len)),
            Some(FieldType::Json) => Items::Json(Vec::with_capacity(len)),
            Some(FieldType::Bytes) => Items::Bytes(Vec::with_capacity(len)),
            Some(FieldType::Vector) => Items::Vector(Vec::with_capacity(len)),
            Some(ft) => return Err(SerError::expected(ft, "array")),
        };
        Ok(ArrayWriter {
            items,
            depth: self.depth + 1,
        })
    }

    fn map(self) -> SerResult<MapWriter<'a>> {
        let open = |types| Entries::Values {
            types,
            wildcard: as_wildcard_map(types),
            values: BTreeMap::new(),
        };
        let entries = match self.target()? {
            None => open(&OPEN_MAP),
            Some(FieldType::Map(types)) => open(types),
            Some(FieldType::Json) => Entries::Json(serde_json::Map::new()),
            Some(ft) => return Err(SerError::expected(ft, "map")),
        };
        Ok(MapWriter {
            entries,
            pending: None,
            depth: self.depth + 1,
        })
    }

    /// Starts `{variant: payload}`, where `payload` begins the inner value.
    fn variant<W>(
        self,
        name: &'static str,
        variant: &'static str,
        payload: impl FnOnce(Self) -> SerResult<W>,
    ) -> SerResult<VariantWriter<'a, W>> {
        SerError::check_marker(name)?;
        let outer = self.map()?;
        let key = FieldKey::from(variant);
        let ft = outer.value_type(&key)?;
        let payload = payload(Self {
            ft,
            depth: outer.depth,
        })?;
        Ok(VariantWriter {
            outer,
            key,
            payload,
        })
    }
}

impl<'a, const MAP_KEY: bool> ser::Serializer for Serializer<'a, MAP_KEY> {
    type Ok = FieldValue;
    type Error = SerError;
    type SerializeSeq = ArrayWriter<'a>;
    type SerializeTuple = ArrayWriter<'a>;
    type SerializeTupleStruct = ArrayWriter<'a>;
    type SerializeTupleVariant = VariantWriter<'a, ArrayWriter<'a>>;
    type SerializeMap = MapWriter<'a>;
    type SerializeStruct = MapWriter<'a>;
    type SerializeStructVariant = VariantWriter<'a, MapWriter<'a>>;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_bool(self, v: bool) -> SerResult {
        match self.target()? {
            None | Some(FieldType::Bool) => Ok(FieldValue::Bool(v)),
            Some(FieldType::Json) => Ok(FieldValue::Json(Json::Bool(v))),
            Some(ft) => Err(SerError::expected(ft, "bool")),
        }
    }
    fn serialize_i8(self, v: i8) -> SerResult {
        self.integer(v.into())
    }
    fn serialize_i16(self, v: i16) -> SerResult {
        self.integer(v.into())
    }
    fn serialize_i32(self, v: i32) -> SerResult {
        self.integer(v.into())
    }
    fn serialize_i64(self, v: i64) -> SerResult {
        self.integer(v.into())
    }
    fn serialize_i128(self, v: i128) -> SerResult {
        // The range of CBOR integers. A wider one is a bignum, stored as bytes.
        if (-(1 << 64)..1 << 64).contains(&v) {
            return self.integer(v);
        }
        Err(SerError::value(format!("integer {v} exceeds 64 bits")))
    }
    fn serialize_u8(self, v: u8) -> SerResult {
        self.serialize_u64(v.into())
    }
    fn serialize_u16(self, v: u16) -> SerResult {
        self.serialize_u64(v.into())
    }
    fn serialize_u32(self, v: u32) -> SerResult {
        self.serialize_u64(v.into())
    }
    fn serialize_u64(self, v: u64) -> SerResult {
        match self.target()? {
            None | Some(FieldType::U64) => Ok(FieldValue::U64(v)),
            _ => self.integer(v.into()),
        }
    }
    fn serialize_u128(self, v: u128) -> SerResult {
        match u64::try_from(v) {
            Ok(v) => self.integer(v.into()),
            Err(_) => Err(SerError::value(format!("integer {v} exceeds 64 bits"))),
        }
    }
    fn serialize_f32(self, v: f32) -> SerResult {
        self.serialize_f64(v.into())
    }
    fn serialize_f64(self, v: f64) -> SerResult {
        match self.target()? {
            Some(FieldType::Json) => Ok(FieldValue::Json(v.into())),
            None | Some(FieldType::F64 | FieldType::F32) if v.is_nan() => {
                Err(SerError::value("expected a non-NaN float"))
            }
            None | Some(FieldType::F64) => Ok(FieldValue::F64(v)),
            Some(FieldType::F32) if v.is_finite() && (v as f32).is_infinite() => Err(
                SerError::value(format!("expected F32, got out-of-range F64 {v:?}")),
            ),
            Some(FieldType::F32) => Ok(FieldValue::F32(v as f32)),
            Some(ft) => Err(SerError::expected(ft, "float")),
        }
    }
    fn serialize_char(self, v: char) -> SerResult {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }
    fn serialize_str(self, v: &str) -> SerResult {
        match self.target()? {
            None | Some(FieldType::Text) => Ok(FieldValue::Text(v.to_string())),
            Some(FieldType::Json) => Ok(FieldValue::Json(Json::String(v.to_string()))),
            Some(ft) => Err(SerError::expected(ft, "text")),
        }
    }
    fn serialize_bytes(self, v: &[u8]) -> SerResult {
        match self.target()? {
            None | Some(FieldType::Bytes) => Ok(FieldValue::Bytes(v.to_vec())),
            Some(ft) => Err(SerError::expected(ft, "bytes")),
        }
    }
    fn serialize_none(self) -> SerResult {
        self.null()
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> SerResult {
        value.serialize(self)
    }
    fn serialize_unit(self) -> SerResult {
        self.null()
    }
    fn serialize_unit_struct(self, _: &'static str) -> SerResult {
        self.null()
    }
    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> SerResult {
        self.serialize_str(variant)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> SerResult {
        SerError::check_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> SerResult {
        SerError::check_marker(name)?;
        let mut map = self.map()?;
        map.write(variant.into(), value)?;
        map.finish()
    }
    fn serialize_seq(self, len: Option<usize>) -> SerResult<ArrayWriter<'a>> {
        self.array(len.unwrap_or(0))
    }
    fn serialize_tuple(self, len: usize) -> SerResult<ArrayWriter<'a>> {
        self.array(len)
    }
    fn serialize_tuple_struct(self, name: &'static str, len: usize) -> SerResult<ArrayWriter<'a>> {
        SerError::check_marker(name)?;
        self.array(len)
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> SerResult<Self::SerializeTupleVariant> {
        self.variant(name, variant, |payload| payload.array(len))
    }
    fn serialize_map(self, _: Option<usize>) -> SerResult<MapWriter<'a>> {
        self.map()
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> SerResult<MapWriter<'a>> {
        SerError::check_marker(name)?;
        self.map()
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> SerResult<Self::SerializeStructVariant> {
        self.variant(name, variant, |payload| payload.map())
    }
}

struct ArrayWriter<'a> {
    items: Items<'a>,
    /// Depth of the elements.
    depth: usize,
}

enum Items<'a> {
    Bytes(Vec<u8>),
    Vector(Vec<bf16>),
    Json(Vec<Json>),
    /// Declared element types: none (inferred), one for every element, or one
    /// per position.
    Values(&'a [FieldType], Vec<FieldValue>),
}

impl ArrayWriter<'_> {
    fn write<T: ?Sized + Serialize>(&mut self, value: &T) -> SerResult<()> {
        let depth = self.depth;
        match &mut self.items {
            Items::Bytes(items) => {
                let v = value.serialize(ElementSerializer)?;
                items.push(u8::try_from(v).map_err(|_| ElementSerializer::out_of_range(&v))?);
            }
            Items::Vector(items) => {
                items.push(bf16::from_bits(value.serialize(ElementSerializer)?))
            }
            Items::Json(items) => {
                let ft = Some(&JSON);
                items.push(into_json(value.serialize(ValueSerializer { ft, depth })?)?);
            }
            Items::Values(types, items) => {
                let ft = match types {
                    [] => None,
                    [ft] => Some(ft),
                    types => match types.get(items.len()) {
                        Some(ft) => Some(ft),
                        None => return Err(invalid_length(types.len(), items.len() + 1)),
                    },
                };
                items.push(value.serialize(ValueSerializer { ft, depth })?);
            }
        }
        Ok(())
    }

    fn finish(self) -> SerResult {
        Ok(match self.items {
            Items::Bytes(items) => FieldValue::Bytes(items),
            Items::Vector(items) => FieldValue::Vector(items),
            Items::Json(items) => FieldValue::Json(Json::Array(items)),
            Items::Values(types, items) => {
                if types.len() > 1 && types.len() != items.len() {
                    return Err(invalid_length(types.len(), items.len()));
                }
                FieldValue::Array(items)
            }
        })
    }
}

fn invalid_length(expected: usize, got: usize) -> SerError {
    SerError::value(format!(
        "invalid array length, expected {expected}, got {got}"
    ))
}

/// Unwraps a value that was written with [`JSON`] as its type.
fn into_json(value: FieldValue) -> SerResult<Json> {
    match value {
        FieldValue::Json(value) => Ok(value),
        _ => Err(SerError::expected(&JSON, "another type")),
    }
}

struct MapWriter<'a> {
    entries: Entries<'a>,
    /// The key passed to `serialize_key`, until its value arrives.
    pending: Option<FieldKey>,
    /// Depth of the values.
    depth: usize,
}

enum Entries<'a> {
    Json(serde_json::Map<String, Json>),
    Values {
        types: &'a BTreeMap<FieldKey, FieldType>,
        wildcard: Option<(&'a FieldKey, &'a FieldType)>,
        values: BTreeMap<FieldKey, FieldValue>,
    },
}

impl<'a> MapWriter<'a> {
    fn value_type(&self, key: &FieldKey) -> Result<Option<&'a FieldType>, SchemaError> {
        match &self.entries {
            Entries::Json(_) => Ok(Some(&JSON)),
            Entries::Values {
                types, wildcard, ..
            } => map_value_type(types, *wildcard, key),
        }
    }

    fn write<T: ?Sized + Serialize>(&mut self, key: FieldKey, value: &T) -> SerResult<()> {
        let ft = self.value_type(&key)?;
        let depth = self.depth;
        let value = value.serialize(ValueSerializer { ft, depth })?;
        self.insert(key, value)
    }

    fn insert(&mut self, key: FieldKey, value: FieldValue) -> SerResult<()> {
        let duplicate =
            |key: &dyn fmt::Debug| SerError::value(format!("duplicate map key {}", Brief(key)));
        match &mut self.entries {
            Entries::Values { values, .. } => match values.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(value);
                }
                Entry::Occupied(entry) => return Err(duplicate(entry.key())),
            },
            Entries::Json(values) => {
                let FieldKey::Text(key) = key else {
                    let key = Brief(&key);
                    return Err(SerError::value(format!(
                        "JSON requires text map keys, got {key}"
                    )));
                };
                match values.entry(key) {
                    serde_json::map::Entry::Vacant(entry) => {
                        entry.insert(into_json(value)?);
                    }
                    serde_json::map::Entry::Occupied(entry) => return Err(duplicate(entry.key())),
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> SerResult {
        Ok(match self.entries {
            Entries::Json(values) => FieldValue::Json(Json::Object(values)),
            Entries::Values { types, values, .. } => {
                check_required_keys(types, &values)?;
                FieldValue::Map(values)
            }
        })
    }
}

/// `{variant: payload}`, serde's external representation of an enum variant
/// that carries fields.
struct VariantWriter<'a, W> {
    outer: MapWriter<'a>,
    key: FieldKey,
    payload: W,
}

impl<W> VariantWriter<'_, W> {
    fn finish(mut self, payload: impl FnOnce(W) -> SerResult) -> SerResult {
        self.outer.insert(self.key, payload(self.payload)?)?;
        self.outer.finish()
    }
}

macro_rules! impl_array_writer {
    ($($trait:ident::$method:ident),+) => {$(
        impl ser::$trait for ArrayWriter<'_> {
            type Ok = FieldValue;
            type Error = SerError;

            fn $method<T: ?Sized + Serialize>(&mut self, value: &T) -> SerResult<()> {
                self.write(value)
            }
            fn end(self) -> SerResult {
                self.finish()
            }
        }
    )+};
}

impl_array_writer!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field
);

impl ser::SerializeTupleVariant for VariantWriter<'_, ArrayWriter<'_>> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> SerResult<()> {
        self.payload.write(value)
    }
    fn end(self) -> SerResult {
        self.finish(ArrayWriter::finish)
    }
}

impl ser::SerializeMap for MapWriter<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> SerResult<()> {
        let depth = self.depth;
        let key = match key.serialize(KeySerializer { ft: None, depth })? {
            FieldValue::Text(key) => FieldKey::Text(key),
            FieldValue::Bytes(key) => FieldKey::Bytes(key),
            other => FieldKey::from_cbor(other.into())?,
        };
        self.pending = Some(key);
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> SerResult<()> {
        let key = self.pending.take().ok_or_else(value_before_key)?;
        self.write(key, value)
    }
    fn end(self) -> SerResult {
        self.finish()
    }
}

impl ser::SerializeStruct for MapWriter<'_> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> SerResult<()> {
        self.write(key.into(), value)
    }
    fn end(self) -> SerResult {
        self.finish()
    }
}

impl ser::SerializeStructVariant for VariantWriter<'_, MapWriter<'_>> {
    type Ok = FieldValue;
    type Error = SerError;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> SerResult<()> {
        self.payload.write(key.into(), value)
    }
    fn end(self) -> SerResult {
        self.finish(MapWriter::finish)
    }
}

/// Reads an element of `Bytes` or `Vector` as an integer. Going
/// through [`ValueSerializer`] costs several times as much per element.
struct ElementSerializer;

impl ElementSerializer {
    fn reject(kind: &str) -> SerError {
        SerError::value(format!("expected an integer element, got {kind}"))
    }

    fn out_of_range(v: &dyn fmt::Display) -> SerError {
        SerError::value(format!("array element {v} is out of range"))
    }
}

macro_rules! element_from {
    ($($method:ident($ty:ty))+) => {$(
        fn $method(self, v: $ty) -> SerResult<u16> {
            u16::try_from(v).map_err(|_| Self::out_of_range(&v))
        }
    )+};
}

impl ser::Serializer for ElementSerializer {
    type Ok = u16;
    type Error = SerError;
    type SerializeMap = ser::Impossible<u16, SerError>;
    type SerializeStruct = ser::Impossible<u16, SerError>;

    element_from! {
        serialize_i8(i8) serialize_i16(i16) serialize_i32(i32) serialize_i64(i64)
        serialize_i128(i128) serialize_u32(u32) serialize_u64(u64) serialize_u128(u128)
    }
    reject! { bool float text bytes null array variant }

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_u8(self, v: u8) -> SerResult<u16> {
        Ok(v.into())
    }
    fn serialize_u16(self, v: u16) -> SerResult<u16> {
        Ok(v)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> SerResult<u16> {
        value.serialize(self)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> SerResult<u16> {
        SerError::check_marker(name)?;
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> SerResult<u16> {
        SerError::check_marker(name)?;
        Err(Self::reject("variant"))
    }
    fn serialize_map(self, _: Option<usize>) -> SerResult<Self::SerializeMap> {
        Err(Self::reject("map"))
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> SerResult<Self::SerializeStruct> {
        SerError::check_marker(name)?;
        Err(Self::reject("map"))
    }
}

// ---------------------------------------------------------------------------
// Deserialization: Document / FieldValue -> T: DeserializeOwned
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
    check_required_fields(schema, &fields)?;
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
    T::deserialize(ValueDeserializer(value))
        .map_err(|err| SchemaError::FieldValue(format!("Failed to deserialize: {err}")))
}

/// Reads `$value` with cbor2's own decoder, for the parts of its protocol that
/// only it implements.
macro_rules! via_cbor {
    ($value:expr, $method:ident($($arg:expr),+)) => {{
        let bytes = cbor2::to_vec($value).map_err(de::Error::custom)?;
        de::Deserializer::$method(
            &mut cbor2::de::Deserializer::from_reader(&bytes[..]),
            $($arg),+
        )
        .map_err(de::Error::custom)
    }};
}

/// Reads a whole document as a map from field names to values.
struct DocDeserializer<'a> {
    entries: Vec<(&'a str, FieldValue)>,
}

impl DocDeserializer<'_> {
    fn into_value(self) -> ValueDeserializer {
        let entries = self.entries.into_iter();
        ValueDeserializer(FieldValue::Map(
            entries.map(|(name, value)| (name.into(), value)).collect(),
        ))
    }
}

impl<'de> de::Deserializer<'de> for DocDeserializer<'_> {
    type Error = DeError;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        let entries = self.entries.into_iter();
        visitor.visit_map(MapDeserializer::new(
            entries.map(|(name, value)| (name, ValueDeserializer(value))),
        ))
    }
    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_some(self)
    }
    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if is_cbor2_marker(name) {
            return self.into_value().deserialize_newtype_struct(name, visitor);
        }
        visitor.visit_newtype_struct(self)
    }
    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if is_cbor2_marker(name) {
            return self.into_value().deserialize_struct(name, fields, visitor);
        }
        self.deserialize_any(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map enum
        identifier ignored_any
    }
}

/// Reads one value. `Json` is opened one level at a time, so it follows the
/// same rules as the native variants.
struct ValueDeserializer(FieldValue);

impl IntoDeserializer<'_, DeError> for ValueDeserializer {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

/// The elements of a sequence, each turned into a deserializer by `F`. Serde's
/// `SeqDeserializer` is twice as slow here in a size-optimized build.
struct Elements<T, F>(std::vec::IntoIter<T>, F);

impl<'de, T, F, D> de::SeqAccess<'de> for Elements<T, F>
where
    F: Fn(T) -> D,
    D: de::Deserializer<'de, Error = DeError>,
{
    type Error = DeError;

    fn next_element_seed<S: de::DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, DeError> {
        match self.0.next() {
            Some(value) => seed.deserialize((self.1)(value)).map(Some),
            None => Ok(None),
        }
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

fn visit_seq<'de, V, T, D>(
    visitor: V,
    items: Vec<T>,
    element: impl Fn(T) -> D,
) -> Result<V::Value, DeError>
where
    V: de::Visitor<'de>,
    D: de::Deserializer<'de, Error = DeError>,
{
    let mut items = Elements(items.into_iter(), element);
    let value = visitor.visit_seq(&mut items)?;
    // As in the CBOR decoder, a fixed-size visitor must consume the sequence.
    if items.0.len() != 0 {
        return Err(de::Error::custom("unconsumed sequence elements"));
    }
    Ok(value)
}

type MapEntries<'de, I> = MapDeserializer<'de, I, DeError>;

fn field_entries<'de>(
    map: BTreeMap<FieldKey, FieldValue>,
) -> MapEntries<'de, impl Iterator<Item = (ValueDeserializer, ValueDeserializer)>> {
    MapDeserializer::new(
        map.into_iter()
            .map(|(k, v)| (ValueDeserializer(k.into()), ValueDeserializer(v))),
    )
}

fn json_entries<'de>(
    map: serde_json::Map<String, Json>,
) -> MapEntries<'de, impl Iterator<Item = (ValueDeserializer, ValueDeserializer)>> {
    MapDeserializer::new(map.into_iter().map(|(k, v)| {
        (
            ValueDeserializer(FieldValue::Text(k)),
            ValueDeserializer(FieldValue::Json(v)),
        )
    }))
}

/// Serde visitors accept extra representations, such as UTF-8 bytes for a
/// `String`. A typed read must still match the CBOR major type.
macro_rules! typed_reads {
    ($($expected:literal: $accepts:pat => $($method:ident)+;)+) => {$($(
        fn $method<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
            match &self.0 {
                $accepts => self.deserialize_any(visitor),
                _ => Err(de::Error::custom(concat!("expected ", $expected))),
            }
        }
    )+)+};
}

impl<'de> de::Deserializer<'de> for ValueDeserializer {
    type Error = DeError;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.0 {
            FieldValue::Null | FieldValue::Json(Json::Null) => visitor.visit_unit(),
            FieldValue::Bool(v) | FieldValue::Json(Json::Bool(v)) => visitor.visit_bool(v),
            FieldValue::U64(v) => visitor.visit_u64(v),
            FieldValue::I64(v) => match u64::try_from(v) {
                Ok(v) => visitor.visit_u64(v),
                Err(_) => visitor.visit_i64(v),
            },
            FieldValue::F64(v) if v.is_nan() => Err(de::Error::custom("cannot read NaN F64")),
            FieldValue::F64(v) => visitor.visit_f64(v),
            FieldValue::F32(v) => {
                ValueDeserializer(FieldValue::F64(v.into())).deserialize_any(visitor)
            }
            FieldValue::Json(Json::Number(v)) => {
                v.deserialize_any(visitor).map_err(de::Error::custom)
            }
            // Not `visit_byte_buf`: `candid` and `ic_principal` visitors
            // reserve it for Candid's own framing, as cbor2 also respects.
            FieldValue::Bytes(v) => visitor.visit_bytes(&v),
            FieldValue::Text(v) | FieldValue::Json(Json::String(v)) => visitor.visit_string(v),
            FieldValue::Vector(v) => visit_seq(visitor, v, |v| {
                ValueDeserializer(FieldValue::U64(v.to_bits().into()))
            }),
            FieldValue::Array(v) => visit_seq(visitor, v, ValueDeserializer),
            FieldValue::Json(Json::Array(v)) => {
                visit_seq(visitor, v, |v| ValueDeserializer(FieldValue::Json(v)))
            }
            FieldValue::Map(v) => visitor.visit_map(field_entries(v)),
            FieldValue::Json(Json::Object(v)) => visitor.visit_map(json_entries(v)),
        }
    }
    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.0 {
            FieldValue::Null | FieldValue::Json(Json::Null) => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }
    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if is_cbor2_marker(name) {
            return via_cbor!(&self.0, deserialize_newtype_struct(name, visitor));
        }
        visitor.visit_newtype_struct(self)
    }
    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if is_cbor2_marker(name) {
            return via_cbor!(&self.0, deserialize_struct(name, fields, visitor));
        }
        self.deserialize_map(visitor)
    }
    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if is_cbor2_marker(name) {
            return via_cbor!(&self.0, deserialize_enum(name, variants, visitor));
        }
        match self.0 {
            FieldValue::Text(v) | FieldValue::Json(Json::String(v)) => {
                visitor.visit_enum(v.into_deserializer())
            }
            FieldValue::Map(v) if v.len() == 1 => {
                visitor.visit_enum(MapAccessDeserializer::new(field_entries(v)))
            }
            FieldValue::Json(Json::Object(v)) if v.len() == 1 => {
                visitor.visit_enum(MapAccessDeserializer::new(json_entries(v)))
            }
            FieldValue::Map(_) | FieldValue::Json(Json::Object(_)) => {
                Err(de::Error::custom("expected enum map with one entry"))
            }
            _ => self.deserialize_any(visitor),
        }
    }
    fn deserialize_seq<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.0 {
            // Bridges byte strings into serde sequences (`Vec<u8>`,
            // `[u8; N]`), as cbor2's decoder does.
            FieldValue::Bytes(v) => visit_seq(visitor, v, ByteDeserializer),
            _ => self.deserialize_any(visitor),
        }
    }
    fn deserialize_tuple<V: de::Visitor<'de>>(
        self,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_tuple_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_str<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.0 {
            FieldValue::Text(v) | FieldValue::Json(Json::String(v)) => visitor.visit_str(&v),
            _ => Err(de::Error::custom("expected text")),
        }
    }
    fn deserialize_byte_buf<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.0 {
            FieldValue::Bytes(v) => visitor.visit_byte_buf(v),
            _ => self.deserialize_bytes(visitor),
        }
    }
    fn deserialize_identifier<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        if matches!(self.0, FieldValue::U64(_) | FieldValue::I64(_)) {
            // cbor2 reports integer keys of a named struct as unknown fields;
            // Serde's derived visitor would take them as field positions.
            return via_cbor!(&self.0, deserialize_identifier(visitor));
        }
        self.deserialize_any(visitor)
    }

    typed_reads! {
        "text": FieldValue::Text(_) | FieldValue::Json(Json::String(_)) => deserialize_string;
        // JSON has a single number type: `1.0` may arrive as `1`.
        "float": FieldValue::F32(_) | FieldValue::F64(_) | FieldValue::Json(Json::Number(_))
            => deserialize_f32 deserialize_f64;
        "bytes or array": FieldValue::Bytes(_)
            | FieldValue::Array(_)
            | FieldValue::Vector(_)
            | FieldValue::Json(Json::Array(_)) => deserialize_bytes;
        "map": FieldValue::Map(_) | FieldValue::Json(Json::Object(_)) => deserialize_map;
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 char unit unit_struct ignored_any
    }
}

/// One byte of a `Bytes` value read as a sequence.
struct ByteDeserializer(u8);

impl<'de> de::Deserializer<'de> for ByteDeserializer {
    type Error = DeError;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_u8(self.0)
    }
    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_some(self)
    }
    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        visitor.visit_newtype_struct(self)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
        enum identifier ignored_any
    }
}
