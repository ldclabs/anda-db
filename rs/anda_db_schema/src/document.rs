//! [`Document`] and [`DocumentOwned`] — the runtime and on-disk
//! representations of an Anda DB document.
use serde::{
    Deserialize, Serialize,
    de::{self, DeserializeOwned},
    ser::SerializeMap,
};
use std::{collections::btree_map::Entry, fmt, sync::Arc};

use super::{
    FieldType, Fv, IndexedFieldValues, Schema, SchemaError, bf16,
    field::{vector_from_le_bytes, vector_to_le_bytes},
};

/// The unique identifier for a document within a collection.
///
/// Document IDs are 64-bit unsigned integers stored under the reserved
/// `_id` field with [`FieldEntry::idx`](crate::FieldEntry::idx) `== 0`.
pub type DocumentId = u64;

/// A single Anda DB document together with its [`Schema`].
///
/// `Document` keeps an [`Arc<Schema>`] reference so that field accessors
/// and mutators can validate and translate field names into stable on-disk
/// indexes. Use [`Document::new`] to start an empty document, or one of
/// the `try_from_*` constructors to build one from existing data.
///
/// `Document` is [`Serialize`] but not [`Deserialize`]: in order to be
/// loaded back from storage you must combine a [`DocumentOwned`] with a
/// `Schema`, see [`Document::try_from_doc`].
#[derive(Clone, Debug)]
pub struct Document {
    /// Field values indexed by their stable schema-assigned `idx`.
    fields: IndexedFieldValues,
    /// Reference to the schema that defines the document structure.
    schema: Arc<Schema>,
}

/// A standalone document without an attached [`Schema`].
///
/// `DocumentOwned` is the on-disk and over-the-wire representation: it
/// carries only the field values keyed by `idx`. To validate or to access
/// fields by name, pair it with a `Schema` via
/// [`Document::try_from_doc`].
///
/// The serialized layout is `{ "f": IndexedFieldValues }`. The single key
/// `f` is intentionally short to keep records compact. In CBOR, a field that
/// holds a `Vector` is a byte string of little-endian bf16 values; only the
/// schema tells it apart from `Bytes`, so read stored documents with
/// [`DocumentOwned::from_stored`] or pass them to [`Document::try_from_doc`].
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DocumentOwned {
    /// Field values indexed by their stable schema-assigned `idx`.
    /// The `_id` field (`idx == 0`) is required.
    #[serde(
        rename = "f",
        serialize_with = "serialize_fields",
        deserialize_with = "crate::value_serde::unique_map"
    )]
    pub fields: IndexedFieldValues,
}

impl DocumentOwned {
    /// Decodes a stored document whose fields are described by `schema`.
    ///
    /// The result is the same as deserializing `DocumentOwned` from the CBOR
    /// bytes, except that a field declared as a `Vector` holds one instead of
    /// its stored form: a byte string, or an array of integers in documents
    /// written before vectors were packed. Nothing is validated: pass the
    /// result to [`Document::try_from_doc`].
    pub fn from_stored(schema: &Schema, bytes: &[u8]) -> Result<Self, cbor2::de::Error> {
        let is_vector = |ft: &FieldType| matches!(ft, FieldType::Vector);
        let vectors: Vec<usize> = schema
            .iter()
            .filter(|field| match field.r#type() {
                FieldType::Option(ft) => is_vector(ft),
                ft => is_vector(ft),
            })
            .map(|field| field.idx())
            .collect();
        if !vectors.is_empty() {
            let mut input = cbor2::de::Deserializer::from_slice(bytes);
            let doc = de::DeserializeSeed::deserialize(StoredDocument(&vectors), &mut input);
            if doc.is_ok() {
                return doc;
            }
        }
        // Also the way out for a `Vector` field that holds something else,
        // which is for the schema validation to report.
        cbor2::from_slice(bytes)
    }
}

/// Reads a [`DocumentOwned`], given the indexes of its `Vector` fields.
struct StoredDocument<'a>(&'a [usize]);

impl<'de> de::DeserializeSeed<'de> for StoredDocument<'_> {
    type Value = DocumentOwned;

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<DocumentOwned, D::Error> {
        input.deserialize_map(self)
    }
}

impl<'de> de::Visitor<'de> for StoredDocument<'_> {
    type Value = DocumentOwned;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a stored document")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut access: A) -> Result<DocumentOwned, A::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier)]
        enum Key {
            #[serde(rename = "f")]
            Fields,
            #[serde(other)]
            Unknown,
        }

        let mut fields = None;
        while let Some(key) = access.next_key()? {
            match key {
                Key::Fields if fields.is_some() => return Err(de::Error::duplicate_field("f")),
                Key::Fields => fields = Some(access.next_value_seed(StoredFields(self.0))?),
                Key::Unknown => {
                    access.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        let fields = fields.ok_or_else(|| de::Error::missing_field("f"))?;
        Ok(DocumentOwned { fields })
    }
}

struct StoredFields<'a>(&'a [usize]);

impl<'de> de::DeserializeSeed<'de> for StoredFields<'_> {
    type Value = IndexedFieldValues;

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<Self::Value, D::Error> {
        input.deserialize_map(self)
    }
}

impl<'de> de::Visitor<'de> for StoredFields<'_> {
    type Value = IndexedFieldValues;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map with unique keys")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut fields = IndexedFieldValues::new();
        while let Some(idx) = access.next_key()? {
            let Entry::Vacant(entry) = fields.entry(idx) else {
                return Err(de::Error::custom("duplicate map key"));
            };
            entry.insert(if self.0.contains(&idx) {
                access.next_value_seed(StoredVector)?
            } else {
                access.next_value()?
            });
        }
        Ok(fields)
    }
}

/// Writes the fields of a stored document. A `Vector` becomes a byte string,
/// which is a third smaller than an array of integers and is copied instead of
/// being encoded and decoded one component at a time.
///
/// Human-readable formats have no byte strings and keep the array.
fn serialize_fields<S>(fields: &IndexedFieldValues, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if serializer.is_human_readable() {
        return fields.serialize(serializer);
    }
    let mut map = serializer.serialize_map(Some(fields.len()))?;
    for (idx, value) in fields {
        match value {
            Fv::Vector(vector) => map.serialize_entry(idx, &PackedVector(vector))?,
            value => map.serialize_entry(idx, value)?,
        }
    }
    map.end()
}

struct PackedVector<'a>(&'a [bf16]);

impl Serialize for PackedVector<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&vector_to_le_bytes(self.0))
    }
}

/// Reads a `Vector` field: a byte string, an array of bit patterns, or null.
struct StoredVector;

impl<'de> de::DeserializeSeed<'de> for StoredVector {
    type Value = Fv;

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<Fv, D::Error> {
        input.deserialize_any(self)
    }
}

impl<'de> de::Visitor<'de> for StoredVector {
    type Value = Fv;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a stored vector")
    }

    fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Fv, E> {
        vector_from_le_bytes(bytes)
            .map(Fv::Vector)
            .ok_or_else(|| E::invalid_length(bytes.len(), &self))
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut access: A) -> Result<Fv, A::Error> {
        let mut vector = Vec::with_capacity(access.size_hint().unwrap_or(0).min(4096));
        while let Some(component) = access.next_element_seed(StoredComponent)? {
            vector.push(component);
        }
        Ok(Fv::Vector(vector))
    }

    fn visit_unit<E>(self) -> Result<Fv, E> {
        Ok(Fv::Null)
    }

    fn visit_none<E>(self) -> Result<Fv, E> {
        Ok(Fv::Null)
    }
}

/// A legacy array holds plain integers. Asking cbor2 for a `u16` would
/// silently strip tags that generic `FieldValue` decoding rejects.
struct StoredComponent;

impl<'de> de::DeserializeSeed<'de> for StoredComponent {
    type Value = bf16;

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<bf16, D::Error> {
        input.deserialize_any(self)
    }
}

impl<'de> de::Visitor<'de> for StoredComponent {
    type Value = bf16;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a bf16 bit pattern")
    }

    fn visit_u64<E: de::Error>(self, bits: u64) -> Result<bf16, E> {
        u16::try_from(bits).map(bf16::from_bits).map_err(E::custom)
    }
}

#[derive(Clone, Debug, Serialize)]
struct DocumentRef<'a> {
    #[serde(rename = "f", serialize_with = "serialize_fields")]
    pub fields: &'a IndexedFieldValues,
}

impl From<Document> for DocumentOwned {
    /// Converts a Document to DocumentOwned.
    ///
    /// # Arguments
    /// * `doc` - The Document to convert
    ///
    /// # Returns
    /// A new DocumentOwned containing the fields from the Document
    fn from(doc: Document) -> Self {
        Self { fields: doc.fields }
    }
}

impl Document {
    /// The schema that maps this document's stored field numbers to names.
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Creates a new Document with the specified schema and ID.
    ///
    /// # Arguments
    /// * `schema` - The schema that defines the document structure
    /// * `id` - The unique identifier for the document
    ///
    /// # Returns
    /// A new Document instance
    pub fn new(schema: Arc<Schema>) -> Self {
        Self {
            fields: IndexedFieldValues::new(),
            schema,
        }
    }

    /// Creates a Document from a DocumentOwned, validating against the schema.
    ///
    /// Values stored under an index the schema does not declare are dropped
    /// instead of failing validation: [`Schema::upgrade_with`] allows field
    /// removal and never reuses removed indexes, so such values can only be
    /// stale data written under an older schema. They disappear from storage
    /// the next time the document is rewritten. Entries of removed keys of a
    /// *nested* (non-wildcard) map are dropped the same way.
    ///
    /// Generic (schema-less) deserialization cannot restore the declared
    /// variant of every value: a non-negative `I64` reads back as `U64` and
    /// an `F32` reads back as `F64`, a `Vector` reads back as `Bytes` (or, in
    /// older documents, as an array of U64 bf16 bit patterns) and a `Json`
    /// payload as its plain map, array or primitive shape. Such read-back shapes are normalized into the
    /// canonical variant here, so that index maintenance and field accessors
    /// always observe the declared variant.
    ///
    /// # Arguments
    /// * `schema` - The schema to validate against
    /// * `doc` - The DocumentOwned to convert
    ///
    /// # Returns
    /// * `Result<Self, SchemaError>` - The validated Document or an error
    pub fn try_from_doc(schema: Arc<Schema>, mut doc: DocumentOwned) -> Result<Self, SchemaError> {
        Self::drop_retired_fields(&schema, &mut doc.fields)?;
        Self::normalize_fields(&schema, &mut doc.fields)?;

        Ok(Self {
            fields: doc.fields,
            schema,
        })
    }

    /// Drops values stored under indexes of since-removed fields, and
    /// rejects values under indexes this schema lineage never allocated.
    ///
    /// Removed-field leftovers are the only legitimate source of undeclared
    /// indexes *below* the allocation watermark ([`Schema::upgrade_with`]
    /// never reuses them), so those are safe to discard silently. An index at
    /// or above the watermark means the bytes belong to a different schema
    /// lineage — corrupt data, the wrong collection, or a newer writer — and
    /// silently deleting such data on the next rewrite would be destructive.
    ///
    /// A legacy lineage without a watermark (see
    /// [`Schema::has_allocation_watermark`]) cannot tell the two apart, so
    /// it keeps the pre-watermark behaviour: every undeclared index is
    /// dropped.
    fn drop_retired_fields(
        schema: &Schema,
        fields: &mut IndexedFieldValues,
    ) -> Result<(), SchemaError> {
        if schema.has_allocation_watermark() {
            let allocated_end = schema.allocated_idx_end();
            if let Some(idx) = fields.keys().find(|idx| **idx >= allocated_end) {
                return Err(SchemaError::Validation(format!(
                    "document contains field index {idx} that this schema \
                     (allocation watermark {allocated_end}) never declared; \
                     refusing to silently drop foreign or corrupt data"
                )));
            }
        }
        fields.retain(|idx, _| schema.contains_idx(*idx));
        Ok(())
    }

    /// Prepares freshly deserialized values for validation: entries of
    /// removed *nested* struct fields are dropped — the one-level-down
    /// analogue of [`Document::drop_retired_fields`] — and read-back value
    /// shapes are folded into the schema's canonical variants. See
    /// [`Document::try_from_doc`].
    fn normalize_fields(
        schema: &Schema,
        fields: &mut IndexedFieldValues,
    ) -> Result<(), SchemaError> {
        for field in schema.iter() {
            if let Some(value) = fields.get_mut(&field.idx()) {
                *value = field
                    .prepare_read(std::mem::replace(value, Fv::Null))
                    .map_err(|err| {
                        SchemaError::FieldValue(format!(
                            "field {:?} is invalid, error: {}",
                            field.name(),
                            err.detail()
                        ))
                    })?;
            } else if field.required() {
                return Err(SchemaError::Validation(format!(
                    "field {:?} is required",
                    field.name()
                )));
            }
        }
        Ok(())
    }

    /// Creates a Document by serializing and validating a value against the schema.
    ///
    /// # Arguments
    /// * `schema` - The schema to validate against
    /// * `doc` - The value to serialize into a document
    ///
    /// # Returns
    /// * `Result<Self, SchemaError>` - The validated document or an error
    ///
    /// # Type Parameters
    /// * `T` - The type of the value to serialize
    pub fn try_from<T>(schema: Arc<Schema>, doc: &T) -> Result<Self, SchemaError>
    where
        T: Serialize,
    {
        let fields = crate::doc_serde::serialize_document(&schema, doc)?;
        Ok(Self { fields, schema })
    }

    /// Deserializes the document into the specified type directly from its
    /// stored [`FieldValue`] entries without an intermediate CBOR buffer,
    /// preserving CBOR (`is_human_readable() == false`) semantics including
    /// byte-string to sequence bridging (`Vec<u8>` / `[u8; N]`).
    ///
    /// # Returns
    /// * `Result<T, SchemaError>` - The deserialized value or an error
    ///
    /// # Type Parameters
    /// * `T` - The type to deserialize the document to
    pub fn try_into<T>(self) -> Result<T, SchemaError>
    where
        T: DeserializeOwned,
    {
        crate::doc_serde::deserialize_document(&self.schema, self.fields)
    }

    /// Gets the document's unique identifier.
    ///
    /// Returns `0` when the `_id` field has not been set yet. Collections
    /// assign ids starting from `1`, so `0` doubles as the "unassigned"
    /// sentinel; use [`Document::try_id`] to distinguish the two explicitly.
    ///
    /// # Returns
    /// The document's ID, or `0` if unset.
    pub fn id(&self) -> DocumentId {
        self.try_id().unwrap_or(0)
    }

    /// Gets the document's unique identifier, or `None` when the `_id` field
    /// has not been set.
    pub fn try_id(&self) -> Option<DocumentId> {
        match self.fields.get(&0) {
            Some(Fv::U64(id)) => Some(*id),
            _ => None,
        }
    }

    /// Sets the document's unique identifier.
    pub fn set_id(&mut self, id: DocumentId) -> &mut Self {
        self.fields.insert(0, Fv::U64(id));
        self
    }

    /// Gets the fields of the document.
    pub fn fields(&self) -> &IndexedFieldValues {
        &self.fields
    }

    /// Gets a field value by name.
    ///
    /// # Arguments
    /// * `name` - The name of the field to retrieve
    ///
    /// # Returns
    /// * `Option<&Fv>` - The field value or None if not found
    pub fn get_field(&self, name: &str) -> Option<&Fv> {
        if let Some(field) = self.schema.get_field(name) {
            self.fields.get(&field.idx())
        } else {
            None
        }
    }

    /// Gets a field value by name or returns an error if it doesn't exist.
    ///
    /// # Arguments
    /// * `name` - The name of the field to retrieve
    ///
    /// # Returns
    /// * `Result<&Fv, SchemaError>` - The field value or an error if not found
    pub fn get_field_or_err(&self, name: &str) -> Result<&Fv, SchemaError> {
        let field = self.schema.get_field_or_err(name)?;
        self.fields.get(&field.idx()).ok_or_else(|| {
            SchemaError::Validation(format!(
                "field {name:?} at {} not found in document",
                field.idx()
            ))
        })
    }

    /// Sets a field value by name.
    ///
    /// The value goes through [`FieldEntry::coerce`](crate::FieldEntry::coerce)
    /// — the same CBOR coercion [`Document::try_from`] applies when a
    /// document is created — so a field accepts the same shapes whether it
    /// is written or updated: a `Bytes` field takes an array of `0..=255`,
    /// a float field takes an integer, an `I64` field takes a non-negative
    /// `U64`, a `Vector` field takes an array of bf16 bit patterns, and so
    /// on. The stored value is always the field's canonical variant.
    ///
    /// # Arguments
    /// * `name` - The name of the field to set
    /// * `value` - The value to store
    ///
    /// # Returns
    /// * `Result<(), SchemaError>` - Success or an error
    pub fn set_field(&mut self, name: &str, value: Fv) -> Result<&mut Self, SchemaError> {
        let field = self.schema.get_field_or_err(name)?;
        let value = field.coerce(value)?;
        self.fields.insert(field.idx(), value);
        Ok(self)
    }

    /// Removes a field value by name.
    ///
    /// # Arguments
    /// * `name` - The name of the field to remove
    ///
    /// # Returns
    /// * `Option<Fv>` - The removed field value or None if not found
    pub fn remove_field(&mut self, name: &str) -> Option<Fv> {
        if let Some(field) = self.schema.get_field(name) {
            return self.fields.remove(&field.idx());
        }
        None
    }

    /// Gets a field value by name and deserializes it to the specified type.
    ///
    /// # Arguments
    /// * `name` - The name of the field to retrieve
    ///
    /// # Returns
    /// * `Result<T, SchemaError>` - The deserialized value or an error
    ///
    /// # Type Parameters
    /// * `T` - The type to deserialize the field value to
    pub fn get_field_as<T>(&self, name: &str) -> Result<T, SchemaError>
    where
        T: DeserializeOwned,
    {
        self.get_field_or_err(name)?.deserialized()
    }

    /// Sets a field value by serializing the provided value.
    ///
    /// # Arguments
    /// * `name` - The name of the field to set
    /// * `value` - The value to serialize and store
    ///
    /// # Returns
    /// * `Result<(), SchemaError>` - Success or an error
    ///
    /// # Type Parameters
    /// * `T` - The type of the value to serialize
    pub fn set_field_as<T>(&mut self, name: &str, value: &T) -> Result<&mut Self, SchemaError>
    where
        T: Serialize,
    {
        let field = self.schema.get_field_or_err(name)?;
        let value = Fv::serialized(value, Some(field.r#type()))?;
        // Typed extraction already checked the shape, as in try_from.
        value.validate_complexity().map_err(|err| {
            SchemaError::FieldValue(format!(
                "field {name:?} is invalid, error: {}",
                err.detail()
            ))
        })?;
        self.fields.insert(field.idx(), value);
        Ok(self)
    }

    /// Updates the document with values from a DocumentOwned.
    ///
    /// Values stored under indexes of since-removed fields are dropped,
    /// values under never-allocated indexes are rejected, and read-back
    /// value shapes are normalized into their canonical variants, mirroring
    /// [`Document::try_from_doc`].
    ///
    /// # Arguments
    /// * `doc` - The DocumentOwned containing the new values
    ///
    /// # Returns
    /// * `Result<(), SchemaError>` - Success or an error
    pub fn set_doc(&mut self, mut doc: DocumentOwned) -> Result<(), SchemaError> {
        Self::drop_retired_fields(&self.schema, &mut doc.fields)?;
        Self::normalize_fields(&self.schema, &mut doc.fields)?;
        self.fields = doc.fields;

        Ok(())
    }
}

impl Serialize for Document {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let doc = DocumentRef {
            fields: &self.fields,
        };
        doc.serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AndaDBSchema, Fe, FieldKey, FieldTyped, Ft, Fv, Json, Resource, Vector, bf16,
        vector_from_f32,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, Serialize, Deserialize, PartialEq, AndaDBSchema)]
    struct TestUser {
        _id: u64,
        /// User's display name
        name: String,
        /// User's age in years
        age: u64,
        /// Whether the user account is active
        active: Option<bool>,
        /// User tags for categorization
        tags: Option<Vec<String>>,
        /// User metadata with creation and update timestamps
        meta: Option<BTreeMap<String, u64>>,
        /// Optional profile picture resource
        picture: Option<Resource>,
    }

    #[test]
    fn test_document_with_id() {
        let schema = Arc::new(TestUser::schema().unwrap());
        let id = 99u64;
        println!("Schema: {schema:#?}");
        // Schema: Schema {
        //     idx: {
        //         0,
        //         1,
        //         2,
        //         3,
        //         4,
        //         5,
        //         6,
        //     },
        //     fields: {
        //         "_id": FieldEntry {
        //             name: "_id",
        //             description: "\"_id\" is a u64 field, used as an internal unique identifier",
        //             type: U64,
        //             unique: true,
        //             idx: 0,
        //         },
        //         "active": FieldEntry {
        //             name: "active",
        //             description: "Whether the user account is active",
        //             type: Option(Bool),
        //             unique: false,
        //             idx: 3,
        //         },
        //         "age": FieldEntry {
        //             name: "age",
        //             description: "User's age in years",
        //             type: U64,
        //             unique: false,
        //             idx: 2,
        //         },
        //         "meta": FieldEntry {
        //             name: "meta",
        //             description: "User metadata with creation and update timestamps",
        //             type: Option(Map({"*": U64})),
        //             unique: false,
        //             idx: 5,
        //         },
        //         "name": FieldEntry {
        //             name: "name",
        //             description: "User's display name",
        //             type: Text,
        //             unique: false,
        //             idx: 1,
        //         },
        //         "picture": FieldEntry {
        //             name: "picture",
        //             description: "Optional profile picture resource",
        //             type: Option(Map({"b": Option(Bytes), "d": Option(Text), "h": Option(Bytes), "m": Option(Text), "n": Option(Text), "s": Option(U64), "t": Text, "u": Option(Text)})),
        //             unique: false,
        //             idx: 6,
        //         },
        //         "tags": FieldEntry {
        //             name: "tags",
        //             description: "User tags for categorization",
        //             type: Option(Array([Text])),
        //             unique: false,
        //             idx: 4,
        //         },
        //     },
        // }

        let mut doc = Document::new(schema);
        assert!(doc.fields.is_empty());
        assert_eq!(doc.id(), 0);
        doc.set_id(id);
        assert_eq!(doc.id(), id);
    }

    #[test]
    fn test_document_try_from_doc() {
        let schema = Arc::new(TestUser::schema().unwrap());
        let id = 99u64;

        // 创建有效的字段值
        let mut fields = IndexedFieldValues::new();
        fields.insert(1, Fv::Text("John Doe".to_string()));
        fields.insert(2, Fv::U64(30));

        let mut owned_doc = DocumentOwned { fields };

        assert!(Document::try_from_doc(schema.clone(), owned_doc.clone()).is_err());
        owned_doc.fields.insert(0, Fv::U64(id));

        let doc = Document::try_from_doc(schema.clone(), owned_doc).unwrap();
        assert_eq!(doc.id(), id);
        assert_eq!(doc.fields.len(), 3);
        assert_eq!(doc.get_field("age").unwrap(), &Fv::U64(30));
    }

    #[test]
    fn test_document_try_from() {
        let schema = Arc::new(TestUser::schema().unwrap());

        let test_user = TestUser {
            _id: 99,
            name: "John Doe".to_string(),
            age: 30,
            active: Some(true),
            tags: Some(vec!["user".to_string(), "admin".to_string()]),
            meta: Some(BTreeMap::from([
                ("created".to_string(), 1625097600),
                ("updated".to_string(), 1625097600),
            ])),
            picture: None,
        };

        let doc = Document::try_from(schema.clone(), &test_user).unwrap();

        assert_eq!(doc.id(), 99);
        assert_eq!(
            doc.get_field("name").unwrap(),
            &Fv::Text("John Doe".to_string())
        );
        assert_eq!(doc.get_field("age").unwrap(), &Fv::U64(30));
        assert_eq!(doc.get_field("active").unwrap(), &Fv::Bool(true));

        // 检查数组字段
        if let Fv::Array(tags) = doc.get_field("tags").unwrap() {
            assert_eq!(tags.len(), 2);
            assert_eq!(tags[0], Fv::Text("user".to_string()));
            assert_eq!(tags[1], Fv::Text("admin".to_string()));
        } else {
            panic!("Expected Array field");
        }

        // 检查映射字段
        if let Fv::Map(meta) = doc.get_field("meta").unwrap() {
            assert_eq!(meta.len(), 2);
            assert_eq!(meta.get(&"created".into()).unwrap(), &Fv::U64(1625097600));
            assert_eq!(meta.get(&"updated".into()).unwrap(), &Fv::U64(1625097600));
        } else {
            panic!("Expected Map field");
        }
    }

    #[test]
    fn test_document_try_as() {
        let schema = Arc::new(TestUser::schema().unwrap());

        let test_user = TestUser {
            _id: 99,
            name: "John Doe".to_string(),
            age: 30,
            active: Some(true),
            tags: Some(vec!["user".to_string(), "admin".to_string()]),
            meta: Some(BTreeMap::from([
                ("created".to_string(), 1625097600),
                ("updated".to_string(), 1625097600),
            ])),
            picture: None,
        };

        let doc = Document::try_from(schema.clone(), &test_user).unwrap();

        // 测试反序列化回原始结构体
        let deserialized: TestUser = doc.try_into().unwrap();

        assert_eq!(deserialized, test_user);
    }

    #[test]
    fn test_document_get_set_field() {
        let schema = Arc::new(TestUser::schema().unwrap());
        let mut doc = Document::new(schema.clone());

        // 测试设置字段
        doc.set_field("name", Fv::Text("John Doe".to_string()))
            .unwrap()
            .set_field("age", Fv::U64(30))
            .unwrap();

        // 测试获取字段
        assert_eq!(
            doc.get_field("name").unwrap(),
            &Fv::Text("John Doe".to_string())
        );
        assert_eq!(doc.get_field("age").unwrap(), &Fv::U64(30));

        // 测试设置不存在的字段
        assert!(
            doc.set_field("unknown", Fv::Text("value".to_string()))
                .is_err()
        );

        // 测试获取不存在的字段
        assert!(doc.get_field("unknown").is_none());
    }

    #[test]
    fn test_document_get_set_field_as() {
        let schema = Arc::new(TestUser::schema().unwrap());

        let mut doc = Document::new(schema.clone());

        // 测试设置字段（使用序列化）
        doc.set_field_as("name", &"John Doe".to_string()).unwrap();
        doc.set_field_as("age", &30u64).unwrap();
        doc.set_field_as("active", &true).unwrap();

        // 测试获取字段（使用反序列化）
        let name: String = doc.get_field_as("name").unwrap();
        let age: u64 = doc.get_field_as("age").unwrap();
        let active: bool = doc.get_field_as("active").unwrap();

        assert_eq!(name, "John Doe");
        assert_eq!(age, 30);
        assert!(active);

        // 测试设置不存在的字段
        assert!(doc.set_field_as("unknown", &"value".to_string()).is_err());

        // 测试获取不存在的字段
        let result: Result<String, _> = doc.get_field_as("unknown");
        assert!(result.is_err());
    }

    #[test]
    fn test_document_set_doc() {
        let schema = Arc::new(TestUser::schema().unwrap());

        let mut doc = Document::new(schema.clone());

        // 创建有效的字段值
        let mut fields = IndexedFieldValues::new();
        fields.insert(1, Fv::Text("John Doe".to_string())); // name
        fields.insert(2, Fv::U64(30)); // age

        let mut owned_doc = DocumentOwned { fields };

        assert!(doc.set_doc(owned_doc.clone()).is_err());
        owned_doc.fields.insert(
            0,
            Fv::U64(99), // id
        ); // id
        doc.set_doc(owned_doc).unwrap();

        // 验证文档是否正确设置
        assert_eq!(doc.id(), 99);
        assert_eq!(doc.fields.len(), 3);
        assert_eq!(
            doc.get_field("name").unwrap(),
            &Fv::Text("John Doe".to_string())
        );
        assert_eq!(doc.get_field("age").unwrap(), &Fv::U64(30));
    }

    #[test]
    fn test_document_from_to_owned() {
        let schema = Arc::new(TestUser::schema().unwrap());

        let mut doc = Document::new(schema.clone());
        doc.set_id(99);
        doc.set_field("name", Fv::Text("John Doe".to_string()))
            .unwrap();
        doc.set_field("age", Fv::U64(30)).unwrap();

        // 转换为 DocumentOwned
        let owned: DocumentOwned = doc.into();

        // 验证转换是否正确
        assert_eq!(owned.fields.len(), 3);

        // 转换回 Document
        let doc2 = Document::try_from_doc(schema.clone(), owned).unwrap();

        // 验证转换是否正确
        assert_eq!(doc2.id(), 99);
        assert_eq!(doc2.fields.len(), 3);
        assert_eq!(
            doc2.get_field("name").unwrap(),
            &Fv::Text("John Doe".to_string())
        );
        assert_eq!(doc2.get_field("age").unwrap(), &Fv::U64(30));
    }

    #[test]
    fn test_document_validation_errors() {
        let schema = Arc::new(TestUser::schema().unwrap());

        // 测试缺少必填字段
        let test_user_missing_required = serde_json::json!({
            "_id": 18,
            "name": "John Doe",
            // 缺少必填的 age 字段
            "active": true
        });

        let result = Document::try_from(schema.clone(), &test_user_missing_required);
        assert!(result.is_err());

        // 测试字段类型不匹配
        let test_user_wrong_type = serde_json::json!({
            "_id": "18",
            "name": "John Doe",
            "age": "thirty", // 应该是数字
            "active": true
        });

        let result = Document::try_from(schema.clone(), &test_user_wrong_type);
        assert!(result.is_err());
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq, AndaDBSchema)]
    struct NumDoc {
        _id: u64,
        /// Signed counter; non-negative values drift to U64 on read-back.
        count: i64,
        /// f32 values drift to F64 on read-back.
        ratio: f32,
        maybe: Option<i64>,
        nums: Vec<i64>,
    }

    #[test]
    fn stored_documents_with_i64_and_f32_fields_read_back() {
        // Regression: untyped CBOR deserialization returns non-negative I64
        // values as U64 and f32 values as F64. Documents written with such
        // fields must still validate and decode after a storage round trip.
        let schema = Arc::new(NumDoc::schema().unwrap());
        let value = NumDoc {
            _id: 1,
            count: 5,
            ratio: 2.71,
            maybe: Some(7),
            nums: vec![0, 1, -2, i64::MAX],
        };

        let doc = Document::try_from(schema.clone(), &value).unwrap();
        let owned: DocumentOwned = doc.into();

        // Full storage chain: DocumentOwned -> CBOR bytes -> DocumentOwned.
        let mut bytes = Vec::new();
        cbor2::to_writer(&owned, &mut bytes).unwrap();
        let restored: DocumentOwned = cbor2::from_reader(bytes.as_slice()).unwrap();

        // Read-back shapes (non-negative I64 as U64, F32 as F64) are
        // normalized back into the canonical variants...
        let doc = Document::try_from_doc(schema.clone(), restored).unwrap();
        assert_eq!(doc.get_field("count").unwrap(), &Fv::I64(5));
        assert_eq!(doc.get_field("ratio").unwrap(), &Fv::F32(2.71));
        assert_eq!(doc.get_field("maybe").unwrap(), &Fv::I64(7));
        assert_eq!(
            doc.get_field("nums").unwrap(),
            &Fv::Array(vec![Fv::I64(0), Fv::I64(1), Fv::I64(-2), Fv::I64(i64::MAX)])
        );

        // ...and decode back into the original struct losslessly.
        let round: NumDoc = doc.try_into().unwrap();
        assert_eq!(round, value);

        // Negative values keep the canonical I64 shape.
        let negative = NumDoc {
            _id: 2,
            count: -5,
            ratio: -1.5,
            maybe: None,
            nums: vec![-1],
        };
        let doc = Document::try_from(schema.clone(), &negative).unwrap();
        let owned: DocumentOwned = doc.into();
        let mut bytes = Vec::new();
        cbor2::to_writer(&owned, &mut bytes).unwrap();
        let restored: DocumentOwned = cbor2::from_reader(bytes.as_slice()).unwrap();
        let round: NumDoc = Document::try_from_doc(schema, restored)
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(round, negative);
    }

    #[test]
    fn stored_documents_with_f32_fields_read_back_through_json() {
        // Regression (#28): serde_json serializes an F32 with the f32
        // shortest-decimal form, so the JSON read-back F64 is not the exact
        // widening (2.71 vs 2.7100000381...). Such documents must still
        // validate, normalize, and decode.
        let schema = Arc::new(NumDoc::schema().unwrap());
        let value = NumDoc {
            _id: 1,
            count: 5,
            ratio: 2.71,
            maybe: Some(7),
            nums: vec![0, 1, -2],
        };

        let doc = Document::try_from(schema.clone(), &value).unwrap();
        let owned: DocumentOwned = doc.into();

        let json = serde_json::to_string(&owned).unwrap();
        let restored: DocumentOwned = serde_json::from_str(&json).unwrap();

        let doc = Document::try_from_doc(schema, restored).unwrap();
        assert_eq!(doc.get_field("ratio").unwrap(), &Fv::F32(2.71));
        assert_eq!(doc.get_field("count").unwrap(), &Fv::I64(5));
        let round: NumDoc = doc.try_into().unwrap();
        assert_eq!(round, value);
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq, AndaDBSchema)]
    struct VectorDoc {
        _id: u64,
        embedding: Vector,
    }

    #[test]
    fn stored_vector_read_back_is_canonical_for_get_field() {
        let schema = Arc::new(VectorDoc::schema().unwrap());
        let value = VectorDoc {
            _id: 1,
            embedding: vector_from_f32(vec![1.5, -2.0, 0.25]),
        };

        let doc = Document::try_from(schema.clone(), &value).unwrap();
        let owned: DocumentOwned = doc.into();
        let mut bytes = Vec::new();
        cbor2::to_writer(&owned, &mut bytes).unwrap();
        let restored: DocumentOwned = cbor2::from_reader(bytes.as_slice()).unwrap();

        assert!(matches!(restored.fields.get(&1), Some(Fv::Bytes(b)) if b.len() == 6));
        let doc = Document::try_from_doc(schema, restored).unwrap();
        assert_eq!(
            doc.get_field("embedding"),
            Some(&Fv::Vector(value.embedding.clone()))
        );
        let round: VectorDoc = doc.try_into().unwrap();
        assert_eq!(round, value);
    }

    #[test]
    fn set_field_normalizes_read_back_shapes() {
        let schema = Arc::new(NumDoc::schema().unwrap());
        let mut doc = Document::new(schema);
        doc.set_id(1);
        doc.set_field("count", Fv::U64(5)).unwrap();
        assert_eq!(doc.get_field("count").unwrap(), &Fv::I64(5));
        doc.set_field("ratio", Fv::F64(2.71)).unwrap();
        assert_eq!(doc.get_field("ratio").unwrap(), &Fv::F32(2.71));
        // Out-of-range U64 is still rejected, not silently truncated.
        assert!(
            doc.set_field("count", Fv::U64(i64::MAX as u64 + 1))
                .is_err()
        );
    }

    #[test]
    fn try_from_doc_drops_values_of_removed_schema_fields() {
        // A real schema upgrade that removed a field: the stored document
        // still carries a value under the retired idx (inside the allocation
        // watermark). It must be readable, with the stale value dropped.
        #[derive(Debug, Serialize, Deserialize, AndaDBSchema)]
        struct UserV1 {
            _id: u64,
            name: String,
            age: u64,
            bio: Option<String>,
        }

        #[derive(Debug, Serialize, Deserialize, AndaDBSchema)]
        struct UserV2 {
            _id: u64,
            name: String,
            age: u64,
        }

        let v1 = UserV1::schema().unwrap();
        let mut v2 = UserV2::schema().unwrap();
        v2.with_version(v1.version() + 1);
        v2.upgrade_with(&v1).unwrap();
        let retired_idx = 3usize; // `bio` in v1, removed in v2
        assert!(!v2.contains_idx(retired_idx));
        assert_eq!(v2.allocated_idx_end(), 4);
        let schema = Arc::new(v2);

        let mut fields = IndexedFieldValues::new();
        fields.insert(0, Fv::U64(7));
        fields.insert(1, Fv::Text("John".to_string()));
        fields.insert(2, Fv::U64(30));
        fields.insert(retired_idx, Fv::Text("stale".to_string()));

        let doc = Document::try_from_doc(
            schema.clone(),
            DocumentOwned {
                fields: fields.clone(),
            },
        )
        .unwrap();
        assert_eq!(doc.fields().len(), 3);
        assert!(!doc.fields().contains_key(&retired_idx));

        // set_doc mirrors the lenient behaviour.
        let mut doc2 = Document::new(schema.clone());
        doc2.set_doc(DocumentOwned {
            fields: fields.clone(),
        })
        .unwrap();
        assert_eq!(doc2.fields().len(), 3);
        assert!(!doc2.fields().contains_key(&retired_idx));

        // An index this schema lineage never allocated marks foreign or
        // corrupt data: it is rejected instead of being silently dropped.
        fields.insert(99, Fv::Text("foreign".to_string()));
        assert!(
            Document::try_from_doc(
                schema.clone(),
                DocumentOwned {
                    fields: fields.clone(),
                },
            )
            .is_err()
        );
        let mut doc3 = Document::new(schema);
        assert!(doc3.set_doc(DocumentOwned { fields }).is_err());
    }

    #[test]
    fn nested_structs_can_gain_an_optional_key_and_lose_a_key() {
        // Regression: a nested `FieldTyped` struct could never gain or lose a
        // field in either direction. `upgrade_with` rejected every FieldType
        // change, and a non-wildcard `Map` rejected any key it did not
        // declare -- so removing a nested field made every already-stored
        // document fail `try_from_doc`, i.e. the collection became unreadable.
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, FieldTyped)]
        struct NestedV1 {
            a: String,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, FieldTyped)]
        struct NestedV2 {
            a: String,
            b: Option<String>,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, AndaDBSchema)]
        struct DocV1 {
            _id: u64,
            nested: NestedV1,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, AndaDBSchema)]
        struct DocV2 {
            _id: u64,
            nested: NestedV2,
        }

        // Forward: adding an optional nested key is a compatible upgrade.
        let v1 = DocV1::schema().unwrap();
        let mut v2 = DocV2::schema().unwrap();
        v2.with_version(v1.version() + 1);
        v2.upgrade_with(&v1).unwrap();

        // A document written under v1 still reads under v2: the new key is
        // simply absent, which an optional type accepts.
        let v1 = Arc::new(v1);
        let stored = Document::try_from(
            v1.clone(),
            &DocV1 {
                _id: 1,
                nested: NestedV1 { a: "x".to_string() },
            },
        )
        .unwrap();
        let v2 = Arc::new(v2);
        let read = Document::try_from_doc(v2.clone(), stored.clone().into()).unwrap();
        assert_eq!(
            read.clone().try_into::<DocV2>().unwrap(),
            DocV2 {
                _id: 1,
                nested: NestedV2 {
                    a: "x".to_string(),
                    b: None,
                },
            }
        );

        // Backward: removing a nested key is compatible too, and the stale
        // entry every stored document carries is dropped on read instead of
        // making the document unreadable.
        let mut back = DocV1::schema().unwrap();
        back.with_version(v2.version() + 1);
        back.upgrade_with(&v2).unwrap();
        let back = Arc::new(back);

        let stored_v2 = Document::try_from(
            v2.clone(),
            &DocV2 {
                _id: 2,
                nested: NestedV2 {
                    a: "y".to_string(),
                    b: Some("gone".to_string()),
                },
            },
        )
        .unwrap();
        let read = Document::try_from_doc(back.clone(), stored_v2.clone().into()).unwrap();
        assert_eq!(
            read.get_field("nested"),
            Some(&Fv::Map(BTreeMap::from([(
                "a".into(),
                Fv::Text("y".to_string())
            )])))
        );
        assert_eq!(
            read.try_into::<DocV1>().unwrap(),
            DocV1 {
                _id: 2,
                nested: NestedV1 { a: "y".to_string() },
            }
        );
        // `set_doc` takes the same path.
        let mut doc = Document::new(back);
        doc.set_doc(stored_v2.into()).unwrap();
        assert_eq!(
            doc.get_field("nested"),
            Some(&Fv::Map(BTreeMap::from([(
                "a".into(),
                Fv::Text("y".to_string())
            )])))
        );

        // Genuinely incompatible nested changes are still rejected: a new
        // *required* key, and a key whose type changed.
        //
        // These four types exist only so the derive macros can emit the schema
        // shapes compared below; the fields are consumed by the macro, never
        // read by the test itself.
        #[derive(Debug, FieldTyped)]
        #[allow(dead_code)]
        struct NestedRequired {
            a: String,
            b: String,
        }

        #[derive(Debug, FieldTyped)]
        #[allow(dead_code)]
        struct NestedRetyped {
            a: u64,
        }

        #[derive(Debug, AndaDBSchema)]
        #[allow(dead_code)]
        struct DocRequired {
            _id: u64,
            nested: NestedRequired,
        }

        #[derive(Debug, AndaDBSchema)]
        #[allow(dead_code)]
        struct DocRetyped {
            _id: u64,
            nested: NestedRetyped,
        }

        let mut bad = DocRequired::schema().unwrap();
        bad.with_version(v1.version() + 1);
        let err = bad.upgrade_with(&v1).unwrap_err();
        assert!(
            err.to_string().contains("incompatible type changes"),
            "{err}"
        );

        let mut bad = DocRetyped::schema().unwrap();
        bad.with_version(v1.version() + 1);
        let err = bad.upgrade_with(&v1).unwrap_err();
        assert!(
            err.to_string().contains("incompatible type changes"),
            "{err}"
        );

        // Writing an undeclared nested key is still an error -- exactly like
        // an undeclared *top-level* field name. Evolution needs a version
        // bump, it is not silently absorbed at write time.
        let err = Document::try_from(
            v1,
            &DocV2 {
                _id: 3,
                nested: NestedV2 {
                    a: "z".to_string(),
                    b: Some("new".to_string()),
                },
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("invalid map key"), "{err}");
    }

    #[test]
    fn try_from_enforces_the_complexity_budget() {
        #[derive(Debug, Serialize, Deserialize, AndaDBSchema)]
        struct JsonDoc {
            _id: u64,
            data: Option<serde_json::Value>,
        }

        let schema = Arc::new(JsonDoc::schema().unwrap());

        // A JSON value nested beyond FieldValueBudget::max_depth (64) must be
        // rejected at write time; it could not be read back if stored.
        let mut deep = serde_json::json!(true);
        for _ in 0..100 {
            deep = serde_json::json!([deep]);
        }
        let err = Document::try_from(
            schema.clone(),
            &JsonDoc {
                _id: 1,
                data: Some(deep),
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("maximum depth"), "err: {err}");

        // A shallow value is unaffected.
        assert!(
            Document::try_from(
                schema,
                &JsonDoc {
                    _id: 1,
                    data: Some(serde_json::json!({"a": [1, 2, 3]})),
                },
            )
            .is_ok()
        );
    }

    #[test]
    fn absent_fields_are_omitted_so_serde_defaults_apply() {
        // Regression: absent fields used to serialize as an explicit `null`,
        // which `#[serde(default)]` never fills in (it only covers *missing*
        // keys). A value whose serialization skips a field could therefore be
        // written but never read back into its own type.
        #[derive(Debug, Serialize, Deserialize, PartialEq, AndaDBSchema)]
        struct TagDoc {
            _id: u64,
            /// Tags, skipped entirely when empty.
            #[field_type = "Option<Array<Text>>"]
            #[serde(default, skip_serializing_if = "Vec::is_empty")]
            tags: Vec<String>,
        }

        let schema = Arc::new(TagDoc::schema().unwrap());
        let value = TagDoc {
            _id: 1,
            tags: Vec::new(),
        };
        let doc = Document::try_from(schema.clone(), &value).unwrap();
        assert_eq!(doc.fields().len(), 1);

        let round: TagDoc = doc.try_into().unwrap();
        assert_eq!(round, value);

        // A field that *is* present with a null value still serializes as
        // `null`; only genuinely absent fields disappear.
        let schema = Arc::new(TestUser::schema().unwrap());
        let mut doc = Document::new(schema);
        doc.set_id(7);
        doc.set_field("name", Fv::Text("Ada".to_string())).unwrap();
        doc.set_field("age", Fv::U64(42)).unwrap();
        doc.set_field("active", Fv::Null).unwrap();

        let named: BTreeMap<String, Fv> = doc.clone().try_into().unwrap();
        assert_eq!(named.get("active"), Some(&Fv::Null));
        assert!(!named.contains_key("tags"));
        assert_eq!(named.len(), 4);

        let user: TestUser = doc.try_into().unwrap();
        assert_eq!(user.active, None);
        assert_eq!(user.tags, None);
    }

    #[test]
    fn test_document_try_from_rejects_duplicate_field_keys() {
        struct DuplicateKeys;

        impl Serialize for DuplicateKeys {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                use serde::ser::SerializeMap;
                let mut map = serializer.serialize_map(Some(4))?;
                map.serialize_entry("_id", &1u64)?;
                map.serialize_entry("name", "a")?;
                map.serialize_entry("age", &1u64)?;
                map.serialize_entry("name", "b")?;
                map.end()
            }
        }

        let schema = Arc::new(TestUser::schema().unwrap());
        let err = Document::try_from(schema, &DuplicateKeys).unwrap_err();
        assert!(err.to_string().contains("duplicate field"));
    }

    #[test]
    fn document_error_paths_and_optional_defaults_are_exercised() {
        struct FailingSerialize;

        impl Serialize for FailingSerialize {
            fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                Err(serde::ser::Error::custom("boom"))
            }
        }

        let schema = Arc::new(TestUser::schema().unwrap());

        let err = Document::try_from(schema.clone(), &FailingSerialize).unwrap_err();
        assert!(err.to_string().contains("failed to serialize document"));

        let numeric_key = BTreeMap::from([(1u64, 2u64)]);
        let err = Document::try_from(schema.clone(), &numeric_key).unwrap_err();
        assert!(err.to_string().contains("expected CBOR text value"));

        let tuple_doc = ("not", "a map");
        let err = Document::try_from(schema.clone(), &tuple_doc).unwrap_err();
        assert!(err.to_string().contains("expected CBOR map value"));

        let mut doc = Document::new(schema.clone());
        doc.set_id(7);
        doc.set_field("age", Fv::U64(42)).unwrap();
        assert!(doc.get_field_or_err("name").is_err());
        assert!(doc.get_field_or_err("missing").is_err());
        assert!(doc.get_field_as::<String>("name").is_err());
        assert!(doc.get_field_as::<String>("missing").is_err());
        assert_eq!(doc.remove_field("missing"), None);
        assert!(doc.clone().try_into::<TestUser>().is_err());

        doc.set_field("name", Fv::Text("Ada".to_string())).unwrap();
        let user = doc.try_into::<TestUser>().unwrap();
        assert_eq!(user._id, 7);
        assert_eq!(user.name, "Ada");
        assert_eq!(user.age, 42);
        assert_eq!(user.active, None);
        assert_eq!(user.tags, None);
        assert_eq!(user.meta, None);
        assert_eq!(user.picture, None);
    }

    #[test]
    fn legacy_schema_drops_stale_values_above_its_fallback_watermark() {
        // A 0.10 lineage: the schema was persisted without `next_idx`, and
        // the field with the highest idx was removed under that version. Its
        // stale values sit at `max(idx) + 1`, exactly where the watermark
        // fallback ends; a legacy lineage must drop them, not reject them.
        let opt = || Ft::Option(Box::new(Ft::Text));
        let mut builder = Schema::builder();
        builder
            .add_field(Fe::new("a".into(), opt()).unwrap())
            .unwrap();
        builder
            .add_field(Fe::new("b".into(), opt()).unwrap())
            .unwrap();
        builder
            .add_field(Fe::new("c".into(), opt()).unwrap())
            .unwrap();
        let v1 = builder.build().unwrap();

        let mut doc = Document::new(Arc::new(v1.clone()));
        doc.set_id(1);
        doc.set_field("c", Fv::Text("stale".into())).unwrap();
        let owned = DocumentOwned::from(doc);

        let mut value = serde_json::to_value(&v1).unwrap();
        let object = value.as_object_mut().unwrap();
        object.remove("next_idx");
        object["fields"]
            .as_array_mut()
            .unwrap()
            .retain(|f| f["n"] != "c");
        let legacy: Schema = serde_json::from_value(value).unwrap();
        assert!(!legacy.has_allocation_watermark());
        assert_eq!(legacy.allocated_idx_end(), 3);

        let doc = Document::try_from_doc(Arc::new(legacy.clone()), owned.clone()).unwrap();
        assert!(!doc.fields().contains_key(&3));
        let mut doc = Document::new(Arc::new(legacy));
        doc.set_doc(owned).unwrap();
        assert!(!doc.fields().contains_key(&3));

        // A watermarked lineage still rejects the same index as foreign.
        let mut v2 = Schema::builder();
        v2.add_field(Fe::new("a".into(), opt()).unwrap()).unwrap();
        v2.add_field(Fe::new("b".into(), opt()).unwrap()).unwrap();
        let v2 = v2.build().unwrap();
        assert!(v2.has_allocation_watermark());
        let mut fields = IndexedFieldValues::new();
        fields.insert(0, Fv::U64(1));
        fields.insert(3, Fv::Text("foreign".into()));
        assert!(Document::try_from_doc(Arc::new(v2), DocumentOwned { fields }).is_err());
    }

    #[test]
    fn set_field_coerces_like_document_creation() {
        #[derive(Debug, Serialize, Deserialize, AndaDBSchema)]
        struct Row {
            _id: u64,
            blob: Vec<u8>,
            score: f64,
            ratio: f32,
            count: i64,
            embedding: Vector,
            meta: Json,
        }

        let mut doc = Document::new(Arc::new(Row::schema().unwrap()));
        doc.set_id(1);
        doc.set_field("blob", Fv::Array(vec![Fv::U64(1), Fv::U64(2)]))
            .unwrap();
        assert_eq!(doc.get_field("blob"), Some(&Fv::Bytes(vec![1, 2])));
        doc.set_field("score", Fv::U64(3)).unwrap();
        assert_eq!(doc.get_field("score"), Some(&Fv::F64(3.0)));
        doc.set_field("ratio", Fv::I64(-2)).unwrap();
        assert_eq!(doc.get_field("ratio"), Some(&Fv::F32(-2.0)));
        doc.set_field("count", Fv::U64(9)).unwrap();
        assert_eq!(doc.get_field("count"), Some(&Fv::I64(9)));
        let bits = bf16::from_f32(1.0).to_bits();
        doc.set_field("embedding", Fv::Array(vec![Fv::U64(bits.into())]))
            .unwrap();
        assert_eq!(
            doc.get_field("embedding"),
            Some(&Fv::Vector(vec![bf16::from_f32(1.0)]))
        );
        doc.set_field(
            "meta",
            Fv::Map(BTreeMap::from([(FieldKey::from("k"), Fv::U64(1))])),
        )
        .unwrap();
        assert_eq!(
            doc.get_field("meta"),
            Some(&Fv::Json(serde_json::json!({"k": 1})))
        );

        // Shapes creation rejects are rejected here too.
        assert!(
            doc.set_field("blob", Fv::Array(vec![Fv::U64(256)]))
                .is_err()
        );
        assert!(doc.set_field("meta", Fv::Bytes(vec![1])).is_err());
        assert!(doc.set_field("count", Fv::F64(1.0)).is_err());
        assert!(doc.set_field("count", Fv::Null).is_err());
        assert!(doc.set_field("missing", Fv::Null).is_err());
    }
}
